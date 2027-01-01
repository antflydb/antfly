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
const snapshot_files = @import("../storage/snapshot_files.zig");
const SnapshotFile = @import("../storage/retained_receipt.zig").SnapshotFile;
const Snapshot = @import("application_snapshot.zig").Snapshot;
const http = @import("antfly_local_sources").common_http_http_common;
const replicated = @import("../common/replicated_write.zig");
const route = @import("router.zig").peer_route;
const raft_handoff = @import("../replication/handoff.zig");
const return_export = @import("../replication/return_export.zig");
const request_identity = @import("../replication/request_identity.zig");

const fs = @import("antfly_runtime_fs").fs_paths;
const WindowedKey = @import("quepaxa").WindowedKey;
const Checkpoint = @import("checkpoint.zig").CheckpointedApply;
const operation = @import("antfly_local_sources").api_operation;

/// A cold storage owner can need several scheduler turns before the
/// same ordered entry can be applied. Yield outside the voter lock.
/// The caller owns the retry count, cancellation and absolute deadline.
pub const WriterBackoff = struct {
    delay_ms: u8 = 0,

    pub fn nextNs(self: *WriterBackoff, remaining_ns: u64) u64 {
        self.delay_ms = @min(8, @max(1, self.delay_ms *| 2));
        return @min(remaining_ns, @as(u64, self.delay_ms) * std.time.ns_per_ms);
    }
};

pub fn Peer(comptime Log: type) type {
    const Wire = Log.PeerProtocol;
    const n = Log.voter_count;
    return struct {
        const Self = @This();
        pub const archive_name = "quepaxa-handoff-archive.v1";
        pub const compaction_snapshot_name = "quepaxa-compaction-snapshot.v1";
        pub const learner_snapshot_name = "quepaxa-learner-source.v1";
        const archive_partial = archive_name ++ ".partial";
        const Received = struct {
            voter: usize,
            response: http.HttpResponse,
            message: Wire.Message,
        };
        pub const HandoffClient = @import("handoff_client.zig").Client(Log);

        pub const LearnerSnapshot = struct {
            dir: std.Io.Dir,
            plan: [32]u8,
            learners: [n]u64,
            index: u64,
            expires_ns: i96,
        };

        const VoterSnapshotTransfer = struct {
            const Source = union(enum) {
                data: Snapshot.TransferFile,
                catalog: *SnapshotFile,

                fn transfer(self: Source) Snapshot.TransferFile {
                    return switch (self) {
                        .data => |image| image,
                        .catalog => |image| .{ .file = image.file },
                    };
                }
            };

            mutex: std.Io.Mutex = .init,
            image: ?struct { source: Source, index: u64, expires_ns: i96, sent_until: u64 = 0 } = null,

            // An active transfer can take longer than a minute. Only a new
            // high-water mark extends the pin, so duplicate requests and
            // probes for a different image cannot retain an old generation.
            fn sent(self: *VoterSnapshotTransfer, io: std.Io, through: u64) void {
                const image = &self.image.?;
                if (through <= image.sent_until) return;
                image.sent_until = through;
                image.expires_ns = std.Io.Clock.now(.awake, io).nanoseconds + std.time.ns_per_min;
            }

            fn close(self: *VoterSnapshotTransfer, io: std.Io) void {
                if (self.image) |image| switch (image.source) {
                    .data => |image_file| image_file.file.close(io),
                    .catalog => |source| source.release(),
                };
                self.image = null;
            }
        };

        pub const VoterHistoryClient = struct {
            config: Log.Config,
            upper: u64,
            transfer: HandoffClient,

            pub fn voterHistoryConfig(self: *const VoterHistoryClient) !Log.Config {
                return self.config;
            }

            pub fn compactedVoterHistoryEntry(self: *const VoterHistoryClient, a: std.mem.Allocator, index: u64) !HandoffClient.CompactedEntry {
                if (index == 0 or index > self.upper) return error.WrongSlot;
                return self.transfer.voterHistoryEntry(a, index);
            }

            /// Keep one bounded authenticated reply live while copying a WAL.
            pub fn stream(self: VoterHistoryClient) VoterHistoryStream {
                return .{ .client = self };
            }

            /// Fill a fresh spool. The recipient verifies the native image and
            /// its outcomes against the independently staged consensus history.
            pub fn downloadSnapshot(self: *const VoterHistoryClient, a: std.mem.Allocator, io: std.Io, file: std.Io.File) !bool {
                return self.transfer.downloadVoterSnapshot(a, io, file, self.upper);
            }
        };

        pub const VoterHistoryStream = struct {
            client: VoterHistoryClient,
            page: ?HandoffClient.VoterHistoryPage = null,
            next_index: u64 = 0,
            ranges_enabled: bool = true,

            pub fn deinit(self: *VoterHistoryStream, a: std.mem.Allocator) void {
                if (self.page) |*page| page.deinit(a);
            }

            pub fn voterHistoryConfig(self: *const VoterHistoryStream) !Log.Config {
                return self.client.voterHistoryConfig();
            }

            /// A command borrows the current page until the next stream call.
            pub fn compactedVoterHistoryEntry(self: *VoterHistoryStream, a: std.mem.Allocator, index: u64) !HandoffClient.CompactedEntry {
                if (index == 0 or index > self.client.upper) return error.WrongSlot;
                if (self.page) |*page| {
                    if (index == self.next_index and page.entries.count != 0) {
                        self.next_index +|= 1;
                        return page.next(self.client.config.group, index);
                    }
                    page.deinit(a);
                    self.page = null;
                }
                if (self.ranges_enabled) {
                    self.page = self.client.transfer.voterHistoryRange(a, index, self.client.upper) catch |err| switch (err) {
                        error.VoterHistoryRangeUnsupported, error.HandoffHistoryEntryExceedsRange => {
                            if (err == error.VoterHistoryRangeUnsupported) self.ranges_enabled = false;
                            return self.client.compactedVoterHistoryEntry(a, index);
                        },
                        else => return err,
                    };
                    self.next_index = index +| 1;
                    return self.page.?.next(self.client.config.group, index);
                }
                return self.client.compactedVoterHistoryEntry(a, index);
            }
        };

        pub const VoterSnapshotDonor = struct {
            history: VoterHistoryClient,
            snapshot: @FieldType(Log.Compaction, "snapshot"),

            pub fn stageSnapshot(self: *const VoterSnapshotDonor, a: std.mem.Allocator, io: std.Io, root: std.Io.Dir, generation: std.Io.Dir) !void {
                if (self.snapshot.index != self.history.upper) return error.WrongApplicationHistory;
                var receiver = self.history.config;
                receiver.node = self.history.transfer.receiver;
                try self.history.transfer.stageVoterSnapshot(
                    a,
                    io,
                    root,
                    generation,
                    compaction_snapshot_name,
                    try receiver.enrollmentIdentity(),
                    self.snapshot.index,
                    self.snapshot.hash,
                );
            }
        };

        pub fn voterSnapshotDonor(self: *const Self, a: std.mem.Allocator, node: u64, context: operation.RequestContext) !?VoterSnapshotDonor {
            var history = try self.voterHistoryClient(node, 1, context);
            const offer = (try history.transfer.voterSnapshotInfo(a)) orelse return null;
            if (offer.application != history.config.application or !std.meta.eql(offer.snapshot_base, history.config.snapshot_base))
                return error.WrongApplicationHistory;
            history.upper = offer.anchor.index;
            return .{ .history = history, .snapshot = offer.anchor };
        }

        pub fn voterHistoryClient(self: *const Self, node: u64, upper: u64, context: operation.RequestContext) !VoterHistoryClient {
            var donor = self.log.config;
            if (node == donor.node) return error.WrongSnapshotDonor;
            const voter = std.mem.indexOfScalar(u64, &donor.members, node) orelse return error.UnknownVoter;
            const receiver = donor.node;
            donor.node = node;
            return .{
                .config = donor,
                .upper = upper,
                .transfer = .{
                    .group = donor.group,
                    .epoch = donor.epoch,
                    .donor = node,
                    .receiver = receiver,
                    .expected_incarnation = donor.incarnation,
                    .key = donor.peerKey(self.config.key),
                    .endpoint = self.config.endpoints[voter],
                    .peer_resolver = self.config.peer_resolver,
                    .transport = self.transport,
                    .max_bytes = self.config.max_frame_bytes,
                    .timeout_ms = self.config.request_timeout_ms,
                    .context = context,
                },
            };
        }

        pub const Config = struct {
            // Dedicated cluster peer key, supplied through the host's secret
            // configuration. All members are trusted under the crash model.
            key: [32]u8,
            // Full RPC URI per voter, in the persisted membership order.
            endpoints: [n][]const u8 = @splat(""),
            /// When supplied, resolve every remote RPC through the live host
            /// view. Membership and frame authentication come from the WAL.
            peer_resolver: ?@import("../replication/peer_resolver.zig").PeerResolver = null,
            max_frame_bytes: usize,
            request_timeout_ms: u32,
            max_prefix_entries_per_vote: usize = 32,
            /// Share one fresh quorum observation among queued catalog reads.
            batch_read_probes: bool = false,
            /// Maximum application command version this binary can decode.
            decoder_version: u16 = 0,
            // Independent of the ordinary row decoder ceiling.
            statement_decoder: u16 = 0,
            maintenance_decoder_version: ?u16 = null,
            /// Reversible read features, independent of durable command versions.
            read_capabilities: u64 = 0,
        };
        io: std.Io,
        alloc: std.mem.Allocator,
        log: *Log,
        config: Config,
        transport: http.RequestExecutor,
        handoff_application: ?*Checkpoint = null,
        handoff_archive_dir: ?std.Io.Dir = null,
        /// Captured from the live projection or the retained archive when
        /// mounting. Catalog transfers use their authenticated file owner.
        native_policy: Snapshot.NativePolicy = .allow_native,
        learner_snapshot: ?LearnerSnapshot = null,
        /// Borrowed from the mounted replica for the life of the peer route.
        voter_snapshot_dir: ?std.Io.Dir = null,
        catalog_snapshot: ?*SnapshotFile = null,
        voter_snapshot_transfers: [n]VoterSnapshotTransfer = @splat(.{}),
        mutex: std.Io.Mutex = .init,
        maintenance_draining: bool = false,
        // Nonzero only inside applyProjectionLocked. The mutex excludes
        // changes to the recorder for that entire interval.
        applying_vote_bound: std.atomic.Value(u64) = .init(0),
        projection_retry_after_ns: ?i96 = null,
        transport_mutex: std.Io.Mutex = .init,
        read_probes: ReadProbeBatch = .{},
        capability_probes: ReadProbeBatch = .{},
        handoff_archive_mutex: std.Io.Mutex = .init,

        const ReadProbeBatch = struct {
            required: u64 = 0,
            registered: std.atomic.Value(u64) = .init(0),
            mutex: std.Io.Mutex = .init,
            through: u64 = 0,
            upper: ?u64 = null,
            rounds: u64 = 0,
            // Scheduling hint under mutex. Never contains read evidence.
            preferred: [n]bool = @splat(false),
        };

        pub fn executor(self: *Self) http.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute, .supports_concurrent_requests = supportsConcurrent } };
        }

        fn supportsConcurrent(_: *const anyopaque) bool {
            return true;
        }
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!std.mem.eql(u8, req.uri, route)) return .{ .status = 404 };
            if (req.method != .POST) return .{ .status = 405 };
            const body = self.handle(a, req.body) catch |err| switch (err) {
                error.UnauthenticatedPeer, error.UnknownVoter => return .{ .status = 403 },
                error.FrameTooLarge => return .{ .status = 413 },
                error.InvalidFrame, error.InvalidRequest, error.PayloadDigestMismatch, error.UnsupportedPeerProtocol, error.UnexpectedPeerMessage => return .{ .status = 400 },
                error.ParentNotSealed, error.ParentHistoryRequired, error.SnapshotRequired, error.IncompleteHandoff, error.ConfigurationSealed, error.WrongSuccessor, error.HistoricalSlot, error.MissingCommittedPrefix, error.WrongSlot, error.ConflictingDecision, error.WrongRecipient => return .{ .status = 409 },
                error.ReadCapabilityUnavailable, error.RecoveryRequired, error.NoSpaceLeft, error.DiskQuota => return .{ .status = 503 },
                else => return err,
            };
            return .{ .status = 200, .body = body, .owner_allocator = a };
        }

        fn handle(self: *Self, a: std.mem.Allocator, bytes: []const u8) ![]u8 {
            if (Wire.learnerReceiver(bytes)) |node| return self.handleLearnerSnapshot(a, bytes, node);
            const receiver = Wire.transferReceiver(bytes);
            var key = if (receiver) |node| self.log.config.handoffKey(self.config.key, node) else self.log.config.peerKey(self.config.key);
            var inherited = false;
            const req = Wire.decode(&key, self.config.max_frame_bytes, bytes) catch |err| fallback: {
                if (err != error.UnauthenticatedPeer) return err;
                const node = receiver orelse return err;
                if (std.mem.indexOfScalar(u64, &self.log.config.members, node) == null) return error.UnknownVoter;
                key = self.log.config.inheritedHistoryKey(self.config.key, node);
                const frame = try Wire.decode(&key, self.config.max_frame_bytes, bytes);
                inherited = true;
                break :fallback frame;
            };
            if (!req.message.isRequest()) return error.UnexpectedPeerMessage;
            if (req.to != self.log.config.node) return error.WrongRecipient;
            if (receiver == null and std.mem.indexOfScalar(u64, &self.log.config.members, req.from) == null) return error.UnknownVoter;
            if (!std.meta.eql(req.slot, try self.log.slot(req.slot.index))) return error.WrongSlot;
            switch (req.message) {
                .handoff_snapshot, .handoff_snapshot_chunk => {
                    return if (req.message == .handoff_snapshot)
                        self.handleHandoffSnapshot(a, req, &key, try Wire.tag(bytes), inherited)
                    else
                        self.handleHandoffChunk(a, req, &key, try Wire.tag(bytes), inherited);
                },
                .voter_snapshot_chunk => return self.handleVoterSnapshotChunk(a, req, &key, try Wire.tag(bytes)),
                else => {},
            }
            var owned: ?Log.Content = null;
            defer if (owned) |c| c.deinit(a);
            var range_storage: std.Io.Writer.Allocating = .init(a);
            defer range_storage.deinit();
            const message: Wire.Message = blk: {
                // Apply publishes only an unsealed, healthy recorder's
                // durable upper bound. Capabilities are immutable while
                // mounted. Never extend this shortcut to a handoff or a
                // decoder probe. A reader still has to recover and apply
                // the quorum prefix before serving a snapshot.
                if (receiver == null) switch (req.message) {
                    .read_probe, .capability_read_probe => {
                        const upper = self.applying_vote_bound.load(.seq_cst);
                        if (upper != 0) {
                            if (req.message == .capability_read_probe)
                                try self.requireReadCapabilities(req.message.capability_read_probe.required);
                            break :blk .{ .read_bound = upper };
                        }
                    },
                    else => {},
                };
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                if (receiver) |node| {
                    if (!inherited) try self.log.authorizeHandoff(a, node);
                }
                switch (req.message) {
                    .handoff_info => {
                        const h = if (inherited) try self.log.inheritedHistory() else try self.log.handoffInfo(a);
                        break :blk .{ .history_bound = .{
                            .index = h.anchor.index,
                            .hash = h.anchor.hash,
                            .application = h.application,
                            .incarnation = h.incarnation,
                            .snapshot_base = h.snapshot_base,
                            .compacted_through = if (req.slot.index == Wire.handoff_compaction_probe_index) h.compacted_through else 0,
                        } };
                    },
                    .sealed_history_prefix => {
                        const history = if (inherited) try self.log.inheritedHistory() else try self.log.handoffInfo(a);
                        if (req.slot.index > history.anchor.index) return error.WrongSlot;
                        break :blk .{ .history_bound = .{
                            .index = req.slot.index,
                            .hash = try self.log.prefixHash(req.slot.index),
                            .application = history.application,
                            .incarnation = history.incarnation,
                        } };
                    },
                    .voter_snapshot_info => {
                        if (req.slot.index != 1) return error.WrongSlot;
                        const snapshot = (try self.voterSnapshotAnchor()) orelse break :blk .handoff_snapshot_unavailable;
                        const config = self.log.config;
                        break :blk .{ .history_bound = .{ .index = snapshot.index, .hash = snapshot.hash, .application = config.application, .incarnation = config.incarnation, .snapshot_base = config.snapshot_base } };
                    },
                    .history_lookup => {
                        const upper = if (inherited) (try self.log.inheritedHistory()).anchor.index else self.log.committed;
                        if (req.slot.index > upper) return error.WrongSlot;
                        const e = (try self.log.next(a, req.slot.index - 1)).?;
                        owned = e.content;
                        break :blk .{ .history_entry = .{ .epoch = e.slot.configuration, .content = .{ .value = e.value, .request = e.content.request, .bytes = e.content.bytes() } } };
                    },
                    .compacted_history_lookup, .voter_history_lookup => {
                        const entry = if (req.message == .voter_history_lookup)
                            try self.log.compactedVoterHistoryEntry(a, req.slot.index)
                        else if (inherited)
                            try self.log.compactedInheritedHistoryEntry(a, req.slot.index)
                        else
                            try self.log.compactedHistoryEntry(a, req.slot.index);
                        switch (entry.payload) {
                            .command => |command| {
                                owned = command;
                                break :blk .{ .history_entry = .{
                                    .epoch = entry.slot.configuration,
                                    .content = .{ .value = entry.value, .request = entry.request, .bytes = command.bytes() },
                                } };
                            },
                            .compacted => |identity| break :blk .{ .compacted_history_entry = .{
                                .epoch = entry.slot.configuration,
                                .value = entry.value,
                                .request = entry.request,
                                .identity = identity,
                            } },
                        }
                    },
                    .record => |r| {
                        const protection = self.io.swapCancelProtection(.blocked);
                        defer _ = self.io.swapCancelProtection(protection);
                        const reply = self.log.recordWithPredecessor(req.from, r.req, r.content, r.predecessor) catch |err| switch (err) {
                            error.MissingPredecessorPayload => break :blk .{ .prefix_needed = req.slot.index - 1 },
                            error.MissingPayload => break :blk .missing,
                            error.MissingCommittedPrefix => break :blk .{ .prefix_needed = self.log.committed + 1 },
                            else => return err,
                        };
                        break :blk .{ .vote = reply };
                    },
                    .learn => |c| {
                        const protection = self.io.swapCancelProtection(.blocked);
                        defer _ = self.io.swapCancelProtection(protection);
                        try self.log.catchUp(req.from, req.slot, c.value, c.request, c.bytes);
                        break :blk .ack;
                    },
                    .read_probe => break :blk .{ .read_bound = try self.log.readUpperBound() },
                    .capability_read_probe => |request| {
                        try self.requireReadCapabilities(request.required);
                        if (self.log.sealed != null) return error.ConfigurationSealed;
                        break :blk .{ .read_bound = try self.log.readUpperBound() };
                    },
                    .decoder_probe, .maintenance_probe => {
                        _ = try self.log.readUpperBound();
                        if (self.log.sealed != null) return error.ConfigurationSealed;
                        const available = req.message == .decoder_probe or !self.maintenance_draining;
                        break :blk .{ .decoder_version = if (available) self.config.decoder_version else 0 };
                    },
                    .statement_probe => {
                        _ = try self.log.readUpperBound();
                        if (self.log.sealed != null) return error.ConfigurationSealed;
                        break :blk .{ .statement_capability = @import("../common/data_raft_protocol.zig").mountedStatementDecoder(self.config.decoder_version, self.config.statement_decoder) };
                    },
                    .successor_plan_probe => {
                        _ = try self.log.readUpperBound();
                        break :blk .ack;
                    },
                    .lookup_range => |range| break :blk self.lookupRange(a, req.slot, range, &range_storage) catch |err| switch (err) {
                        error.SnapshotRequired => try self.prunedLookup(req.slot.index),
                        else => return err,
                    },
                    .candidate_range => |range| {
                        const msg = try self.lookupRange(a, req.slot, range, &range_storage);
                        if (msg != .undecided) break :blk msg;
                        const value = (try self.log.recordedValue(req.slot)) orelse break :blk .undecided;
                        owned = try self.log.fetch(a, value);
                        const payload = owned.?.bytes();
                        if (range.max_bytes < Wire.content_frame_overhead or payload.len > range.max_bytes - Wire.content_frame_overhead)
                            return error.FrameTooLarge;
                        break :blk .{ .content = .{ .value = value, .request = owned.?.request, .bytes = payload } };
                    },
                    .voter_history_range => |range| {
                        _ = try self.log.voterHistoryConfig();
                        break :blk try self.compactedHistoryRange(a, req.slot.index, self.log.committed, range, &range_storage, Log.compactedVoterHistoryEntry);
                    },
                    .compacted_history_range => |range| {
                        if (inherited) {
                            const upper = (try self.log.inheritedHistory()).anchor.index;
                            break :blk try self.compactedHistoryRange(a, req.slot.index, upper, range, &range_storage, Log.compactedInheritedHistoryEntry);
                        }
                        const upper = self.log.sealed orelse return error.ParentNotSealed;
                        break :blk try self.compactedHistoryRange(a, req.slot.index, upper, range, &range_storage, Log.compactedHistoryEntry);
                    },
                    .history_range => |range| {
                        const upper = if (inherited) (try self.log.inheritedHistory()).anchor.index else self.log.committed;
                        break :blk try self.historyRange(a, req.slot.index, upper, range, &range_storage);
                    },
                    .fetch, .lookup, .candidate => {
                        const decided = if (req.message == .fetch) null else try self.log.decision(req.slot);
                        const value = switch (req.message) {
                            .fetch => |value| value,
                            .lookup => decided orelse break :blk .undecided,
                            .candidate => decided orelse (try self.log.recordedValue(req.slot)) orelse break :blk .undecided,
                            else => unreachable,
                        };
                        owned = self.log.fetch(a, value) catch |err| switch (err) {
                            error.MissingPayload => if (req.message == .fetch) break :blk .missing else return err,
                            error.SnapshotRequired => if (req.message == .lookup) break :blk try self.prunedLookup(req.slot.index) else return err,
                            else => return err,
                        };
                        const c: Wire.Content = .{ .value = value, .request = owned.?.request, .bytes = owned.?.bytes() };
                        break :blk if (decided != null) .{ .learned = c } else .{ .content = c };
                    },
                    else => return error.UnexpectedPeerMessage,
                }
            };
            return Wire.encode(a, &key, self.config.max_frame_bytes, .{
                .from = req.to,
                .to = req.from,
                .slot = req.slot,
                .correlation = try Wire.tag(bytes),
                .message = message,
            });
        }

        fn handleLearnerSnapshot(self: *Self, a: std.mem.Allocator, bytes: []const u8, node: u64) ![]u8 {
            const transfer = transfer: {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                const image = self.learner_snapshot orelse return error.UnknownVoter;
                if (node == 0 or self.log.sealed != null or std.Io.Clock.now(.awake, self.io).nanoseconds >= image.expires_ns or
                    std.mem.indexOfScalar(u64, &image.learners, node) == null) return error.UnknownVoter;
                const key = Wire.learnerKey(self.log.config.handoffKey(self.config.key, node), image.plan);
                const req = try Wire.decode(&key, self.config.max_frame_bytes, bytes);
                if (req.message != .learner_snapshot_chunk or req.to != self.log.config.node or
                    !std.meta.eql(req.slot, try self.log.slot(image.index))) return error.WrongSlot;
                break :transfer .{
                    .key = key,
                    .request = req,
                    .image = try self.native_policy.openTransfer(self.io, image.dir, learner_snapshot_name),
                };
            };
            defer transfer.image.file.close(self.io);
            return self.encodeSnapshotChunk(a, transfer.request, &transfer.key, try Wire.tag(bytes), transfer.request.message.learner_snapshot_chunk, transfer.image, null);
        }

        // Called with the peer mutex held, including for archived pieces.
        fn authorizeSnapshot(self: *Self, a: std.mem.Allocator, req: Wire.Frame) !void {
            try self.log.authorizeHandoff(a, req.from);
            if (self.log.sealed.? != req.slot.index) return error.WrongSlot;
        }

        fn handoffSnapshotPin(self: *Self, a: std.mem.Allocator, req: Wire.Frame, limit: usize) !?Checkpoint.NativeSnapshotPin {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            try self.authorizeSnapshot(a, req);
            return self.pinSealedApplication(a, limit);
        }

        /// The peer mutex must be held while pinning the applied state.
        pub fn pinSealedApplication(self: *Self, a: std.mem.Allocator, limit: usize) !?Checkpoint.NativeSnapshotPin {
            const terminal = self.log.sealed orelse return null;
            const application = self.handoff_application orelse return null;
            const applied = try application.appliedIndex(self.log.config.group);
            if (applied == 0 or applied > terminal) return null;
            return application.pinNativeSnapshot(a, self.log, applied, limit) catch |err| switch (err) {
                error.ApplicationSnapshotUnavailable, error.ApplicationResultsUnavailable, error.SnapshotTooLarge, error.AppliedSnapshotIndexMismatch, error.NativeSnapshotRequired, error.StorageKernelOwnerUnavailable, error.StorageOwnerAdmissionPending, error.RaftApplyWriterUnavailable => null,
                else => err,
            };
        }

        fn retainedSnapshot(self: *Self, a: std.mem.Allocator, req: Wire.Frame, inherited: bool) !?Snapshot.TransferFile {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const location: struct { std.Io.Dir, []const u8 } = if (inherited) resolved: {
                const history = try self.log.inheritedHistory();
                if (history.anchor.index != req.slot.index) return error.WrongSlot;
                if (self.log.compacted_snapshot == null) return null;
                const application = self.handoff_application orelse return null;
                break :resolved .{ application.dir, compaction_snapshot_name };
            } else resolved: {
                try self.authorizeSnapshot(a, req);
                break :resolved .{ self.handoff_archive_dir orelse return null, archive_name };
            };
            return self.native_policy.openTransfer(self.io, location[0], location[1]) catch |err| switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
        }

        fn handleHandoffSnapshot(self: *Self, a: std.mem.Allocator, req: Wire.Frame, key: *const [32]u8, correlation: @TypeOf(@as(Wire.Frame, undefined).correlation), inherited: bool) ![]u8 {
            const limit = @min(req.message.handoff_snapshot, self.config.max_frame_bytes -| Wire.handoff_image_overhead, Wire.max_inline_handoff_snapshot_bytes);
            const image = if (inherited or self.handoff_archive_dir != null) blk: {
                const held = (try self.retainedSnapshot(a, req, inherited)) orelse break :blk null;
                const file = held.file;
                defer file.close(self.io);
                const length = try file.length(self.io);
                if (length > limit) break :blk null;
                const bytes = try a.alloc(u8, @intCast(length));
                errdefer a.free(bytes);
                if (try file.readPositionalAll(self.io, bytes, 0) != bytes.len) return error.InvalidApplicationSnapshot;
                try held.requireImage(bytes);
                break :blk bytes;
            } else if (try self.handoffSnapshotPin(a, req, limit)) |pin| blk: {
                defer pin.deinit();
                break :blk pin.materialize(self.config.key, limit) catch |err| switch (err) {
                    error.SnapshotTooLarge, error.ApplicationSnapshotUnavailable => null,
                    else => return err,
                };
            } else null;
            defer if (image) |bytes| a.free(bytes);
            return Wire.encode(a, key, self.config.max_frame_bytes, .{
                .from = req.to,
                .to = req.from,
                .slot = req.slot,
                .correlation = correlation,
                .message = if (image) |bytes| .{ .handoff_image = bytes } else .handoff_snapshot_unavailable,
            });
        }

        fn handoffArchive(self: *Self, a: std.mem.Allocator, req: Wire.Frame, inherited: bool) !?Snapshot.TransferFile {
            if (inherited or self.handoff_archive_dir != null) return self.retainedSnapshot(a, req, inherited);
            {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                try self.authorizeSnapshot(a, req);
            }
            const application = self.handoff_application orelse return null;
            const dir = application.dir;
            const chunk = req.message.handoff_snapshot_chunk;
            try self.handoff_archive_mutex.lock(self.io);
            defer self.handoff_archive_mutex.unlock(self.io);

            if (self.native_policy.openTransfer(self.io, dir, archive_name)) |archive| {
                return archive;
            } else |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            }
            if (chunk.offset != 0) return null;
            const limit: usize = @intCast(chunk.max_total);
            const pin = (try self.handoffSnapshotPin(a, req, limit)) orelse return null;
            defer pin.deinit();

            const file = try snapshot_files.create(self.io, dir, archive_partial, .replace);
            var transferred = false;
            defer if (!transferred) {
                snapshot_files.discardStaging(self.io, dir, archive_partial, file);
                file.close(self.io);
            };
            pin.writeFile(self.io, file, self.config.key, limit) catch |err| switch (err) {
                error.SnapshotTooLarge, error.ApplicationSnapshotUnavailable => return null,
                else => return err,
            };
            try file.sync(self.io);
            const publication = try snapshot_files.pinStaging(self.io, dir, archive_partial, file);
            const held = try self.native_policy.inspectTransfer(self.io, file);
            _ = try snapshot_files.moveStaging(self.io, dir, publication, dir, archive_name, .preserve);
            try fs.syncDirectoryHandlePortable(self.io, dir);
            transferred = true;
            return held;
        }

        fn handleHandoffChunk(self: *Self, a: std.mem.Allocator, req: Wire.Frame, key: *const [32]u8, correlation: @TypeOf(@as(Wire.Frame, undefined).correlation), inherited: bool) ![]u8 {
            const file = try self.handoffArchive(a, req, inherited);
            defer if (file) |archive| archive.file.close(self.io);
            return self.encodeSnapshotChunk(a, req, key, correlation, req.message.handoff_snapshot_chunk, file, null);
        }

        /// Only during startup, while holding the peer mutex, or after
        /// draining the router. Existing transfers retain their old file.
        pub fn selectCatalogSnapshot(self: *Self, source: ?*SnapshotFile) void {
            std.debug.assert(self.voter_snapshot_dir == null);
            const prior = self.catalog_snapshot;
            self.catalog_snapshot = if (source) |image| image.retain() else null;
            if (prior) |old| old.release();
        }

        fn voterSnapshotAnchor(self: *Self) !?@FieldType(Log.Compaction, "snapshot") {
            if ((self.voter_snapshot_dir == null and self.catalog_snapshot == null) or self.log.sealed != null) return null;
            _ = try self.log.voterHistoryConfig();
            return self.log.compacted_snapshot;
        }

        fn prunedLookup(self: *Self, index: u64) !Wire.Message {
            const snapshot = (try self.voterSnapshotAnchor()) orelse return error.SnapshotRequired;
            if (snapshot.index < index) return error.SnapshotRequired;
            return .{ .voter_snapshot_required = snapshot.index };
        }

        fn handleVoterSnapshotChunk(self: *Self, a: std.mem.Allocator, req: Wire.Frame, key: *const [32]u8, correlation: @TypeOf(@as(Wire.Frame, undefined).correlation)) ![]u8 {
            const voter = std.mem.indexOfScalar(u64, &self.log.config.members, req.from) orelse return error.UnknownVoter;
            const transfer = &self.voter_snapshot_transfers[voter];
            try transfer.mutex.lock(self.io);
            defer transfer.mutex.unlock(self.io);
            const now = std.Io.Clock.now(.awake, self.io).nanoseconds;
            if (transfer.image) |image| if (image.expires_ns <= now) transfer.close(self.io);
            const file = try self.openVoterSnapshot(transfer, req.slot.index, now);
            return self.encodeSnapshotChunk(a, req, key, correlation, req.message.voter_snapshot_chunk, file, transfer);
        }

        /// Pin one immutable image per requesting voter. The open file
        /// survives unlink after a newer catalog checkpoint is published.
        /// Lock order is the requesting voter's transfer, then the peer.
        fn openVoterSnapshot(self: *Self, transfer: *VoterSnapshotTransfer, index: u64, now: i96) !?Snapshot.TransferFile {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const snapshot = (try self.voterSnapshotAnchor()) orelse return null;
            if (transfer.image) |image| if (image.index == index) return image.source.transfer();
            if (snapshot.index != index) return null;
            const source: VoterSnapshotTransfer.Source = if (self.catalog_snapshot) |image|
                .{ .catalog = image.retain() }
            else
                .{ .data = self.native_policy.openTransfer(self.io, self.voter_snapshot_dir.?, compaction_snapshot_name) catch |err| switch (err) {
                    error.FileNotFound => return null,
                    else => return err,
                } };
            transfer.close(self.io);
            transfer.image = .{ .source = source, .index = index, .expires_ns = now + std.time.ns_per_min };
            return source.transfer();
        }

        /// Called by background maintenance outside the peer mutex.
        pub fn pruneVoterSnapshotTransfers(self: *Self) void {
            const now = std.Io.Clock.now(.awake, self.io).nanoseconds;
            for (&self.voter_snapshot_transfers) |*transfer| {
                if (!transfer.mutex.tryLock()) continue;
                defer transfer.mutex.unlock(self.io);
                if (transfer.image) |image| if (image.expires_ns <= now) transfer.close(self.io);
            }
        }

        /// The host has drained the peer route before destroying the mount.
        pub fn closeVoterSnapshotTransfers(self: *Self) void {
            for (&self.voter_snapshot_transfers) |*transfer| transfer.close(self.io);
        }

        fn encodeSnapshotChunk(self: *Self, a: std.mem.Allocator, req: Wire.Frame, key: *const [32]u8, correlation: @TypeOf(@as(Wire.Frame, undefined).correlation), chunk: Wire.SnapshotChunk, archive: ?Snapshot.TransferFile, transfer: ?*VoterSnapshotTransfer) ![]u8 {
            var owned: ?[]u8 = null;
            defer if (owned) |bytes| a.free(bytes);
            const message: Wire.Message = piece: {
                const held = archive orelse break :piece .handoff_snapshot_unavailable;
                const file = held.file;
                const total = try file.length(self.io);
                const len = @min(chunk.limit, self.config.max_frame_bytes -| Wire.handoff_piece_overhead, total -| chunk.offset);
                if (total > chunk.max_total or len == 0) break :piece .handoff_snapshot_unavailable;
                var id: @TypeOf(correlation) = undefined;
                if (total < id.len or try file.readPositionalAll(self.io, &id, total - id.len) != id.len)
                    return error.InvalidApplicationSnapshot;
                try held.requireTrailer(total, id);
                if (chunk.image_id) |expected| if (!std.meta.eql(expected, id)) break :piece .handoff_snapshot_unavailable;
                const bytes = try a.alloc(u8, @intCast(len));
                owned = bytes;
                if (try file.readPositionalAll(self.io, bytes, chunk.offset) != bytes.len)
                    return error.InvalidApplicationSnapshot;
                break :piece .{ .handoff_snapshot_piece = .{ .image_id = id, .total = total, .offset = chunk.offset, .bytes = bytes } };
            };
            const encoded = try Wire.encode(a, key, self.config.max_frame_bytes, .{
                .from = req.to,
                .to = req.from,
                .slot = req.slot,
                .correlation = correlation,
                .message = message,
            });
            if (transfer) |pin| if (message == .handoff_snapshot_piece) {
                pin.sent(self.io, chunk.offset + message.handoff_snapshot_piece.bytes.len);
            };
            return encoded;
        }

        fn historyRange(self: *Self, a: std.mem.Allocator, first: u64, upper: u64, range: Wire.RangeRequest, out: *std.Io.Writer.Allocating) !Wire.Message {
            if (first > upper) return error.WrongSlot;
            const max_payload = @min(self.config.max_frame_bytes, range.max_bytes) -| Wire.range_frame_overhead;
            var index = first;
            var count: u8 = 0;
            while (count < range.limit) {
                const entry = (try self.log.next(a, index - 1)) orelse return error.IncompleteHandoff;
                defer entry.content.deinit(a);
                const content: Wire.Content = .{ .value = entry.value, .request = entry.content.request, .bytes = entry.content.bytes() };
                if (try Wire.HistoryRange.entrySize(content) > max_payload -| out.written().len) {
                    if (count == 0) return error.FrameTooLarge;
                    break;
                }
                try Wire.HistoryRange.writeEntry(&out.writer, entry.slot.configuration, content);
                count += 1;
                if (index == upper) break;
                index += 1;
            }
            return .{ .history_entries = .{ .count = count, .bytes = out.written() } };
        }

        fn compactedHistoryRange(self: *Self, a: std.mem.Allocator, first: u64, upper: u64, range: Wire.RangeRequest, out: *std.Io.Writer.Allocating, comptime readEntry: anytype) !Wire.Message {
            if (first > upper) return error.WrongSlot;
            const max_payload = @min(self.config.max_frame_bytes, range.max_bytes) -| Wire.range_frame_overhead;
            var index = first;
            var count: u8 = 0;
            while (count < range.limit) {
                const history = try readEntry(self.log, a, index);
                defer history.deinit(a);
                const entry: Wire.VoterHistoryEntry = .{
                    .epoch = history.slot.configuration,
                    .value = history.value,
                    .request = history.request,
                    .payload = switch (history.payload) {
                        .command => |command| .{ .command = command.bytes() },
                        .compacted => |identity| .{ .compacted = identity },
                    },
                };
                if (try Wire.VoterHistoryRange.entrySize(entry) > max_payload -| out.written().len) {
                    if (count == 0) return error.FrameTooLarge;
                    break;
                }
                try Wire.VoterHistoryRange.writeEntry(&out.writer, entry);
                count += 1;
                if (index == upper) break;
                index += 1;
            }
            return .{ .voter_history_entries = .{ .count = count, .bytes = out.written() } };
        }

        fn lookupRange(self: *Self, a: std.mem.Allocator, first: Log.SlotId, range: Wire.RangeRequest, out: *std.Io.Writer.Allocating) !Wire.Message {
            const max_payload = @min(self.config.max_frame_bytes, range.max_bytes) -| Wire.range_frame_overhead;
            var slot = first;
            var count: u8 = 0;
            while (count < range.limit) {
                const value = (try self.log.decision(slot)) orelse break;
                const payload = self.log.fetch(a, value) catch |err| {
                    if (err == error.SnapshotRequired and count != 0) break;
                    return err;
                };
                defer payload.deinit(a);
                const entry: Wire.Content = .{ .value = value, .request = payload.request, .bytes = payload.bytes() };
                if (try Wire.Range.entrySize(entry) > max_payload -| out.written().len) {
                    if (count == 0) return error.FrameTooLarge;
                    break;
                }
                try Wire.Range.writeEntry(&out.writer, entry);
                count += 1;
                if (slot.index >= self.log.committed) break;
                slot.index += 1;
            }
            return if (count == 0) .undecided else .{ .learned_range = .{ .count = count, .bytes = out.written() } };
        }

        fn send(self: *Self, request: http.HttpRequest) !http.HttpResponse {
            if (self.transport.supportsConcurrentRequests()) return self.transport.execute(self.alloc, request);
            try self.transport_mutex.lock(self.io);
            defer self.transport_mutex.unlock(self.io);
            return self.transport.execute(self.alloc, request);
        }

        fn sendFrame(self: *Self, request: http.HttpRequest, kind: std.meta.Tag(Wire.Message)) !http.HttpResponse {
            // A pooled connection can close before a complete probe reply.
            // Only these observations are safe to repeat after delivery. Keep
            // the original signed frame, nonce, voter, and remaining budget.
            switch (kind) {
                .read_probe, .capability_read_probe, .decoder_probe, .maintenance_probe, .successor_plan_probe => {},
                else => return self.send(request),
            }
            const budget = request.timeout_ms orelse return self.send(request);
            const deadline = std.Io.Clock.awake.now(self.io).nanoseconds + @as(i96, budget) * std.time.ns_per_ms;
            return self.send(request) catch |err| {
                if (err != error.UpstreamResponseTruncated) return err;
                try self.io.checkCancel();
                const remaining = @divFloor(deadline - std.Io.Clock.awake.now(self.io).nanoseconds, std.time.ns_per_ms);
                if (remaining <= 0) return err;
                var retry = request;
                retry.timeout_ms = @intCast(remaining);
                return self.send(retry);
            };
        }

        fn call(self: *Self, voter: usize, slot: Log.SlotId, message: Wire.Message) !Received {
            if (voter >= n) return error.UnknownVoter;
            const frame: Wire.Frame = .{ .from = self.log.config.node, .to = self.log.config.members[voter], .slot = slot, .message = message };
            const key = self.log.config.peerKey(self.config.key);
            const bytes = try Wire.encode(self.alloc, &key, self.config.max_frame_bytes, frame);
            defer self.alloc.free(bytes);
            var response: http.HttpResponse = if (voter == self.log.local)
                .{ .status = 200, .body = try self.handle(self.alloc, bytes) }
            else remote: {
                const resolved = if (self.config.peer_resolver) |resolver| try resolver.resolveHttpUri(self.alloc, slot.group, frame.to, route) else null;
                defer if (resolved) |uri| self.alloc.free(uri);
                const uri = resolved orelse self.config.endpoints[voter];
                if (uri.len == 0) return error.UnknownPeer;
                break :remote self.sendFrame(.{
                    .method = .POST,
                    .uri = uri,
                    .body = bytes,
                    .content_type = "application/octet-stream",
                    .max_response_bytes = self.config.max_frame_bytes,
                    .timeout_ms = self.config.request_timeout_ms,
                }, std.meta.activeTag(message)) catch |err| {
                    // Only transport failures count here. A response that
                    // fails frame or identity validation stays rejected.
                    if (message == .decoder_probe and @import("httpx").isRetryableTransportError(err))
                        return error.DecoderProbeUnavailable;
                    return err;
                };
            };
            errdefer response.deinit(self.alloc);
            if (response.status == 413) return error.FrameTooLarge;
            // A mounted voter can be recovering or retiring. A temporary
            // HTTP failure carries no evidence about its decoder version.
            if (message == .decoder_probe) switch (response.status) {
                408, 429, 502, 503, 504 => return error.DecoderProbeUnavailable,
                else => {},
            };
            if (response.status != 200) return error.PeerRequestFailed;
            const reply = try Wire.decode(&key, self.config.max_frame_bytes, response.body);
            try Wire.verifyResponse(frame, try Wire.tag(bytes), reply);
            return .{ .voter = voter, .response = response, .message = reply.message };
        }

        fn localContent(self: *Self, value: u256) !Log.Content {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.log.fetch(self.alloc, value);
        }

        fn remoteContent(self: *Self, voter: usize, slot: Log.SlotId, request: Wire.Message) !Received {
            return self.call(voter, slot, request) catch |err| switch (err) {
                // The local HTTP response cap can be smaller than the
                // authenticated peer frame budget. Retry only the requested
                // slot, with the same cap and response verification.
                error.FrameTooLarge, error.ResponseTooLarge => if (request == .candidate_range)
                    self.call(voter, slot, .candidate)
                else
                    err,
                else => err,
            };
        }

        // Worker admission is independent of voter availability. Keep
        // unstarted RPCs on the caller's stack and consume launched replies
        // first. If they suffice, no slow fallback runs on the critical path.
        // A queued vote retains its exact request, including its random draw.
        fn RemoteCalls(comptime rpc: anytype) type {
            return struct {
                const Calls = @This();
                const Args = std.meta.ArgsTuple(@TypeOf(rpc));
                const Event = union(enum) { reply: @typeInfo(@TypeOf(rpc)).@"fn".return_type.? };

                selected: std.Io.Select(Event),
                running: usize = 0,
                queued: [n - 1]Args = undefined,
                count: usize = 0,
                cursor: usize = 0,

                fn init(io: std.Io, buffer: *[n]Event) Calls {
                    return .{ .selected = .init(io, buffer) };
                }

                fn start(calls: *Calls, args: Args) void {
                    if (n == 1) unreachable;
                    calls.selected.concurrent(.reply, rpc, args) catch |err| switch (err) {
                        error.ConcurrencyUnavailable => {
                            calls.queued[calls.count] = args;
                            calls.count += 1;
                            return;
                        },
                    };
                    calls.running += 1;
                }

                fn next(calls: *Calls) std.Io.Cancelable!Event {
                    if (n == 1) unreachable;
                    if (calls.running != 0) {
                        calls.running -= 1;
                        return calls.selected.await();
                    }
                    try calls.selected.io.checkCancel();
                    std.debug.assert(calls.cursor < calls.count);
                    const args = calls.queued[calls.cursor];
                    calls.cursor += 1;
                    return .{ .reply = @call(.auto, rpc, args) };
                }
            };
        }

        /// A cold replica knows a quorum has touched a slot, but it may not
        /// know which voter still holds the bytes. Race authenticated replies
        /// so a silent voter cannot hold up repair from a responsive one.
        fn firstRemoteContent(self: *Self, slot: Log.SlotId, request: Wire.Message) !?Received {
            std.debug.assert(request == .fetch or request == .candidate or request == .candidate_range);
            const Calls = RemoteCalls(remoteContent);
            var events: [n]Calls.Event = undefined;
            var calls = Calls.init(self.io, &events);
            defer while (calls.selected.cancel()) |event| {
                var unused = event.reply catch continue;
                unused.response.deinit(self.alloc);
            };
            for (0..n) |voter| {
                if (voter != self.log.local) calls.start(.{ self, voter, slot, request });
            }
            for (1..n) |_| {
                var got = (try calls.next()).reply catch |err| switch (err) {
                    error.OutOfMemory, error.Canceled => return err,
                    else => continue,
                };
                if (got.message == .content or got.message == .learned or got.message == .learned_range) return got;
                got.response.deinit(self.alloc);
            }
            return null;
        }

        // Joining a canceled quorum read may interrupt an RPC or a lock wait.
        // Once a local WAL mutation starts, finish its durability boundary
        // before observing cancellation. A half-written vote poisons the WAL.
        fn lockForMutation(self: *Self) !std.Io.CancelProtection {
            try self.io.checkCancel();
            try self.mutex.lock(self.io);
            return self.io.swapCancelProtection(.blocked);
        }

        // Hold one mutation lock from the deadline and complete prefix check
        // until the local proposal starts. Never turn a late RPC failure into
        // evidence that the command was not submitted.
        fn lockForProposal(self: *Self, admission: ?AppliedPrefix, deadline_awake_ns: ?u64) !std.Io.CancelProtection {
            const protection = self.lockForMutation() catch |err| {
                if (deadline_awake_ns != null and err == error.Canceled) return error.ProposalNotStarted;
                return err;
            };
            errdefer self.unlockAfterMutation(protection);
            if (admission) |cut| try self.validateAppliedPrefixLocked(cut);
            try self.requireProposalTime(deadline_awake_ns);
            return protection;
        }

        fn requireProposalTime(self: *Self, deadline_awake_ns: ?u64) !void {
            const deadline = deadline_awake_ns orelse return;
            if (std.Io.Clock.now(.awake, self.io).nanoseconds >= deadline) return error.ProposalNotStarted;
        }

        fn unlockAfterMutation(self: *Self, previous: std.Io.CancelProtection) void {
            self.mutex.unlock(self.io);
            _ = self.io.swapCancelProtection(previous);
        }

        fn ensureContent(self: *Self, slot: Log.SlotId, value: u256) !void {
            var got = (try self.firstRemoteContent(slot, .{ .fetch = value })) orelse return error.PayloadUnavailable;
            defer got.response.deinit(self.alloc);
            const c = got.message.content;
            const protection = try self.lockForMutation();
            defer self.unlockAfterMutation(protection);
            try self.log.retain(value, c.request, c.bytes);
        }

        pub const Start = Log.ConditionalProposal;
        const StartedValue = struct { proposal: Start, requested_value: u256 };

        pub fn start(self: *Self, request_id: u128, bytes: []const u8) !Start {
            return (try self.startAfter(null, request_id, bytes, false)).proposal;
        }

        /// Validate local admission before retaining payload or contacting a voter.
        pub fn validateProposalSize(self: *const Self, bytes: usize) !void {
            if (self.config.max_frame_bytes < @max(Wire.vote_frame_size, Wire.record_with_content_overhead) or bytes > self.config.max_frame_bytes - Wire.record_with_content_overhead)
                return error.FrameTooLarge;
        }

        fn startAfter(self: *Self, prefix: ?u64, request_id: u128, bytes: []const u8, control: bool) !StartedValue {
            try self.validateProposalSize(bytes.len);
            const value = if (control) Log.sealDigest(bytes) else Log.digest(request_id, bytes);
            const protection = try self.lockForMutation();
            defer self.unlockAfterMutation(protection);
            return .{
                .proposal = try self.startLocked(prefix, request_id, bytes, control, value),
                .requested_value = value,
            };
        }

        fn startLocked(self: *Self, prefix: ?u64, request_id: u128, bytes: []const u8, control: bool, value: u256) !Start {
            if (control) if (self.log.sealed) |cut| {
                if ((try self.log.decision(try self.log.slot(cut))).? != value) return error.WrongSuccessor;
                if (prefix) |expected| if (cut - 1 != expected) return error.PrefixChanged;
                return .{ .committed = cut };
            };
            if (!control) {
                if (try self.log.receipt(request_id, value)) |index| {
                    if (prefix) |expected| if (index - 1 != expected) return error.PrefixChanged;
                    return .{ .committed = index };
                }
            }
            if (prefix) |expected| if (self.log.committed != expected) return error.PrefixChanged;
            if (self.log.sealed != null) return error.ConfigurationSealed;
            const index = try std.math.add(u64, self.log.committed, 1);
            return .{ .proposal = try self.log.proposeWithPayload(index, value, request_id, bytes) };
        }

        /// Each request belongs to one recorder and may be dispatched
        /// concurrently by the host. Slow-path messages carry only the vote
        /// unless the recorder explicitly asks for missing content.
        pub fn vote(self: *Self, voter: usize, req: Log.Request) !Log.Reply {
            const content = try self.initialContent(req.step, req.proposal.value);
            defer if (content) |c| c.deinit(self.alloc);
            return self.voteWithContent(voter, req, content, null);
        }

        fn initialContent(self: *Self, step: u64, value: u256) !?Log.Content {
            if (step != 4) return null;
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.loadInitialPayload(value);
        }

        fn loadInitialPayload(self: *Self, value: u256) !?Log.Content {
            return self.log.fetch(self.alloc, value) catch |err| switch (err) {
                error.MissingPayload => null,
                else => return err,
            };
        }

        fn voteWithContent(self: *Self, voter: usize, req: Log.Request, initial: ?Log.Content, predecessor: ?u256) !Log.Reply {
            var hint = predecessor;
            var fetched: ?Log.Content = null;
            defer if (fetched) |c| c.deinit(self.alloc);
            var remaining = self.config.max_prefix_entries_per_vote;
            while (true) {
                const value = req.proposal.value;
                const content = initial orelse fetched;
                const record: Wire.Record = .{
                    .req = req,
                    .content = if (content) |c| .{ .value = value, .request = c.request, .bytes = c.bytes() } else null,
                    .predecessor = hint,
                };
                hint = null;
                var got = self.call(voter, req.slot, .{ .record = record }) catch |err| switch (err) {
                    error.FrameTooLarge => {
                        if (record.predecessor == null) return err;
                        continue;
                    },
                    else => return err,
                };
                defer got.response.deinit(self.alloc);
                if (got.message == .vote) return got.message.vote;
                if (got.message == .prefix_needed) {
                    if (remaining == 0) return error.MissingCommittedPrefix;
                    remaining -= 1;
                    try self.announce(voter, got.message.prefix_needed);
                    continue;
                }
                if (content != null) return error.UnexpectedPeerMessage;
                fetched = self.localContent(value) catch |err| switch (err) {
                    error.MissingPayload => blk: {
                        try self.ensureContent(req.slot, value);
                        break :blk try self.localContent(value);
                    },
                    else => return err,
                };
            }
        }

        pub fn accept(self: *Self, p: *Log.Proposal, voter: usize, reply: Log.Reply) !Log.Action {
            if (voter >= n) return error.UnknownVoter;
            {
                const protection = try self.lockForMutation();
                defer self.unlockAfterMutation(protection);
                if (self.log.receive(p, self.log.config.members[voter], reply)) |result| return result else |err| {
                    if (err != error.MissingPayload) return err;
                }
            }
            try self.ensureContent(p.slot, p.decided.?);
            const protection = try self.lockForMutation();
            defer self.unlockAfterMutation(protection);
            return self.log.receive(p, self.log.config.members[voter], reply);
        }

        const VoteResult = struct { voter: usize, reply: anyerror!Log.Reply };
        fn remoteVote(self: *Self, voter: usize, req: Log.Request, content: ?Log.Content, predecessor: ?u256) VoteResult {
            return .{ .voter = voter, .reply = self.voteWithContent(voter, req, content, predecessor) };
        }

        fn predecessorDecision(self: *Self, slot: Log.SlotId) !?u256 {
            if (!self.log.config.ordered_membership or slot.index <= 1 or self.config.max_prefix_entries_per_vote == 0) return null;
            if (slot.index - 1 > self.log.committed) return null;
            var predecessor = slot;
            predecessor.index -= 1;
            return self.log.decision(predecessor) catch |err| switch (err) {
                error.HistoricalSlot => null,
                else => return err,
            };
        }

        /// Dispatch remote votes concurrently. All replies are correlated
        /// with their original requests; pending RPCs are cancelled and joined
        /// when a quorum advances the step. Keep local WAL I/O on the caller.
        pub fn round(self: *Self, p: *Log.Proposal, random: std.Random) !Log.Action {
            const Calls = RemoteCalls(remoteVote);
            // All first-step requests carry the same value, including when
            // their recorder priorities differ. Join every RPC before freeing
            // the shared, verified WAL frame.
            const predecessor, const content = prepare: {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                if (try self.log.completeKnownProposal(p)) |completed| return completed;
                const predecessor = try self.predecessorDecision(p.slot);
                break :prepare .{ predecessor, if (p.step == 4) try self.loadInitialPayload(p.proposal.value) else null };
            };
            defer if (content) |c| c.deinit(self.alloc);
            var buffer: [n]Calls.Event = undefined;
            var calls = Calls.init(self.io, &buffer);
            defer calls.selected.cancelDiscard();
            for (0..n) |peer| {
                if (peer == self.log.local) continue;
                const req = try p.request(peer, random);
                calls.start(.{ self, peer, req, content, predecessor });
            }
            const local = self.log.local;
            // The local recorder already has custody of the verified frame.
            const local_reply = self.voteWithContent(local, try p.request(local, random), null, null) catch |err| switch (err) {
                error.HistoricalSlot => {
                    // The local WAL can be replaced between preparing the
                    // round and voting. Its verified choice still settles it.
                    try self.mutex.lock(self.io);
                    defer self.mutex.unlock(self.io);
                    if (try self.log.completeKnownProposal(p)) |completed| return completed;
                    return err;
                },
                else => return err,
            };
            const action = try self.accept(p, local, local_reply);
            if (action != .wait) return action;
            for (1..n) |_| {
                const result = (try calls.next()).reply;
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
            return self.submitValue(request_id, bytes, random, step_budget, false);
        }

        /// Bind the mounted projection and per-call work limits. A proposer
        /// can lose its attempted slot, so it returns an accepted index only
        /// once the exact command has a decision. Application is independent.
        pub fn Writer(comptime Sink: type) type {
            return struct {
                peer: *Self,
                sink: *Sink,
                max_rounds: usize,
                max_entries: usize,

                pub fn write(self: *@This(), comptime guarantee: replicated.Guarantee, command: replicated.Command) !replicated.Receipt(guarantee) {
                    if (guarantee == .result) {
                        if (comptime !@hasDecl(Sink, "commandResult")) return error.ApplicationResultsUnavailable;
                        if (!self.sink.supportsCommandResults()) return error.ApplicationResultsUnavailable;
                    }
                    const entropy: std.Random.IoSource = .{ .io = self.peer.io };
                    const index = try self.peer.submit(command.request_id, command.bytes, entropy.interface(), self.max_rounds);
                    switch (guarantee) {
                        .accepted => return .{ .accepted_index = index },
                        .committed => return .{ .committed_index = index },
                        .applied, .result => try self.peer.applyThrough(index, self.sink, self.max_entries),
                    }
                    if (guarantee == .applied) return .{ .applied_index = index };
                    return self.peer.commandResult(index, command.request_id, command.bytes, self.sink);
                }
            };
        }

        /// Decide the old epoch's final slot. A retry with the winning ordered
        /// membership returns the original cut, including after a restart.
        pub fn reconfigure(self: *Self, members: []const u64, random: std.Random, step_budget: usize) !u64 {
            if (!self.log.config.ordered_membership) return error.FixedConfiguration;
            const bytes = try Log.encodeSuccessor(self.alloc, try std.math.add(u64, self.log.config.epoch, 1), members);
            defer self.alloc.free(bytes);
            return self.submitValue(0, bytes, random, step_budget, true);
        }

        /// The caller passes the digest of a committed catalog plan. A
        /// surviving quorum must understand the plan-bearing terminal record.
        pub fn reconfigurePlanned(self: *Self, members: []const u64, plan: [32]u8, random: std.Random, step_budget: usize) !u64 {
            if (!self.log.config.ordered_membership) return error.FixedConfiguration;
            const bytes = try Log.encodePlannedSuccessor(self.alloc, try std.math.add(u64, self.log.config.epoch, 1), members, plan);
            defer self.alloc.free(bytes);
            try self.validateProposalSize(bytes.len);
            {
                const protection = try self.lockForMutation();
                defer self.unlockAfterMutation(protection);
                if (self.log.sealed) |cut| {
                    if ((try self.log.decision(try self.log.slot(cut))).? != Log.sealDigest(bytes)) return error.WrongSuccessor;
                    return cut;
                }
            }
            var capable: usize = 1;
            for (0..n) |voter| {
                if (capable > n / 2) break;
                if (voter == self.log.local) continue;
                var nonce: [32]u8 = undefined;
                try self.io.randomSecure(&nonce);
                var got = self.call(voter, try self.log.slot(1), .{ .successor_plan_probe = nonce }) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => continue,
                };
                got.response.deinit(self.alloc);
                capable += 1;
            }
            if (capable <= n / 2) return error.SuccessorPlanQuorumUnavailable;
            return self.submitValue(0, bytes, random, step_budget, true);
        }

        fn submitValue(self: *Self, request_id: u128, bytes: []const u8, random: std.Random, step_budget: usize, control: bool) !u64 {
            var steps: usize = 0;
            while (true) {
                var p = switch ((try self.startAfter(null, request_id, bytes, control)).proposal) {
                    .committed => |index| return index,
                    .proposal => |p| p,
                };
                while (steps < step_budget) {
                    steps += 1;
                    if (try self.round(&p, random) == .decide) break;
                } else return error.ProposalBudgetExhausted;
            }
        }

        /// Propose only at prefix + 1. A caller that authorized a command
        /// against that prefix must repeat its check if another command wins.
        pub fn submitAfter(self: *Self, prefix: u64, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize) !u64 {
            return self.submitValueAfter(prefix, request_id, bytes, random, max_rounds, false);
        }

        pub const FreshRequest = union(enum) { identified: u128, slot_bound: u64 };

        /// The caller owns a fresh, private request ID or slot nonce. Identified
        /// retries must use submitAfter so a prior attempt is never ruled out here.
        /// Keep the binding check and the start of a new proposal under one
        /// lock. If an earlier writer has bound this slot, only help that
        /// writer. No bytes for the new request reach the WAL or the wire.
        pub fn submitFreshAfter(self: *Self, prefix: u64, request: FreshRequest, bytes: []const u8, random: std.Random, max_rounds: usize, submitted: ?*bool, deadline_awake_ns: ?u64) !u64 {
            try self.validateProposalSize(bytes.len);
            const index = try std.math.add(u64, prefix, 1);
            const value = switch (request) {
                .identified => |id| Log.digest(id, bytes),
                .slot_bound => |nonce| Log.slotBoundDigest(Log.slotBoundRequest(index, nonce), bytes),
            };
            const prior = if (submitted) |sent| sent.* else false;
            var helping = false;
            const started: Start = blk: {
                const protection = try self.lockForProposal(null, deadline_awake_ns);
                defer self.unlockAfterMutation(protection);
                if (self.log.committed != prefix) return error.PrefixChanged;
                if (self.log.sealed != null) return error.ConfigurationSealed;
                if (try self.log.resumePreferred(index)) |bound| {
                    if (bound.proposal.value != value) {
                        helping = true;
                        break :blk .{ .proposal = bound };
                    }
                }
                // Looking up a preferred value can touch cold storage with
                // cancellation masked. Check again before binding this ID.
                try self.requireProposalTime(deadline_awake_ns);
                if (submitted) |sent| sent.* = true;
                break :blk switch (request) {
                    .identified => |id| self.startLocked(prefix, id, bytes, false, value) catch |err| {
                        if (err == error.PrefixChanged) if (submitted) |sent| {
                            sent.* = prior;
                        };
                        return err;
                    },
                    .slot_bound => |nonce| switch (try self.log.proposeSlotBoundAfter(prefix, nonce, bytes)) {
                        .committed => |at| .{ .committed = at },
                        .proposal => |proposal| .{ .proposal = proposal.pending },
                    },
                };
            };
            const result: anyerror!u64 = self.finishAfter(started, value, random, max_rounds) catch |err|
                self.resolveInterruptedFreshDecision(index, value, err);
            const chosen = result catch |err| {
                if (err == error.PrefixChanged) if (submitted) |sent| {
                    sent.* = prior;
                };
                if (helping) switch (err) {
                    error.ProposalBudgetExhausted, error.QuorumUnavailable, error.PayloadUnavailable => return error.ProposalNotStarted,
                    else => {},
                };
                return err;
            };
            if (submitted) |sent| sent.* = true;
            return chosen;
        }

        /// Only a private, single-slot attempt can use a different decision
        /// as proof of non-application. A failed vote can race an announcement
        /// or catch-up. Inspect only an already durable local decision, never
        /// wait for the driver or submit a replacement command here.
        pub fn resolveInterruptedFreshDecision(self: *Self, index: u64, value: u256, err: anyerror) anyerror!u64 {
            switch (err) {
                error.Canceled, error.QuorumUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted => {},
                else => return err,
            }
            if (!self.mutex.tryLock()) return err;
            defer self.mutex.unlock(self.io);
            const position = self.log.committedPosition(index) catch return err;
            if (position.epoch != self.log.config.epoch) return err;
            if (position.value != value) return error.PrefixChanged;
            return index;
        }

        /// Submit within the authenticated key's original shard and
        /// incarnation. The log checks expiry at the slot that can execute.
        pub fn submitWindowedAfter(self: *Self, prefix: u64, key: WindowedKey, bytes: []const u8, random: std.Random, max_rounds: usize) !u64 {
            try self.validateProposalSize(bytes.len);
            const started = blk: {
                const protection = try self.lockForMutation();
                defer self.unlockAfterMutation(protection);
                break :blk try self.log.proposeWindowedAfter(prefix, key, bytes);
            };
            return self.finishPayloadAfter(started, random, max_rounds);
        }

        /// Propose an internal command identified by its exact position and
        /// a distinct invocation nonce. A retry never moves to a newer slot.
        pub fn submitSlotBoundAfter(self: *Self, prefix: u64, nonce: u64, bytes: []const u8, random: std.Random, max_rounds: usize) !u64 {
            return self.submitSlotBoundAfterUntil(prefix, nonce, bytes, random, max_rounds, null);
        }

        /// A queued row can expire while waiting for the replica lock. Only
        /// this gate, before retaining the payload or voting, can attest that
        /// this invocation never started. The deadline uses this peer's awake
        /// clock, including when the table catalog runs on a different clock.
        pub fn submitSlotBoundAfterUntil(self: *Self, prefix: u64, nonce: u64, bytes: []const u8, random: std.Random, max_rounds: usize, deadline_awake_ns: ?u64) !u64 {
            try self.validateProposalSize(bytes.len);
            const started = blk: {
                const protection = try self.lockForProposal(null, deadline_awake_ns);
                defer self.unlockAfterMutation(protection);
                break :blk try self.log.proposeSlotBoundAfter(prefix, nonce, bytes);
            };
            return self.finishPayloadAfter(started, random, max_rounds);
        }

        fn finishPayloadAfter(self: *Self, started: Log.ConditionalPayloadProposal, random: std.Random, max_rounds: usize) !u64 {
            return switch (started) {
                .committed => |index| index,
                .proposal => |proposal| self.finishAfter(.{ .proposal = proposal.pending }, proposal.requested_value, random, max_rounds),
            };
        }

        /// Seal only the prefix covered by the host's authorized return plan.
        /// A competing command advances the prefix and invalidates that plan.
        pub fn sealForRaft(self: *Self, plan: Log.RaftReturn, random: std.Random, max_rounds: usize) !u64 {
            if (!self.log.config.ordered_membership) return error.FixedConfiguration;
            const bytes = try plan.encode(try std.math.add(u64, self.log.config.epoch, 1));
            return self.submitValueAfter(plan.cut - 1, 0, &bytes, random, max_rounds, true);
        }

        pub fn approvedRaftReturnCut(self: *Self, cut: u64, digest: [32]u8) !?u64 {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            if (self.log.sealed == null) {
                if (cut == 0 or self.log.committed != cut - 1) return error.PrefixChanged;
                return null;
            }
            const terminal = try self.log.raftReturn(self.alloc);
            if (terminal.cut != cut or !std.mem.eql(u8, &terminal.plan_digest, &digest)) return error.WrongSuccessor;
            return terminal.cut;
        }

        /// The approved roster, application, incarnation and prefix must
        /// still match while admitting the terminal decision.
        pub fn sealApprovedRaftReturn(self: *Self, plan: raft_handoff.ReturnPlan, digest: [32]u8, random: std.Random, max_rounds: usize) !u64 {
            if (!std.mem.eql(u8, &digest, &try plan.digest())) return error.ConflictingHandoff;
            const bytes = try (Log.RaftReturn{ .cut = plan.cut, .plan_digest = digest }).encode(try std.math.add(u64, plan.source_epoch, 1));
            try self.validateProposalSize(bytes.len);
            const value = Log.sealDigest(&bytes);
            const started = blk: {
                const protection = try self.lockForMutation();
                defer self.unlockAfterMutation(protection);
                const cfg = self.log.config;
                const incarnation = cfg.incarnation orelse return error.ConflictingHandoff;
                if (plan.protected_native) {
                    if (plan.image_source != cfg.node) return error.InvalidHandoffPlan;
                    try plan.requireCapture(raft_handoff.voterKey(self.config.key, cfg.group, cfg.node));
                }
                if (!cfg.ordered_membership or cfg.group != plan.source_group or cfg.epoch != plan.source_epoch or
                    cfg.application != plan.source_application or !std.mem.eql(u8, &incarnation, &plan.source_incarnation) or
                    !std.mem.eql(u64, &cfg.members, plan.source_voters))
                    return error.ConflictingHandoff;
                const prefix = plan.cut - 1;
                if ((self.log.sealed == null and self.log.committed != prefix) or
                    (self.log.sealed != null and self.log.sealed.? != plan.cut)) return error.PrefixChanged;
                if (!std.mem.eql(u8, &try self.log.prefixHash(prefix), &plan.prefix_hash)) return error.ConflictingHandoff;
                break :blk try self.startLocked(prefix, 0, &bytes, true, value);
            };
            return self.finishAfter(started, value, random, max_rounds);
        }

        pub fn draftRaftReturn(self: *Self, application: anytype, destination: return_export.Destination, limits: return_export.Limits) !return_export.Draft {
            const capture = blk: {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                break :blk try return_export.pin(self.alloc, self.log, application, destination, limits.entries);
            };
            const plan = capture.draft.plan;
            const key = if (plan.protected_native) raft_handoff.voterKey(self.config.key, plan.source_group, plan.image_source.?) else null;
            return capture.materializeForSource(limits.snapshot_bytes, key);
        }

        /// Verify the sealed log, application image and local receipts under
        /// the same lock as ordered application.
        pub fn attestRaftReturn(self: *Self, plan: raft_handoff.ReturnPlan, application: anytype, snapshot: []const u8, rows: []const raft_handoff.ReplayReceipt, key: [32]u8) !raft_handoff.Receipt {
            return self.attestRaftReturnImage(plan, application, .{ .bytes = snapshot }, rows, key);
        }

        pub fn attestRaftReturnImage(self: *Self, plan: raft_handoff.ReturnPlan, application: anytype, snapshot: @import("../replication/return_image.zig").Image, rows: []const raft_handoff.ReplayReceipt, key: [32]u8) !raft_handoff.Receipt {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return plan.attestImage(self.alloc, self.log, application, snapshot, rows, key);
        }

        pub fn attestApprovedRaftReturnImage(self: *Self, plan: raft_handoff.ReturnPlan, application: anytype, rows: []const raft_handoff.ReplayReceipt, key: [32]u8) !raft_handoff.Receipt {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return plan.attestApprovedImage(self.alloc, self.log, application, rows, key);
        }

        pub fn attestRaftReturnWitness(self: *Self, plan: raft_handoff.ReturnPlan, application: anytype, rows: []const raft_handoff.ReplayReceipt, key: [32]u8) !raft_handoff.Receipt {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return plan.attestWitness(self.alloc, self.log, application, rows, key);
        }

        fn submitValueAfter(self: *Self, prefix: u64, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize, control: bool) !u64 {
            const started = try self.startAfter(prefix, request_id, bytes, control);
            return self.finishAfter(started.proposal, started.requested_value, random, max_rounds);
        }

        fn finishAfter(self: *Self, started: Start, expected: u256, random: std.Random, max_rounds: usize) !u64 {
            var proposal = switch (started) {
                .committed => |index| return index,
                .proposal => |p| p,
            };
            for (0..max_rounds) |attempt| {
                const action = self.round(&proposal, random) catch |err| switch (err) {
                    error.QuorumUnavailable => {
                        if (attempt + 1 == max_rounds) return err;
                        // Keep the exact slot, value, and per-recorder priorities.
                        // A missing reply can hide a durable vote for this round.
                        try self.io.sleep(.fromMilliseconds(10), .awake);
                        continue;
                    },
                    else => return err,
                };
                if (action == .decide) {
                    if (action.decide != expected) return error.PrefixChanged;
                    return proposal.slot.index;
                }
            }
            return error.ProposalBudgetExhausted;
        }

        /// Acknowledge the exact request after its effects are durable in the
        /// local sink. Retrying after a lost commit or apply response uses the
        /// original receipt and resumes at the sink's own durable cursor.
        pub fn submitApplied(self: *Self, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize, sink: anytype, max_entries: usize) !u64 {
            const index = try self.submit(request_id, bytes, random, max_rounds);
            try self.applyThrough(index, sink, max_entries);
            return index;
        }

        /// An applied command can have a deterministic semantic rejection.
        /// Return that original result on every retry, including after reopen.
        pub fn submitResult(self: *Self, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize, sink: anytype, max_entries: usize) !u64 {
            const index = try self.submit(request_id, bytes, random, max_rounds);
            return self.applicationResult(index, Log.digest(request_id, bytes), sink, max_entries);
        }

        /// Bind a local effect to the prefix that authorized it and wait for
        /// its durable semantic outcome before returning to the recovery worker.
        pub fn submitResultAfter(self: *Self, prefix: u64, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize, sink: anytype, max_entries: usize) !u64 {
            const index = try self.submitAfter(prefix, request_id, bytes, random, max_rounds);
            return self.applicationResult(index, Log.digest(request_id, bytes), sink, max_entries);
        }

        /// Wait for the durable result of an invocation bound to its executing
        /// slot. Recovery uses the operation's state-machine record.
        pub fn submitSlotBoundResultAfter(self: *Self, prefix: u64, nonce: u64, bytes: []const u8, random: std.Random, max_rounds: usize, sink: anytype, max_entries: usize) !u64 {
            const index = try self.submitSlotBoundAfter(prefix, nonce, bytes, random, max_rounds);
            return self.applicationResult(index, Log.slotBoundDigest(Log.slotBoundRequest(index, nonce), bytes), sink, max_entries);
        }

        /// A predecessor authorized by a native visibility observation.
        /// The voter receiving a retry may differ, but the ordered roster,
        /// application, parent, snapshot base and incarnation must match.
        /// Internal only. This is not a transferable authorization token.
        pub const AppliedPrefix = struct {
            config: Log.Config,
            cut: FrozenPrefix,
        };

        /// Call from readSnapshot's capture while the peer lock protects
        /// both application progress and the prefix chain.
        pub fn appliedPrefixLocked(self: *Self, index: u64) !AppliedPrefix {
            return .{ .config = self.log.config, .cut = .{ .index = index, .hash = try self.log.prefixHash(index) } };
        }

        /// Called under the snapshot lock. A compacted log still has the
        /// ordered digest and original epoch. A snapshot anchor by itself
        /// does not prove execution of a particular command.
        pub fn executedPrefixLocked(self: *Self, applied: u64, epoch: u64, index: u64, command: []const u8) !AppliedPrefix {
            if (index == 0 or index > applied or applied > self.log.committed) return error.PrefixChanged;
            const slot = try self.log.executedCommand(index, command) orelse return error.PrefixChanged;
            if (slot.epoch != epoch or epoch != self.log.config.epoch) return error.PrefixChanged;
            return self.appliedPrefixLocked(index);
        }

        /// Compare the complete admitted history in the same critical
        /// section that starts the proposal. An exact receipt can win after
        /// later slots, but a new command may only win at the original slot.
        /// A replacement voter must readSnapshot before replay. Local lag
        /// alone says nothing about whether the admitted history changed.
        pub fn submitAtPrefix(self: *Self, admission: AppliedPrefix, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize, sink: anytype, max_entries: usize) !AppliedPrefix {
            const index = try self.chooseAtPrefix(admission, request_id, bytes, random, max_rounds);
            return self.applyChosenPrefix(index, Log.digest(request_id, bytes), sink, max_entries);
        }

        /// Internal transitions recover from their projection at a verified
        /// prefix. They need the same authorization and proof of application
        /// as a keyed write, without a permanent client lookup entry.
        pub fn submitSlotBoundAtPrefix(self: *Self, admission: AppliedPrefix, nonce: u64, bytes: []const u8, random: std.Random, max_rounds: usize, sink: anytype, max_entries: usize) !AppliedPrefix {
            const index = try self.chooseSlotBoundAtPrefix(admission, nonce, bytes, random, max_rounds);
            return self.applyChosenPrefix(index, Log.slotBoundDigest(Log.slotBoundRequest(index, nonce), bytes), sink, max_entries);
        }

        fn applyChosenPrefix(self: *Self, index: u64, value: u256, sink: anytype, max_entries: usize) !AppliedPrefix {
            try self.applyThrough(index, sink, max_entries);
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const applied = try self.appliedPrefixLocked(index);
            try sink.checkResult(self.log.config.group, index, value, applied.cut.hash);
            return applied;
        }

        /// Bind the chosen slot under structural admission. Callers must
        /// release that admission before applying and checking the result.
        pub fn chooseAtPrefix(self: *Self, admission: AppliedPrefix, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize) !u64 {
            return self.chooseAtPrefixUntil(admission, request_id, bytes, random, max_rounds, null);
        }

        pub fn chooseAtPrefixUntil(self: *Self, admission: AppliedPrefix, request_id: u128, bytes: []const u8, random: std.Random, max_rounds: usize, deadline_awake_ns: ?u64) !u64 {
            try self.validateProposalSize(bytes.len);
            const value = Log.digest(request_id, bytes);
            const started = blk: {
                const protection = try self.lockForProposal(admission, deadline_awake_ns);
                defer self.unlockAfterMutation(protection);
                break :blk try self.startLocked(admission.cut.index, request_id, bytes, false, value);
            };
            return self.finishAfter(started, value, random, max_rounds);
        }

        fn validateAppliedPrefixLocked(self: *Self, admission: AppliedPrefix) !void {
            var expected = admission.config;
            expected.node = self.log.config.node;
            if (!std.meta.eql(expected, self.log.config)) return error.PrefixChanged;
            if (admission.cut.index > self.log.committed) return error.MissingCommittedPrefix;
            const hash = self.log.prefixHash(admission.cut.index) catch |err| switch (err) {
                error.SnapshotRequired => return error.PrefixChanged,
                else => return err,
            };
            if (!std.mem.eql(u8, &hash, &admission.cut.hash)) return error.PrefixChanged;
        }

        pub fn chooseSlotBoundAtPrefix(self: *Self, admission: AppliedPrefix, nonce: u64, bytes: []const u8, random: std.Random, max_rounds: usize) !u64 {
            return self.chooseSlotBoundAtPrefixUntil(admission, nonce, bytes, random, max_rounds, null);
        }

        pub fn chooseSlotBoundAtPrefixUntil(self: *Self, admission: AppliedPrefix, nonce: u64, bytes: []const u8, random: std.Random, max_rounds: usize, deadline_awake_ns: ?u64) !u64 {
            return self.choosePayloadAtPrefix(admission, nonce, bytes, random, max_rounds, deadline_awake_ns);
        }

        pub fn chooseWindowedAtPrefixUntil(self: *Self, admission: AppliedPrefix, key: WindowedKey, bytes: []const u8, random: std.Random, max_rounds: usize, deadline_awake_ns: ?u64) !u64 {
            return self.choosePayloadAtPrefix(admission, key, bytes, random, max_rounds, deadline_awake_ns);
        }

        fn choosePayloadAtPrefix(self: *Self, admission: AppliedPrefix, key: anytype, bytes: []const u8, random: std.Random, max_rounds: usize, deadline_awake_ns: ?u64) !u64 {
            try self.validateProposalSize(bytes.len);
            const started = blk: {
                const protection = try self.lockForProposal(admission, deadline_awake_ns);
                defer self.unlockAfterMutation(protection);
                break :blk try switch (@TypeOf(key)) {
                    WindowedKey => self.log.proposeWindowedAfter(admission.cut.index, key, bytes),
                    u64 => self.log.proposeSlotBoundAfter(admission.cut.index, key, bytes),
                    else => @compileError("unsupported prefix identity"),
                };
            };
            return self.finishPayloadAfter(started, random, max_rounds);
        }

        /// Read the journal for an exact, locally completed command under the
        /// same lock used to publish and validate the application checkpoint.
        pub fn commandResult(self: *Self, index: u64, request_id: u128, bytes: []const u8, sink: anytype) !replicated.CommandResult {
            return self.commandResultByDigest(index, Log.digest(request_id, bytes), sink);
        }

        /// A timed-out caller may still have a completed application receipt.
        /// Do not queue behind an active apply or attempt to advance the log.
        pub fn tryCommandResult(self: *Self, index: u64, request_id: u128, bytes: []const u8, sink: anytype) !replicated.CommandResult {
            return self.tryCommandResultByDigest(index, Log.digest(request_id, bytes), sink);
        }

        /// A windowed request also needs its live receipt. An archived
        /// application result cannot extend the retry window or cross an
        /// incarnation, even if the request ID and payload happen to match.
        pub fn tryWindowedCommandResult(self: *Self, index: u64, key: WindowedKey, bytes: []const u8, sink: anytype) !replicated.CommandResult {
            const digest = Log.windowedDigest(key.request, bytes);
            if (!self.mutex.tryLock()) return error.ReadUnavailable;
            defer self.mutex.unlock(self.io);
            const receipt = (try self.log.scopedWindowedReceipt(key)) orelse return error.ApplicationResultPending;
            if (receipt.index != index or receipt.value != digest) return error.WrongApplicationResult;
            return self.commandResultLocked(index, digest, sink);
        }

        pub fn trySlotBoundCommandResult(self: *Self, index: u64, nonce: u64, bytes: []const u8, sink: anytype) !replicated.CommandResult {
            const value = Log.slotBoundDigest(Log.slotBoundRequest(index, nonce), bytes);
            return self.tryCommandResultByDigest(index, value, sink);
        }

        fn tryCommandResultByDigest(self: *Self, index: u64, value: u256, sink: anytype) !replicated.CommandResult {
            if (!self.mutex.tryLock()) return error.ReadUnavailable;
            defer self.mutex.unlock(self.io);
            return self.commandResultLocked(index, value, sink);
        }

        pub fn slotBoundCommandResult(self: *Self, index: u64, nonce: u64, bytes: []const u8, sink: anytype) !replicated.CommandResult {
            const request = Log.slotBoundRequest(index, nonce);
            return self.commandResultByDigest(index, Log.slotBoundDigest(request, bytes), sink);
        }

        pub fn commandResultByDigest(self: *Self, index: u64, value: u256, sink: anytype) !replicated.CommandResult {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.commandResultLocked(index, value, sink);
        }

        fn commandResultLocked(self: *Self, index: u64, value: u256, sink: anytype) !replicated.CommandResult {
            return sink.commandResult(self.log.config.group, index, value, try self.log.prefixHash(index));
        }

        fn applicationResult(self: *Self, index: u64, value: u256, sink: anytype, max_entries: usize) !u64 {
            try self.applyThrough(index, sink, max_entries);
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            try sink.checkResult(self.log.config.group, index, value, try self.log.prefixHash(index));
            return index;
        }

        pub fn applyThrough(self: *Self, index: u64, sink: anytype, max_entries: usize) !void {
            var remaining = max_entries;
            while (true) switch (try self.advanceApplication(sink, index, &remaining)) {
                .ready => return,
                // The final cursor was checked under cancellation protection.
                // Do not reacquire the lock merely to learn that it reached
                // the requested slot. A later slot still needs its own turn.
                .advanced => |applied| if (applied == index) return,
                .missing => return error.MissingCommittedPrefix,
                .limit => return error.ApplyBudgetExhausted,
            };
        }

        pub const CommittedRequest = struct {
            index: u64,
            value: u256,
            fingerprint: ?request_identity.Digest,

            pub fn requireFingerprint(self: CommittedRequest, expected: request_identity.Digest) !void {
                const original = self.fingerprint orelse return error.RequestConflict;
                if (!std.meta.eql(original, expected)) return error.RequestConflict;
            }
        };

        pub fn archiveCompaction(snapshot: @FieldType(Log.Compaction, "snapshot"), key: [32]u8) Log.Compaction {
            return .{ .snapshot = snapshot, .key = key, .fingerprint = request_identity.fromAdmitted };
        }

        /// Read the first admitted request from the local durable prefix.
        /// Callers requiring current authority must first recover a quorum cut.
        pub fn committedRequest(self: *Self, alloc: std.mem.Allocator, request_id: u128) !?CommittedRequest {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const original = (try self.log.committedRequest(request_id)) orelse return null;
            return try self.requestWithFingerprint(alloc, original);
        }

        /// Call after recovering a quorum prefix for authoritative expiry.
        pub fn committedWindowedRequest(self: *Self, alloc: std.mem.Allocator, key: WindowedKey) !?CommittedRequest {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            const original = (try self.log.scopedWindowedReceipt(key)) orelse return null;
            return try self.requestWithFingerprint(alloc, original);
        }

        fn requestWithFingerprint(self: *Self, alloc: std.mem.Allocator, original: Log.RequestReceipt) !CommittedRequest {
            return .{
                .index = original.index,
                .value = original.value,
                .fingerprint = try self.log.requestFingerprint(alloc, original.value, request_identity.fromAdmitted),
            };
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
            if (got.message == .voter_snapshot_required) return error.SnapshotRequired;
            const c = got.message.learned;
            const protection = try self.lockForMutation();
            defer self.unlockAfterMutation(protection);
            try self.log.catchUp(self.log.config.members[from], slot, c.value, c.request, c.bytes);
            return true;
        }

        const LearnedBatch = struct {
            voter: usize,
            response: http.HttpResponse,
            range: Wire.Range,
            index: u64,

            fn init(got: Received, index: u64) LearnedBatch {
                return .{ .voter = got.voter, .response = got.response, .range = got.message.learned_range, .index = index };
            }

            fn take(self: *LearnedBatch, index: u64) !?Wire.Content {
                // Another follower or proposer may have advanced this prefix
                // while the RPC or a local application write was in flight.
                while (self.range.count != 0) {
                    const current = self.index;
                    const entry = (try self.range.next()).?;
                    if (self.range.count != 0) self.index += 1;
                    if (current == index) return entry;
                    std.debug.assert(current < index);
                }
                return null;
            }
        };

        fn rangeRequest(self: *const Self, limit: usize) Wire.RangeRequest {
            return .{
                .limit = @intCast(@min(Wire.max_range_entries, limit)),
                .max_bytes = @intCast(@min(self.config.max_frame_bytes, std.math.maxInt(u32))),
            };
        }

        fn fetchFollow(self: *Self, voter: usize, slot: Log.SlotId, remaining: usize) !Received {
            if (remaining > 1) {
                // Reserve budget to apply the fetched entries as well.
                const request: Wire.Message = .{ .lookup_range = self.rangeRequest(remaining / 2 + remaining % 2) };
                if (self.call(voter, slot, request)) |reply| return reply else |err| switch (err) {
                    error.FrameTooLarge, error.ResponseTooLarge => {},
                    else => return err,
                }
            }
            return self.call(voter, slot, .lookup);
        }

        pub const FollowStatus = enum { idle, more, unavailable, sealed, snapshot_required };

        /// Pull decided entries from one voter and apply the local contiguous
        /// prefix. Each fetched or applied entry consumes one unit of budget.
        /// The local voter only drains application work, including when all
        /// remote links are down. An undecided vote needs normal quorum repair.
        pub fn followOnce(self: *Self, voter: usize, sink: anytype, budget: usize) !FollowStatus {
            return self.followUntil(voter, sink, budget, null);
        }

        pub fn followUntil(self: *Self, voter: usize, sink: anytype, budget: usize, stopped: ?*const std.atomic.Value(bool)) !FollowStatus {
            if (voter >= n) return error.UnknownVoter;
            if (budget == 0) return error.InvalidFollowBudget;
            const Sink = @typeInfo(@TypeOf(sink)).pointer.child;
            var remaining = budget;
            var retained: ?Log.LearnedFrame = null;
            defer if (retained) |frame| frame.deinit();
            var batch: ?LearnedBatch = null;
            defer if (batch) |*pending| pending.response.deinit(self.alloc);
            // Keep a fresh WAL frame across a short writer handoff, even
            // for a single reply or the last entry in a learned range.
            // Successful entries do not reset the poll's wait budget.
            var retry_delay_ms: u8 = 0;
            var retries_left: u8 = 2;
            while (remaining > 0) {
                if (stopped) |flag| {
                    if (flag.load(.acquire)) return error.Canceled;
                }
                if (retry_delay_ms != 0) {
                    // The apply mutex and cancellation protection have
                    // both been released. Recheck the stop flag on wake.
                    try self.io.sleep(.fromMilliseconds(retry_delay_ms), .awake);
                    retry_delay_ms = 0;
                    continue;
                }
                const slot = blk: {
                    try self.mutex.lock(self.io);
                    defer self.mutex.unlock(self.io);
                    // Preserve the pre-seal application image while the
                    // terminal Raft return remains durable in the WAL.
                    const target = if (self.log.raftReturnCut()) |cut| cut - 1 else self.log.committed;
                    const progress = self.advanceApplicationLocked(sink, target, &remaining, if (retained) |*frame| frame else null) catch |err| {
                        // The sink has kept its durable cursor at the previous
                        // entry. Retry the same slot when owner admission opens.
                        if (@hasDecl(Sink, "isApplyRetryable") and sink.isApplyRetryable(err)) {
                            const pending_range = batch != null and batch.?.range.count != 0;
                            if (retries_left == 0 or (retained == null and !pending_range) or
                                (err != error.RaftApplyWriterUnavailable and err != error.StorageOwnerAdmissionPending))
                                return .unavailable;
                            retries_left -= 1;
                            retry_delay_ms = 2 - retries_left;
                            continue;
                        }
                        return err;
                    };
                    if (retained) |frame| {
                        frame.deinit();
                        retained = null;
                    }
                    switch (progress) {
                        .advanced => continue,
                        .ready => {},
                        .missing, .limit => unreachable,
                    }
                    if (self.log.sealed != null) return .sealed;
                    if (voter == self.log.local) return .idle;
                    break :blk try self.log.slot(try std.math.add(u64, self.log.committed, 1));
                };
                var content: ?Wire.Content = null;
                if (batch) |*pending| {
                    content = try pending.take(slot.index);
                    if (content == null) {
                        pending.response.deinit(self.alloc);
                        batch = null;
                    }
                }
                // Hold borrowed bytes until the local WAL mutation finishes.
                var single: ?http.HttpResponse = null;
                defer if (single) |*response| response.deinit(self.alloc);
                if (content == null) {
                    // Fetching this range has not changed the local WAL.
                    // Retry temporary memory pressure on the next poll.
                    var got = self.fetchFollow(voter, slot, remaining) catch |err| switch (err) {
                        error.Canceled => return err,
                        else => return .unavailable,
                    };
                    switch (got.message) {
                        .voter_snapshot_required => {
                            got.response.deinit(self.alloc);
                            return .snapshot_required;
                        },
                        .undecided => {
                            got.response.deinit(self.alloc);
                            return .idle;
                        },
                        .learned => |entry| {
                            single = got.response;
                            content = entry;
                        },
                        .learned_range => {
                            batch = .init(got, slot.index);
                            content = (try batch.?.take(slot.index)).?;
                        },
                        else => unreachable,
                    }
                }
                const c = content.?;
                const protection = try self.lockForMutation();
                defer self.unlockAfterMutation(protection);
                retained = try self.log.catchUpRetained(self.log.config.members[voter], slot, c.value, c.request, c.bytes);
                remaining -= 1;
            }
            return .more;
        }

        fn probe(self: *Self, voter: usize, nonce: [32]u8, required: u64) anyerror!u64 {
            const message: Wire.Message = if (required == 0)
                .{ .read_probe = nonce }
            else
                .{ .capability_read_probe = .{ .nonce = nonce, .required = required } };
            var got = try self.call(voter, try self.log.slot(1), message);
            defer got.response.deinit(self.alloc);
            return got.message.read_bound;
        }

        /// An application capability is independent of the numeric decoder
        /// floor. A newer snapshot codec does not imply a new command handler.
        pub fn requireAllCapabilities(self: *Self, required: u64) !void {
            if (required == 0) return error.ReadCapabilityUnavailable;
            _ = try self.readQuorumWithLocal(null, required, true);
        }

        /// A storage callback may hold a lease needed by local apply. Never
        /// wait on the replica mutex or apply a prefix from this path.
        pub fn requireStorageReaders(self: *Self, required: u64) !void {
            if (required == 0) return error.ReadCapabilityUnavailable;
            _ = try self.runReadProbes(null, required, true, null, .storage);
        }

        /// Query one member using the normal authenticated read probe. Its
        /// response is a liveness hint, never a quorum proof.
        pub fn probeVoter(self: *Self, node: u64) !u64 {
            const voter = std.mem.indexOfScalar(u64, &self.log.config.members, node) orelse return error.UnknownVoter;
            var nonce: [32]u8 = undefined;
            try self.io.randomSecure(&nonce);
            return self.probe(voter, nonce, 0);
        }

        const ProbePurpose = enum { capability, proof_activation, maintenance };
        pub const DecoderSupport = enum { supported, incompatible, unavailable };

        fn probeDecoder(self: *Self, voter: usize, required: u16, purpose: ProbePurpose) !DecoderSupport {
            var nonce: [32]u8 = undefined;
            try self.io.randomSecure(&nonce);
            const message: Wire.Message = switch (purpose) {
                .capability, .proof_activation => .{ .decoder_probe = nonce },
                .maintenance => .{ .maintenance_probe = nonce },
            };
            var got = self.call(voter, try self.log.slot(1), message) catch |err| switch (err) {
                error.Canceled, error.OutOfMemory => return err,
                else => return .unavailable,
            };
            defer got.response.deinit(self.alloc);
            return if (got.message.decoder_version >= required) .supported else .incompatible;
        }

        /// A failed RPC provides no version evidence. Catalog operations
        /// negotiating a decoder floor may fall back only after a voter
        /// actually advertises an incompatible version.
        pub fn decoderSupport(self: *Self, required: u16) !DecoderSupport {
            if (required == 0) return .incompatible;
            const Calls = RemoteCalls(probeDecoder);
            var events: [n]Calls.Event = undefined;
            var calls = Calls.init(self.io, &events);
            defer calls.selected.cancelDiscard();
            for (0..n) |voter| {
                if (voter != self.log.local) calls.start(.{ self, voter, required, .capability });
            }
            // An explicit negative is conclusive. A timeout must neither
            // mask an incompatible peer nor count as a positive reply.
            var evidence = try self.probeDecoder(self.log.local, required, .capability);
            if (evidence == .incompatible) return .incompatible;
            for (1..n) |_| {
                switch (try (try calls.next()).reply) {
                    .incompatible => return .incompatible,
                    .unavailable => evidence = .unavailable,
                    .supported => {},
                }
            }
            return evidence;
        }

        /// An ordinary batch decoder does not imply timeline support.
        /// Require a fresh, exact profile on every configured voter before
        /// admitting a baseline. Older voters cannot answer this probe.
        pub fn requireStatementCapability(self: *Self) !void {
            const protocol = @import("../common/data_raft_protocol.zig");
            for (0..n) |voter| {
                var nonce: [32]u8 = undefined;
                try self.io.randomSecure(&nonce);
                var got = self.call(voter, try self.log.slot(1), .{ .statement_probe = nonce }) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => return error.ApplicationDecoderUnavailable,
                };
                defer got.response.deinit(self.alloc);
                if (!protocol.supportsStatementDecoder(got.message.statement_capability))
                    return error.ApplicationDecoderUnavailable;
            }
        }

        /// The local decoder ceiling is fixed for this process. Waiting for
        /// remote routes to open cannot change it.
        pub fn requireLocalDecoderVersion(self: *const Self, required: u16) !void {
            if (required == 0 or self.config.decoder_version < required) return error.ApplicationDecoderUnavailable;
        }

        /// Capability activation needs the entire protected membership.
        /// Callers still have to commit the activation in this configuration.
        /// An older binary, an unavailable member or a sealed log fails closed.
        pub fn requireDecoderVersion(self: *Self, required: u16) !void {
            if (try self.decoderSupport(required) != .supported) return error.ApplicationDecoderUnavailable;
        }

        /// Only an observed version mismatch can rule out initial proof
        /// activation. A missing voter requires a fresh admission attempt.
        pub fn requireProofDecoderVersion(self: *Self, required: u16) !void {
            try self.requireLocalDecoderVersion(required);
            switch (try self.decoderSupport(required)) {
                .supported => {},
                .incompatible => return error.ApplicationDecoderUnavailable,
                .unavailable => return error.DecoderProbeUnavailable,
            }
        }

        /// A capability already activated by all voters can keep operating
        /// with a majority that still advertises the required decoder.
        pub fn requireDecoderQuorum(self: *Self, required: u16) !void {
            return self.requireDecoderQuorumAmong(required, &self.log.config.members);
        }

        /// Preserve the distinction between a decoder mismatch and a voter
        /// which could not be observed. A missing probe is never a yes vote.
        pub fn requireProofDecoderQuorum(self: *Self, required: u16) !void {
            switch (try self.probeQuorum(required, &self.log.config.members, .proof_activation)) {
                .supported => {},
                .incompatible => return error.ApplicationDecoderUnavailable,
                .unavailable => return error.DecoderProbeUnavailable,
            }
        }

        /// Confirm a majority of the current configuration using only the
        /// supplied voters. Reconfiguration can exclude retiring voters.
        pub fn requireDecoderQuorumAmong(self: *Self, required: u16, eligible: []const u64) !void {
            if (try self.decoderQuorumSupportAmong(required, eligible) != .supported)
                return error.ApplicationDecoderUnavailable;
        }

        /// A live quorum takes precedence over negative replies from a
        /// minority. Without a quorum, distinguish a known decoder mismatch
        /// from a missing vote so callers can require independent evidence.
        pub fn decoderQuorumSupportAmong(self: *Self, required: u16, eligible: []const u64) !DecoderSupport {
            return self.probeQuorum(required, eligible, .capability);
        }

        fn probeQuorum(self: *Self, required: u16, eligible: []const u64, purpose: ProbePurpose) !DecoderSupport {
            try self.requireLocalDecoderVersion(required);
            const Calls = RemoteCalls(probeDecoder);
            var events: [n]Calls.Event = undefined;
            var calls = Calls.init(self.io, &events);
            defer calls.selected.cancelDiscard();
            var probes: usize = 0;
            for (self.log.config.members, 0..) |node, voter| {
                if (voter == self.log.local or std.mem.indexOfScalar(u64, eligible, node) == null) continue;
                calls.start(.{ self, voter, required, purpose });
                probes += 1;
            }
            if (try self.probeDecoder(self.log.local, required, .capability) != .supported)
                return error.ApplicationDecoderUnavailable;
            var ready: usize = @intFromBool(std.mem.indexOfScalar(u64, eligible, self.log.config.node) != null);
            var missing: usize = 0;
            var mismatch = false;
            for (0..probes) |_| {
                if (ready > n / 2) return .supported;
                switch (try (try calls.next()).reply) {
                    .supported => ready += 1,
                    .incompatible => mismatch = true,
                    .unavailable => missing += 1,
                }
            }
            if (ready > n / 2) return .supported;
            // Enrollment may conclude that a proof quorum is impossible only
            // when even all unavailable voters could not complete one.
            if (purpose == .proof_activation and ready + missing > n / 2) return .unavailable;
            return if (mismatch) .incompatible else .unavailable;
        }

        /// A draining voter keeps serving but stops counting toward other
        /// drains. Mark before issuing fresh probes. Among a set of
        /// overlapping drains, the last to mark cannot count the others.
        /// On success the owner must keep the mark until this peer unmounts.
        pub fn beginMaintenanceDrain(self: *Self) !void {
            {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                if (self.maintenance_draining) return error.MaintenanceDrainInProgress;
                self.maintenance_draining = true;
            }
            errdefer {
                self.mutex.lockUncancelable(self.io);
                self.maintenance_draining = false;
                self.mutex.unlock(self.io);
            }

            try self.checkMaintenanceQuorum();
        }

        pub fn endMaintenanceDrain(self: *Self) void {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            std.debug.assert(self.maintenance_draining);
            self.maintenance_draining = false;
        }

        /// A staging hint only. Cutover obtains a new proof after marking.
        pub fn checkMaintenanceQuorum(self: *Self) !void {
            // The only voter cannot leave a serving quorum behind.
            if (n == 1) return error.ApplicationDecoderUnavailable;
            var others: [n - 1]u64 = undefined;
            var count: usize = 0;
            for (self.log.config.members) |node| {
                if (node == self.log.config.node) continue;
                others[count] = node;
                count += 1;
            }
            if (try self.probeQuorum(self.config.maintenance_decoder_version orelse self.config.decoder_version, &others, .maintenance) != .supported)
                return error.ApplicationDecoderUnavailable;
        }

        fn readQuorum(self: *Self, required: u64, all: bool) !u64 {
            // Activated majorities already batch at the catalog gate, which
            // also verifies the activation generation. Keep all-voter probes
            // independent so a missing voter cannot stall ordinary reads.
            if (!self.config.batch_read_probes or (required != 0 and !all))
                return self.readQuorumWithLocal(null, required, all);
            const batch = if (all) &self.capability_probes else &self.read_probes;
            const unavailable = if (required == 0) error.QuorumUnavailable else error.ReadCapabilityUnavailable;
            const ticket = @import("read_ticket.zig").register(&batch.registered) orelse
                return self.readQuorumWithLocal(null, required, all);
            try batch.mutex.lock(self.io);
            defer batch.mutex.unlock(self.io);
            try self.io.checkCancel();
            if (ticket <= batch.through and batch.required == required) return batch.upper orelse unavailable;

            // Close membership BEFORE generating the probe nonce. A read
            // starting during this exchange must wait for a later exchange,
            // even if its caller has not yet observed a concurrent write.
            // Only the bound is shared. Each caller still repairs, applies,
            // and captures its own snapshot under the replica mutex.
            const through = batch.registered.load(.seq_cst);
            batch.rounds +|= 1;
            const preferred: ?*[n]bool = if (!all and required == 0 and n > 1) &batch.preferred else null;
            const upper: ?u64 = self.runReadProbes(null, required, all, preferred, .normal) catch |err| blk: {
                // Cancellation and resource failures belong to the caller.
                if (err != unavailable) return err;
                if (preferred) |hint| hint.* = @splat(false);
                break :blk null;
            };
            batch.required = required;
            batch.upper = upper;
            batch.through = through;
            return upper orelse unavailable;
        }

        // Bind capability evidence to this read, group and configuration.
        // Even a reachable majority cannot speak for an older voter. Reuse
        // the normal parallel probes so there is no second round or cache.
        fn readQuorumWithLocal(self: *Self, local_bound: ?u64, required: u64, all: bool) !u64 {
            return self.runReadProbes(local_bound, required, all, null, .normal);
        }

        const ReadReply = struct { voter: usize, upper: u64 };

        // Most reads can finish on the same warm connections. Launching
        // and then canceling a redundant HTTP request on every read tears
        // down those peers' TLS connections. Start the remaining probes
        // immediately on a failure, or after at most one short delay.
        const FirstProbes = struct {
            ready: std.Io.Event = .unset,
            pending: std.atomic.Value(usize) = .init(n / 2),
        };

        fn remoteReadProbe(self: *Self, voter: usize, nonce: [32]u8, required: u64, first: ?*FirstProbes) anyerror!ReadReply {
            const bound = self.probe(voter, nonce, required) catch |err| {
                if (first) |signal| signal.ready.set(self.io);
                return err;
            };
            if (first) |signal| {
                if (signal.pending.fetchSub(1, .release) == 1) signal.ready.set(self.io);
            }
            return .{ .voter = voter, .upper = bound };
        }

        fn requireReadCapabilities(self: *Self, required: u64) !void {
            if (self.config.read_capabilities & required != required) return error.ReadCapabilityUnavailable;
        }

        fn runReadProbes(self: *Self, local_bound: ?u64, required: u64, all: bool, preferred: ?*[n]bool, caller: enum { normal, storage }) !u64 {
            if (required != 0) {
                if (local_bound != null) return error.ReadCapabilityUnavailable;
                try self.requireReadCapabilities(required);
            }
            const local = if (caller == .storage) blk: {
                // A storage callback may itself hold the lease that apply
                // needs. Use the same recorder proof as a remote voter and
                // never wait for the mutex. Other contention stays busy.
                const upper = self.applying_vote_bound.load(.seq_cst);
                if (upper != 0) break :blk upper;
                if (!self.mutex.tryLock()) return error.ReadUnavailable;
                defer self.mutex.unlock(self.io);
                if (self.log.sealed != null) return error.ConfigurationSealed;
                break :blk try self.log.readUpperBound();
            } else local_bound;
            const needed: usize = if (all) n else n / 2 + 1;
            var nonce: [32]u8 = undefined;
            try self.io.randomSecure(&nonce);
            const Calls = RemoteCalls(remoteReadProbe);
            var events: [n]Calls.Event = undefined;
            var first: FirstProbes = .{};
            var calls = Calls.init(self.io, &events);
            defer calls.selected.cancelDiscard();
            const early: [n]bool = if (preferred) |hint| hint.* else @splat(false);
            std.debug.assert(!early[self.log.local]);
            for (early, 0..) |preferred_voter, voter| {
                if (preferred_voter) calls.start(.{ self, voter, nonce, required, &first });
            }
            // Under executor pressure a queued probe only runs in next().
            // Never park waiting for work that needs this thread to run.
            const wait_ms = @min(self.config.request_timeout_ms / 8, 4);
            if (calls.running == needed - 1 and calls.running != 0 and wait_ms != 0) {
                first.ready.waitTimeout(self.io, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(wait_ms) } }) catch |err| switch (err) {
                    error.Canceled => return err,
                    error.Timeout => {},
                };
            }
            if (preferred == null or first.pending.load(.acquire) != 0) {
                for (0..n) |voter| {
                    if (voter == self.log.local or early[voter]) continue;
                    calls.start(.{ self, voter, nonce, required, null });
                }
            }
            var upper = local orelse try self.probe(self.log.local, nonce, required);
            var replies: usize = 1;
            var responders: [n]bool = @splat(false);
            for (0..calls.running + calls.count) |_| {
                if (replies >= needed) break;
                const reply = (try calls.next()).reply catch |err| switch (err) {
                    error.OutOfMemory, error.Canceled => return err,
                    else => if (all) return error.ReadCapabilityUnavailable else continue,
                };
                upper = @max(upper, reply.upper);
                responders[reply.voter] = true;
                replies += 1;
            }
            if (replies < needed) return if (required == 0) error.QuorumUnavailable else error.ReadCapabilityUnavailable;
            if (preferred) |hint| hint.* = responders;
            return upper;
        }

        pub const FrozenPrefix = struct {
            index: u64,
            hash: [32]u8,
        };

        /// Called while storage publication is frozen. Never wait for an apply
        /// task that can in turn be waiting for that storage fence.
        pub fn captureFrozenPrefix(self: *Self, sink: anytype) !FrozenPrefix {
            return (try self.tryCaptureFrozenPrefix(sink)) orelse error.ReadUnavailable;
        }

        pub fn tryCaptureFrozenPrefix(self: *Self, sink: anytype) !?FrozenPrefix {
            if (!self.mutex.tryLock()) return null;
            defer self.mutex.unlock(self.io);
            const upper = try self.log.readUpperBound();
            const applied = try sink.appliedIndex(self.log.config.group);
            if (self.log.sealed != null or applied != self.log.committed or upper != applied)
                return error.ReadUnavailable;
            return .{ .index = applied, .hash = try self.log.prefixHash(applied) };
        }

        /// A frozen statement cannot repair or apply anything while it holds
        /// its storage fences. Sample the local bound without waiting, then
        /// obtain fresh authenticated bounds from a majority's other voters.
        pub fn validateFrozenPrefix(self: *Self, sink: anytype, expected: FrozenPrefix) !u64 {
            const before = try self.captureFrozenPrefix(sink);
            if (!std.meta.eql(before, expected)) return error.ReadUnavailable;
            const upper = try self.readQuorumWithLocal(before.index, 0, false);
            if (upper > expected.index) return error.ReadUnavailable;
            if (!std.meta.eql(try self.captureFrozenPrefix(sink), expected)) return error.ReadUnavailable;
            return upper;
        }

        /// A retained snapshot no longer freezes the owner. Complete a fresh
        /// read quorum, then check the historical hash in the applied history.
        pub fn validateRetainedPrefix(self: *Self, sink: anytype, expected: FrozenPrefix, random: std.Random, max_entries: usize, max_rounds: usize) !void {
            return self.validateRetainedPrefixAt(sink, expected, null, random, max_entries, max_rounds);
        }

        /// For a surviving statement owner, prove the sealed handoff and
        /// the original position under the same fresh successor quorum.
        pub fn validateRetainedPrefixAt(self: *Self, sink: anytype, expected: FrozenPrefix, seal: ?@import("quepaxa").membership.Anchor, random: std.Random, max_entries: usize, max_rounds: usize) !void {
            const Capture = struct {
                log: *Log,
                expected: FrozenPrefix,
                seal: ?@import("quepaxa").membership.Anchor,

                fn requireHash(capture: *@This(), index: u64, expected_hash: [32]u8) !void {
                    const hash = capture.log.prefixHash(index) catch |err| switch (err) {
                        error.SnapshotRequired => return error.SqlRelationOwnerChanged,
                        else => return err,
                    };
                    if (!std.mem.eql(u8, &hash, &expected_hash)) return error.SqlRelationOwnerChanged;
                }

                pub fn open(capture: *@This(), applied: u64) !void {
                    if (applied < capture.expected.index) return error.ReadUnavailable;
                    if (capture.seal) |parent| {
                        if (!std.meta.eql(capture.log.config.parent, capture.seal) or
                            capture.expected.index == 0 or capture.expected.index >= parent.index)
                            return error.SqlRelationOwnerChanged;
                        if (applied < parent.index) return error.ReadUnavailable;
                        try capture.requireHash(parent.index, parent.hash);
                    }
                    try capture.requireHash(capture.expected.index, capture.expected.hash);
                }
            };
            var capture: Capture = .{ .log = self.log, .expected = expected, .seal = seal };
            // A fresh quorum may force application of a newer entry. A
            // busy writer cannot certify the prefix yet. Leave the old pin
            // in place for the caller's bounded authority check, without
            // restarting the operation or treating contention as a new owner.
            _ = self.readSnapshot(sink, random, max_entries, max_rounds, &capture) catch |err| switch (err) {
                error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => return error.ReadUnavailable,
                else => return err,
            };
        }

        const ReadRepair = struct {
            rounds: usize,
            retained: ?Log.LearnedFrame = null,
            batch: ?LearnedBatch = null,
        };

        fn learnReadEntry(self: *Self, repair: *ReadRepair, slot: Log.SlotId, voter: usize, content: Wire.Content) !void {
            const protection = try self.lockForMutation();
            defer self.unlockAfterMutation(protection);
            repair.retained = try self.log.catchUpRetained(self.log.config.members[voter], slot, content.value, content.request, content.bytes);
        }

        fn recoverReadSlot(self: *Self, slot: Log.SlotId, random: std.Random, limit: usize, repair: *ReadRepair) !void {
            if (repair.batch) |*pending| {
                if (try pending.take(slot.index)) |content|
                    return self.learnReadEntry(repair, slot, pending.voter, content);
                pending.response.deinit(self.alloc);
                repair.batch = null;
            }
            var got = try self.call(self.log.local, slot, .candidate);
            if (got.message == .undecided) {
                got.response.deinit(self.alloc);
                const request: Wire.Message = if (limit > 1) .{ .candidate_range = self.rangeRequest(limit) } else .candidate;
                got = (try self.firstRemoteContent(slot, request)) orelse {
                    // A follower or another reader can commit this slot while
                    // the candidate RPCs run without the replica lock. Let the
                    // original read loop apply it under the same quorum bound
                    // and remaining budget. A retained payload alone cannot
                    // satisfy the read.
                    try self.mutex.lock(self.io);
                    defer self.mutex.unlock(self.io);
                    if (self.log.committed >= slot.index) return;
                    return error.ReadSlotUnavailable;
                };
            }
            if (got.message == .learned_range) {
                repair.batch = .init(got, slot.index);
                return self.learnReadEntry(repair, slot, got.voter, (try repair.batch.?.take(slot.index)).?);
            }
            defer got.response.deinit(self.alloc);
            if (got.message == .learned) return self.learnReadEntry(repair, slot, got.voter, got.message.learned);
            // Candidate bytes still require an agreement round for this slot.
            var proposal = blk: {
                const protection = try self.lockForMutation();
                defer self.unlockAfterMutation(protection);
                if (self.log.committed >= slot.index) return;
                const c = got.message.content;
                try self.log.retain(c.value, c.request, c.bytes);
                break :blk try self.log.propose(slot.index, c.value);
            };
            while (repair.rounds > 0) {
                repair.rounds -= 1;
                if (try self.round(&proposal, random) == .decide) return;
            }
            return error.ProposalBudgetExhausted;
        }

        /// For this fixed group, a majority intersects the recorder quorum of
        /// every decision preceding the read. Each fresh probe reports the
        /// highest durable vote, even if its decision was never announced.
        /// Open the application's consistent snapshot after this call. A
        /// returned index is a lower bound for that read, never a lease.
        /// The preferred voter can try this predecessor for a conditional
        /// write. Backup proposers repair the prefix through a read quorum.
        /// A successful submitAfter still needs the next slot's quorum, which excludes an
        /// intervening decision. This observation grants no read authority.
        pub fn locallyAppliedPredecessor(self: *Self, sink: anytype) !?u64 {
            if (self.log.config.node != self.log.config.members[0]) return null;
            if (!self.mutex.tryLock()) return null;
            defer self.mutex.unlock(self.io);
            const upper = try self.log.readUpperBound();
            const committed = self.log.committed;
            if (self.log.sealed != null) return error.ConfigurationSealed;
            if (committed == 0 or upper != committed) return null;
            const applied = sink.appliedIndex(self.log.config.group) catch |err| switch (@as(anyerror, err)) {
                error.NoSpaceLeft, error.DiskQuota => return null,
                else => return err,
            };
            if (applied > committed) return error.AppliedIndexAheadOfLog;
            return if (applied == committed) committed else null;
        }

        pub fn readBarrier(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize) !u64 {
            return self.readBarrierWithCapabilities(sink, random, max_entries, max_rounds, 0);
        }

        pub fn readBarrierWithCapabilities(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize, required: u64) !u64 {
            return self.readPrefix(sink, random, max_entries, max_rounds, null, required, required != 0, false, null);
        }

        /// Only for a feature already activated by the complete membership.
        /// A legacy peer cannot contribute a bound to this read quorum.
        pub fn readActivated(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize, required: u64) !u64 {
            if (required == 0) return error.ReadCapabilityUnavailable;
            return self.readPrefix(sink, random, max_entries, max_rounds, null, required, false, false, null);
        }

        /// Capture a local view of multiple apply destinations at one cursor.
        /// capture.open(index) must copy the result or pin independent storage
        /// snapshots before returning. It runs under the replica mutex and
        /// must not reenter this peer. A failed capture does not yield a view.
        pub fn readSnapshot(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize, capture: anytype) !u64 {
            if (@TypeOf(capture) == @TypeOf(null)) @compileError("readSnapshot requires a capture object");
            return self.readPrefix(sink, random, max_entries, max_rounds, capture, 0, false, false, null);
        }

        /// Work discovery runs under the mount's cancellation deadline. Keep
        /// its quorum proof and repair budget while waiting for local apply.
        pub fn readWorkSnapshot(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize, capture: anytype) !u64 {
            if (@TypeOf(capture) == @TypeOf(null)) @compileError("work discovery requires a capture object");
            return self.readPrefix(sink, random, max_entries, max_rounds, capture, 0, false, true, null);
        }

        /// Return the hash at the applied cursor before maintenance can
        /// compact it. A null capture preserves the ordinary barrier target.
        pub fn readAppliedPrefix(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize, capture: anytype) !FrozenPrefix {
            var hash: [32]u8 = undefined;
            const index = try self.readPrefix(sink, random, max_entries, max_rounds, capture, 0, false, false, &hash);
            return .{ .index = index, .hash = hash };
        }

        fn readPrefix(self: *Self, sink: anytype, random: std.Random, max_entries: usize, max_rounds: usize, capture: anytype, required: u64, all: bool, comptime wait_for_writer: bool, prefix: ?*[32]u8) !u64 {
            const upper = try self.readQuorum(required, all);
            var entries = max_entries;
            // A cold follower can yield the native writer between consecutive
            // entries. Keep the quorum bound and repair budget across those
            // yields. A busy writer must not start an unbounded apply loop.
            var writer_retries = @min(max_entries, 32);
            var repair: ReadRepair = .{ .rounds = max_rounds };
            defer if (repair.retained) |frame| frame.deinit();
            defer if (repair.batch) |*pending| pending.response.deinit(self.alloc);
            var retry_ms: u8 = 0;
            var writer_backoff: WriterBackoff = .{};
            while (true) {
                if (wait_for_writer and retry_ms != 0)
                    try self.io.sleep(.fromMilliseconds(retry_ms), .awake);
                const progress: ?ApplyProgress = blk: {
                    try self.io.checkCancel();
                    try self.mutex.lock(self.io);
                    defer self.mutex.unlock(self.io);
                    // An apply attempt after the probes may already have
                    // written one destination before failing. Finish any such
                    // local entry before opening a cross-store view.
                    const target = if (@TypeOf(capture) == @TypeOf(null)) upper else @max(upper, self.log.committed);
                    if (self.log.raftReturnCut() != null) return error.ConfigurationSealed;
                    const progress = self.advanceApplicationLocked(sink, target, &entries, if (repair.retained) |*frame| frame else null) catch |err| {
                        if (err != error.RaftApplyWriterUnavailable and err != error.StorageOwnerAdmissionPending) return err;
                        if (wait_for_writer) {
                            // Work discovery has a cancellation deadline. The
                            // mutex unwinds before sleeping at the loop head.
                            retry_ms = @min(20, @max(1, retry_ms * 2));
                            continue;
                        }
                        const Sink = @typeInfo(@TypeOf(sink)).pointer.child;
                        if (comptime !@hasDecl(Sink, "isApplyRetryable")) return err;
                        if (writer_retries == 0 or !sink.isApplyRetryable(err)) return err;
                        writer_retries -= 1;
                        break :blk null;
                    };
                    if (repair.retained) |frame| {
                        frame.deinit();
                        repair.retained = null;
                    }
                    retry_ms = 0;
                    writer_backoff = .{};
                    if (progress == .ready) {
                        if (self.log.sealed != null) return error.ConfigurationSealed;
                        if (prefix) |hash| hash.* = try self.log.prefixHash(progress.ready);
                        if (@TypeOf(capture) != @TypeOf(null)) try capture.open(progress.ready);
                        return progress.ready;
                    }
                    break :blk progress;
                };
                // Let the writer and inbound peers run without the replica
                // lock. Cancellation remains observable between entries.
                switch (progress orelse {
                    // Up to 239 ms of requested sleep over 32 retries. Keep
                    // the original quorum and reset the delay only on progress.
                    try self.io.sleep(.fromNanoseconds(writer_backoff.nextNs(std.math.maxInt(u64))), .awake);
                    continue;
                }) {
                    .ready => unreachable,
                    .advanced => continue,
                    .missing => |slot| {
                        // Missing slots are at or below the fresh quorum
                        // bound. Use only this read's remaining apply budget.
                        const limit: usize = @intCast(@min(entries, upper - slot.index + 1));
                        try self.recoverReadSlot(slot, random, limit, &repair);
                    },
                    .limit => return error.ReadApplyBudgetExhausted,
                }
            }
        }

        const ApplyProgress = union(enum) {
            ready: u64,
            // A resumed storage completion has no newly verified index here.
            advanced: ?u64,
            missing: Log.SlotId,
            limit,
        };

        // Yield the replica lock between entries. Both write acknowledgments
        // and read barriers require a sink which durably advances its cursor.
        fn advanceApplication(self: *Self, sink: anytype, target: u64, remaining: *usize) !ApplyProgress {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.advanceApplicationLocked(sink, target, remaining, null);
        }

        fn advanceApplicationLocked(self: *Self, sink: anytype, target: u64, remaining: *usize, retained: ?*const Log.LearnedFrame) !ApplyProgress {
            _ = try self.log.readUpperBound();
            if (remaining.* != 0 and try self.resumeApplicationCompletion(sink)) {
                remaining.* -= 1;
                return .{ .advanced = null };
            }
            const group = self.log.config.group;
            const cursor = try sink.appliedIndex(group);
            if (cursor > self.log.committed) return error.AppliedIndexAheadOfLog;
            if (cursor >= target) return .{ .ready = cursor };
            if (remaining.* == 0) return .limit;
            const next = try self.log.slot(cursor + 1);
            if (cursor == self.log.committed) return .{ .missing = next };
            // The projection, native effects and completion receipt form one
            // recoverable apply attempt. Cancellation resumes between entries.
            const protection = self.io.swapCancelProtection(.blocked);
            defer _ = self.io.swapCancelProtection(protection);
            if (!try self.applyProjectionLocked(sink, retained)) return error.MissingReadyEntry;
            if (try sink.appliedIndex(group) != next.index) return error.InvalidAppliedIndex;
            remaining.* -= 1;
            return .{ .advanced = next.index };
        }

        fn resumeApplicationCompletion(self: *Self, sink: anytype) !bool {
            const Sink = @typeInfo(@TypeOf(sink)).pointer.child;
            if (!@hasDecl(Sink, "resumeCompletion")) return false;
            return sink.resumeCompletion(self.log);
        }

        pub fn applyOne(self: *Self, sink: anytype) !bool {
            const protection = try self.lockForMutation();
            defer self.unlockAfterMutation(protection);
            if (try self.resumeApplicationCompletion(sink)) return true;
            return self.applyProjectionLocked(sink, null);
        }

        // All follower lanes, read repairs and proposal completions contend
        // for the same apply lock. Re-decoding a large committed entry on
        // every lane under ENOSPC can starve the voter's quorum probes.
        // Share the cooldown without sleeping under the lock. Only the
        // projection's replayable failure qualifies, never a WAL error.
        fn applyProjectionLocked(self: *Self, sink: anytype, retained: ?*const Log.LearnedFrame) !bool {
            if (self.projection_retry_after_ns) |deadline| {
                if (std.Io.Clock.now(.awake, self.io).nanoseconds < deadline) return error.ApplyStorageFull;
                self.projection_retry_after_ns = null;
            }
            // Application can take seconds while a cold index is being
            // rebuilt. The log is read-only here. Publish the highest vote
            // (which can exceed the committed and applied cursors), then
            // withdraw it before releasing the lock, including on error.
            const upper = if (self.log.sealed == null) self.log.readUpperBound() catch 0 else 0;
            self.applying_vote_bound.store(upper, .seq_cst);
            defer self.applying_vote_bound.store(0, .seq_cst);
            return self.log.applyOneRetained(self.alloc, sink, retained) catch |err| {
                if (@as(anyerror, err) == error.ApplyStorageFull)
                    self.projection_retry_after_ns = std.Io.Clock.now(.awake, self.io).nanoseconds + 250 * std.time.ns_per_ms;
                return err;
            };
        }
    };
}
