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
const snapshot_files = @import("../storage/snapshot_files.zig");
const PendingTransfer = @import("../storage/retained_receipt.zig").PendingTransfer;
const http = @import("antfly_local_sources").common_http_http_common;
const operation = @import("antfly_local_sources").api_operation;

/// A private spool belongs to one approved cut. The sidecar records only
/// synced bytes. Package authentication still precedes installation.
pub const SnapshotResume = struct {
    dir: std.Io.Dir,
    name: []const u8,
    scope: [32]u8,

    const interval = 64 * 1024 * 1024;
    const State = struct {
        image_id: [32]u8,
        total: u64,
        offset: u64,

        fn enroll(self: State, available: u64) !PendingTransfer {
            return PendingTransfer.contiguous(self.image_id, self.total, self.offset, available);
        }
    };
    const magic = "QPSPOOL1";
    const encoded_size = 8 + 32 + 32 + 8 + 8 + 32;

    const voter_partial = "quepaxa-voter-snapshot.partial";

    pub fn voter(dir: std.Io.Dir, enrollment: [32]u8, index: u64, prefix: [32]u8) SnapshotResume {
        var scope: [32]u8 = undefined;
        var cut: [8]u8 = undefined;
        std.mem.writeInt(u64, &cut, index, .little);
        std.crypto.hash.Blake3.hash(&("QuePaxa voter snapshot".* ++ enrollment ++ cut ++ prefix), &scope, .{});
        return .{ .dir = dir, .name = voter_partial ++ ".progress", .scope = scope };
    }

    pub fn learner(dir: std.Io.Dir, name: []const u8, plan: [32]u8, index: u64) SnapshotResume {
        var input: [40]u8 = undefined;
        input[0..32].* = plan;
        std.mem.writeInt(u64, input[32..40], index, .little);
        var scope: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(&input, &scope, .{});
        return .{ .dir = dir, .name = name, .scope = scope };
    }

    pub fn clear(self: SnapshotResume, io: std.Io) !void {
        self.dir.deleteFile(io, self.name) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    }

    fn load(self: SnapshotResume, io: std.Io) !?State {
        const marker = snapshot_files.Published.openFile(io, self.dir, self.name, null, error.InvalidApplicationSnapshot) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer marker.file.close(io);
        var encoded: [encoded_size]u8 = undefined;
        const complete = marker.before.size == encoded.len and try marker.file.readPositionalAll(io, &encoded, 0) == encoded.len;
        try marker.requireCurrent(io, self.dir);
        if (!complete or !std.mem.eql(u8, encoded[0..8], magic) or !std.mem.eql(u8, encoded[8..40], &self.scope)) return null;
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(encoded[0..88], &digest, .{});
        if (!std.mem.eql(u8, &digest, encoded[88..])) return null;
        return .{
            .image_id = encoded[40..72].*,
            .total = std.mem.readInt(u64, encoded[72..80], .little),
            .offset = std.mem.readInt(u64, encoded[80..88], .little),
        };
    }

    /// An inventory cannot discard bytes as a downloader may do on retry.
    /// Missing progress, an unrelated cut, and an unconfirmed suffix all
    /// require reconciliation before the source key can be retired.
    pub fn retainedTransfer(self: SnapshotResume, io: std.Io, spool: std.Io.File) !PendingTransfer {
        const state = try self.load(io) orelse return error.InvalidApplicationSnapshot;
        const length = try spool.length(io);
        if (length != state.offset) return error.InvalidApplicationSnapshot;
        return state.enroll(length);
    }

    fn save(self: SnapshotResume, io: std.Io, spool: std.Io.File, state: State) !void {
        // Publish progress only after its corresponding bytes are durable.
        try spool.sync(io);
        const pending = try state.enroll(try spool.length(io));
        var encoded: [encoded_size]u8 = undefined;
        encoded[0..8].* = magic.*;
        encoded[8..40].* = self.scope;
        encoded[40..72].* = pending.image_id;
        std.mem.writeInt(u64, encoded[72..80], pending.total, .little);
        std.mem.writeInt(u64, encoded[80..88], pending.confirmed.?, .little);
        std.crypto.hash.Blake3.hash(encoded[0..88], encoded[88..], .{});
        try snapshot_files.replaceControl(io, self.dir, self.name, &encoded, null);
    }
};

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
        /// Reject plaintext packages before staging any bytes for a protected
        /// replica. The complete snapshot still requires authentication.
        required_snapshot_prefix: ?[]const u8 = null,

        fn requireSnapshotPrefix(self: *const Self, bytes: []const u8) !void {
            if (self.required_snapshot_prefix) |required| {
                if (required.len == 0 or required.len > 12 or !std.mem.startsWith(u8, bytes, required)) return error.InvalidApplicationSnapshot;
            }
        }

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
            // A transport can finish a read as its owner cancels. A late
            // response cannot advance a spool or trigger a fallback request.
            try self.context.ensureActive();
            if (response.status != 200) {
                if (message == .voter_history_range) switch (response.status) {
                    400, 404 => return error.VoterHistoryRangeUnsupported,
                    413 => return error.HandoffHistoryEntryExceedsRange,
                    else => {},
                };
                if (message == .compacted_history_range) switch (response.status) {
                    400, 403, 404 => return error.HandoffCompactedHistoryRangeUnsupported,
                    413 => return error.HandoffHistoryEntryExceedsRange,
                    else => {},
                };
                if (message == .history_range) switch (response.status) {
                    400, 403, 404 => return error.HandoffHistoryRangeUnsupported,
                    413 => return error.HandoffHistoryEntryExceedsRange,
                    else => {},
                };
                if (message == .compacted_history_lookup) switch (response.status) {
                    400, 403, 404 => return error.HandoffCompactedHistoryUnsupported,
                    else => {},
                };
                if (message == .handoff_snapshot or message == .handoff_snapshot_chunk or message == .voter_snapshot_info or message == .voter_snapshot_chunk or message == .learner_snapshot_chunk) switch (response.status) {
                    // An older donor can reject the unknown kind before or
                    // after it tries to authenticate the envelope.
                    400, 403, 404, 413 => return error.HandoffSnapshotUnsupported,
                    else => {},
                };
                return error.HandoffUnavailable;
            }
            const reply = try Wire.decode(&self.key, self.max_bytes, response.body);
            try Wire.verifyResponse(request, try Wire.tag(frame), reply);
            return .{ .response = response, .message = reply.message };
        }

        pub fn handoffInfo(self: *const Self, a: std.mem.Allocator) !Log.History {
            var r = try self.call(a, Wire.handoff_compaction_probe_index, .handoff_info);
            defer r.response.deinit(a);
            const b = r.message.history_bound;
            if (!std.meta.eql(b.incarnation, self.expected_incarnation)) return error.WrongPredecessorIncarnation;
            return .{
                .group = self.group,
                .epoch = self.history_epoch orelse self.epoch,
                .application = b.application,
                .incarnation = b.incarnation,
                .anchor = .{ .index = b.index, .hash = b.hash },
                .snapshot_base = b.snapshot_base,
                .compacted_through = b.compacted_through,
            };
        }

        pub const ApplicationImage = struct {
            bytes: []const u8,
            response: http.HttpResponse,

            pub fn deinit(self: *ApplicationImage, a: std.mem.Allocator) void {
                self.response.deinit(a);
            }
        };

        /// A sealed donor can serve its application image. An active donor
        /// serves only the installed snapshot for its inherited history.
        pub fn applicationSnapshot(self: *const Self, a: std.mem.Allocator, terminal: u64) !?ApplicationImage {
            if (self.max_bytes <= Wire.handoff_image_overhead) return null;
            const limit: u32 = @intCast(@min(self.max_bytes - Wire.handoff_image_overhead, Wire.max_inline_handoff_snapshot_bytes));
            var received = self.call(a, terminal, .{ .handoff_snapshot = limit }) catch |err| switch (err) {
                error.HandoffSnapshotUnsupported => return null,
                else => return err,
            };
            if (received.message == .handoff_snapshot_unavailable) {
                received.response.deinit(a);
                return null;
            }
            return .{ .bytes = received.message.handoff_image, .response = received.response };
        }

        /// Assemble a package in a fresh spool. The caller validates the
        /// native package against its own WAL before publishing it.
        pub fn downloadApplicationSnapshot(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, terminal: u64) !bool {
            return self.downloadApplicationSnapshotWith(a, io, file, terminal, null);
        }

        pub fn resumeApplicationSnapshot(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, terminal: u64, progress: SnapshotResume) !bool {
            return self.downloadApplicationSnapshotWith(a, io, file, terminal, progress);
        }

        fn downloadApplicationSnapshotWith(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, terminal: u64, progress: ?SnapshotResume) !bool {
            if (self.max_bytes >= Wire.handoff_chunk_request_max_size) {
                if (self.downloadChunks(a, io, file, terminal, .handoff_snapshot_chunk, progress)) |downloaded| return downloaded else |err| switch (err) {
                    error.HandoffSnapshotUnsupported => {},
                    else => return err,
                }
            }
            if (progress != null and try file.length(io) != 0) return error.IncompleteApplicationSnapshot;
            var image = (try self.applicationSnapshot(a, terminal)) orelse return false;
            defer image.deinit(a);
            if (image.bytes.len > Wire.max_inline_handoff_snapshot_bytes) return false;
            try self.requireSnapshotPrefix(image.bytes);
            try file.writePositionalAll(io, image.bytes, 0);
            try self.context.ensureActive();
            return true;
        }

        pub fn voterSnapshotInfo(self: *const Self, a: std.mem.Allocator) !?Log.History {
            var received = self.call(a, 1, .voter_snapshot_info) catch |err| switch (err) {
                error.HandoffSnapshotUnsupported => return null,
                else => return err,
            };
            defer received.response.deinit(a);
            if (received.message == .handoff_snapshot_unavailable) return null;
            const bound = received.message.history_bound;
            if (!std.meta.eql(bound.incarnation, self.expected_incarnation)) return error.WrongPredecessorIncarnation;
            return .{
                .group = self.group,
                .epoch = self.epoch,
                .application = bound.application,
                .incarnation = bound.incarnation,
                .anchor = .{ .index = bound.index, .hash = bound.hash },
                .snapshot_base = bound.snapshot_base,
            };
        }

        pub fn downloadVoterSnapshot(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, index: u64) !bool {
            return self.downloadVoterSnapshotWith(a, io, file, index, null);
        }

        fn downloadVoterSnapshotWith(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, index: u64, progress: ?SnapshotResume) !bool {
            if (self.max_bytes < Wire.handoff_chunk_request_max_size) return false;
            return self.downloadChunks(a, io, file, index, .voter_snapshot_chunk, progress) catch |err| switch (err) {
                error.HandoffSnapshotUnsupported => false,
                else => return err,
            };
        }

        /// The receiver owns the replica root and runs a single repair. Keep
        /// one private spool across failed attempts, never in a selectable
        /// generation. An alternate donor must serve the same authenticated
        /// image to continue at a nonzero offset.
        pub fn stageVoterSnapshot(
            self: *const Self,
            a: std.mem.Allocator,
            io: std.Io,
            root: std.Io.Dir,
            generation: std.Io.Dir,
            name: []const u8,
            enrollment: [32]u8,
            index: u64,
            prefix: [32]u8,
        ) !void {
            try self.context.ensureActive();
            const partial = SnapshotResume.voter_partial;
            const progress = SnapshotResume.voter(root, enrollment, index, prefix);
            const file = try snapshot_files.create(io, root, partial, .preserve);
            defer file.close(io);
            if (!try self.downloadVoterSnapshotWith(a, io, file, index, progress)) return error.ApplicationSnapshotUnavailable;
            const selected = try snapshot_files.pinStaging(io, root, partial, file);
            try file.sync(io);
            try self.context.ensureActive();
            // This only stages bytes. The host authenticates the whole image
            // against the recovered history before syncing the WAL selector.
            try selected.requireCurrent(io, root);
            try std.Io.Dir.renamePreserve(root, partial, generation, name, io);
            _ = try snapshot_files.rebindStaging(io, selected, generation, name);
            try progress.clear(io);
        }

        pub fn resumeLearnerSnapshot(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, index: u64, plan: [32]u8, progress: SnapshotResume) !bool {
            if (self.max_bytes < Wire.handoff_chunk_request_max_size) return false;
            var learner = self.*;
            learner.key = Wire.learnerKey(self.key, plan);
            return learner.downloadChunks(a, io, file, index, .learner_snapshot_chunk, progress);
        }

        pub fn confirmsSealedPrefix(self: *const Self, a: std.mem.Allocator, index: u64, application: u64, prefix: [32]u8) !bool {
            var received = try self.call(a, index, .sealed_history_prefix);
            defer received.response.deinit(a);
            const bound = received.message.history_bound;
            return bound.application == application and std.meta.eql(bound.incarnation, self.expected_incarnation) and std.meta.eql(bound.hash, prefix);
        }

        fn downloadChunks(self: *const Self, a: std.mem.Allocator, io: std.Io, file: std.Io.File, terminal: u64, comptime kind: @typeInfo(Wire.Message).@"union".tag_type.?, progress: ?SnapshotResume) !bool {
            // Even a fully downloaded spool can return without a network
            // request. Check before inspecting or truncating an old attempt.
            try self.context.ensureActive();
            var chunk: Wire.SnapshotChunk = .{
                .offset = 0,
                .max_total = Wire.max_handoff_snapshot_bytes,
                .limit = @intCast(@min(self.max_bytes - Wire.handoff_piece_overhead, std.math.maxInt(u32))),
            };
            var total: u64 = 0;
            if (progress) |spool_state| {
                const length = try file.length(io);
                if (try spool_state.load(io)) |state| {
                    const enrolled = state.enroll(length) catch null;
                    if (enrolled) |pending| {
                        if (pending.total <= Wire.max_handoff_snapshot_bytes) {
                            total = pending.total;
                            chunk.offset = pending.confirmed.?;
                            chunk.max_total = pending.total;
                            chunk.image_id = pending.image_id;
                        }
                    }
                }
                // Enrollment may have changed since the last synced marker.
                // Never resume a plaintext spool under a protected policy.
                if (chunk.offset != 0 and self.required_snapshot_prefix != null) {
                    var header: [12]u8 = undefined;
                    const required = self.required_snapshot_prefix.?;
                    if (required.len == 0 or required.len > header.len or chunk.offset < required.len or
                        try file.readPositionalAll(io, header[0..required.len], 0) != required.len or
                        !std.mem.eql(u8, header[0..required.len], required))
                    {
                        try spool_state.clear(io);
                        try file.setLength(io, 0);
                        return error.InvalidApplicationSnapshot;
                    }
                }
                // Bytes written after the last synced marker may be partial.
                if (length != chunk.offset) try file.setLength(io, chunk.offset);
                if (chunk.offset == 0) try spool_state.clear(io);
            }
            var durable = chunk.offset;
            var resuming = durable != 0;
            var probe_limit: ?u64 = null;
            errdefer if (progress) |spool_state| {
                if (chunk.offset > durable) spool_state.save(io, file, .{
                    .image_id = chunk.image_id.?,
                    .total = total,
                    .offset = chunk.offset,
                }) catch {};
            };
            while (total == 0 or chunk.offset < total) {
                const requested: Wire.SnapshotChunk = if (probe_limit) |limit|
                    .{ .offset = 0, .max_total = limit, .limit = chunk.limit }
                else
                    chunk;
                var received = self.call(a, terminal, @unionInit(Wire.Message, @tagName(kind), requested)) catch |err| {
                    if (err != error.HandoffSnapshotUnsupported) return err;
                    if (requested.offset != 0) return error.IncompleteApplicationSnapshot;
                    // Older peers reject the advertised size before sending
                    // bytes. Once the first piece pins a cut, keep that limit.
                    const lower: u64 = switch (requested.max_total) {
                        Wire.max_handoff_snapshot_bytes => Wire.legacy_max_handoff_snapshot_bytes,
                        Wire.legacy_max_handoff_snapshot_bytes => Wire.max_inline_handoff_snapshot_bytes,
                        else => return err,
                    };
                    if (probe_limit != null) probe_limit = lower else chunk.max_total = lower;
                    continue;
                };
                defer received.response.deinit(a);
                if (received.message == .handoff_snapshot_unavailable) {
                    if (probe_limit != null) return false;
                    if (!resuming) {
                        if (chunk.offset != 0) return error.IncompleteApplicationSnapshot;
                        return false;
                    }
                    // Probe for a replacement before dropping a usable spool.
                    probe_limit = Wire.max_handoff_snapshot_bytes;
                    resuming = false;
                    continue;
                }
                const resumed = resuming;
                resuming = false;
                const piece = received.message.handoff_snapshot_piece;
                if (probe_limit != null) {
                    probe_limit = null;
                    if (piece.total == total and std.meta.eql(piece.image_id, chunk.image_id.?))
                        continue;
                    // A different authenticated image starts at offset zero.
                    try progress.?.clear(io);
                    try file.setLength(io, 0);
                    chunk = requested;
                    durable = 0;
                }
                if (chunk.offset == 0) {
                    // Reject an unprotected donor before writing the staging file.
                    // The recipient verifies the complete envelope before use.
                    try self.requireSnapshotPrefix(piece.bytes);
                    chunk.image_id = piece.image_id;
                    total = piece.total;
                } else if (total != piece.total) return error.InvalidApplicationSnapshot;
                try file.writePositionalAll(io, piece.bytes, chunk.offset);
                if (kind == .voter_snapshot_chunk and resumed) {
                    std.log.info("QuePaxa voter snapshot resumed group_id={d} index={d} offset={d} total={d} donor={d}", .{ self.group, terminal, chunk.offset, total, self.donor });
                }
                chunk.offset += piece.bytes.len;
                if (progress) |spool_state| {
                    if (chunk.offset == total or chunk.offset - durable >= SnapshotResume.interval) {
                        try spool_state.save(io, file, .{ .image_id = chunk.image_id.?, .total = total, .offset = chunk.offset });
                        durable = chunk.offset;
                    }
                }
            }
            var tag: @TypeOf(chunk.image_id.?) = undefined;
            if (total < tag.len or try file.length(io) != total or
                try file.readPositionalAll(io, &tag, total - tag.len) != tag.len or
                !std.meta.eql(tag, chunk.image_id.?))
            {
                if (progress) |spool_state| {
                    chunk.offset = 0;
                    try spool_state.clear(io);
                    try file.setLength(io, 0);
                }
                return error.InvalidApplicationSnapshot;
            }
            if (progress) |spool_state| {
                // A complete trailer alone cannot admit bytes recorded for
                // another generation, or an interrupted progress update.
                const retained = try spool_state.retainedTransfer(io, file);
                if (retained.total != total or !std.meta.eql(retained.image_id, tag))
                    return error.InvalidApplicationSnapshot;
            }
            try self.context.ensureActive();
            return true;
        }

        pub const HistoryPage = struct {
            entries: Wire.HistoryRange,
            response: http.HttpResponse,

            pub fn deinit(self: *HistoryPage, a: std.mem.Allocator) void {
                self.response.deinit(a);
            }
        };

        pub fn historyRange(self: *const Self, a: std.mem.Allocator, after: u64, upper: u64) !HistoryPage {
            if (after >= upper) return error.InvalidHistoryRange;
            const limit: u8 = @intCast(@min(upper - after, Wire.max_range_entries));
            const max_bytes: u32 = @intCast(@min(self.max_bytes, std.math.maxInt(u32)));
            if (max_bytes < Wire.range_frame_overhead + 4) return error.HandoffHistoryRangeUnsupported;
            var received = try self.call(a, after + 1, .{ .history_range = .{ .limit = limit, .max_bytes = max_bytes } });
            errdefer received.response.deinit(a);
            const range = received.message.history_entries;
            var check = range;
            while (try check.next()) |entry| {
                if (entry.epoch > (self.history_epoch orelse self.epoch)) return error.InvalidHistoricalEpoch;
            }
            return .{ .entries = range, .response = received.response };
        }

        const Content = struct {
            request: u128,
            data: []const u8,
            owned: ?http.HttpResponse = null,
            pub fn bytes(self: Content) []const u8 {
                return self.data;
            }
            pub fn deinit(self: Content, a: std.mem.Allocator) void {
                var owned = self.owned orelse return;
                owned.deinit(a);
            }
        };
        const Entry = struct { slot: Log.SlotId, value: u256, disposition: enum { execute, reconfigure }, content: Content };
        pub const CompactedEntry = struct {
            slot: Log.SlotId,
            value: u256,
            request: u128,
            payload: union(enum) {
                command: Content,
                compacted: Wire.CompactedIdentity,
            },

            pub fn deinit(self: CompactedEntry, a: std.mem.Allocator) void {
                if (self.payload == .command) self.payload.command.deinit(a);
            }
        };

        pub const VoterHistoryPage = struct {
            entries: Wire.VoterHistoryRange,
            response: http.HttpResponse,

            pub fn deinit(self: *VoterHistoryPage, a: std.mem.Allocator) void {
                self.response.deinit(a);
            }

            /// Command bytes borrow the page's one authenticated reply.
            pub fn next(self: *VoterHistoryPage, group: u64, index: u64) !CompactedEntry {
                const entry = (try self.entries.next()) orelse return error.InvalidHistoryRange;
                return .{
                    .slot = .{ .group = group, .configuration = entry.epoch, .index = index },
                    .value = entry.value,
                    .request = entry.request,
                    .payload = switch (entry.payload) {
                        .command => |bytes| .{ .command = .{ .request = entry.request, .data = bytes } },
                        .compacted => |identity| .{ .compacted = identity },
                    },
                };
            }
        };

        pub fn voterHistoryRange(self: *const Self, a: std.mem.Allocator, first: u64, upper: u64) !VoterHistoryPage {
            return self.readCompactedHistoryRange(a, first, upper, .voter_history_range, error.VoterHistoryRangeUnsupported);
        }

        pub fn compactedHistoryRange(self: *const Self, a: std.mem.Allocator, first: u64, upper: u64) !VoterHistoryPage {
            return self.readCompactedHistoryRange(a, first, upper, .compacted_history_range, error.HandoffCompactedHistoryRangeUnsupported);
        }

        fn readCompactedHistoryRange(self: *const Self, a: std.mem.Allocator, first: u64, upper: u64, comptime kind: std.meta.Tag(Wire.Message), comptime unsupported: anyerror) !VoterHistoryPage {
            if (first == 0 or first > upper) return error.InvalidHistoryRange;
            const limit: u8 = @intCast(@min(upper - first + 1, Wire.max_range_entries));
            const max_bytes: u32 = @intCast(@min(self.max_bytes, std.math.maxInt(u32)));
            if (max_bytes < Wire.range_frame_overhead + 57) return unsupported;
            var reply = try self.call(a, first, @unionInit(Wire.Message, @tagName(kind), Wire.RangeRequest{ .limit = limit, .max_bytes = max_bytes }));
            errdefer reply.response.deinit(a);
            const entries = reply.message.voter_history_entries;
            var check = entries;
            while (try check.next()) |entry| {
                if (entry.payload == .command) _ = try Log.isControl(entry.value, entry.request, entry.payload.command);
            }
            return .{ .entries = entries, .response = reply.response };
        }

        pub fn compactedHistoryEntry(self: *const Self, a: std.mem.Allocator, index: u64) !CompactedEntry {
            return self.compactedEntry(a, index, .compacted_history_lookup);
        }

        pub fn voterHistoryEntry(self: *const Self, a: std.mem.Allocator, index: u64) !CompactedEntry {
            return self.compactedEntry(a, index, .voter_history_lookup);
        }

        fn compactedEntry(self: *const Self, a: std.mem.Allocator, index: u64, request: Wire.Message) !CompactedEntry {
            var reply = try self.call(a, index, request);
            errdefer reply.response.deinit(a);
            switch (reply.message) {
                .history_entry => |entry| {
                    if (entry.epoch == 0 or entry.epoch > (self.history_epoch orelse self.epoch)) return error.InvalidHistoricalEpoch;
                    _ = try Log.isControl(entry.content.value, entry.content.request, entry.content.bytes);
                    return .{
                        .slot = .{ .group = self.group, .configuration = entry.epoch, .index = index },
                        .value = entry.content.value,
                        .request = entry.content.request,
                        .payload = .{ .command = .{ .request = entry.content.request, .data = entry.content.bytes, .owned = reply.response } },
                    };
                },
                .compacted_history_entry => |entry| {
                    if (entry.epoch == 0 or entry.epoch > (self.history_epoch orelse self.epoch)) return error.InvalidHistoricalEpoch;
                    reply.response.deinit(a);
                    return .{
                        .slot = .{ .group = self.group, .configuration = entry.epoch, .index = index },
                        .value = entry.value,
                        .request = entry.request,
                        .payload = .{ .compacted = entry.identity },
                    };
                },
                else => unreachable,
            }
        }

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

test "QuePaxa streams and authenticates a native package above the legacy snapshot limit" {
    const Wire = @import("quepaxa").wire.Protocol(3);
    const Download = Client(struct {
        pub const PeerProtocol = Wire;
    });
    const Snapshot = @import("application_snapshot.zig").Snapshot;
    const Native = struct {
        size: usize,
        fn len(ptr: *anyopaque) u64 {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.size;
        }
        fn stream(ptr: *anyopaque, writer: *std.Io.Writer) !void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            const format = @import("../replication/native_snapshot_delegate.zig");
            const header = format.snapshot_magic ++ [_]u8{format.native_version};
            try writer.writeAll(header);
            try writer.splatByteAll(0x5a, self.size - header.len);
        }
        fn noInline(_: *anyopaque, _: std.mem.Allocator) ![]u8 {
            return error.UnexpectedInlineSnapshot;
        }
        fn deinit(_: *anyopaque) void {}
    };
    const Donor = struct {
        const frame_limit = 1024 * 1024;
        const transport_key: [32]u8 = @splat(2);
        io: std.Io,
        file: std.Io.File,
        image: Snapshot.NativeFile,
        transferred: u64 = 0,
        interrupt: bool = true,
        unavailable_probes: usize = 0,

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&transport_key, frame_limit, req.body);
            const chunk = frame.message.handoff_snapshot_chunk;
            if (self.unavailable_probes != 0) {
                try std.testing.expectEqual(if (self.unavailable_probes == 2) self.transferred else 0, chunk.offset);
                self.unavailable_probes -= 1;
                return .{ .status = 200, .body = try Wire.encode(a, &transport_key, frame_limit, .{
                    .from = frame.to,
                    .to = frame.from,
                    .slot = frame.slot,
                    .correlation = try Wire.tag(req.body),
                    .message = .handoff_snapshot_unavailable,
                }) };
            }
            try std.testing.expectEqual(self.transferred, chunk.offset);
            if (self.transferred != 0 and self.interrupt) {
                self.interrupt = false;
                return .{ .status = 503, .body = try a.dupe(u8, "") };
            }
            try std.testing.expectEqual(
                @as(u64, if (self.interrupt) Wire.max_handoff_snapshot_bytes else self.image.length),
                chunk.max_total,
            );
            if (chunk.offset != 0) try std.testing.expectEqual(self.image.tag, chunk.image_id.?);
            const bytes = try a.alloc(u8, @min(chunk.limit, self.image.length - chunk.offset));
            defer a.free(bytes);
            try std.testing.expectEqual(bytes.len, try self.file.readPositionalAll(self.io, bytes, chunk.offset));
            self.transferred += bytes.len;
            return .{ .status = 200, .body = try Wire.encode(a, &transport_key, frame_limit, .{
                .from = frame.to,
                .to = frame.from,
                .slot = frame.slot,
                .correlation = try Wire.tag(req.body),
                .message = .{ .handoff_snapshot_piece = .{
                    .image_id = self.image.tag,
                    .total = self.image.length,
                    .offset = chunk.offset,
                    .bytes = bytes,
                } },
            }) };
        }
    };

    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const archive = try tmp.dir.createFile(io, "archive", .{ .read = true });
    defer archive.close(io);
    const results = try tmp.dir.createFile(io, "results", .{ .read = true });
    defer results.close(io);
    const cut: Snapshot.Cut = .{ .group = 4, .application = 7, .index = 11, .prefix = @splat(3) };
    // The archive and resumed spool coexist, so the full run needs 32 GiB free.
    const at_limit = std.mem.eql(u8, std.testing.environ.getPosix("ANTFLY_TEST_QUEPAXA_MAX_SNAPSHOT") orelse "", "1");
    var native: Native = .{ .size = if (at_limit)
        Wire.max_handoff_snapshot_bytes - try Snapshot.encodedSize(0, 0, cut.index)
    else
        Wire.legacy_max_handoff_snapshot_bytes };
    const ResultJournal = @import("results.zig").Results;
    const UnusedObserver = struct {
        fn apply(_: *anyopaque, _: @import("raft_engine").runtime.storage_iface.StateMachine, _: u64, _: @import("raft_engine").core.Entry) anyerror!@import("results.zig").Observation {
            unreachable;
        }
        fn rejection(_: []const u8) anyerror {
            unreachable;
        }
    };
    const journal: ResultJournal = .{
        .io = io,
        .file = results,
        .observer = .{ .ptr = &native, .native_policy = .allow_native, .apply = UnusedObserver.apply, .rejection = UnusedObserver.rejection },
        .group = cut.group,
        .application = cut.application,
    };
    for (1..cut.index + 1) |index| try journal.append(index, index, cut.prefix, .{});
    var result_bytes: [11 * 256]u8 = undefined;
    const result_len = try journal.prefixBytes(cut.index);
    try std.testing.expectEqual(result_len, try results.readPositionalAll(io, &result_bytes, 0));
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(result_bytes[0..result_len], &digest, .{});
    const key: [32]u8 = @splat(4);
    try Snapshot.writeNativeFile(.allow_native, io, archive, cut, .{
        .ptr = &native,
        .vtable = &.{ .len = Native.len, .write_to = Native.stream, .read_all = Native.noInline, .deinit = Native.deinit },
    }, .{
        .file = results,
        .io = io,
        .packed_len = cut.index,
        .proof = .{
            .base = .{ .index = 0, .hash = @splat(0) },
            .end = .{ .index = cut.index, .hash = cut.prefix },
            .current_epoch = 1,
            .parent_index = 0,
            .inherited_cuts = &.{},
        },
        .digest = digest,
        .group = cut.group,
        .application = cut.application,
    }, key, null, Wire.max_handoff_snapshot_bytes);

    var donor: Donor = .{
        .io = io,
        .file = archive,
        .image = try Snapshot.NativePolicy.allow_native.openFile(io, archive, key, null, Wire.max_handoff_snapshot_bytes),
    };
    try std.testing.expect(donor.image.length > Wire.legacy_max_handoff_snapshot_bytes);
    if (at_limit) try std.testing.expectEqual(Wire.max_handoff_snapshot_bytes, donor.image.length);
    try std.testing.expectError(error.SnapshotTooLarge, Snapshot.NativePolicy.allow_native.openFile(io, archive, key, null, donor.image.length - 1));
    const client: Download = .{
        .group = cut.group,
        .epoch = 1,
        .donor = 1,
        .receiver = 2,
        .key = Donor.transport_key,
        .endpoint = "http://donor.test",
        .transport = .{ .ptr = &donor, .vtable = &.{ .execute = Donor.execute } },
        .max_bytes = Donor.frame_limit,
        .timeout_ms = 5000,
    };
    const progress: SnapshotResume = .{ .dir = tmp.dir, .name = "progress", .scope = @splat(0x61) };
    {
        const spool = try tmp.dir.createFile(io, "spool", .{ .read = true });
        defer spool.close(io);
        try std.testing.expectError(error.HandoffUnavailable, client.resumeApplicationSnapshot(std.testing.allocator, io, spool, cut.index, progress));
        const saved = (try progress.load(io)).?;
        try std.testing.expectEqual(donor.transferred, saved.offset);
        try std.testing.expect(saved.offset > 0);
        if (@import("builtin").os.tag != .windows) {
            const stat = try tmp.dir.statFile(io, progress.name, .{ .follow_symlinks = false });
            try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
        }
        try spool.writePositionalAll(io, "unpublished tail", saved.offset);
    }
    const spool = try tmp.dir.openFile(io, "spool", .{ .mode = .read_write });
    defer spool.close(io);
    donor.unavailable_probes = 2;
    try std.testing.expect(!try client.resumeApplicationSnapshot(std.testing.allocator, io, spool, cut.index, progress));
    try std.testing.expectEqual(@as(usize, 0), donor.unavailable_probes);
    try std.testing.expectEqual(donor.transferred, (try progress.load(io)).?.offset);
    try std.testing.expectEqual(donor.transferred, try spool.length(io));
    try std.testing.expect(try client.resumeApplicationSnapshot(std.testing.allocator, io, spool, cut.index, progress));
    try std.testing.expectEqualDeep(donor.image, try Snapshot.NativePolicy.allow_native.openFile(io, spool, key, null, Wire.max_handoff_snapshot_bytes));
    if (at_limit) {
        try spool.writePositionalAll(io, "X", donor.image.length - 4096);
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.NativePolicy.allow_native.openFile(io, spool, key, null, Wire.max_handoff_snapshot_bytes));
        std.debug.print("Verified resumed QuePaxa snapshot and corruption rejection at {d} bytes\n", .{donor.image.length});
    }
}

test "QuePaxa learner resumes interrupted copy only for the same plan and cut" {
    const Wire = @import("quepaxa").wire.Protocol(3);
    const Download = Client(struct {
        pub const PeerProtocol = Wire;
    });
    const Donor = struct {
        const frame_limit = 1024;
        const key: [32]u8 = @splat(3);
        const plan: [32]u8 = @splat(4);
        const image: [32]u8 = @splat(5);
        calls: usize = 0,
        total: u64 = image.len,

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const transport_key = Wire.learnerKey(key, plan);
            const frame = try Wire.decode(&transport_key, frame_limit, request.body);
            const chunk = frame.message.learner_snapshot_chunk;
            const tail = self.total - 16;
            try std.testing.expectEqual(@as(u64, if (self.calls == 0) 0 else tail), chunk.offset);
            if (self.calls >= 2) try std.testing.expectEqual(self.total, chunk.max_total);
            if (self.calls != 0) try std.testing.expectEqual(image, chunk.image_id.?);
            self.calls += 1;
            if (self.calls == 2) return .{ .status = 503, .body = try a.dupe(u8, "") };
            return .{ .status = 200, .body = try Wire.encode(a, &transport_key, frame_limit, .{
                .from = frame.to,
                .to = frame.from,
                .slot = frame.slot,
                .correlation = try Wire.tag(request.body),
                .message = .{ .handoff_snapshot_piece = .{
                    .image_id = image,
                    .total = self.total,
                    .offset = chunk.offset,
                    .bytes = if (chunk.offset == 0) image[0..16] else image[16..],
                } },
            }) };
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var donor: Donor = .{};
    const client: Download = .{
        .group = 1,
        .epoch = 1,
        .donor = 1,
        .receiver = 2,
        .key = Donor.key,
        .endpoint = "http://donor.test",
        .transport = .{ .ptr = &donor, .vtable = &.{ .execute = Donor.execute } },
        .max_bytes = Donor.frame_limit,
        .timeout_ms = 5000,
    };
    {
        var protected = client;
        protected.required_snapshot_prefix = "AFRSPAY\x00\x03\x00\x00\x00";
        try std.testing.expectError(error.InvalidApplicationSnapshot, protected.requireSnapshotPrefix("AFRSPAY\x00\x02\x00\x00\x00"));
        try std.testing.expectError(error.InvalidApplicationSnapshot, protected.requireSnapshotPrefix("AFRSPAY\x00"));
        try protected.requireSnapshotPrefix("AFRSPAY\x00\x03\x00\x00\x00");
        protected.required_snapshot_prefix = "AFQASNP4";
        const file = try tmp.dir.createFile(io, "protected", .{ .read = true });
        defer file.close(io);
        const marker = SnapshotResume.learner(tmp.dir, "protected-marker", Donor.plan, 11);
        try std.testing.expectError(error.InvalidApplicationSnapshot, protected.resumeLearnerSnapshot(a, io, file, 11, Donor.plan, marker));
        try std.testing.expectEqual(@as(u64, 0), try file.length(io));
        try std.testing.expect(try marker.load(io) == null);
        try file.writePositionalAll(io, Donor.image[0..16], 0);
        try marker.save(io, file, .{ .image_id = Donor.image, .total = Donor.image.len, .offset = 16 });
        try std.testing.expectError(error.InvalidApplicationSnapshot, protected.resumeLearnerSnapshot(a, io, file, 11, Donor.plan, marker));
        try std.testing.expectEqual(@as(u64, 0), try file.length(io));
        try std.testing.expect(try marker.load(io) == null);
        donor.calls = 0;
    }
    // Pin the complete, synced marker used by the offline migration
    // auditor in scripts/recovery/quepaxa_journals.py. A partial prefix
    // must never be accepted as a fully confirmed image on that cut.
    {
        const file = try snapshot_files.create(io, tmp.dir, "confirmed", .preserve);
        defer file.close(io);
        try file.setLength(io, 4096);
        const confirmation = SnapshotResume.learner(tmp.dir, "final-marker", Donor.plan, 11);
        try confirmation.save(io, file, .{ .image_id = Donor.image, .total = 4096, .offset = 4096 });
        const marker_file = try tmp.dir.openFile(io, "final-marker", .{ .follow_symlinks = false });
        defer marker_file.close(io);
        var encoded: [120]u8 = undefined;
        try std.testing.expectEqual(encoded.len, try marker_file.length(io));
        try std.testing.expectEqual(encoded.len, try marker_file.readPositionalAll(io, &encoded, 0));
        var pin: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(&encoded, &pin, .{});
        try std.testing.expectEqualStrings("42a7e3ad0cfca828c060fe6055987e652fbb925f97423870fd4323a960743dc8", &std.fmt.bytesToHex(pin, .lower));
    }
    const progress = SnapshotResume.learner(tmp.dir, "marker", Donor.plan, 11);
    {
        const file = try snapshot_files.create(io, tmp.dir, "partial", .preserve);
        defer file.close(io);
        try std.testing.expectError(error.HandoffUnavailable, client.resumeLearnerSnapshot(a, io, file, 11, Donor.plan, progress));
        try std.testing.expectEqual(@as(u64, 16), (try progress.load(io)).?.offset);
        const pending = try progress.retainedTransfer(io, file);
        try std.testing.expectEqual(.quepaxa, pending.source);
        try std.testing.expectEqual(@as(u64, 16), pending.confirmed.?);
        try std.testing.expectEqual(Donor.image, pending.image_id);
        try std.testing.expectError(error.InvalidApplicationSnapshot, SnapshotResume.learner(tmp.dir, "marker", Donor.plan, 12).retainedTransfer(io, file));
        try std.testing.expect(try SnapshotResume.learner(tmp.dir, "marker", Donor.plan, 12).load(io) == null);
        try std.testing.expect(try SnapshotResume.learner(tmp.dir, "marker", @splat(9), 11).load(io) == null);
        if (@import("builtin").os.tag != .windows) {
            try std.testing.expect((try file.stat(io)).permissions.toMode() & 0o077 == 0);
            try std.testing.expect((try tmp.dir.statFile(io, "marker", .{})).permissions.toMode() & 0o077 == 0);
            try file.setPermissions(io, .fromMode(0o644));
        }
    }
    const file = try snapshot_files.create(io, tmp.dir, "partial", .preserve);
    defer file.close(io);
    if (@import("builtin").os.tag != .windows)
        try std.testing.expect((try file.stat(io)).permissions.toMode() & 0o077 == 0);
    try std.testing.expect(try client.resumeLearnerSnapshot(a, io, file, 11, Donor.plan, progress));
    try std.testing.expect(try client.resumeLearnerSnapshot(a, io, file, 11, Donor.plan, progress));
    try std.testing.expectEqual(@as(usize, 3), donor.calls);

    // Resume halfway through the tag at the package ceiling. A sparse
    // prefix exercises 64-bit spool offsets without copying the payload.
    donor.total = Wire.max_handoff_snapshot_bytes;
    const offset = donor.total - 16;
    try file.writePositionalAll(io, Donor.image[0..16], offset - 16);
    try progress.save(io, file, .{ .image_id = Donor.image, .total = donor.total, .offset = offset });
    try file.writePositionalAll(io, "torn", offset);
    try std.testing.expectError(error.InvalidApplicationSnapshot, progress.retainedTransfer(io, file));
    try std.testing.expect(try client.resumeLearnerSnapshot(a, io, file, 11, Donor.plan, progress));
    try std.testing.expectEqual(donor.total, try file.length(io));
    try std.testing.expectEqual(donor.total, (try progress.load(io)).?.offset);
    try std.testing.expectEqual(donor.total, (try progress.retainedTransfer(io, file)).confirmed.?);
    try std.testing.expectEqual(@as(usize, 4), donor.calls);
}

test "QuePaxa voter snapshot keeps only confirmed bytes when the last reply is canceled" {
    const Wire = @import("quepaxa").wire.Protocol(3);
    const Download = Client(struct {
        pub const PeerProtocol = Wire;
    });
    const Donor = struct {
        const key: [32]u8 = @splat(3);
        const magic = @import("application_snapshot.zig").Snapshot.protected_native_magic;
        const image: [32]u8 = @splat(5);
        const limit = 1024;
        calls: usize = 0,
        stopped: std.atomic.Value(bool) = .init(false),
        replace: ?std.Io.Dir = null,

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&key, limit, request.body);
            const chunk = frame.message.voter_snapshot_chunk;
            // The retry must request the final chunk again, without
            // retransmitting the durable prefix.
            try std.testing.expectEqual(@as(u64, if (self.calls == 0) 0 else magic.len), chunk.offset);
            if (chunk.offset != 0) try std.testing.expectEqual(image, chunk.image_id.?);
            self.calls += 1;
            if (self.calls == 2) {
                if (self.replace) |dir| {
                    try dir.rename("retry", dir, SnapshotResume.voter_partial, std.testing.io);
                } else self.stopped.store(true, .release);
            }
            return .{ .status = 200, .body = try Wire.encode(a, &key, limit, .{
                .from = frame.to,
                .to = frame.from,
                .slot = frame.slot,
                .correlation = try Wire.tag(request.body),
                .message = .{ .handoff_snapshot_piece = .{
                    .image_id = image,
                    .total = magic.len + image.len,
                    .offset = chunk.offset,
                    .bytes = if (chunk.offset == 0) magic else &image,
                } },
            }) };
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var donor: Donor = .{};
    const client: Download = .{
        .group = 1,
        .epoch = 1,
        .donor = 1,
        .receiver = 2,
        .key = Donor.key,
        .endpoint = "http://donor.test",
        .transport = .{ .ptr = &donor, .vtable = &.{ .execute = Donor.execute } },
        .max_bytes = Donor.limit,
        .timeout_ms = 5000,
        .required_snapshot_prefix = Donor.magic,
        .context = .{ .cancellation = operation.CancellationToken.fromAtomic(&donor.stopped) },
    };
    const enrollment: [32]u8 = @splat(7);
    const prefix: [32]u8 = @splat(9);
    const marker = SnapshotResume.voter(tmp.dir, enrollment, 11, prefix);
    const name = "candidate";
    try std.testing.expectError(error.Canceled, client.stageVoterSnapshot(a, io, tmp.dir, tmp.dir, name, enrollment, 11, prefix));
    try std.testing.expectEqual(@as(u64, Donor.magic.len), (try marker.load(io)).?.offset);
    try std.testing.expectEqual(@as(u64, Donor.magic.len), (try tmp.dir.statFile(io, SnapshotResume.voter_partial, .{})).size);
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, name, .{}));
    try std.testing.expect(try SnapshotResume.voter(tmp.dir, @splat(0), 11, prefix).load(io) == null);
    try std.testing.expect(try SnapshotResume.voter(tmp.dir, enrollment, 12, prefix).load(io) == null);
    try std.testing.expect(try SnapshotResume.voter(tmp.dir, enrollment, 11, @splat(0)).load(io) == null);
    donor.stopped.store(false, .release);
    try client.stageVoterSnapshot(a, io, tmp.dir, tmp.dir, name, enrollment, 11, prefix);
    try std.testing.expectEqual(@as(usize, 3), donor.calls);
    try std.testing.expectEqual(@as(u64, Donor.magic.len + Donor.image.len), (try tmp.dir.statFile(io, name, .{})).size);
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, SnapshotResume.voter_partial, .{}));
    try std.testing.expect(try marker.load(io) == null);
    if (@import("builtin").os.tag != .windows) {
        // The final authenticated frame was written to the original open
        // file. A different spool now owns the resumable name.
        donor = .{ .replace = tmp.dir };
        const retry = try snapshot_files.create(io, tmp.dir, "retry", .exclusive);
        defer retry.close(io);
        try retry.setLength(io, Donor.magic.len + Donor.image.len);
        try std.testing.expectError(error.SourceFileChanged, client.stageVoterSnapshot(a, io, tmp.dir, tmp.dir, "other", enrollment, 11, prefix));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "other", .{}));
        _ = try snapshot_files.pinStaging(io, tmp.dir, SnapshotResume.voter_partial, retry);
        try std.testing.expect(try marker.load(io) != null);
    }
}

test "QuePaxa negotiates earlier snapshot transfer limits before accepting bytes" {
    const Wire = @import("quepaxa").wire.Protocol(3);
    const Download = Client(struct {
        pub const PeerProtocol = Wire;
    });
    const Legacy = struct {
        const frame_limit = 256;
        const key: [32]u8 = @splat(0x33);
        const image: [32]u8 = @splat(0x42);
        accepted: u64,
        calls: usize = 0,

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frame = try Wire.decode(&key, frame_limit, request.body);
            const chunk = frame.message.voter_snapshot_chunk;
            try std.testing.expectEqual(@as(u64, 0), chunk.offset);
            const limits = [_]u64{ Wire.max_handoff_snapshot_bytes, Wire.legacy_max_handoff_snapshot_bytes, Wire.max_inline_handoff_snapshot_bytes };
            try std.testing.expectEqual(limits[self.calls], chunk.max_total);
            self.calls += 1;
            if (chunk.max_total != self.accepted) return .{ .status = 400, .body = try a.dupe(u8, "") };
            return .{ .status = 200, .body = try Wire.encode(a, &key, frame_limit, .{
                .from = frame.to,
                .to = frame.from,
                .slot = frame.slot,
                .correlation = try Wire.tag(request.body),
                .message = .{ .handoff_snapshot_piece = .{
                    .image_id = image,
                    .total = image.len,
                    .offset = 0,
                    .bytes = &image,
                } },
            }) };
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]u64{ Wire.legacy_max_handoff_snapshot_bytes, Wire.max_inline_handoff_snapshot_bytes }, 2..) |limit, calls| {
        const spool = try tmp.dir.createFile(io, "spool", .{ .read = true });
        defer spool.close(io);
        var donor: Legacy = .{ .accepted = limit };
        const client: Download = .{
            .group = 1,
            .epoch = 1,
            .donor = 1,
            .receiver = 2,
            .key = Legacy.key,
            .endpoint = "http://donor.test",
            .transport = .{ .ptr = &donor, .vtable = &.{ .execute = Legacy.execute } },
            .max_bytes = Legacy.frame_limit,
            .timeout_ms = 5000,
        };
        try std.testing.expect(try client.downloadVoterSnapshot(a, io, spool, 11));
        try std.testing.expectEqual(calls, donor.calls);
        try std.testing.expectEqual(@as(u64, Legacy.image.len), try spool.length(io));
    }
}
