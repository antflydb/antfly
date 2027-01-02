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

//! Local completion receipt for state machines with multiple durable outputs.
//! Each output must tolerate replay at the same group, original epoch and
//! index. The directory and every output form one application recovery unit.
const std = @import("std");
const snapshot_files = @import("../storage/snapshot_files.zig");
const builtin = @import("builtin");
const fs = @import("antfly_runtime_fs").fs_paths;
const raft = @import("raft_engine");
const checkpoint_storage = @import("replication_checkpoint");
const application_entry = @import("apply.zig");
const CheckpointFile = @import("checkpoint_file.zig").Kind;
const results_mod = @import("results.zig");
const Snapshot = @import("application_snapshot.zig").Snapshot;
const handoff = @import("../replication/handoff.zig");
const return_outcome = @import("../replication/return_outcome.zig");
const return_image = @import("../replication/return_image.zig");

pub const CheckpointedApply = struct {
    pub const Observer = results_mod.Observer;
    pub const Observation = results_mod.Observation;
    pub const TagCodec = results_mod.TagCodec;
    pub const SnapshotImages = Snapshot.Images;
    pub const SnapshotInstaller = struct {
        ptr: *anyopaque,
        /// Durably install both images. An interrupted call can resume with
        /// the identical images. The destination must be offline and fresh.
        install: *const fn (*anyopaque, SnapshotImages) anyerror!void,
    };
    pub const RaftImport = struct {
        plan: handoff.Plan,
        authorization: handoff.Authorization,
        seals: []const handoff.Receipt,
        image: return_image.Image,
        installer: *const fn (*anyopaque, u64, u64, [32]u8, return_image.Image) anyerror!void,
        ptr: *anyopaque,

        /// Validate both the signed source and the destination before
        /// provisioning a journal or resuming an interrupted installation.
        pub fn authorizedConfig(self: RaftImport, comptime Log: type, target: u64, observer: Observer) !Log.Config {
            const config = try self.plan.nativeLogConfig(Log, target, self.authorization, self.seals, self.image);
            // The native Raft handoff plan accepts only a clear AFDS image.
            // A local encrypted WAL cannot satisfy transfer protection.
            try observer.native_policy.check(false);
            return config;
        }
    };
    pub const Mode = enum { create, recover };
    const filename = "quepaxa-applied.v1";
    const size = 92;
    const snapshot_size = size + SnapshotClaim.encoded_size;
    io: std.Io,
    dir: std.Io.Dir,
    lock: std.Io.File,
    machine: raft.runtime.storage_iface.StateMachine,
    group: u64,
    application: u64,
    incarnation: ?[32]u8,
    index: u64 = 0,
    base_index: u64 = 0,
    hash: [32]u8 = @splat(0),
    uncertain: bool = false,
    results: ?results_mod.Results = null,
    resume_result: bool = false,
    pending_completion: ?PendingCompletion = null,
    completion_fault: if (builtin.is_test) ?CompletionFault else void = if (builtin.is_test) null else {},
    completion_failure: if (builtin.is_test) CapacityError else void = if (builtin.is_test) error.NoSpaceLeft else {},

    snapshot_state: union(enum) { none, pending: SnapshotClaim, restored: SnapshotClaim } = .none,

    const PendingCompletion = struct {
        index: u64,
        hash: [32]u8,
        failure: CapacityError = error.NoSpaceLeft,
        frame: ?results_mod.Results.PendingFrame = null,
    };

    const CompletionFault = enum { partial_receipt, checkpoint_directory_sync };
    const CapacityError = error{ NoSpaceLeft, DiskQuota };

    fn capacityError(err: anyerror) ?CapacityError {
        return switch (err) {
            error.NoSpaceLeft => error.NoSpaceLeft,
            error.DiskQuota => error.DiskQuota,
            else => null,
        };
    }

    /// Caller owns the directory handle and supplies the log while it is
    /// quiescent. Only provision an empty projection with create. Reopen an
    /// existing dataset with recover, even when its checkpoint is at zero.
    pub fn open(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode) !CheckpointedApply {
        return openInternal(io, dir, log, machine, mode, null, null, null);
    }

    pub fn openWithResults(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: Observer) !CheckpointedApply {
        return openInternal(io, dir, log, machine, mode, observer, null, null);
    }

    /// The caller holds the destination replica's enrollment lock. The
    /// installer must publish the exact image durably and resume an earlier
    /// attempt for the same origin. The application checkpoint is published last.
    pub fn openRaftImport(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: Observer, input: RaftImport) !CheckpointedApply {
        const expected = try input.authorizedConfig(@TypeOf(log.*), log.config.node, observer);
        if (!std.meta.eql(expected, log.config)) return error.WrongApplicationHistory;
        if (mode == .create and (log.store.last_lsn != 1 or log.committed != input.plan.index))
            return error.ExistingApplicationSnapshot;
        return openInternal(io, dir, log, machine, mode, observer, null, input);
    }

    fn openInternal(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: ?Observer, restoring: ?SnapshotClaim, import: ?RaftImport) !CheckpointedApply {
        const base_index = if (log.config.snapshot_base) |base| base.index else 0;
        if (mode == .create and base_index != 0 and import == null) return error.ApplicationSnapshotRecoveryRequired;
        if (observer) |obs| if (obs.native_first_application) |application| {
            if (application == 0 or application != log.config.application) return error.WrongApplicationCheckpoint;
        };
        const lock = dir.createFile(io, "quepaxa-applied.lock", .{ .read = true, .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
            error.WouldBlock => return error.ApplicationAlreadyOpen,
            else => return err,
        };
        errdefer lock.close(io);
        var self = CheckpointedApply{ .io = io, .dir = dir, .lock = lock, .machine = machine, .group = log.config.group, .application = log.config.application, .incarnation = log.config.incarnation, .base_index = base_index };
        errdefer if (self.results) |results| results.close();
        if (mode == .create) {
            if (observer) |obs| {
                if (try exists(io, dir)) return error.PathAlreadyExists;
                const format: results_mod.JournalFormat = if (obs.compact_tags == null) .legacy else .compact;
                // Enrollment can resume with an empty, unpublished journal.
                const name = results_mod.Results.filenameFor(format);
                const file = CheckpointFile.result.open(io, dir, name, .read_write) catch |err| switch (err) {
                    error.FileNotFound => try snapshot_files.create(io, dir, name, .exclusive),
                    else => return err,
                };
                self.results = .{ .io = io, .file = file, .observer = obs, .group = self.group, .application = self.application, .base_index = base_index, .format = format };
                if (try snapshot_files.stagingSize(io, file) != 0) return error.ExistingApplicationResults;
                try file.sync(io);
                try fs.syncDirectoryHandlePortable(io, dir);
            }
            self.index = base_index;
            self.hash = try log.prefixHash(base_index);
            if (import) |input| try input.installer(input.ptr, self.group, base_index, self.hash, input.image);
            try self.publish(self.index, self.hash, false);
        } else {
            const cursor = CheckpointFile.cursor.open(io, dir, filename, .read_only) catch |err| switch (err) {
                error.FileNotFound => if (base_index != 0) return error.ApplicationSnapshotRecoveryRequired else return err,
                else => return err,
            };
            defer cursor.close(io);
            var buffer: [snapshot_size]u8 = undefined;
            const len = try cursor.length(io);
            if (len != size and len != snapshot_size) return error.InvalidApplicationCheckpoint;
            const bytes = buffer[0..@intCast(len)];
            if (try cursor.readPositionalAll(io, bytes, 0) != bytes.len) return error.InvalidApplicationCheckpoint;
            const digest_at = bytes.len - 32;
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(bytes[0..digest_at], &digest, .{});
            if (!std.mem.eql(u8, &digest, bytes[digest_at..])) return error.InvalidApplicationCheckpoint;
            if (std.mem.readInt(u64, bytes[4..12], .little) != self.group or std.mem.readInt(u64, bytes[12..20], .little) != self.application) return error.WrongApplicationCheckpoint;
            self.index = std.mem.readInt(u64, bytes[20..28], .little);
            self.hash = bytes[28..60].*;
            const magic = bytes[0..4];
            const pending = std.mem.eql(u8, magic, "QPR1") or std.mem.eql(u8, magic, "QPR2");
            const archived = std.mem.eql(u8, magic, "QPC6") or std.mem.eql(u8, magic, "QPC7");
            const restored = std.mem.eql(u8, magic, "QPC3") or std.mem.eql(u8, magic, "QPC5") or std.mem.eql(u8, magic, "QPC7");
            const format: results_mod.JournalFormat = if (archived or std.mem.eql(u8, magic, "QPC4") or std.mem.eql(u8, magic, "QPC5") or std.mem.eql(u8, magic, "QPR2"))
                .compact
            else
                .legacy;
            if (bytes.len == snapshot_size) {
                if (observer == null) return error.InvalidApplicationCheckpoint;
                const claim = try SnapshotClaim.decode(bytes[60..][0..SnapshotClaim.encoded_size]);
                if (restoring) |incoming| if (!std.meta.eql(claim, incoming)) return error.ConflictingApplicationSnapshot;
                if (pending) {
                    if (self.index != self.base_index) return error.InvalidApplicationCheckpoint;
                    if (restoring == null) return error.ApplicationSnapshotRecoveryRequired;
                    self.snapshot_state = .{ .pending = claim };
                } else if (restored) {
                    if (self.index < claim.index) return error.InvalidApplicationCheckpoint;
                    self.snapshot_state = .{ .restored = claim };
                } else {
                    return error.InvalidApplicationCheckpoint;
                }
            } else if (!std.mem.eql(u8, magic, if (observer == null) "QPC1" else if (archived) "QPC6" else if (format == .compact) "QPC4" else "QPC2")) return error.InvalidApplicationCheckpoint;
            if (!std.meta.eql(self.hash, try log.prefixHash(self.index))) return error.WrongApplicationHistory;
            if (observer) |obs| {
                if (format == .compact and obs.compact_tags == null) return error.UnsupportedApplicationResult;
                const file = try CheckpointFile.result.open(io, dir, results_mod.Results.filenameFor(format), .read_write);
                self.results = .{ .io = io, .file = file, .observer = obs, .group = self.group, .application = self.application, .base_index = base_index, .format = format };
                if (archived) {
                    self.results.?.archive = try results_mod.Results.Archive.open(io, dir, log);
                    if (self.snapshot_state == .restored and self.results.?.archive.?.index < self.snapshot_state.restored.index)
                        return error.InvalidApplicationCheckpoint;
                }
                if (self.snapshot_state != .pending) self.resume_result = try self.results.?.recover(log, self.index, self.hash);
            }
            // A previous process may have stopped after rename and before
            // directory fsync. Settle that publication before serving a read.
            try fs.syncDirectoryHandlePortable(io, dir);
        }
        return self;
    }

    /// Call at a pinned application boundary before allowing another apply.
    /// The caller supplies images taken at the specified published index.
    pub fn exportSnapshot(self: *const CheckpointedApply, alloc: std.mem.Allocator, log: anytype, images: SnapshotImages, key: [32]u8, limit: usize) ![]u8 {
        const index = try self.appliedIndex(log.config.group);
        if (index == 0 or index != images.index or self.nativeFirstApplication() != @as(?u64, log.config.application))
            return error.InvalidApplicationSnapshot;
        // The legacy two-image format cannot carry protected native bytes.
        const journal = self.results orelse return error.ApplicationResultsUnavailable;
        try journal.observer.native_policy.check(false);
        const cut = try self.snapshotCut(log, index);
        const image_bytes = try std.math.add(usize, images.projection.len, images.native.len);
        const bytes = try self.readSnapshotResults(alloc, log, cut, image_bytes, limit);
        defer alloc.free(bytes);
        return Snapshot.seal(alloc, cut, images, bytes, key, self.incarnation);
    }

    fn snapshotCut(self: *const CheckpointedApply, log: anytype, index: u64) !Snapshot.Cut {
        if (index == 0) return error.InvalidApplicationSnapshot;
        if (self.group != log.config.group or self.application != log.config.application or
            !std.meta.eql(self.incarnation, log.config.incarnation) or
            !std.mem.eql(u8, &self.hash, &try log.prefixHash(index))) return error.WrongApplicationHistory;
        return .{ .group = self.group, .application = self.application, .index = index, .prefix = self.hash };
    }

    fn readSnapshotResults(self: *const CheckpointedApply, alloc: std.mem.Allocator, log: anytype, cut: Snapshot.Cut, image_bytes: usize, limit: usize) ![]u8 {
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        const overhead = try Snapshot.encodedSize(image_bytes, 0, 0);
        if (overhead > limit) return error.SnapshotTooLarge;
        const bytes = try results.readLegacyPrefix(alloc, log, cut.index, limit - overhead);
        errdefer alloc.free(bytes);
        try results.validatePrefix(log, cut.index, bytes);
        return bytes;
    }

    pub const NativeSnapshotPin = struct {
        native_policy: Snapshot.NativePolicy,
        alloc: std.mem.Allocator,
        cut: Snapshot.Cut,
        incarnation: ?[32]u8,
        results: results_mod.Results.PinnedPrefix,
        source: checkpoint_storage.Pin,

        pub fn deinit(self: NativeSnapshotPin) void {
            self.source.deinit();
            self.results.deinit();
        }

        pub fn writeFile(self: NativeSnapshotPin, io: std.Io, file: std.Io.File, key: [32]u8, limit: usize) !void {
            try self.writeFileWithReceipts(io, file, key, limit, try self.validateReceipts(limit, null));
        }

        /// Compaction can use its private log to omit expired outcomes from
        /// the exported checkpoint as well as the installed result archive.
        pub fn writeRetainedFile(self: NativeSnapshotPin, io: std.Io, file: std.Io.File, key: [32]u8, limit: usize, log: anytype) !void {
            if (log.config.group != self.cut.group or log.config.application != self.cut.application or
                !std.meta.eql(log.config.incarnation, self.incarnation) or
                !std.meta.eql(try log.prefixHash(self.cut.index), self.cut.prefix)) return error.WrongApplicationHistory;
            const expiry = results_mod.Results.SnapshotExpiry.fromLog(log);
            try self.writeFileWithReceipts(io, file, key, limit, try self.validateReceipts(limit, expiry));
        }

        fn writeFileWithReceipts(self: NativeSnapshotPin, io: std.Io, file: std.Io.File, key: [32]u8, limit: usize, receipts: results_mod.Results.SnapshotPrefix) !void {
            var image = try self.source.materialize(self.alloc);
            defer image.deinit(self.alloc);
            switch (image) {
                .bytes => return error.ApplicationSnapshotUnavailable,
                .artifact => |artifact| try Snapshot.writeNativeFile(self.native_policy, io, file, self.cut, artifact, receipts, key, self.incarnation, limit),
            }
        }

        pub fn materialize(self: NativeSnapshotPin, key: [32]u8, limit: usize) ![]u8 {
            const receipts = try self.validateReceipts(limit, null);
            var image = try self.source.materialize(self.alloc);
            defer image.deinit(self.alloc);
            return switch (image) {
                .bytes => error.ApplicationSnapshotUnavailable,
                .artifact => |artifact| Snapshot.sealNative(self.native_policy, self.alloc, self.cut, artifact, receipts, key, self.incarnation, limit),
            };
        }

        fn validateReceipts(self: NativeSnapshotPin, limit: usize, expiry: ?results_mod.Results.SnapshotExpiry) !results_mod.Results.SnapshotPrefix {
            const receipts = try self.results.validateWithExpiry(expiry);
            if (try Snapshot.encodedSize(0, 0, receipts.packed_len) > limit) return error.SnapshotTooLarge;
            return receipts;
        }
    };

    /// The peer serializes this pin with application and WAL mutation.
    pub fn pinNativeSnapshot(self: *const CheckpointedApply, alloc: std.mem.Allocator, log: anytype, index: u64, limit: usize) !NativeSnapshotPin {
        if (index != try self.appliedIndex(log.config.group)) return error.InvalidApplicationSnapshot;
        if (self.application != log.config.application or !std.meta.eql(self.incarnation, log.config.incarnation))
            return error.WrongApplicationHistory;
        const journal = self.results orelse return error.ApplicationResultsUnavailable;
        if (index <= journal.base_index) return error.InvalidApplicationSnapshot;
        const slots = std.math.cast(usize, index - journal.base_index) orelse return error.SnapshotTooLarge;
        if (try Snapshot.encodedSize(0, 0, slots) > limit) return error.SnapshotTooLarge;
        const receipts = try journal.pinSnapshotPrefix(alloc, self.dir, log, index);
        errdefer receipts.deinit();
        if (!std.mem.eql(u8, &self.hash, &receipts.proof.end.hash)) return error.WrongApplicationHistory;
        const cut: Snapshot.Cut = .{ .group = self.group, .application = self.application, .index = index, .prefix = self.hash };
        const source = (try self.machine.prepareSnapshot(cut.group, index)) orelse return error.ApplicationSnapshotUnavailable;
        return .{ .native_policy = journal.observer.native_policy, .alloc = alloc, .cut = cut, .incarnation = self.incarnation, .results = receipts, .source = source };
    }

    pub fn restoredSnapshotIndex(self: *const CheckpointedApply) ?u64 {
        return switch (self.snapshot_state) {
            .restored => |claim| claim.index,
            .pending, .none => null,
        };
    }

    pub fn canRestoreSnapshot(self: *const CheckpointedApply) !bool {
        const results = self.results orelse return false;
        return self.snapshot_state == .none and self.index == self.base_index and try results.file.length(self.io) == 0;
    }

    pub fn captureNativeSnapshot(self: *CheckpointedApply, alloc: std.mem.Allocator, peer: anytype, random: std.Random, max_entries: usize, max_rounds: usize, limit: usize) ![]u8 {
        const pinned = try self.captureNativeSnapshotPin(alloc, peer, random, max_entries, max_rounds, limit);
        defer pinned.deinit();
        return pinned.materialize(peer.config.key, limit);
    }

    /// Pin the physical image and outcomes under the same fresh quorum read.
    /// The caller owns the pin and materializes it outside the peer mutex.
    pub fn captureNativeSnapshotPin(self: *CheckpointedApply, alloc: std.mem.Allocator, peer: anytype, random: std.Random, max_entries: usize, max_rounds: usize, limit: usize) !NativeSnapshotPin {
        const Capture = struct {
            checkpoint: *const CheckpointedApply,
            log: @TypeOf(peer.log),
            alloc: std.mem.Allocator,
            limit: usize,
            pinned: ?NativeSnapshotPin = null,

            pub fn open(capture: *@This(), index: u64) !void {
                capture.pinned = try capture.checkpoint.pinNativeSnapshot(capture.alloc, capture.log, index, capture.limit);
            }
        };
        var capture: Capture = .{ .checkpoint = self, .log = peer.log, .alloc = alloc, .limit = limit };
        errdefer if (capture.pinned) |pinned| pinned.deinit();
        _ = try peer.readSnapshot(self, random, max_entries, max_rounds, &capture);
        return capture.pinned orelse error.ApplicationSnapshotUnavailable;
    }

    /// Offline installation into a provisioned index-zero checkpoint. The
    /// retained log and configured key must come from an independent source.
    /// A durable claim fences ordinary startup until both images and results
    /// are durable. Only this same authenticated package can resume a cut.
    pub fn restoreSnapshot(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, observer: Observer, encoded: []const u8, key: [32]u8, limit: usize, installer: SnapshotInstaller) !void {
        const snapshot = try Snapshot.open(encoded, key, log.config.incarnation, limit);
        try observer.native_policy.check(false);
        if (snapshot.images.native_manifest != null) return error.InvalidApplicationSnapshot;
        if (observer.native_first_application != @as(?u64, log.config.application)) return error.WrongApplicationCheckpoint;
        try validateRestoreCut(log, snapshot.cut);
        return restorePackage(io, dir, log, machine, observer, snapshot, installer);
    }

    /// Offline restore of a combined image, using the state machine's physical
    /// installer. The caller exclusively owns the destination replica root.
    /// The retained log supplies both the history proof and replay term.
    pub const ProtectedNativeInstaller = struct {
        ptr: *anyopaque,
        install: *const fn (ptr: *anyopaque, group: u64, index: u64, term: u64, encoded: []const u8, witness: []const u8) anyerror!void,
    };

    pub fn restoreNativeSnapshot(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, observer: Observer, encoded: []const u8, key: [32]u8, limit: usize, max_index: u64, protected: ?ProtectedNativeInstaller) !void {
        const snapshot = try checkedNativeSnapshot(log, encoded, key, limit, max_index);
        try observer.native_policy.check(snapshot.images.protected_native);
        var self = try openInternal(io, dir, log, machine, .recover, observer, snapshotClaim(snapshot.cut, snapshot.tag), null);
        defer self.deinit();
        return self.restoreOpenedNativeSnapshot(log, snapshot, protected);
    }

    /// Reopen using an authenticated file from the exclusively owned replica
    /// root. A completed claim needs only the streamed package and WAL proof.
    /// An incomplete installation borrows a read-only mapping for the native ABI.
    pub fn openNativeSnapshotFile(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, observer: Observer, file: std.Io.File, verified: Snapshot.NativeFile, key: [32]u8, limit: usize, protected: ?ProtectedNativeInstaller) !CheckpointedApply {
        try observer.native_policy.check(verified.protected_native);
        try validateRestoreCut(log, verified.cut);
        const claim = snapshotClaim(verified.cut, verified.tag);
        var self = try openInternal(io, dir, log, machine, .recover, observer, claim, null);
        errdefer self.deinit();
        if (self.snapshot_state == .restored) {
            try results_mod.Results.verifySnapshotFile(log, claim.index, io, file, verified.results_offset, verified.results_len, verified.results_encoding, observer.rejection);
            return self;
        }
        if (try file.length(io) != verified.length) return error.InvalidApplicationSnapshot;
        var mapping = try file.createMemoryMap(io, .{
            .len = verified.length,
            .protection = .{ .read = true },
            .populate = false,
        });
        defer mapping.destroy(io);
        const snapshot = try checkedNativeSnapshot(log, mapping.memory, key, limit, claim.index);
        if (!std.meta.eql(claim, snapshotClaim(snapshot.cut, snapshot.tag))) return error.ConflictingApplicationSnapshot;
        try self.restoreOpenedNativeSnapshot(log, snapshot, protected);
        return self;
    }

    fn restoreOpenedNativeSnapshot(checkpoint: *CheckpointedApply, log: anytype, snapshot: Snapshot, protected: ?ProtectedNativeInstaller) !void {
        const position = try log.committedPosition(snapshot.cut.index);
        const verified_installer = if (snapshot.images.protected_native) protected orelse return error.ApplicationSnapshotUnavailable else null;

        const Installer = struct {
            machine: raft.runtime.storage_iface.StateMachine,
            group: u64,
            term: u64,
            protected: ?ProtectedNativeInstaller,

            fn install(raw: *anyopaque, images: SnapshotImages) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.protected) |handler| {
                    return handler.install(handler.ptr, self.group, images.index, self.term, images.native, images.native_manifest orelse return error.InvalidApplicationSnapshot);
                }
                // applyReady borrows the authenticated bytes for the duration
                // of the synchronous storage installation.
                try self.machine.applyReady(self.group, .{
                    .metadata = .{ .index = images.index, .term = self.term },
                    .data = @constCast(images.native),
                }, &.{}, &.{});
            }
        };
        var installer: Installer = .{ .machine = checkpoint.machine, .group = snapshot.cut.group, .term = position.epoch, .protected = verified_installer };
        return checkpoint.restoreOpenedPackage(log, snapshot, .{ .ptr = &installer, .install = Installer.install });
    }

    pub fn checkedNativeSnapshot(log: anytype, encoded: []const u8, key: [32]u8, limit: usize, max_index: u64) !Snapshot {
        const snapshot = try Snapshot.open(encoded, key, log.config.incarnation, limit);
        try verifyNativeSnapshotCut(log, snapshot, max_index);
        return snapshot;
    }

    pub fn verifyNativeSnapshotCut(log: anytype, snapshot: Snapshot, max_index: u64) !void {
        if (snapshot.images.native_manifest == null) return error.InvalidApplicationSnapshot;
        try verifySnapshotCut(log, snapshot.cut, max_index);
    }

    pub fn verifySnapshotCut(log: anytype, cut: Snapshot.Cut, max_index: u64) !void {
        if (cut.index > max_index) return error.InvalidApplicationSnapshot;
        try validateRestoreCut(log, cut);
    }

    fn validateRestoreCut(log: anytype, cut: Snapshot.Cut) !void {
        if (cut.group != log.config.group or cut.application != log.config.application)
            return error.WrongApplicationCheckpoint;
        if (!std.mem.eql(u8, &cut.prefix, &try log.prefixHash(cut.index))) return error.WrongApplicationHistory;
    }

    fn snapshotClaim(cut: Snapshot.Cut, tag: [32]u8) SnapshotClaim {
        return .{ .index = cut.index, .tag = tag };
    }

    fn restorePackage(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, observer: Observer, snapshot: Snapshot, installer: SnapshotInstaller) !void {
        var self = try openInternal(io, dir, log, machine, .recover, observer, snapshotClaim(snapshot.cut, snapshot.tag), null);
        defer self.deinit();
        return self.restoreOpenedPackage(log, snapshot, installer);
    }

    fn restoreOpenedPackage(self: *CheckpointedApply, log: anytype, snapshot: Snapshot, installer: SnapshotInstaller) !void {
        const index = snapshot.cut.index;
        const claim = snapshotClaim(snapshot.cut, snapshot.tag);
        const io = self.io;
        const results = &self.results.?;
        try results.validateEncodedPrefix(log, index, snapshot.results, snapshot.results_encoding);
        switch (self.snapshot_state) {
            .restored => return,
            .pending => {},
            .none => {
                if (self.index != self.base_index or try results.file.length(io) != 0) return error.ExistingApplicationSnapshot;
                // Publish the package claim and the older-reader fence with
                // one rename, before modifying either application store.
                self.snapshot_state = .{ .pending = claim };
                try self.publish(self.base_index, self.hash, true);
            },
        }
        // The installer can resume a partially published image of this cut.
        // Do not make the result journal or shared cursor visible first.
        try installer.install(installer.ptr, snapshot.images);
        if (results.format == .compact and snapshot.images.native_manifest != null and index > self.base_index) {
            try results.installSnapshotArchive(self.dir, log, index, snapshot.results, snapshot.results_encoding);
            // The archived prefix must survive before the cursor can refer to it.
            try fs.syncDirectoryHandlePortable(io, self.dir);
        } else {
            try results.installSnapshotPrefix(log, index, snapshot.results, snapshot.results_encoding);
        }
        self.snapshot_state = .{ .restored = claim };
        try self.publish(index, snapshot.cut.prefix, true);
        self.index = index;
        self.hash = snapshot.cut.prefix;
    }

    const SnapshotClaim = struct {
        const encoded_size = 40;
        index: u64,
        tag: [32]u8,

        fn decode(bytes: *const [encoded_size]u8) !SnapshotClaim {
            const index = std.mem.readInt(u64, bytes[0..8], .big);
            if (index == 0) return error.InvalidApplicationCheckpoint;
            return .{ .index = index, .tag = bytes[8..40].* };
        }

        fn encode(self: SnapshotClaim, bytes: *[encoded_size]u8) void {
            std.mem.writeInt(u64, bytes[0..8], self.index, .big);
            bytes[8..40].* = self.tag;
        }
    };

    pub fn deinit(self: *CheckpointedApply) void {
        if (self.results) |results| results.close();
        self.lock.close(self.io);
        self.* = undefined;
    }

    pub fn appliedIndex(self: *const CheckpointedApply, group: u64) !u64 {
        if (self.uncertain) return error.ApplicationRecoveryRequired;
        if (self.group != group) return error.WrongApplicationCheckpoint;
        if (self.pending_completion) |*pending| return pending.failure;
        return self.index;
    }

    /// Transfer only the checkpoint and result journal when the sealed
    /// predecessor and its successor share the same physical projection.
    /// The caller drains the predecessor's application and locks the
    /// successor directory. Publish the cursor after the journal is durable.
    pub fn seedSuccessor(self: *const CheckpointedApply, target: std.Io.Dir, log: anytype, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        const cut = log.config.parent orelse return error.ParentHistoryRequired;
        if (try self.appliedIndex(log.config.group) != cut.index) return error.WrongApplicationHistory;
        try self.seedSuccessorPrefix(target, log, context);
    }

    pub fn exists(io: std.Io, dir: std.Io.Dir) !bool {
        return CheckpointFile.cursor.exists(io, dir, filename);
    }

    /// Called after selecting and reopening an archived generation under
    /// the root lock. Its checkpoint is now authoritative for this voter.
    pub fn reclaimRootJournal(io: std.Io, root: std.Io.Dir) !void {
        const Results = results_mod.Results;
        for ([_][]const u8{ filename, Results.filenameFor(.legacy), Results.filenameFor(.compact) }) |name| {
            root.deleteFile(io, name) catch |err| if (err != error.FileNotFound) return err;
        }
        try fs.syncDirectoryHandlePortable(io, root);
    }

    /// Reuse a retained voter's durable local projection when the old process
    /// stopped short of the seal. Its cursor and any complete pending result
    /// must be on the authenticated inherited WAL prefix.
    pub fn seedSuccessorPrefix(self: *const CheckpointedApply, target: std.Io.Dir, log: anytype, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        const cut = log.config.parent orelse return error.ParentHistoryRequired;
        const index = try self.appliedIndex(log.config.group);
        if (self.application != log.config.application or self.base_index != 0 or index > cut.index or
            !std.meta.eql(self.hash, try log.prefixHash(index))) return error.WrongApplicationHistory;
        if (try exists(self.io, target)) return;
        if (self.resume_result and index == cut.index) return error.WrongApplicationHistory;
        try self.copyCursor(target, index, context);
    }

    /// The caller holds the voter root lock and drains the source before
    /// staging. Both generations use the same projection and may share the
    /// result journal. Future learner and compaction pins must retain the
    /// projection's transfer policy when this cursor replaces the source.
    pub fn openCompactedCursor(self: *const CheckpointedApply, target: std.Io.Dir, log: anytype) !CheckpointedApply {
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        try self.stageCompactedCursor(target, log, results);
        var replacement = try openWithResults(self.io, target, log, self.machine, .recover, results.observer);
        errdefer replacement.deinit();
        try replacement.confirmCompactedVoting(log);
        return replacement;
    }

    fn stageCompactedCursor(self: *const CheckpointedApply, target: std.Io.Dir, log: anytype, results: results_mod.Results) !void {
        const index = try self.appliedIndex(log.config.group);
        const base = if (log.config.snapshot_base) |anchor| anchor.index else 0;
        if (self.application != log.config.application or !std.meta.eql(self.incarnation, log.config.incarnation) or
            self.base_index != base or self.snapshot_state == .pending or index > log.committed or
            (self.resume_result and index == log.committed) or
            !std.meta.eql(self.hash, try log.prefixHash(index)))
            return error.WrongApplicationHistory;
        if (try exists(self.io, target)) return error.PathAlreadyExists;
        if (results.format == .compact) {
            const archive = try results_mod.Results.Archive.open(self.io, target, log);
            defer archive.file.close(self.io);
            if (archive.index < results.tailBase() or archive.index > index)
                return error.WrongApplicationHistory;
            const end = try results.prefixBytes(try std.math.add(u64, index, @intFromBool(self.resume_result)));
            try self.copyJournalRange(target, results.file, results_mod.Results.filenameFor(results.format), try results.prefixBytes(archive.index), end, .{});
            return self.publishStagedCursor(target, index, archive);
        }
        if (results.archive != null) return error.WrongApplicationHistory;
        const length = try results.prefixBytes(try std.math.add(u64, index, @intFromBool(self.resume_result)));
        const stat = try results.file.stat(self.io);
        if (stat.size == length and snapshot_files.canLink(stat)) reuse: {
            try results.file.sync(self.io);
            const name = results_mod.Results.filenameFor(results.format);
            std.Io.Dir.hardLink(self.dir, name, target, name, self.io, .{}) catch |err| switch (err) {
                error.AccessDenied, error.PermissionDenied, error.OperationUnsupported, error.CrossDevice, error.LinkQuotaExceeded => break :reuse,
                else => return err,
            };
            return self.publishStagedCursor(target, index, null);
        }
        // A partial unpublished frame is excluded when a separate file is
        // needed. Successor roots always use this private-copy path.
        try self.copyCursor(target, index, .{});
    }

    fn copyCursor(self: *const CheckpointedApply, target: std.Io.Dir, index: u64, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        const length = try results.prefixBytes(try std.math.add(u64, index, @intFromBool(self.resume_result)));
        if (results.archive) |archive| {
            const archive_size = std.math.cast(usize, try archive.file.length(self.io)) orelse return error.SnapshotTooLarge;
            try self.copyJournalRange(target, archive.file, results_mod.Results.Archive.filename, 0, archive_size, context);
        }
        try self.copyJournalRange(target, results.file, results_mod.Results.filenameFor(results.format), 0, length, context);
        try self.publishStagedCursor(target, index, results.archive);
    }

    fn copyJournalRange(self: *const CheckpointedApply, target: std.Io.Dir, source: std.Io.File, name: []const u8, start: usize, end: usize, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        var file = try target.createFileAtomic(self.io, name, .{ .permissions = snapshot_files.permissions, .replace = true });
        defer file.deinit(self.io);
        var buffer: [16 * 1024]u8 = undefined;
        var offset = start;
        while (offset < end) {
            try context.ensureActive();
            const bytes = buffer[0..@min(end - offset, buffer.len)];
            if (try source.readPositionalAll(self.io, bytes, offset) != bytes.len)
                return error.InvalidApplicationResultsLength;
            try file.file.writeStreamingAll(self.io, bytes);
            offset += bytes.len;
        }
        try file.file.sync(self.io);
        try file.replace(self.io);
    }

    fn publishStagedCursor(self: *const CheckpointedApply, target: std.Io.Dir, index: u64, archive: ?results_mod.Results.Archive) !void {
        try fs.syncDirectoryHandlePortable(self.io, target);
        var seeded = self.*;
        seeded.dir = target;
        seeded.results.?.archive = archive;
        try seeded.publish(index, self.hash, false);
    }

    pub fn isApplyRetryable(self: *const CheckpointedApply, err: anyerror) bool {
        return !self.uncertain and ((capacityError(err) != null and (self.pending_completion != null or self.resume_result)) or
            self.machine.isApplyRetryable(self.group, err));
    }

    fn beginApplySpan(self: *const CheckpointedApply, index: u64) @import("antfly_local_sources").api_query_contract.operation_trace.Span {
        const Span = @import("antfly_local_sources").api_query_contract.operation_trace.Span;
        var span = Span.begin(.consensus_apply);
        span.shard = self.group;
        span.apply_index = index;
        return span;
    }

    /// Invoked under the peer's apply lock. Keep the old cursor until
    /// every durable output for this entry has been published.
    pub fn applyEntry(self: *CheckpointedApply, entry: anytype) !void {
        var span = self.beginApplySpan(entry.slot.index);
        defer span.finishLockedApply();
        errdefer span.failure = error.CheckpointApplyFailed;
        const before = try self.appliedIndex(entry.slot.group);
        if (entry.slot.index != try std.math.add(u64, before, 1)) return error.NoncontiguousApplication;
        var completion: PendingCompletion = .{ .index = entry.slot.index, .hash = entry.extendPrefix(self.hash) };
        if (self.results) |results| {
            const already_recorded = self.resume_result and (results.recoverRecord(entry.slot.index, entry.value, completion.hash) catch |err| {
                if (capacityError(err) == null) self.uncertain = true;
                return err;
            });
            if (!already_recorded) {
                const observation = results.observer.apply(results.observer.ptr, self.machine, self.group, application_entry.committedEntry(entry)) catch |err| {
                    if (!self.machine.isApplyRetryable(self.group, err)) self.uncertain = true;
                    return err;
                };
                completion.frame = results.encodeAppend(entry.slot.index, entry.value, completion.hash, observation) catch |err| {
                    self.uncertain = true;
                    return err;
                };
            }
            self.resume_result = false;
        } else try application_entry.deliver(self.machine, entry);
        self.finishCompletion(&completion) catch |err| {
            if (capacityError(err)) |failure| {
                completion.failure = failure;
                self.pending_completion = completion;
            } else self.uncertain = true;
            return err;
        };
    }

    /// After ENOSPC or EDQUOT, retry the authenticated receipt and checkpoint
    /// only. Entry effects are complete and must stay fenced from reads
    /// and snapshots until their completion cursor is durable.
    pub fn resumeCompletion(self: *CheckpointedApply, log: anytype) !bool {
        if (self.uncertain) return error.ApplicationRecoveryRequired;
        const completion = if (self.pending_completion) |*pending| pending else return false;
        var span = self.beginApplySpan(completion.index);
        defer span.finishLockedApply();
        errdefer span.failure = error.CheckpointApplyFailed;
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        if (log.config.group != self.group or log.config.application != self.application or
            !std.meta.eql(log.config.incarnation, self.incarnation) or
            !std.mem.eql(u8, &completion.hash, &(try log.prefixHash(completion.index))))
            return error.WrongApplicationHistory;
        self.finishCompletion(completion) catch |err| {
            if (capacityError(err)) |failure| completion.failure = failure else self.uncertain = true;
            return err;
        };
        self.pending_completion = null;
        return true;
    }

    fn finishCompletion(self: *CheckpointedApply, completion: *PendingCompletion) !void {
        if (completion.frame) |*frame| {
            const results = self.results.?;
            if (builtin.is_test) if (self.completion_fault == .partial_receipt) {
                const start = try results.prefixBytes(self.index);
                try results.file.writePositionalAll(self.io, frame.bytes()[0..7], start);
                return self.completion_failure;
            };
            try results.writeAppend(completion.index, frame);
            completion.frame = null;
        }
        try self.publish(completion.index, completion.hash, true);
        self.index = completion.index;
        self.hash = completion.hash;
    }

    pub fn supportsCommandResults(self: *const CheckpointedApply) bool {
        return self.results != null;
    }

    pub fn nativeFirstApplication(self: *const CheckpointedApply) ?u64 {
        return if (self.results) |results| results.observer.native_first_application else null;
    }

    pub fn commandResult(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) !@import("../common/replicated_write.zig").CommandResult {
        if (index > try self.appliedIndex(group)) return error.ApplicationResultPending;
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        return results.outcome(index, value, hash);
    }

    pub fn checkResult(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) !void {
        _ = try (try self.commandResult(group, index, value, hash)).requireSuccess();
    }

    /// Call under the replica root lock after reopening the checkpoint and
    /// replaying through the sealed predecessor cut.
    pub fn confirmCompactedVoting(self: *const CheckpointedApply, log: anytype) !void {
        if (self.application != log.config.application) return error.WrongApplicationCheckpoint;
        if (self.results == null) return error.ApplicationResultsUnavailable;
        try log.confirmCompactedApplication(.{ .index = try self.appliedIndex(log.config.group), .hash = self.hash });
    }

    pub fn raftReturnAppliedCut(self: *const CheckpointedApply, group: u64, application: u64) !handoff.AppliedCut {
        if (application != self.application) return error.WrongApplicationCheckpoint;
        if (self.results == null) return error.ApplicationResultsUnavailable;
        return .{ .index = try self.appliedIndex(group), .hash = self.hash };
    }

    pub fn raftReturnOutcome(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) ![4]u8 {
        const result = try self.commandResult(group, index, value, hash);
        return return_outcome.encode(result.rejection);
    }

    pub fn raftReturnProtected(self: *const CheckpointedApply) !bool {
        const journal = self.results orelse return error.ApplicationResultsUnavailable;
        const observer = journal.observer;
        const required = observer.native_policy == .require_protected;
        const actual = if (observer.native_return_protected) |check| check(observer.ptr) else false;
        if (actual != required) return error.InvalidApplicationSnapshot;
        return required;
    }

    pub fn prepareReturnSource(self: *const CheckpointedApply, group: u64, index: u64, protected: bool) !checkpoint_storage.Pin {
        if (index != try self.appliedIndex(group)) return error.ConflictingHandoff;
        if (protected != try self.raftReturnProtected()) return error.InvalidApplicationSnapshot;
        return (try self.machine.prepareSnapshot(group, index)) orelse error.HandoffSnapshotUnavailable;
    }

    /// Reproduction is only valid for the deterministic clear format.
    pub fn prepareRaftReturnSnapshot(self: *const CheckpointedApply, group: u64, index: u64) !checkpoint_storage.Pin {
        return self.prepareReturnSource(group, index, false);
    }

    const return_image_record_prefix = "quepaxa-verified-return-image-";

    fn returnImageRecordName(plan_digest: [32]u8) [return_image_record_prefix.len + 64]u8 {
        return return_image_record_prefix.* ++ std.fmt.bytesToHex(plan_digest, .lower);
    }

    /// Publish the exact approved image proof before proposing the seal.
    /// Separate plans can compete for the same cut, so use an immutable name
    /// per digest. The attester still checks which plan the WAL sealed.
    pub fn recordVerifiedRaftReturnImage(self: *const CheckpointedApply, plan_digest: [32]u8) !void {
        const name = returnImageRecordName(plan_digest);
        var atomic = try self.dir.createFileAtomic(self.io, &name, .{ .permissions = snapshot_files.permissions, .replace = false });
        defer atomic.deinit(self.io);
        try atomic.file.writeStreamingAll(self.io, &plan_digest);
        try atomic.file.sync(self.io);
        atomic.link(self.io) catch |err| switch (err) {
            error.PathAlreadyExists => if (!try self.hasVerifiedRaftReturnImage(plan_digest)) return error.ConflictingHandoff,
            else => return err,
        };
        try fs.syncDirectoryHandlePortable(self.io, self.dir);
    }

    pub fn hasVerifiedRaftReturnImage(self: *const CheckpointedApply, plan_digest: [32]u8) !bool {
        const name = returnImageRecordName(plan_digest);
        const file = self.dir.openFile(self.io, &name, .{}) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        defer file.close(self.io);
        var stored: [32]u8 = undefined;
        if (try file.length(self.io) != stored.len or
            try file.readPositionalAll(self.io, &stored, 0) != stored.len or
            !std.mem.eql(u8, &stored, &plan_digest)) return error.ConflictingHandoff;
        return true;
    }

    pub fn raftReturnSnapshotHash(self: *const CheckpointedApply, alloc: std.mem.Allocator, group: u64, index: u64) ![32]u8 {
        const source = try self.prepareRaftReturnSnapshot(group, index);
        defer source.deinit();
        var image = try source.materialize(alloc);
        defer image.deinit(alloc);
        return @import("../replication/return_image.zig").digestMaterialization(image);
    }

    fn publish(self: *CheckpointedApply, index: u64, hash: [32]u8, replace: bool) !void {
        var buffer: [snapshot_size]u8 = undefined;
        const bytes = buffer[0..if (self.snapshot_state == .none) size else snapshot_size];
        const compact = if (self.results) |results| results.format == .compact else false;
        const archived = if (self.results) |results| results.archive != null else false;
        bytes[0..4].* = switch (self.snapshot_state) {
            .none => if (self.results == null) "QPC1".* else if (archived) "QPC6".* else if (compact) "QPC4".* else "QPC2".*,
            .pending => if (compact) "QPR2".* else "QPR1".*,
            .restored => if (archived) "QPC7".* else if (compact) "QPC5".* else "QPC3".*,
        };
        std.mem.writeInt(u64, bytes[4..12], self.group, .little);
        std.mem.writeInt(u64, bytes[12..20], self.application, .little);
        std.mem.writeInt(u64, bytes[20..28], index, .little);
        bytes[28..60].* = hash;
        switch (self.snapshot_state) {
            .none => {},
            .pending, .restored => |claim| claim.encode(bytes[60..][0..SnapshotClaim.encoded_size]),
        }
        const digest_at = bytes.len - 32;
        std.crypto.hash.Blake3.hash(bytes[0..digest_at], bytes[digest_at..][0..32], .{});
        var atomic = try self.dir.createFileAtomic(self.io, filename, .{ .permissions = snapshot_files.permissions, .replace = replace });
        defer atomic.deinit(self.io);
        try atomic.file.writeStreamingAll(self.io, bytes);
        try atomic.file.sync(self.io);
        if (replace) try atomic.replace(self.io) else try atomic.link(self.io);
        if (builtin.is_test) if (self.completion_fault == .checkpoint_directory_sync) return self.completion_failure;
        try fs.syncDirectoryHandlePortable(self.io, self.dir);
    }
};
