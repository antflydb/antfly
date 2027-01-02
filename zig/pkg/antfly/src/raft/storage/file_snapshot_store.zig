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
const snapshot_files = @import("../../storage/snapshot_files.zig");
const builtin = @import("builtin");
const platform_sync = @import("antfly_platform").sync;
const platform_time = @import("antfly_platform").time;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const http_server = @import("../transport/http_server.zig");
const snapshot_transfer = @import("../transport/snapshot_transfer.zig");
const PendingTransfer = @import("../../storage/retained_receipt.zig").PendingTransfer;
const managed_peer = @import("../transport/managed_snapshot_peer.zig");
const encrypted_backup = @import("antfly_local_sources").storage_encrypted_backup;
const Payload = http_server.SnapshotStore.Payload;

// Local file framing, outside the signed wire manifest. The ordinary
// length encoding is unchanged. Resumed writes inherit the grant's choice
// without consulting the metadata quorum for each parallel chunk.
const protected_bit: u32 = 1 << 31;
comptime {
    if (snapshot_transfer.max_manifest_bytes >= protected_bit) @compileError("snapshot manifest can overlap its protection flag");
}
const raft_engine = @import("raft_engine");

const MappedSnapshotOwner = struct {
    alloc: std.mem.Allocator,
    mapped: []align(std.heap.page_size_min) u8,

    fn release(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const alloc = self.alloc;
        std.posix.munmap(self.mapped);
        alloc.destroy(self);
    }
};

pub const SnapshotArtifactPolicy = struct {
    max_bytes: u64 = 4 * 1024 * 1024 * 1024,
    max_count: usize = 1024,
    staging_ttl_ns: i128 = 15 * std.time.ns_per_min,
    committed_ttl_ns: i128 = 24 * std.time.ns_per_hour,
    /// Sliding lease renewed by manifest and chunk reads. It fences committed
    /// TTL cleanup across the gaps between HTTP requests without keeping a
    /// file descriptor or worker alive for every transfer.
    active_fetch_lease_ns: i128 = 5 * std.time.ns_per_min,
};

pub const FileSnapshotStoreConfig = struct {
    /// Borrowed maintenance scheduling, synchronization, and awake clock.
    /// Must outlive the store. File operations retain the store's native I/O;
    /// the maintenance task must park and wake through this capability.
    maintenance_io: ?std.Io = null,
    root_dir: []const u8,
    max_snapshot_bytes: usize = 1 << 30,
    max_chunk_bytes: usize = snapshot_transfer.max_chunk_bytes,
    artifact_policy: SnapshotArtifactPolicy = .{},
};

pub const SnapshotArtifactUsageSnapshot = struct {
    durable_bytes: u64,
    durable_count: usize,
    reserved_bytes: u64,
    reserved_count: usize,
    reconciliations: u64,
    maintenance_requests: u64,
    maintenance_runs: u64,
    maintenance_failures: u64,
    permanent_admission_rejections: u64,
    pressure_admission_rejections: u64,
};

pub const FileSnapshotStore = struct {
    const artifact_maintenance_interval_ns: u64 = std.time.ns_per_min;
    const FetchLease = struct {
        generation: snapshot_transfer.Generation,
        deadline_ns: u64,
    };

    const ArtifactHeader = struct {
        generation: snapshot_transfer.Generation,
        data_offset: u64,
        data_len: u64,
        payload: Payload,
        pending: ?PendingTransfer,
        prefix_ready: bool,
    };

    alloc: std.mem.Allocator,
    cfg: FileSnapshotStoreConfig,
    io_impl: std.Io.Threaded,
    root_dir: []u8,
    upload_locks: [1024]std.atomic.Mutex = @as([1024]std.atomic.Mutex, @splat(.unlocked)),
    artifact_ledger_mutex: std.atomic.Mutex = .unlocked,
    artifact_usage: ArtifactUsage = .{},
    artifact_reserved: ArtifactUsage = .{},
    artifact_usage_reconciliations: std.atomic.Value(u64) = .init(0),
    next_artifact_maintenance_ns: std.atomic.Value(u64) = .init(0),
    artifact_maintenance_mutex: std.Io.Mutex = .init,
    artifact_maintenance_future: ?std.Io.Future(void) = null,
    artifact_maintenance_event: std.Io.Event = .unset,
    artifact_maintenance_stop: std.atomic.Value(bool) = .init(false),
    artifact_maintenance_requested: std.atomic.Value(bool) = .init(false),
    artifact_maintenance_requests: std.atomic.Value(u64) = .init(0),
    artifact_maintenance_runs: std.atomic.Value(u64) = .init(0),
    artifact_maintenance_failures: std.atomic.Value(u64) = .init(0),
    artifact_permanent_rejections: std.atomic.Value(u64) = .init(0),
    artifact_pressure_rejections: std.atomic.Value(u64) = .init(0),
    fetch_lease_mutex: std.atomic.Mutex = .unlocked,
    fetch_leases: std.StringHashMapUnmanaged(FetchLease) = .empty,

    pub fn init(alloc: std.mem.Allocator, cfg: FileSnapshotStoreConfig) !FileSnapshotStore {
        if (cfg.max_snapshot_bytes == 0 or cfg.max_chunk_bytes < snapshot_transfer.min_chunk_bytes or
            cfg.max_chunk_bytes > snapshot_transfer.max_chunk_bytes)
            return error.InvalidSnapshotTransferLimits;
        if (cfg.artifact_policy.max_bytes == 0 or cfg.artifact_policy.max_count == 0 or
            cfg.artifact_policy.active_fetch_lease_ns <= 0)
            return error.InvalidSnapshotArtifactPolicy;
        var self: FileSnapshotStore = .{
            .alloc = alloc,
            .cfg = cfg,
            .io_impl = threaded_io_limits.initService(alloc),
            .root_dir = try alloc.dupe(u8, cfg.root_dir),
        };
        errdefer {
            self.alloc.free(self.root_dir);
            self.io_impl.deinit();
        }
        self.artifact_usage = try self.scanArtifactUsage();
        self.cleanupExpiredArtifacts() catch |err| {
            std.log.warn("raft snapshot artifact startup cleanup deferred root={s} err={s}", .{
                self.root_dir,
                @errorName(err),
            });
        };
        self.deferArtifactMaintenance();
        return self;
    }

    /// Close maintenance admission and wake its task without joining it.
    /// Borrowed scheduler owners can publish every stop, drive tasks to
    /// quiescence, and then reclaim their stores with deinit.
    pub fn beginShutdown(self: *FileSnapshotStore) void {
        const maintenance_io = self.maintenanceIo();
        self.artifact_maintenance_mutex.lockUncancelable(maintenance_io);
        defer self.artifact_maintenance_mutex.unlock(maintenance_io);
        self.artifact_maintenance_stop.store(true, .release);
        self.artifact_maintenance_event.set(maintenance_io);
    }

    pub fn deinit(self: *FileSnapshotStore) void {
        self.beginShutdown();
        if (self.artifact_maintenance_future) |*future| future.await(self.maintenanceIo());
        self.artifact_maintenance_future = null;
        var lease_keys = self.fetch_leases.keyIterator();
        while (lease_keys.next()) |key| self.alloc.free(key.*);
        self.fetch_leases.deinit(self.alloc);
        self.alloc.free(self.root_dir);
        self.io_impl.deinit();
        self.* = undefined;
    }

    pub fn store(self: *FileSnapshotStore) http_server.SnapshotStore {
        return .{
            .ptr = self,
            .vtable = &.{
                .put_snapshot = putSnapshot,
                .get_snapshot = getSnapshot,
                .release_snapshot = releaseSnapshot,
                .begin_chunked_snapshot = beginChunkedSnapshot,
                .put_snapshot_chunk = putSnapshotChunk,
                .commit_chunked_snapshot = commitChunkedSnapshot,
                .get_snapshot_upload_manifest = getSnapshotUploadManifest,
                .get_snapshot_manifest = getSnapshotManifest,
                .get_snapshot_chunk = getSnapshotChunk,
                .abort_chunked_snapshot = abortChunkedSnapshot,
                .release_chunked_snapshot = releaseChunkedSnapshot,
                .max_chunk_bytes = maxChunkBytes,
            },
        };
    }

    /// Constant-time operational view of durable and in-flight quota usage.
    /// The filesystem is reconciled once at startup and thereafter mutations
    /// update this ledger at their publication boundaries.
    pub fn artifactUsageSnapshot(self: *FileSnapshotStore) SnapshotArtifactUsageSnapshot {
        platform_sync.lockYielding(&self.artifact_ledger_mutex);
        defer self.artifact_ledger_mutex.unlock();
        return .{
            .durable_bytes = self.artifact_usage.bytes,
            .durable_count = self.artifact_usage.count,
            .reserved_bytes = self.artifact_reserved.bytes,
            .reserved_count = self.artifact_reserved.count,
            .reconciliations = self.artifact_usage_reconciliations.load(.monotonic),
            .maintenance_requests = self.artifact_maintenance_requests.load(.monotonic),
            .maintenance_runs = self.artifact_maintenance_runs.load(.monotonic),
            .maintenance_failures = self.artifact_maintenance_failures.load(.monotonic),
            .permanent_admission_rejections = self.artifact_permanent_rejections.load(.monotonic),
            .pressure_admission_rejections = self.artifact_pressure_rejections.load(.monotonic),
        };
    }

    fn maxChunkBytes(ptr: *anyopaque) usize {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        return self.cfg.max_chunk_bytes;
    }

    fn putSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8, body: []const u8) !void {
        _ = alloc;
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        if (body.len > self.cfg.max_snapshot_bytes) return error.SnapshotTooLarge;
        self.maybeRunArtifactMaintenance();
        return self.putSnapshotLocked(snapshot_id, body) catch |err| switch (err) {
            error.SnapshotArtifactPressure => {
                self.requestArtifactMaintenance();
                return err;
            },
            else => return err,
        };
    }

    fn putSnapshotLocked(self: *FileSnapshotStore, snapshot_id: []const u8, body: []const u8) !void {
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const staging_path = try self.transferPath(snapshot_id, ".snap.part");
        defer self.alloc.free(staging_path);
        const committed_path = try self.snapshotPath(snapshot_id);
        defer self.alloc.free(committed_path);

        const io_ctx = io(self);
        try fs_paths.createDirPathPortable(io_ctx, self.root_dir);
        if (self.committedSnapshotMatches(io_ctx, committed_path, body)) |matches| {
            // Snapshot identifiers are immutable generation keys. A sender may
            // legitimately retry after losing the successful response, so an
            // exact replay is success without consuming a second quota slot.
            // Reusing the identifier for different bytes is always a conflict.
            if (matches) return;
            return error.SnapshotGenerationMismatch;
        } else |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        }
        const reservation = try self.reserveArtifact(staging_path, body.len);
        var reservation_live = true;
        errdefer if (reservation_live) self.rollbackArtifactReservation(reservation, staging_path);
        const file = try snapshot_files.create(io_ctx, .cwd(), staging_path, .replace);
        defer file.close(io_ctx);
        errdefer if (reservation_live) snapshot_files.discardStaging(io_ctx, .cwd(), staging_path, file);
        var write_buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(io_ctx, &write_buffer);
        try writer.interface.writeAll(body);
        try writer.end();
        try file.sync(io_ctx);
        const selected = try snapshot_files.pinStaging(io_ctx, .cwd(), staging_path, file);
        // Rename is the publication point: readers see the previous complete
        // artifact or the new complete artifact, never a torn body.
        try std.Io.Dir.rename(std.Io.Dir.cwd(), staging_path, std.Io.Dir.cwd(), committed_path, io_ctx);
        self.commitArtifactReservation(reservation);
        reservation_live = false;
        _ = try snapshot_files.rebindStaging(io_ctx, selected, .cwd(), committed_path);
        try fs_paths.syncDirPortable(io_ctx, self.root_dir);
    }

    fn committedSnapshotMatches(
        self: *FileSnapshotStore,
        io_ctx: std.Io,
        path: []const u8,
        expected: []const u8,
    ) !bool {
        _ = self;
        const source = try snapshot_files.Published.openFile(io_ctx, .cwd(), path, null, error.InvalidSnapshotManifest);
        defer source.file.close(io_ctx);
        if (source.before.size != expected.len) return false;
        var reader = source.file.reader(io_ctx, &.{});
        var buffer: [64 * 1024]u8 = undefined;
        var offset: usize = 0;
        while (offset < expected.len) {
            const read = try reader.interface.readSliceShort(buffer[0..@min(buffer.len, expected.len - offset)]);
            if (read == 0 or !std.mem.eql(u8, buffer[0..read], expected[offset .. offset + read]))
                return false;
            offset += read;
        }
        try source.requireCurrent(io_ctx, .cwd());
        return true;
    }

    fn getSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        self.maybeRunArtifactMaintenance();
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const path = try self.snapshotPath(snapshot_id);
        defer self.alloc.free(path);

        const source = try snapshot_files.Published.openFile(io(self), .cwd(), path, null, error.InvalidSnapshotManifest);
        defer source.file.close(io(self));
        if (source.before.size > self.cfg.max_snapshot_bytes) return error.StreamTooLong;
        const body = try alloc.alloc(u8, @intCast(source.before.size));
        errdefer alloc.free(body);
        if (try source.file.readPositionalAll(io(self), body, 0) != body.len) return error.SnapshotArtifactTruncated;
        try source.requireCurrent(io(self), .cwd());
        return body;
    }

    fn releaseSnapshot(ptr: *anyopaque, snapshot_id: []const u8) !void {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const path = try self.snapshotPath(snapshot_id);
        defer self.alloc.free(path);
        const source = snapshot_files.Published.openFile(io(self), .cwd(), path, null, error.InvalidSnapshotManifest) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer source.file.close(io(self));
        try source.requireCurrent(io(self), .cwd());
        std.Io.Dir.cwd().deleteFile(io(self), path) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        self.recordArtifactDeleted(source.before.size);
        try fs_paths.syncDirPortable(io(self), self.root_dir);
    }

    fn beginChunkedSnapshot(
        ptr: *anyopaque,
        manifest: snapshot_transfer.Manifest,
        snapshot_id: []const u8,
        payload: Payload,
    ) !void {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        if (try Payload.fromArtifact(snapshot_id, payload != .ordinary) != payload or
            manifest.data_len < payload.prefixBytes())
            return error.ManagedSnapshotPeerRejected;
        if (manifest.data_len > self.cfg.max_snapshot_bytes) return error.SnapshotTooLarge;
        const encoded = try snapshot_transfer.encode(self.alloc, manifest);
        defer self.alloc.free(encoded);
        const total_len = std.math.add(u64, @sizeOf(u32) + encoded.len, manifest.data_len) catch
            return error.SnapshotTooLarge;
        self.maybeRunArtifactMaintenance();
        return self.beginChunkedSnapshotLocked(snapshot_id, encoded, total_len, payload != .ordinary) catch |err| switch (err) {
            error.SnapshotArtifactPressure => {
                self.requestArtifactMaintenance();
                return err;
            },
            else => return err,
        };
    }

    fn beginChunkedSnapshotLocked(
        self: *FileSnapshotStore,
        snapshot_id: []const u8,
        encoded: []const u8,
        total_len: u64,
        protected: bool,
    ) !void {
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const path = try self.transferPath(snapshot_id, ".v2.part");
        defer self.alloc.free(path);
        const committed_path = try self.transferPath(snapshot_id, ".v2");
        defer self.alloc.free(committed_path);
        try fs_paths.createDirPathPortable(io(self), self.root_dir);

        // Snapshot IDs are immutable artifact identities. An exact begin
        // resumes a sparse staging file; replacement requires the owner to
        // conditionally abort/release the old generation first. This prevents
        // a delayed begin from rolling a newer upload back to an older
        // manifest after all later chunk requests have been fenced.
        if (self.resumableUpload(path, encoded, total_len, protected)) |complete| {
            if (complete) return;
        } else |err| switch (err) {
            error.FileNotFound, error.InvalidSnapshotManifest => {},
            else => return err,
        }
        if (self.readEncodedManifestForPolicy(self.alloc, committed_path, protected)) |existing| {
            defer self.alloc.free(existing);
            if (!std.mem.eql(u8, existing, encoded))
                return error.SnapshotGenerationMismatch;
            // A lost commit response is retried as begin/chunks/commit by the
            // sender. The immutable committed artifact already owns this
            // exact generation, so do not consume a second artifact's quota
            // merely to manufacture an identical staging file.
            return;
        } else |err| switch (err) {
            error.FileNotFound => {},
            // A corrupt committed artifact must not be silently replaced by a
            // request that only proved ownership of a different generation.
            error.InvalidSnapshotManifest => return err,
            else => return err,
        }
        const reservation = try self.reserveArtifact(path, total_len);
        var reservation_live = true;
        errdefer if (reservation_live) self.rollbackArtifactReservation(reservation, path);

        const file = try snapshot_files.create(io(self), .cwd(), path, .replace);
        defer file.close(io(self));
        errdefer if (reservation_live) snapshot_files.discardStaging(io(self), .cwd(), path, file);
        var encoded_len: [@sizeOf(u32)]u8 = undefined;
        const flag: u32 = if (protected) protected_bit else 0;
        std.mem.writeInt(u32, &encoded_len, @as(u32, @intCast(encoded.len)) | flag, .little);
        try file.writePositionalAll(io(self), &encoded_len, 0);
        try file.writePositionalAll(io(self), encoded, encoded_len.len);
        try file.setLength(io(self), total_len);
        try file.sync(io(self));
        _ = try snapshot_files.pinStaging(io(self), .cwd(), path, file);
        self.commitArtifactReservation(reservation);
        reservation_live = false;
        try fs_paths.syncDirPortable(io(self), self.root_dir);
    }

    fn resumableUpload(self: *FileSnapshotStore, path: []const u8, encoded: []const u8, total_len: u64, protected: bool) !bool {
        const source = try snapshot_files.Published.openFile(io(self), .cwd(), path, null, error.InvalidSnapshotManifest);
        defer source.file.close(io(self));
        const existing = try self.readManifestBytes(self.alloc, source.file, protected);
        defer self.alloc.free(existing);
        if (!std.mem.eql(u8, existing, encoded)) return error.SnapshotGenerationMismatch;
        try source.requireCurrent(io(self), .cwd());
        // A crash can publish the header before setLength completes. Bind
        // the exact header and shape even when tightening old permissions
        // changes ctime during resume.
        if (try snapshot_files.stagingSize(io(self), source.file) != total_len) return false;
        _ = try snapshot_files.rebindStaging(io(self), source, .cwd(), path);
        return true;
    }

    fn putSnapshotChunk(
        ptr: *anyopaque,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
        offset: u64,
        body: []const u8,
    ) !void {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        if (body.len == 0 or body.len > self.cfg.max_chunk_bytes) return error.InvalidSnapshotChunkLength;
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const path = try self.transferPath(snapshot_id, ".v2.part");
        defer self.alloc.free(path);
        var committed: ?snapshot_files.Published = null;
        var file = std.Io.Dir.cwd().openFile(io(self), path, .{ .mode = .read_write, .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => blk: {
                const committed_path = path[0 .. path.len - ".part".len];
                committed = try snapshot_files.Published.openFile(io(self), .cwd(), committed_path, null, error.InvalidSnapshotManifest);
                break :blk committed.?.file;
            },
            else => return err,
        };
        defer file.close(io(self));
        const header = try self.readArtifactHeader(&file, committed == null, snapshot_id);
        try requireGeneration(generation, header.generation);
        if (offset > header.data_len or body.len > header.data_len - offset)
            return error.InvalidSnapshotChunkRange;
        if (header.pending != null) {
            // The first put must supply the complete cipher discriminator.
            // A retry cannot split, patch, or downgrade it. Later chunks
            // may arrive out of order once this gate has passed. Full
            // authentication still belongs to commit and installation.
            if (offset == 0) {
                if (!header.payload.accepts(body)) return error.ManagedSnapshotPeerRejected;
            } else if (offset < header.payload.prefixBytes() or !header.prefix_ready)
                return error.ManagedSnapshotPeerRejected;
        }
        if (committed) |source| {
            // Committed generations are immutable. An identical chunk is an
            // idempotent retry; a different byte proves the caller is not
            // retrying the generation described by its manifest.
            var compared: usize = 0;
            var buffer: [64 * 1024]u8 = undefined;
            while (compared < body.len) {
                const wanted = @min(buffer.len, body.len - compared);
                const read = try file.readPositionalAll(
                    io(self),
                    buffer[0..wanted],
                    header.data_offset + offset + compared,
                );
                if (read != wanted or !std.mem.eql(u8, buffer[0..read], body[compared..][0..read]))
                    return error.SnapshotGenerationMismatch;
                compared += read;
            }
            return source.requireCurrent(io(self), .cwd());
        }
        try file.writePositionalAll(io(self), body, header.data_offset + offset);
    }

    fn commitChunkedSnapshot(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
        materialize: bool,
    ) !?raft_engine.core.types.Snapshot {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const staging_path = try self.transferPath(snapshot_id, ".v2.part");
        defer self.alloc.free(staging_path);
        const committed_path = try self.transferPath(snapshot_id, ".v2");
        defer self.alloc.free(committed_path);
        const io_ctx = io(self);
        const selected = if (std.Io.Dir.cwd().openFile(io_ctx, staging_path, .{ .mode = .read_write, .follow_symlinks = false, .allow_directory = false })) |file| blk: {
            errdefer file.close(io_ctx);
            // Tighten a resumed upload before binding its final version.
            _ = try snapshot_files.stagingSize(io_ctx, file);
            break :blk try snapshot_files.pinStaging(io_ctx, .cwd(), staging_path, file);
        } else |err| switch (err) {
            error.FileNotFound => try snapshot_files.Published.openFile(io_ctx, .cwd(), committed_path, null, error.InvalidSnapshotManifest),
            else => return err,
        };
        defer selected.file.close(io_ctx);
        return self.commitSelected(alloc, snapshot_id, generation, materialize, selected, committed_path);
    }

    /// The upload lock serializes this owner. The descriptor binds the
    /// manifest, payload digest and delivered mapping even when the name
    /// changes during verification. The caller closes it exactly once.
    fn commitSelected(
        self: *FileSnapshotStore,
        alloc: std.mem.Allocator,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
        materialize: bool,
        selected: snapshot_files.Published,
        committed_path: []const u8,
    ) !?raft_engine.core.types.Snapshot {
        const publish = !std.mem.eql(u8, selected.path, committed_path);
        var file = selected.file;
        var manifest = decode: {
            const encoded = try self.readManifestBytes(alloc, file, null);
            defer alloc.free(encoded);
            const actual = try snapshot_transfer.generationFromEncodedManifest(encoded);
            var decoded = try snapshot_transfer.decode(alloc, encoded);
            errdefer decoded.deinit(alloc);
            try requireGeneration(generation, actual);
            break :decode decoded;
        };
        defer manifest.deinit(alloc);
        const header = try self.readArtifactHeader(&file, publish, snapshot_id);
        try requireGeneration(generation, header.generation);
        if (!header.prefix_ready) return error.ManagedSnapshotPeerRejected;
        if (header.data_len != manifest.data_len) return error.SnapshotArtifactSizeMismatch;
        const data_offset = header.data_offset;
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        var buffer: [256 * 1024]u8 = undefined;
        var read_offset: u64 = 0;
        while (read_offset < manifest.data_len) {
            const wanted: usize = @intCast(@min(buffer.len, manifest.data_len - read_offset));
            const chunk = buffer[0..wanted];
            const read = try file.readPositionalAll(io(self), chunk, data_offset + read_offset);
            if (read != wanted) return error.SnapshotArtifactTruncated;
            hasher.update(chunk[0..read]);
            read_offset += read;
        }
        var actual_digest: [snapshot_transfer.digest_len]u8 = undefined;
        hasher.final(&actual_digest);
        if (!std.mem.eql(u8, &actual_digest, &manifest.digest)) return error.SnapshotChecksumMismatch;
        const publication = if (publish) blk: {
            try file.sync(io(self));
            // The platform rename is the publication point and replaces an
            // idempotent retry atomically; never unlink the last good artifact
            // before its replacement is durable.
            break :blk try snapshot_files.moveStaging(io(self), .cwd(), selected, .cwd(), committed_path, .replace);
        } else selected;
        // The first attempt may have renamed the file but failed to sync
        // its directory. Settle that publication on an exact retry, too.
        try fs_paths.syncDirPortable(io(self), self.root_dir);
        try publication.requireCurrent(io(self), .cwd());
        if (!materialize) return null;
        const snapshot_data_len = manifest.data_len;
        const metadata = manifest.metadata;
        manifest.metadata = .{};
        var snapshot: raft_engine.core.types.Snapshot = .{ .metadata = metadata };
        errdefer snapshot.metadata.deinit(alloc);
        const data_len = std.math.cast(usize, snapshot_data_len) orelse
            return error.SnapshotTooLarge;
        if (data_len == 0) return snapshot;

        if (comptime builtin.os.tag != .windows and builtin.os.tag != .wasi and
            builtin.os.tag != .freestanding)
        {
            const file_len = std.math.cast(usize, publication.before.size) orelse
                return error.SnapshotTooLarge;
            // A retry already selected a read-only committed descriptor.
            const reader = if (publish) try snapshot_files.reopenForMapping(io(self), .cwd(), publication) else publication;
            defer if (publish) reader.file.close(io(self));
            const mapped = try std.posix.mmap(
                null,
                file_len,
                .{ .READ = true },
                .{ .TYPE = .SHARED },
                reader.file.handle,
                0,
            );
            errdefer std.posix.munmap(mapped);
            std.posix.madvise(mapped.ptr, mapped.len, std.posix.MADV.SEQUENTIAL) catch {};
            const owner = try alloc.create(MappedSnapshotOwner);
            errdefer alloc.destroy(owner);
            try publication.requireCurrent(io(self), .cwd());
            owner.* = .{ .alloc = alloc, .mapped = mapped };
            snapshot.data = mapped[@intCast(data_offset)..][0..data_len];
            try snapshot.shareExternalData(alloc, .{
                .ptr = owner,
                .release = MappedSnapshotOwner.release,
            }, null);
            return snapshot;
        }

        // Platforms without POSIX mappings keep the same ownership contract
        // with a bounded compatibility copy.
        snapshot.data = try alloc.alloc(u8, data_len);
        errdefer alloc.free(snapshot.data);
        const read = try file.readPositionalAll(io(self), snapshot.data, data_offset);
        if (read != data_len) return error.SnapshotArtifactTruncated;
        try publication.requireCurrent(io(self), .cwd());
        return snapshot;
    }

    fn getSnapshotManifest(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        snapshot_id: []const u8,
    ) !snapshot_transfer.Manifest {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        self.maybeRunArtifactMaintenance();
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const committed_path = try self.transferPath(snapshot_id, ".v2");
        defer self.alloc.free(committed_path);
        const identified = try self.readManifestWithGeneration(alloc, committed_path);
        var manifest = identified.manifest;
        errdefer manifest.deinit(alloc);
        try self.renewFetchLease(snapshot_id, identified.generation);
        return manifest;
    }

    fn getSnapshotUploadManifest(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        snapshot_id: []const u8,
    ) !snapshot_transfer.Manifest {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        self.maybeRunArtifactMaintenance();
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const staging_path = try self.transferPath(snapshot_id, ".v2.part");
        defer self.alloc.free(staging_path);
        return self.readManifest(alloc, staging_path) catch |err| switch (err) {
            error.FileNotFound => blk: {
                const committed_path = try self.transferPath(snapshot_id, ".v2");
                defer self.alloc.free(committed_path);
                break :blk try self.readManifest(alloc, committed_path);
            },
            else => return err,
        };
    }

    fn getSnapshotChunk(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
        offset: u64,
        max_len: usize,
    ) ![]u8 {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        try validateSnapshotId(snapshot_id);
        self.maybeRunArtifactMaintenance();
        if (max_len == 0 or max_len > self.cfg.max_chunk_bytes) return error.InvalidSnapshotChunkLength;
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const path = try self.transferPath(snapshot_id, ".v2");
        defer self.alloc.free(path);
        var source = try snapshot_files.Published.openFile(io(self), .cwd(), path, null, error.InvalidSnapshotManifest);
        defer source.file.close(io(self));
        const header = try self.readArtifactHeader(&source.file, false, snapshot_id);
        try requireGeneration(generation, header.generation);
        if (!header.prefix_ready) return error.ManagedSnapshotPeerRejected;
        const len: usize = @intCast(@min(max_len, header.data_len -| offset));
        const chunk = try alloc.alloc(u8, len);
        errdefer alloc.free(chunk);
        if (len != 0) {
            const read = try source.file.readPositionalAll(io(self), chunk, header.data_offset + offset);
            if (read != len) return error.SnapshotArtifactTruncated;
        }
        try source.requireCurrent(io(self), .cwd());
        try self.renewFetchLease(snapshot_id, generation);
        return chunk;
    }

    fn abortChunkedSnapshot(
        ptr: *anyopaque,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
    ) !void {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        return self.removeChunkedSnapshot(snapshot_id, generation, true);
    }

    fn releaseChunkedSnapshot(
        ptr: *anyopaque,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
    ) !void {
        const self: *FileSnapshotStore = @ptrCast(@alignCast(ptr));
        return self.removeChunkedSnapshot(snapshot_id, generation, false);
    }

    fn removeChunkedSnapshot(
        self: *FileSnapshotStore,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
        staging: bool,
    ) !void {
        try validateSnapshotId(snapshot_id);
        const lock = self.uploadLock(snapshot_id);
        platform_sync.lockYielding(lock);
        defer lock.unlock();
        const path = try self.transferPath(snapshot_id, if (staging) ".v2.part" else ".v2");
        defer self.alloc.free(path);
        const source = snapshot_files.Published.openFile(io(self), .cwd(), path, null, error.InvalidSnapshotManifest) catch |err| {
            // Abort owns only staging, even on retry after a successful commit.
            if (staging and err == error.FileNotFound) return;
            return err;
        };
        defer source.file.close(io(self));
        try requireGeneration(generation, try self.readGeneration(source.file));
        try source.requireCurrent(io(self), .cwd());
        std.Io.Dir.cwd().deleteFile(io(self), path) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        if (!staging) self.clearFetchLease(snapshot_id, generation);
        self.recordArtifactDeleted(source.before.size);
        try fs_paths.syncDirPortable(io(self), self.root_dir);
    }

    const ArtifactUsage = struct {
        bytes: u64 = 0,
        count: usize = 0,
    };

    const ArtifactReservation = struct {
        bytes: u64,
        held: u64,
    };

    fn reserveArtifact(
        self: *FileSnapshotStore,
        staging_path: []const u8,
        requested_bytes: u64,
    ) !ArtifactReservation {
        const existing = std.Io.Dir.cwd().statFile(io(self), staging_path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        if (existing) |stat| if (stat.kind != .file) return error.InvalidSnapshotStagingFile;
        if (requested_bytes > self.cfg.artifact_policy.max_bytes) {
            _ = self.artifact_permanent_rejections.fetchAdd(1, .monotonic);
            return error.SnapshotArtifactTooLarge;
        }
        platform_sync.lockYielding(&self.artifact_ledger_mutex);
        defer self.artifact_ledger_mutex.unlock();
        // A replacement can fail before the old file is opened. Keep its
        // quota unavailable to concurrent admissions until that is settled.
        const previous_bytes = if (existing) |stat| stat.size else 0;
        const held = @max(requested_bytes, previous_bytes);
        const durable_bytes = self.artifact_usage.bytes -| previous_bytes;
        const durable_count = self.artifact_usage.count -| @as(usize, if (existing == null) 0 else 1);
        const occupied_bytes = durable_bytes +| self.artifact_reserved.bytes;
        const occupied_count = durable_count +| self.artifact_reserved.count;
        if (occupied_count >= self.cfg.artifact_policy.max_count or
            occupied_bytes > self.cfg.artifact_policy.max_bytes or
            held > self.cfg.artifact_policy.max_bytes - occupied_bytes)
        {
            _ = self.artifact_pressure_rejections.fetchAdd(1, .monotonic);
            return error.SnapshotArtifactPressure;
        }
        self.artifact_usage = .{ .bytes = durable_bytes, .count = durable_count };
        self.artifact_reserved.bytes += held;
        self.artifact_reserved.count += 1;
        return .{ .bytes = requested_bytes, .held = held };
    }

    fn commitArtifactReservation(self: *FileSnapshotStore, reservation: ArtifactReservation) void {
        self.settleArtifactReservation(reservation, reservation.bytes);
    }

    fn rollbackArtifactReservation(self: *FileSnapshotStore, reservation: ArtifactReservation, path: []const u8) void {
        // The upload lock still protects this name. Reconcile only the
        // surviving file, even if cancellation interrupted its creation.
        const io_ctx = io(self);
        const previous = io_ctx.swapCancelProtection(.blocked);
        defer _ = io_ctx.swapCancelProtection(previous);
        const remaining: ?u64 = blk: {
            const stat = std.Io.Dir.cwd().statFile(io_ctx, path, .{ .follow_symlinks = false }) catch |err| break :blk switch (err) {
                error.FileNotFound => null,
                else => reservation.held,
            };
            break :blk if (stat.kind == .file) stat.size else null;
        };
        self.settleArtifactReservation(reservation, remaining);
    }

    fn settleArtifactReservation(self: *FileSnapshotStore, reservation: ArtifactReservation, remaining: ?u64) void {
        platform_sync.lockYielding(&self.artifact_ledger_mutex);
        defer self.artifact_ledger_mutex.unlock();
        std.debug.assert(self.artifact_reserved.count > 0 and self.artifact_reserved.bytes >= reservation.held);
        self.artifact_reserved.count -= 1;
        self.artifact_reserved.bytes -= reservation.held;
        if (remaining) |bytes| {
            self.artifact_usage.count +|= 1;
            self.artifact_usage.bytes +|= bytes;
        }
    }

    fn recordArtifactDeleted(self: *FileSnapshotStore, bytes: u64) void {
        platform_sync.lockYielding(&self.artifact_ledger_mutex);
        defer self.artifact_ledger_mutex.unlock();
        self.artifact_usage.count -|= 1;
        self.artifact_usage.bytes -|= bytes;
    }

    fn artifactUsage(self: *FileSnapshotStore) !ArtifactUsage {
        return self.scanArtifactUsage();
    }

    fn scanArtifactUsage(self: *FileSnapshotStore) !ArtifactUsage {
        _ = self.artifact_usage_reconciliations.fetchAdd(1, .monotonic);
        var dir = std.Io.Dir.cwd().openDir(io(self), self.root_dir, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return .{},
            else => return err,
        };
        defer dir.close(io(self));
        var usage: ArtifactUsage = .{};
        var iter = dir.iterateAssumeFirstIteration();
        while (try iter.next(io(self))) |entry| {
            if (entry.kind != .file or managedArtifact(entry.name) == null) continue;
            const stat = dir.statFile(io(self), entry.name, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            if (stat.kind != .file) continue;
            usage.bytes +|= stat.size;
            usage.count +|= 1;
        }
        return usage;
    }

    fn cleanupExpiredArtifacts(self: *FileSnapshotStore) !void {
        var dir = std.Io.Dir.cwd().openDir(io(self), self.root_dir, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(io(self));
        const realtime_now_ns = std.Io.Timestamp.now(io(self), .real).toNanoseconds();
        const monotonic_now_ns = platform_time.monotonicNs();
        var deleted = false;
        var iter = dir.iterateAssumeFirstIteration();
        while (try iter.next(io(self))) |entry| {
            if (entry.kind != .file) continue;
            const artifact = managedArtifact(entry.name) orelse continue;
            const stat = dir.statFile(io(self), entry.name, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            if (stat.kind != .file) continue;
            const ttl_ns = if (artifact.staging)
                self.cfg.artifact_policy.staging_ttl_ns
            else
                self.cfg.artifact_policy.committed_ttl_ns;
            if (ttl_ns <= 0 or realtime_now_ns -| stat.mtime.toNanoseconds() < ttl_ns) continue;
            const lock = self.uploadLock(artifact.snapshot_id);
            if (!lock.tryLock()) continue;
            const removed = removed: {
                defer lock.unlock();
                const source = snapshot_files.Published.openFile(io(self), dir, entry.name, null, error.InvalidSnapshotManifest) catch |err| switch (err) {
                    error.FileNotFound, error.SourceFileChanged, error.InvalidSnapshotManifest => break :removed false,
                    else => return err,
                };
                defer source.file.close(io(self));
                if (!snapshot_files.sameVersion(stat, source.before)) break :removed false;
                if (std.mem.endsWith(u8, entry.name, ".v2")) {
                    const generation = self.readGeneration(source.file) catch |err| switch (err) {
                        error.InvalidSnapshotManifest => null,
                        else => return err,
                    };
                    if (generation) |value| {
                        if (self.fetchLeaseActive(artifact.snapshot_id, value, monotonic_now_ns))
                            break :removed false;
                    }
                }
                source.requireCurrent(io(self), dir) catch |err| switch (err) {
                    error.SourceFileChanged => break :removed false,
                    else => return err,
                };
                dir.deleteFile(io(self), entry.name) catch |err| switch (err) {
                    error.FileNotFound => break :removed false,
                    else => return err,
                };
                self.recordArtifactDeleted(source.before.size);
                break :removed true;
            };
            deleted = deleted or removed;
        }
        if (deleted) try fs_paths.syncDirPortable(io(self), self.root_dir);
    }

    fn renewFetchLease(
        self: *FileSnapshotStore,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
    ) !void {
        const lease_ns = std.math.cast(u64, self.cfg.artifact_policy.active_fetch_lease_ns) orelse
            std.math.maxInt(u64);
        const deadline = platform_time.monotonicNs() +| lease_ns;
        platform_sync.lockYielding(&self.fetch_lease_mutex);
        defer self.fetch_lease_mutex.unlock();
        if (self.fetch_leases.getPtr(snapshot_id)) |existing| {
            existing.* = .{ .generation = generation, .deadline_ns = deadline };
            return;
        }
        const owned_id = try self.alloc.dupe(u8, snapshot_id);
        errdefer self.alloc.free(owned_id);
        try self.fetch_leases.putNoClobber(self.alloc, owned_id, .{
            .generation = generation,
            .deadline_ns = deadline,
        });
    }

    fn clearFetchLease(
        self: *FileSnapshotStore,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
    ) void {
        platform_sync.lockYielding(&self.fetch_lease_mutex);
        defer self.fetch_lease_mutex.unlock();
        const lease = self.fetch_leases.get(snapshot_id) orelse return;
        if (!std.mem.eql(u8, &lease.generation, &generation)) return;
        if (self.fetch_leases.fetchRemove(snapshot_id)) |removed| self.alloc.free(removed.key);
    }

    fn fetchLeaseActive(
        self: *FileSnapshotStore,
        snapshot_id: []const u8,
        generation: snapshot_transfer.Generation,
        now_ns: u64,
    ) bool {
        platform_sync.lockYielding(&self.fetch_lease_mutex);
        defer self.fetch_lease_mutex.unlock();
        const lease = self.fetch_leases.get(snapshot_id) orelse return false;
        if (!std.mem.eql(u8, &lease.generation, &generation)) return false;
        if (lease.deadline_ns > now_ns) return true;
        if (self.fetch_leases.fetchRemove(snapshot_id)) |removed| self.alloc.free(removed.key);
        return false;
    }

    fn deferArtifactMaintenance(self: *FileSnapshotStore) void {
        const now_ns = self.maintenanceMonotonicNs();
        self.next_artifact_maintenance_ns.store(now_ns +| artifact_maintenance_interval_ns, .release);
    }

    /// Foreground requests only publish an O(1) wake-up. Directory iteration
    /// and durability syncs stay on the store's maintenance lane.
    fn maybeRunArtifactMaintenance(self: *FileSnapshotStore) void {
        const now_ns = self.maintenanceMonotonicNs();
        const previous = self.next_artifact_maintenance_ns.load(.acquire);
        if (previous != 0 and now_ns < previous) return;
        if (self.next_artifact_maintenance_ns.cmpxchgStrong(
            previous,
            now_ns +| artifact_maintenance_interval_ns,
            .acq_rel,
            .acquire,
        ) != null) return;
        self.requestArtifactMaintenance();
    }

    fn requestArtifactMaintenance(self: *FileSnapshotStore) void {
        const maintenance_io = self.maintenanceIo();
        self.artifact_maintenance_mutex.lockUncancelable(maintenance_io);
        defer self.artifact_maintenance_mutex.unlock(maintenance_io);
        if (self.artifact_maintenance_stop.load(.acquire)) return;
        _ = self.artifact_maintenance_requests.fetchAdd(1, .monotonic);
        self.artifact_maintenance_requested.store(true, .release);
        if (comptime builtin.single_threaded) return;

        if (self.artifact_maintenance_future == null) {
            self.artifact_maintenance_future = maintenance_io.concurrent(
                artifactMaintenanceMain,
                .{self},
            ) catch |err| {
                _ = self.artifact_maintenance_failures.fetchAdd(1, .monotonic);
                std.log.warn("raft snapshot artifact maintenance start failed root={s} err={s}", .{
                    self.root_dir,
                    @errorName(err),
                });
                return;
            };
        }
        self.artifact_maintenance_event.set(maintenance_io);
    }

    fn artifactMaintenanceMain(self: *FileSnapshotStore) void {
        while (true) {
            self.artifact_maintenance_event.reset();
            if (self.artifact_maintenance_stop.load(.acquire)) return;
            if (self.artifact_maintenance_requested.swap(false, .acq_rel)) {
                self.cleanupExpiredArtifacts() catch |err| {
                    _ = self.artifact_maintenance_failures.fetchAdd(1, .monotonic);
                    std.log.warn("raft snapshot artifact maintenance deferred root={s} err={s}", .{
                        self.root_dir,
                        @errorName(err),
                    });
                };
                _ = self.artifact_maintenance_runs.fetchAdd(1, .monotonic);
                self.deferArtifactMaintenance();
            }
            if (self.artifact_maintenance_stop.load(.acquire)) return;
            self.artifact_maintenance_event.waitTimeout(self.maintenanceIo(), .{
                .duration = .{
                    .raw = std.Io.Duration.fromNanoseconds(artifact_maintenance_interval_ns),
                    .clock = .awake,
                },
            }) catch |err| switch (err) {
                error.Timeout => {
                    self.artifact_maintenance_requested.store(true, .release);
                },
                error.Canceled => if (self.artifact_maintenance_stop.load(.acquire)) return,
            };
        }
    }

    const ManagedArtifact = struct { snapshot_id: []const u8, staging: bool };

    fn managedArtifact(name: []const u8) ?ManagedArtifact {
        if (std.mem.endsWith(u8, name, ".v2.part")) {
            const id = name[0 .. name.len - ".v2.part".len];
            if (validateSnapshotId(id)) |_| return .{ .snapshot_id = id, .staging = true } else |_| return null;
        }
        if (std.mem.endsWith(u8, name, ".v2")) {
            const id = name[0 .. name.len - ".v2".len];
            if (validateSnapshotId(id)) |_| return .{ .snapshot_id = id, .staging = false } else |_| return null;
        }
        if (std.mem.endsWith(u8, name, ".snap.part")) {
            const id = name[0 .. name.len - ".snap.part".len];
            if (validateSnapshotId(id)) |_| return .{ .snapshot_id = id, .staging = true } else |_| return null;
        }
        if (std.mem.endsWith(u8, name, ".snap")) {
            const id = name[0 .. name.len - ".snap".len];
            if (validateSnapshotId(id)) |_| return .{ .snapshot_id = id, .staging = false } else |_| return null;
        }
        return null;
    }

    fn readManifest(self: *FileSnapshotStore, alloc: std.mem.Allocator, path: []const u8) !snapshot_transfer.Manifest {
        const encoded = try self.readEncodedManifest(alloc, path);
        defer alloc.free(encoded);
        return try snapshot_transfer.decode(alloc, encoded);
    }

    const ManifestWithGeneration = struct {
        manifest: snapshot_transfer.Manifest,
        generation: snapshot_transfer.Generation,
    };

    fn readManifestWithGeneration(
        self: *FileSnapshotStore,
        alloc: std.mem.Allocator,
        path: []const u8,
    ) !ManifestWithGeneration {
        const encoded = try self.readEncodedManifest(alloc, path);
        defer alloc.free(encoded);
        const generation = try snapshot_transfer.generationFromEncodedManifest(encoded);
        return .{
            .manifest = try snapshot_transfer.decode(alloc, encoded),
            .generation = generation,
        };
    }

    fn readGeneration(self: *FileSnapshotStore, file: std.Io.File) !snapshot_transfer.Generation {
        const encoded = try self.readManifestBytes(self.alloc, file, null);
        defer self.alloc.free(encoded);
        // Decode before trusting the checksum bytes as an artifact identity.
        var manifest = try snapshot_transfer.decode(self.alloc, encoded);
        defer manifest.deinit(self.alloc);
        return try snapshot_transfer.generationFromEncodedManifest(encoded);
    }

    /// Inventory a pinned staging or committed artifact. The signed manifest
    /// identifies the transfer, not the wrapping keys. A malformed/truncated
    /// artifact is an error, never evidence that the keys can be retired.
    pub fn retainedTransfer(self: *FileSnapshotStore, file: *std.Io.File, staging: bool, id: []const u8, generation: snapshot_transfer.Generation, required: Payload) !?PendingTransfer {
        try validateSnapshotId(id);
        const header = try self.readArtifactHeader(file, staging, id);
        try requireGeneration(generation, header.generation);
        if (required != header.payload or (!staging and !header.prefix_ready)) return error.ManagedSnapshotPeerRejected;
        return header.pending;
    }

    /// Read the immutable artifact framing and generation with one file open
    /// and a fixed amount of I/O. Chunk requests do not need to allocate or
    /// decode the full manifest; begin/commit remain the validation points for
    /// its checksum and semantic fields.
    fn readArtifactHeader(self: *FileSnapshotStore, file: *std.Io.File, staging: bool, id: []const u8) !ArtifactHeader {
        var encoded_len: [@sizeOf(u32)]u8 = undefined;
        if (try file.readPositionalAll(io(self), &encoded_len, 0) != encoded_len.len)
            return error.InvalidSnapshotManifest;
        const length_word = std.mem.readInt(u32, &encoded_len, .little);
        const payload = try Payload.fromArtifact(id, length_word & protected_bit != 0);
        const manifest_len: u64 = length_word & ~protected_bit;
        // The fixed v2 trailer is data_len, payload digest, generation.
        // Read it and the protected discriminator in a single bounded read.
        const trailer_len = @sizeOf(u64) + 2 * snapshot_transfer.digest_len;
        if (manifest_len < trailer_len or
            manifest_len > snapshot_transfer.max_manifest_bytes)
            return error.InvalidSnapshotManifest;
        const data_offset = std.math.add(u64, encoded_len.len, manifest_len) catch
            return error.InvalidSnapshotManifest;
        const file_len = if (staging) try snapshot_files.stagingSize(io(self), file.*) else try file.length(io(self));
        if (file_len < data_offset) return error.InvalidSnapshotManifest;
        const max_prefix: usize = comptime @max(Payload.protected_native.prefixBytes(), Payload.signed_cohort.prefixBytes());
        var tail: [trailer_len + max_prefix]u8 = undefined;
        const wanted = trailer_len + payload.prefixBytes();
        if (try file.readPositionalAll(io(self), tail[0..wanted], data_offset - trailer_len) != wanted)
            return error.InvalidSnapshotManifest;
        const data_len = std.mem.readInt(u64, tail[0..@sizeOf(u64)], .little);
        if (data_len != file_len - data_offset) return error.SnapshotArtifactSizeMismatch;
        const generation = tail[trailer_len - snapshot_transfer.digest_len .. trailer_len].*;
        return .{
            .generation = generation,
            .data_offset = data_offset,
            .data_len = data_len,
            .payload = payload,
            .pending = switch (payload) {
                .ordinary => null,
                .protected_native, .signed_cohort => PendingTransfer.sparse(generation, data_len, payload == .signed_cohort),
            },
            .prefix_ready = payload == .ordinary or payload.accepts(tail[trailer_len..wanted]),
        };
    }

    fn requireGeneration(
        expected: snapshot_transfer.Generation,
        actual: snapshot_transfer.Generation,
    ) !void {
        if (!std.mem.eql(u8, &expected, &actual))
            return error.SnapshotGenerationMismatch;
    }

    fn readEncodedManifest(self: *FileSnapshotStore, alloc: std.mem.Allocator, path: []const u8) ![]u8 {
        return self.readEncodedManifestForPolicy(alloc, path, null);
    }

    fn readEncodedManifestForPolicy(self: *FileSnapshotStore, alloc: std.mem.Allocator, path: []const u8, expected: ?bool) ![]u8 {
        const source = try snapshot_files.Published.openFile(io(self), .cwd(), path, null, error.InvalidSnapshotManifest);
        defer source.file.close(io(self));
        const encoded = try self.readManifestBytes(alloc, source.file, expected);
        errdefer alloc.free(encoded);
        try source.requireCurrent(io(self), .cwd());
        return encoded;
    }

    fn readManifestBytes(self: *FileSnapshotStore, alloc: std.mem.Allocator, file: std.Io.File, expected: ?bool) ![]u8 {
        var encoded_len: [@sizeOf(u32)]u8 = undefined;
        if (try file.readPositionalAll(io(self), &encoded_len, 0) != encoded_len.len)
            return error.InvalidSnapshotManifest;
        const length_word = std.mem.readInt(u32, &encoded_len, .little);
        if (expected) |required| if ((length_word & protected_bit != 0) != required)
            return error.ManagedSnapshotPeerRejected;
        const len: usize = length_word & ~protected_bit;
        if (len == 0 or len > snapshot_transfer.max_manifest_bytes) return error.InvalidSnapshotManifest;
        const encoded = try alloc.alloc(u8, len);
        errdefer alloc.free(encoded);
        if (try file.readPositionalAll(io(self), encoded, encoded_len.len) != len)
            return error.InvalidSnapshotManifest;
        return encoded;
    }

    fn transferPath(self: *const FileSnapshotStore, snapshot_id: []const u8, suffix: []const u8) ![]u8 {
        return try std.fmt.allocPrint(self.alloc, "{s}/{s}{s}", .{ self.root_dir, snapshot_id, suffix });
    }

    fn uploadLock(self: *FileSnapshotStore, snapshot_id: []const u8) *std.atomic.Mutex {
        return &self.upload_locks[std.hash.Wyhash.hash(0, snapshot_id) % self.upload_locks.len];
    }

    fn io(self: *FileSnapshotStore) std.Io {
        return self.io_impl.io();
    }

    fn maintenanceIo(self: *FileSnapshotStore) std.Io {
        return self.cfg.maintenance_io orelse io(self);
    }

    fn maintenanceMonotonicNs(self: *FileSnapshotStore) u64 {
        return @intCast(@max(0, std.Io.Clock.awake.now(self.maintenanceIo()).toNanoseconds()));
    }

    fn snapshotPath(self: *const FileSnapshotStore, snapshot_id: []const u8) ![]u8 {
        return try std.fmt.allocPrint(self.alloc, "{s}/{s}.snap", .{ self.root_dir, snapshot_id });
    }

    fn validateSnapshotId(snapshot_id: []const u8) !void {
        // Leave room for transfer suffixes under the portable 255-byte path
        // component ceiling and bound attacker-controlled path allocations.
        if (snapshot_id.len == 0 or snapshot_id.len > 192) return error.InvalidSnapshotId;
        if (std.mem.indexOf(u8, snapshot_id, "..") != null) return error.InvalidSnapshotId;
        for (snapshot_id) |c| {
            switch (c) {
                '/', '\\', 0 => return error.InvalidSnapshotId,
                else => {},
            }
        }
    }
};

fn testManifestGeneration(manifest: snapshot_transfer.Manifest) !snapshot_transfer.Generation {
    const encoded = try snapshot_transfer.encode(std.testing.allocator, manifest);
    defer std.testing.allocator.free(encoded);
    return try snapshot_transfer.generationFromEncodedManifest(encoded);
}

fn testCollidingSnapshotId(
    store: *FileSnapshotStore,
    existing_id: []const u8,
    buffer: []u8,
) ![]const u8 {
    const existing_lock = store.uploadLock(existing_id);
    for (0..100_000) |candidate_index| {
        const candidate = try std.fmt.bufPrint(buffer, "collision-{d}", .{candidate_index});
        if (!std.mem.eql(u8, existing_id, candidate) and store.uploadLock(candidate) == existing_lock)
            return candidate;
    }
    return error.SnapshotLockCollisionNotFound;
}

fn waitForArtifactMaintenance(store: *FileSnapshotStore, completed_before: u64) !void {
    for (0..2_000) |_| {
        if (store.artifactUsageSnapshot().maintenance_runs > completed_before) return;
        try store.io().sleep(.fromMilliseconds(1), .awake);
    }
    return error.ArtifactMaintenanceTimeout;
}

fn runReadyMaintenanceTasksForTest(sim: *@import("vopr").vopr_io.VoprIo) !void {
    const vopr = @import("vopr");
    const alloc = std.testing.allocator;
    var ready: vopr.transition.List = .{};
    defer ready.deinit(alloc);
    var events: vopr.event.Sink = .{};
    defer events.deinit(alloc);
    for (0..32) |_| {
        ready.items.clearRetainingCapacity();
        try sim.scheduler().enumerateReady(&ready, alloc);
        try ready.canonicalize();
        // Tests advance the maintenance clock explicitly. An idle worker
        // must return control without consuming its next periodic deadline.
        for (ready.items.items) |candidate| {
            if (std.mem.eql(u8, candidate.name, "vopr-io.time_advance")) continue;
            try sim.scheduler().executeReady(candidate.id, &events, alloc);
            break;
        } else return;
    }
    return error.SnapshotMaintenanceDidNotPark;
}

test "file snapshot maintenance uses borrowed scheduling for deadlines wakeups and shutdown" {
    const vopr = @import("vopr");
    const alloc = std.testing.allocator;
    const interval = FileSnapshotStore.artifact_maintenance_interval_ns;
    for ([_]bool{ false, true }) |enter_worker| {
        var sim = try vopr.vopr_io.VoprIo.init(.{
            .required = .of(&.{ .clock_read, .task_scheduling, .synchronization, .sleep }),
        });
        defer sim.deinit();
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
        defer alloc.free(root);
        var store = try FileSnapshotStore.init(alloc, .{ .root_dir = root, .maintenance_io = sim.io() });
        defer store.deinit();
        // Always publish a stop and drain before store.deinit, including an
        // assertion failure while a borrowed task is parked.
        defer {
            store.beginShutdown();
            _ = sim.cancelAndDrainTasksForTeardown(alloc, 32) catch {};
        }

        const start = store.maintenanceMonotonicNs();
        try std.testing.expectEqual(start + interval, store.next_artifact_maintenance_ns.load(.acquire));
        store.maybeRunArtifactMaintenance();
        try std.testing.expect(store.artifact_maintenance_future == null);
        try sim.advance(interval - 1);
        store.maybeRunArtifactMaintenance();
        try std.testing.expect(store.artifact_maintenance_future == null);
        try sim.advance(1);
        store.maybeRunArtifactMaintenance();
        try std.testing.expect(store.artifact_maintenance_future != null);
        const future = store.artifact_maintenance_future.?.any_future;

        if (enter_worker) {
            try runReadyMaintenanceTasksForTest(&sim);
            try std.testing.expectEqual(@as(u64, 1), store.artifactUsageSnapshot().maintenance_runs);
            try std.testing.expect(!sim.tasks.isQuiescent());
            try std.testing.expectEqual(start + interval, store.maintenanceMonotonicNs());

            // A contended lifecycle lock must park another requester on the
            // borrowed scheduler instead of blocking its owning OS thread.
            var requester: ?std.Io.Future(void) = null;
            defer if (requester) |*task| task.cancel(sim.io());
            {
                store.artifact_maintenance_mutex.lockUncancelable(sim.io());
                defer store.artifact_maintenance_mutex.unlock(sim.io());
                requester = try sim.io().concurrent(FileSnapshotStore.requestArtifactMaintenance, .{&store});
                try runReadyMaintenanceTasksForTest(&sim);
                try std.testing.expectEqual(@as(u64, 1), store.artifactUsageSnapshot().maintenance_runs);
            }
            try runReadyMaintenanceTasksForTest(&sim);
            requester.?.await(sim.io());
            requester = null;
            try std.testing.expectEqual(@as(u64, 2), store.artifactUsageSnapshot().maintenance_runs);

            // Coalesced foreground pressure wakes the same parked task.
            store.requestArtifactMaintenance();
            store.requestArtifactMaintenance();
            try runReadyMaintenanceTasksForTest(&sim);
            try std.testing.expectEqual(future, store.artifact_maintenance_future.?.any_future);
            try std.testing.expectEqual(@as(u64, 3), store.artifactUsageSnapshot().maintenance_runs);
            try sim.advance(interval - 1);
            try runReadyMaintenanceTasksForTest(&sim);
            try std.testing.expectEqual(@as(u64, 3), store.artifactUsageSnapshot().maintenance_runs);
            try sim.advance(1);
            try runReadyMaintenanceTasksForTest(&sim);
            try std.testing.expectEqual(@as(u64, 4), store.artifactUsageSnapshot().maintenance_runs);
        }

        // Shutdown must handle both a queued worker and one parked on its
        // timer, without advancing virtual time or canceling the future.
        const stopped_at = store.maintenanceMonotonicNs();
        const requests = store.artifactUsageSnapshot().maintenance_requests;
        const runs = store.artifactUsageSnapshot().maintenance_runs;
        store.beginShutdown();
        store.beginShutdown();
        store.requestArtifactMaintenance();
        try runReadyMaintenanceTasksForTest(&sim);
        try std.testing.expect(sim.tasks.isQuiescent());
        try std.testing.expectEqual(stopped_at, store.maintenanceMonotonicNs());
        try std.testing.expectEqual(requests, store.artifactUsageSnapshot().maintenance_requests);
        try std.testing.expectEqual(runs, store.artifactUsageSnapshot().maintenance_runs);
        try sim.ensureNoCapabilityViolation();
    }
}

test "file snapshot store persists snapshot bodies" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);

    var store = try FileSnapshotStore.init(std.testing.allocator, .{ .root_dir = root_dir });
    defer store.deinit();

    try store.store().putSnapshot(std.testing.allocator, "snap-1", "snapshot-body");
    const published = try store.snapshotPath("snap-1");
    defer std.testing.allocator.free(published);
    try std.testing.expect(snapshot_files.canLink(try std.Io.Dir.cwd().statFile(store.io(), published, .{})));
    const body = try store.store().getSnapshot(std.testing.allocator, "snap-1");
    defer std.testing.allocator.free(body);
    try std.testing.expectEqualStrings("snapshot-body", body);
    try std.testing.expectEqual(@as(usize, 1), (try store.artifactUsage()).count);
    const iface = store.store();
    try iface.vtable.release_snapshot.?(iface.ptr, "snap-1");
    try std.testing.expectEqual(@as(usize, 0), (try store.artifactUsage()).count);
    try std.testing.expectError(
        error.FileNotFound,
        iface.getSnapshot(std.testing.allocator, "snap-1"),
    );
}

test "file snapshot admission uses its constant-time quota ledger" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/raft-snaps-ledger",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{ .root_dir = root_dir });
    defer store.deinit();
    const iface = store.store();

    try iface.putSnapshot(std.testing.allocator, "one", "1234");
    try iface.putSnapshot(std.testing.allocator, "two", "56789");
    var usage = store.artifactUsageSnapshot();
    try std.testing.expectEqual(@as(u64, 9), usage.durable_bytes);
    try std.testing.expectEqual(@as(usize, 2), usage.durable_count);
    try std.testing.expectEqual(@as(u64, 0), usage.reserved_bytes);
    try std.testing.expectEqual(@as(usize, 0), usage.reserved_count);
    // Startup reconstruction is the only full usage scan on the healthy
    // admission path; each upload updates the ledger in constant time.
    try std.testing.expectEqual(@as(u64, 1), usage.reconciliations);

    try iface.vtable.release_snapshot.?(iface.ptr, "one");
    usage = store.artifactUsageSnapshot();
    try std.testing.expectEqual(@as(u64, 5), usage.durable_bytes);
    try std.testing.expectEqual(@as(usize, 1), usage.durable_count);
    try std.testing.expectEqual(@as(u64, 1), usage.reconciliations);
}

test "file snapshot admission preserves unowned staging files and their quota on failed opens" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    defer a.free(root);
    // The two managed names are links to an independently retained file.
    // Its truncated header forces the V2 begin down the creation path.
    try tmp.dir.writeFile(t.io, .{ .sub_path = "retained", .data = "x" });
    const names = [_][]const u8{ "old.snap.part", "new.v2.part" };
    for (names) |name| try std.Io.Dir.hardLink(tmp.dir, "retained", tmp.dir, name, t.io, .{});
    var store = try FileSnapshotStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    const iface = store.store();
    const body = "replacement";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3 },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    try t.expectError(error.InvalidSnapshotStagingFile, iface.putSnapshot(a, "old", body));
    try t.expectError(error.InvalidSnapshotStagingFile, iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "new", .ordinary));
    const usage = store.artifactUsageSnapshot();
    try t.expectEqual(@as(u64, 2), usage.durable_bytes);
    try t.expectEqual(@as(usize, 2), usage.durable_count);
    try t.expectEqual(@as(u64, 0), usage.reserved_bytes);
    try t.expectEqual(@as(usize, 0), usage.reserved_count);
    try t.expectEqual(@as(u64, 1), usage.reconciliations);
    const retained = try tmp.dir.statFile(t.io, "retained", .{});
    try t.expectEqual(@as(u64, 1), retained.size);
    for (names) |name| try t.expect(snapshot_files.sameVersion(retained, try tmp.dir.statFile(t.io, name, .{})));

    // A named alias to a separate store's file is neither a committed
    // retry nor a published artifact that this store can read or release.
    try tmp.dir.symLink(t.io, "retained", "alias.snap", .{});
    try t.expectError(error.InvalidSnapshotManifest, iface.putSnapshot(a, "alias", "x"));
    try t.expectError(error.InvalidSnapshotManifest, iface.getSnapshot(a, "alias"));
    try t.expectError(error.InvalidSnapshotManifest, iface.vtable.release_snapshot.?(iface.ptr, "alias"));
    try t.expectEqual(std.Io.File.Kind.sym_link, (try tmp.dir.statFile(t.io, "alias.snap", .{ .follow_symlinks = false })).kind);
    try t.expectEqual(@as(usize, 2), store.artifactUsageSnapshot().durable_count);
}

test "file snapshot store rejects invalid snapshot ids" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);

    var store = try FileSnapshotStore.init(std.testing.allocator, .{ .root_dir = root_dir });
    defer store.deinit();

    try std.testing.expectError(error.InvalidSnapshotId, store.store().putSnapshot(std.testing.allocator, "../bad", "x"));
}

test "file snapshot store rejects oversized uploads before persistence" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);

    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .max_snapshot_bytes = 4,
    });
    defer store.deinit();

    try std.testing.expectError(
        error.SnapshotTooLarge,
        store.store().putSnapshot(std.testing.allocator, "snap-large", "12345"),
    );
}

test "legacy snapshot artifacts share quota and expiry lifecycle" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps-legacy-policy", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .artifact_policy = .{ .max_bytes = 4, .committed_ttl_ns = std.time.ns_per_ms },
    });
    defer store.deinit();
    const iface = store.store();
    try std.testing.expectError(
        error.SnapshotArtifactTooLarge,
        iface.putSnapshot(std.testing.allocator, "over-quota", "12345"),
    );
    try std.testing.expectEqual(@as(u64, 1), store.artifactUsageSnapshot().permanent_admission_rejections);
    try iface.putSnapshot(std.testing.allocator, "expires", "1234");
    try store.io().sleep(.fromMilliseconds(2), .awake);
    const maintenance_runs = store.artifactUsageSnapshot().maintenance_runs;
    store.requestArtifactMaintenance();
    try waitForArtifactMaintenance(&store, maintenance_runs);
    try std.testing.expectError(
        error.FileNotFound,
        iface.getSnapshot(std.testing.allocator, "expires"),
    );
    try std.testing.expectEqual(@as(usize, 0), (try store.artifactUsage()).count);
}

test "snapshot quota returns retryable pressure while background maintenance reclaims expiry" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/raft-snaps-pressure-cleanup",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .artifact_policy = .{
            .max_bytes = 4,
            .max_count = 1,
            .committed_ttl_ns = std.time.ns_per_ms,
        },
    });
    defer store.deinit();
    const iface = store.store();

    const expired_id = "expired";
    var replacement_buffer: [64]u8 = undefined;
    const replacement_id = try testCollidingSnapshotId(&store, expired_id, &replacement_buffer);
    try iface.putSnapshot(std.testing.allocator, expired_id, "1234");
    try store.io().sleep(.fromMilliseconds(2), .awake);
    // The failed O(1) reservation returns retryable pressure immediately and
    // wakes cleanup outside the colliding identity stripe.
    const maintenance_runs = store.artifactUsageSnapshot().maintenance_runs;
    try std.testing.expectError(
        error.SnapshotArtifactPressure,
        iface.putSnapshot(std.testing.allocator, replacement_id, "5678"),
    );
    try waitForArtifactMaintenance(&store, maintenance_runs);
    try iface.putSnapshot(std.testing.allocator, replacement_id, "5678");
    const usage = store.artifactUsageSnapshot();
    try std.testing.expectEqual(@as(u64, 4), usage.durable_bytes);
    try std.testing.expectEqual(@as(usize, 1), usage.durable_count);
    try std.testing.expectEqual(@as(usize, 0), usage.reserved_count);
    try std.testing.expectError(
        error.FileNotFound,
        iface.getSnapshot(std.testing.allocator, expired_id),
    );
}

test "chunked quota pressure reclaims a colliding expired artifact off the request path" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root_dir = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/raft-snaps-chunked-pressure-cleanup",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .artifact_policy = .{
            .max_count = 1,
            .committed_ttl_ns = std.time.ns_per_ms,
        },
    });
    defer store.deinit();
    const iface = store.store();
    const expired_id = "expired-chunked-pressure";
    var replacement_buffer: [64]u8 = undefined;
    const replacement_id = try testCollidingSnapshotId(&store, expired_id, &replacement_buffer);
    try iface.putSnapshot(std.testing.allocator, expired_id, "old");
    try store.io().sleep(.fromMilliseconds(2), .awake);

    const body = "new";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3 },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const maintenance_runs = store.artifactUsageSnapshot().maintenance_runs;
    try std.testing.expectError(
        error.SnapshotArtifactPressure,
        iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, replacement_id, .ordinary),
    );
    try waitForArtifactMaintenance(&store, maintenance_runs);
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, replacement_id, .ordinary);

    const usage = store.artifactUsageSnapshot();
    try std.testing.expectEqual(@as(usize, 1), usage.durable_count);
    try std.testing.expectEqual(@as(usize, 0), usage.reserved_count);
    try std.testing.expectError(
        error.FileNotFound,
        iface.getSnapshot(std.testing.allocator, expired_id),
    );
}

test "file snapshot store requires protected prefix before staging parallel live chunks across restart" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/protected-transfer", .{tmp.sub_path});
    defer a.free(root);
    var voters = [_]u64{ 1, 2 };
    const prefix = encrypted_backup.magic ++ "\x02\x00";
    const body = prefix ++ "opaque-contents";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3, .conf_state = .{ .voters = &voters } },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const id = "protected-live";
    const generation = try testManifestGeneration(manifest);
    const cohort_prefix = @import("../../data/storage/managed_apply_snapshot.zig").transfer_magic;
    const cohort_body = cohort_prefix ++ "sealed-manifest-and-images";
    var cohort_manifest = manifest;
    cohort_manifest.data_len = cohort_body.len;
    cohort_manifest.digest = snapshot_transfer.digest(cohort_body);
    const cohort_generation = try testManifestGeneration(cohort_manifest);
    const cohort_id = managed_peer.cohortArtifactId(cohort_generation);
    {
        var store = try FileSnapshotStore.init(a, .{ .root_dir = root });
        defer store.deinit();
        const iface = store.store();
        const begin = iface.vtable.begin_chunked_snapshot.?;
        const put = iface.vtable.put_snapshot_chunk.?;
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, begin(iface.ptr, cohort_manifest, &cohort_id, .ordinary));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, begin(iface.ptr, cohort_manifest, &cohort_id, .protected_native));
        try begin(iface.ptr, cohort_manifest, &cohort_id, .signed_cohort);
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, &cohort_id, cohort_generation, 0, prefix));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, &cohort_id, cohort_generation, cohort_prefix.len, "suffix"));
        try put(iface.ptr, &cohort_id, cohort_generation, 0, cohort_prefix);
        try begin(iface.ptr, manifest, id, .protected_native);
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, begin(iface.ptr, manifest, id, .ordinary));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, id, generation, prefix.len, "plaintext"));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, id, generation, 0, "plaintext-contents"));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, id, generation, 0, encrypted_backup.magic));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, id, generation, 0, encrypted_backup.magic ++ "\xff\xff"));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, iface.vtable.commit_chunked_snapshot.?(iface.ptr, a, id, generation, false));
        const path = try store.transferPath(id, ".v2.part");
        defer a.free(path);
        var file = try std.Io.Dir.cwd().openFile(store.io(), path, .{});
        defer file.close(store.io());
        const header = try store.readArtifactHeader(&file, true, id);
        const pending = (try store.retainedTransfer(&file, true, id, generation, .protected_native)).?;
        try std.testing.expectEqual(.raft_native, pending.source);
        try std.testing.expectEqual(generation, pending.image_id);
        try std.testing.expectEqual(body.len, pending.total);
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, store.retainedTransfer(&file, true, id, generation, .ordinary));
        try std.testing.expectError(error.SnapshotGenerationMismatch, store.retainedTransfer(&file, true, id, cohort_generation, .protected_native));
        // setLength already reserved the entire body. No bytes are confirmed.
        try std.testing.expect(pending.confirmed == null);
        var staged: [body.len]u8 = undefined;
        try std.testing.expectEqual(staged.len, try file.readPositionalAll(store.io(), &staged, header.data_offset));
        try std.testing.expectEqualSlices(u8, &@as([body.len]u8, @splat(0)), &staged);
        try put(iface.ptr, id, generation, 0, prefix);
        try begin(iface.ptr, manifest, "interrupted", .protected_native);
        const interrupted_path = try store.transferPath("interrupted", ".v2.part");
        defer a.free(interrupted_path);
        var interrupted = try std.Io.Dir.cwd().openFile(store.io(), interrupted_path, .{ .mode = .read_write });
        defer interrupted.close(store.io());
        try interrupted.setLength(store.io(), header.data_offset + prefix.len);
        try std.testing.expectError(error.SnapshotArtifactSizeMismatch, store.retainedTransfer(&interrupted, true, "interrupted", generation, .protected_native));
    }
    var reopened = try FileSnapshotStore.init(a, .{ .root_dir = root });
    defer reopened.deinit();
    const iface = reopened.store();
    const begin = iface.vtable.begin_chunked_snapshot.?;
    const put = iface.vtable.put_snapshot_chunk.?;
    try begin(iface.ptr, cohort_manifest, &cohort_id, .signed_cohort);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, &cohort_id, cohort_generation, 1, "patch"));
    try put(iface.ptr, &cohort_id, cohort_generation, cohort_prefix.len, cohort_body[cohort_prefix.len..]);
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(iface.ptr, a, &cohort_id, cohort_generation, false)) == null);
    // A direct retry cannot extend a truncated file. A fresh begin for
    // the same generation reconstructs the sparse shape before resuming.
    try std.testing.expectError(error.SnapshotArtifactSizeMismatch, put(iface.ptr, "interrupted", generation, 0, prefix));
    try begin(iface.ptr, manifest, "interrupted", .protected_native);
    try put(iface.ptr, "interrupted", generation, 0, body);
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(iface.ptr, a, "interrupted", generation, false)) == null);
    try begin(iface.ptr, manifest, id, .protected_native);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, id, generation, 1, "patch"));
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, put(iface.ptr, id, generation, 0, "plaintext-contents"));
    const split = prefix.len + 5;
    try put(iface.ptr, id, generation, split, body[split..]);
    try put(iface.ptr, id, generation, prefix.len, body[prefix.len..split]);
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(iface.ptr, a, id, generation, false)) == null);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, begin(iface.ptr, manifest, id, .ordinary));
    try begin(iface.ptr, manifest, id, .protected_native);
    try put(iface.ptr, id, generation, 0, prefix);
    const read = try iface.vtable.get_snapshot_chunk.?(iface.ptr, a, id, generation, 0, body.len);
    defer a.free(read);
    try std.testing.expectEqualSlices(u8, body, read);

    // A corrupt header must block even an otherwise valid tail request.
    const committed_path = try reopened.transferPath(id, ".v2");
    defer a.free(committed_path);
    var committed = try std.Io.Dir.cwd().openFile(reopened.io(), committed_path, .{ .mode = .read_write });
    defer committed.close(reopened.io());
    const held = (try reopened.retainedTransfer(&committed, false, id, generation, .protected_native)).?;
    try std.testing.expectEqual(generation, held.image_id);
    try std.testing.expect(held.confirmed == null);
    const length = try committed.length(reopened.io());
    try committed.setLength(reopened.io(), length + 1);
    try std.testing.expectError(error.SnapshotArtifactSizeMismatch, iface.vtable.get_snapshot_chunk.?(iface.ptr, a, id, generation, body.len, 1));
    try committed.setLength(reopened.io(), length);
    try committed.writePositionalAll(reopened.io(), "!", length - body.len);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, reopened.retainedTransfer(&committed, false, id, generation, .protected_native));
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, iface.vtable.get_snapshot_chunk.?(iface.ptr, a, id, generation, split, 1));
}

test "file snapshot store rejects replaced protected artifacts through chunk commit and retry" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/raft-pinned", .{tmp.sub_path});
    defer a.free(root);
    var store = try FileSnapshotStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    const io_ctx = store.io();
    const dir = std.Io.Dir.cwd();
    const iface = store.store();
    const id = "pinned-transfer";
    const body = encrypted_backup.magic ++ "\x02\x00" ++ "opaque-contents";
    var voters = [_]u64{ 1, 2 };
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3, .conf_state = .{ .voters = &voters } },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const generation = try testManifestGeneration(manifest);
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, id, .protected_native);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, id, generation, 0, body);
    const staging = try store.transferPath(id, ".v2.part");
    defer a.free(staging);
    const committed = try store.transferPath(id, ".v2");
    defer a.free(committed);
    for ([_][]const u8{ staging, committed }, 0..) |path, index| {
        // A same-byte replacement keeps the manifest, length, and expected
        // digest intact. It cannot inherit the original descriptor's check.
        const file = try dir.openFile(io_ctx, path, .{ .mode = .read_write, .follow_symlinks = false });
        defer file.close(io_ctx);
        const selected = try snapshot_files.pinStaging(io_ctx, dir, path, file);
        const previous = try std.fmt.allocPrint(a, "{s}.old", .{path});
        defer a.free(previous);
        try dir.rename(path, dir, previous, io_ctx);
        try std.Io.Dir.copyFile(dir, previous, dir, path, io_ctx, .{ .permissions = snapshot_files.permissions, .replace = false });
        try t.expectError(error.SourceFileChanged, store.commitSelected(a, id, generation, true, selected, committed));
        if (index == 0) try t.expectError(error.FileNotFound, dir.access(io_ctx, committed, .{}));
        // The rejected commit did not consume the borrow or discard its
        // replacement. A fresh attempt must verify the replacement itself.
        try t.expectEqual(selected.before.size, try file.length(io_ctx));
        const retained = blk: {
            var result = (try iface.vtable.commit_chunked_snapshot.?(iface.ptr, a, id, generation, true)).?;
            defer result.deinit(a);
            try t.expectEqualStrings(body, result.data);
            break :blk try snapshot_files.Published.openFile(io_ctx, dir, committed, null, error.InvalidSnapshotManifest);
        };
        defer retained.file.close(io_ctx);
        // Dropping a mapped reader cannot invalidate a concurrent file pin.
        try retained.requireCurrent(io_ctx, dir);
    }
    // A valid artifact outside the retained name is no longer the copy the
    // root owns. The sender cannot retry, fetch, or release through a link.
    const detached = try std.fmt.allocPrint(a, "{s}.detached", .{committed});
    defer a.free(detached);
    try dir.rename(committed, dir, detached, io_ctx);
    try dir.symLink(io_ctx, std.fs.path.basename(detached), committed, .{});
    try t.expectError(error.InvalidSnapshotManifest, iface.vtable.put_snapshot_chunk.?(iface.ptr, id, generation, 0, body));
    try t.expectError(error.InvalidSnapshotManifest, iface.vtable.get_snapshot_chunk.?(iface.ptr, a, id, generation, 0, body.len));
    try t.expectError(error.InvalidSnapshotManifest, iface.vtable.release_chunked_snapshot.?(iface.ptr, id, generation));
    try t.expectEqual(std.Io.File.Kind.sym_link, (try dir.statFile(io_ctx, committed, .{ .follow_symlinks = false })).kind);
    try t.expectEqual(@as(usize, 1), store.artifactUsageSnapshot().durable_count);
}

test "file snapshot store resumes chunks and atomically verifies commit" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps-v2", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .max_chunk_bytes = snapshot_transfer.min_chunk_bytes,
    });
    defer store.deinit();
    var voters = [_]u64{ 1, 2 };
    const body = "snapshot-data";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3, .conf_state = .{ .voters = &voters } },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const iface = store.store();
    const generation = try testManifestGeneration(manifest);
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "snap-v2", .ordinary);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "snap-v2", generation, 0, body[0..4]);
    // Idempotent begin retains verified bytes but repairs permissions on
    // partial files left by older binaries before continuing the transfer.
    const staging = try store.transferPath("snap-v2", ".v2.part");
    defer std.testing.allocator.free(staging);
    if (builtin.os.tag != .windows) {
        const partial = try std.Io.Dir.cwd().openFile(store.io(), staging, .{});
        defer partial.close(store.io());
        try std.testing.expect((try partial.stat(store.io())).permissions.toMode() & 0o077 == 0);
        try partial.setPermissions(store.io(), .fromMode(0o644));
    }
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "snap-v2", .ordinary);
    if (builtin.os.tag != .windows)
        try std.testing.expect((try std.Io.Dir.cwd().statFile(store.io(), staging, .{})).permissions.toMode() & 0o077 == 0);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "snap-v2", generation, 4, body[4..8]);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "snap-v2", generation, 8, body[8..12]);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "snap-v2", generation, 12, body[12..]);
    var snapshot = (try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "snap-v2",
        generation,
        true,
    )).?;
    defer snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings(body, snapshot.data);
    try std.testing.expectEqual(@as(u64, 12), snapshot.metadata.index);

    // Artifact-only publication must not allocate a full Snapshot merely to
    // make the committed chunks available to a later fetch.
    var replacement = manifest;
    replacement.metadata.index = 13;
    const replacement_generation = try testManifestGeneration(replacement);
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.begin_chunked_snapshot.?(iface.ptr, replacement, "snap-v2", .ordinary),
    );
    try iface.vtable.release_chunked_snapshot.?(iface.ptr, "snap-v2", generation);
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, replacement, "snap-v2", .ordinary);
    var upload_manifest = try iface.vtable.get_snapshot_upload_manifest.?(
        iface.ptr,
        std.testing.allocator,
        "snap-v2",
    );
    defer upload_manifest.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 13), upload_manifest.metadata.index);
    var offset: usize = 0;
    while (offset < body.len) {
        const end = @min(body.len, offset + 4);
        try iface.vtable.put_snapshot_chunk.?(iface.ptr, "snap-v2", replacement_generation, offset, body[offset..end]);
        offset = end;
    }
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "snap-v2",
        replacement_generation,
        false,
    )) == null);
    // Abort is scoped to the unpublished staging generation. Retrying it
    // after commit is a no-op and must leave the committed artifact intact.
    try iface.vtable.abort_chunked_snapshot.?(iface.ptr, "snap-v2", replacement_generation);
    try iface.vtable.abort_chunked_snapshot.?(iface.ptr, "snap-v2", replacement_generation);
    const tail = try iface.vtable.get_snapshot_chunk.?(iface.ptr, std.testing.allocator, "snap-v2", replacement_generation, 5, 4);
    defer std.testing.allocator.free(tail);
    try std.testing.expectEqualStrings(body[5..9], tail);
    var retried = (try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "snap-v2",
        replacement_generation,
        true,
    )).?;
    defer retried.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 13), retried.metadata.index);
    try iface.vtable.release_chunked_snapshot.?(iface.ptr, "snap-v2", replacement_generation);
    try std.testing.expectError(
        error.FileNotFound,
        iface.vtable.get_snapshot_manifest.?(iface.ptr, std.testing.allocator, "snap-v2"),
    );
}

test "legacy snapshot retry is idempotent under a full artifact quota" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/raft-snaps-legacy-retry",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(root_dir);
    const body = "immutable-legacy-snapshot";
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .artifact_policy = .{ .max_bytes = body.len, .max_count = 1 },
    });
    defer store.deinit();
    const iface = store.store();

    try iface.putSnapshot(std.testing.allocator, "legacy-retry", body);
    try iface.putSnapshot(std.testing.allocator, "legacy-retry", body);
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.putSnapshot(std.testing.allocator, "legacy-retry", "different-legacy-bytes"),
    );

    const persisted = try iface.getSnapshot(std.testing.allocator, "legacy-retry");
    defer std.testing.allocator.free(persisted);
    try std.testing.expectEqualStrings(body, persisted);
    const usage = try store.artifactUsage();
    try std.testing.expectEqual(@as(usize, 1), usage.count);
    try std.testing.expectEqual(@as(u64, body.len), usage.bytes);
}

test "committed chunked snapshot protocol retry reuses one artifact quota" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/raft-snaps-committed-retry",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(root_dir);
    const body = "immutable-snapshot-data";
    var voters = [_]u64{ 1, 2 };
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 92,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 18, .term = 5, .conf_state = .{ .voters = &voters } },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const encoded = try snapshot_transfer.encode(std.testing.allocator, manifest);
    defer std.testing.allocator.free(encoded);
    const artifact_bytes = @sizeOf(u32) + encoded.len + body.len;
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .artifact_policy = .{ .max_bytes = artifact_bytes, .max_count = 1 },
    });
    defer store.deinit();
    const iface = store.store();
    const generation = try testManifestGeneration(manifest);

    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "retry", .ordinary);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "retry", generation, 0, body);
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "retry",
        generation,
        false,
    )) == null);
    try std.testing.expectEqual(@as(usize, 1), (try store.artifactUsage()).count);

    // Stale retries must release decoded membership. A failure after rename
    // may also leave the metadata owned by a partially materialized snapshot.
    var stale = generation;
    stale[0] ^= 1;
    try std.testing.expectError(error.SnapshotGenerationMismatch, iface.vtable.commit_chunked_snapshot.?(iface.ptr, std.testing.allocator, "retry", stale, true));
    const Retry = struct {
        fn materialize(alloc: std.mem.Allocator, target: http_server.SnapshotStore, current: snapshot_transfer.Generation) !void {
            var snapshot = (try target.vtable.commit_chunked_snapshot.?(target.ptr, alloc, "retry", current, true)).?;
            defer snapshot.deinit(alloc);
            try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, snapshot.metadata.conf_state.voters);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Retry.materialize, .{ iface, generation });

    // Simulate loss of the commit response: the sender repeats the complete
    // protocol, including chunks, under a quota that cannot hold staging and
    // committed copies simultaneously.
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "retry", .ordinary);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "retry", generation, 0, body);
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.put_snapshot_chunk.?(iface.ptr, "retry", generation, 0, "different"),
    );
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "retry",
        generation,
        false,
    )) == null);
    const usage = try store.artifactUsage();
    try std.testing.expectEqual(@as(usize, 1), usage.count);
    try std.testing.expectEqual(@as(u64, artifact_bytes), usage.bytes);
}

test "chunked snapshot generations fence stale upload and release requests" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/raft-snaps-generation-fence",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{ .root_dir = root_dir });
    defer store.deinit();

    const body = "current-generation";
    const first: snapshot_transfer.Manifest = .{
        .group_id = 94,
        .from = 0,
        .to = 2,
        .request_term = 0,
        .metadata = .{ .index = 14, .term = 4 },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    var replacement = first;
    replacement.metadata.index = 15;
    const first_generation = try testManifestGeneration(first);
    const replacement_generation = try testManifestGeneration(replacement);
    const iface = store.store();

    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, first, "reused-id", .ordinary);
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.begin_chunked_snapshot.?(iface.ptr, replacement, "reused-id", .ordinary),
    );
    try iface.vtable.abort_chunked_snapshot.?(
        iface.ptr,
        "reused-id",
        first_generation,
    );
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, replacement, "reused-id", .ordinary);
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.put_snapshot_chunk.?(
            iface.ptr,
            "reused-id",
            first_generation,
            0,
            body,
        ),
    );
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.abort_chunked_snapshot.?(
            iface.ptr,
            "reused-id",
            first_generation,
        ),
    );
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.commit_chunked_snapshot.?(
            iface.ptr,
            std.testing.allocator,
            "reused-id",
            first_generation,
            false,
        ),
    );

    try iface.vtable.put_snapshot_chunk.?(
        iface.ptr,
        "reused-id",
        replacement_generation,
        0,
        body,
    );
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "reused-id",
        replacement_generation,
        false,
    )) == null);
    try std.testing.expectError(
        error.SnapshotGenerationMismatch,
        iface.vtable.release_chunked_snapshot.?(
            iface.ptr,
            "reused-id",
            first_generation,
        ),
    );
    const fetched = try iface.vtable.get_snapshot_chunk.?(
        iface.ptr,
        std.testing.allocator,
        "reused-id",
        replacement_generation,
        0,
        body.len,
    );
    defer std.testing.allocator.free(fetched);
    try std.testing.expectEqualStrings(body, fetched);
}

test "active chunked fetch lease fences committed artifact expiry" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps-fetch-lease", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .artifact_policy = .{
            .committed_ttl_ns = std.time.ns_per_ms,
            // Control lease expiry explicitly below. A 20 ms lease can expire
            // while the CI runner is descheduled waiting for maintenance.
            .active_fetch_lease_ns = std.math.maxInt(u64),
        },
    });
    defer store.deinit();
    const body = "lease-protected";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 93,
        .from = 0,
        .to = 2,
        .request_term = 0,
        .metadata = .{ .index = 14, .term = 4 },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const iface = store.store();
    const generation = try testManifestGeneration(manifest);
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "leased", .ordinary);
    try iface.vtable.put_snapshot_chunk.?(iface.ptr, "leased", generation, 0, body);
    try std.testing.expect((try iface.vtable.commit_chunked_snapshot.?(
        iface.ptr,
        std.testing.allocator,
        "leased",
        generation,
        false,
    )) == null);

    var fetched_manifest = try iface.vtable.get_snapshot_manifest.?(
        iface.ptr,
        std.testing.allocator,
        "leased",
    );
    fetched_manifest.deinit(std.testing.allocator);
    // Fetch leases protect the selected V2 generation. A separate artifact
    // with the same ID must expire on its own clock.
    try iface.putSnapshot(std.testing.allocator, "leased", "independent legacy copy");
    try store.io().sleep(.fromMilliseconds(2), .awake);
    var maintenance_runs = store.artifactUsageSnapshot().maintenance_runs;
    store.requestArtifactMaintenance();
    try waitForArtifactMaintenance(&store, maintenance_runs);
    try std.testing.expectError(error.FileNotFound, iface.getSnapshot(std.testing.allocator, "leased"));
    try std.testing.expectEqual(@as(usize, 1), store.artifactUsageSnapshot().durable_count);
    const chunk = try iface.vtable.get_snapshot_chunk.?(
        iface.ptr,
        std.testing.allocator,
        "leased",
        generation,
        0,
        body.len,
    );
    defer std.testing.allocator.free(chunk);
    try std.testing.expectEqualStrings(body, chunk);

    // An abandoned fetch becomes reclaimable once its recorded deadline has
    // passed. Drive that transition without depending on scheduler timing.
    {
        platform_sync.lockYielding(&store.fetch_lease_mutex);
        defer store.fetch_lease_mutex.unlock();
        const lease = store.fetch_leases.getPtr("leased") orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(std.math.maxInt(u64), lease.deadline_ns);
        lease.deadline_ns = 0;
    }
    maintenance_runs = store.artifactUsageSnapshot().maintenance_runs;
    store.requestArtifactMaintenance();
    try waitForArtifactMaintenance(&store, maintenance_runs);
    try std.testing.expectError(
        error.FileNotFound,
        iface.vtable.get_snapshot_manifest.?(iface.ptr, std.testing.allocator, "leased"),
    );
}

test "file snapshot store enforces logical artifact quota before sparse allocation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps-quota", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .max_snapshot_bytes = 1024,
        .artifact_policy = .{ .max_bytes = 32 },
    });
    defer store.deinit();
    const body = "snapshot-data";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3 },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const iface = store.store();
    try std.testing.expectError(
        error.SnapshotArtifactTooLarge,
        iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "over-quota", .ordinary),
    );
    try std.testing.expectEqual(@as(usize, 0), (try store.artifactUsage()).count);
}

test "file snapshot store expires abandoned staging artifacts" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/raft-snaps-expiry", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var store = try FileSnapshotStore.init(std.testing.allocator, .{ .root_dir = root_dir });
    defer store.deinit();
    const body = "snapshot-data";
    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .request_term = 4,
        .metadata = .{ .index = 12, .term = 3 },
        .data_len = body.len,
        .digest = snapshot_transfer.digest(body),
    };
    const iface = store.store();
    try iface.vtable.begin_chunked_snapshot.?(iface.ptr, manifest, "abandoned", .ordinary);
    store.cfg.artifact_policy.staging_ttl_ns = std.time.ns_per_ms;
    try store.io().sleep(.fromMilliseconds(2), .awake);
    try store.cleanupExpiredArtifacts();
    const path = try store.transferPath("abandoned", ".v2.part");
    defer std.testing.allocator.free(path);
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().statFile(store.io(), path, .{}),
    );
}
