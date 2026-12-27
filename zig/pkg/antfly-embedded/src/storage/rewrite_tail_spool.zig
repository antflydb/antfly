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

//! Disposable, bounded retained-frame assembly beneath the existing restore
//! source generation. Its receipt is not target progress: only the shared
//! restore page's replicated CAS can acknowledge transformed effects.
const std = @import("std");
const snapshot_files = @import("antfly_runtime_fs").snapshot_files;
const contract = @import("db/relational/schema_change/rewrite_contract.zig");
const staging = @import("db/restore_staging_contract.zig");
const native = @import("db/native_backup.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const Digest = [32]u8;
const Mount = @import("db/protection.zig").Mount;
const Protection = @import("lsm_backend/mod.zig").WalProtection;
const Artifact = @import("db/source_artifact_file.zig").Artifact;
const checkpoint = @import("lsm_backend/wal_checkpoint.zig");
const verified = @import("verified_retained_frame.zig");
const resources = @import("resource_manager.zig");
const streamed = @import("retained_frame.zig");
const SpoolSource = @import("retained_spool_view.zig").Source;

/// One immutable frame per target owner, shared across page RPCs. All users
/// hold mutex through transformation/proposal; pressure reclamation never
/// evicts a borrowed frame. The durable spool/progress remain recovery truth.
pub const Cache = struct {
    mutex: std.Io.Mutex = .init,
    io: ?std.Io = null,
    manager: ?*resources.ResourceManager = null,
    reclaimer: u64 = 0,
    entry: ?Entry = null,
    pending: ?Pending = null,
    owner_tag: ?Digest = null,
    frame_loads: u64 = 0,
    payload_bytes_read: u64 = 0,
    cache_hits: u64 = 0,

    const Entry = struct {
        alloc: std.mem.Allocator,
        scope: Digest,
        sequence: u64,
        bytes: []u8,
        frame: verified.Frame,
        reservation: ?resources.Reservation,
        source: ?*SpoolSource = null,
    };
    const Pending = struct {
        scope: Digest,
        sequence: u64,
        source: *SpoolSource,
        reservation: ?resources.Reservation,
    };

    pub fn clear(self: *Cache) void {
        if (self.pending) |*pending| {
            pending.source.destroy();
            if (pending.reservation) |*reservation| reservation.release();
            self.pending = null;
        }
        if (self.entry) |*entry| {
            entry.frame.deinit();
            std.crypto.secureZero(u8, entry.bytes);
            entry.alloc.free(entry.bytes);
            if (entry.source) |source| source.destroy();
            if (entry.reservation) |*reservation| reservation.release();
            self.entry = null;
        }
    }

    pub fn deinit(self: *Cache, io: std.Io) void {
        // Unregister without our mutex: an in-flight callback may be trying
        // to acquire it. Owner teardown has already drained foreground users.
        if (self.manager) |manager| manager.unregisterReclaimer(self.reclaimer);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.clear();
        self.reclaimer = 0;
        self.manager = null;
        self.io = null;
    }

    fn reclaim(ptr: *anyopaque, _: u64) u64 {
        const self: *Cache = @ptrCast(@alignCast(ptr));
        if (!self.mutex.tryLock()) return 0;
        defer self.mutex.unlock(self.io.?);
        const size = (if (self.entry) |entry| if (entry.reservation) |reservation| reservation.bytes else @as(u64, 0) else 0) +
            (if (self.pending) |pending| if (pending.reservation) |reservation| reservation.bytes else @as(u64, 0) else 0);
        self.clear();
        return size;
    }

    fn bind(self: *Cache, io: std.Io, manager: ?*resources.ResourceManager) !void {
        if (self.io != null and self.manager != manager) return error.InvalidRestoreSourceCheckpoint;
        if (self.reclaimer != 0) {
            if (self.manager != manager) return error.InvalidRestoreSourceCheckpoint;
            return;
        }
        self.io = io;
        self.manager = manager;
        if (manager) |value| self.reclaimer = try value.registerReclaimer(.relational_preparation_working_set, self, reclaim);
    }
};
const Receipt = struct {
    scope: Digest,
    sequence: u64,
    digest: Digest,
    total: u32,
    next: u32,
    chunked: bool = false,

    fn encode(self: Receipt) [112]u8 {
        var bytes: [112]u8 = undefined;
        @memcpy(bytes[0..32], &self.scope);
        std.mem.writeInt(u64, bytes[32..40], self.sequence, .little);
        @memcpy(bytes[40..72], &self.digest);
        std.mem.writeInt(u32, bytes[72..76], self.total | (if (self.chunked) @as(u32, 1) << 31 else 0), .little);
        std.mem.writeInt(u32, bytes[76..80], self.next, .little);
        std.crypto.hash.Blake3.hash(bytes[0..80], bytes[80..112], .{});
        return bytes;
    }
    fn artifactPin(self: Receipt) Digest {
        // Exclude mutable progress and the checksum that covers it.
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/restore/rewrite-frame/v1");
        const raw = self.encode();
        hash.update(raw[0..76]);
        return hash.finalResult();
    }

    fn decode(bytes: []const u8) !Receipt {
        if (bytes.len != 112) return error.InvalidRestoreSourceCheckpoint;
        var digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes[0..80], &digest, .{});
        if (!std.mem.eql(u8, &digest, bytes[80..112])) return error.InvalidRestoreSourceCheckpoint;
        const encoded_total = std.mem.readInt(u32, bytes[72..76], .little);
        const value: Receipt = .{ .scope = bytes[0..32].*, .sequence = std.mem.readInt(u64, bytes[32..40], .little), .digest = bytes[40..72].*, .total = encoded_total & 0x7fffffff, .next = std.mem.readInt(u32, bytes[76..80], .little), .chunked = encoded_total >> 31 != 0 };
        const limit: u32 = if (value.chunked) streamed.max_logical_bytes else 16 * 1024 * 1024;
        if (value.sequence == 0 or value.total == 0 or value.total > limit or value.next > value.total) return error.InvalidRestoreSourceCheckpoint;
        return value;
    }
};

fn persistReceipt(alloc: std.mem.Allocator, io: std.Io, root: []const u8, path: []const u8, receipt: Receipt) !void {
    const pending = try std.fmt.allocPrint(alloc, "{s}.pending", .{path});
    defer alloc.free(pending);
    _ = try native.writeFileDurable(io, pending, &receipt.encode());
    try std.Io.Dir.rename(.cwd(), pending, .cwd(), path, io);
    try fs.syncDirPortable(io, root);
}

pub const Result = struct {
    next: u32,
    /// Borrowed until cache mutex release. Never a publication receipt.
    frame: ?*const verified.Frame = null,
};

/// Return a resumable donor offset without reading frame payload. A complete
/// frame returns its final byte so a bounded duplicate chunk can resume the
/// remaining transformed effects after restart, without retransferring it.
pub fn resumeOffset(alloc: std.mem.Allocator, io: std.Io, root: []const u8, scope: staging.Scope, after: u64) !u32 {
    const path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.receipt", .{root});
    defer alloc.free(path);
    const raw = native.readFileAlloc(alloc, io, path, 113) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    defer alloc.free(raw);
    const receipt = try Receipt.decode(raw);
    if (!std.mem.eql(u8, &receipt.scope, &scope.digest())) return error.RestoreStagingScopeChanged;
    if (receipt.sequence <= after) return 0;
    if (receipt.sequence != try std.math.add(u64, after, 1)) return error.RestoreStagingProgressChanged;
    return if (receipt.next == receipt.total) receipt.next - 1 else receipt.next;
}

/// Drop only the disposable copy for this exact frame. A target may already
/// have applied earlier effects; its replicated ordinal remains unchanged and
/// is reused after retransmission. Caller holds generation then cache locks.
pub fn resetCorruptCopy(alloc: std.mem.Allocator, io: std.Io, root: []const u8, scope: staging.Scope, sequence: u64, cache: *Cache) !void {
    const state_path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.receipt", .{root});
    defer alloc.free(state_path);
    const raw = try native.readFileAlloc(alloc, io, state_path, 113);
    defer alloc.free(raw);
    var receipt = try Receipt.decode(raw);
    if (receipt.sequence != sequence or !std.mem.eql(u8, &receipt.scope, &scope.digest())) return error.RestoreStagingScopeChanged;
    cache.clear();
    // The incremental receiver already rewound a failed incomplete block.
    // Keep that bounded recovery point rather than retransferring its prefix.
    if (receipt.next != receipt.total) return;
    receipt.next = 0;
    try persistReceipt(alloc, io, root, state_path, receipt);
    const path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.ref3", .{root});
    defer alloc.free(path);
    const file = try snapshot_files.createFile(io, .cwd(), path, .preserve);
    defer file.close(io);
    try file.setLength(io, 0);
    try file.sync(io);
}

/// Caller holds the existing source-generation transition lock, shared with
/// terminal cleanup, then cache.mutex through transformation and proposal.
/// One acknowledged chunk performs at most 64 KiB payload IO; completing a
/// frame verifies at most the fixed 16 MiB retained-frame ceiling.
pub fn receive(alloc: std.mem.Allocator, io: std.Io, mount: Mount, root: []const u8, scope: staging.Scope, after: u64, chunk: contract.TailChunk, cache: *Cache, cache_alloc: std.mem.Allocator, manager: ?*resources.ResourceManager) !Result {
    const owner = switch (mount.indexes()) {
        .plaintext => null,
        .scratch_only => mount.journal() orelse return error.LsmWalKeyRequired,
        .directory => |key| key,
    };
    return receiveScoped(alloc, io, owner, root, scope, after, chunk, cache, cache_alloc, manager);
}

fn receiveScoped(alloc: std.mem.Allocator, io: std.Io, owner: ?*const Protection, root: []const u8, scope: staging.Scope, after: u64, chunk: contract.TailChunk, cache: *Cache, cache_alloc: std.mem.Allocator, manager: ?*resources.ResourceManager) !Result {
    try chunk.validate();
    const binding = scope.rewrite orelse return error.InvalidRestoreStagingCommand;
    if (!std.mem.eql(u8, &chunk.pin, &binding.retained_pin) or chunk.sequence != try std.math.add(u64, after, 1)) return error.RestoreStagingProgressChanged;
    try cache.bind(io, manager);
    const owner_tag = if (owner) |key| key.controlTag("antfly/restore/rewrite-cache/v1", &scope.digest()) else null;
    if (!std.meta.eql(owner_tag, cache.owner_tag)) {
        cache.clear();
        cache.owner_tag = owner_tag;
    }
    if (cache.entry) |*entry| {
        if (entry.sequence == chunk.sequence and std.mem.eql(u8, &entry.scope, &scope.digest())) {
            if (entry.frame.totalBytes() != chunk.total or !std.mem.eql(u8, &entry.frame.digest(), &chunk.frame_digest) or
                (entry.source != null) != (chunk.frame_format == .chunked)) return error.RestoreStagingScopeChanged;
            if (entry.source) |source| {
                const existing = try alloc.alloc(u8, chunk.data.len);
                defer alloc.free(existing);
                defer std.crypto.secureZero(u8, existing);
                if (try source.view.readAt(chunk.offset, existing, &source.cache) != existing.len or !std.mem.eql(u8, existing, chunk.data)) return error.InvalidRestoreSourceCheckpoint;
                if (chunk.descriptor) |descriptor| if (!std.mem.eql(u8, descriptor, source.descriptor)) return error.InvalidRestoreSourceCheckpoint;
            } else if (!std.mem.eql(u8, entry.bytes[chunk.offset..][0..chunk.data.len], chunk.data)) return error.InvalidRestoreSourceCheckpoint;
            cache.cache_hits +|= 1;
            return .{ .next = chunk.total, .frame = &entry.frame };
        }
        cache.clear();
    }
    if (cache.pending) |pending| {
        if (pending.sequence != chunk.sequence or !std.mem.eql(u8, &pending.scope, &scope.digest())) cache.clear();
    }
    try fs.createDirPathPortable(io, root);
    const state_path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.receipt", .{root});
    defer alloc.free(state_path);
    const path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.ref3", .{root});
    defer alloc.free(path);
    const descriptor_path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.directory", .{root});
    defer alloc.free(descriptor_path);
    const raw = native.readFileAlloc(alloc, io, state_path, 113) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (raw) |bytes| alloc.free(bytes);
    var receipt: Receipt = .{ .scope = scope.digest(), .sequence = chunk.sequence, .digest = chunk.frame_digest, .total = chunk.total, .next = 0, .chunked = chunk.frame_format == .chunked };
    if (raw) |bytes| {
        const previous = try Receipt.decode(bytes);
        if (!std.mem.eql(u8, &previous.scope, &receipt.scope) or previous.sequence > chunk.sequence) return error.RestoreStagingScopeChanged;
        if (previous.sequence == chunk.sequence) {
            if (previous.total != chunk.total or previous.chunked != receipt.chunked or !std.mem.eql(u8, &previous.digest, &chunk.frame_digest)) return error.RestoreStagingScopeChanged;
            receipt = previous;
        }
    }
    const file = try snapshot_files.createFile(io, .cwd(), path, .preserve);
    defer file.close(io);
    if (chunk.offset > receipt.next) return .{ .next = receipt.next };
    const pin = receipt.artifactPin();
    // Read and authenticate the prior header before appending. Never
    // reinterpret an unprotected prefix under an enrolled target.
    const actual_size = (try file.stat(io)).size;
    var temporary: ?resources.Reservation = if (owner != null and manager != null)
        try manager.?.reserve(.relational_preparation_working_set, 384 * 1024)
    else
        null;
    defer if (temporary) |*value| value.release();
    var archive = Artifact.initScoped(alloc, io, file, owner, pin, if (receipt.next == 0) .create else .{ .reopen = receipt.next }) catch |err| {
        if (err != error.SourceSnapshotCorrupt or !receipt.chunked or receipt.next == 0) return err;
        // A torn disposable file cannot advance the replicated rewrite.
        // Plaintext keeps the intact block prefix. A lost authenticated
        // header requires a new generation and a fresh donor transfer.
        if (owner != null) {
            // Authentication failure (including another key) cannot
            // authorize erasing a prior generation.
            if (actual_size != 0) return err;
        } else if (actual_size >= receipt.next) return err;
        receipt.next = if (owner == null) @intCast(actual_size / streamed.chunk_bytes * streamed.chunk_bytes) else 0;
        try persistReceipt(alloc, io, root, state_path, receipt);
        try file.setLength(io, receipt.next);
        try file.sync(io);
        cache.clear();
        return .{ .next = receipt.next };
    };
    defer archive.deinit();
    if (receipt.chunked and receipt.next == 0 and chunk.offset == 0) {
        cache.clear();
        const descriptor = chunk.descriptor orelse return error.InvalidRestoreSourceCheckpoint;
        // Directory publication precedes the first durable data receipt.
        // A crash before the receipt leaves only disposable staging bytes.
        const pending = try std.fmt.allocPrint(alloc, "{s}.pending", .{descriptor_path});
        defer alloc.free(pending);
        const encoded = if (owner) |key| sealed: {
            var child = key.deriveIndex(&pin, "antfly/restore/rewrite-directory/v1");
            defer child.deinit();
            break :sealed try checkpoint.seal(alloc, &child, descriptor);
        } else descriptor;
        defer if (owner != null) alloc.free(encoded);
        _ = try native.writeFileDurable(io, pending, encoded);
        try std.Io.Dir.rename(.cwd(), pending, .cwd(), descriptor_path, io);
        try fs.syncDirPortable(io, root);
    }
    var stream_reservation: ?resources.Reservation = if (receipt.chunked and cache.pending == null and manager != null)
        try manager.?.reserve(.relational_preparation_working_set, streamed.chunk_bytes + 272 * 1024 + @as(u64, if (owner != null) 264 * 1024 else 0))
    else
        null;
    defer if (stream_reservation) |*value| value.release();
    if (receipt.chunked and cache.pending == null and (receipt.next != 0 or chunk.offset == 0)) {
        const source = try SpoolSource.open(cache_alloc, io, path, descriptor_path, receipt.sequence, receipt.digest, receipt.total, owner, pin);
        cache.pending = .{ .scope = scope.digest(), .sequence = receipt.sequence, .source = source, .reservation = stream_reservation };
        stream_reservation = null;
    }
    const stream_source: ?*SpoolSource = if (cache.pending) |pending| pending.source else null;
    if (stream_source) |source| {
        if (!receipt.chunked or source.view.total != receipt.total or !std.mem.eql(u8, &source.view.descriptor_digest, &receipt.digest)) return error.RestoreStagingScopeChanged;
        if (chunk.descriptor) |descriptor| if (!std.mem.eql(u8, descriptor, source.descriptor)) return error.RestoreStagingScopeChanged;
    }
    if (chunk.offset < receipt.next) {
        if (chunk.data.len > receipt.next - chunk.offset) return error.RestoreStagingProgressChanged;
        const existing = try alloc.alloc(u8, chunk.data.len);
        defer alloc.free(existing);
        defer std.crypto.secureZero(u8, existing);
        if (try archive.reader().readAt(existing, chunk.offset) != existing.len or !std.mem.eql(u8, existing, chunk.data)) return error.InvalidRestoreSourceCheckpoint;
    } else {
        // Ignore an unacknowledged torn suffix from a previous process.
        try file.setLength(io, try archive.diskSize(receipt.next));
        archive.appendFragment(chunk.data) catch |err| {
            // A torn reseal can invalidate a previously acknowledged
            // partial page. The header and earlier whole blocks are intact.
            if (err != error.SourceSnapshotCorrupt or owner == null) return err;
            receipt.next -= receipt.next % streamed.chunk_bytes;
            try persistReceipt(alloc, io, root, state_path, receipt);
            archive.size = receipt.next;
            try archive.sync();
            cache.clear();
            return .{ .next = receipt.next };
        };
        if (stream_source) |source| {
            const end = receipt.next + @as(u32, @intCast(chunk.data.len));
            // Only a complete authenticated block can cross its receipt
            // boundary. Partial bytes are not visible to row transformation.
            // A short RPC can cross a block boundary and also finish
            // the frame. Authenticate both blocks before advancing.
            const complete = end / streamed.chunk_bytes + @as(u32, @intFromBool(end == receipt.total and end % streamed.chunk_bytes != 0));
            var ordinal = receipt.next / streamed.chunk_bytes;
            while (ordinal < complete) : (ordinal += 1) {
                var probe: [1]u8 = undefined;
                _ = source.view.readAt(ordinal * streamed.chunk_bytes, &probe, &source.cache) catch |err| {
                    if (err == error.RestoreSpoolCorrupt) {
                        // The receipt describes disposable transport, never
                        // target progress. Rewind before truncating so crashes
                        // cannot leave a receipt beyond the repaired file.
                        receipt.next -= receipt.next % streamed.chunk_bytes;
                        try persistReceipt(alloc, io, root, state_path, receipt);
                        archive.size = receipt.next;
                        try archive.sync();
                        cache.clear();
                    }
                    return err;
                };
            }
        }
        try archive.sync();
        receipt.next += @intCast(chunk.data.len);
        try persistReceipt(alloc, io, root, state_path, receipt);
    }
    if (receipt.next != receipt.total) return .{ .next = receipt.next };
    if (stream_source) |source| {
        if ((try file.stat(io)).size != try archive.diskSize(receipt.total)) return error.InvalidRestoreSourceCheckpoint;
        const indexed = try verified.Frame.fromStream(source.view, &source.cache);
        cache.entry = .{ .alloc = cache_alloc, .scope = scope.digest(), .sequence = receipt.sequence, .bytes = &.{}, .frame = indexed, .reservation = cache.pending.?.reservation, .source = source };
        cache.pending = null;
        cache.frame_loads +|= 1;
        return .{ .next = receipt.next, .frame = &cache.entry.?.frame };
    }
    // Charge both immutable bytes and the maximum boundary table before any
    // retained allocation. Idle frames from other owners can be reclaimed.
    var reservation: ?resources.Reservation = if (manager) |value| try value.reserve(.relational_preparation_working_set, @as(u64, receipt.total) + (@as(u64, @import("retained_effects.zig").max_keys) + 1) * @sizeOf(u32)) else null;
    errdefer if (reservation) |*value| value.release();
    const frame = try cache_alloc.alloc(u8, receipt.total);
    errdefer cache_alloc.free(frame);
    errdefer std.crypto.secureZero(u8, frame);
    if ((try file.stat(io)).size != try archive.diskSize(receipt.total)) return error.InvalidRestoreSourceCheckpoint;
    const count = archive.reader().readAt(frame, 0) catch |err| switch (err) {
        error.SourceSnapshotCorrupt => return error.RestoreSpoolCorrupt,
        else => return err,
    };
    if (count != frame.len) return error.InvalidRestoreSourceCheckpoint;
    var indexed = try verified.Frame.init(cache_alloc, frame, receipt.sequence);
    errdefer indexed.deinit();
    if (!std.mem.eql(u8, &indexed.reader.frame_digest, &receipt.digest)) return error.RetainedEffectsCorrupt;
    cache.entry = .{ .alloc = cache_alloc, .scope = scope.digest(), .sequence = receipt.sequence, .bytes = frame, .frame = indexed, .reservation = reservation };
    cache.frame_loads +|= 1;
    cache.payload_bytes_read +|= frame.len;
    return .{ .next = receipt.next, .frame = &cache.entry.?.frame };
}

test "relational index system rewrite tail verifies once resumes exact boundaries and reclaims under pressure" {
    try contiguousSpool(null);
}

test "relational index system rewrite tail protects contiguous pages across cold retries" {
    var key = Protection.initForDirectory(std.testing.io, &@splat(1), @splat(2));
    defer key.deinit();
    try contiguousSpool(&key);
}

fn contiguousSpool(owner: ?*const Protection) !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .target_namespace = .{ .table_id = 3, .shard_id = 4, .range_id = 4 },
        .target_schema_digest = @splat(4),
        .rewrite = .{ .program_digest = @splat(5), .retained_pin = @splat(6), .snapshot_certificate = @splat(7), .retained_epoch = 1, .retained_start = 0, .source_applied_index = 1 },
    };
    try scope.validate();
    var bytes = std.ArrayList(u8).empty;
    defer bytes.deinit(alloc);
    const count = 4096;
    var header: [16]u8 = undefined;
    @memcpy(header[0..4], "REF3");
    std.mem.writeInt(u64, header[4..12], 1, .little);
    std.mem.writeInt(u32, header[12..16], count, .little);
    try bytes.appendSlice(alloc, &header);
    const payload = @as([2048]u8, @splat('x'));
    for (0..count) |i| {
        var name: [32]u8 = undefined;
        const key = try @import("internal_keys.zig").documentKeyAlloc(alloc, try std.fmt.bufPrint(&name, "row:{d:0>8}", .{i}));
        defer alloc.free(key);
        std.mem.writeInt(u32, header[0..4], @intCast(key.len), .little);
        std.mem.writeInt(u32, header[4..8], payload.len, .little);
        std.mem.writeInt(u64, header[8..16], 42, .little);
        try bytes.appendSlice(alloc, &header);
        try bytes.appendSlice(alloc, key);
        try bytes.appendSlice(alloc, &payload);
    }
    var checksum: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes.items, &checksum, .{});
    try bytes.appendSlice(alloc, &checksum);
    var digest: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes.items, &digest, .{});
    {
        var checked = try verified.Frame.init(alloc, bytes.items, 1);
        defer checked.deinit();
        try std.testing.expectEqual(count, checked.reader.remaining);
        try std.testing.expectEqualSlices(u8, &digest, &checked.reader.frame_digest);
    }
    var resource_options: resources.Options = .{
        .identity_allocator = alloc,
        .memory_budget = .{ .hard_limit_bytes = 20 * 1024 * 1024 },
    };
    resource_options.budgets[@backingInt(resources.Slice.relational_preparation_working_set)] = .{ .hard_limit_bytes = 16 * 1024 * 1024 };
    var manager = resources.ResourceManager.init(resource_options);
    defer manager.deinit(alloc);
    var cache: Cache = .{};
    defer cache.deinit(io);
    var chunk: contract.TailChunk = .{ .pin = scope.rewrite.?.retained_pin, .sequence = 1, .frame_digest = digest, .total = @intCast(bytes.items.len), .offset = 0, .data = "" };
    if (owner != null) {
        chunk.data = bytes.items[0..4093];
        chunk.offset = (try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager)).next;
        try std.testing.expectEqual(4093, try resumeOffset(alloc, io, root, scope, 0));
    }
    while (chunk.offset < chunk.total) {
        chunk.data = bytes.items[chunk.offset..@min(bytes.items.len, chunk.offset + 64 * 1024)];
        try cache.mutex.lock(io);
        const result = receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager) catch |err| {
            cache.mutex.unlock(io);
            return err;
        };
        cache.mutex.unlock(io);
        chunk.offset = result.next;
    }
    chunk.offset = chunk.total - 1;
    chunk.data = bytes.items[chunk.offset..];
    var offset: u32 = 0;
    var remaining: u32 = 0;
    var pages: usize = 0;
    const started = std.Io.Clock.awake.now(io);
    while (pages < count / 128) : (pages += 1) {
        try cache.mutex.lock(io);
        defer cache.mutex.unlock(io);
        // Hot page retries need neither allocations nor disk payload reads.
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        const result = try receiveScoped(failing.allocator(), io, owner, root, scope, 0, chunk, &cache, failing.allocator(), &manager);
        var reader = try result.frame.?.readerAt(offset, remaining);
        const retry = try result.frame.?.readerAt(offset, remaining);
        try std.testing.expectEqual(reader.pos, retry.pos);
        for (0..128) |_| _ = (try reader.next()) orelse return error.TestUnexpectedResult;
        offset = @intCast(reader.pos);
        remaining = reader.remaining;
        try std.testing.expectError(error.InvalidRestoreStagingRecord, result.frame.?.readerAt(offset + 1, remaining));
    }
    const elapsed = started.durationTo(std.Io.Clock.awake.now(io)).toNanoseconds();
    try std.testing.expectEqual(@as(u32, 0), remaining);
    try std.testing.expectEqual(@as(u64, 1), cache.frame_loads);
    try std.testing.expectEqual(bytes.items.len, cache.payload_bytes_read);
    try std.testing.expectEqual(pages, cache.cache_hits);
    std.debug.print("\nrewrite tail: {} rows / {} pages; {} payload bytes read (one verification), versus {} bytes for per-page reload; warm page traversal {}us\n", .{ count, pages, cache.payload_bytes_read, bytes.items.len * pages, @divTrunc(elapsed, 1000) });
    // A leased frame cannot be reclaimed; idle bytes are independently
    // disposable and the next page reconstructs exactly one verified cache.
    try cache.mutex.lock(io);
    try std.testing.expectEqual(@as(u64, 0), Cache.reclaim(&cache, 1));
    cache.mutex.unlock(io);
    var competing = try manager.reserve(.relational_preparation_working_set, bytes.items.len + 262148);
    competing.release();
    try std.testing.expect(cache.entry == null);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
    try cache.mutex.lock(io);
    {
        defer cache.mutex.unlock(io);
        for (0..2) |failure| {
            var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = failure });
            try std.testing.expectError(error.OutOfMemory, receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, failing.allocator(), &manager));
            try std.testing.expect(cache.entry == null);
            try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
        }
        const restored = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
        try std.testing.expectEqual(@as(u64, 2), cache.frame_loads);
        _ = try restored.frame.?.readerAt(offset, remaining);
        var bad = chunk;
        bad.frame_digest[0] ^= 1;
        try std.testing.expectError(error.RestoreStagingScopeChanged, receiveScoped(alloc, io, owner, root, scope, 0, bad, &cache, alloc, &manager));
    }
    // Pressure from another slice must reclaim this cache too, not only
    // contention among relational owners sharing the local slice ceiling.
    var foreground = try manager.reserve(.dense_apply_working_set, 14 * 1024 * 1024);
    foreground.release();
    try std.testing.expect(cache.entry == null);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
    // Restart/eviction may not trust a persisted completion receipt without
    // reauthenticating the spool. Disk corruption cannot enter the cache.
    const path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.ref3", .{root});
    defer alloc.free(path);
    const file = try fs.createFilePortable(io, path, .{ .read = true, .truncate = false });
    defer file.close(io);
    if (owner != null) {
        const raw = try native.readFileAlloc(alloc, io, path, 16 * 1024 * 1024);
        defer alloc.free(raw);
        try std.testing.expect(std.mem.indexOf(u8, raw, &payload) == null);
        var wrong = Protection.initForDirectory(io, &@splat(7), @splat(2));
        defer wrong.deinit();
        try std.testing.expectError(error.SourceSnapshotCorrupt, receiveScoped(alloc, io, &wrong, root, scope, 0, chunk, &cache, alloc, &manager));
    }
    try file.writePositionalAll(io, "X", 0);
    try cache.mutex.lock(io);
    defer cache.mutex.unlock(io);
    try std.testing.expectError(if (owner == null) error.RetainedEffectsCorrupt else error.SourceSnapshotCorrupt, receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager));
    try std.testing.expect(cache.entry == null);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "relational index system rewrite tail chunked spool resumes with bounded memory and authenticates cold reads" {
    try chunkedSpool(null);
}

test "relational index system rewrite tail protects chunked pages and directory across cold retries" {
    var key = Protection.initForDirectory(std.testing.io, &@splat(1), @splat(2));
    defer key.deinit();
    try chunkedSpool(&key);
}

fn chunkedSpool(owner: ?*const Protection) !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .target_namespace = .{ .table_id = 3, .shard_id = 4, .range_id = 4 },
        .target_schema_digest = @splat(4),
        .rewrite = .{ .program_digest = @splat(5), .retained_pin = @splat(6), .snapshot_certificate = @splat(7), .retained_epoch = 1, .retained_start = 0, .source_applied_index = 1 },
    };
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(alloc);
    var offsets: [20]u32 = undefined;
    var header: [16]u8 = undefined;
    @memcpy(header[0..4], "REF3");
    std.mem.writeInt(u64, header[4..12], 1, .little);
    std.mem.writeInt(u32, header[12..16], offsets.len, .little);
    try bytes.appendSlice(alloc, &header);
    const payload = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'v');
    for (&offsets, 0..) |*offset, i| {
        offset.* = @intCast(bytes.items.len);
        var name: [32]u8 = undefined;
        const key = try @import("internal_keys.zig").documentKeyAlloc(alloc, try std.fmt.bufPrint(&name, "row:{d:0>8}", .{i}));
        defer alloc.free(key);
        std.mem.writeInt(u32, header[0..4], @intCast(key.len), .little);
        std.mem.writeInt(u32, header[4..8], @intCast(payload.len), .little);
        std.mem.writeInt(u64, header[8..16], 42, .little);
        try bytes.appendSlice(alloc, &header);
        try bytes.appendSlice(alloc, key);
        try bytes.appendSlice(alloc, payload);
    }
    var checksum: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes.items, &checksum, .{});
    try bytes.appendSlice(alloc, &checksum);
    var logical: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes.items, &logical, .{});
    var hashes: std.ArrayList(Digest) = .empty;
    defer hashes.deinit(alloc);
    var start: usize = 0;
    while (start < bytes.items.len) : (start += streamed.chunk_bytes) {
        var digest: Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes.items[start..@min(bytes.items.len, start + streamed.chunk_bytes)], &digest, .{});
        try hashes.append(alloc, digest);
    }
    const descriptor = try (streamed.Descriptor{ .sequence = 1, .total = @intCast(bytes.items.len), .direct_vectors = false, .logical_digest = logical, .payload_checksum = checksum, .chunk_hashes = hashes.items, .effect_offsets = &offsets }).encodeAlloc(alloc);
    defer alloc.free(descriptor);
    var cache: Cache = .{};
    var options: resources.Options = .{ .identity_allocator = alloc, .memory_budget = .{ .hard_limit_bytes = 2 * 1024 * 1024 } };
    options.budgets[@backingInt(resources.Slice.relational_preparation_working_set)] = .{ .hard_limit_bytes = 2 * 1024 * 1024 };
    var manager = resources.ResourceManager.init(options);
    defer manager.deinit(alloc);
    defer cache.deinit(io);
    var chunk: contract.TailChunk = .{ .pin = scope.rewrite.?.retained_pin, .sequence = 1, .frame_digest = descriptor[descriptor.len - 32 ..][0..32].*, .total = @intCast(bytes.items.len), .offset = 0, .data = "", .frame_format = .chunked, .descriptor = descriptor };
    chunk.data = bytes.items[0 .. 64 * 1024];
    _ = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
    {
        const path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.ref3", .{root});
        defer alloc.free(path);
        const file = try fs.createFilePortable(io, path, .{ .read = true, .truncate = false });
        defer file.close(io);
        try file.setLength(io, 0);
    }
    chunk.offset = 64 * 1024;
    chunk.descriptor = null;
    chunk.data = bytes.items[chunk.offset..][0 .. 64 * 1024];
    const shortened = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
    try std.testing.expectEqual(@as(u32, 0), shortened.next);
    chunk.offset = 0;
    chunk.descriptor = descriptor;
    // A torn/corrupt acknowledged prefix is disposable. Completion rewinds
    // to the authenticated block boundary, allowing the donor to resend it.
    bytes.items[100] ^= 1;
    chunk.data = bytes.items[0 .. 64 * 1024];
    _ = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
    bytes.items[100] ^= 1;
    chunk.descriptor = null;
    chunk.offset = 64 * 1024;
    while (chunk.offset < streamed.chunk_bytes - 64 * 1024) : (chunk.offset += 64 * 1024) {
        chunk.data = bytes.items[chunk.offset..][0 .. 64 * 1024];
        _ = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
    }
    chunk.data = bytes.items[chunk.offset..][0 .. 64 * 1024];
    try std.testing.expectError(error.RestoreSpoolCorrupt, receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager));
    try std.testing.expectEqual(@as(u32, 0), try resumeOffset(alloc, io, root, scope, 0));
    chunk.offset = 0;
    chunk.descriptor = descriptor;
    if (owner != null) {
        // Force unaligned encrypted page appends and a cold pending reopen.
        chunk.data = bytes.items[0..4093];
        chunk.offset = (try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager)).next;
        chunk.descriptor = null;
        cache.clear();
    }
    while (chunk.offset < chunk.total) {
        chunk.data = bytes.items[chunk.offset..@min(bytes.items.len, chunk.offset + 64 * 1024)];
        const result = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
        chunk.offset = result.next;
        chunk.descriptor = null;
    }
    if (owner != null) {
        const encoded = try tmp.dir.readFileAlloc(io, "rewrite-frame.directory", alloc, .limited(272 * 1024));
        defer alloc.free(encoded);
        try std.testing.expect(std.mem.indexOf(u8, encoded, descriptor) == null);
        const raw = try tmp.dir.readFileAlloc(io, "rewrite-frame.ref3", alloc, .limited(streamed.max_logical_bytes));
        defer alloc.free(raw);
        try std.testing.expect(std.mem.indexOf(u8, raw, payload[0..128]) == null);
    }
    try std.testing.expect(cache.entry.?.bytes.len == 0);
    try std.testing.expect(manager.snapshot().memory.used_bytes < 2 * 1024 * 1024);
    {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var cursor = try cache.entry.?.frame.cursorAt(offsets[10], 10);
        const effect = (try cursor.next(arena.allocator())).?;
        const value = (try effect.valueAlloc(arena.allocator())).?;
        try std.testing.expectEqualSlices(u8, payload, value);
        try std.testing.expectError(error.InvalidRestoreStagingRecord, cache.entry.?.frame.cursorAt(offsets[10] + 1, 10));
    }
    cache.clear();
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
    chunk.offset = try resumeOffset(alloc, io, root, scope, 0);
    chunk.data = bytes.items[chunk.offset..];
    _ = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
    cache.clear();
    const path = try std.fmt.allocPrint(alloc, "{s}/rewrite-frame.ref3", .{root});
    defer alloc.free(path);
    const file = try fs.createFilePortable(io, path, .{ .read = true, .truncate = false });
    defer file.close(io);
    var damaged: [1]u8 = undefined;
    try std.testing.expectEqual(1, try file.readPositionalAll(io, &damaged, offsets[10] + 100));
    damaged[0] ^= 1;
    try file.writePositionalAll(io, &damaged, offsets[10] + 100);
    _ = try receiveScoped(alloc, io, owner, root, scope, 0, chunk, &cache, alloc, &manager);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var cursor = try cache.entry.?.frame.cursorAt(offsets[10], 10);
    try std.testing.expectError(error.RestoreSpoolCorrupt, cursor.next(arena.allocator()));
    try resetCorruptCopy(alloc, io, root, scope, chunk.sequence, &cache);
    try std.testing.expectEqual(@as(u32, 0), try resumeOffset(alloc, io, root, scope, 0));
    cache.clear();
}
