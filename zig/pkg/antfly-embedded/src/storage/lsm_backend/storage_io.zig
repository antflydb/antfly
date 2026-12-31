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
const runtime_callback_abi = @import("../../runtime_callback_abi.zig");
const TestDirectory = @import("../../common/test_directory.zig").TestDirectory;
const Crc32 = @import("antfly_hash").Crc32;
const platform_sync = @import("antfly_platform").sync;
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const byte_copy = @import("../../common/byte_copy.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;

const Allocator = std.mem.Allocator;
const CounterU64 = platform.atomic.Value(u64);
const supports_native_storage = builtin.os.tag != .freestanding;
const supports_posix_fd_cache = supports_native_storage and
    builtin.os.tag != .windows and
    builtin.os.tag != .wasi and
    (builtin.os.tag == .linux or builtin.link_libc) and
    @hasDecl(std.posix.system, "pread");
// Keep the production storage runtime Threaded while Evented is qualified
// with workload and recovery tests. Native positional reads also use the fd
// cache directly, so switching std.Io alone would not convert every read path.
const supports_evented_runtime = false;
// When the platform cannot report RLIMIT_NOFILE, use a conservative budget.
const fallback_cached_native_fds: usize = 64;
const unlimited_fd_admission_capacity: usize = 1024;
const fd_cache_shard_count: usize = if (builtin.os.tag == .freestanding) 1 else 16;
const max_posix_io_chunk: usize = 64 * 1024 * 1024;
const atomic_writeback_chunk: usize = 64 * 1024 * 1024;

pub const RuntimeKind = enum {
    threaded,
    evented,
};

pub const NativeStorageStats = struct {
    fd_cache_entries: usize = 0,
    fd_admitted_descriptors: usize = 0,
    fd_persistent_descriptors: usize = 0,
    fd_admission_capacity: usize = 0,
    fd_persistent_reserve: usize = 0,
    fd_mapping_reserve: usize = 0,
    fd_admission_waiters: usize = 0,
    fd_admission_waits: u64 = 0,
    fd_persistent_admission_failures: u64 = 0,
};

pub fn nativeFdAdmissionCapacityForSoftLimit(soft_limit: u64) usize {
    if (soft_limit == std.math.maxInt(u64)) return unlimited_fd_admission_capacity;
    // Public inbound sockets independently receive at most one quarter of the
    // process table. Give native storage one half, leaving the final quarter
    // for listeners, Raft, outbound providers, logs, and operator recovery
    // traffic. A third was too conservative: at RLIMIT_NOFILE=256 the 85-slot
    // pool could not retain the lifetime locks required by a normal multi-shard
    // graph/full-text workload even though the process still had ample OS
    // descriptor headroom.
    const bounded = @max(@as(u64, 1), soft_limit / 2);
    return @intCast(@min(bounded, unlimited_fd_admission_capacity));
}

fn configuredNativeFdAdmissionCapacity() usize {
    if (comptime builtin.os.tag == .windows or builtin.os.tag == .freestanding or builtin.os.tag == .wasi)
        return fallback_cached_native_fds;
    const limit = std.posix.getrlimit(.NOFILE) catch return fallback_cached_native_fds;
    const raw: u64 = if (limit.cur == std.math.maxInt(@TypeOf(limit.cur)))
        std.math.maxInt(u64)
    else
        @intCast(limit.cur);
    return nativeFdAdmissionCapacityForSoftLimit(raw);
}

pub const AtomicWriteSink = struct {
    pub const stream_edge_budget = 32 * 1024 * 1024;
    /// Per-file advisory bytes excluded from discard, not guaranteed resident.
    pub fn retainedEdgeBytes(self: *const AtomicWriteSink) usize {
        if (builtin.os.tag != .linux or self.vtable != &native_atomic_write_sink_vtable) return 0;
        const native: *const NativeAtomicWriteSink = @ptrCast(@alignCast(self.ptr));
        return native.edges.advised;
    }

    /// Best effort only. Foreign and buffered sinks retain their own cache policy.
    pub fn retainNextEdges(self: *AtomicWriteSink, size: usize, edge: usize) void {
        if (builtin.os.tag != .linux or self.vtable != &native_atomic_write_sink_vtable) return;
        const native: *NativeAtomicWriteSink = @ptrCast(@alignCast(self.ptr));
        if (native.cache_intent.discardClean())
            native.edges.note(native.allocator, native.bytes_written, size, edge, std.heap.pageSize());
    }

    /// Extra clean pages excluded from DONTNEED during staged reader
    /// construction. The caller owns the corresponding resource credit.
    pub fn extendStreamEdges(self: *AtomicWriteSink, bytes: usize) bool {
        if (builtin.os.tag != .linux or self.vtable != &native_atomic_write_sink_vtable) return false;
        const native: *NativeAtomicWriteSink = @ptrCast(@alignCast(self.ptr));
        if (!native.cache_intent.discardClean() or bytes == 0 or bytes % std.heap.pageSize() != 0 or
            native.edges.advised + native.edges.remaining != stream_edge_budget or bytes > stream_edge_budget / 4) return false;
        native.edges.remaining += bytes;
        return true;
    }

    /// Exclude already written bytes from the next clean-page discard.
    /// Never read pages back or extend the writeback window. The range must
    /// follow any existing edge hints and be in the undrained suffix.
    pub fn retainCompletedRange(self: *AtomicWriteSink, offset: usize, size: usize, manager: anytype, comptime kind: @import("../lifetime_memory.zig").Output) void {
        if (builtin.os.tag != .linux or self.vtable != &native_atomic_write_sink_vtable or size == 0) return;
        const rm = manager orelse return;
        const native: *NativeAtomicWriteSink = @ptrCast(@alignCast(self.ptr));
        if (!native.cache_intent.discardClean() or offset > native.bytes_written or size > native.bytes_written - offset) return;
        const page = std.heap.pageSize();
        var start = @max(native.edges.drained, std.mem.alignBackward(usize, offset, page));
        // A flattening writer may have retained a prefix from its repack
        // allowance. Charge only the remaining, undrained suffix.
        if (kind == .vector_directory and native.edges.keep.items.len > native.edges.cursor)
            start = @max(start, native.edges.keep.items[native.edges.keep.items.len - 1].end);
        const end = offset + size;
        if (start >= end or end > std.math.maxInt(usize) - page) return;
        if (native.edges.keep.items.len > native.edges.cursor and native.edges.keep.items[native.edges.keep.items.len - 1].start > start) return;
        // Large runs can span multiple drains. Retain at most the suffix
        // containing the new directory, without displacing reserved edges.
        const stop = std.mem.alignForward(usize, end, page);
        const available = std.mem.alignBackward(usize, native.edges.remaining -| native.edges.reserved, page);
        const request = @min(stop - start, available, @import("../lifetime_memory.zig").output_burst);
        if (request == 0) return;
        const bytes = rm.lifetimes.claimOutput(kind, request);
        if (bytes == 0) return;
        const before = native.edges.advised;
        native.edges.note(native.allocator, stop - bytes, bytes, bytes, page);
        if (builtin.is_test and platform.env.getenvBool("ANTFLY_BENCH_MAINTENANCE_IO"))
            std.debug.print("passage_output_admission kind={s} bytes={d}\n", .{ @tagName(kind), native.edges.advised - before });
    }

    pub fn capEdgeBudgetForTest(self: *AtomicWriteSink, limit: usize) void {
        if (!builtin.is_test) @compileError("test-only edge pressure");
        if (builtin.os.tag != .linux or self.vtable != &native_atomic_write_sink_vtable) return;
        const native: *NativeAtomicWriteSink = @ptrCast(@alignCast(self.ptr));
        std.debug.assert(native.edges.advised == 0);
        native.edges.remaining = @min(native.edges.remaining, limit);
    }

    /// Leave room for a later contiguous sequence of aligned header/footer
    /// pairs. This is a floor on unused advice, not extra cache allocation.
    pub fn reserveStreamEdges(self: *AtomicWriteSink, records: u64) void {
        if (builtin.os.tag != .linux or self.vtable != &native_atomic_write_sink_vtable) return;
        const native: *NativeAtomicWriteSink = @ptrCast(@alignCast(self.ptr));
        native.edges.reserve(records, std.heap.pageSize());
    }

    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        len: *const fn (*anyopaque) usize,
        append_slice: *const fn (*anyopaque, []const u8) anyerror!void,
        write_at: *const fn (*anyopaque, usize, []const u8) anyerror!void,
        crc32_prefix: *const fn (*anyopaque, usize) anyerror!u32,
        crc32_range: *const fn (*anyopaque, usize, usize) anyerror!u32,
        set_cache_intent: ?*const fn (*anyopaque, AtomicWriteCacheIntent) void = null,
        finish: *const fn (*anyopaque) anyerror!void,
        /// Sync the file and rename it. The caller must sync the shared parent
        /// before publishing any reference to this file. Consumes the sink.
        finish_before_parent_sync: ?*const fn (*anyopaque) anyerror!void = null,
        /// Consumes the writer on success AND failure, like finish. The
        /// returned read-only mapping owns its inode independently of storage.
        finish_source: ?*const fn (*anyopaque) anyerror!@import("../../segment_source.zig").Source = null,
        finish_mapped: ?*const fn (*anyopaque) anyerror!@import("../../segment_source.zig").MappedArtifact = null,
        abort: *const fn (*anyopaque) void,
        /// Begin syncing the completed inode. Only finishBeforeParentSync or
        /// abort may follow. Both join the sync and consume the sink.
        start_file_sync: ?*const fn (*anyopaque) void = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn len(self: *const AtomicWriteSink) usize {
        return self.vtable.len(self.ptr);
    }

    pub fn appendSlice(self: *AtomicWriteSink, bytes: []const u8) !void {
        try BoundaryAbi.call("append_slice", self.boundary_dispatch, self.vtable.append_slice, .{ self.ptr, bytes });
    }

    pub fn appendByte(self: *AtomicWriteSink, byte: u8) !void {
        const one = [1]u8{byte};
        try self.appendSlice(&one);
    }

    pub fn writeAt(self: *AtomicWriteSink, offset: usize, bytes: []const u8) !void {
        try BoundaryAbi.call("write_at", self.boundary_dispatch, self.vtable.write_at, .{ self.ptr, offset, bytes });
    }

    pub fn crc32Prefix(self: *AtomicWriteSink, len_prefix: usize) !u32 {
        return try BoundaryAbi.call("crc32_prefix", self.boundary_dispatch, self.vtable.crc32_prefix, .{ self.ptr, len_prefix });
    }

    pub fn crc32Range(self: *AtomicWriteSink, offset: usize, range_len: usize) !u32 {
        return try BoundaryAbi.call("crc32_range", self.boundary_dispatch, self.vtable.crc32_range, .{ self.ptr, offset, range_len });
    }

    /// Marks a maintenance output as a one-pass sequential stream. Native
    /// storage may keep these pages out of the process page-cache footprint;
    /// compatibility backends safely ignore the advisory hint.
    pub fn setCacheIntent(self: *AtomicWriteSink, intent: AtomicWriteCacheIntent) void {
        if (self.vtable.set_cache_intent) |set_cache_intent| set_cache_intent(self.ptr, intent);
    }

    /// Atomically publish the written bytes at the requested destination.
    /// Consumes the sink whether publishing succeeds or fails.
    /// Unsupported capability does not consume the writer. A supported
    /// implementation consumes it even when publication or mapping fails.
    pub fn finishSource(self: *AtomicWriteSink) !@import("../../segment_source.zig").Source {
        const finish_source = self.vtable.finish_source orelse return error.ImmutableReadSourceUnsupported;
        return BoundaryAbi.call("finish_source", self.boundary_dispatch, finish_source, .{self.ptr});
    }

    pub fn finishMapped(self: *AtomicWriteSink) !@import("../../segment_source.zig").MappedArtifact {
        const finish_mapped = self.vtable.finish_mapped orelse return error.MappedArtifactUnsupported;
        return BoundaryAbi.call("finish_mapped", self.boundary_dispatch, finish_mapped, .{self.ptr});
    }

    pub fn finish(self: *AtomicWriteSink) !void {
        try BoundaryAbi.call("finish", self.boundary_dispatch, self.vtable.finish, .{self.ptr});
    }

    pub fn startFileSync(self: *AtomicWriteSink) !void {
        const start = self.vtable.start_file_sync.?;
        try BoundaryAbi.call("start_file_sync", self.boundary_dispatch, start, .{self.ptr});
    }

    /// Returns true if the caller still owes a parent-directory sync. Sinks
    /// without this capability complete their usual durable publication.
    pub fn finishBeforeParentSync(self: *AtomicWriteSink) !bool {
        if (self.vtable.finish_before_parent_sync) |finish_deferred| {
            try BoundaryAbi.call("finish_before_parent_sync", self.boundary_dispatch, finish_deferred, .{self.ptr});
            return true;
        }
        try self.finish();
        return false;
    }

    /// Discard all bytes and remove any temporary object.
    /// Consumes the sink.
    pub fn abort(self: *AtomicWriteSink) void {
        self.vtable.abort(self.ptr);
    }
};

pub const AtomicWriteCacheIntent = enum {
    normal,
    cold_sequential,
    /// Bound dirty output during a sequential build. Keep clean file pages
    /// available to serving readers without populating backend-managed caches.
    cached_sequential,
    /// Like cold_sequential, with less dirty data outstanding per sink.
    cold_sequential_small,

    fn discardClean(self: AtomicWriteCacheIntent) bool {
        return self == .cold_sequential or self == .cold_sequential_small;
    }

    fn writebackWindow(self: AtomicWriteCacheIntent) usize {
        return if (self == .cold_sequential_small) 16 * 1024 * 1024 else atomic_writeback_chunk;
    }
};

/// Keep the public storage hint independent of Zig's OS-specific constant
/// containers. POSIX_FADV is a namespace of integer constants rather than an
/// enum on Linux, and fadvise accepts the platform ABI's integer value.
fn linuxWriteCacheAdvice(intent: AtomicWriteCacheIntent) usize {
    return switch (intent) {
        .normal => std.os.linux.POSIX_FADV.NORMAL,
        .cold_sequential, .cached_sequential, .cold_sequential_small => std.os.linux.POSIX_FADV.SEQUENTIAL,
    };
}

test "Linux write cache advice preserves the fadvise ABI" {
    try std.testing.expectEqual(
        @as(usize, std.os.linux.POSIX_FADV.NORMAL),
        linuxWriteCacheAdvice(.normal),
    );
    try std.testing.expectEqual(
        @as(usize, std.os.linux.POSIX_FADV.SEQUENTIAL),
        linuxWriteCacheAdvice(.cold_sequential),
    );
    try std.testing.expectEqual(linuxWriteCacheAdvice(.cold_sequential), linuxWriteCacheAdvice(.cached_sequential));
}

/// A file lease for one-pass maintenance reads. Native implementations use a
/// descriptor distinct from the shared foreground FD cache, so cache policy
/// cannot leak across concurrent query reads.
pub const ColdReadRange = struct {
    offset: u64,
    destination: []u8,
};

pub const ColdReadStats = struct {
    logical_bytes: u64 = 0,
    physical_bytes: u64 = 0,
    physical_reads: u64 = 0,

    pub fn add(self: *ColdReadStats, other: ColdReadStats) void {
        self.logical_bytes +|= other.logical_bytes;
        self.physical_bytes +|= other.physical_bytes;
        self.physical_reads +|= other.physical_reads;
    }
};

pub const ColdSequentialReader = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        read_range_alloc: *const fn (*anyopaque, Allocator, u64, usize) anyerror![]u8,
        read_range_into: *const fn (*anyopaque, u64, []u8) anyerror!void,
        read_ranges_into: *const fn (*anyopaque, []const ColdReadRange) anyerror!ColdReadStats,
        release_scratch: *const fn (*anyopaque) void,
        deinit: *const fn (*anyopaque) void,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn readRangeAlloc(self: *ColdSequentialReader, allocator: Allocator, offset: u64, len: usize) ![]u8 {
        return try BoundaryAbi.call("read_range_alloc", self.boundary_dispatch, self.vtable.read_range_alloc, .{ self.ptr, allocator, offset, len });
    }

    pub fn readRangeInto(self: *ColdSequentialReader, offset: u64, out: []u8) !void {
        return try BoundaryAbi.call("read_range_into", self.boundary_dispatch, self.vtable.read_range_into, .{ self.ptr, offset, out });
    }

    /// Reads ranges ordered by ascending file offset. Implementations may
    /// coalesce neighboring requests, but every destination remains independently
    /// owned by the caller for the duration of this synchronous operation.
    pub fn readRangesInto(self: *ColdSequentialReader, ranges: []const ColdReadRange) !ColdReadStats {
        return try BoundaryAbi.call("read_ranges_into", self.boundary_dispatch, self.vtable.read_ranges_into, .{ self.ptr, ranges });
    }

    /// Releases implementation-private bounce buffers after a large batch.
    /// The descriptor and its cold-cache policy remain valid for later reads.
    pub fn releaseScratch(self: *ColdSequentialReader) void {
        self.vtable.release_scratch(self.ptr);
    }

    pub fn deinit(self: *ColdSequentialReader) void {
        self.vtable.deinit(self.ptr);
        self.* = undefined;
    }
};

/// A windowed reader whose logical length and contents belong to a single
/// immutable generation. It holds no persistent descriptor permit.
pub const PinnedWindowedFile = struct {
    reader: ColdSequentialReader,
    length: u64,
};

pub const RangeReadFuture = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        wait: *const fn (*anyopaque) anyerror![]u8,
        cancel: *const fn (*anyopaque) void,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// Complete this one-shot read and transfer the returned bytes to the
    /// caller. After wait or cancel, the future must not be used again.
    pub fn wait(self: *RangeReadFuture) ![]u8 {
        return try BoundaryAbi.call("wait", self.boundary_dispatch, self.vtable.wait, .{self.ptr});
    }

    /// Best-effort cancellation. Synchronous/completed futures just release
    /// their owned bytes if the caller has not waited yet.
    pub fn cancel(self: *RangeReadFuture) void {
        self.vtable.cancel(self.ptr);
    }
};

// Each variant is a named declaration: a struct literal inside the `if`
// would be anonymous (`ReadRuntime__struct_<N>`), and its per-compilation
// name would break native ABI layout ids of signatures that take it.
const FreestandingReadRuntime = struct {
    pub fn getIo(_: *const ReadRuntime) ?std.Io {
        return null;
    }

    pub fn init(_: anytype) ReadRuntime {
        return .{};
    }
};

const HostedReadRuntime = struct {
    io: std.Io,

    pub fn getIo(self: *const ReadRuntime) ?std.Io {
        return self.io;
    }

    pub fn init(io: std.Io) ReadRuntime {
        return .{ .io = io };
    }
};

pub const ReadRuntime = if (builtin.os.tag == .freestanding) FreestandingReadRuntime else HostedReadRuntime;

const CompletedRangeReadFuture = struct {
    allocator: Allocator,
    bytes: ?[]u8 = null,
    err: ?anyerror = null,

    const vtable: RangeReadFuture.VTable = .{
        .wait = wait,
        .cancel = cancel,
    };

    fn create(storage: Storage, allocator: Allocator, path: []const u8, offset: u64, len: usize) !RangeReadFuture {
        const self = try allocator.create(CompletedRangeReadFuture);
        self.* = .{ .allocator = allocator };
        self.bytes = storage.readFileRangeAlloc(allocator, path, offset, len) catch |err| blk: {
            self.err = err;
            break :blk null;
        };
        return .{
            .ptr = self,
            .vtable = &vtable,
        };
    }

    fn wait(ptr: *anyopaque) ![]u8 {
        const self: *CompletedRangeReadFuture = @ptrCast(@alignCast(ptr));
        const allocator = self.allocator;
        defer allocator.destroy(self);
        if (self.err) |err| return err;
        const bytes = self.bytes orelse return error.CanceledRangeRead;
        self.bytes = null;
        return bytes;
    }

    fn cancel(ptr: *anyopaque) void {
        const self: *CompletedRangeReadFuture = @ptrCast(@alignCast(ptr));
        const allocator = self.allocator;
        if (self.bytes) |bytes| allocator.free(bytes);
        allocator.destroy(self);
    }
};

pub const NativePathLockMode = enum {
    shared,
    exclusive,
};

pub const NativePathLockOptions = struct {
    nonblocking: bool = false,
};

pub const NativePathLock = struct {
    lock_file: NativePathLockFile,

    pub fn release(self: *NativePathLock) void {
        self.lock_file.close();
        self.* = undefined;
    }
};

pub const NativePathLockFileOptions = struct {
    create_if_missing: bool = true,
};

pub const NativePathLockFile = struct {
    io_impl: if (supports_native_storage) std.Io.Threaded else void,
    file: std.Io.File,
    fd_cache: *FdCache,
    locked: bool = false,

    pub fn lock(self: *NativePathLockFile, mode: NativePathLockMode) !void {
        if (comptime !supports_native_storage) {
            return error.UnsupportedPlatform;
        } else {
            std.debug.assert(!self.locked);
            try self.file.lock(self.io_impl.io(), switch (mode) {
                .shared => .shared,
                .exclusive => .exclusive,
            });
            self.locked = true;
        }
    }

    pub fn tryLock(self: *NativePathLockFile, mode: NativePathLockMode) !bool {
        if (comptime !supports_native_storage) {
            return error.UnsupportedPlatform;
        } else {
            std.debug.assert(!self.locked);
            const locked = try self.file.tryLock(self.io_impl.io(), switch (mode) {
                .shared => .shared,
                .exclusive => .exclusive,
            });
            self.locked = locked;
            return locked;
        }
    }

    pub fn unlock(self: *NativePathLockFile) void {
        if (comptime supports_native_storage) {
            if (!self.locked) return;
            self.file.unlock(self.io_impl.io());
            self.locked = false;
        }
    }

    pub fn close(self: *NativePathLockFile) void {
        if (comptime supports_native_storage) {
            self.unlock();
            self.file.close(self.io_impl.io());
            self.fd_cache.releasePersistentDescriptors(self.io_impl.io(), 1);
            self.io_impl.deinit();
            self.* = undefined;
        }
    }
};

pub fn nativeRealPathAlloc(allocator: Allocator, path: []const u8) ![:0]u8 {
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();

    if (std.fs.path.isAbsolute(path)) {
        return try std.Io.Dir.realPathFileAbsoluteAlloc(io_impl.io(), path, allocator);
    }
    return try std.Io.Dir.cwd().realPathFileAlloc(io_impl.io(), path, allocator);
}

fn nativeRootIdentityAlloc(_: *anyopaque, allocator: Allocator, root_dir: []const u8) ![]u8 {
    const canonical = nativeRealPathAlloc(allocator, root_dir) catch |err| switch (err) {
        error.FileNotFound => return try nativeMissingRootIdentityAlloc(allocator, root_dir),
        else => return err,
    };
    defer allocator.free(canonical);
    return try allocator.dupe(u8, canonical);
}

fn nativeMissingRootIdentityAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    if (std.fs.path.isAbsolute(root_dir)) {
        return try std.fs.path.resolve(allocator, &.{root_dir});
    }

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const cwd = try std.Io.Dir.cwd().realPathFileAlloc(io_impl.io(), ".", allocator);
    defer allocator.free(cwd);
    return try std.fs.path.resolve(allocator, &.{ cwd, root_dir });
}

fn openNativePathFile(io: std.Io, path: []const u8) !std.Io.File {
    if (std.fs.path.isAbsolute(path)) {
        return try std.Io.Dir.openFileAbsolute(io, path, .{});
    }
    return try std.Io.Dir.cwd().openFile(io, path, .{});
}

pub fn openNativePathLockFile(
    allocator: Allocator,
    path: []const u8,
    options: NativePathLockFileOptions,
) !NativePathLockFile {
    return try openNativePathLockFileWithPool(allocator, path, options, null);
}

pub fn openNativePathLockFileWithPool(
    allocator: Allocator,
    path: []const u8,
    options: NativePathLockFileOptions,
    pool: ?*NativeStoragePool,
) !NativePathLockFile {
    return try openNativePathLockFileWithCache(
        allocator,
        path,
        options,
        if (pool) |configured| configured.fd_cache else processNativeFdCache(),
    );
}

fn openNativePathLockFileWithCache(
    allocator: Allocator,
    path: []const u8,
    options: NativePathLockFileOptions,
    fd_cache: *FdCache,
) !NativePathLockFile {
    if (comptime !supports_native_storage) {
        return error.UnsupportedPlatform;
    } else {
        var io_impl = threaded_io_limits.initService(allocator);
        errdefer io_impl.deinit();

        const open_descriptor_count = createPathDescriptorCount(path);
        // Path locks live for the backend lifetime. They share the process budget,
        // but must never queue behind other lifetime descriptors: once that class
        // fills the budget, no waiter can make progress until a backend closes.
        // Reserved headroom protects opens from transient load; true persistent
        // exhaustion is reported instead of hanging startup or restore.
        try fd_cache.reservePersistentDescriptors(io_impl.io(), open_descriptor_count);
        var reserved_descriptor_count = open_descriptor_count;
        errdefer fd_cache.releasePersistentDescriptors(io_impl.io(), reserved_descriptor_count);

        const file = if (options.create_if_missing)
            try fs_paths.createFilePortable(io_impl.io(), path, .{ .read = true, .truncate = false })
        else
            try openNativePathFile(io_impl.io(), path);
        errdefer file.close(io_impl.io());
        if (reserved_descriptor_count > 1) {
            fd_cache.releasePersistentDescriptors(io_impl.io(), reserved_descriptor_count - 1);
            reserved_descriptor_count = 1;
        }

        return .{
            .io_impl = io_impl,
            .file = file,
            .fd_cache = fd_cache,
        };
    }
}

fn createPathDescriptorCount(path: []const u8) usize {
    // fs_paths opens a parent directory and then the new file for absolute
    // paths and relative paths containing a directory component.
    return if (std.fs.path.isAbsolute(path) or std.fs.path.dirname(path) != null) 2 else 1;
}

pub fn acquireNativePathLock(
    allocator: Allocator,
    path: []const u8,
    mode: NativePathLockMode,
    options: NativePathLockOptions,
) !NativePathLock {
    return try acquireNativePathLockWithPool(allocator, path, mode, options, null);
}

pub fn acquireNativePathLockWithPool(
    allocator: Allocator,
    path: []const u8,
    mode: NativePathLockMode,
    options: NativePathLockOptions,
    pool: ?*NativeStoragePool,
) !NativePathLock {
    var lock_file = try openNativePathLockFileWithPool(allocator, path, .{ .create_if_missing = true }, pool);
    errdefer lock_file.close();

    if (options.nonblocking) {
        if (!try lock_file.tryLock(mode)) return error.WouldBlock;
    } else {
        try lock_file.lock(mode);
    }

    return .{
        .lock_file = lock_file,
    };
}

pub const FileTrailer = struct {
    /// Bytes and size must describe the same pinned storage generation.
    bytes: []u8,
    file_size: u64,

    pub fn deinit(self: *FileTrailer, allocator: Allocator) void {
        allocator.free(self.bytes);
        self.* = undefined;
    }
};

/// Borrowed, type-erased storage view. The provider which produced this value
/// must outlive every call through it. Callers that launch work beyond a call
/// boundary must use a provider operation whose returned handle owns its own
/// lifetime (for example RangeReadFuture or AtomicWriteSink). Native callers
/// that retain a Storage view itself must retain a NativeStorage.Lease and
/// obtain the view from that lease.
pub const Storage = struct {
    pub const Trailer = FileTrailer;

    pub const Lease = struct {
        view: Storage,
        release: *const fn (*anyopaque) void,

        pub fn deinit(self: *Lease) void {
            self.release(self.view.ptr);
            self.* = undefined;
        }
    };

    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const FreshMappingCachePolicy = enum { preserve_cached, evict_cached };

    pub const VTable = struct {
        /// The owner may supply a physical staging directory or decline staging.
        /// An explicit decision always wins, including a denial.
        private_scratch_directory: ?*const fn (*anyopaque) ?[]const u8 = null,
        /// Only adapters whose paths already address the staging I/O namespace
        /// may use the caller's directory. Virtual paths are private by default.
        allow_scratch_fallback: bool = false,
        /// Exact immutable native checkpoint, owned by the returned buffer.
        /// Providers pin the complete primary/projection generation and expose
        /// authenticated remote extents; mutable or partial views return null.
        native_checkpoint_reference_alloc: ?*const fn (*anyopaque, Allocator) anyerror!?[]u8 = null,
        /// Optional contiguous, file-backed view. The caller owns the mapping
        /// and releases its lease with deinit; no provider lifetime is retained.
        map_immutable_artifact: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!@import("../../segment_source.zig").MappedArtifact = null,
        /// Mapping pins the existing backing file without copying it to scratch.
        direct_immutable_mapping: bool = false,
        /// The provider authenticates every range against an immutable file identity.
        authenticated_immutable_ranges: bool = false,
        /// Bypasses cached descriptors and resolves the current pathname.
        map_fresh_immutable_artifact: ?*const fn (*anyopaque, Allocator, []const u8, FreshMappingCachePolicy) anyerror!@import("../../segment_source.zig").MappedArtifact = null,
        open_immutable_source: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!@import("../../segment_source.zig").Source = null,
        /// Artifact-specific reclamation lease with provider-independent
        /// descriptor/runtime ownership. Persistent readers use this capability.
        open_leased_immutable_source: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!@import("../../segment_source.zig").Source = null,
        acquire_lease: ?*const fn (*anyopaque) anyerror!Lease = null,
        /// Delayed checkpoint copies require a retained provider by default.
        /// Only caller-supplied devices whose lifetime encloses all of their
        /// checkpoints can opt in to borrowing that enclosing scope.
        checkpoint_lifetime: enum { leased, caller_bound } = .leased,
        create_dir_path: *const fn (*anyopaque, []const u8) anyerror!void,
        /// Directories are inferred from child files and have no independent
        /// entry to publish. Creating one needs no parent durability barrier.
        /// File publication and deletion still require their normal barriers.
        virtual_directories: bool = false,
        read_file_alloc: *const fn (*anyopaque, Allocator, []const u8, usize) anyerror![]u8,
        read_file_range_alloc: *const fn (*anyopaque, Allocator, []const u8, u64, usize) anyerror![]u8,
        begin_read_file_range_alloc: ?*const fn (*anyopaque, Allocator, []const u8, u64, usize) anyerror!RangeReadFuture = null,
        begin_read_file_range_alloc_with_runtime: ?*const fn (*anyopaque, ?ReadRuntime, Allocator, []const u8, u64, usize) anyerror!RangeReadFuture = null,
        read_file_range_into: ?*const fn (*anyopaque, []const u8, u64, []u8) anyerror!void = null,
        read_file_range_at_most_into: ?*const fn (*anyopaque, []const u8, u64, []u8) anyerror!usize = null,
        file_size: *const fn (*anyopaque, []const u8) anyerror!u64,
        /// Reads an exact suffix and reports the size already observed while
        /// locating it, avoiding a separate metadata operation.
        read_file_trailer_alloc: ?*const fn (*anyopaque, Allocator, []const u8, usize) anyerror!FileTrailer = null,
        write_file_absolute: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
        append_file_absolute: ?*const fn (*anyopaque, []const u8, []const u8, bool) anyerror!void = null,
        begin_atomic_write: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!AtomicWriteSink = null,
        begin_cold_sequential_read: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!ColdSequentialReader = null,
        /// A cursor with no persistent file-descriptor permit. An immutable
        /// mapping may supply this directly and survive pathname replacement.
        open_pinned_windowed_file: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!PinnedWindowedFile = null,
        begin_cold_random_read: ?*const fn (*anyopaque, Allocator, []const u8) anyerror!ColdSequentialReader = null,
        try_begin_cold_random_reads: ?*const fn (*anyopaque, Allocator, []const []const u8) anyerror!?[]ColdSequentialReader = null,
        cold_sequential_reader_capacity: ?*const fn (*anyopaque) usize = null,
        /// Persists file contents without implying namespace durability.
        sync_contents_absolute: ?*const fn (*anyopaque, []const u8) anyerror!void = null,
        /// Persists the parent namespace entry for the supplied path.
        sync_parent_absolute: ?*const fn (*anyopaque, []const u8) anyerror!void = null,
        rename_absolute: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
        delete_file_absolute: *const fn (*anyopaque, []const u8) anyerror!void,
        delete_tree: *const fn (*anyopaque, []const u8) anyerror!void,
        list_file_names_alloc: ?*const fn (*anyopaque, Allocator, []const u8) anyerror![][]u8 = null,
        /// Immediate child directories, including virtual directories inferred
        /// from descendant files. Missing directories return an empty list.
        list_directory_names_alloc: ?*const fn (*anyopaque, Allocator, []const u8) anyerror![][]u8 = null,
        now_ns: *const fn (*anyopaque) u64,
        root_identity_alloc: ?*const fn (*anyopaque, Allocator, []const u8) anyerror![]u8 = null,
        /// Writes require a caller-owned publication lease, including staging
        /// immutable files whose namespace shares the primary database.
        requires_foreground_publication: ?*const fn (*anyopaque) bool = null,
        /// The host guarantees that rename_absolute is an atomic replacement
        /// when source and destination are siblings on the same storage.
        rename_is_atomic: bool = false,
        /// Logical storage paths share the process host namespace and may be
        /// captured and atomically published as a complete directory
        /// generation. This is intentionally distinct from path locking:
        /// locking alone does not prove that a host-directory rename publishes
        /// the bytes addressed through this storage implementation.
        supports_host_path_generation_publication: bool = false,
        supports_native_path_locks: bool = false,
        /// The provider retains WAL contents in files outside the process
        /// heap. Unknown and in-memory providers keep the full host charge.
        file_backed_wal: bool = false,
        // False on failure only when the provider proves that no bytes were
        // appended. Providers without this capability are treated as uncertain.
        append_file_absolute_checked: ?*const fn (*anyopaque, []const u8, []const u8, bool, *bool) anyerror!void = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn privateScratchDirectory(self: Storage, fallback: []const u8) ?[]const u8 {
        // A failed owner dispatch cannot grant the caller's host path.
        if (self.vtable.private_scratch_directory) |directory|
            return BoundaryAbi.call("private_scratch_directory", self.boundary_dispatch, directory, .{self.ptr}) catch null;
        return if (self.vtable.allow_scratch_fallback) fallback else null;
    }

    pub fn nativeCheckpointReferenceAlloc(self: Storage, a: Allocator) !?[]u8 {
        const reference = self.vtable.native_checkpoint_reference_alloc orelse return null;
        return BoundaryAbi.call("native_checkpoint_reference_alloc", self.boundary_dispatch, reference, .{ self.ptr, a });
    }

    pub fn createDirPath(self: Storage, path: []const u8) !void {
        return BoundaryAbi.call("create_dir_path", self.boundary_dispatch, self.vtable.create_dir_path, .{ self.ptr, path });
    }

    /// Providers must explicitly support ownership. A borrowed fallback would
    /// turn delayed maintenance into a use-after-free during index shutdown.
    pub fn acquireLease(self: Storage) !Lease {
        const acquire = self.vtable.acquire_lease orelse return error.UnsupportedStorageLease;
        return BoundaryAbi.call("acquire_lease", self.boundary_dispatch, acquire, .{self.ptr});
    }

    pub fn readFileAlloc(self: Storage, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
        return BoundaryAbi.call("read_file_alloc", self.boundary_dispatch, self.vtable.read_file_alloc, .{ self.ptr, allocator, path, max_bytes });
    }

    pub fn readFileRangeAlloc(self: Storage, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        return BoundaryAbi.call("read_file_range_alloc", self.boundary_dispatch, self.vtable.read_file_range_alloc, .{ self.ptr, allocator, path, offset, len });
    }

    pub fn beginReadFileRangeAlloc(self: Storage, allocator: Allocator, path: []const u8, offset: u64, len: usize) !RangeReadFuture {
        if (self.vtable.begin_read_file_range_alloc) |begin_read_file_range_alloc| {
            return try BoundaryAbi.call("begin_read_file_range_alloc", self.boundary_dispatch, begin_read_file_range_alloc, .{ self.ptr, allocator, path, offset, len });
        }
        return try CompletedRangeReadFuture.create(self, allocator, path, offset, len);
    }

    pub fn beginReadFileRangeAllocWithRuntime(self: Storage, read_runtime: ?ReadRuntime, allocator: Allocator, path: []const u8, offset: u64, len: usize) !RangeReadFuture {
        if (self.vtable.begin_read_file_range_alloc_with_runtime) |begin_read_file_range_alloc_with_runtime| {
            return try BoundaryAbi.call("begin_read_file_range_alloc_with_runtime", self.boundary_dispatch, begin_read_file_range_alloc_with_runtime, .{ self.ptr, read_runtime, allocator, path, offset, len });
        }
        return try self.beginReadFileRangeAlloc(allocator, path, offset, len);
    }

    pub fn readFileRangeInto(self: Storage, allocator: Allocator, path: []const u8, offset: u64, out: []u8) !void {
        if (self.vtable.read_file_range_into) |read_file_range_into| {
            return BoundaryAbi.call("read_file_range_into", self.boundary_dispatch, read_file_range_into, .{ self.ptr, path, offset, out });
        }
        const loaded = try self.readFileRangeAlloc(allocator, path, offset, out.len);
        defer allocator.free(loaded);
        if (loaded.len != out.len) return error.EndOfStream;
        @memcpy(out, loaded);
    }

    pub fn readFileRangeAtMostInto(self: Storage, allocator: Allocator, path: []const u8, offset: u64, out: []u8) !usize {
        if (self.vtable.read_file_range_at_most_into) |read_file_range_at_most_into| {
            return try BoundaryAbi.call("read_file_range_at_most_into", self.boundary_dispatch, read_file_range_at_most_into, .{ self.ptr, path, offset, out });
        }
        const size = self.fileSize(path) catch |err| switch (err) {
            error.FileNotFound => return 0,
            else => return err,
        };
        if (offset >= size) return 0;
        const len: usize = @intCast(@min(size - offset, out.len));
        try self.readFileRangeInto(allocator, path, offset, out[0..len]);
        return len;
    }

    /// Optional immutable, lifetime-pinned random access. Unsupported backends
    /// must not emulate this by resolving the current pathname on each read.
    /// The storage owner must outlive the returned source. Each source pins
    /// one immutable artifact version until close. Native positional-read
    /// optimizations may re-resolve a path only after verifying inode identity;
    /// replacement or unlink must fall back to the pinned mapping.
    pub fn mapImmutableArtifact(self: Storage, allocator: Allocator, path: []const u8) !@import("../../segment_source.zig").MappedArtifact {
        const map = self.vtable.map_immutable_artifact orelse return error.MappedArtifactUnsupported;
        return BoundaryAbi.call("map_immutable_artifact", self.boundary_dispatch, map, .{ self.ptr, allocator, path });
    }

    pub fn mapDirectImmutableArtifact(self: Storage, allocator: Allocator, path: []const u8) !@import("../../segment_source.zig").MappedArtifact {
        if (!self.vtable.direct_immutable_mapping) return error.MappedArtifactUnsupported;
        return self.mapImmutableArtifact(allocator, path);
    }

    pub fn mapFreshImmutableArtifact(self: Storage, allocator: Allocator, path: []const u8, cache_policy: FreshMappingCachePolicy) !@import("../../segment_source.zig").MappedArtifact {
        const map = self.vtable.map_fresh_immutable_artifact orelse return error.MappedArtifactUnsupported;
        return BoundaryAbi.call("map_fresh_immutable_artifact", self.boundary_dispatch, map, .{ self.ptr, allocator, path, cache_policy });
    }

    /// Validate the immutable artifact against its publication descriptor.
    /// A cached inode can be stale after a replacement through another view.
    /// Retry the current pathname once, without converting operational errors
    /// into a buffered read. Validation callbacks only examine the bytes.
    pub fn mapValidatedImmutableArtifact(
        self: Storage,
        allocator: Allocator,
        path: []const u8,
        direct_only: bool,
        descriptor: anytype,
        comptime Reader: type,
        comptime validate: anytype,
    ) !?struct { artifact: @import("../../segment_source.zig").MappedArtifact, reader: Reader } {
        const can_refresh = self.vtable.map_fresh_immutable_artifact != null;
        var fresh = false;
        while (true) : (fresh = true) {
            var artifact = (if (fresh)
                self.mapFreshImmutableArtifact(allocator, path, .evict_cached)
            else if (direct_only)
                self.mapDirectImmutableArtifact(allocator, path)
            else
                self.mapImmutableArtifact(allocator, path)) catch |err| switch (err) {
                error.MappedArtifactUnsupported, error.MappedArtifactUnavailable => return null,
                error.EmptySegment => if (!fresh and can_refresh) continue else return err,
                else => return err,
            };
            const reader = validate(artifact.bytes, descriptor) catch |err| {
                artifact.deinit();
                if (!fresh and can_refresh) continue;
                return err;
            };
            return .{ .artifact = artifact, .reader = reader };
        }
    }

    pub fn supportsProtectedRuns(self: Storage, read_only: bool) bool {
        return (self.vtable.direct_immutable_mapping and self.vtable.map_fresh_immutable_artifact != null) or
            (read_only and self.vtable.authenticated_immutable_ranges and self.vtable.open_leased_immutable_source != null);
    }

    pub fn openLeasedImmutableSource(self: Storage, allocator: Allocator, path: []const u8) !@import("../../segment_source.zig").Source {
        const open = self.vtable.open_leased_immutable_source orelse return error.ImmutableReadSourceUnsupported;
        return BoundaryAbi.call("open_leased_immutable_source", self.boundary_dispatch, open, .{ self.ptr, allocator, path });
    }

    pub fn openImmutableSource(self: Storage, allocator: Allocator, path: []const u8) !@import("../../segment_source.zig").Source {
        const open = self.vtable.open_immutable_source orelse return error.ImmutableReadSourceUnsupported;
        return BoundaryAbi.call("open_immutable_source", self.boundary_dispatch, open, .{ self.ptr, allocator, path });
    }

    pub fn fileSize(self: Storage, path: []const u8) !u64 {
        return BoundaryAbi.call("file_size", self.boundary_dispatch, self.vtable.file_size, .{ self.ptr, path });
    }

    pub fn readFileTrailerAlloc(self: Storage, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
        if (self.vtable.read_file_trailer_alloc) |read_file_trailer_alloc| {
            var trailer = try BoundaryAbi.call("read_file_trailer_alloc", self.boundary_dispatch, read_file_trailer_alloc, .{ self.ptr, allocator, path, len });
            errdefer trailer.deinit(allocator);
            if (trailer.bytes.len != len or trailer.file_size < len)
                return error.EndOfStream;
            return trailer;
        }

        const size = try self.fileSize(path);
        if (size < len) return error.EndOfStream;
        return .{
            .bytes = try self.readFileRangeAlloc(allocator, path, size - len, len),
            .file_size = size,
        };
    }

    pub fn writeFileAbsolute(self: Storage, path: []const u8, contents: []const u8) !void {
        return BoundaryAbi.call("write_file_absolute", self.boundary_dispatch, self.vtable.write_file_absolute, .{ self.ptr, path, contents });
    }

    pub fn appendFileAbsolute(self: Storage, allocator: Allocator, path: []const u8, contents: []const u8, sync: bool) !void {
        return self.appendFileAbsoluteChecked(allocator, path, contents, sync, null);
    }

    pub fn appendFileAbsoluteChecked(self: Storage, allocator: Allocator, path: []const u8, contents: []const u8, sync: bool, may_have_appended: ?*bool) !void {
        if (may_have_appended) |outcome| {
            outcome.* = true;
            if (self.vtable.append_file_absolute_checked) |append_checked| {
                return BoundaryAbi.call("append_file_absolute_checked", self.boundary_dispatch, append_checked, .{ self.ptr, path, contents, sync, outcome });
            }
        }
        if (self.vtable.append_file_absolute) |append_file_absolute| {
            return BoundaryAbi.call("append_file_absolute", self.boundary_dispatch, append_file_absolute, .{ self.ptr, path, contents, sync });
        }

        const existing = self.readFileAlloc(allocator, path, std.math.maxInt(usize)) catch |err| switch (err) {
            error.FileNotFound => {
                try self.writeFileAbsolute(path, contents);
                if (sync) try self.syncFileContentsAbsolute(path);
                return;
            },
            else => return err,
        };
        defer allocator.free(existing);

        const joined = try allocator.alloc(u8, existing.len + contents.len);
        defer allocator.free(joined);
        @memcpy(joined[0..existing.len], existing);
        @memcpy(joined[existing.len..], contents);
        try self.writeFileAbsolute(path, joined);
        if (sync) try self.syncFileContentsAbsolute(path);
    }

    pub fn beginAtomicWrite(self: Storage, allocator: Allocator, path: []const u8) !AtomicWriteSink {
        if (self.vtable.begin_atomic_write) |begin_atomic_write| {
            return try BoundaryAbi.call("begin_atomic_write", self.boundary_dispatch, begin_atomic_write, .{ self.ptr, allocator, path });
        }
        if (self.vtable.sync_contents_absolute == null or
            self.vtable.sync_parent_absolute == null or
            !self.vtable.rename_is_atomic)
        {
            return error.DurableAtomicWriteUnsupported;
        }
        return try BufferedAtomicWriteSink.create(allocator, self, path);
    }

    pub fn beginColdSequentialRead(self: Storage, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        if (self.vtable.begin_cold_sequential_read) |begin_cold_sequential_read| {
            return try BoundaryAbi.call("begin_cold_sequential_read", self.boundary_dispatch, begin_cold_sequential_read, .{ self.ptr, allocator, path });
        }
        return try GenericColdSequentialReader.create(allocator, self, path);
    }

    /// Opens a maintenance-private descriptor for sparse immutable reads.
    /// Native implementations bypass completed pages without leaking their
    /// cache policy into the foreground descriptor cache.
    pub fn beginColdRandomRead(self: Storage, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        if (self.vtable.begin_cold_random_read) |begin_cold_random_read| {
            return try BoundaryAbi.call("begin_cold_random_read", self.boundary_dispatch, begin_cold_random_read, .{ self.ptr, allocator, path });
        }
        return try GenericColdSequentialReader.create(allocator, self, path);
    }

    /// All-or-nothing private-reader admission. Never waits for descriptors:
    /// callers may already own a checkpoint output and must not hold that
    /// resource while waiting for another builder's partial input set.
    /// Null means use the existing generation's positional read path.
    pub fn tryBeginColdRandomReads(self: Storage, allocator: Allocator, paths: []const []const u8) !?[]ColdSequentialReader {
        const begin = self.vtable.try_begin_cold_random_reads orelse return null;
        return try BoundaryAbi.call("try_begin_cold_random_reads", self.boundary_dispatch, begin, .{ self.ptr, allocator, paths });
    }

    /// Acquires a descriptor/handle bound to the currently opened file, not a
    /// path which may later be atomically replaced. Generation capture uses
    /// this stronger contract so materialization can safely outlive mutation
    /// admission and CURRENT rotation.
    pub fn beginStableSequentialRead(self: Storage, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        const begin = self.vtable.begin_cold_sequential_read orelse
            return error.StableFileLeaseUnsupported;
        return try BoundaryAbi.call("begin_cold_sequential_read", self.boundary_dispatch, begin, .{ self.ptr, allocator, path });
    }

    pub fn beginSequentialRead(self: Storage, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        return try GenericColdSequentialReader.create(allocator, self, path);
    }

    pub fn openPinnedWindowedFile(self: Storage, allocator: Allocator, path: []const u8) !?PinnedWindowedFile {
        const open = self.vtable.open_pinned_windowed_file orelse return null;
        return try BoundaryAbi.call("open_pinned_windowed_file", self.boundary_dispatch, open, .{ self.ptr, allocator, path });
    }

    /// A cursor over an immutable path pinned by the caller's run snapshot.
    /// Private cold descriptors live only for one read window, never across
    /// admission for another input or the output writer. Unlike a stable file
    /// lease, this must not be used for replaceable WAL or CURRENT paths.
    pub fn beginWindowedColdRead(self: Storage, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        if (try self.openPinnedWindowedFile(allocator, path)) |file| return file.reader;
        return try GenericColdSequentialReader.createWithPolicy(allocator, self, path, self.coldSequentialReaderCapacity() != 0);
    }

    /// Maximum private maintenance descriptors that can coexist while
    /// retaining one slot for the output writer and the persistent reserve.
    /// Compatibility readers use normal range I/O and consume no such leases.
    pub fn coldSequentialReaderCapacity(self: Storage) usize {
        if (self.vtable.cold_sequential_reader_capacity) |capacity| return capacity(self.ptr);
        return std.math.maxInt(usize);
    }

    pub fn syncFileContentsAbsolute(self: Storage, path: []const u8) !void {
        if (self.vtable.sync_contents_absolute) |sync_contents_absolute| {
            return try BoundaryAbi.call("sync_contents_absolute", self.boundary_dispatch, sync_contents_absolute, .{ self.ptr, path });
        }
        return error.DurableFileSyncUnsupported;
    }

    /// Persists creation or removal of `path` without resyncing its contents.
    pub fn syncParentAbsolute(self: Storage, path: []const u8) !void {
        if (self.vtable.sync_parent_absolute) |sync_parent_absolute| {
            return try BoundaryAbi.call("sync_parent_absolute", self.boundary_dispatch, sync_parent_absolute, .{ self.ptr, path });
        }
        return error.DurableDirectorySyncUnsupported;
    }

    pub fn renameAbsolute(self: Storage, old_path: []const u8, new_path: []const u8) !void {
        return BoundaryAbi.call("rename_absolute", self.boundary_dispatch, self.vtable.rename_absolute, .{ self.ptr, old_path, new_path });
    }

    pub fn deleteFileAbsolute(self: Storage, path: []const u8) !void {
        return BoundaryAbi.call("delete_file_absolute", self.boundary_dispatch, self.vtable.delete_file_absolute, .{ self.ptr, path });
    }

    pub fn deleteTree(self: Storage, path: []const u8) !void {
        return BoundaryAbi.call("delete_tree", self.boundary_dispatch, self.vtable.delete_tree, .{ self.ptr, path });
    }

    /// Returns owned basenames for regular files immediately below `path`.
    /// Native generation stores use this to reconcile immutable files against
    /// their authoritative CURRENT record after crashes and failed unlinks.
    pub fn listFileNamesAlloc(self: Storage, allocator: Allocator, path: []const u8) ![][]u8 {
        const list = self.vtable.list_file_names_alloc orelse return error.DirectoryListingUnsupported;
        return try BoundaryAbi.call("list_file_names_alloc", self.boundary_dispatch, list, .{ self.ptr, allocator, path });
    }

    pub fn listDirectoryNamesAlloc(self: Storage, allocator: Allocator, path: []const u8) ![][]u8 {
        const list = self.vtable.list_directory_names_alloc orelse return error.DirectoryListingUnsupported;
        return BoundaryAbi.call("list_directory_names_alloc", self.boundary_dispatch, list, .{ self.ptr, allocator, path }) catch |err| switch (err) {
            error.FileNotFound => allocator.alloc([]u8, 0),
            else => return err,
        };
    }

    /// Logical file bytes in a generation. Released descriptors/snapshots from
    /// each listing keep recursive traversal from retaining backend resources.
    pub fn treeBytes(self: Storage, allocator: Allocator, path: []const u8) anyerror!u64 {
        const files = self.listFileNamesAlloc(allocator, path) catch |err| switch (err) {
            error.FileNotFound => return 0,
            else => return err,
        };
        defer freeFileNames(allocator, files);
        var total: u64 = 0;
        for (files) |name| {
            const child = try std.fs.path.join(allocator, &.{ path, name });
            defer allocator.free(child);
            total +|= self.fileSize(child) catch |err| switch (err) {
                error.FileNotFound => 0, // Concurrent reclamation.
                else => return err,
            };
        }
        const directories = try self.listDirectoryNamesAlloc(allocator, path);
        defer freeFileNames(allocator, directories);
        for (directories) |name| {
            const child = try std.fs.path.join(allocator, &.{ path, name });
            defer allocator.free(child);
            total +|= try self.treeBytes(allocator, child);
        }
        return total;
    }

    pub fn freeFileNames(allocator: Allocator, names: [][]u8) void {
        for (names) |name| allocator.free(name);
        allocator.free(names);
    }

    pub fn nowNs(self: Storage) u64 {
        return self.vtable.now_ns(self.ptr);
    }

    pub fn requiresForegroundPublication(self: Storage) bool {
        const requires = self.vtable.requires_foreground_publication orelse return false;
        return requires(self.ptr);
    }

    pub fn rootIdentityAlloc(self: Storage, allocator: Allocator, root_dir: []const u8) ![]u8 {
        if (self.vtable.root_identity_alloc) |root_identity_alloc| {
            return try BoundaryAbi.call("root_identity_alloc", self.boundary_dispatch, root_identity_alloc, .{ self.ptr, allocator, root_dir });
        }
        return try std.fmt.allocPrint(allocator, "storage:{x}:{x}:{s}", .{
            @intFromPtr(self.ptr),
            @intFromPtr(self.vtable),
            root_dir,
        });
    }

    pub fn supportsNativePathLocks(self: Storage) bool {
        return self.vtable.supports_native_path_locks;
    }

    /// Best effort for an already published WAL only. Never create, resize,
    /// truncate or replace a file. Only the owner of this native vtable may
    /// touch the descriptor and its admission permits directly.
    pub fn reserveWalExtent(self: Storage, path: []const u8, bytes: u64) bool {
        if (comptime builtin.os.tag != .linux) return false;
        if (self.vtable != &ThreadedNativeStorage.threaded_only_vtable or bytes == 0 or bytes > @import("../wal_io_policy.zig").max_extent) return false;
        const state: *NativeStorageState = @ptrCast(@alignCast(self.ptr));
        var permit = (state.tryAcquireFdPermits(1) catch return false) orelse return false;
        defer permit.release();
        const opts = std.Io.Dir.OpenFileOptions{ .mode = .write_only, .follow_symlinks = false };
        const file = (if (std.fs.path.isAbsolute(path))
            std.Io.Dir.openFileAbsolute(permit.io, path, opts)
        else
            std.Io.Dir.cwd().openFile(permit.io, path, opts)) catch return false;
        defer file.close(permit.io);
        // FALLOC_FL_KEEP_SIZE leaves EOF and the committed prefix untouched
        // even when a foreground append races the allocation.
        return std.os.linux.fallocate(file.handle, 1, 0, @intCast(bytes)) == 0;
    }

    pub fn supportsHostPathGenerationPublication(self: Storage) bool {
        return self.vtable.supports_host_path_generation_publication;
    }
};

const GenericColdSequentialReader = struct {
    allocator: Allocator,
    storage: Storage,
    path: []u8,
    cold_windows: bool = false,

    const vtable: ColdSequentialReader.VTable = .{
        .read_range_alloc = readRangeAlloc,
        .read_range_into = readRangeInto,
        .read_ranges_into = readRangesInto,
        .release_scratch = releaseScratch,
        .deinit = deinitErased,
    };

    fn create(allocator: Allocator, storage: Storage, path: []const u8) !ColdSequentialReader {
        return createWithPolicy(allocator, storage, path, false);
    }

    fn createWithPolicy(allocator: Allocator, storage: Storage, path: []const u8, cold_windows: bool) !ColdSequentialReader {
        const self = try allocator.create(GenericColdSequentialReader);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .storage = storage,
            .path = try allocator.dupe(u8, path),
            .cold_windows = cold_windows,
        };
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn readRangeAlloc(ptr: *anyopaque, allocator: Allocator, offset: u64, len: usize) ![]u8 {
        const self: *GenericColdSequentialReader = @ptrCast(@alignCast(ptr));
        if (self.cold_windows) {
            var window = try self.storage.beginColdSequentialRead(self.allocator, self.path);
            defer window.deinit();
            return try window.readRangeAlloc(allocator, offset, len);
        }
        return try self.storage.readFileRangeAlloc(allocator, self.path, offset, len);
    }

    fn readRangeInto(ptr: *anyopaque, offset: u64, out: []u8) !void {
        const self: *GenericColdSequentialReader = @ptrCast(@alignCast(ptr));
        if (self.cold_windows) {
            var window = try self.storage.beginColdSequentialRead(self.allocator, self.path);
            defer window.deinit();
            return try window.readRangeInto(offset, out);
        }
        return try self.storage.readFileRangeInto(self.allocator, self.path, offset, out);
    }

    fn readRangesInto(ptr: *anyopaque, ranges: []const ColdReadRange) !ColdReadStats {
        const self: *GenericColdSequentialReader = @ptrCast(@alignCast(ptr));
        if (self.cold_windows and ranges.len != 0) {
            var window = try self.storage.beginColdSequentialRead(self.allocator, self.path);
            defer window.deinit();
            return try window.readRangesInto(ranges);
        }
        var stats: ColdReadStats = .{};
        for (ranges) |range| {
            try readRangeInto(ptr, range.offset, range.destination);
            stats.logical_bytes +|= range.destination.len;
            stats.physical_bytes +|= range.destination.len;
            stats.physical_reads +|= @intFromBool(range.destination.len != 0);
        }
        return stats;
    }

    fn releaseScratch(_: *anyopaque) void {}

    fn deinitErased(ptr: *anyopaque) void {
        const self: *GenericColdSequentialReader = @ptrCast(@alignCast(ptr));
        const allocator = self.allocator;
        allocator.free(self.path);
        allocator.destroy(self);
    }
};

pub fn createDirPathPortable(io: anytype, path: []const u8) !void {
    return fs_paths.createDirPathPortable(io, path);
}

/// Borrowed `std.Io` storage adapter. This keeps durable LSM operations on the
/// caller's I/O implementation, including deterministic VOPR filesystems,
/// instead of silently creating a native threaded storage lane.
pub const IoStorage = struct {
    receiver: @import("antfly_runtime_abi").io_abi.Receiver,

    pub fn init(io: std.Io) IoStorage {
        return .{ .receiver = @import("antfly_runtime_abi").io_abi.Borrow.init(&io).receive() catch unreachable };
    }

    pub fn storage(self: *IoStorage) Storage {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Storage.VTable = .{
        .allow_scratch_fallback = true,
        .checkpoint_lifetime = .caller_bound,
        .create_dir_path = createDirPath,
        .read_file_alloc = readFileAlloc,
        .read_file_range_alloc = readFileRangeAlloc,
        .read_file_range_into = readFileRangeInto,
        .read_file_range_at_most_into = readFileRangeAtMostInto,
        .file_size = fileSize,
        .read_file_trailer_alloc = readFileTrailerAlloc,
        .write_file_absolute = writeFileAbsolute,
        .append_file_absolute = appendFileAbsolute,
        .sync_contents_absolute = syncContentsAbsolute,
        .sync_parent_absolute = syncParentAbsolute,
        .rename_absolute = renameAbsolute,
        .delete_file_absolute = deleteFileAbsolute,
        .delete_tree = deleteTree,
        .list_file_names_alloc = listFileNamesAlloc,
        .list_directory_names_alloc = listDirectoryNamesAlloc,
        .now_ns = nowNs,
        .root_identity_alloc = rootIdentityAlloc,
        .rename_is_atomic = true,
        .supports_native_path_locks = false,
    };

    fn context(ptr: *anyopaque) *IoStorage {
        return @ptrCast(@alignCast(ptr));
    }

    fn createDirPath(ptr: *anyopaque, path: []const u8) !void {
        try fs_paths.createDirPathPortable(context(ptr).receiver.io(), path);
    }

    fn readFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
        return try std.Io.Dir.cwd().readFileAlloc(context(ptr).receiver.io(), path, allocator, .limited(max_bytes));
    }

    fn readFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        return try readFileRangeWithIo(context(ptr).receiver.io(), allocator, path, offset, len);
    }

    fn readFileRangeInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        try readFileRangeWithIoInto(context(ptr).receiver.io(), path, offset, out);
    }

    fn readFileRangeAtMostInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !usize {
        return try readFileRangeWithIoAtMostInto(context(ptr).receiver.io(), path, offset, out);
    }

    fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
        return try fileSizeWithIo(context(ptr).receiver.io(), path);
    }

    fn readFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
        return try readFileTrailerWithIo(context(ptr).receiver.io(), allocator, path, len);
    }

    fn writeFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
        try std.Io.Dir.cwd().writeFile(context(ptr).receiver.io(), .{ .sub_path = path, .data = contents });
    }

    fn appendFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool) !void {
        const io = context(ptr).receiver.io();
        var file = try fs_paths.createFilePortable(io, path, .{ .read = true, .truncate = false });
        defer file.close(io);
        const offset = try file.length(io);
        try file.writePositionalAll(io, contents, offset);
        if (sync) try @import("../db/write_stall_trace.zig").syncAppend(file, io);
    }

    fn syncContentsAbsolute(ptr: *anyopaque, path: []const u8) !void {
        try syncFileContentsPathWithIo(context(ptr).receiver.io(), path);
    }

    fn syncParentAbsolute(ptr: *anyopaque, path: []const u8) !void {
        try syncParentPathWithIo(context(ptr).receiver.io(), path);
    }

    fn renameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
        try std.Io.Dir.rename(std.Io.Dir.cwd(), old_path, std.Io.Dir.cwd(), new_path, context(ptr).receiver.io());
    }

    fn deleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
        try deleteFilePathWithIo(context(ptr).receiver.io(), path);
    }

    fn deleteTree(ptr: *anyopaque, path: []const u8) !void {
        try std.Io.Dir.cwd().deleteTree(context(ptr).receiver.io(), path);
    }

    fn listFileNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
        return listFileNamesWithIo(allocator, context(ptr).receiver.io(), path);
    }

    fn listDirectoryNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
        return listNamesWithIo(allocator, context(ptr).receiver.io(), path, .directory);
    }

    fn nowNs(ptr: *anyopaque) u64 {
        const value = std.Io.Clock.awake.now(context(ptr).receiver.io()).toNanoseconds();
        return if (value <= 0) 0 else @intCast(@min(value, std.math.maxInt(u64)));
    }

    fn rootIdentityAlloc(ptr: *anyopaque, allocator: Allocator, root_dir: []const u8) ![]u8 {
        return try std.fmt.allocPrint(allocator, "std-io:{x}:{s}", .{ @intFromPtr(context(ptr)), root_dir });
    }
};

/// Thin wrapper for host-provided storage callbacks.
/// Intended for embedders that want durable LSM semantics without native fs access,
/// such as wasm or foreign host runtimes. Durable writers require either a
/// host-provided atomic writer or an explicitly atomic rename plus separate
/// file-content and parent-namespace sync callbacks. A host with one combined
/// durability barrier may install it in both callback slots.
pub const HostStorage = struct {
    ptr: *anyopaque,
    vtable: *const Storage.VTable,

    pub fn init(ptr: *anyopaque, vtable: *const Storage.VTable) HostStorage {
        return .{
            .ptr = ptr,
            .vtable = vtable,
        };
    }

    pub fn storage(self: HostStorage) Storage {
        return .{
            .ptr = self.ptr,
            .vtable = self.vtable,
        };
    }
};

const BufferedAtomicWriteSink = struct {
    allocator: Allocator,
    storage: Storage,
    final_path: []u8,
    tmp_path: []u8,
    out: std.ArrayListUnmanaged(u8) = .empty,

    fn create(allocator: Allocator, storage: Storage, path: []const u8) !AtomicWriteSink {
        const self = try allocator.create(BufferedAtomicWriteSink);
        errdefer allocator.destroy(self);

        const final_path = try allocator.dupe(u8, path);
        errdefer allocator.free(final_path);

        const tmp_path = try tempSiblingPath(allocator, path);
        errdefer allocator.free(tmp_path);

        self.* = .{
            .allocator = allocator,
            .storage = storage,
            .final_path = final_path,
            .tmp_path = tmp_path,
        };
        return .{
            .ptr = self,
            .vtable = &buffered_atomic_write_sink_vtable,
        };
    }

    fn deinit(self: *BufferedAtomicWriteSink) void {
        self.out.deinit(self.allocator);
        self.allocator.free(self.final_path);
        self.allocator.free(self.tmp_path);
        self.allocator.destroy(self);
    }

    fn len(ptr: *anyopaque) usize {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        return self.out.items.len;
    }

    fn appendSlice(ptr: *anyopaque, bytes: []const u8) !void {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        try byte_copy.appendSlicePossiblyAliased(&self.out, self.allocator, bytes);
    }

    fn writeAt(ptr: *anyopaque, offset: usize, bytes: []const u8) !void {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (offset > self.out.items.len or bytes.len > self.out.items.len - offset) return error.InvalidAtomicWriteOffset;
        byte_copy.copyPossiblyAliased(self.out.items[offset..][0..bytes.len], bytes);
    }

    fn crc32Prefix(ptr: *anyopaque, len_prefix: usize) !u32 {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (len_prefix > self.out.items.len) return error.InvalidAtomicWriteOffset;
        return Crc32.hash(self.out.items[0..len_prefix]);
    }

    fn crc32Range(ptr: *anyopaque, offset: usize, range_len: usize) !u32 {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (offset > self.out.items.len or range_len > self.out.items.len - offset) return error.InvalidAtomicWriteOffset;
        return Crc32.hash(self.out.items[offset..][0..range_len]);
    }

    fn finish(ptr: *anyopaque) !void {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        defer self.deinit();

        self.storage.writeFileAbsolute(self.tmp_path, self.out.items) catch |err| {
            self.storage.deleteFileAbsolute(self.tmp_path) catch {};
            return err;
        };
        self.storage.syncFileContentsAbsolute(self.tmp_path) catch |err| {
            self.storage.deleteFileAbsolute(self.tmp_path) catch {};
            return err;
        };
        self.storage.renameAbsolute(self.tmp_path, self.final_path) catch |err| {
            self.storage.deleteFileAbsolute(self.tmp_path) catch {};
            return err;
        };
        try self.storage.syncParentAbsolute(self.final_path);
    }

    fn abort(ptr: *anyopaque) void {
        const self: *BufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        self.storage.deleteFileAbsolute(self.tmp_path) catch {};
        self.deinit();
    }
};

const buffered_atomic_write_sink_vtable: AtomicWriteSink.VTable = .{
    .len = BufferedAtomicWriteSink.len,
    .append_slice = BufferedAtomicWriteSink.appendSlice,
    .write_at = BufferedAtomicWriteSink.writeAt,
    .crc32_prefix = BufferedAtomicWriteSink.crc32Prefix,
    .crc32_range = BufferedAtomicWriteSink.crc32Range,
    .finish = BufferedAtomicWriteSink.finish,
    .abort = BufferedAtomicWriteSink.abort,
};

const FdCache = if (!supports_posix_fd_cache)
    struct {
        admission_epoch: std.atomic.Value(u32) = .init(0),

        pub fn init(_: Allocator, _: usize) FdCache {
            return .{};
        }

        pub fn deinit(_: *FdCache) void {}

        pub fn snapshotStats(_: *const FdCache) NativeStorageStats {
            return .{};
        }

        pub fn readRangeAlloc(_: *FdCache, _: u64, _: Allocator, _: []const u8, _: u64, _: usize) ![]u8 {
            return error.UnsupportedNativeStorageRuntime;
        }

        pub fn fileSize(_: *FdCache, _: u64, _: []const u8) !u64 {
            return error.UnsupportedNativeStorageRuntime;
        }

        pub fn readTrailerAlloc(_: *FdCache, _: u64, _: Allocator, _: []const u8, _: usize) !FileTrailer {
            return error.UnsupportedNativeStorageRuntime;
        }

        pub fn invalidatePath(_: *FdCache, _: u64, _: []const u8) void {}
        pub fn invalidateTree(_: *FdCache, _: u64, _: []const u8) void {}
        pub fn invalidateRename(_: *FdCache, _: u64, _: []const u8, _: []const u8) void {}
        pub fn invalidateNamespace(_: *FdCache, _: u64) void {}
        fn nextNamespace(_: *FdCache) u64 {
            return 0;
        }
        pub fn reserveDescriptors(_: *FdCache, _: std.Io, _: usize) !void {}
        pub fn tryReserveDescriptors(_: *FdCache, _: std.Io, _: usize) bool {
            return false;
        }
        pub fn releaseDescriptors(_: *FdCache, _: std.Io, _: usize) void {}
        pub fn reservePersistentDescriptors(_: *FdCache, _: std.Io, _: usize) !void {}
        pub fn releasePersistentDescriptors(_: *FdCache, _: std.Io, _: usize) void {}
        pub fn signalAdmissionChanged(_: *FdCache, _: std.Io) void {}
        pub fn admissionEpoch(_: *const FdCache) u32 {
            return 0;
        }
    }
else
    struct {
        const BucketMap = std.AutoHashMapUnmanaged(u64, std.ArrayListUnmanaged(*Entry));

        const Entry = struct {
            namespace: u64,
            path_hash: u64,
            path: [:0]u8,
            fd: std.posix.fd_t,
            identity: NativeFileIdentity,
            ref_count: usize = 0,
            last_access: u64 = 0,
            invalidated: bool = false,
            lru_prev: ?*Entry = null,
            lru_next: ?*Entry = null,

            fn deinit(self: *Entry, allocator: Allocator) void {
                closeFd(self.fd);
                allocator.free(self.path);
                self.* = undefined;
            }
        };

        const Shard = struct {
            mutex: std.atomic.Mutex = .unlocked,
            entries: BucketMap = .empty,
            lru_head: ?*Entry = null,
            lru_tail: ?*Entry = null,
            // Incremented before every mutation fence affecting this shard.
            // Cache misses open outside the shard lock, then compare the
            // observed epoch before insertion so an invalidate/rename cannot
            // be lost in that window.
            invalidation_epoch: u64 = 0,
        };

        const AdmissionWaiter = struct {
            previous: ?*AdmissionWaiter = null,
            next: ?*AdmissionWaiter = null,
            count: usize,
        };

        allocator: Allocator,
        shards: []Shard,
        capacity: usize,
        persistent_reserve: usize,
        persistent_open_headroom: usize,
        mapping_headroom: usize,
        mapping_mutex: std.Io.Mutex = .init,
        mapping_descriptor_active: std.atomic.Value(bool) = .init(false),
        admitted_descriptors: std.atomic.Value(usize) = .init(0),
        persistent_descriptors: std.atomic.Value(usize) = .init(0),
        cache_entry_count: std.atomic.Value(usize) = .init(0),
        admission_waiters: std.atomic.Value(usize) = .init(0),
        admission_waits: CounterU64 = .init(0),
        persistent_admission_failures: CounterU64 = .init(0),
        admission_epoch: std.atomic.Value(u32) = .init(0),
        admission_mutex: std.Io.Mutex = .init,
        admission_changed: std.Io.Condition = .init,
        admission_head: ?*AdmissionWaiter = null,
        admission_tail: ?*AdmissionWaiter = null,
        next_namespace: CounterU64 = .init(1),
        access_clock: CounterU64 = .init(0),
        evict_cursor: std.atomic.Value(usize) = .init(0),
        evict_mutex: std.atomic.Mutex = .unlocked,

        fn init(allocator: Allocator, capacity: usize) FdCache {
            const shards = allocator.alloc(Shard, fd_cache_shard_count) catch @panic("OOM");
            @memset(shards, .{});
            return .{
                .allocator = allocator,
                .shards = shards,
                .capacity = @max(@as(usize, 1), capacity),
                // Keep a small slice unavailable to transient leases so a
                // backend can still acquire its lifetime lock files under
                // read/write pressure. Small test and emergency limits retain
                // their full capacity.
                .persistent_reserve = if (capacity < 4) 0 else @min(@as(usize, 64), @max(@as(usize, 2), capacity / 8)),
                // Creating one lifetime lock can transiently require both the
                // newly-created descriptor and the final reopened descriptor.
                .persistent_open_headroom = if (capacity < 4) 0 else 2,
                // One short-lived mapping descriptor shares the process
                // budget without displacing a positional reader. Preserve
                // multi-descriptor admission at tiny emergency limits.
                .mapping_headroom = if (capacity < 8) 0 else 1,
            };
        }

        fn deinit(self: *FdCache) void {
            for (self.shards) |*shard| {
                var current = shard.lru_head;
                while (current) |entry| {
                    const next = entry.lru_next;
                    entry.deinit(self.allocator);
                    self.allocator.destroy(entry);
                    current = next;
                }

                var it = shard.entries.iterator();
                while (it.next()) |bucket| {
                    bucket.value_ptr.deinit(self.allocator);
                }
                shard.entries.deinit(self.allocator);
            }
            self.allocator.free(self.shards);
            self.* = undefined;
        }

        fn snapshotStats(self: *const FdCache) NativeStorageStats {
            return .{
                .fd_cache_entries = self.cache_entry_count.load(.monotonic),
                .fd_admitted_descriptors = self.admitted_descriptors.load(.monotonic) +
                    @intFromBool(self.mapping_descriptor_active.load(.monotonic)),
                .fd_persistent_descriptors = self.persistent_descriptors.load(.monotonic),
                .fd_admission_capacity = self.capacity,
                .fd_persistent_reserve = self.persistent_reserve,
                .fd_mapping_reserve = self.mapping_headroom,
                .fd_admission_waiters = self.admission_waiters.load(.monotonic),
                .fd_admission_waits = self.admission_waits.load(.monotonic),
                .fd_persistent_admission_failures = self.persistent_admission_failures.load(.monotonic),
            };
        }

        fn readRangeAlloc(self: *FdCache, namespace: u64, io: std.Io, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
            const entry = try self.retain(namespace, io, path);
            defer self.release(io, entry);

            const out = try allocator.alloc(u8, len);
            errdefer allocator.free(out);
            try readAllAtOffset(entry.fd, out, offset);
            return out;
        }

        fn readRangeInto(self: *FdCache, namespace: u64, io: std.Io, path: []const u8, offset: u64, out: []u8) !void {
            const entry = try self.retain(namespace, io, path);
            defer self.release(io, entry);
            try readAllAtOffset(entry.fd, out, offset);
        }

        fn readRangeAtMostInto(self: *FdCache, namespace: u64, io: std.Io, path: []const u8, offset: u64, out: []u8) !usize {
            const entry = try self.retain(namespace, io, path);
            defer self.release(io, entry);
            return try readAtMostAtOffset(entry.fd, out, offset);
        }

        fn fileSize(self: *FdCache, namespace: u64, io: std.Io, path: []const u8) !u64 {
            const entry = try self.retain(namespace, io, path);
            defer self.release(io, entry);
            return try fileSizeFromFd(entry.fd);
        }

        fn readTrailerAlloc(self: *FdCache, namespace: u64, io: std.Io, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
            const entry = try self.retain(namespace, io, path);
            defer self.release(io, entry);

            const size = try fileSizeFromFd(entry.fd);
            if (size < len) return error.EndOfStream;

            const out = try allocator.alloc(u8, len);
            errdefer allocator.free(out);
            try readAllAtOffset(entry.fd, out, size - len);
            return .{ .bytes = out, .file_size = size };
        }

        fn invalidatePath(self: *FdCache, namespace: u64, path: []const u8) void {
            const path_hash = namespacedPathHash(namespace, path);
            const shard = self.shardForHash(path_hash);
            const locked = lockAtomic(&shard.mutex);
            defer if (locked) shard.mutex.unlock();

            shard.invalidation_epoch +%= 1;

            var matched_any = false;
            if (shard.entries.getPtr(path_hash)) |bucket| {
                for (bucket.items) |entry| {
                    if (entry.namespace != namespace or !std.mem.eql(u8, entry.path, path)) continue;
                    entry.invalidated = true;
                    matched_any = true;
                }
            }

            if (!matched_any) return;

            while (self.findInvalidatedEntryLocked(shard, namespace, path_hash, path)) |entry| {
                if (entry.ref_count != 0) break;
                self.removeEntryLocked(shard, entry);
            }
        }

        fn invalidateTree(self: *FdCache, namespace: u64, path: []const u8) void {
            for (self.shards) |*shard| {
                const locked = lockAtomic(&shard.mutex);
                shard.invalidation_epoch +%= 1;

                var current = shard.lru_head;
                while (current) |entry| {
                    const next = entry.lru_next;
                    if (entry.namespace == namespace and pathContains(path, entry.path)) {
                        entry.invalidated = true;
                        if (entry.ref_count == 0) self.removeEntryLocked(shard, entry);
                    }
                    current = next;
                }
                if (locked) shard.mutex.unlock();
            }
        }

        fn invalidateRename(self: *FdCache, namespace: u64, old_path: []const u8, new_path: []const u8) void {
            self.invalidatePath(namespace, old_path);
            self.invalidatePath(namespace, new_path);
        }

        fn invalidateNamespace(self: *FdCache, namespace: u64) void {
            for (self.shards) |*shard| {
                const locked = lockAtomic(&shard.mutex);
                shard.invalidation_epoch +%= 1;
                var current = shard.lru_head;
                while (current) |entry| {
                    const next = entry.lru_next;
                    if (entry.namespace == namespace) {
                        entry.invalidated = true;
                        if (entry.ref_count == 0) self.removeEntryLocked(shard, entry);
                    }
                    current = next;
                }
                if (locked) shard.mutex.unlock();
            }
        }

        fn retain(self: *FdCache, namespace: u64, io: std.Io, path: []const u8) !*Entry {
            return self.retainWithAdmission(namespace, io, path, true);
        }

        fn tryRetain(self: *FdCache, namespace: u64, io: std.Io, path: []const u8) !?*Entry {
            return self.retainWithAdmission(namespace, io, path, false) catch |err| switch (err) {
                error.DescriptorAdmissionUnavailable => null,
                else => return err,
            };
        }

        fn retainCached(self: *FdCache, shard: *Shard, namespace: u64, path_hash: u64, path: []const u8, epoch: ?*u64) ?*Entry {
            const locked = lockAtomic(&shard.mutex);
            defer if (locked) shard.mutex.unlock();
            if (epoch) |out| out.* = shard.invalidation_epoch;
            const entry = self.findEntryLocked(shard, namespace, path_hash, path) orelse return null;
            entry.ref_count += 1;
            entry.last_access = self.nextAccessLocked();
            self.touchEntryLocked(shard, entry);
            return entry;
        }

        fn mappingEpoch(shard: *Shard) u64 {
            const locked = lockAtomic(&shard.mutex);
            defer if (locked) shard.mutex.unlock();
            return shard.invalidation_epoch;
        }

        fn mappingEpochMatches(shard: *Shard, epoch: u64) bool {
            const locked = lockAtomic(&shard.mutex);
            defer if (locked) shard.mutex.unlock();
            return shard.invalidation_epoch == epoch;
        }

        fn retainWithAdmission(self: *FdCache, namespace: u64, io: std.Io, path: []const u8, wait: bool) !*Entry {
            const path_hash = namespacedPathHash(namespace, path);
            const shard = self.shardForHash(path_hash);
            // Cache hits already own a stable filename and descriptor. Avoid
            // allocating a transient pathname (mmap/munmap in the process-wide
            // page-allocated pool) on every point read. Misses still allocate
            // outside the mutex and recheck both the entry and mutation epoch.
            if (self.retainCached(shard, namespace, path_hash, path, null)) |entry| return entry;
            const owned_path = try self.allocator.dupeSentinel(u8, path, 0);
            var owned_path_active = true;
            errdefer if (owned_path_active) self.allocator.free(owned_path);

            while (true) {
                var observed_invalidation_epoch: u64 = 0;
                const locked = lockAtomic(&shard.mutex);
                if (self.findEntryLocked(shard, namespace, path_hash, path)) |existing| {
                    existing.ref_count += 1;
                    existing.last_access = self.nextAccessLocked();
                    self.touchEntryLocked(shard, existing);
                    if (locked) shard.mutex.unlock();
                    self.allocator.free(owned_path);
                    owned_path_active = false;
                    return existing;
                }
                observed_invalidation_epoch = shard.invalidation_epoch;
                if (locked) shard.mutex.unlock();

                if (wait) {
                    try self.reserveDescriptors(io, 1);
                } else if (!self.tryReserveDescriptors(io, 1)) return error.DescriptorAdmissionUnavailable;
                var descriptor_reserved = true;
                errdefer if (descriptor_reserved) self.releaseDescriptors(io, 1);

                const fd = try std.posix.openatZ(std.posix.AT.FDCWD, owned_path, .{
                    .ACCMODE = .RDONLY,
                    .CLOEXEC = true,
                }, 0);
                var fd_open = true;
                errdefer if (fd_open) closeFd(fd);

                if (builtin.is_test and test_fd_cache_pause_after_open.load(.acquire)) {
                    test_fd_cache_open_paused.store(true, .release);
                    while (!test_fd_cache_release_after_open.load(.acquire)) {
                        io.sleep(.fromMilliseconds(1), .awake) catch {};
                    }
                }

                const entry = try self.allocator.create(Entry);
                var entry_active = true;
                errdefer if (entry_active) self.allocator.destroy(entry);
                entry.* = .{
                    .namespace = namespace,
                    .path_hash = path_hash,
                    .path = owned_path,
                    .fd = fd,
                    .identity = try nativeFileIdentity(fd),
                    .ref_count = 1,
                    .last_access = self.nextAccessLocked(),
                };

                const insertion_locked = lockAtomic(&shard.mutex);
                errdefer if (insertion_locked) shard.mutex.unlock();

                if (self.findEntryLocked(shard, namespace, path_hash, owned_path)) |existing| {
                    existing.ref_count += 1;
                    existing.last_access = self.nextAccessLocked();
                    self.touchEntryLocked(shard, existing);
                    if (insertion_locked) shard.mutex.unlock();
                    closeFd(fd);
                    fd_open = false;
                    self.allocator.destroy(entry);
                    entry_active = false;
                    self.allocator.free(owned_path);
                    owned_path_active = false;
                    descriptor_reserved = false;
                    self.releaseDescriptors(io, 1);
                    return existing;
                }

                if (shard.invalidation_epoch != observed_invalidation_epoch) {
                    if (insertion_locked) shard.mutex.unlock();
                    closeFd(fd);
                    fd_open = false;
                    self.allocator.destroy(entry);
                    entry_active = false;
                    descriptor_reserved = false;
                    self.releaseDescriptors(io, 1);
                    continue;
                }

                const bucket = try shard.entries.getOrPut(self.allocator, path_hash);
                if (!bucket.found_existing) bucket.value_ptr.* = .empty;
                try bucket.value_ptr.append(self.allocator, entry);
                self.linkEntryLocked(shard, entry);
                _ = self.cache_entry_count.fetchAdd(1, .monotonic);
                if (insertion_locked) shard.mutex.unlock();

                entry_active = false;
                fd_open = false;
                owned_path_active = false;
                descriptor_reserved = false;
                return entry;
            }
        }

        fn release(self: *FdCache, io: std.Io, entry: *Entry) void {
            const shard = self.shardForHash(entry.path_hash);
            const locked = lockAtomic(&shard.mutex);
            var removed = false;

            std.debug.assert(entry.ref_count > 0);
            entry.ref_count -= 1;
            entry.last_access = self.nextAccessLocked();
            self.touchEntryLocked(shard, entry);
            if (entry.ref_count == 0 and entry.invalidated) {
                self.removeEntryLocked(shard, entry);
                removed = true;
                if (locked) shard.mutex.unlock();
                self.signalAdmissionChanged(io);
                return;
            }
            if (entry.ref_count == 0 and self.admission_waiters.load(.acquire) > 0) {
                self.removeEntryLocked(shard, entry);
                removed = true;
            }
            if (locked) shard.mutex.unlock();
            if (removed) self.signalAdmissionChanged(io);
        }

        fn ordinaryCapacity(self: *const FdCache) usize {
            return self.capacity - self.mapping_headroom;
        }

        fn reserveMappingDescriptor(self: *FdCache, io: std.Io) !void {
            if (self.mapping_headroom == 0) return self.reserveDescriptors(io, 1);
            try self.mapping_mutex.lock(io);
            self.mapping_descriptor_active.store(true, .monotonic);
        }

        fn releaseMappingDescriptor(self: *FdCache, io: std.Io) void {
            if (self.mapping_headroom == 0) return self.releaseDescriptors(io, 1);
            self.mapping_descriptor_active.store(false, .monotonic);
            self.mapping_mutex.unlock(io);
        }

        fn tryReserveDescriptors(self: *FdCache, io: std.Io, count: usize) bool {
            if (count == 0) return true;
            if (count > self.ordinaryCapacity() - self.persistent_reserve) return false;
            self.admission_mutex.lockUncancelable(io);
            defer self.admission_mutex.unlock(io);
            // Do not bypass a queued operation or retain a partial reservation.
            if (self.admission_head != null or !self.makeCapacityAvailable(count)) return false;
            _ = self.admitted_descriptors.fetchAdd(count, .acq_rel);
            return true;
        }

        fn reserveDescriptors(self: *FdCache, io: std.Io, count: usize) !void {
            if (count == 0) return;
            if (count > self.ordinaryCapacity() - self.persistent_reserve) return error.DescriptorAdmissionCapacityTooSmall;
            self.admission_mutex.lockUncancelable(io);
            defer self.admission_mutex.unlock(io);

            if (self.admission_head == null and self.makeCapacityAvailable(count)) {
                _ = self.admitted_descriptors.fetchAdd(count, .acq_rel);
                return;
            }
            if (self.admission_head == null and self.persistentDescriptorsPreventTransientProgress(count)) {
                _ = self.persistent_admission_failures.fetchAdd(1, .monotonic);
                return error.PersistentDescriptorAdmissionExhausted;
            }

            var waiter = AdmissionWaiter{ .count = count };
            self.enqueueAdmissionWaiter(&waiter);
            _ = self.admission_waiters.fetchAdd(1, .acq_rel);
            _ = self.admission_waits.fetchAdd(1, .monotonic);
            errdefer {
                self.removeAdmissionWaiter(&waiter);
                _ = self.admission_waiters.fetchSub(1, .acq_rel);
                self.admission_changed.broadcast(io);
            }
            while (true) {
                if (self.admission_head == &waiter and self.makeCapacityAvailable(count)) {
                    self.removeAdmissionWaiter(&waiter);
                    _ = self.admission_waiters.fetchSub(1, .acq_rel);
                    _ = self.admitted_descriptors.fetchAdd(count, .acq_rel);
                    self.admission_changed.broadcast(io);
                    return;
                }
                // A transient holder can eventually release and wake us. A
                // pool occupied only by lifetime descriptors cannot make
                // progress until a backend is closed, and the caller may own
                // the cache-open lock required to choose that victim. Surface
                // the persistent-pressure error instead of sleeping forever.
                if (self.admission_head == &waiter and self.persistentDescriptorsPreventTransientProgress(count)) {
                    _ = self.persistent_admission_failures.fetchAdd(1, .monotonic);
                    return error.PersistentDescriptorAdmissionExhausted;
                }
                try self.admission_changed.wait(io, &self.admission_mutex);
            }
        }

        fn persistentDescriptorsPreventTransientProgress(self: *FdCache, count: usize) bool {
            const persistent = self.persistent_descriptors.load(.acquire);
            const admitted = self.admitted_descriptors.load(.acquire);
            if (admitted != persistent) return false;

            const unused_reserve = self.persistent_reserve -| persistent;
            const remaining_capacity = self.ordinaryCapacity() -| persistent;
            const open_headroom = if (remaining_capacity >= self.persistent_open_headroom)
                self.persistent_open_headroom
            else
                0;
            const transient_capacity = self.ordinaryCapacity() - @max(unused_reserve, open_headroom);
            return count > transient_capacity -| admitted;
        }

        fn makeCapacityAvailable(self: *FdCache, count: usize) bool {
            // The reserve is startup headroom, not a permanent tax. Once
            // lifetime locks consume it, transient leases may use the freed
            // portion while retaining the two-descriptor peak needed by the
            // next create/openat. Without this dynamic accounting, enough
            // open backends can make transient admission wait forever even
            // though the aggregate pool still has unused descriptors.
            const persistent = self.persistent_descriptors.load(.acquire);
            const unused_reserve = self.persistent_reserve -| persistent;
            const remaining_capacity = self.ordinaryCapacity() -| persistent;
            const open_headroom = if (remaining_capacity >= self.persistent_open_headroom)
                self.persistent_open_headroom
            else
                0;
            const held_headroom = @max(unused_reserve, open_headroom);
            const transient_capacity = self.ordinaryCapacity() - held_headroom;
            if (count > transient_capacity) return false;
            const available_at = transient_capacity - count;
            while (self.admitted_descriptors.load(.acquire) > available_at and self.evictOne()) {}
            return self.admitted_descriptors.load(.acquire) <= available_at;
        }

        /// Admit a descriptor that remains open for a backend lifetime. This
        /// path is deliberately non-blocking: if retained descriptors truly
        /// fill the process storage budget, waiting cannot guarantee progress.
        /// Callers receive an actionable resource error instead of deadlocking
        /// table startup, restore, or shutdown coordination.
        fn reservePersistentDescriptors(self: *FdCache, io: std.Io, count: usize) !void {
            if (count == 0) return;
            if (count > self.ordinaryCapacity()) return error.DescriptorAdmissionCapacityTooSmall;

            self.admission_mutex.lockUncancelable(io);
            defer self.admission_mutex.unlock(io);
            const available_at = self.ordinaryCapacity() - count;
            while (self.admitted_descriptors.load(.acquire) > available_at and self.evictOne()) {}
            if (self.admitted_descriptors.load(.acquire) > available_at) {
                _ = self.persistent_admission_failures.fetchAdd(1, .monotonic);
                return error.PersistentDescriptorAdmissionExhausted;
            }
            _ = self.admitted_descriptors.fetchAdd(count, .acq_rel);
            _ = self.persistent_descriptors.fetchAdd(count, .acq_rel);
        }

        fn enqueueAdmissionWaiter(self: *FdCache, waiter: *AdmissionWaiter) void {
            waiter.previous = self.admission_tail;
            waiter.next = null;
            if (self.admission_tail) |tail| tail.next = waiter else self.admission_head = waiter;
            self.admission_tail = waiter;
        }

        fn removeAdmissionWaiter(self: *FdCache, waiter: *AdmissionWaiter) void {
            if (waiter.previous) |previous| previous.next = waiter.next else self.admission_head = waiter.next;
            if (waiter.next) |next| next.previous = waiter.previous else self.admission_tail = waiter.previous;
            waiter.previous = null;
            waiter.next = null;
        }

        fn releaseDescriptors(self: *FdCache, io: std.Io, count: usize) void {
            if (count == 0) return;
            const previous = self.admitted_descriptors.fetchSub(count, .acq_rel);
            std.debug.assert(previous >= count);
            _ = self.admission_epoch.fetchAdd(1, .release);
            self.signalAdmissionChanged(io);
        }

        fn releasePersistentDescriptors(self: *FdCache, io: std.Io, count: usize) void {
            if (count == 0) return;
            const previous_persistent = self.persistent_descriptors.fetchSub(count, .acq_rel);
            std.debug.assert(previous_persistent >= count);
            self.releaseDescriptors(io, count);
        }

        fn signalAdmissionChanged(self: *FdCache, io: std.Io) void {
            std.Io.futexWake(io, u32, &self.admission_epoch.raw, std.math.maxInt(u32));
            // The registering waiter always performs a final capacity/eviction
            // check, so skipping the uncontended mutex on the hot release path
            // cannot lose progress.
            if (self.admission_waiters.load(.acquire) == 0) return;
            self.admission_mutex.lockUncancelable(io);
            // Requests have different weights. The FIFO head is the only
            // request allowed to claim newly available capacity.
            self.admission_changed.broadcast(io);
            self.admission_mutex.unlock(io);
        }

        fn admissionEpoch(self: *const FdCache) u32 {
            return self.admission_epoch.load(.acquire);
        }

        fn evictOne(self: *FdCache) bool {
            const start = self.evict_cursor.fetchAdd(1, .monotonic);
            for (0..self.shards.len) |offset| {
                const shard = &self.shards[(start + offset) % self.shards.len];
                const locked = lockAtomic(&shard.mutex);

                var current = shard.lru_head;
                while (current) |entry| {
                    if (entry.ref_count == 0) {
                        self.removeEntryLocked(shard, entry);
                        if (locked) shard.mutex.unlock();
                        return true;
                    }
                    current = entry.lru_next;
                }
                if (locked) shard.mutex.unlock();
            }
            return false;
        }

        fn findEntryLocked(self: *FdCache, shard: *Shard, namespace: u64, path_hash: u64, path: []const u8) ?*Entry {
            _ = self;
            const bucket = shard.entries.getPtr(path_hash) orelse return null;
            var i = bucket.items.len;
            while (i > 0) {
                i -= 1;
                const entry = bucket.items[i];
                if (!entry.invalidated and entry.namespace == namespace and std.mem.eql(u8, entry.path, path)) return entry;
            }
            return null;
        }

        fn findInvalidatedEntryLocked(self: *FdCache, shard: *Shard, namespace: u64, path_hash: u64, path: []const u8) ?*Entry {
            _ = self;
            const bucket = shard.entries.getPtr(path_hash) orelse return null;
            var i = bucket.items.len;
            while (i > 0) {
                i -= 1;
                const entry = bucket.items[i];
                if (entry.invalidated and entry.namespace == namespace and std.mem.eql(u8, entry.path, path)) return entry;
            }
            return null;
        }

        fn removeEntryLocked(self: *FdCache, shard: *Shard, entry: *Entry) void {
            const bucket = shard.entries.getPtr(entry.path_hash) orelse unreachable;
            for (bucket.items, 0..) |bucket_entry, i| {
                if (bucket_entry != entry) continue;
                _ = bucket.orderedRemove(i);
                if (bucket.items.len == 0) {
                    var removed = shard.entries.fetchRemove(entry.path_hash) orelse unreachable;
                    removed.value.deinit(self.allocator);
                }
                self.unlinkEntryLocked(shard, entry);
                std.debug.assert(entry.ref_count == 0);
                // The OS descriptor remains charged until close completes.
                entry.deinit(self.allocator);
                self.allocator.destroy(entry);
                _ = self.cache_entry_count.fetchSub(1, .monotonic);
                _ = self.admitted_descriptors.fetchSub(1, .release);
                _ = self.admission_epoch.fetchAdd(1, .release);
                return;
            }
            unreachable;
        }

        fn shardForHash(self: *FdCache, path_hash: u64) *Shard {
            return &self.shards[@intCast(path_hash % self.shards.len)];
        }

        fn linkEntryLocked(self: *FdCache, shard: *Shard, entry: *Entry) void {
            _ = self;
            entry.lru_prev = shard.lru_tail;
            entry.lru_next = null;
            if (entry.lru_prev) |prev| {
                prev.lru_next = entry;
            } else {
                shard.lru_head = entry;
            }
            shard.lru_tail = entry;
        }

        fn unlinkEntryLocked(self: *FdCache, shard: *Shard, entry: *Entry) void {
            _ = self;
            if (entry.lru_prev) |prev| {
                prev.lru_next = entry.lru_next;
            } else {
                shard.lru_head = entry.lru_next;
            }
            if (entry.lru_next) |next| {
                next.lru_prev = entry.lru_prev;
            } else {
                shard.lru_tail = entry.lru_prev;
            }
            entry.lru_prev = null;
            entry.lru_next = null;
        }

        fn touchEntryLocked(self: *FdCache, shard: *Shard, entry: *Entry) void {
            if (shard.lru_tail == entry) return;
            self.unlinkEntryLocked(shard, entry);
            self.linkEntryLocked(shard, entry);
        }

        fn nextNamespace(self: *FdCache) u64 {
            return self.next_namespace.fetchAdd(1, .monotonic);
        }

        fn nextAccessLocked(self: *FdCache) u64 {
            return self.access_clock.fetchAdd(1, .monotonic) + 1;
        }
    };

var process_native_storage_pool_mutex: std.atomic.Mutex = .unlocked;
var process_native_fd_cache: ?*FdCache = null;
const shared_fd_cache_supported = supports_posix_fd_cache and
    (builtin.os.tag == .linux or platform.filesystem.capacity_supported);
const NativeFdCacheRecord = extern struct { layout: u64, cache: *anyopaque };
const NativeFdCacheCandidate = struct { record: NativeFdCacheRecord, cache: FdCache };

extern fn antfly_platform_native_fd_cache_v2(
    layout: u64,
    init: *const fn (u64) callconv(.c) *NativeFdCacheRecord,
    discard: *const fn (*NativeFdCacheRecord) callconv(.c) void,
) ?*anyopaque;

fn fdCacheLayoutMix(hash: u64, value: u64) u64 {
    return (hash ^ value) *% 1099511628211;
}

fn fdCacheTypeLayout(comptime T: type, seed: u64) u64 {
    var hash = fdCacheLayoutMix(seed, @sizeOf(T));
    hash = fdCacheLayoutMix(hash, @alignOf(T));
    if (@typeInfo(T) == .@"struct") {
        const fields = @typeInfo(T).@"struct";
        inline for (fields.field_names, fields.field_types, fields.field_attrs) |name, Field, attrs| {
            if (!attrs.@"comptime") {
                hash = fdCacheLayoutMix(hash, name.len);
                for (name) |byte| hash = fdCacheLayoutMix(hash, byte);
                hash = fdCacheLayoutMix(hash, @offsetOf(T, name));
                hash = fdCacheTypeLayout(Field, hash);
            }
        }
    }
    return hash;
}

fn fdCacheLayout() u64 {
    @setEvalBranchQuota(20_000);
    // Bump the seed when changing invariants that affect how independently
    // linked consumers operate on the shared state without changing offsets.
    var hash: u64 = 1;
    for (builtin.zig_version_string) |byte| hash = fdCacheLayoutMix(hash, byte);
    inline for (.{ FdCache, FdCache.Shard, FdCache.Entry, FdCache.AdmissionWaiter, Allocator.VTable, std.ArrayListUnmanaged(*FdCache.Entry) }) |T| {
        hash = fdCacheTypeLayout(T, hash);
    }
    return hash;
}

fn initProcessNativeFdCache(layout: u64) callconv(.c) *NativeFdCacheRecord {
    const candidate = std.heap.page_allocator.create(NativeFdCacheCandidate) catch @panic("OOM");
    candidate.record = .{ .layout = layout, .cache = &candidate.cache };
    candidate.cache = FdCache.init(std.heap.page_allocator, configuredNativeFdAdmissionCapacity());
    return &candidate.record;
}

fn discardProcessNativeFdCache(record: *NativeFdCacheRecord) callconv(.c) void {
    const candidate: *NativeFdCacheCandidate = @alignCast(@fieldParentPtr("record", record));
    candidate.cache.deinit();
    std.heap.page_allocator.destroy(candidate);
}

fn processNativeFdCache() *FdCache {
    // Each native archive has its own Zig globals. Resolve the shared cache
    // through the final link so readers and writers can evict one another's
    // idle entries and the metrics observe the same admission domain.
    if (comptime shared_fd_cache_supported) {
        const cache = antfly_platform_native_fd_cache_v2(comptime fdCacheLayout(), &initProcessNativeFdCache, &discardProcessNativeFdCache) orelse
            @panic("incompatible native descriptor cache layout across linked Antfly archives");
        return @ptrCast(@alignCast(cache));
    }

    const locked = lockAtomic(&process_native_storage_pool_mutex);
    defer if (locked) process_native_storage_pool_mutex.unlock();
    if (process_native_fd_cache) |cache| return cache;

    // The process admission domain intentionally lives for the process
    // lifetime. This prevents one BackendRuntime from invalidating permits or
    // cached descriptors still owned by another runtime during shutdown.
    const cache: *FdCache = @ptrCast(@alignCast(initProcessNativeFdCache(0).cache));
    process_native_fd_cache = cache;
    return cache;
}

/// Handle to the process-wide descriptor admission domain shared by every
/// BackendRuntime and all of their native stores. Cached LSM entries and
/// transient opens consume the same aggregate, RLIMIT-derived budget.
pub const NativeStoragePool = struct {
    fd_cache: *FdCache,
    owned_allocator: ?Allocator = null,

    pub fn init(_: Allocator) NativeStoragePool {
        return .{ .fd_cache = processNativeFdCache() };
    }

    pub fn initWithCapacityForTest(allocator: Allocator, capacity: usize) NativeStoragePool {
        const cache = allocator.create(FdCache) catch @panic("OOM");
        cache.* = FdCache.init(allocator, capacity);
        return .{ .fd_cache = cache, .owned_allocator = allocator };
    }

    pub fn deinit(self: *NativeStoragePool) void {
        if (self.owned_allocator) |allocator| {
            self.fd_cache.deinit();
            allocator.destroy(self.fd_cache);
        }
        self.* = undefined;
    }

    pub fn snapshotStats(self: *const NativeStoragePool) NativeStorageStats {
        return self.fd_cache.snapshotStats();
    }

    pub fn admissionEpoch(self: *const NativeStoragePool) u32 {
        return self.fd_cache.admissionEpoch();
    }

    pub fn waitForAdmissionChange(self: *const NativeStoragePool, io: std.Io, observed_epoch: u32) !void {
        if (self.admissionEpoch() != observed_epoch) return;
        try std.Io.futexWait(io, u32, &self.fd_cache.admission_epoch.raw, observed_epoch);
    }

    pub fn signalAdmissionChanged(self: *NativeStoragePool, io: std.Io) void {
        self.fd_cache.signalAdmissionChanged(io);
    }

    pub fn reserveDescriptorsForTest(self: *NativeStoragePool, io: std.Io, count: usize) !void {
        if (!builtin.is_test) unreachable;
        try self.fd_cache.reserveDescriptors(io, count);
    }

    pub fn releaseDescriptorsForTest(self: *NativeStoragePool, io: std.Io, count: usize) void {
        if (!builtin.is_test) unreachable;
        self.fd_cache.releaseDescriptors(io, count);
    }
};

const NativeStorageState = struct {
    // Storage values returned by NativeStorage.storage() borrow their owner and
    // must not outlive it. Operations which do outlive a call (range futures,
    // descriptor permits, and atomic writers) explicitly retain this state.
    // Reclaim it once the owner and all such operations release their refs.
    allocator: Allocator,
    refs: std.atomic.Value(usize) = .init(1),
    closing: std.atomic.Value(bool) = .init(false),
    threaded: std.Io.Threaded,
    fd_cache: *FdCache,
    cache_namespace: u64,

    fn create(allocator: Allocator, kind: RuntimeKind, pool: ?*NativeStoragePool) !*NativeStorageState {
        if (kind != .threaded) return error.UnsupportedEventedIoRuntime;
        const state = try allocator.create(NativeStorageState);
        errdefer allocator.destroy(state);
        state.* = undefined;
        state.allocator = allocator;
        state.refs = .init(1);
        state.closing = .init(false);
        // Native storage state may outlive its owning DB while range futures
        // drain. Prevent that retained runtime from growing without a bound.
        state.threaded = threaded_io_limits.initService(allocator);
        errdefer state.threaded.deinit();
        // NativeStorage.init is used by repository, recovery, and status
        // helpers as well as BackendRuntime-owned stores. All production
        // handles must join the same process admission domain; isolated caches
        // are available only through an explicit test pool.
        state.fd_cache = if (pool) |shared| shared.fd_cache else processNativeFdCache();
        state.cache_namespace = state.fd_cache.nextNamespace();
        return state;
    }

    fn fdCache(self: *NativeStorageState) *FdCache {
        return self.fd_cache;
    }

    fn fdCacheConst(self: *const NativeStorageState) *const FdCache {
        return self.fd_cache;
    }

    fn acquireFdPermit(self: *NativeStorageState) !NativeFdPermit {
        const retained = try self.retain();
        errdefer retained.release();
        const io = retained.threaded.io();
        const cache = retained.fdCache();
        try cache.reserveDescriptors(io, 1);
        return .{
            .state = retained,
            .cache = cache,
            .io = io,
            .count = 1,
        };
    }

    fn acquireFdPermits(self: *NativeStorageState, count: usize) !NativeFdPermit {
        const retained = try self.retain();
        errdefer retained.release();
        const io = retained.threaded.io();
        const cache = retained.fdCache();
        try cache.reserveDescriptors(io, count);
        return .{
            .state = retained,
            .cache = cache,
            .io = io,
            .count = count,
        };
    }

    fn tryAcquireFdPermits(self: *NativeStorageState, count: usize) !?NativeFdPermit {
        const retained = try self.retain();
        const io = retained.threaded.io();
        const cache = retained.fdCache();
        if (!cache.tryReserveDescriptors(io, count)) {
            retained.release();
            return null;
        }
        return .{ .state = retained, .cache = cache, .io = io, .count = count };
    }

    fn retain(self: *NativeStorageState) !*NativeStorageState {
        while (true) {
            const current = self.refs.load(.acquire);
            if (current == 0) return error.StorageClosed;
            if (self.refs.cmpxchgWeak(current, current + 1, .acq_rel, .acquire)) |_| {
                continue;
            }
            return self;
        }
    }

    fn acquireLease(self: *NativeStorageState) !*NativeStorageState {
        if (self.closing.load(.acquire)) return error.StorageClosed;
        const retained = try self.retain();
        if (self.closing.load(.acquire)) {
            retained.release();
            return error.StorageClosed;
        }
        return retained;
    }

    fn closeStorageRef(self: *NativeStorageState) void {
        self.closing.store(true, .release);
        self.release();
    }

    fn release(self: *NativeStorageState) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        // Cached descriptors are shared for aggregate eviction, but file
        // identity is scoped to this storage generation. Invalidate the
        // namespace before destroying the I/O runtime so a restore or reopen
        // at the same pathname can never observe the old inode.
        self.fd_cache.invalidateNamespace(self.cache_namespace);
        self.fd_cache.signalAdmissionChanged(self.threaded.io());
        self.threaded.deinit();
        const allocator = self.allocator;
        allocator.destroy(self);
    }

    /// Mutation paths call invalidation before and after the filesystem
    /// operation. The first pass retires cached entries; the second changes
    /// the epoch for a miss that opened the old inode inside the mutation
    /// window but had not inserted it yet.
    fn invalidatePath(self: *NativeStorageState, path: []const u8) void {
        self.fdCache().invalidatePath(self.cache_namespace, path);
        self.fdCache().signalAdmissionChanged(self.threaded.io());
    }

    fn invalidateRename(self: *NativeStorageState, old_path: []const u8, new_path: []const u8) void {
        self.fdCache().invalidateRename(self.cache_namespace, old_path, new_path);
        self.fdCache().signalAdmissionChanged(self.threaded.io());
    }

    fn invalidateTree(self: *NativeStorageState, path: []const u8) void {
        self.fdCache().invalidateTree(self.cache_namespace, path);
        self.fdCache().signalAdmissionChanged(self.threaded.io());
    }
};

/// Short-lived files created by non-NativeStorage providers still participate
/// in the process admission domain. Admission is nonblocking so an artifact
/// writer cannot deadlock while retaining its publication input/output lease.
pub const ProcessNativeFdPermit = struct {
    io: std.Io,
    cache: ?*FdCache = null,

    pub fn acquire(io: std.Io) !ProcessNativeFdPermit {
        if (comptime supports_posix_fd_cache) {
            const cache = processNativeFdCache();
            if (!cache.tryReserveDescriptors(io, 1)) return error.StorageDescriptorPressure;
            return .{ .io = io, .cache = cache };
        }
        return .{ .io = io };
    }

    pub fn release(self: *ProcessNativeFdPermit) void {
        const cache = self.cache orelse return;
        self.cache = null;
        cache.releaseDescriptors(self.io, 1);
    }
};

/// A permit from the runtime-wide storage descriptor budget. Cached LSM files
/// retain one for the cache entry lifetime; short-lived consumers such as
/// full-text segment mmap release theirs as soon as the source fd is closed.
pub const NativeFdPermit = struct {
    state: *NativeStorageState,
    cache: *FdCache,
    io: std.Io,
    count: usize,
    active: bool = true,

    pub fn release(self: *NativeFdPermit) void {
        if (!self.active) return;
        self.active = false;
        self.cache.releaseDescriptors(self.io, self.count);
        self.state.release();
    }

    fn take(self: *NativeFdPermit) NativeFdPermit {
        std.debug.assert(self.active);
        std.debug.assert(self.count == 1);
        const owned = self.*;
        self.active = false;
        return owned;
    }

    pub fn splitOne(self: *NativeFdPermit) !NativeFdPermit {
        if (!self.active or self.count <= 1) return error.InvalidNativeFdPermit;
        const retained = try self.state.retain();
        self.count -= 1;
        return .{
            .state = retained,
            .cache = self.cache,
            .io = self.io,
            .count = 1,
        };
    }
};

const NativeRangeReadFuture = if (!supports_native_storage or builtin.os.tag == .freestanding)
    struct {}
else
    struct {
        allocator: Allocator,
        state: *NativeStorageState,
        path: []u8,
        offset: u64,
        len: usize,
        io: std.Io,
        future: std.Io.Future(void) = undefined,
        bytes: ?[]u8 = null,
        err: ?anyerror = null,

        const vtable: RangeReadFuture.VTable = .{
            .wait = wait,
            .cancel = cancel,
        };

        fn create(read_runtime: ReadRuntime, state: *NativeStorageState, allocator: Allocator, path: []const u8, offset: u64, len: usize) !RangeReadFuture {
            const retained = try state.retain();
            errdefer retained.release();

            const self = try allocator.create(NativeRangeReadFuture);
            errdefer allocator.destroy(self);

            const path_copy = try allocator.dupe(u8, path);
            errdefer allocator.free(path_copy);

            self.* = .{
                .allocator = allocator,
                .state = retained,
                .path = path_copy,
                .offset = offset,
                .len = len,
                .io = read_runtime.io,
            };
            // Parallelism is optional for a range read. At the runtime's
            // worker limit, async runs on the caller instead of turning
            // temporary saturation into a failed query or indexing worker.
            self.future = read_runtime.io.async(run, .{self});
            return .{
                .ptr = self,
                .vtable = &vtable,
            };
        }

        fn run(self: *NativeRangeReadFuture) void {
            self.bytes = read(self) catch |err| {
                self.err = err;
                return;
            };
        }

        fn read(self: *NativeRangeReadFuture) ![]u8 {
            if (comptime supports_posix_fd_cache) {
                return try self.state.fdCache().readRangeAlloc(self.state.cache_namespace, self.io, self.allocator, self.path, self.offset, self.len);
            }
            return try readFileRangeWithIo(self.io, self.allocator, self.path, self.offset, self.len);
        }

        fn wait(ptr: *anyopaque) ![]u8 {
            const self: *NativeRangeReadFuture = @ptrCast(@alignCast(ptr));
            self.future.await(self.io);
            const allocator = self.allocator;
            defer {
                allocator.free(self.path);
                self.state.release();
                allocator.destroy(self);
            }
            if (self.err) |err| return err;
            const bytes = self.bytes orelse return error.CanceledRangeRead;
            self.bytes = null;
            return bytes;
        }

        fn cancel(ptr: *anyopaque) void {
            const self: *NativeRangeReadFuture = @ptrCast(@alignCast(ptr));
            self.future.cancel(self.io);
            const allocator = self.allocator;
            if (self.bytes) |bytes| allocator.free(bytes);
            allocator.free(self.path);
            self.state.release();
            allocator.destroy(self);
        }
    };

// Named platform branches are part of the checked private native contract.
pub const NativeStorage = if (!supports_native_storage) UnsupportedNativeStorage else if (supports_evented_runtime) EventedNativeStorage else ThreadedNativeStorage;
const UnsupportedNativeStorage = struct {
    pub const Lease = struct {
        pub fn deinit(_: *Lease) void {}
        pub fn storage(_: *Lease) Storage {
            @panic("native storage is unavailable on this target");
        }
    };

    pub fn init(_: Allocator, _: RuntimeKind) !NativeStorage {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn initWithPool(_: Allocator, _: RuntimeKind, _: ?*NativeStoragePool) !NativeStorage {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn deinit(_: *NativeStorage) void {}

    pub fn snapshotStats(_: *const NativeStorage) NativeStorageStats {
        return .{};
    }

    pub fn acquireFdPermit(_: *NativeStorage) !NativeFdPermit {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn acquireFdPermits(_: *NativeStorage, _: usize) !NativeFdPermit {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn acquireLease(_: *NativeStorage) !Lease {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn beginAtomicWriteWithPermit(_: *NativeStorage, _: Allocator, _: []const u8, _: *NativeFdPermit) !AtomicWriteSink {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn validateFdPermit(_: *NativeStorage, _: *const NativeFdPermit) !void {
        return error.UnsupportedNativeStorageRuntime;
    }

    pub fn storage(_: *NativeStorage) Storage {
        @panic("native storage is unavailable on this target");
    }
};
const EventedNativeStorage = struct {
    runtime: union(RuntimeKind) {
        threaded: std.Io.Threaded,
        evented: std.Io.Evented,
    },
    state: *NativeStorageState,

    const native_vtable: Storage.VTable = .{
        .allow_scratch_fallback = true,
        .create_dir_path = createDirPath,
        .read_file_alloc = readFileAlloc,
        .read_file_range_alloc = readFileRangeAlloc,
        .begin_read_file_range_alloc_with_runtime = beginReadFileRangeAllocWithRuntime,
        .read_file_range_into = readFileRangeInto,
        .read_file_range_at_most_into = readFileRangeAtMostInto,
        .file_size = fileSize,
        .read_file_trailer_alloc = readFileTrailerAlloc,
        .write_file_absolute = writeFileAbsolute,
        .append_file_absolute = appendFileAbsolute,
        .begin_atomic_write = beginAtomicWrite,
        .begin_cold_sequential_read = beginColdSequentialRead,
        .begin_cold_random_read = beginColdRandomRead,
        .try_begin_cold_random_reads = tryBeginNativeColdRandomReads,
        .cold_sequential_reader_capacity = coldSequentialReaderCapacity,
        .sync_contents_absolute = syncFileContentsAbsolute,
        .sync_parent_absolute = syncParentAbsolute,
        .rename_absolute = renameAbsolute,
        .delete_file_absolute = deleteFileAbsolute,
        .delete_tree = deleteTree,
        .list_file_names_alloc = listFileNamesAlloc,
        .list_directory_names_alloc = listDirectoryNamesAlloc,
        .now_ns = nowNs,
        .root_identity_alloc = nativeRootIdentityAlloc,
        .rename_is_atomic = true,
        .supports_host_path_generation_publication = true,
        .supports_native_path_locks = true,
        .file_backed_wal = true,
    };

    pub fn init(allocator: Allocator, kind: RuntimeKind) !NativeStorage {
        return try initWithPool(allocator, kind, null);
    }

    pub fn initWithPool(allocator: Allocator, kind: RuntimeKind, pool: ?*NativeStoragePool) !NativeStorage {
        var runtime = switch (kind) {
            .threaded => .{ .threaded = threaded_io_limits.initService(allocator) },
            .evented => blk2: {
                var evented: std.Io.Evented = undefined;
                try std.Io.Evented.init(&evented, allocator, .{});
                break :blk2 .{ .evented = evented };
            },
        };
        errdefer switch (runtime) {
            .threaded => |*threaded| threaded.deinit(),
            .evented => |*evented| std.Io.Evented.deinit(evented),
        };
        return .{
            .runtime = runtime,
            .state = try NativeStorageState.create(allocator, kind, pool),
        };
    }

    pub fn deinit(self: *NativeStorage) void {
        self.state.closeStorageRef();
        switch (self.runtime) {
            .threaded => |*threaded| threaded.deinit(),
            .evented => |*evented| std.Io.Evented.deinit(evented),
        }
        self.* = undefined;
    }

    pub fn snapshotStats(self: *const NativeStorage) NativeStorageStats {
        return self.state.fdCacheConst().snapshotStats();
    }

    pub fn acquireFdPermit(self: *NativeStorage) !NativeFdPermit {
        return try self.state.acquireFdPermit();
    }

    pub fn storage(self: *NativeStorage) Storage {
        return .{
            .ptr = self,
            .vtable = &native_vtable,
        };
    }

    fn createDirPath(ptr: *anyopaque, path: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        switch (self.runtime) {
            .threaded => |*threaded| try createDirPathPortable(threaded.io(), path),
            .evented => |*evented| try createDirPathPortable(evented.io(), path),
        }
    }

    fn readFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return switch (self.runtime) {
            .threaded => |*threaded| try std.Io.Dir.cwd().readFileAlloc(threaded.io(), path, allocator, .limited(max_bytes)),
            .evented => |*evented| try std.Io.Dir.cwd().readFileAlloc(evented.io(), path, allocator, .limited(max_bytes)),
        };
    }

    fn readFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        if (comptime supports_posix_fd_cache) {
            const state = try self.state.retain();
            defer state.release();
            return try state.fdCache().readRangeAlloc(state.cache_namespace, state.threaded.io(), allocator, path, offset, len);
        }
        return switch (self.runtime) {
            .threaded => |*threaded| try readFileRangeWithIo(threaded.io(), allocator, path, offset, len),
            .evented => |*evented| try readFileRangeWithIo(evented.io(), allocator, path, offset, len),
        };
    }

    fn beginReadFileRangeAllocWithRuntime(ptr: *anyopaque, read_runtime: ?ReadRuntime, allocator: Allocator, path: []const u8, offset: u64, len: usize) !RangeReadFuture {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        const runtime = read_runtime orelse {
            const sync_storage: Storage = .{ .ptr = ptr, .vtable = &native_vtable };
            return try CompletedRangeReadFuture.create(sync_storage, allocator, path, offset, len);
        };
        return try NativeRangeReadFuture.create(runtime, self.state, allocator, path, offset, len);
    }

    fn readFileRangeInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        if (comptime supports_posix_fd_cache) {
            const state = try self.state.retain();
            defer state.release();
            return try state.fdCache().readRangeInto(state.cache_namespace, state.threaded.io(), path, offset, out);
        }
        return switch (self.runtime) {
            .threaded => |*threaded| try readFileRangeWithIoInto(threaded.io(), path, offset, out),
            .evented => |*evented| try readFileRangeWithIoInto(evented.io(), path, offset, out),
        };
    }

    fn readFileRangeAtMostInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !usize {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        if (comptime supports_posix_fd_cache) {
            const state = try self.state.retain();
            defer state.release();
            return try state.fdCache().readRangeAtMostInto(state.cache_namespace, state.threaded.io(), path, offset, out);
        }
        return switch (self.runtime) {
            .threaded => |*threaded| try readFileRangeWithIoAtMostInto(threaded.io(), path, offset, out),
            .evented => |*evented| try readFileRangeWithIoAtMostInto(evented.io(), path, offset, out),
        };
    }

    fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        if (comptime supports_posix_fd_cache) {
            const state = try self.state.retain();
            defer state.release();
            return try state.fdCache().fileSize(state.cache_namespace, state.threaded.io(), path);
        }
        return switch (self.runtime) {
            .threaded => |*threaded| try fileSizeWithIo(threaded.io(), path),
            .evented => |*evented| try fileSizeWithIo(evented.io(), path),
        };
    }

    fn readFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        if (comptime supports_posix_fd_cache) {
            const state = try self.state.retain();
            defer state.release();
            return try state.fdCache().readTrailerAlloc(state.cache_namespace, state.threaded.io(), allocator, path, len);
        }
        return switch (self.runtime) {
            .threaded => |*threaded| try readFileTrailerWithIo(threaded.io(), allocator, path, len),
            .evented => |*evented| try readFileTrailerWithIo(evented.io(), allocator, path, len),
        };
    }

    fn writeFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        self.state.invalidatePath(path);
        defer self.state.invalidatePath(path);
        switch (self.runtime) {
            .threaded => |*threaded| try writeFileAbsoluteWithIo(threaded.io(), path, contents),
            .evented => |*evented| try writeFileAbsoluteWithIo(evented.io(), path, contents),
        }
    }

    fn appendFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        self.state.invalidatePath(path);
        defer self.state.invalidatePath(path);
        switch (self.runtime) {
            .threaded => |*threaded| try appendFileAbsoluteWithIo(threaded.io(), path, contents, sync, null),
            .evented => |*evented| try appendFileAbsoluteWithIo(evented.io(), path, contents, sync, null),
        }
    }

    fn beginAtomicWrite(ptr: *anyopaque, allocator: Allocator, path: []const u8) !AtomicWriteSink {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return try NativeAtomicWriteSink.create(allocator, path, self.state);
    }

    fn beginColdSequentialRead(ptr: *anyopaque, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return try NativeColdSequentialReader.create(allocator, path, self.state, .sequential);
    }

    fn beginColdRandomRead(ptr: *anyopaque, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return try NativeColdSequentialReader.create(allocator, path, self.state, .random);
    }

    fn coldSequentialReaderCapacity(ptr: *anyopaque) usize {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return nativeColdSequentialReaderCapacity(self.state);
    }

    fn syncFileContentsAbsolute(ptr: *anyopaque, path: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        switch (self.runtime) {
            .threaded => |*threaded| try syncFileContentsPathWithIo(threaded.io(), path),
            .evented => |*evented| try syncFileContentsPathWithIo(evented.io(), path),
        }
    }

    fn syncParentAbsolute(ptr: *anyopaque, path: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        switch (self.runtime) {
            .threaded => |*threaded| try syncParentPathWithIo(threaded.io(), path),
            .evented => |*evented| try syncParentPathWithIo(evented.io(), path),
        }
    }

    fn renameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        self.state.invalidateRename(old_path, new_path);
        defer self.state.invalidateRename(old_path, new_path);
        switch (self.runtime) {
            .threaded => |*threaded| try renamePathWithIo(threaded.io(), old_path, new_path),
            .evented => |*evented| try renamePathWithIo(evented.io(), old_path, new_path),
        }
    }

    fn deleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        self.state.invalidatePath(path);
        defer self.state.invalidatePath(path);
        switch (self.runtime) {
            .threaded => |*threaded| try deleteFilePathWithIo(threaded.io(), path),
            .evented => |*evented| try deleteFilePathWithIo(evented.io(), path),
        }
    }

    fn deleteTree(ptr: *anyopaque, path: []const u8) !void {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        self.state.invalidateTree(path);
        defer self.state.invalidateTree(path);
        switch (self.runtime) {
            .threaded => |*threaded| try std.Io.Dir.cwd().deleteTree(threaded.io(), path),
            .evented => |*evented| try std.Io.Dir.cwd().deleteTree(evented.io(), path),
        }
    }

    fn listFileNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return switch (self.runtime) {
            .threaded => |*threaded| try listFileNamesWithIo(allocator, threaded.io(), path),
            .evented => |*evented| try listFileNamesWithIo(allocator, evented.io(), path),
        };
    }

    fn listDirectoryNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return switch (self.runtime) {
            .threaded => |*threaded| try listNamesWithIo(allocator, threaded.io(), path, .directory),
            .evented => |*evented| try listNamesWithIo(allocator, evented.io(), path, .directory),
        };
    }

    fn nowNs(ptr: *anyopaque) u64 {
        const self: *NativeStorage = @ptrCast(@alignCast(ptr));
        return switch (self.runtime) {
            .threaded => |*threaded| blk2: {
                const now = std.Io.Timestamp.now(threaded.io(), .awake);
                break :blk2 @intCast(now.toNanoseconds());
            },
            .evented => |*evented| blk2: {
                const now = std.Io.Timestamp.now(evented.io(), .awake);
                break :blk2 @intCast(now.toNanoseconds());
            },
        };
    }
};
const ThreadedNativeStorage = struct {
    state: *NativeStorageState,

    pub const Lease = struct {
        state: *NativeStorageState,
        active: bool = true,

        /// Returns a borrowed view whose lifetime is bounded by this lease.
        pub fn storage(self: *Lease) Storage {
            std.debug.assert(self.active);
            return .{
                .ptr = self.state,
                .vtable = &threaded_only_vtable,
            };
        }

        pub fn deinit(self: *Lease) void {
            if (!self.active) return;
            self.active = false;
            self.state.release();
            self.* = undefined;
        }
    };

    const threaded_only_vtable: Storage.VTable = .{
        .allow_scratch_fallback = true,
        .acquire_lease = acquireErasedLease,
        .map_immutable_artifact = if (supports_posix_fd_cache) NativeMappedArtifact.create else null,
        .direct_immutable_mapping = supports_posix_fd_cache,
        .map_fresh_immutable_artifact = if (supports_posix_fd_cache) NativeMappedArtifact.createFresh else null,
        .create_dir_path = createDirPath,
        .read_file_alloc = readFileAlloc,
        .read_file_range_alloc = readFileRangeAlloc,
        .begin_read_file_range_alloc_with_runtime = beginReadFileRangeAllocWithRuntime,
        .read_file_range_into = readFileRangeInto,
        .read_file_range_at_most_into = readFileRangeAtMostInto,
        .file_size = fileSize,
        .read_file_trailer_alloc = readFileTrailerAlloc,
        .write_file_absolute = writeFileAbsolute,
        .append_file_absolute = appendFileAbsolute,
        .append_file_absolute_checked = appendFileAbsoluteChecked,
        .begin_atomic_write = beginAtomicWrite,
        .begin_cold_sequential_read = beginColdSequentialRead,
        .begin_cold_random_read = beginColdRandomRead,
        .try_begin_cold_random_reads = tryBeginNativeColdRandomReads,
        .cold_sequential_reader_capacity = coldSequentialReaderCapacity,
        .sync_contents_absolute = syncFileContentsAbsolute,
        .sync_parent_absolute = syncParentAbsolute,
        .rename_absolute = renameAbsolute,
        .delete_file_absolute = deleteFileAbsolute,
        .delete_tree = deleteTree,
        .list_file_names_alloc = listFileNamesAlloc,
        .list_directory_names_alloc = listDirectoryNamesAlloc,
        .now_ns = nowNs,
        .root_identity_alloc = rootIdentityAlloc,
        .rename_is_atomic = true,
        .supports_host_path_generation_publication = true,
        .supports_native_path_locks = true,
        .file_backed_wal = true,
    };

    pub fn init(allocator: Allocator, kind: RuntimeKind) !NativeStorage {
        return try initWithPool(allocator, kind, null);
    }

    pub fn initWithPool(allocator: Allocator, kind: RuntimeKind, pool: ?*NativeStoragePool) !NativeStorage {
        return .{ .state = try NativeStorageState.create(allocator, kind, pool) };
    }

    pub fn deinit(self: *NativeStorage) void {
        self.state.closeStorageRef();
        self.* = undefined;
    }

    pub fn snapshotStats(self: *const NativeStorage) NativeStorageStats {
        return self.state.fdCacheConst().snapshotStats();
    }

    pub fn acquireFdPermit(self: *NativeStorage) !NativeFdPermit {
        return try self.state.acquireFdPermit();
    }

    pub fn acquireFdPermits(self: *NativeStorage, count: usize) !NativeFdPermit {
        if (count == 0) return error.InvalidNativeFdPermit;
        return try self.state.acquireFdPermits(count);
    }

    /// Keeps the native state and its threaded I/O runtime alive after the
    /// owning NativeStorage begins shutdown. No new lease may be acquired
    /// once shutdown has started.
    pub fn acquireLease(self: *NativeStorage) !Lease {
        return .{ .state = try self.state.acquireLease() };
    }

    fn acquireErasedLease(ptr: *anyopaque) !Storage.Lease {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.acquireLease();
        return .{
            .view = .{ .ptr = retained, .vtable = &threaded_only_vtable },
            .release = releaseErasedLease,
        };
    }

    fn releaseErasedLease(ptr: *anyopaque) void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        state.release();
    }

    pub fn beginAtomicWriteWithPermit(
        self: *NativeStorage,
        allocator: Allocator,
        path: []const u8,
        permit: *NativeFdPermit,
    ) !AtomicWriteSink {
        if (!permit.active or permit.count != 1 or permit.state != self.state) return error.InvalidNativeFdPermit;
        return try NativeAtomicWriteSink.createWithPermit(allocator, path, self.state, permit);
    }

    pub fn validateFdPermit(self: *NativeStorage, permit: *const NativeFdPermit) !void {
        if (!permit.active or permit.count != 1 or permit.state != self.state) return error.InvalidNativeFdPermit;
    }

    pub fn storage(self: *NativeStorage) Storage {
        // The returned view borrows self.state; retained child operations
        // keep the state alive independently until their own deinit.
        return .{
            .ptr = self.state,
            .vtable = &threaded_only_vtable,
        };
    }

    fn createDirPath(ptr: *anyopaque, path: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        // Recursive directory creation opens the next directory before
        // closing its parent.
        var permit = try state.acquireFdPermits(2);
        defer permit.release();
        try createDirPathPortable(permit.io, path);
    }

    fn readFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermit();
        defer permit.release();
        return try std.Io.Dir.cwd().readFileAlloc(permit.io, path, allocator, .limited(max_bytes));
    }

    fn readFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        if (comptime supports_posix_fd_cache) {
            return try retained.fdCache().readRangeAlloc(retained.cache_namespace, retained.threaded.io(), allocator, path, offset, len);
        }
        return try readFileRangeWithIo(retained.threaded.io(), allocator, path, offset, len);
    }

    fn beginReadFileRangeAllocWithRuntime(ptr: *anyopaque, read_runtime: ?ReadRuntime, allocator: Allocator, path: []const u8, offset: u64, len: usize) !RangeReadFuture {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const runtime = read_runtime orelse {
            const sync_storage: Storage = .{ .ptr = ptr, .vtable = &threaded_only_vtable };
            return try CompletedRangeReadFuture.create(sync_storage, allocator, path, offset, len);
        };
        return try NativeRangeReadFuture.create(runtime, state, allocator, path, offset, len);
    }

    fn readFileRangeInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        if (comptime supports_posix_fd_cache) {
            return try retained.fdCache().readRangeInto(retained.cache_namespace, retained.threaded.io(), path, offset, out);
        }
        return try readFileRangeWithIoInto(retained.threaded.io(), path, offset, out);
    }

    fn readFileRangeAtMostInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !usize {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        if (comptime supports_posix_fd_cache) {
            return try retained.fdCache().readRangeAtMostInto(retained.cache_namespace, retained.threaded.io(), path, offset, out);
        }
        return try readFileRangeWithIoAtMostInto(retained.threaded.io(), path, offset, out);
    }

    fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        if (comptime supports_posix_fd_cache) {
            return try retained.fdCache().fileSize(retained.cache_namespace, retained.threaded.io(), path);
        }
        return try fileSizeWithIo(retained.threaded.io(), path);
    }

    fn readFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        if (comptime supports_posix_fd_cache) {
            return try retained.fdCache().readTrailerAlloc(retained.cache_namespace, retained.threaded.io(), allocator, path, len);
        }
        return try readFileTrailerWithIo(retained.threaded.io(), allocator, path, len);
    }

    fn writeFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermits(createPathDescriptorCount(path));
        defer permit.release();
        permit.state.invalidatePath(path);
        defer permit.state.invalidatePath(path);
        try writeFileAbsoluteWithIo(permit.io, path, contents);
    }

    fn appendFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool) !void {
        return appendFileAbsoluteImpl(ptr, path, contents, sync, null);
    }

    fn appendFileAbsoluteChecked(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool, may_have_appended: *bool) !void {
        may_have_appended.* = false;
        return appendFileAbsoluteImpl(ptr, path, contents, sync, may_have_appended);
    }

    fn appendFileAbsoluteImpl(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool, may_have_appended: ?*bool) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        @import("../db/write_stall_trace.zig").sourcePhase("lsm_append_descriptor_queue");
        var permit = try state.acquireFdPermits(createPathDescriptorCount(path));
        defer permit.release();
        permit.state.invalidatePath(path);
        defer permit.state.invalidatePath(path);
        try appendFileAbsoluteWithIo(permit.io, path, contents, sync, may_have_appended);
    }

    fn beginAtomicWrite(ptr: *anyopaque, allocator: Allocator, path: []const u8) !AtomicWriteSink {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        return try NativeAtomicWriteSink.create(allocator, path, state);
    }

    fn beginColdSequentialRead(ptr: *anyopaque, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        return try NativeColdSequentialReader.create(allocator, path, state, .sequential);
    }

    fn beginColdRandomRead(ptr: *anyopaque, allocator: Allocator, path: []const u8) !ColdSequentialReader {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        return try NativeColdSequentialReader.create(allocator, path, state, .random);
    }

    fn coldSequentialReaderCapacity(ptr: *anyopaque) usize {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        return nativeColdSequentialReaderCapacity(state);
    }

    fn syncFileContentsAbsolute(ptr: *anyopaque, path: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermit();
        defer permit.release();
        try syncFileContentsPathWithIo(permit.io, path);
    }

    fn syncParentAbsolute(ptr: *anyopaque, path: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermit();
        defer permit.release();
        try syncParentPathWithIo(permit.io, path);
    }

    fn renameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        retained.invalidateRename(old_path, new_path);
        defer retained.invalidateRename(old_path, new_path);
        try renamePathWithIo(retained.threaded.io(), old_path, new_path);
    }

    fn deleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = try state.retain();
        defer retained.release();
        retained.invalidatePath(path);
        defer retained.invalidatePath(path);
        if (comptime supports_posix_fd_cache) {
            // unlink(2) does not open a descriptor. Keeping rollback
            // deletion outside admission guarantees an unpublished file
            // can be removed even while the FD budget is saturated.
            try deleteFilePathPosix(path);
        } else {
            try deleteFilePathWithIo(retained.threaded.io(), path);
        }
    }

    fn deleteTree(ptr: *anyopaque, path: []const u8) !void {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        // The O(1)-memory traversal holds at most the active directory,
        // its parent, and the next directory while descending.
        var permit = try state.acquireFdPermits(3);
        defer permit.release();
        permit.state.invalidateTree(path);
        defer permit.state.invalidateTree(path);
        try std.Io.Dir.cwd().deleteTreeMinStackSize(permit.io, path);
    }

    fn listFileNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermit();
        defer permit.release();
        return try listFileNamesWithIo(allocator, permit.io, path);
    }

    fn listDirectoryNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermit();
        defer permit.release();
        return try listNamesWithIo(allocator, permit.io, path, .directory);
    }

    fn rootIdentityAlloc(ptr: *anyopaque, allocator: Allocator, root_dir: []const u8) ![]u8 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        var permit = try state.acquireFdPermit();
        defer permit.release();
        return try nativeRootIdentityAlloc(ptr, allocator, root_dir);
    }

    fn nowNs(ptr: *anyopaque) u64 {
        const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
        const retained = state.retain() catch return 0;
        defer retained.release();
        const now = std.Io.Timestamp.now(retained.threaded.io(), .awake);
        return @intCast(now.toNanoseconds());
    }
};

fn writeFileAbsoluteWithIo(io: anytype, path: []const u8, contents: []const u8) !void {
    var file = openFilePathForWriteWithIo(io, path, .{ .truncate = true }) catch |err| {
        std.log.err("lsm writeFileAbsolute create failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(err) });
        return err;
    };
    defer file.close(io);

    var file_buf: [4096]u8 = undefined;
    var writer = file.writer(io, &file_buf);
    writer.interface.writeAll(contents) catch |err| {
        const actual = if (err == error.WriteFailed) writer.err orelse err else err;
        std.log.err("lsm writeFileAbsolute write failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(actual) });
        return actual;
    };
    writer.end() catch |err| {
        const actual = if (err == error.WriteFailed) writer.err orelse err else err;
        std.log.err("lsm writeFileAbsolute finish failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(actual) });
        return actual;
    };
}

fn listFileNamesWithIo(allocator: Allocator, io: anytype, path: []const u8) ![][]u8 {
    return listNamesWithIo(allocator, io, path, .file);
}

fn listNamesWithIo(allocator: Allocator, io: anytype, path: []const u8, kind: std.Io.File.Kind) ![][]u8 {
    var dir = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openDirAbsolute(io, path, .{ .iterate = true })
    else
        try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true });
    defer dir.close(io);
    var names = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (names.items) |name| allocator.free(name);
        names.deinit(allocator);
    }
    var iterator = dir.iterate();
    while (try iterator.next(io)) |entry| {
        if (entry.kind != kind) continue;
        const name = try allocator.dupe(u8, entry.name);
        errdefer allocator.free(name);
        try names.append(allocator, name);
    }
    return try names.toOwnedSlice(allocator);
}

fn appendFileAbsoluteWithIo(io: anytype, path: []const u8, contents: []const u8, sync: bool, may_have_appended: ?*bool) !void {
    const trace = @import("../db/write_stall_trace.zig");
    const AppendTimer = @import("../db/operation_trace.zig").IoTimer;
    // Keep failure time in the actual syscall phase. A stalled write or
    // open must not be reported as fsync time or subsumed by retention.
    var phase = AppendTimer.begin();
    trace.sourcePhase("lsm_append_open");
    var file = openFilePathForWriteWithIo(io, path, .{ .truncate = false }) catch |err| {
        phase.end(.append_open_ns);
        std.log.err("lsm appendFileAbsolute create failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(err) });
        return err;
    };
    phase.advance(.append_open_ns);
    defer {
        const closing = AppendTimer.begin();
        file.close(io);
        closing.end(.append_close_ns);
    }

    trace.sourcePhase("lsm_append_stat");
    const size = (file.stat(io) catch |err| {
        phase.end(.append_position_ns);
        return err;
    }).size;
    trace.sourcePhase("lsm_append_seek");
    var file_buf: [4096]u8 = undefined;
    var writer = file.writer(io, &file_buf);
    writer.seekTo(size) catch |err| {
        phase.end(.append_position_ns);
        const actual = if (err == error.WriteFailed) writer.err orelse err else err;
        std.log.err("lsm appendFileAbsolute seek failed path={s} offset={} err={s}", .{ path, size, @errorName(actual) });
        return actual;
    };
    phase.advance(.append_position_ns);
    trace.sourcePhase("lsm_append_write");
    if (may_have_appended) |outcome| outcome.* = true;
    writer.interface.writeAll(contents) catch |err| {
        phase.end(.append_write_ns);
        const actual = if (err == error.WriteFailed) writer.err orelse err else err;
        std.log.err("lsm appendFileAbsolute write failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(actual) });
        return actual;
    };
    // Ending a file writer can flush and truncate after writeAll.
    // Keep this cost separate from buffered copying and from fsync.
    phase.advance(.append_write_ns);
    writer.end() catch |err| {
        phase.end(.append_end_ns);
        const actual = if (err == error.WriteFailed) writer.err orelse err else err;
        std.log.err("lsm appendFileAbsolute finish failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(actual) });
        return actual;
    };
    phase.end(.append_end_ns);
    trace.sourcePhase("lsm_append_written");
    if (sync) {
        trace.sourcePhase("lsm_append_fsync");
        const timer = AppendTimer.begin();
        const synced = trace.syncAppend(file, io);
        timer.end(.append_fsync_ns);
        synced catch |err| {
            std.log.err("lsm appendFileAbsolute sync failed path={s} bytes={} err={s}", .{ path, contents.len, @errorName(err) });
            return err;
        };
        trace.sourcePhase("lsm_append_fsynced");
    }
}

fn syncFileContentsPathWithIo(io: anytype, path: []const u8) !void {
    try fs_paths.syncFilePortable(io, path);
}

fn syncParentPathWithIo(io: anytype, path: []const u8) !void {
    const parent = std.fs.path.dirname(path) orelse if (std.fs.path.isAbsolute(path)) "/" else ".";
    try fs_paths.syncDirPortable(io, parent);
}

fn openFilePathForWriteWithIo(io: anytype, path: []const u8, flags: std.Io.Dir.CreateFileOptions) !std.Io.File {
    return try fs_paths.createFilePortable(io, path, flags);
}

fn readFileRangeWithIo(io: anytype, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
    const file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);

    var reader = file.reader(io, &.{});
    try reader.seekTo(offset);
    const out = try allocator.alloc(u8, len);
    errdefer allocator.free(out);
    try reader.interface.readSliceAll(out);
    return out;
}

fn readFileRangeWithIoInto(io: anytype, path: []const u8, offset: u64, out: []u8) !void {
    const file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);

    var reader = file.reader(io, &.{});
    try reader.seekTo(offset);
    try reader.interface.readSliceAll(out);
}

fn readFileRangeWithIoAtMostInto(io: anytype, path: []const u8, offset: u64, out: []u8) !usize {
    const file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);

    var reader = file.reader(io, &.{});
    try reader.seekTo(offset);
    return try reader.interface.readSliceShort(out);
}

fn fileSizeWithIo(io: anytype, path: []const u8) !u64 {
    const file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    return (try file.stat(io)).size;
}

fn readFileTrailerWithIo(io: anytype, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
    const file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);

    const size = (try file.stat(io)).size;
    if (size < len) return error.EndOfStream;

    var reader = file.reader(io, &.{});
    try reader.seekTo(size - len);
    const out = try allocator.alloc(u8, len);
    errdefer allocator.free(out);
    try reader.interface.readSliceAll(out);
    return .{ .bytes = out, .file_size = size };
}

fn renamePathWithIo(io: anytype, old_path: []const u8, new_path: []const u8) !void {
    if (std.fs.path.isAbsolute(old_path) and std.fs.path.isAbsolute(new_path)) {
        try renameAbsoluteWithIo(io, old_path, new_path);
        return;
    }
    try std.Io.Dir.rename(std.Io.Dir.cwd(), old_path, std.Io.Dir.cwd(), new_path, io);
}

fn renameAbsoluteWithIo(io: anytype, old_path: []const u8, new_path: []const u8) !void {
    if (builtin.os.tag != .windows and builtin.os.tag != .wasi and builtin.os.tag != .freestanding) {
        // The direct syscall is atomic and does not need two temporary parent
        // directory descriptors, so it cannot oversubscribe FD admission.
        return try renameAbsoluteDirectPosix(old_path, new_path);
    }

    const old_parent_path = std.fs.path.dirname(old_path) orelse return error.FileNotFound;
    const new_parent_path = std.fs.path.dirname(new_path) orelse return error.FileNotFound;
    const old_base_name = std.fs.path.basename(old_path);
    const new_base_name = std.fs.path.basename(new_path);

    var old_parent = try std.Io.Dir.openDirAbsolute(io, old_parent_path, .{});
    defer old_parent.close(io);
    var new_parent = try std.Io.Dir.openDirAbsolute(io, new_parent_path, .{});
    defer new_parent.close(io);

    try std.Io.Dir.rename(old_parent, old_base_name, new_parent, new_base_name, io);
}

fn renameAbsolutePosix(old_path: []const u8, new_path: []const u8) !void {
    const old_parent_path = std.fs.path.dirname(old_path) orelse return error.FileNotFound;
    const new_parent_path = std.fs.path.dirname(new_path) orelse return error.FileNotFound;
    const old_base_name = std.fs.path.basename(old_path);
    const new_base_name = std.fs.path.basename(new_path);

    const old_parent_fd = try std.posix.openat(std.posix.AT.FDCWD, old_parent_path, .{
        .ACCMODE = .RDONLY,
        .DIRECTORY = true,
        .CLOEXEC = true,
    }, 0);
    defer closeFd(old_parent_fd);
    const new_parent_fd = try std.posix.openat(std.posix.AT.FDCWD, new_parent_path, .{
        .ACCMODE = .RDONLY,
        .DIRECTORY = true,
        .CLOEXEC = true,
    }, 0);
    defer closeFd(new_parent_fd);

    const allocator = std.heap.page_allocator;
    const old_base_name_z = try allocator.dupeSentinel(u8, old_base_name, 0);
    defer allocator.free(old_base_name_z);
    const new_base_name_z = try allocator.dupeSentinel(u8, new_base_name, 0);
    defer allocator.free(new_base_name_z);

    while (true) {
        const rc = std.posix.system.renameat(old_parent_fd, old_base_name_z, new_parent_fd, new_base_name_z);
        switch (std.posix.errno(rc)) {
            .SUCCESS => return,
            .INTR => continue,
            .ACCES, .PERM, .ROFS => return error.AccessDenied,
            .BUSY => return error.FileBusy,
            .IO => return error.InputOutput,
            .ISDIR => return error.IsDir,
            .LOOP => return error.SymLinkLoop,
            .MLINK => return error.LinkQuotaExceeded,
            .NAMETOOLONG => return error.NameTooLong,
            .NOENT => return error.FileNotFound,
            .NOTDIR => return error.NotDir,
            .NOMEM => return error.SystemResources,
            .DQUOT => return error.DiskQuota,
            .NOSPC => return error.NoSpaceLeft,
            .NOTEMPTY, .EXIST => return error.PathAlreadyExists,
            .XDEV => return error.RenameAcrossMountPoints,
            .INVAL => return renameAbsoluteDirectPosix(old_path, new_path),
            else => |err| return std.posix.unexpectedErrno(err),
        }
    }
}

fn renameAbsoluteDirectPosix(old_path: []const u8, new_path: []const u8) !void {
    const allocator = std.heap.page_allocator;
    const old_path_z = try allocator.dupeSentinel(u8, old_path, 0);
    defer allocator.free(old_path_z);
    const new_path_z = try allocator.dupeSentinel(u8, new_path, 0);
    defer allocator.free(new_path_z);

    while (true) {
        const rc = std.posix.system.rename(old_path_z, new_path_z);
        switch (std.posix.errno(rc)) {
            .SUCCESS => return,
            .INTR => continue,
            .ACCES, .PERM, .ROFS => return error.AccessDenied,
            .BUSY => return error.FileBusy,
            .IO => return error.InputOutput,
            .ISDIR => return error.IsDir,
            .LOOP => return error.SymLinkLoop,
            .MLINK => return error.LinkQuotaExceeded,
            .NAMETOOLONG => return error.NameTooLong,
            .NOENT => return error.FileNotFound,
            .NOTDIR => return error.NotDir,
            .NOMEM => return error.SystemResources,
            .DQUOT => return error.DiskQuota,
            .NOSPC => return error.NoSpaceLeft,
            .NOTEMPTY, .EXIST => return error.PathAlreadyExists,
            .XDEV => return error.RenameAcrossMountPoints,
            .INVAL => {
                std.log.err("lsm rename invalid old={s} new={s}", .{ old_path, new_path });
                return error.InvalidArgument;
            },
            else => |err| return std.posix.unexpectedErrno(err),
        }
    }
}

fn deleteFilePathWithIo(io: anytype, path: []const u8) !void {
    if (!std.fs.path.isAbsolute(path)) {
        try std.Io.Dir.cwd().deleteFile(io, path);
        return;
    }

    const parent_path = std.fs.path.dirname(path) orelse return error.FileNotFound;
    const base_name = std.fs.path.basename(path);
    var parent = try std.Io.Dir.openDirAbsolute(io, parent_path, .{});
    defer parent.close(io);
    try parent.deleteFile(io, base_name);
}

fn createAtomicWriteFdPosix(path: []const u8) !std.posix.fd_t {
    return try std.posix.openat(std.posix.AT.FDCWD, path, .{
        .ACCMODE = .RDWR,
        .CREAT = true,
        .CLOEXEC = true,
        .TRUNC = true,
    }, std.Io.File.Permissions.default_file.toMode());
}

fn deleteFilePathPosix(path: []const u8) !void {
    const allocator = std.heap.page_allocator;
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    while (true) {
        const rc = std.posix.system.unlink(path_z);
        switch (std.posix.errno(rc)) {
            .SUCCESS => return,
            .INTR => continue,
            .ACCES, .PERM, .ROFS => return error.AccessDenied,
            .BUSY => return error.FileBusy,
            .IO => return error.InputOutput,
            .ISDIR => return error.IsDir,
            .LOOP => return error.SymLinkLoop,
            .NAMETOOLONG => return error.NameTooLong,
            .NOENT => return error.FileNotFound,
            .NOTDIR => return error.NotDir,
            else => |err| return std.posix.unexpectedErrno(err),
        }
    }
}

fn readAllAtOffset(fd: std.posix.fd_t, bytes: []u8, offset: u64) !void {
    var read_len: usize = 0;
    while (read_len < bytes.len) {
        const chunk_len = @min(max_posix_io_chunk, bytes.len - read_len);
        const rc = std.posix.system.pread(fd, bytes.ptr + read_len, chunk_len, @intCast(offset + read_len));
        switch (std.posix.errno(rc)) {
            .SUCCESS => {
                const n: usize = @intCast(rc);
                if (n == 0) return error.EndOfStream;
                read_len += n;
            },
            .INTR => continue,
            else => |err| return posixReadError(err),
        }
    }
}

fn readAtMostAtOffset(fd: std.posix.fd_t, bytes: []u8, offset: u64) !usize {
    var read_len: usize = 0;
    while (read_len < bytes.len) {
        const chunk_len = @min(max_posix_io_chunk, bytes.len - read_len);
        const rc = std.posix.system.pread(fd, bytes.ptr + read_len, chunk_len, @intCast(offset + read_len));
        switch (std.posix.errno(rc)) {
            .SUCCESS => {
                const n: usize = @intCast(rc);
                if (n == 0) return read_len;
                read_len += n;
            },
            .INTR => continue,
            else => |err| return posixReadError(err),
        }
    }
    return read_len;
}

fn readOnceAtOffset(fd: std.posix.fd_t, bytes: []u8, offset: u64) !usize {
    while (true) {
        const rc = std.posix.system.pread(fd, bytes.ptr, bytes.len, @intCast(offset));
        switch (std.posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            else => |err| return posixReadError(err),
        }
    }
}

fn writeAllAtOffset(fd: std.posix.fd_t, bytes: []const u8, offset: u64) !void {
    var written: usize = 0;
    while (written < bytes.len) {
        const chunk_len = @min(max_posix_io_chunk, bytes.len - written);
        const rc = std.posix.system.pwrite(fd, bytes.ptr + written, chunk_len, @intCast(offset + written));
        switch (std.posix.errno(rc)) {
            .SUCCESS => {
                const n: usize = @intCast(rc);
                if (n == 0) return error.WriteZero;
                written += n;
            },
            .INTR => continue,
            else => |err| return posixWriteError(err),
        }
    }
}

fn closeFd(fd: std.posix.fd_t) void {
    _ = std.posix.system.close(fd);
}

/// An immutable host generation selected under the capture fence. Backup
/// links change ctime and the link count without changing the publication.
pub const NativeFileGeneration = struct {
    inode: std.Io.File.INode,
    size: u64,
    mtime: std.Io.Timestamp,

    pub fn fromStat(stat: std.Io.File.Stat) NativeFileGeneration {
        return .{ .inode = stat.inode, .size = stat.size, .mtime = stat.mtime };
    }

    pub fn matches(self: NativeFileGeneration, stat: std.Io.File.Stat) bool {
        return stat.kind == .file and std.meta.eql(self, fromStat(stat));
    }
};

pub const NativeFileIdentity = struct {
    device: u64,
    inode: u64,

    pub fn verifyLink(self: NativeFileIdentity, io: std.Io, path: []const u8) !void {
        if (comptime !supports_posix_fd_cache) return error.MappedArtifactUnsupported;
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or !std.meta.eql(self, try nativePathIdentity(path))) return error.SourceFileChanged;
    }
};

/// Identity of the descriptor that supplied the mapping, retained across
/// rename and replacement. Only the native mapping owner carries this proof.
pub fn mappedFileIdentity(mapping: @import("../../segment_source.zig").MappedArtifact) !NativeFileIdentity {
    if (comptime !supports_posix_fd_cache) return error.MappedArtifactUnsupported;
    if (mapping.release != NativeMappedArtifact.release or mapping.context == null) return error.MappedArtifactUnsupported;
    const pinned: *NativeMappedArtifact = @ptrCast(@alignCast(mapping.context.?));
    return pinned.identity;
}

pub fn nativeFileIdentity(fd: std.posix.fd_t) !NativeFileIdentity {
    if (comptime builtin.os.tag == .linux) {
        return linuxFileIdentity(fd, "", std.os.linux.AT.EMPTY_PATH);
    } else {
        var stat: std.posix.Stat = undefined;
        while (true) {
            switch (std.posix.errno(std.posix.system.fstat(fd, &stat))) {
                .SUCCESS => return .{ .device = @bitCast(@as(i64, stat.dev)), .inode = @intCast(stat.ino) },
                .INTR => continue,
                else => |err| return posixStatError(err),
            }
        }
    }
}

pub fn nativePathIdentity(path: []const u8) !NativeFileIdentity {
    if (std.fs.path.basename(path).len > 255) return error.NameTooLong;
    const terminated = try std.posix.toPosixPath(path);
    if (comptime builtin.os.tag == .linux) {
        return linuxFileIdentity(std.os.linux.AT.FDCWD, &terminated, 0);
    } else {
        var stat: std.c.Stat = undefined;
        while (true) switch (std.posix.errno(std.c.stat(&terminated, &stat))) {
            .SUCCESS => return .{ .device = @bitCast(@as(i64, stat.dev)), .inode = @intCast(stat.ino) },
            .INTR => continue,
            else => |err| return posixStatError(err),
        };
    }
}

fn linuxFileIdentity(fd: std.posix.fd_t, path: [*:0]const u8, flags: u32) !NativeFileIdentity {
    const linux = std.os.linux;
    while (true) {
        var statx = std.mem.zeroes(linux.Statx);
        switch (linux.errno(linux.statx(fd, path, flags, .{ .INO = true }, &statx))) {
            .SUCCESS => {
                if (!statx.mask.INO) return error.Unexpected;
                return .{ .device = (@as(u64, statx.dev_major) << 32) | statx.dev_minor, .inode = statx.ino };
            },
            .INTR => continue,
            else => |err| return posixStatError(err),
        }
    }
}

/// The mapping pins the inode; only short positional reads pin descriptors.
/// Cache entries are shared with ordinary storage and evictable between reads.
/// Retaining the state lets a generation lease outlive its NativeStorage owner.
const NativeMappedArtifact = struct {
    allocator: Allocator,
    state: *NativeStorageState,
    path: []u8,
    identity: NativeFileIdentity,

    fn create(raw: *anyopaque, allocator: Allocator, path: []const u8) !@import("../../segment_source.zig").MappedArtifact {
        return createWithCache(raw, allocator, path, null);
    }

    fn createFresh(raw: *anyopaque, allocator: Allocator, path: []const u8, cache_policy: Storage.FreshMappingCachePolicy) !@import("../../segment_source.zig").MappedArtifact {
        return createWithCache(raw, allocator, path, cache_policy);
    }

    fn createWithCache(raw: *anyopaque, allocator: Allocator, path: []const u8, cache_policy: ?Storage.FreshMappingCachePolicy) !@import("../../segment_source.zig").MappedArtifact {
        if (comptime !supports_posix_fd_cache) return error.MappedArtifactUnsupported;
        const state: *NativeStorageState = @ptrCast(@alignCast(raw));
        const retained = try state.acquireLease();
        errdefer retained.release();
        if (cache_policy == .evict_cached) state.invalidatePath(path);
        const io = state.threaded.io();
        const cache = state.fdCache();
        const namespace = state.cache_namespace;
        const path_hash = namespacedPathHash(namespace, path);
        const shard = cache.shardForHash(path_hash);
        while (true) {
            var epoch: u64 = undefined;
            if (cache_policy == null) {
                if (cache.retainCached(shard, namespace, path_hash, path, &epoch)) |entry| {
                    defer cache.release(io, entry);
                    return mapFd(retained, allocator, path, entry.fd, entry.identity);
                }
            } else {
                epoch = FdCache.mappingEpoch(shard);
            }

            // The mapping owns the inode after mmap. A cold mapping does
            // not populate the positional descriptor cache.
            try cache.reserveMappingDescriptor(io);
            defer cache.releaseMappingDescriptor(io);
            const fd = try std.posix.openat(std.posix.AT.FDCWD, path, .{
                .ACCMODE = .RDONLY,
                .CLOEXEC = true,
            }, 0);
            defer closeFd(fd);
            const identity = try nativeFileIdentity(fd);
            if (!FdCache.mappingEpochMatches(shard, epoch)) continue;
            return mapFd(retained, allocator, path, fd, identity);
        }
    }

    fn mapFd(state: *NativeStorageState, allocator: Allocator, path: []const u8, fd: std.posix.fd_t, identity: NativeFileIdentity) !@import("../../segment_source.zig").MappedArtifact {
        var file_stamp: ?[32]u8 = null;
        const length = if (std.mem.endsWith(u8, path, ".afvb") and
            (builtin.is_test or @import("../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_VECTOR_METADATA")))
        blk: {
            const file: std.Io.File = .{ .handle = fd, .flags = .{ .nonblocking = false } };
            const stat = file.stat(state.threaded.io()) catch break :blk try fileSizeFromFd(fd);
            var stamp: [32]u8 = undefined;
            std.mem.writeInt(u64, stamp[0..8], identity.device, .little);
            std.mem.writeInt(u64, stamp[8..16], identity.inode, .little);
            std.mem.writeInt(i128, stamp[16..32], stat.ctime.nanoseconds, .little);
            file_stamp = stamp;
            break :blk stat.size;
        } else try fileSizeFromFd(fd);
        const size = std.math.cast(usize, length) orelse return error.FileTooBig;
        if (size == 0) return error.EmptySegment;
        const owned_path = try allocator.dupe(u8, path);
        errdefer allocator.free(owned_path);
        const self = try allocator.create(NativeMappedArtifact);
        errdefer allocator.destroy(self);
        const bytes = std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, fd, 0) catch |err| switch (err) {
            error.MemoryMappingNotSupported => return error.MappedArtifactUnavailable,
            else => return err,
        };
        errdefer std.posix.munmap(bytes);
        const Advice = @import("../dense_perf_experiments.zig").FrozenMappingAdvice;
        if (Advice.normal(.posting) and std.mem.endsWith(u8, path, ".afps")) {
            try Advice.apply(bytes, .posting);
        } else if (Advice.normal(.vector) and std.mem.endsWith(u8, path, ".afvb")) {
            try Advice.apply(bytes, .vector);
        } else {
            std.posix.madvise(bytes.ptr, bytes.len, std.posix.MADV.RANDOM) catch {};
        }
        self.* = .{ .allocator = allocator, .state = state, .path = owned_path, .identity = identity };
        return .{ .bytes = bytes, .file_stamp = file_stamp, .context = self, .release = release, .try_read_into = tryReadInto };
    }

    fn tryReadInto(raw: *anyopaque, offset: usize, out: []u8) !bool {
        if (comptime !supports_posix_fd_cache) return false;
        const self: *NativeMappedArtifact = @ptrCast(@alignCast(raw));
        const io = self.state.threaded.io();
        const cache = self.state.fdCache();
        // Never wait while maintenance may own other descriptor permits.
        // A missing/replaced path or admission pressure uses the original map.
        const entry = (cache.tryRetain(self.state.cache_namespace, io, self.path) catch |err| switch (@as(anyerror, err)) {
            error.FileNotFound,
            error.NotDir,
            error.AccessDenied,
            error.PermissionDenied,
            error.SymLinkLoop,
            error.NameTooLong,
            error.ProcessFdQuotaExceeded,
            error.SystemFdQuotaExceeded,
            error.OutOfMemory,
            error.SystemResources,
            => return false,
            else => return err,
        }) orelse return false;
        defer cache.release(io, entry);
        if (!std.meta.eql(self.identity, entry.identity)) return false;
        try readAllAtOffset(entry.fd, out, offset);
        return true;
    }

    fn release(raw: *anyopaque) void {
        const self: *NativeMappedArtifact = @ptrCast(@alignCast(raw));
        const allocator = self.allocator;
        self.state.release();
        allocator.free(self.path);
        allocator.destroy(self);
    }
};

fn fileSizeFromFd(fd: std.posix.fd_t) !u64 {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        const empty_path: [*:0]const u8 = "";
        while (true) {
            var statx = std.mem.zeroes(linux.Statx);
            switch (linux.errno(linux.statx(fd, empty_path, linux.AT.EMPTY_PATH, .{ .SIZE = true }, &statx))) {
                .SUCCESS => {
                    if (!statx.mask.SIZE) return error.Unexpected;
                    return statx.size;
                },
                .INTR => continue,
                else => |err| return posixStatError(err),
            }
        }
    } else {
        var stat: std.posix.Stat = undefined;
        while (true) {
            const rc = std.posix.system.fstat(fd, &stat);
            switch (std.posix.errno(rc)) {
                .SUCCESS => return @intCast(stat.size),
                .INTR => continue,
                else => |err| return posixStatError(err),
            }
        }
    }
}

fn seekFd(fd: std.posix.fd_t, offset: i64, whence: usize) !u64 {
    while (true) {
        const rc = std.posix.system.lseek(fd, offset, @intCast(whence));
        switch (std.posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            else => |err| return posixStatError(err),
        }
    }
}

fn posixReadError(err: std.posix.E) anyerror {
    return switch (err) {
        .AGAIN => error.WouldBlock,
        .BADF => error.InvalidFileDescriptor,
        .FAULT => error.InvalidAddress,
        .INVAL => error.InvalidArgument,
        .IO => error.InputOutput,
        .NXIO => error.NoDevice,
        .OVERFLOW => error.FileTooBig,
        else => std.posix.unexpectedErrno(err),
    };
}

fn posixWriteError(err: std.posix.E) anyerror {
    return switch (err) {
        .ACCES, .PERM, .ROFS => error.AccessDenied,
        .AGAIN => error.WouldBlock,
        .BADF => error.InvalidFileDescriptor,
        .DQUOT => error.DiskQuota,
        .FBIG, .OVERFLOW => error.FileTooBig,
        .FAULT => error.InvalidAddress,
        .INVAL => error.InvalidArgument,
        .IO => error.InputOutput,
        .NOSPC => error.NoSpaceLeft,
        .NXIO => error.NoDevice,
        .PIPE => error.BrokenPipe,
        else => std.posix.unexpectedErrno(err),
    };
}

fn posixStatError(err: std.posix.E) anyerror {
    return switch (err) {
        .ACCES, .PERM => error.AccessDenied,
        .BADF => error.InvalidFileDescriptor,
        .FAULT => error.InvalidAddress,
        .IO => error.InputOutput,
        .LOOP => error.SymLinkLoop,
        .NAMETOOLONG => error.NameTooLong,
        .NOENT => error.FileNotFound,
        .NOMEM => error.SystemResources,
        .NOTDIR => error.NotDir,
        .OVERFLOW => error.FileTooBig,
        else => std.posix.unexpectedErrno(err),
    };
}

const NativeBufferedAtomicWriteSink = struct {
    allocator: Allocator,
    state: *NativeStorageState,
    final_path: []u8,
    tmp_path: []u8,
    out: std.ArrayListUnmanaged(u8) = .empty,

    fn create(allocator: Allocator, path: []const u8, state: *NativeStorageState) !AtomicWriteSink {
        const retained_state = try state.retain();
        errdefer retained_state.release();

        const self = try allocator.create(NativeBufferedAtomicWriteSink);
        errdefer allocator.destroy(self);

        const final_path = try allocator.dupe(u8, path);
        errdefer allocator.free(final_path);

        const tmp_path = try tempSiblingPath(allocator, path);
        errdefer allocator.free(tmp_path);

        self.* = .{
            .allocator = allocator,
            .state = retained_state,
            .final_path = final_path,
            .tmp_path = tmp_path,
        };
        return .{
            .ptr = self,
            .vtable = &native_buffered_atomic_write_sink_vtable,
        };
    }

    fn deinit(self: *NativeBufferedAtomicWriteSink) void {
        self.state.release();
        self.out.deinit(self.allocator);
        self.allocator.free(self.final_path);
        self.allocator.free(self.tmp_path);
        self.allocator.destroy(self);
    }

    fn len(ptr: *anyopaque) usize {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        return self.out.items.len;
    }

    fn appendSlice(ptr: *anyopaque, bytes: []const u8) !void {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        try byte_copy.appendSlicePossiblyAliased(&self.out, self.allocator, bytes);
    }

    fn writeAt(ptr: *anyopaque, offset: usize, bytes: []const u8) !void {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (offset > self.out.items.len or bytes.len > self.out.items.len - offset) return error.InvalidAtomicWriteOffset;
        byte_copy.copyPossiblyAliased(self.out.items[offset..][0..bytes.len], bytes);
    }

    fn crc32Prefix(ptr: *anyopaque, len_prefix: usize) !u32 {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (len_prefix > self.out.items.len) return error.InvalidAtomicWriteOffset;
        return Crc32.hash(self.out.items[0..len_prefix]);
    }

    fn crc32Range(ptr: *anyopaque, offset: usize, range_len: usize) !u32 {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (offset > self.out.items.len or range_len > self.out.items.len - offset) return error.InvalidAtomicWriteOffset;
        return Crc32.hash(self.out.items[offset..][0..range_len]);
    }

    fn deleteStagingFile(self: *NativeBufferedAtomicWriteSink) void {
        const io = self.state.threaded.io();
        const previous = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(previous);
        deleteFilePathWithIo(io, self.tmp_path) catch {};
    }

    fn finish(ptr: *anyopaque) !void {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        defer self.deinit();

        const io = self.state.threaded.io();
        self.state.invalidatePath(self.tmp_path);
        writeFileAbsoluteWithIo(io, self.tmp_path, self.out.items) catch |err| {
            self.deleteStagingFile();
            self.state.invalidatePath(self.tmp_path);
            return err;
        };
        syncFileContentsPathWithIo(io, self.tmp_path) catch |err| {
            self.deleteStagingFile();
            self.state.invalidatePath(self.tmp_path);
            return err;
        };
        self.state.invalidateRename(self.tmp_path, self.final_path);
        defer self.state.invalidateRename(self.tmp_path, self.final_path);
        renamePathWithIo(io, self.tmp_path, self.final_path) catch |err| {
            self.deleteStagingFile();
            return err;
        };
        try syncParentPathWithIo(io, self.final_path);
    }

    fn abort(ptr: *anyopaque) void {
        const self: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(ptr));
        self.state.invalidatePath(self.tmp_path);
        self.deleteStagingFile();
        self.state.invalidatePath(self.tmp_path);
        self.deinit();
    }
};

const native_buffered_atomic_write_sink_vtable: AtomicWriteSink.VTable = .{
    .len = NativeBufferedAtomicWriteSink.len,
    .append_slice = NativeBufferedAtomicWriteSink.appendSlice,
    .write_at = NativeBufferedAtomicWriteSink.writeAt,
    .crc32_prefix = NativeBufferedAtomicWriteSink.crc32Prefix,
    .crc32_range = NativeBufferedAtomicWriteSink.crc32Range,
    .finish = NativeBufferedAtomicWriteSink.finish,
    .abort = NativeBufferedAtomicWriteSink.abort,
};

fn tryBeginNativeColdRandomReads(ptr: *anyopaque, allocator: Allocator, paths: []const []const u8) !?[]ColdSequentialReader {
    if (paths.len == 0) return try allocator.alloc(ColdSequentialReader, 0);
    const state: *NativeStorageState = @ptrCast(@alignCast(ptr));
    var reservation = (try state.tryAcquireFdPermits(paths.len)) orelse return null;
    defer reservation.release();
    const readers = try allocator.alloc(ColdSequentialReader, paths.len);
    errdefer allocator.free(readers);
    var initialized: usize = 0;
    errdefer for (readers[0..initialized]) |*reader| reader.deinit();
    for (paths, readers) |path, *reader| {
        var permit = if (reservation.count == 1) reservation.take() else try reservation.splitOne();
        defer permit.release();
        reader.* = try NativeColdSequentialReader.createWithPermit(allocator, path, &permit, .random);
        initialized += 1;
    }
    return readers;
}

fn nativeColdSequentialReaderCapacity(state: *const NativeStorageState) usize {
    if (comptime !supports_posix_fd_cache) return 0;
    const cache = state.fdCacheConst();
    const unavailable = cache.persistent_reserve +| 1; // atomic output writer
    return cache.ordinaryCapacity() -| unavailable;
}

const NativeColdSequentialReader = struct {
    const direct_alignment: usize = 4096;
    const max_coalesced_gap: usize = 4096;
    const max_coalesced_bytes: usize = 1024 * 1024;

    allocator: Allocator,
    fd_permit: NativeFdPermit,
    fd: std.posix.fd_t,
    direct_io: std.atomic.Value(bool) = .init(false),
    direct_mutex: std.atomic.Mutex = .unlocked,
    direct_scratch: ?[]align(direct_alignment) u8 = null,

    const vtable: ColdSequentialReader.VTable = .{
        .read_range_alloc = readRangeAlloc,
        .read_range_into = readRangeInto,
        .read_ranges_into = readRangesInto,
        .release_scratch = releaseScratch,
        .deinit = deinitErased,
    };

    const Intent = enum { sequential, random };

    const OpenedFd = struct {
        fd: std.posix.fd_t,
        direct_io: bool,
    };

    fn openCold(path: []const u8) !OpenedFd {
        const regular_flags: std.posix.O = .{
            .ACCMODE = .RDONLY,
            .CLOEXEC = true,
        };
        if (comptime builtin.os.tag == .linux) {
            var direct_flags = regular_flags;
            direct_flags.DIRECT = true;
            if (std.posix.openat(std.posix.AT.FDCWD, path, direct_flags, 0)) |fd| {
                return .{ .fd = fd, .direct_io = true };
            } else |_| {
                // Some filesystems (notably tmpfs and network filesystems) do
                // not support O_DIRECT. Preserve availability with a buffered
                // descriptor whose pages are marked as one-shot below.
            }
        }
        return .{
            .fd = try std.posix.openat(std.posix.AT.FDCWD, path, regular_flags, 0),
            .direct_io = false,
        };
    }

    fn create(allocator: Allocator, path: []const u8, state: *NativeStorageState, intent: Intent) !ColdSequentialReader {
        if (comptime !supports_posix_fd_cache) return error.UnsupportedNativeStorageRuntime;

        var permit = try state.acquireFdPermit();
        defer permit.release();
        return try createWithPermit(allocator, path, &permit, intent);
    }

    fn createWithPermit(allocator: Allocator, path: []const u8, permit: *NativeFdPermit, intent: Intent) !ColdSequentialReader {
        if (comptime !supports_posix_fd_cache) return error.UnsupportedNativeStorageRuntime;
        const opened = try openCold(path);
        errdefer closeFd(opened.fd);

        switch (builtin.os.tag) {
            .macos, .ios, .tvos, .watchos, .visionos =>
            // This descriptor is maintenance-private, so F_NOCACHE cannot
            // alter foreground query reads through the shared descriptor cache.
            _ = std.posix.system.fcntl(opened.fd, std.posix.F.NOCACHE, @as(usize, 1)),
            .linux => if (!opened.direct_io) {
                _ = std.os.linux.fadvise(opened.fd, 0, 0, switch (intent) {
                    .sequential => std.os.linux.POSIX_FADV.SEQUENTIAL,
                    .random => std.os.linux.POSIX_FADV.RANDOM,
                });
                // Since Linux 6.3 NOREUSE tells the replacement algorithm that
                // these pages are maintenance-only. Older kernels safely treat
                // it as a no-op; unlike DONTNEED it cannot evict a foreground
                // mmap of the same immutable inode.
                _ = std.os.linux.fadvise(opened.fd, 0, 0, std.os.linux.POSIX_FADV.NOREUSE);
            },
            else => {},
        }

        const self = try allocator.create(NativeColdSequentialReader);
        self.* = .{
            .allocator = allocator,
            .fd_permit = permit.take(),
            .fd = opened.fd,
            .direct_io = .init(opened.direct_io),
        };
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn readRangeAlloc(ptr: *anyopaque, allocator: Allocator, offset: u64, len: usize) ![]u8 {
        const self: *NativeColdSequentialReader = @ptrCast(@alignCast(ptr));
        const out = try allocator.alloc(u8, len);
        errdefer allocator.free(out);
        try self.readInto(offset, out);
        return out;
    }

    fn readRangeInto(ptr: *anyopaque, offset: u64, out: []u8) !void {
        const self: *NativeColdSequentialReader = @ptrCast(@alignCast(ptr));
        return try self.readInto(offset, out);
    }

    fn readInto(self: *NativeColdSequentialReader, offset: u64, out: []u8) !void {
        if (out.len == 0) return;
        // Buffered scalar reads can fill the caller's destination directly.
        // Batch coalescing still uses the private scatter extent below.
        if (!self.direct_io.load(.acquire)) return try readAllAtOffset(self.fd, out, offset);
        const ranges = [1]ColdReadRange{.{ .offset = offset, .destination = out }};
        _ = try self.readRanges(&ranges);
    }

    fn readRangesInto(ptr: *anyopaque, ranges: []const ColdReadRange) !ColdReadStats {
        const self: *NativeColdSequentialReader = @ptrCast(@alignCast(ptr));
        return try self.readRanges(ranges);
    }

    fn releaseScratch(ptr: *anyopaque) void {
        const self: *NativeColdSequentialReader = @ptrCast(@alignCast(ptr));
        const locked = lockAtomic(&self.direct_mutex);
        defer if (locked) self.direct_mutex.unlock();
        if (self.direct_scratch) |scratch| self.allocator.free(scratch);
        self.direct_scratch = null;
    }

    fn ensureScratch(self: *NativeColdSequentialReader, required: usize) ![]align(direct_alignment) u8 {
        if (self.direct_scratch == null or self.direct_scratch.?.len < required) {
            const replacement = try self.allocator.alignedAlloc(
                u8,
                .fromByteUnits(direct_alignment),
                required,
            );
            if (self.direct_scratch) |scratch| self.allocator.free(scratch);
            self.direct_scratch = replacement;
        }
        return self.direct_scratch.?[0..required];
    }

    fn readRanges(self: *NativeColdSequentialReader, ranges: []const ColdReadRange) !ColdReadStats {
        var stats: ColdReadStats = .{};
        for (ranges) |range| stats.logical_bytes +|= range.destination.len;
        if (ranges.len == 0) return stats;

        // Buffered platforms can fill a singleton destination directly. Most
        // projection-build leaf batches touch a shard once, so forcing those
        // reads through the coalescing bounce buffer adds a copy without
        // creating a larger physical extent. O_DIRECT still needs the aligned
        // scratch path below.
        if (ranges.len == 1 and !self.direct_io.load(.acquire)) {
            const range = ranges[0];
            if (range.destination.len != 0) {
                try readAllAtOffset(self.fd, range.destination, range.offset);
                stats.physical_bytes = range.destination.len;
                stats.physical_reads = 1;
            }
            return stats;
        }

        // O_DIRECT requires aligned offsets, lengths, and destination buffers.
        // One reusable extent per descriptor coalesces the already sorted
        // projection stream. This avoids issuing and serializing one aligned
        // read for every small vector while retaining bounded scratch memory.
        const locked = lockAtomic(&self.direct_mutex);
        defer if (locked) self.direct_mutex.unlock();

        var start: usize = 0;
        while (start < ranges.len) {
            while (start < ranges.len and ranges[start].destination.len == 0) : (start += 1) {}
            if (start == ranges.len) break;
            const first_end = std.math.add(u64, ranges[start].offset, ranges[start].destination.len) catch
                return error.OutOfMemory;
            const logical_start = ranges[start].offset;
            var logical_end = first_end;
            var end = start + 1;
            while (end < ranges.len) : (end += 1) {
                const next = ranges[end];
                if (next.destination.len == 0) continue;
                if (next.offset < logical_start) return error.UnsortedColdReadRanges;
                const next_end = std.math.add(u64, next.offset, next.destination.len) catch return error.OutOfMemory;
                const permitted_end = std.math.add(u64, logical_end, max_coalesced_gap) catch std.math.maxInt(u64);
                const extent_bytes = next_end -| logical_start;
                if (next.offset > permitted_end or extent_bytes > max_coalesced_bytes) break;
                logical_end = @max(logical_end, next_end);
            }

            var read_start = logical_start;
            var read_end = logical_end;
            const direct = self.direct_io.load(.acquire);
            if (direct) {
                read_start -= read_start % direct_alignment;
                const padded_end = std.math.add(u64, read_end, direct_alignment - 1) catch return error.OutOfMemory;
                read_end = padded_end & ~@as(u64, direct_alignment - 1);
            }
            const read_len = std.math.cast(usize, read_end - read_start) orelse return error.OutOfMemory;
            const scratch = try self.ensureScratch(read_len);
            if (direct) {
                const actual = readOnceAtOffset(self.fd, scratch, read_start) catch |err| switch (err) {
                    error.InvalidArgument => blk: {
                        // A filesystem may accept O_DIRECT at open but impose a
                        // larger per-inode alignment. Keep the same coalesced
                        // logical extent when switching to the buffered
                        // fallback. Do not require alignment padding past EOF
                        // once the descriptor is buffered.
                        try self.disableDirectIo();
                        self.direct_io.store(false, .release);
                        const buffered_len = std.math.cast(usize, logical_end - read_start) orelse
                            return error.OutOfMemory;
                        try readAllAtOffset(self.fd, scratch[0..buffered_len], read_start);
                        break :blk buffered_len;
                    },
                    else => return err,
                };
                if (actual < logical_end - read_start) return error.EndOfStream;
                stats.physical_bytes +|= actual;
            } else {
                try readAllAtOffset(self.fd, scratch, read_start);
                stats.physical_bytes +|= read_len;
            }
            stats.physical_reads +|= 1;

            for (ranges[start..end]) |range| {
                if (range.destination.len == 0) continue;
                const relative = std.math.cast(usize, range.offset - read_start) orelse return error.OutOfMemory;
                const relative_end = std.math.add(usize, relative, range.destination.len) catch return error.OutOfMemory;
                if (relative_end > scratch.len) return error.EndOfStream;
                @memcpy(range.destination, scratch[relative..relative_end]);
            }
            start = end;
        }
        return stats;
    }

    fn disableDirectIo(self: *NativeColdSequentialReader) !void {
        if (comptime builtin.os.tag != .linux) return;
        var flags: usize = while (true) {
            const rc = std.posix.system.fcntl(self.fd, std.posix.F.GETFL, @as(usize, 0));
            switch (std.posix.errno(rc)) {
                .SUCCESS => break @intCast(rc),
                .INTR => continue,
                else => |err| return std.posix.unexpectedErrno(err),
            }
        };
        flags &= ~(@as(usize, 1) << @bitOffsetOf(std.posix.O, "DIRECT"));
        while (true) {
            const rc = std.posix.system.fcntl(self.fd, std.posix.F.SETFL, flags);
            switch (std.posix.errno(rc)) {
                .SUCCESS => {
                    _ = std.os.linux.fadvise(self.fd, 0, 0, std.os.linux.POSIX_FADV.NOREUSE);
                    return;
                },
                .INTR => continue,
                else => |err| return std.posix.unexpectedErrno(err),
            }
        }
    }

    fn deinitErased(ptr: *anyopaque) void {
        const self: *NativeColdSequentialReader = @ptrCast(@alignCast(ptr));
        if (self.direct_scratch) |scratch| self.allocator.free(scratch);
        closeFd(self.fd);
        self.fd_permit.release();
        const allocator = self.allocator;
        allocator.destroy(self);
    }
};

// Ordered, evictable hints only. Never pin pages or alter writeback barriers.
// Every drain discards only its own window, including when an entry spans drains.
const StreamEdges = struct {
    const Range = struct { start: usize, end: usize };
    keep: std.ArrayList(Range) = .empty,
    remaining: usize = AtomicWriteSink.stream_edge_budget,
    advised: usize = 0,
    cursor: usize = 0,
    drained: usize = 0,

    reserved: usize = 0,

    fn reserve(self: *StreamEdges, records: u64, page: usize) void {
        // Two pages per record bounds a pair of aligned metadata fields.
        // Adjacent fields often share a page. The caller releases the
        // reservation before emitting those records.
        self.reserved = @intCast(@min(self.remaining, records *| 2 *| page));
    }

    fn note(self: *StreamEdges, alloc: Allocator, offset: usize, size: usize, edge: usize, page: usize) void {
        if (size == 0 or edge == 0 or self.remaining -| self.reserved < page) return;
        const end = offset +| size;
        if (end > std.math.maxInt(usize) - page) return;
        const n = @min(edge, size);
        for ([_]usize{ offset, end - n }) |pos| {
            const start = std.mem.alignBackward(usize, pos, page);
            const stop = std.mem.alignForward(usize, pos + n, page);
            if (self.keep.items.len > self.cursor) {
                const last = &self.keep.items[self.keep.items.len - 1];
                if (start <= last.end) {
                    const extra = stop -| last.end;
                    if (extra > self.remaining -| self.reserved) return;
                    last.end += extra;
                    self.remaining -= extra;
                    self.advised += extra;
                    continue;
                }
            }
            if (stop - start > self.remaining -| self.reserved) return;
            self.keep.append(alloc, .{ .start = start, .end = stop }) catch {
                self.remaining = 0;
                return;
            };
            self.remaining -= stop - start;
            self.advised += stop - start;
        }
    }

    fn nextDiscard(self: *StreamEdges, limit: usize) ?Range {
        while (self.drained < limit) {
            const start = self.drained;
            if (self.cursor < self.keep.items.len) {
                const r = self.keep.items[self.cursor];
                if (r.start <= start) {
                    self.drained = @min(limit, @max(start, r.end));
                    if (r.end <= limit) self.cursor += 1;
                    continue;
                }
                self.drained = @min(limit, r.start);
            } else self.drained = limit;
            return .{ .start = start, .end = self.drained };
        }
        return null;
    }
};

test "checkpoint patch window preserves singleton metadata after a large node stream" {
    const alloc = std.testing.allocator;
    const page = 4096;
    const count = 7470;
    for ([_]bool{ false, true }) |protect| {
        var edges: StreamEdges = .{};
        defer edges.keep.deinit(alloc);
        const budget = edges.remaining;
        if (protect) edges.reserve(count, page);
        for (0..count) |i| edges.note(alloc, i * 8192, 8192, page, page);
        const offset = count * 8192;
        while (edges.nextDiscard(offset) != null) {}
        if (!protect) try std.testing.expectEqual(budget, edges.advised);
        edges.reserve(0, page);
        // Model contiguous singleton directories with 64-byte alignment
        // and a 52-byte index trailer. Never allocate the 1 GiB payload.
        const stride = 32 * page + 64;
        for (0..count) |i| edges.note(alloc, offset + i * stride, stride - 12, 64, page);
        try std.testing.expect(edges.advised <= budget);
        var covered: usize = 0;
        var cursor: usize = edges.cursor;
        for (0..count) |i| {
            const first = offset + i * stride;
            for ([_]usize{ first, first + stride - 13 }) |pos| {
                while (cursor < edges.keep.items.len and edges.keep.items[cursor].end <= pos) cursor += 1;
                if (cursor < edges.keep.items.len and edges.keep.items[cursor].start <= pos) covered += 1;
            }
        }
        try std.testing.expectEqual(@as(usize, if (protect) 2 * count else 0), covered);
    }
    var small: StreamEdges = .{ .remaining = 4 * page };
    defer small.keep.deinit(alloc);
    small.reserve(1, page);
    small.note(alloc, 0, page * 3, page * 3, page);
    try std.testing.expectEqual(0, small.advised);
    small.note(alloc, 0, 2 * page, page, page);
    try std.testing.expectEqual(2 * page, small.advised);
    small.reserve(std.math.maxInt(u64), page);
    try std.testing.expectEqual(small.remaining, small.reserved);
}

test "checkpoint patch window retains bounded stream edges across drains" {
    var edges: StreamEdges = .{ .remaining = 4 * 4096 };
    defer edges.keep.deinit(std.testing.allocator);
    // Header straddles page 1, footer straddles page 5.
    edges.note(std.testing.allocator, 4096 - 16, 4 * 4096 + 32, 64, 4096);
    try std.testing.expectEqual(0, edges.remaining);
    try std.testing.expectEqual(4 * 4096, edges.advised);
    edges.note(std.testing.allocator, 7 * 4096, 4096, 64, 4096);
    try std.testing.expectEqual(null, edges.nextDiscard(4096));
    try std.testing.expectEqual(StreamEdges.Range{ .start = 8192, .end = 4 * 4096 }, edges.nextDiscard(5 * 4096).?);
    try std.testing.expectEqual(null, edges.nextDiscard(5 * 4096));
    try std.testing.expectEqual(StreamEdges.Range{ .start = 6 * 4096, .end = 8 * 4096 }, edges.nextDiscard(8 * 4096).?);
    try std.testing.expectEqual(null, edges.nextDiscard(8 * 4096));
}

const NativeAtomicWriteSink = struct {
    edges: StreamEdges = .{},

    allocator: Allocator,
    state: *NativeStorageState,
    fd_permit: NativeFdPermit,
    final_path: []u8,
    tmp_path: []u8,
    fd: std.posix.fd_t,
    bytes_written: usize = 0,
    cache_intent: AtomicWriteCacheIntent = .normal,
    last_writeback_bytes: usize = 0,
    file_sync: ?std.Io.Future(anyerror!void) = null,

    fn discardCleanPages(self: *NativeAtomicWriteSink, final: bool) void {
        if (self.edges.keep.items.len == 0) {
            _ = std.os.linux.fadvise(self.fd, 0, if (final) 0 else @intCast(self.bytes_written), std.os.linux.POSIX_FADV.DONTNEED);
            self.edges.drained = self.bytes_written;
            return;
        }
        while (self.edges.nextDiscard(self.bytes_written)) |r|
            _ = std.os.linux.fadvise(self.fd, @intCast(r.start), @intCast(r.end - r.start), std.os.linux.POSIX_FADV.DONTNEED);
    }

    fn create(allocator: Allocator, path: []const u8, state: *NativeStorageState) !AtomicWriteSink {
        if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) {
            // std.Io rename does not expose a write-through durability contract
            // on these targets. Fail before creating the temporary file rather
            // than acknowledge an atomic write whose namespace may be lost.
            return error.DurableAtomicRenameUnsupported;
        }

        var fd_permit = try state.acquireFdPermit();
        errdefer fd_permit.release();
        return try createWithPermit(allocator, path, state, &fd_permit);
    }

    fn createWithPermit(
        allocator: Allocator,
        path: []const u8,
        state: *NativeStorageState,
        permit: *NativeFdPermit,
    ) !AtomicWriteSink {
        if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) {
            return error.DurableAtomicRenameUnsupported;
        }
        if (!permit.active or permit.count != 1 or permit.state != state) return error.InvalidNativeFdPermit;

        const final_path = try allocator.dupe(u8, path);
        errdefer allocator.free(final_path);

        const tmp_path = try tempSiblingPath(allocator, path);
        errdefer allocator.free(tmp_path);

        const retained = try state.retain();
        errdefer retained.release();
        // Complete fallible allocations before creating the staging file.
        const self = try allocator.create(NativeAtomicWriteSink);
        errdefer allocator.destroy(self);
        const fd = try createAtomicWriteFdPosix(tmp_path);
        self.* = .{
            .allocator = allocator,
            .state = retained,
            .fd_permit = permit.take(),
            .final_path = final_path,
            .tmp_path = tmp_path,
            .fd = fd,
        };
        return .{
            .ptr = self,
            .vtable = &native_atomic_write_sink_vtable,
        };
    }

    fn deinit(self: *NativeAtomicWriteSink) void {
        self.edges.keep.deinit(self.allocator);
        if (self.fd >= 0) closeFd(self.fd);
        self.fd_permit.release();
        self.state.release();
        self.allocator.free(self.final_path);
        self.allocator.free(self.tmp_path);
        self.allocator.destroy(self);
    }

    fn len(ptr: *anyopaque) usize {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        return self.bytes_written;
    }

    fn appendSlice(ptr: *anyopaque, bytes: []const u8) !void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (self.cache_intent == .normal) {
            try writeAllAtOffset(self.fd, bytes, @intCast(self.bytes_written));
            self.bytes_written += bytes.len;
            return;
        }

        // Callers are allowed to hand the sink an entire multi-gigabyte
        // immutable block.  Chunk here, below that API boundary, so the dirty
        // writeback window cannot accidentally depend on their buffering.
        var consumed: usize = 0;
        while (consumed < bytes.len) {
            const since_drain = self.bytes_written - self.last_writeback_bytes;
            const until_drain = self.cache_intent.writebackWindow() - since_drain;
            const chunk_len = @min(bytes.len - consumed, until_drain);
            try writeAllAtOffset(self.fd, bytes[consumed..][0..chunk_len], @intCast(self.bytes_written));
            self.bytes_written += chunk_len;
            consumed += chunk_len;
            if (self.bytes_written - self.last_writeback_bytes == self.cache_intent.writebackWindow()) {
                try fs_paths.syncFileFdPortable(self.fd);
                self.last_writeback_bytes = self.bytes_written;
                if (builtin.os.tag == .linux and self.cache_intent.discardClean()) {
                    self.discardCleanPages(false);
                }
            }
        }
    }

    fn writeAt(ptr: *anyopaque, offset: usize, bytes: []const u8) !void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (offset > self.bytes_written or bytes.len > self.bytes_written - offset) return error.InvalidAtomicWriteOffset;
        try writeAllAtOffset(self.fd, bytes, @intCast(offset));
    }

    fn crc32Prefix(ptr: *anyopaque, len_prefix: usize) !u32 {
        return crc32Range(ptr, 0, len_prefix);
    }

    fn crc32Range(ptr: *anyopaque, range_offset: usize, range_len: usize) !u32 {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (range_offset > self.bytes_written or range_len > self.bytes_written - range_offset) return error.InvalidAtomicWriteOffset;

        var crc = Crc32.init();
        var offset: usize = 0;
        var buf: [64 * 1024]u8 = undefined;
        while (offset < range_len) {
            const n = @min(buf.len, range_len - offset);
            try readAllAtOffset(self.fd, buf[0..n], @intCast(range_offset + offset));
            crc.update(buf[0..n]);
            offset += n;
        }
        return crc.final();
    }

    fn setCacheIntent(ptr: *anyopaque, intent: AtomicWriteCacheIntent) void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        self.cache_intent = intent;
        self.last_writeback_bytes = self.bytes_written;
        switch (builtin.os.tag) {
            .macos, .ios, .tvos, .watchos, .visionos => {
                const enabled: usize = if (intent.discardClean()) 1 else 0;
                // F_NOCACHE is advisory. Failure must not change durability or
                // make a portable storage implementation unusable.
                _ = std.posix.system.fcntl(self.fd, std.posix.F.NOCACHE, enabled);
                // Allow buffered writeback internally while still preventing
                // the completed one-pass output from polluting the file cache.
                // Without F_NODIRECT, macOS may turn F_NOCACHE into slow
                // synchronous direct writes.
                _ = std.posix.system.fcntl(self.fd, std.posix.F.NODIRECT, enabled);
            },
            .linux => {
                _ = std.os.linux.fadvise(self.fd, 0, 0, linuxWriteCacheAdvice(intent));
            },
            else => {},
        }
    }

    fn finish(ptr: *anyopaque) !void {
        try finishWithParentPolicy(ptr, true);
    }

    fn finishBeforeParentSync(ptr: *anyopaque) !void {
        try finishWithParentPolicy(ptr, false);
    }

    fn finishWithParentPolicy(ptr: *anyopaque, sync_parent: bool) !void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        defer self.deinit();

        if (self.file_sync) |*pending| {
            std.debug.assert(!sync_parent);
            pending.await(self.state.threaded.io()) catch |err| {
                self.discardTemporary();
                return err;
            };
        } else {
            self.syncAndClose() catch |err| {
                self.discardTemporary();
                return err;
            };
            // Keep the permit through any parent sync on the synchronous path.
        }

        self.state.invalidateRename(self.tmp_path, self.final_path);
        defer self.state.invalidateRename(self.tmp_path, self.final_path);
        renameAbsoluteDirectPosix(self.tmp_path, self.final_path) catch |err| {
            deleteFilePathPosix(self.tmp_path) catch {};
            return err;
        };
        if (sync_parent) try syncParentDirectoryPosix(self.final_path);
    }

    fn discardTemporary(self: *NativeAtomicWriteSink) void {
        self.state.invalidatePath(self.tmp_path);
        deleteFilePathPosix(self.tmp_path) catch {};
        self.state.invalidatePath(self.tmp_path);
    }

    fn syncAndClose(self: *NativeAtomicWriteSink) !void {
        defer {
            closeFd(self.fd);
            self.fd = -1;
        }
        try fs_paths.syncFileFdPortable(self.fd);
        if (self.cache_intent.discardClean() and builtin.os.tag == .linux)
            self.discardCleanPages(true);
    }

    fn syncCheckpointFile(self: *NativeAtomicWriteSink) anyerror!void {
        // Release admission independently of the checkpoint builder. It may
        // already be waiting for a descriptor to open the next shard.
        defer self.fd_permit.release();
        return self.syncAndClose();
    }

    // A separate store may be checkpointing for every active tenant. Bound
    // the additional sync workers across stores as well as per checkpoint.
    var checkpoint_sync_workers: std.atomic.Value(usize) = .init(0);
    fn syncOnWorker(self: *NativeAtomicWriteSink) anyerror!void {
        defer _ = checkpoint_sync_workers.fetchSub(1, .release);
        return self.syncCheckpointFile();
    }

    fn startFileSync(ptr: *anyopaque) void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        std.debug.assert(self.file_sync == null);
        // Only this inode's fsync and close leave the owner thread. Keep sink
        // allocation, rename, and all writer/manifest state on the builder.
        if (checkpoint_sync_workers.fetchAdd(1, .acquire) < 8) {
            if (self.state.threaded.io().concurrent(syncOnWorker, .{self})) |future| {
                self.file_sync = future;
                return;
            } else |_| {}
        }
        _ = checkpoint_sync_workers.fetchSub(1, .release);
        self.file_sync = .{ .any_future = null, .result = self.syncCheckpointFile() };
    }

    fn abort(ptr: *anyopaque) void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (self.file_sync) |*pending| pending.await(self.state.threaded.io()) catch {};
        if (self.fd >= 0) {
            closeFd(self.fd);
            self.fd = -1;
        }
        self.discardTemporary();
        self.deinit();
    }
};

const native_atomic_write_sink_vtable: AtomicWriteSink.VTable = .{
    .len = NativeAtomicWriteSink.len,
    .append_slice = NativeAtomicWriteSink.appendSlice,
    .write_at = NativeAtomicWriteSink.writeAt,
    .crc32_prefix = NativeAtomicWriteSink.crc32Prefix,
    .crc32_range = NativeAtomicWriteSink.crc32Range,
    .set_cache_intent = NativeAtomicWriteSink.setCacheIntent,
    .finish = NativeAtomicWriteSink.finish,
    .finish_before_parent_sync = NativeAtomicWriteSink.finishBeforeParentSync,
    .start_file_sync = NativeAtomicWriteSink.startFileSync,
    .abort = NativeAtomicWriteSink.abort,
};

fn syncParentDirectoryPosix(path: []const u8) !void {
    const parent_path = std.fs.path.dirname(path) orelse if (std.fs.path.isAbsolute(path)) "/" else ".";
    const parent_fd = try std.posix.openat(std.posix.AT.FDCWD, parent_path, .{
        .ACCMODE = .RDONLY,
        .DIRECTORY = true,
        .CLOEXEC = true,
    }, 0);
    defer closeFd(parent_fd);
    try fs_paths.syncDirectoryFdPortable(parent_fd);
}

pub const MemoryStorage = struct {
    allocator: Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    files: std.StringHashMapUnmanaged([]u8) = .empty,
    tick: u64 = 1,
    sync_contents_calls: u64 = 0,

    pub fn init(allocator: Allocator) MemoryStorage {
        return .{
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *MemoryStorage) void {
        var it = self.files.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.allocator.free(entry.value_ptr.*);
        }
        self.files.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn storage(self: *MemoryStorage) Storage {
        return .{
            .ptr = self,
            .vtable = &memory_vtable,
        };
    }
};

fn lockAtomic(mutex: *std.atomic.Mutex) bool {
    if (builtin.os.tag == .freestanding) return false;
    platform_sync.lockYielding(mutex);
    return true;
}

const memory_vtable: Storage.VTable = .{
    .checkpoint_lifetime = .caller_bound,
    .create_dir_path = memoryCreateDirPath,
    .read_file_alloc = memoryReadFileAlloc,
    .read_file_range_alloc = memoryReadFileRangeAlloc,
    .file_size = memoryFileSize,
    .read_file_trailer_alloc = memoryReadFileTrailerAlloc,
    .write_file_absolute = memoryWriteFileAbsolute,
    .append_file_absolute = memoryAppendFileAbsolute,
    .sync_contents_absolute = memorySyncFileContentsAbsolute,
    .sync_parent_absolute = memorySyncParentAbsolute,
    .rename_absolute = memoryRenameAbsolute,
    .delete_file_absolute = memoryDeleteFileAbsolute,
    .delete_tree = memoryDeleteTree,
    .list_file_names_alloc = memoryListFileNamesAlloc,
    .list_directory_names_alloc = memoryListDirectoryNamesAlloc,
    .now_ns = memoryNowNs,
    .rename_is_atomic = true,
};

test "private scratch requires a staging decision from the storage owner" {
    var memory = MemoryStorage.init(std.testing.allocator);
    defer memory.deinit();
    var adapter = memory_vtable;
    const storage: Storage = .{ .ptr = &memory, .vtable = &adapter };
    adapter.supports_native_path_locks = true;
    adapter.supports_host_path_generation_publication = true;
    try std.testing.expect(storage.privateScratchDirectory("virtual") == null);

    const Owner = struct {
        fn sibling(_: *anyopaque) ?[]const u8 {
            return "approved";
        }
        fn deny(_: *anyopaque) ?[]const u8 {
            return null;
        }
        fn unavailable(_: *const @import("antfly_runtime_abi").native_abi.CallContract, _: *const anyopaque, _: *const anyopaque, _: ?*anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            return @import("antfly_runtime_abi").error_abi.statusFromError(error.InvalidArgument);
        }
    };
    adapter.private_scratch_directory = Owner.sibling;
    try std.testing.expectEqualStrings("approved", storage.privateScratchDirectory("virtual").?);
    adapter.allow_scratch_fallback = true;
    var foreign = storage;
    foreign.boundary_dispatch = Owner.unavailable;
    try std.testing.expect(foreign.privateScratchDirectory("virtual") == null);
    adapter.private_scratch_directory = Owner.deny;
    try std.testing.expect(storage.privateScratchDirectory("virtual") == null);

    var io = IoStorage.init(std.testing.io);
    try std.testing.expectEqualStrings("host", io.storage().privateScratchDirectory("host").?);
    if (comptime builtin.os.tag != .freestanding) {
        var native = try NativeStorage.init(std.testing.allocator, .threaded);
        defer native.deinit();
        try std.testing.expectEqualStrings("host", native.storage().privateScratchDirectory("host").?);
    }
}

test "native path locking does not imply host generation publication" {
    var lock_only_vtable = memory_vtable;
    lock_only_vtable.supports_native_path_locks = true;
    var memory = MemoryStorage.init(std.testing.allocator);
    defer memory.deinit();
    const lock_only: Storage = .{ .ptr = &memory, .vtable = &lock_only_vtable };

    try std.testing.expect(lock_only.supportsNativePathLocks());
    try std.testing.expect(!lock_only.supportsHostPathGenerationPublication());
}

fn memoryCreateDirPath(_: *anyopaque, _: []const u8) !void {}

fn memoryListDirectoryNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();
    return listMapNamesAlloc(allocator, path, &self.files, true);
}

/// Shared directory inference for map-backed file services. This only matches
/// descendants below a separator boundary, never neighboring prefix names.
pub fn listMapNamesAlloc(allocator: Allocator, path: []const u8, files: anytype, directories: bool) ![][]u8 {
    const directory = std.mem.trimEnd(u8, path, "/");
    const prefix = try std.fmt.allocPrint(allocator, "{s}/", .{directory});
    defer allocator.free(prefix);
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(allocator);
    var names = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (names.items) |name| allocator.free(name);
        names.deinit(allocator);
    }
    var iterator = files.keyIterator();
    while (iterator.next()) |stored_path| {
        if (!std.mem.startsWith(u8, stored_path.*, prefix)) continue;
        const relative = stored_path.*[prefix.len..];
        const separator = std.mem.indexOfScalar(u8, relative, '/');
        if (directories != (separator != null)) continue;
        const name = relative[0..(separator orelse relative.len)];
        if (name.len == 0 or seen.contains(name)) continue;
        const owned = try allocator.dupe(u8, name);
        errdefer allocator.free(owned);
        try seen.put(allocator, owned, {});
        try names.append(allocator, owned);
    }
    return try names.toOwnedSlice(allocator);
}

fn memoryListFileNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();
    return listMapNamesAlloc(allocator, path, &self.files, false);
}

fn memoryReadFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    const stored = self.files.get(path) orelse return error.FileNotFound;
    if (stored.len > max_bytes) return error.FileTooBig;
    return try allocator.dupe(u8, stored);
}

fn memoryReadFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    const stored = self.files.get(path) orelse return error.FileNotFound;
    const start: usize = @intCast(offset);
    if (start > stored.len or stored.len - start < len) return error.EndOfStream;
    return try allocator.dupe(u8, stored[start .. start + len]);
}

fn memoryFileSize(ptr: *anyopaque, path: []const u8) !u64 {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    const stored = self.files.get(path) orelse return error.FileNotFound;
    return stored.len;
}

fn memoryReadFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    const stored = self.files.get(path) orelse return error.FileNotFound;
    if (stored.len < len) return error.EndOfStream;
    return .{
        .bytes = try allocator.dupe(u8, stored[stored.len - len ..]),
        .file_size = stored.len,
    };
}

fn memoryWriteFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    const owned_path = try self.allocator.dupe(u8, path);
    errdefer self.allocator.free(owned_path);
    const owned_contents = try self.allocator.dupe(u8, contents);
    errdefer self.allocator.free(owned_contents);

    const gop = try self.files.getOrPut(self.allocator, owned_path);
    if (gop.found_existing) {
        self.allocator.free(owned_path);
        self.allocator.free(gop.value_ptr.*);
        gop.value_ptr.* = owned_contents;
    } else {
        gop.value_ptr.* = owned_contents;
    }
}

fn memoryAppendFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool) !void {
    _ = sync;
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    if (self.files.getPtr(path)) |value_ptr| {
        const old = value_ptr.*;
        const joined = try self.allocator.alloc(u8, old.len + contents.len);
        errdefer self.allocator.free(joined);
        @memcpy(joined[0..old.len], old);
        @memcpy(joined[old.len..], contents);
        self.allocator.free(old);
        value_ptr.* = joined;
        return;
    }

    const owned_path = try self.allocator.dupe(u8, path);
    errdefer self.allocator.free(owned_path);
    const owned_contents = try self.allocator.dupe(u8, contents);
    errdefer self.allocator.free(owned_contents);
    try self.files.putNoClobber(self.allocator, owned_path, owned_contents);
}

fn memorySyncFileContentsAbsolute(ptr: *anyopaque, _: []const u8) !void {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();
    self.sync_contents_calls += 1;
}

fn memorySyncParentAbsolute(_: *anyopaque, _: []const u8) !void {}

fn memoryRenameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    if (!self.files.contains(old_path)) return error.FileNotFound;
    if (std.mem.eql(u8, old_path, new_path)) return;
    // Finish fallible preparation while both paths still own their bytes.
    // Removing the source guarantees capacity for one nonfallible insertion.
    const new_key = try self.allocator.dupe(u8, new_path);
    const removed = self.files.fetchRemove(old_path).?;
    const old_key = removed.key;
    const value = removed.value;
    const gop = self.files.getOrPutAssumeCapacity(new_key);
    if (gop.found_existing) {
        self.allocator.free(new_key);
        self.allocator.free(gop.value_ptr.*);
        gop.value_ptr.* = value;
    } else {
        gop.value_ptr.* = value;
    }
    self.allocator.free(old_key);
}

fn memoryDeleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    const removed = self.files.fetchRemove(path) orelse return error.FileNotFound;
    self.allocator.free(removed.key);
    self.allocator.free(removed.value);
}

fn memoryDeleteTree(ptr: *anyopaque, path: []const u8) !void {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();

    var doomed = std.ArrayListUnmanaged([]const u8).empty;
    defer doomed.deinit(self.allocator);

    var it = self.files.iterator();
    while (it.next()) |entry| {
        if (!pathContains(path, entry.key_ptr.*)) continue;
        try doomed.append(self.allocator, entry.key_ptr.*);
    }

    for (doomed.items) |doomed_key| {
        const removed = self.files.fetchRemove(doomed_key) orelse continue;
        self.allocator.free(removed.key);
        self.allocator.free(removed.value);
    }
}

fn memoryNowNs(ptr: *anyopaque) u64 {
    const self: *MemoryStorage = @ptrCast(@alignCast(ptr));
    const locked = lockAtomic(&self.mutex);
    defer if (locked) self.mutex.unlock();
    const current = self.tick;
    self.tick += 1;
    return current;
}

fn pathContains(prefix: []const u8, path: []const u8) bool {
    // Preserve the storage namespace's empty spelling for the absolute root.
    if (prefix.len == 0) return path.len == 0 or path[0] == '/';

    // Storage paths use '/' on every backend. Treat redundant trailing
    // separators as spelling aliases without allocating a normalized copy.
    // Keep one separator for the root so "/" contains every absolute path.
    var prefix_len = prefix.len;
    while (prefix_len > 1 and prefix[prefix_len - 1] == '/') prefix_len -= 1;
    const normalized = prefix[0..prefix_len];
    if (normalized.len == 1 and normalized[0] == '/') {
        return path.len > 0 and path[0] == '/';
    }
    if (!std.mem.startsWith(u8, path, normalized)) return false;
    if (path.len == normalized.len) return true;
    return path[normalized.len] == '/';
}

/// Accept only the canonical sibling spelling emitted by tempSiblingPath.
/// Directory owners must separately recognize the destination before unlink.
pub fn atomicSiblingTarget(name: []const u8) ?[]const u8 {
    const marker = std.mem.lastIndexOf(u8, name, ".tmp-") orelse return null;
    const nonce = name[marker + 5 ..];
    if (marker == 0 or nonce.len == 0 or nonce.len > 20 or (nonce.len > 1 and nonce[0] == '0')) return null;
    for (nonce) |byte| if (!std.ascii.isDigit(byte)) return null;
    _ = std.fmt.parseUnsigned(u64, nonce, 10) catch return null;
    return name[0..marker];
}

/// Only for a native writer holding the exclusive lease after recovery.
/// No data from an unpublished sibling is ever trusted as recovery input.
pub fn discardAtomicSiblings(io: std.Io, dir: std.Io.Dir, controls: []const []const u8) !void {
    var iter = dir.iterate();
    while (try iter.next(io)) |entry| {
        if (entry.kind != .file) continue;
        const target = atomicSiblingTarget(entry.name) orelse continue;
        for (controls) |control| {
            if (!std.mem.eql(u8, target, control)) continue;
            dir.deleteFile(io, entry.name) catch |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            };
            break;
        }
    }
}

fn tempSiblingPath(allocator: Allocator, path: []const u8) ![]u8 {
    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    return try std.fmt.allocPrint(allocator, "{s}.tmp-{d}", .{ path, nonce });
}

var atomic_write_nonce: CounterU64 = .init(0);
var test_fd_cache_pause_after_open: std.atomic.Value(bool) = .init(false);
var test_fd_cache_open_paused: std.atomic.Value(bool) = .init(false);
var test_fd_cache_release_after_open: std.atomic.Value(bool) = .init(false);

fn hashPath(path: []const u8) u64 {
    return std.hash.Wyhash.hash(0x6d3b7a1db6f9c24f, path);
}

fn namespacedPathHash(namespace: u64, path: []const u8) u64 {
    return std.hash.Wyhash.hash(namespace ^ 0x6d3b7a1db6f9c24f, path);
}

test "host storage delegates through callbacks" {
    var backing = MemoryStorage.init(std.testing.allocator);
    defer backing.deinit();

    const HostContext = struct {
        backing: *MemoryStorage,
        trailer_reads: usize = 0,
        content_syncs: usize = 0,
        parent_syncs: usize = 0,

        fn createDirPath(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().createDirPath(path);
        }

        fn readFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().readFileAlloc(allocator, path, max_bytes);
        }

        fn readFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().readFileRangeAlloc(allocator, path, offset, len);
        }

        fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().fileSize(path);
        }

        fn readFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !FileTrailer {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.trailer_reads += 1;
            return self.backing.storage().readFileTrailerAlloc(allocator, path, len);
        }

        fn writeFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().writeFileAbsolute(path, contents);
        }

        fn syncFileContentsAbsolute(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.content_syncs += 1;
            return self.backing.storage().syncFileContentsAbsolute(path);
        }

        fn syncParentAbsolute(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.parent_syncs += 1;
            return self.backing.storage().syncParentAbsolute(path);
        }

        fn renameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().renameAbsolute(old_path, new_path);
        }

        fn deleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().deleteFileAbsolute(path);
        }

        fn deleteTree(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().deleteTree(path);
        }

        fn nowNs(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().nowNs();
        }
    };

    const host_vtable: Storage.VTable = .{
        .create_dir_path = HostContext.createDirPath,
        .read_file_alloc = HostContext.readFileAlloc,
        .read_file_range_alloc = HostContext.readFileRangeAlloc,
        .file_size = HostContext.fileSize,
        .read_file_trailer_alloc = HostContext.readFileTrailerAlloc,
        .write_file_absolute = HostContext.writeFileAbsolute,
        .rename_absolute = HostContext.renameAbsolute,
        .delete_file_absolute = HostContext.deleteFileAbsolute,
        .delete_tree = HostContext.deleteTree,
        .now_ns = HostContext.nowNs,
    };

    var host_ctx = HostContext{ .backing = &backing };
    const host = HostStorage.init(&host_ctx, &host_vtable).storage();

    try host.createDirPath("/host");
    try host.writeFileAbsolute("/host/a.txt", "hello");
    const hello = try host.readFileAlloc(std.testing.allocator, "/host/a.txt", 32);
    defer std.testing.allocator.free(hello);
    try std.testing.expectEqualStrings("hello", hello);
    const ell = try host.readFileRangeAlloc(std.testing.allocator, "/host/a.txt", 1, 3);
    defer std.testing.allocator.free(ell);
    try std.testing.expectEqualStrings("ell", ell);
    var llo = try host.readFileTrailerAlloc(std.testing.allocator, "/host/a.txt", 3);
    defer llo.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("llo", llo.bytes);
    try std.testing.expectEqual(@as(u64, 5), llo.file_size);
    try std.testing.expectEqual(@as(usize, 1), host_ctx.trailer_reads);

    try host.renameAbsolute("/host/a.txt", "/host/b.txt");
    try std.testing.expectError(error.FileNotFound, host.readFileAlloc(std.testing.allocator, "/host/a.txt", 32));
    const renamed = try host.readFileAlloc(std.testing.allocator, "/host/b.txt", 32);
    defer std.testing.allocator.free(renamed);
    try std.testing.expectEqualStrings("hello", renamed);

    try host.writeFileAbsolute("/host/sub/c.txt", "world");
    try host.deleteTree("/host/sub");
    try std.testing.expectError(error.FileNotFound, host.readFileAlloc(std.testing.allocator, "/host/sub/c.txt", 32));

    try host.deleteFileAbsolute("/host/b.txt");
    try std.testing.expectError(error.FileNotFound, host.readFileAlloc(std.testing.allocator, "/host/b.txt", 32));

    const t0 = host.nowNs();
    const t1 = host.nowNs();
    try std.testing.expect(t1 > t0);
    try std.testing.expectError(
        error.DurableAtomicWriteUnsupported,
        host.beginAtomicWrite(std.testing.allocator, "/host/not-durable"),
    );
    try std.testing.expectError(
        error.DurableFileSyncUnsupported,
        host.syncFileContentsAbsolute("/host/not-durable"),
    );
    try std.testing.expectError(
        error.DurableDirectorySyncUnsupported,
        host.syncParentAbsolute("/host/not-durable"),
    );

    var durable_host_vtable = host_vtable;
    durable_host_vtable.sync_contents_absolute = HostContext.syncFileContentsAbsolute;
    const durable_host = HostStorage.init(&host_ctx, &durable_host_vtable).storage();
    try std.testing.expectError(
        error.DurableAtomicWriteUnsupported,
        durable_host.beginAtomicWrite(std.testing.allocator, "/host/not-atomic"),
    );
    try std.testing.expectError(
        error.DurableDirectorySyncUnsupported,
        durable_host.syncParentAbsolute("/host/not-parent-durable"),
    );
    try durable_host.appendFileAbsolute(std.testing.allocator, "/host/durable.log", "a", true);
    try durable_host.appendFileAbsolute(std.testing.allocator, "/host/durable.log", "b", true);
    try std.testing.expectEqual(@as(usize, 2), host_ctx.content_syncs);
    const durable_contents = try durable_host.readFileAlloc(std.testing.allocator, "/host/durable.log", 32);
    defer std.testing.allocator.free(durable_contents);
    try std.testing.expectEqualStrings("ab", durable_contents);

    var atomic_host_vtable = durable_host_vtable;
    atomic_host_vtable.sync_parent_absolute = HostContext.syncParentAbsolute;
    atomic_host_vtable.rename_is_atomic = true;
    const atomic_host = HostStorage.init(&host_ctx, &atomic_host_vtable).storage();
    var atomic_writer = try atomic_host.beginAtomicWrite(std.testing.allocator, "/host/atomic.bin");
    try atomic_writer.appendSlice("durable");
    try atomic_writer.finish();
    try std.testing.expectEqual(@as(usize, 3), host_ctx.content_syncs);
    try std.testing.expectEqual(@as(usize, 1), host_ctx.parent_syncs);
    const atomic_contents = try atomic_host.readFileAlloc(std.testing.allocator, "/host/atomic.bin", 32);
    defer std.testing.allocator.free(atomic_contents);
    try std.testing.expectEqualStrings("durable", atomic_contents);
}

test "storage range read future fallback waits and cancels" {
    var backing = MemoryStorage.init(std.testing.allocator);
    defer backing.deinit();

    const storage = backing.storage();
    try storage.writeFileAbsolute("/future/a.txt", "hello");

    var future = try storage.beginReadFileRangeAlloc(std.testing.allocator, "/future/a.txt", 1, 3);
    const bytes = try future.wait();
    defer std.testing.allocator.free(bytes);
    try std.testing.expectEqualStrings("ell", bytes);

    var canceled = try storage.beginReadFileRangeAlloc(std.testing.allocator, "/future/a.txt", 0, 5);
    canceled.cancel();
}

test "native range reads progress without concurrency capacity" {
    if (!supports_native_storage) return error.SkipZigTest;
    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    defer native.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{
        .async_limit = .nothing,
        .concurrent_limit = .nothing,
    });
    defer io_impl.deinit();
    const runtime = ReadRuntime.init(io_impl.io());
    var test_tmp = try TestDirectory.init("range-read-saturation");
    defer test_tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-payload", .{test_tmp.path()});
    defer native.storage().deleteFileAbsolute(path) catch {};
    try native.storage().writeFileAbsolute(path, "hello");

    var future = try NativeRangeReadFuture.create(runtime, native.state, std.testing.allocator, path, 1, 3);
    const bytes = try future.wait();
    defer std.testing.allocator.free(bytes);
    try std.testing.expectEqualStrings("ell", bytes);
    var canceled = try NativeRangeReadFuture.create(runtime, native.state, std.testing.allocator, path, 0, 5);
    canceled.cancel();
    var missing = try NativeRangeReadFuture.create(runtime, native.state, std.testing.allocator, "/nonexistent/antfly-range-read-saturation", 0, 1);
    try std.testing.expectError(error.FileNotFound, missing.wait());
}

test "cold sequential reader is isolated from foreground descriptor cache" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    defer native.deinit();

    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "/tmp/antfly-storage-cold-reader-{d}", .{atomic_write_nonce.fetchAdd(1, .monotonic)});
    defer native.storage().deleteFileAbsolute(path) catch {};
    try native.storage().writeFileAbsolute(path, "abcdefgh");

    const warm = try native.storage().readFileRangeAlloc(std.testing.allocator, path, 0, 1);
    std.testing.allocator.free(warm);
    const before = native.snapshotStats().fd_admitted_descriptors;
    var reader = try native.storage().beginColdSequentialRead(std.testing.allocator, path);
    try std.testing.expectEqual(before + 1, native.snapshotStats().fd_admitted_descriptors);

    const cold = try reader.readRangeAlloc(std.testing.allocator, 2, 4);
    defer std.testing.allocator.free(cold);
    try std.testing.expectEqualStrings("cdef", cold);

    // A normal read remains usable while the maintenance-private descriptor
    // carries its cold policy.
    const foreground = try native.storage().readFileRangeAlloc(std.testing.allocator, path, 0, 2);
    defer std.testing.allocator.free(foreground);
    try std.testing.expectEqualStrings("ab", foreground);

    reader.deinit();
    try std.testing.expectEqual(before, native.snapshotStats().fd_admitted_descriptors);

    var random_reader = try native.storage().beginColdRandomRead(std.testing.allocator, path);
    try std.testing.expectEqual(before + 1, native.snapshotStats().fd_admitted_descriptors);
    var random_buf: [3]u8 = undefined;
    try random_reader.readRangeInto(4, &random_buf);
    try std.testing.expectEqualStrings("efg", &random_buf);
    var first: [2]u8 = undefined;
    var second: [3]u8 = undefined;
    const batch_stats = try random_reader.readRangesInto(&.{
        .{ .offset = 0, .destination = &first },
        .{ .offset = 4, .destination = &second },
    });
    try std.testing.expectEqualStrings("ab", &first);
    try std.testing.expectEqualStrings("efg", &second);
    try std.testing.expectEqual(@as(u64, 5), batch_stats.logical_bytes);
    try std.testing.expectEqual(@as(u64, 1), batch_stats.physical_reads);
    try std.testing.expect(batch_stats.physical_bytes >= batch_stats.logical_bytes);
    random_reader.releaseScratch();
    try random_reader.readRangeInto(0, &first);
    try std.testing.expectEqualStrings("ab", &first);
    var singleton: [2]u8 = undefined;
    const singleton_stats = try random_reader.readRangesInto(&.{.{
        .offset = 2,
        .destination = &singleton,
    }});
    try std.testing.expectEqualStrings("cd", &singleton);
    try std.testing.expectEqual(@as(u64, 2), singleton_stats.logical_bytes);
    try std.testing.expectEqual(@as(u64, 1), singleton_stats.physical_reads);
    try std.testing.expect(singleton_stats.physical_bytes >= singleton_stats.logical_bytes);
    random_reader.deinit();
    try std.testing.expectEqual(before, native.snapshotStats().fd_admitted_descriptors);
}

test "windowed cold cursors release input admission before output work" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var pool = NativeStoragePool.initWithCapacityForTest(alloc, 4);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(alloc, .threaded, &pool);
    defer native.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/window-input", .{tmp.sub_path});
    defer alloc.free(input);
    const output = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/window-output", .{tmp.sub_path});
    defer alloc.free(output);
    try native.storage().writeFileAbsolute(input, "abcdefgh");
    const baseline = native.snapshotStats().fd_admitted_descriptors;
    var cursors: [32]ColdSequentialReader = undefined;
    var initialized: usize = 0;
    defer for (cursors[0..initialized]) |*cursor| cursor.deinit();
    for (&cursors) |*cursor| {
        cursor.* = try native.storage().beginWindowedColdRead(alloc, input);
        initialized += 1;
    }
    // A merge wider than the descriptor pool owns no input permits between
    // windows. Opening output cannot wait behind its own retained inputs.
    try std.testing.expectEqual(baseline, native.snapshotStats().fd_admitted_descriptors);
    // Directory creation itself needs two transient permits even when the
    // path exists. The old one-output-slot estimate deadlocked at this edge.
    try native.storage().createDirPath(std.fs.path.dirname(output).?);
    var sink = try native.storage().beginAtomicWrite(alloc, output);
    var sink_active = true;
    defer if (sink_active) sink.abort();
    const with_output = native.snapshotStats().fd_admitted_descriptors;
    for (&cursors) |*cursor| {
        var bytes: [4]u8 = undefined;
        try cursor.readRangeInto(2, &bytes);
        try std.testing.expectEqualStrings("cdef", &bytes);
        try std.testing.expectEqual(with_output, native.snapshotStats().fd_admitted_descriptors);
        try sink.appendSlice(&bytes);
    }
    var first: [2]u8 = undefined;
    var last: [2]u8 = undefined;
    const stats = try cursors[0].readRangesInto(&.{
        .{ .offset = 0, .destination = &first },
        .{ .offset = 6, .destination = &last },
    });
    try std.testing.expectEqualStrings("ab", &first);
    try std.testing.expectEqualStrings("gh", &last);
    try std.testing.expectEqual(@as(u64, 4), stats.logical_bytes);
    const owned = try cursors[0].readRangeAlloc(alloc, 1, 3);
    defer alloc.free(owned);
    try std.testing.expectEqualStrings("bcd", owned);
    try std.testing.expectError(error.EndOfStream, cursors[0].readRangeInto(8, &first));
    try std.testing.expectEqual(with_output, native.snapshotStats().fd_admitted_descriptors);
    sink_active = false;
    try sink.finish();
    try std.testing.expectEqual(baseline, native.snapshotStats().fd_admitted_descriptors);
}

test "cold reader group admission is atomic and releases failed opens" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var pool = NativeStoragePool.initWithCapacityForTest(alloc, 8);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(alloc, .threaded, &pool);
    defer native.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/group-read", .{tmp.sub_path});
    defer alloc.free(path);
    try native.storage().writeFileAbsolute(path, "payload");
    const baseline = native.snapshotStats().fd_admitted_descriptors;
    const first = (try native.storage().tryBeginColdRandomReads(alloc, &.{ path, path, path })).?;
    defer alloc.free(first);
    // A second complete set cannot fit. It must return immediately without
    // reserving any partial set, even while the first set remains retained.
    const held = native.snapshotStats().fd_admitted_descriptors;
    try std.testing.expect((try native.storage().tryBeginColdRandomReads(alloc, &.{ path, path, path, path })) == null);
    try std.testing.expectEqual(held, native.snapshotStats().fd_admitted_descriptors);
    for (first) |*reader| reader.deinit();
    try std.testing.expectEqual(baseline, native.snapshotStats().fd_admitted_descriptors);
    try std.testing.expectError(error.FileNotFound, native.storage().tryBeginColdRandomReads(alloc, &.{ path, "/missing-antfly-cold-group-file" }));
    try std.testing.expectEqual(baseline, native.snapshotStats().fd_admitted_descriptors);
}

test "cold sequential reader capacity preserves output and persistent admission" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 4);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();

    // Capacity four reserves two descriptors for lifetime locks and one for
    // the compaction output, leaving exactly one private input descriptor.
    try std.testing.expectEqual(@as(usize, 1), native.storage().coldSequentialReaderCapacity());
}

test "checkpoint patch window finished ranges are limited to undrained pages and decline under pressure" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var tmp = try TestDirectory.init("storage");
    defer tmp.cleanup();
    var native = try NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-output-{d}", .{ tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    var writer = try native.storage().beginAtomicWrite(alloc, path);
    defer writer.abort();
    writer.setCacheIntent(.cold_sequential);
    const page = std.heap.pageSize();
    const data = try alloc.alloc(u8, 4 * page);
    defer alloc.free(data);
    @memset(data, 1);
    try writer.appendSlice(data);
    const TestManager = struct { lifetimes: @import("../lifetime_memory.zig").Ledger };
    var manager: TestManager = .{ .lifetimes = .{ .retain_postings = true } };
    const opt: ?*TestManager = &manager;
    const sink: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
    sink.edges.drained = page;
    writer.retainCompletedRange(0, data.len + 1, opt, .postings);
    writer.retainCompletedRange(0, page, opt, .postings);
    manager.lifetimes.pressured.store(true, .monotonic);
    writer.retainCompletedRange(0, data.len, opt, .postings);
    try std.testing.expectEqual(0, writer.retainedEdgeBytes());
    manager.lifetimes.pressured.store(false, .monotonic);
    writer.retainCompletedRange(0, data.len - page, opt, .postings);
    try std.testing.expectEqual(2 * page, writer.retainedEdgeBytes());
    const discard = sink.edges.nextDiscard(data.len).?;
    try std.testing.expectEqual(3 * page, discard.start);
    try std.testing.expectEqual(data.len, discard.end);
    try writer.appendSlice(data);
    sink.edges.remaining = page;
    writer.retainCompletedRange(0, writer.len(), opt, .postings);
    try std.testing.expectEqual(3 * page, writer.retainedEdgeBytes());
    const older = sink.edges.nextDiscard(writer.len()).?;
    try std.testing.expectEqual(data.len, older.start);
    try std.testing.expectEqual(writer.len() - page, older.end);
    try std.testing.expectEqual(null, sink.edges.nextDiscard(writer.len()));
}

test "native atomic write sink bounds dirty cached sequential output" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var tmp = try TestDirectory.init("storage");
    defer tmp.cleanup();
    var native = try NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-cached-{d}", .{ tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    var writer = try native.storage().beginAtomicWrite(alloc, path);
    defer writer.abort();
    writer.setCacheIntent(.cached_sequential);
    const data = try alloc.alloc(u8, atomic_writeback_chunk + 1);
    defer alloc.free(data);
    @memset(data, 0);
    try writer.appendSlice(data);
    const sink: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
    try std.testing.expectEqual(atomic_writeback_chunk, sink.last_writeback_bytes);
    try std.testing.expectEqual(data.len, writer.len());
}

test "native atomic write sink small window preserves patches across drains" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var tmp = try TestDirectory.init("storage");
    defer tmp.cleanup();
    var native = try NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-drain-{d}", .{ tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    defer native.storage().deleteFileAbsolute(path) catch {};
    var writer = try native.storage().beginAtomicWrite(alloc, path);
    var active = true;
    defer if (active) writer.abort();
    writer.setCacheIntent(.cold_sequential_small);
    const window = 16 * 1024 * 1024;
    const data = try alloc.alloc(u8, 2 * window + 1);
    defer alloc.free(data);
    @memset(data, 0x5a);
    try writer.appendSlice(data[0..13]);
    try writer.appendSlice(data[13..]);
    const sink: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
    try std.testing.expectEqual(2 * window, sink.last_writeback_bytes);
    try writer.writeAt(window - 1, "AB");
    @memcpy(data[window - 1 ..][0..2], "AB");
    active = false;
    try writer.finish();
    try std.testing.expectEqual(data.len, try native.storage().fileSize(path));
    var buf: [64 * 1024]u8 = undefined;
    var off: usize = 0;
    while (off < data.len) {
        const len = @min(buf.len, data.len - off);
        try native.storage().readFileRangeInto(alloc, path, off, buf[0..len]);
        try std.testing.expectEqualSlices(u8, data[off..][0..len], buf[0..len]);
        off += len;
    }
}

test "native atomic write sink supports patching and crc before finish" {
    if (!supports_native_storage) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    defer native.deinit();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-atomic-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    defer native.storage().deleteFileAbsolute(path) catch {};

    var writer = try native.storage().beginAtomicWrite(std.testing.allocator, path);
    var active = true;
    defer if (active) writer.abort();
    writer.setCacheIntent(.cold_sequential);
    const native_writer: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
    try std.testing.expectEqual(AtomicWriteCacheIntent.cold_sequential, native_writer.cache_intent);
    if (supports_posix_fd_cache) {
        try std.testing.expectEqual(@as(usize, 1), native.snapshotStats().fd_admitted_descriptors);
    }

    try writer.appendSlice("hello _____");
    try writer.writeAt(6, "world");
    try std.testing.expectEqual(Crc32.hash("hello world"), try writer.crc32Prefix(writer.len()));

    active = false;
    try writer.finish();
    if (supports_posix_fd_cache) {
        try std.testing.expectEqual(@as(usize, 0), native.snapshotStats().fd_admitted_descriptors);
    }

    const written = try native.storage().readFileAlloc(std.testing.allocator, path, 64);
    defer std.testing.allocator.free(written);
    try std.testing.expectEqualStrings("hello world", written);
}

test "native storage retained runtime has a finite worker ceiling" {
    if (!supports_native_storage) return error.SkipZigTest;

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    defer native.deinit();
    try std.testing.expectEqual(
        std.Io.Limit.limited(threaded_io_limits.service),
        native.state.threaded.concurrent_limit,
    );
}

test "native fd cache hits reuse their path without allocation" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    var test_tmp = try TestDirectory.init("fd-hit");
    defer test_tmp.cleanup();
    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    defer native.deinit();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-cached-file", .{test_tmp.path()});
    defer native.storage().deleteFileAbsolute(path) catch {};
    try native.storage().writeFileAbsolute(path, "value");
    // The process-wide FD pool uses the page allocator. Exercise that shape,
    // and reject any allocation after the descriptor has been populated.
    var failing = std.testing.FailingAllocator.init(std.heap.page_allocator, .{});
    var cache = FdCache.init(failing.allocator(), 8);
    defer cache.deinit();
    const first = try cache.retain(1, std.testing.io, path);
    cache.release(std.testing.io, first);
    const before = failing.alloc_index;
    const started = @import("antfly_platform").time.monotonicNs();
    for (0..20000) |_| {
        const entry = try cache.retain(1, std.testing.io, path);
        cache.release(std.testing.io, entry);
    }
    std.debug.print("fd cache 20000 hits: {d} ns, {d} allocations\n", .{ @import("antfly_platform").time.monotonicNs() - started, failing.alloc_index - before });
    failing.fail_index = failing.alloc_index;
    const hit = try cache.retain(1, std.testing.io, path);
    cache.release(std.testing.io, hit);
    try std.testing.expectEqual(before, failing.alloc_index);
}

test "native fd cache retries an open that straddles a mutation fence" {
    if (!supports_posix_fd_cache or builtin.single_threaded) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 4);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-invalidation-race-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    defer native.storage().deleteFileAbsolute(path) catch {};
    try native.storage().writeFileAbsolute(path, "old");

    var replacement_buf: [288]u8 = undefined;
    const replacement_path = try std.fmt.bufPrint(&replacement_buf, "{s}.replacement", .{path});
    defer native.storage().deleteFileAbsolute(replacement_path) catch {};
    try native.storage().writeFileAbsolute(replacement_path, "new");

    // Model the first half of the mutation fence before the reader opens the
    // old inode. Only the matching post-rename fence can make this miss retry.
    native.state.invalidateRename(replacement_path, path);

    test_fd_cache_pause_after_open.store(true, .release);
    test_fd_cache_open_paused.store(false, .release);
    test_fd_cache_release_after_open.store(false, .release);
    defer {
        test_fd_cache_pause_after_open.store(false, .release);
        test_fd_cache_open_paused.store(false, .release);
        test_fd_cache_release_after_open.store(true, .release);
    }

    const Reader = struct {
        storage: Storage,
        path: []const u8,
        bytes: [3]u8 = undefined,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.storage.readFileRangeInto(std.heap.page_allocator, self.path, 0, &self.bytes) catch |err| {
                self.err = err;
            };
        }
    };
    var reader = Reader{ .storage = native.storage(), .path = path };
    var reader_future = std.Io.async(io, Reader.run, .{&reader});
    var reader_awaited = false;
    defer if (!reader_awaited) {
        test_fd_cache_release_after_open.store(true, .release);
        reader_future.await(io);
    };

    for (0..10_000) |_| {
        if (test_fd_cache_open_paused.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(test_fd_cache_open_paused.load(.acquire));

    try renameAbsoluteDirectPosix(replacement_path, path);
    native.state.invalidateRename(replacement_path, path);

    test_fd_cache_release_after_open.store(true, .release);
    reader_future.await(io);
    reader_awaited = true;
    try std.testing.expect(reader.err == null);
    try std.testing.expectEqualStrings("new", reader.bytes[0..]);
}

test "native fd cache invalidates a deleted tree spelled with trailing separators" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 8);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();

    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buf, "{s}-antfly-storage-tree-invalidation-{d}", .{ test_tmp.path(), nonce });
    defer native.storage().deleteTree(root) catch {};
    try native.storage().createDirPath(root);

    var path_buf: [288]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/cached.bin", .{root});
    try native.storage().writeFileAbsolute(path, "old");
    const cached = try native.storage().readFileRangeAlloc(std.testing.allocator, path, 0, 3);
    defer std.testing.allocator.free(cached);
    try std.testing.expectEqualStrings("old", cached);
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_cache_entries);

    var alias_buf: [288]u8 = undefined;
    const trailing_alias = try std.fmt.bufPrint(&alias_buf, "{s}///", .{root});
    try native.storage().deleteTree(trailing_alias);
    try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_cache_entries);
    try std.testing.expectError(
        error.FileNotFound,
        native.storage().readFileRangeAlloc(std.testing.allocator, path, 0, 3),
    );
}

test "path containment handles root and trailing separators" {
    try std.testing.expect(pathContains("/", "/tree/file"));
    try std.testing.expect(pathContains("/tree///", "/tree/file"));
    try std.testing.expect(pathContains("/tree///", "/tree"));
    try std.testing.expect(!pathContains("/tree///", "/treehouse/file"));
    try std.testing.expect(pathContains("", "/tree/file"));
    try std.testing.expect(!pathContains("", "relative/file"));
}

test "native atomic write finish retains admission through parent sync" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 4);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-atomic-admission-handoff-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    defer native.storage().deleteFileAbsolute(path) catch {};

    var writer = try native.storage().beginAtomicWrite(std.testing.allocator, path);
    var writer_active = true;
    defer if (writer_active) writer.abort();
    try writer.appendSlice("durable");

    // Fill the persistent class to the point where relinquishing the writer's
    // transient slot would make reacquisition fail. The closed data file and
    // parent-directory fsync are sequential users of that same admitted slot.
    const io = native.state.threaded.io();
    try pool.fd_cache.reservePersistentDescriptors(io, 2);
    var persistent_held = true;
    defer if (persistent_held) pool.fd_cache.releasePersistentDescriptors(io, 2);

    writer_active = false;
    try writer.finish();
    try std.testing.expectEqual(@as(usize, 2), pool.snapshotStats().fd_admitted_descriptors);

    pool.fd_cache.releasePersistentDescriptors(io, 2);
    persistent_held = false;
    const written = try native.storage().readFileAlloc(std.testing.allocator, path, 64);
    defer std.testing.allocator.free(written);
    try std.testing.expectEqualStrings("durable", written);
}

test "native atomic write sink cleans temporary file when content sync fails" {
    if (!supports_native_storage) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    defer native.deinit();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-atomic-sync-failure-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });
    defer native.storage().deleteFileAbsolute(path) catch {};

    var writer = try native.storage().beginAtomicWrite(std.testing.allocator, path);
    const impl: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
    const tmp_path = try std.testing.allocator.dupe(u8, impl.tmp_path);
    defer std.testing.allocator.free(tmp_path);
    try writer.appendSlice("uncommitted");

    closeFd(impl.fd);
    impl.fd = -1;
    try std.testing.expectError(error.InvalidFileDescriptor, writer.finish());

    try std.testing.expectError(
        error.FileNotFound,
        native.storage().fileSize(tmp_path),
    );
    try std.testing.expectError(
        error.FileNotFound,
        native.storage().fileSize(path),
    );
}

test "buffered atomic write sink supports overlapping writes and appends" {
    var backing = MemoryStorage.init(std.testing.allocator);
    defer backing.deinit();

    var writer = try backing.storage().beginAtomicWrite(std.testing.allocator, "/alias-safe.bin");
    var active = true;
    defer if (active) writer.abort();

    try writer.appendSlice("abcdef");
    const impl: *BufferedAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
    try writer.writeAt(2, impl.out.items[0..4]);
    try std.testing.expectEqualStrings("ababcd", impl.out.items);

    try writer.appendSlice(impl.out.items[1..5]);
    try std.testing.expectEqualStrings("ababcdbabc", impl.out.items);

    active = false;
    try writer.finish();

    const written = try backing.storage().readFileAlloc(std.testing.allocator, "/alias-safe.bin", 64);
    defer std.testing.allocator.free(written);
    try std.testing.expectEqualStrings("ababcdbabc", written);
}

test "native fd cache evicts to per-store budget" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, fallback_cached_native_fds);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();

    const base_nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    for (0..fallback_cached_native_fds + 8) |i| {
        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-fd-cache-{d}-{d}", .{ test_tmp.path(), base_nonce, i });
        try native.storage().writeFileAbsolute(path, "x");
        defer native.storage().deleteFileAbsolute(path) catch {};

        const bytes = try native.storage().readFileAlloc(std.testing.allocator, path, 8);
        defer std.testing.allocator.free(bytes);
        try std.testing.expectEqualStrings("x", bytes);
    }

    const stats = native.snapshotStats();
    try std.testing.expect(stats.fd_cache_entries <= stats.fd_admission_capacity);
    try std.testing.expectEqual(fallback_cached_native_fds, stats.fd_admission_capacity);
}

test "native fd admission reserves non-storage process capacity" {
    try std.testing.expectEqual(@as(usize, 4), nativeFdAdmissionCapacityForSoftLimit(8));
    try std.testing.expectEqual(@as(usize, 32), nativeFdAdmissionCapacityForSoftLimit(64));
    try std.testing.expectEqual(@as(usize, 128), nativeFdAdmissionCapacityForSoftLimit(256));
    try std.testing.expectEqual(@as(usize, 512), nativeFdAdmissionCapacityForSoftLimit(1024));
    try std.testing.expectEqual(unlimited_fd_admission_capacity, nativeFdAdmissionCapacityForSoftLimit(std.math.maxInt(u64)));
    try std.testing.expectEqual(unlimited_fd_admission_capacity, nativeFdAdmissionCapacityForSoftLimit(1_048_576));
}

test "backend runtime native fd pools share one process admission domain" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var first = NativeStoragePool.init(std.testing.allocator);
    defer first.deinit();
    var second = NativeStoragePool.init(std.testing.allocator);
    defer second.deinit();

    try std.testing.expectEqual(first.fd_cache, second.fd_cache);
    try std.testing.expectEqual(configuredNativeFdAdmissionCapacity(), first.snapshotStats().fd_admission_capacity);

    var first_storage = try NativeStorage.init(std.testing.allocator, .threaded);
    defer first_storage.deinit();
    var second_storage = try NativeStorage.init(std.testing.allocator, .threaded);
    defer second_storage.deinit();
    try std.testing.expectEqual(first_storage.state.fdCache(), second_storage.state.fdCache());
    try std.testing.expectEqual(first.fd_cache, first_storage.state.fdCache());
}

test "transient native writes wait before opening at descriptor capacity" {
    if (!supports_posix_fd_cache or builtin.single_threaded) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 2);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-transient-admission-{d}", .{ test_tmp.path(), nonce });
    defer native.storage().deleteFileAbsolute(path) catch {};

    var occupying_permit = try native.acquireFdPermit();
    var permit_active = true;
    defer if (permit_active) occupying_permit.release();

    const Worker = struct {
        storage: Storage,
        path: []const u8,
        failed: *std.atomic.Value(bool),

        fn run(self: *@This()) void {
            self.storage.writeFileAbsolute(self.path, "bounded") catch {
                self.failed.store(true, .release);
            };
        }
    };
    var failed = std.atomic.Value(bool).init(false);
    var worker = Worker{ .storage = native.storage(), .path = path, .failed = &failed };
    var future = std.Io.async(io, Worker.run, .{&worker});
    var future_awaited = false;
    defer if (!future_awaited) {
        if (permit_active) {
            occupying_permit.release();
            permit_active = false;
        }
        future.await(io);
    };

    for (0..10_000) |_| {
        if (pool.snapshotStats().fd_admission_waiters > 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_admitted_descriptors);
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_admission_waiters);

    occupying_permit.release();
    permit_active = false;
    future.await(io);
    future_awaited = true;
    try std.testing.expect(!failed.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_admitted_descriptors);
}

test "persistent path locks use reserved headroom under transient saturation" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 8);
    defer pool.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const held_descriptors = pool.fd_cache.ordinaryCapacity() - pool.fd_cache.persistent_reserve;
    try pool.fd_cache.reserveDescriptors(io, held_descriptors);
    defer pool.fd_cache.releaseDescriptors(io, held_descriptors);

    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-path-lock-admission-{d}", .{ test_tmp.path(), nonce });
    defer deleteFilePathPosix(path) catch {};

    var lock_file = try openNativePathLockFileWithCache(
        std.testing.allocator,
        path,
        .{ .create_if_missing = true },
        pool.fd_cache,
    );
    defer lock_file.close();
    const stats = pool.snapshotStats();
    try std.testing.expectEqual(held_descriptors + 1, stats.fd_admitted_descriptors);
    try std.testing.expectEqual(@as(usize, 1), stats.fd_persistent_descriptors);
    try std.testing.expectEqual(@as(usize, 2), stats.fd_persistent_reserve);
}

test "persistent path lock exhaustion fails without waiting" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 2);
    defer pool.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try pool.fd_cache.reservePersistentDescriptors(io, 2);
    defer pool.fd_cache.releasePersistentDescriptors(io, 2);

    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-path-lock-exhaustion-{d}", .{ test_tmp.path(), nonce });
    defer deleteFilePathPosix(path) catch {};

    try std.testing.expectError(
        error.PersistentDescriptorAdmissionExhausted,
        openNativePathLockFileWithCache(std.testing.allocator, path, .{ .create_if_missing = true }, pool.fd_cache),
    );
    const stats = pool.snapshotStats();
    try std.testing.expectEqual(@as(usize, 0), stats.fd_admission_waiters);
    try std.testing.expectEqual(@as(u64, 1), stats.fd_persistent_admission_failures);
}

test "transient admission fails fast when only persistent descriptors prevent progress" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 4);
    defer pool.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    // Two lifetime descriptors consume the transient ceiling after open
    // headroom is retained. No short-lived holder can wake an admission wait,
    // so a cache owner must be allowed to close an idle backend instead.
    try pool.fd_cache.reservePersistentDescriptors(io, 2);
    var persistent_held = true;
    defer if (persistent_held) pool.fd_cache.releasePersistentDescriptors(io, 2);
    try std.testing.expectError(
        error.PersistentDescriptorAdmissionExhausted,
        pool.fd_cache.reserveDescriptors(io, 1),
    );
    try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_admission_waiters);

    pool.fd_cache.releasePersistentDescriptors(io, 2);
    persistent_held = false;
    try pool.fd_cache.reserveDescriptors(io, 1);
    defer pool.fd_cache.releaseDescriptors(io, 1);
}

test "native fd cache keeps cold mappings out of the read working set" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var temp = try TestDirectory.init("mapping");
    defer temp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(alloc, 2);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(alloc, .threaded, &pool);
    defer native.deinit();
    const storage = native.storage();
    const hot = try std.fmt.allocPrint(alloc, "{s}-hot", .{temp.path()});
    defer alloc.free(hot);
    const cold = try std.fmt.allocPrint(alloc, "{s}-cold", .{temp.path()});
    defer alloc.free(cold);
    try storage.writeFileAbsolute(hot, "hot");
    try storage.writeFileAbsolute(cold, "cold");

    var bytes: [3]u8 = undefined;
    try storage.readFileRangeInto(alloc, hot, 0, &bytes);
    try std.testing.expectEqualStrings("hot", &bytes);
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_cache_entries);

    var cold_map = try storage.mapImmutableArtifact(alloc, cold);
    defer cold_map.deinit();
    try std.testing.expectEqualStrings("cold", cold_map.bytes);
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_admitted_descriptors);
    var hot_map = try storage.mapImmutableArtifact(alloc, hot);
    defer hot_map.deinit();
    try std.testing.expectEqualStrings("hot", hot_map.bytes);
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_cache_entries);

    const cache = native.state.fdCache();
    for ([_][]const u8{ cold, hot }) |path| {
        const shard = cache.shardForHash(namespacedPathHash(native.state.cache_namespace, path));
        const epoch = FdCache.mappingEpoch(shard);
        var fresh = try storage.mapFreshImmutableArtifact(alloc, path, .preserve_cached);
        defer fresh.deinit();
        try std.testing.expectEqual(epoch, FdCache.mappingEpoch(shard));
        try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_cache_entries);
    }

    var positional: [4]u8 = undefined;
    try std.testing.expect(try cold_map.try_read_into.?(cold_map.context.?, 0, &positional));
    try std.testing.expectEqualStrings("cold", &positional);
    try std.testing.expectEqual(@as(usize, 2), pool.snapshotStats().fd_cache_entries);
}

test "native fd cache preserves saturated positional readers during cold mappings" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var temp = try TestDirectory.init("mapping-saturated");
    defer temp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(alloc, 8);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(alloc, .threaded, &pool);
    defer native.deinit();
    const storage = native.storage();
    const hot_count = pool.fd_cache.ordinaryCapacity() - pool.fd_cache.persistent_reserve;
    const hot = try alloc.alloc([]u8, hot_count);
    defer alloc.free(hot);
    var created: usize = 0;
    defer for (hot[0..created]) |path| alloc.free(path);
    for (hot, 0..) |*path, i| {
        path.* = try std.fmt.allocPrint(alloc, "{s}-hot-{d}", .{ temp.path(), i });
        created += 1;
        try storage.writeFileAbsolute(path.*, "hot");
    }
    const cold = try std.fmt.allocPrint(alloc, "{s}-cold", .{temp.path()});
    defer alloc.free(cold);
    try storage.writeFileAbsolute(cold, "cold");
    var bytes: [3]u8 = undefined;
    for (hot) |path| try storage.readFileRangeInto(alloc, path, 0, &bytes);

    const saturated = pool.snapshotStats();
    try std.testing.expectEqual(hot_count, saturated.fd_cache_entries);
    try std.testing.expectEqual(hot_count, saturated.fd_admitted_descriptors);

    // A failed open must also release the mapping slot.
    const missing = try std.fmt.allocPrint(alloc, "{s}-missing", .{temp.path()});
    defer alloc.free(missing);
    try std.testing.expectError(error.FileNotFound, storage.mapImmutableArtifact(alloc, missing));
    for (0..3) |_| {
        var artifact = try storage.mapDirectImmutableArtifact(alloc, cold);
        defer artifact.deinit();
        try std.testing.expectEqualStrings("cold", artifact.bytes);
        try std.testing.expectEqual(hot_count, pool.snapshotStats().fd_cache_entries);
        try std.testing.expectEqual(hot_count, pool.snapshotStats().fd_admitted_descriptors);
    }
}

test "native fd cache rejects mismatched layouts" {
    if (comptime !shared_fd_cache_supported) return error.SkipZigTest;
    const A = extern struct { admitted: usize, persistent: usize };
    const B = extern struct { persistent: usize, admitted: usize };
    try std.testing.expect(comptime fdCacheTypeLayout(A, 1) != fdCacheTypeLayout(B, 1));

    const cache = processNativeFdCache();
    const incompatible = antfly_platform_native_fd_cache_v2(comptime fdCacheLayout() ^ 1, &initProcessNativeFdCache, &discardProcessNativeFdCache);
    try std.testing.expect(incompatible == null);
    try std.testing.expectEqual(cache, processNativeFdCache());
}

test "native fd pressure reports an unstarted append and permits retry" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    const alloc = std.testing.allocator;
    var temp = try TestDirectory.init("storage");
    defer temp.cleanup();
    const path = temp.path();

    var pool = NativeStoragePool.initWithCapacityForTest(alloc, 4);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(alloc, .threaded, &pool);
    defer native.deinit();
    const storage = native.storage();
    try storage.appendFileAbsolute(alloc, path, "before", true);

    try pool.fd_cache.reservePersistentDescriptors(std.testing.io, 2);
    var held = true;
    defer if (held) pool.fd_cache.releasePersistentDescriptors(std.testing.io, 2);
    var may_have_appended: bool = undefined;
    try std.testing.expectError(
        error.PersistentDescriptorAdmissionExhausted,
        storage.appendFileAbsoluteChecked(alloc, path, " after", true, &may_have_appended),
    );
    try std.testing.expect(!may_have_appended);
    pool.fd_cache.releasePersistentDescriptors(std.testing.io, 2);
    held = false;

    try storage.appendFileAbsoluteChecked(alloc, path, " after", true, &may_have_appended);
    const bytes = try storage.readFileAlloc(alloc, path, 100);
    defer alloc.free(bytes);
    try std.testing.expectEqualStrings("before after", bytes);
}

test "persistent path locks honor an explicitly configured pool" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 2);
    defer pool.deinit();
    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var first_buf: [std.fs.max_path_bytes]u8 = undefined;
    const first_path = try std.fmt.bufPrint(&first_buf, "{s}-antfly-storage-configured-lock-pool-{d}-first", .{ test_tmp.path(), nonce });
    defer deleteFilePathPosix(first_path) catch {};
    var second_buf: [std.fs.max_path_bytes]u8 = undefined;
    const second_path = try std.fmt.bufPrint(&second_buf, "{s}-antfly-storage-configured-lock-pool-{d}-second", .{ test_tmp.path(), nonce });
    defer deleteFilePathPosix(second_path) catch {};

    var first = try openNativePathLockFileWithPool(
        std.testing.allocator,
        first_path,
        .{ .create_if_missing = true },
        &pool,
    );
    defer first.close();
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_persistent_descriptors);
    try std.testing.expectError(
        error.PersistentDescriptorAdmissionExhausted,
        openNativePathLockFileWithPool(
            std.testing.allocator,
            second_path,
            .{ .create_if_missing = true },
            &pool,
        ),
    );
}

test "persistent locks consume reserved headroom without stranding transient capacity" {
    if (!supports_posix_fd_cache) return error.SkipZigTest;

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 43);
    defer pool.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    // Model nineteen open backends (root + WAL locks each). The original
    // fixed-reserve calculation capped transient admission at 37 and would
    // wait forever here despite four unused aggregate slots.
    try pool.fd_cache.reservePersistentDescriptors(io, 38);
    defer pool.fd_cache.releasePersistentDescriptors(io, 38);
    try std.testing.expect(pool.fd_cache.makeCapacityAvailable(2));
    try pool.fd_cache.reserveDescriptors(io, 2);
    defer pool.fd_cache.releaseDescriptors(io, 2);

    // The dynamic transient ceiling still preserves the exact two-descriptor
    // peak required to open the next lifetime path lock.
    try pool.fd_cache.reservePersistentDescriptors(io, 2);
    defer pool.fd_cache.releasePersistentDescriptors(io, 2);
    const stats = pool.snapshotStats();
    try std.testing.expectEqual(@as(usize, 42), stats.fd_admitted_descriptors);
    try std.testing.expectEqual(@as(usize, 40), stats.fd_persistent_descriptors);
    try std.testing.expectEqual(@as(usize, 5), stats.fd_persistent_reserve);
}

test "shared native fd cache blocks before opening more than 64 files across stores" {
    if (!supports_posix_fd_cache or builtin.single_threaded) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    const capacity = 64;
    const worker_count = capacity + 8;
    const store_count = 3;
    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, capacity);
    defer pool.deinit();
    const transient_capacity = pool.fd_cache.ordinaryCapacity() - pool.fd_cache.persistent_reserve;
    var stores: [store_count]NativeStorage = undefined;
    var stores_initialized: usize = 0;
    defer while (stores_initialized > 0) {
        stores_initialized -= 1;
        stores[stores_initialized].deinit();
    };
    for (&stores) |*native| {
        native.* = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
        stores_initialized += 1;
    }

    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var paths: [worker_count][std.fs.max_path_bytes]u8 = undefined;
    var path_lens: [worker_count]usize = undefined;
    for (0..worker_count) |i| {
        const path = try std.fmt.bufPrint(&paths[i], "{s}-antfly-storage-shared-fd-cache-{d}-{d}", .{ test_tmp.path(), nonce, i });
        path_lens[i] = path.len;
        try stores[i % store_count].storage().writeFileAbsolute(path, "x");
    }
    defer for (0..worker_count) |i| stores[i % store_count].storage().deleteFileAbsolute(paths[i][0..path_lens[i]]) catch {};

    const Worker = struct {
        cache: *FdCache,
        namespace: u64,
        io: std.Io,
        path: []const u8,
        release_all: *std.Io.Event,
        acquired: *std.atomic.Value(usize),
        failures: *std.atomic.Value(usize),

        fn run(self: *@This()) void {
            const entry = self.cache.retain(self.namespace, self.io, self.path) catch {
                _ = self.failures.fetchAdd(1, .monotonic);
                return;
            };
            _ = self.acquired.fetchAdd(1, .release);
            self.release_all.waitUncancelable(self.io);
            self.cache.release(self.io, entry);
        }
    };

    // Every task intentionally holds a lease or waits in descriptor admission.
    // Give the threaded test executor one slot per task so the harness itself
    // cannot become the bottleneck before the >64 contention point is reached.
    // Keep the platform's default stack size: the linked test graph's static
    // TLS can exceed a hand-picked 512 KiB stack on glibc (pthread EINVAL).
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{
        .async_limit = .limited(worker_count),
    });
    defer io_impl.deinit();
    const io = io_impl.io();
    var release_all: std.Io.Event = .unset;
    var acquired = std.atomic.Value(usize).init(0);
    var failures = std.atomic.Value(usize).init(0);
    var workers: [worker_count]Worker = undefined;
    var group = std.Io.Group.init;
    var group_awaited = false;
    defer if (!group_awaited) {
        release_all.set(io);
        group.await(io) catch {};
    };
    for (0..worker_count) |i| {
        workers[i] = .{
            .cache = stores[i % store_count].state.fdCache(),
            .namespace = stores[i % store_count].state.cache_namespace,
            .io = io,
            .path = paths[i][0..path_lens[i]],
            .release_all = &release_all,
            .acquired = &acquired,
            .failures = &failures,
        };
        group.async(io, Worker.run, .{&workers[i]});
    }

    for (0..10_000) |_| {
        if (acquired.load(.acquire) == transient_capacity and pool.snapshotStats().fd_admission_waiters > 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const blocked_stats = pool.snapshotStats();
    try std.testing.expectEqual(transient_capacity, acquired.load(.acquire));
    try std.testing.expectEqual(transient_capacity, blocked_stats.fd_cache_entries);
    try std.testing.expectEqual(transient_capacity, blocked_stats.fd_admitted_descriptors);
    try std.testing.expect(blocked_stats.fd_admission_waiters > 0);
    try std.testing.expect(blocked_stats.fd_admission_waits > 0);

    release_all.set(io);
    try group.await(io);
    group_awaited = true;
    try std.testing.expectEqual(@as(usize, 0), failures.load(.acquire));
    try std.testing.expect(pool.snapshotStats().fd_cache_entries <= capacity);
}

test "weighted native fd admission preserves FIFO progress" {
    if (!supports_posix_fd_cache or builtin.single_threaded) return error.SkipZigTest;

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 3);
    defer pool.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try pool.fd_cache.reserveDescriptors(io, 3);
    var held_descriptors: usize = 3;
    defer pool.fd_cache.releaseDescriptors(io, held_descriptors);

    const Worker = struct {
        cache: *FdCache,
        io: std.Io,
        count: usize,
        acquired: *std.atomic.Value(bool),
        release_gate: ?*std.Io.Event,

        fn run(self: *@This()) void {
            self.cache.reserveDescriptors(self.io, self.count) catch return;
            self.acquired.store(true, .release);
            if (self.release_gate) |gate| gate.waitUncancelable(self.io);
            self.cache.releaseDescriptors(self.io, self.count);
        }
    };

    var large_acquired = std.atomic.Value(bool).init(false);
    var small_acquired = std.atomic.Value(bool).init(false);
    var release_large: std.Io.Event = .unset;
    var large = Worker{
        .cache = pool.fd_cache,
        .io = io,
        .count = 2,
        .acquired = &large_acquired,
        .release_gate = &release_large,
    };
    var large_future = std.Io.async(io, Worker.run, .{&large});
    var large_awaited = false;
    defer if (!large_awaited) {
        release_large.set(io);
        large_future.await(io);
    };
    for (0..10_000) |_| {
        if (pool.snapshotStats().fd_admission_waiters >= 1) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(pool.snapshotStats().fd_admission_waiters >= 1);

    var small = Worker{
        .cache = pool.fd_cache,
        .io = io,
        .count = 1,
        .acquired = &small_acquired,
        .release_gate = null,
    };
    var small_future = std.Io.async(io, Worker.run, .{&small});
    var small_awaited = false;
    defer if (!small_awaited) {
        // The small request is queued behind the large request. Unblock the
        // older request first on every error path so cleanup cannot deadlock
        // while awaiting the younger future.
        release_large.set(io);
        small_future.await(io);
    };
    for (0..10_000) |_| {
        if (pool.snapshotStats().fd_admission_waiters >= 2) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(pool.snapshotStats().fd_admission_waiters >= 2);

    // One released descriptor would admit the younger one-fd request, but it
    // must remain queued so capacity can accumulate for the older request.
    pool.fd_cache.releaseDescriptors(io, 1);
    held_descriptors -= 1;
    try io.sleep(.fromMilliseconds(10), .awake);
    try std.testing.expect(!large_acquired.load(.acquire));
    try std.testing.expect(!small_acquired.load(.acquire));

    pool.fd_cache.releaseDescriptors(io, 1);
    held_descriptors -= 1;
    for (0..10_000) |_| {
        if (large_acquired.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(large_acquired.load(.acquire));
    try std.testing.expect(!small_acquired.load(.acquire));
    release_large.set(io);
    for (0..10_000) |_| {
        if (small_acquired.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(small_acquired.load(.acquire));
    large_future.await(io);
    large_awaited = true;
    small_future.await(io);
    small_awaited = true;
}

test "shared native fd admission wait is cancellation aware" {
    if (!supports_posix_fd_cache or builtin.single_threaded) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var pool = NativeStoragePool.initWithCapacityForTest(std.testing.allocator, 2);
    defer pool.deinit();
    var native = try NativeStorage.initWithPool(std.testing.allocator, .threaded, &pool);
    defer native.deinit();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const nonce = atomic_write_nonce.fetchAdd(1, .monotonic);
    var second_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const second_path = try std.fmt.bufPrint(&second_path_buf, "{s}-antfly-storage-fd-cancel-{d}-waiting", .{ test_tmp.path(), nonce });
    try native.storage().writeFileAbsolute(second_path, "b");
    defer native.storage().deleteFileAbsolute(second_path) catch {};

    // Model concurrent short-lived permits held by full-text mmap and an
    // atomic writer. The cached LSM read must share this same budget.
    var transient_a = try native.acquireFdPermit();
    defer transient_a.release();
    var transient_b = try native.acquireFdPermit();
    defer transient_b.release();

    var future = try native.storage().beginReadFileRangeAllocWithRuntime(
        ReadRuntime.init(io),
        std.testing.allocator,
        second_path,
        0,
        1,
    );
    var future_active = true;
    defer if (future_active) future.cancel();

    for (0..10_000) |_| {
        if (pool.snapshotStats().fd_admission_waiters > 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_admission_waiters);
    future.cancel();
    future_active = false;

    const stats = pool.snapshotStats();
    try std.testing.expectEqual(@as(usize, 0), stats.fd_admission_waiters);
    try std.testing.expectEqual(@as(usize, 0), stats.fd_cache_entries);
    try std.testing.expectEqual(@as(usize, 2), stats.fd_admitted_descriptors);
}

test "native storage state is reclaimed after owner deinit" {
    if (!supports_native_storage) return error.SkipZigTest;

    // std.testing.allocator reports any state or runtime allocation left by
    // these repeated complete lifecycles.
    for (0..64) |_| {
        var native = try NativeStorage.init(std.testing.allocator, .threaded);
        native.deinit();
    }
}

test "native storage lease owns state past owner deinit" {
    if (!supports_native_storage) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-owned-lease-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    var lease = try native.acquireLease();
    defer lease.deinit();
    native.deinit();

    const storage_view = lease.storage();
    try storage_view.writeFileAbsolute(path, "owned lease");
    defer storage_view.deleteFileAbsolute(path) catch {};
    const loaded = try storage_view.readFileAlloc(std.testing.allocator, path, 64);
    defer std.testing.allocator.free(loaded);
    try std.testing.expectEqualStrings("owned lease", loaded);
}

test "native atomic write sink retains invalidation state past storage deinit" {
    if (!supports_native_storage) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-atomic-lease-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    var writer = try native.storage().beginAtomicWrite(std.testing.allocator, path);
    var active = true;
    defer if (active) writer.abort();

    try writer.appendSlice("leased");
    native.deinit();

    active = false;
    try writer.finish();

    var verifier = try NativeStorage.init(std.testing.allocator, .threaded);
    defer verifier.deinit();
    defer verifier.storage().deleteFileAbsolute(path) catch {};

    const written = try verifier.storage().readFileAlloc(std.testing.allocator, path, 64);
    defer std.testing.allocator.free(written);
    try std.testing.expectEqualStrings("leased", written);
}

test "native buffered atomic write sink retains invalidation state past storage deinit" {
    if (!supports_native_storage) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("storage");
    defer test_tmp.cleanup();
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}-antfly-storage-buffered-atomic-lease-{d}", .{ test_tmp.path(), atomic_write_nonce.fetchAdd(1, .monotonic) });

    var native = try NativeStorage.init(std.testing.allocator, .threaded);
    var writer = try NativeBufferedAtomicWriteSink.create(std.testing.allocator, path, native.state);
    var active = true;
    defer if (active) writer.abort();

    try writer.appendSlice("buffered _____");
    try writer.writeAt(9, "lease");
    try std.testing.expectEqual(Crc32.hash("buffered lease"), try writer.crc32Prefix(writer.len()));
    native.deinit();

    active = false;
    try writer.finish();

    var verifier = try NativeStorage.init(std.testing.allocator, .threaded);
    defer verifier.deinit();
    defer verifier.storage().deleteFileAbsolute(path) catch {};

    const written = try verifier.storage().readFileAlloc(std.testing.allocator, path, 64);
    defer std.testing.allocator.free(written);
    try std.testing.expectEqualStrings("buffered lease", written);
}

test "native buffered atomic cleanup removes staging and restores cancellation" {
    if (!supports_native_storage) return error.SkipZigTest;
    const a = std.testing.allocator;
    var native_storage = try NativeStorage.init(a, .threaded);
    defer native_storage.deinit();
    const io = native_storage.state.threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/published", .{tmp.sub_path});
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "published", .data = "retained" });
    var sink = try NativeBufferedAtomicWriteSink.create(a, path, native_storage.state);
    var active = true;
    defer if (active) sink.abort();
    const writer: *NativeBufferedAtomicWriteSink = @ptrCast(@alignCast(sink.ptr));
    const staging = try a.dupe(u8, writer.tmp_path);
    defer a.free(staging);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = staging, .data = "partial" });
    const State = struct {
        started: std.Io.Event = .unset,
        gate: std.Io.Event = .unset,
        restored: bool = false,
        fn run(i: std.Io, self: *@This(), output: *AtomicWriteSink) void {
            self.started.set(i);
            self.gate.wait(i) catch i.recancel();
            output.abort();
            i.checkCancel() catch |err| {
                self.restored = err == error.Canceled;
            };
        }
    };
    var state: State = .{};
    var task = try io.concurrent(State.run, .{ io, &state, &sink });
    active = false;
    state.started.waitUncancelable(io);
    task.cancel(io);
    try std.testing.expect(state.restored);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, staging, .{}));
    const retained = try tmp.dir.readFileAlloc(io, "published", a, .limited(32));
    defer a.free(retained);
    try std.testing.expectEqualStrings("retained", retained);
}

test "memory storage rename preserves both paths on allocation failure" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var memory = MemoryStorage.init(a);
            defer memory.deinit();
            const storage = memory.storage();
            try storage.writeFileAbsolute("/source", "source bytes");
            try storage.writeFileAbsolute("/destination", "destination bytes");
            storage.renameAbsolute("/source", "/destination") catch |err| {
                try std.testing.expectEqualStrings("source bytes", memory.files.get("/source").?);
                try std.testing.expectEqualStrings("destination bytes", memory.files.get("/destination").?);
                return err;
            };
            try std.testing.expect(!memory.files.contains("/source"));
            try std.testing.expectEqualStrings("source bytes", memory.files.get("/destination").?);
            try storage.renameAbsolute("/destination", "/destination");
            try std.testing.expectEqualStrings("source bytes", memory.files.get("/destination").?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "storage file errors and returned writers use their owning dispatcher" {
    const Foreign = struct {
        var calls: usize = 0;
        fn dispatch(contract: *const @import("antfly_runtime_abi").native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            calls += 1;
            return Storage.BoundaryAbi.local_dispatch(contract, callback, args, output);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(path);
    const file = try std.fs.path.join(std.testing.allocator, &.{ path, "data" });
    defer std.testing.allocator.free(file);
    var backing = IoStorage.init(std.testing.io);
    var storage = backing.storage();
    storage.boundary_dispatch = Foreign.dispatch;
    Foreign.calls = 0;
    try std.testing.expectError(error.FileNotFound, storage.fileSize(file));
    try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(std.testing.allocator, file, 64));
    try storage.writeFileAbsolute(file, "hello");
    try std.testing.expectEqual(@as(u64, 5), try storage.fileSize(file));
    try std.testing.expectEqual(@as(usize, 4), Foreign.calls);
    const SinkForeign = struct {
        var calls: usize = 0;
        fn dispatch(contract: *const @import("antfly_runtime_abi").native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            calls += 1;
            return AtomicWriteSink.BoundaryAbi.local_dispatch(contract, callback, args, output);
        }
    };
    var sink = try storage.beginAtomicWrite(std.testing.allocator, file);
    var unfinished = true;
    defer if (unfinished) sink.abort();
    SinkForeign.calls = 0;
    sink.boundary_dispatch = SinkForeign.dispatch;
    try sink.appendSlice("hello");
    try sink.writeAt(0, "h");
    try std.testing.expectEqual(Crc32.hash("hello"), try sink.crc32Prefix(5));
    try std.testing.expectEqual(Crc32.hash("ello"), try sink.crc32Range(1, 4));
    unfinished = false;
    try sink.finish();
    try std.testing.expectEqual(@as(usize, 5), SinkForeign.calls);
    var reader = try storage.beginColdSequentialRead(std.testing.allocator, file);
    defer reader.deinit();
    const ReaderForeign = struct {
        var calls: usize = 0;
        fn dispatch(contract: *const @import("antfly_runtime_abi").native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            calls += 1;
            return ColdSequentialReader.BoundaryAbi.local_dispatch(contract, callback, args, output);
        }
    };
    reader.boundary_dispatch = ReaderForeign.dispatch;
    ReaderForeign.calls = 0;
    var bytes: [5]u8 = undefined;
    try reader.readRangeInto(0, &bytes);
    try std.testing.expectEqualStrings("hello", &bytes);
    try std.testing.expectError(error.EndOfStream, reader.readRangeInto(5, &bytes));
    try std.testing.expectEqual(@as(usize, 2), ReaderForeign.calls);
}

test "generation tree accounting respects directory boundaries (#1210)" {
    const a = std.testing.allocator;
    var memory = MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    try storage.writeFileAbsolute("/generation/index/a", "123");
    try storage.writeFileAbsolute("/generation/index/nested/b", "4567");
    try storage.writeFileAbsolute("/generation/index/nested/c", "89");
    try storage.writeFileAbsolute("/generation-other/keep", "unrelated");
    try std.testing.expectEqual(@as(u64, 9), try storage.treeBytes(a, "/generation"));
    try std.testing.expectEqual(@as(u64, 0), try storage.treeBytes(a, "/missing"));
    const dirs = try storage.listDirectoryNamesAlloc(a, "/generation/");
    defer Storage.freeFileNames(a, dirs);
    try std.testing.expectEqual(@as(usize, 1), dirs.len);
    try std.testing.expectEqualStrings("index", dirs[0]);

    if (!supports_native_storage) return;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/generation", .{tmp.sub_path});
    defer a.free(path);
    var native = try NativeStorage.init(a, .threaded);
    defer native.deinit();
    const native_storage = native.storage();
    const nested = try std.fs.path.join(a, &.{ path, "index/nested" });
    defer a.free(nested);
    try native_storage.createDirPath(nested);
    const file = try std.fs.path.join(a, &.{ nested, "payload" });
    defer a.free(file);
    try native_storage.writeFileAbsolute(file, "123456789");
    try std.testing.expectEqual(@as(u64, 9), try native_storage.treeBytes(a, path));
}

test "sealed vector WAL recovers multiple extents without exposing reserved tails" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    var temp = try TestDirectory.init("keep-size-wal");
    defer temp.cleanup();
    const path = temp.path();
    var native = try NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    try std.testing.expect(!storage.reserveWalExtent(path, 1 << 20));
    try storage.appendFileAbsolute(a, path, "prefix", true);
    try std.testing.expect(!storage.reserveWalExtent(path, 25 << 20));
    if (!storage.reserveWalExtent(path, 8 << 20)) return error.SkipZigTest;
    try std.testing.expectEqual(6, try storage.fileSize(path));
    try storage.appendFileAbsolute(a, path, "suffix", true);
    const data = try storage.readFileAlloc(a, path, 13);
    defer a.free(data);
    try std.testing.expectEqualStrings("prefixsuffix", data);
}
