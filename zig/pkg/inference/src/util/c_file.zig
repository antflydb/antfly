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

// Shared C file I/O helpers for Zig 0.16.
//
// Zig 0.16 removed std.fs.cwd(), std.fs.openFileAbsolute(), etc.
// This module wraps C library calls (open, read, mmap) for absolute
// path access that all modules share.

const std = @import("std");
const builtin = @import("builtin");

pub const link_libc = builtin.link_libc;

/// This advisory-I/O implementation is currently enabled only on Linux;
/// Darwin does not export `posix_fadvise`. Keep capability selection in one
/// compile-time constant so another libc target cannot accidentally retain an
/// unresolved reference.
pub const supports_posix_file_advice = builtin.link_libc and builtin.os.tag == .linux;

pub const c = if (builtin.link_libc) PosixC else struct {};

const PosixC = struct {
    pub const DIR = std.c.DIR;
    pub const mode_t = std.c.mode_t;
    pub const struct_stat = std.c.Stat;

    pub const struct_dirent = switch (builtin.os.tag) {
        .linux => extern struct {
            ino: std.c.ino_t,
            off: std.c.off_t,
            reclen: c_ushort,
            type: u8,
            d_name: [256]u8,
        },
        .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos => extern struct {
            ino: u64,
            seekoff: u64,
            reclen: u16,
            namlen: u16,
            type: u8,
            d_name: [1024]u8,
        },
        else => std.c.dirent,
    };

    fn flag(o: std.c.O) c_int {
        return @bitCast(o);
    }

    pub const O_RDONLY = flag(.{ .ACCMODE = .RDONLY });
    pub const O_WRONLY = flag(.{ .ACCMODE = .WRONLY });
    pub const O_RDWR = flag(.{ .ACCMODE = .RDWR });
    pub const O_CREAT = flag(.{ .CREAT = true });
    pub const O_EXCL = flag(.{ .EXCL = true });
    pub const O_TRUNC = flag(.{ .TRUNC = true });

    pub const MADV_RANDOM = std.c.MADV.RANDOM;
    pub const MADV_SEQUENTIAL = std.c.MADV.SEQUENTIAL;
    pub const MADV_DONTNEED = std.c.MADV.DONTNEED;

    pub const POSIX_FADV_NORMAL = std.os.linux.POSIX_FADV.NORMAL;
    pub const POSIX_FADV_SEQUENTIAL = std.os.linux.POSIX_FADV.SEQUENTIAL;
    pub const POSIX_FADV_RANDOM = std.os.linux.POSIX_FADV.RANDOM;
    pub const POSIX_FADV_WILLNEED = std.os.linux.POSIX_FADV.WILLNEED;
    pub const POSIX_FADV_DONTNEED = std.os.linux.POSIX_FADV.DONTNEED;
    pub const POSIX_FADV_NOREUSE = std.os.linux.POSIX_FADV.NOREUSE;

    pub extern "c" fn open(path: [*:0]const u8, oflag: c_int, ...) c_int;
    pub extern "c" fn lstat(path: [*:0]const u8, buf: *struct_stat) c_int;
    pub extern "c" fn posix_fadvise(fd: std.c.fd_t, offset: std.c.off_t, len: std.c.off_t, advice: c_int) c_int;

    pub const close = std.c.close;
    pub const fstat = std.c.fstat;
    pub const ftruncate = std.c.ftruncate;
    pub const getcwd = std.c.getcwd;
    pub const getpid = std.c.getpid;
    pub const link = std.c.link;
    pub const madvise = std.c.madvise;
    pub const mkdir = std.c.mkdir;
    pub const pread = std.c.pread;
    pub const pwrite = std.c.pwrite;
    pub const symlink = std.c.symlink;
    pub const unlink = std.c.unlink;
    pub const write = std.c.write;

    pub fn opendir(pathname: [*:0]const u8) ?*DIR {
        return std.c.opendir(pathname);
    }

    pub fn closedir(dp: ?*DIR) c_int {
        return std.c.closedir(dp.?);
    }

    pub fn readdir(dp: ?*DIR) ?*struct_dirent {
        const entry = std.c.readdir(dp.?) orelse return null;
        return @ptrCast(@alignCast(entry));
    }
};

var mmap_temp_counter: std.atomic.Value(u64) = .init(0);

/// Return the byte offset of a borrowed slice inside its complete mmap.
/// Callers use this to order independent tensor reads by physical file order.
pub fn mappedSliceOffset(full: []const u8, slice: []const u8) ?usize {
    const full_start = @intFromPtr(full.ptr);
    const slice_start = @intFromPtr(slice.ptr);
    if (slice_start < full_start) return null;
    const offset = slice_start - full_start;
    if (offset > full.len or slice.len > full.len - offset) return null;
    return offset;
}

/// Memory-mapped file region. The mapped bytes are valid until `deinit()` is called.
pub const MmapRegion = struct {
    data: []align(std.heap.page_size_min) u8,
    fd: std.posix.fd_t,
    owns_fd: bool = true,
    /// Whether deinit should evict clean pages from the kernel page cache.
    /// Model stores default to the historical memory-conservative behavior;
    /// CUDA full-residency admission can explicitly retain the cache so a
    /// replacement worker shares the already-read checkpoint pages.
    discard_on_deinit: bool = true,

    /// Memory-map an entire file read-only. Returns borrowed bytes backed by the OS page cache.
    pub fn init(allocator: std.mem.Allocator, path: []const u8) !MmapRegion {
        return initLimited(allocator, path, std.math.maxInt(usize));
    }

    /// Enforce admission on the opened descriptor before mapping its bytes.
    /// Checking the same descriptor avoids a stat/open substitution window.
    pub fn initLimited(allocator: std.mem.Allocator, path: []const u8, max_bytes: usize) !MmapRegion {
        if (comptime builtin.os.tag == .freestanding) return error.UnsupportedPlatform;
        const path_z = try allocator.dupeSentinel(u8, path, 0);
        defer allocator.free(path_z);

        const fd = try openReadOnlyZ(path_z);
        errdefer closeFd(fd);

        const size = fileSizeFromFd(fd) catch return error.StatFailed;
        if (size == 0) {
            return error.EmptyFile;
        }
        if (size > max_bytes) return error.FileTooLarge;

        const mapped = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, fd, 0);
        return .{ .data = mapped, .fd = fd };
    }

    /// Map an acquisition-owned descriptor without reopening a pathname.
    /// The caller retains the file until the borrowed mapping is unmapped.
    pub fn initFromFile(file: std.Io.File, max_bytes: usize) !MmapRegion {
        if (comptime builtin.os.tag == .freestanding) return error.UnsupportedPlatform;
        const size = try fileSizeFromFd(file.handle);
        if (size == 0) return error.EmptyFile;
        if (size > max_bytes) return error.FileTooLarge;
        const mapped = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        return .{ .data = mapped, .fd = file.handle, .owns_fd = false, .discard_on_deinit = false };
    }

    /// Hint sequential access for the first `len` bytes (the header region).
    /// Only the header is read sequentially; the rest of the file (tensor data)
    /// is left with default advice so the kernel doesn't eagerly page in
    /// multi-GB of tensor data.
    pub fn adviseSequentialPrefix(self: *MmapRegion, len: usize) void {
        const clamped = @min(len, self.data.len);
        if (clamped > 0) {
            advise(self.data.ptr, clamped, .sequential);
        }
        // Mark the remainder as random-access so the kernel avoids readahead
        // into the (potentially multi-GB) tensor data region.
        if (clamped < self.data.len) {
            advise(self.data.ptr + clamped, self.data.len - clamped, .random);
        }
    }

    /// Switch the entire region to random-access advice.
    pub fn adviseRandom(self: *MmapRegion) void {
        advise(self.data.ptr, self.data.len, .random);
    }

    /// Override a prior random-access hint for one borrowed mmap slice whose
    /// consumer is about to scan every byte in ascending order. This is used
    /// by resident GPU uploads: applying the hint to the exact tensor span
    /// restores kernel readahead without faulting unrelated model weights.
    pub fn adviseBytesSequential(bytes: []const u8) void {
        if (bytes.len == 0) return;
        advise(@constCast(bytes.ptr), bytes.len, .sequential);
    }

    /// Select a bounded span of a live mapping after workspace admission.
    /// begin() sets sequential advice. Consumers preparing a device transfer
    /// can also populate that span explicitly. Unrelated buffers are ignored.
    pub const SequentialRead = struct {
        bytes: []const u8 = &.{},

        pub fn begin(mapping: ?[]const u8, bytes: []const u8) SequentialRead {
            const source = mapping orelse return .{};
            const start = @intFromPtr(bytes.ptr);
            const base = @intFromPtr(source.ptr);
            if (bytes.len == 0 or start < base) return .{};
            const offset = start - base;
            if (offset > source.len or bytes.len > source.len - offset) return .{};
            adviseBytesSequential(bytes);
            return .{ .bytes = bytes };
        }

        /// Fault the selected source pages on the CPU before a bulk device
        /// transfer. Linux can populate a readable mapping much faster than
        /// the CUDA driver can service individual faults during pageable DMA.
        /// The transfer works normally if the kernel declines this advice.
        pub fn populateForRead(self: SequentialRead) void {
            if (comptime !supports_posix_file_advice) return;
            if (self.bytes.len != 0) advise(@constCast(self.bytes.ptr), self.bytes.len, .populate_read);
        }

        pub fn deinit(self: *SequentialRead) void {
            adviseBytesRandom(self.bytes);
            self.bytes = &.{};
        }
    };

    /// Restore sparse inference access after a bounded scan of borrowed mmap
    /// bytes. Like the sequential hint, this cannot fail the owning operation.
    pub fn adviseBytesRandom(bytes: []const u8) void {
        if (bytes.len == 0) return;
        advise(@constCast(bytes.ptr), bytes.len, .random);
    }

    /// Release this process's clean file-backed pages after a completed copy.
    /// The caller must prove the slice belongs to an mmap and wait for every
    /// asynchronous reader. The mapping and shared file cache remain valid;
    /// subsequent readers simply fault the original bytes back in.
    pub fn adviseBytesDontNeed(bytes: []const u8) void {
        if (comptime !supports_posix_file_advice) return;
        if (bytes.len == 0) return;
        advise(@constCast(bytes.ptr), bytes.len, .dont_need);
    }

    /// Drop this process's resident pages of consumed bytes inside this
    /// mapping, whatever the platform. The mapping stays valid: a later read
    /// faults the bytes back from the file. Only whole pages inside `bytes`
    /// go; pages shared with neighbouring bytes stay. Linux takes the
    /// `MADV_DONTNEED` hint. macOS keeps clean file pages resident through
    /// `madvise` and `msync`, so the pages are mapped again from the file in
    /// place (`MAP_FIXED`), which leaves them unpopulated. Advisory: a
    /// failure leaves the pages as they were.
    pub fn releaseCleanPages(self: *const MmapRegion, bytes: []const u8) void {
        if (comptime builtin.os.tag == .freestanding or builtin.os.tag == .wasi) return;
        const page = std.heap.pageSize();
        const base = @intFromPtr(self.data.ptr);
        const start = @intFromPtr(bytes.ptr);
        if (bytes.len == 0 or start < base or start - base > self.data.len or bytes.len > self.data.len - (start - base)) return;
        const first = std.mem.alignForward(usize, start, page);
        const end = std.mem.alignBackward(usize, start + bytes.len, page);
        if (end <= first) return;
        if (comptime builtin.os.tag.isDarwin()) {
            const span: []align(std.heap.page_size_min) u8 = @as([*]align(std.heap.page_size_min) u8, @ptrFromInt(first))[0 .. end - first];
            _ = std.posix.mmap(span.ptr, span.len, .{ .READ = true }, .{ .TYPE = .SHARED, .FIXED = true }, self.fd, first - base) catch return;
        } else if (comptime supports_posix_file_advice) {
            advise(@as([*]u8, @ptrFromInt(first)), end - first, .dont_need);
        }
    }

    /// For bounded importers that fund a single transfer window. A failed
    /// release must stop the importer before it starts the next window.
    pub fn releaseMappedPages(bytes: []const u8) !void {
        if (bytes.len != 0 and !tryAdvise(@constCast(bytes.ptr), bytes.len, .dont_need))
            return error.MappedPageReleaseFailed;
    }

    /// Release clean pages for a consumed file-backed range. The mapping stays
    /// valid: a later access faults the bytes back from the file. This is an
    /// advisory Linux optimization and deliberately cannot fail allocation or
    /// inference when a kernel/filesystem declines either hint.
    pub fn discardFileRange(self: *MmapRegion, offset: usize, len: usize) void {
        if (comptime !supports_posix_file_advice) return;
        if (offset >= self.data.len or len == 0) return;

        const clamped_len = @min(len, self.data.len - offset);
        advise(self.data.ptr + offset, clamped_len, .dont_need);
        _ = c.posix_fadvise(
            self.fd,
            @intCast(offset),
            @intCast(clamped_len),
            c.POSIX_FADV_DONTNEED,
        );
    }

    /// Keep clean file pages eligible for reuse after this mapping is closed.
    /// The pages remain reclaimable by the kernel and are never anonymous
    /// process memory. This is useful for rolling restarts and prefetching.
    pub fn preserveFileCacheOnDeinit(self: *MmapRegion) void {
        self.discard_on_deinit = false;
    }

    pub fn deinit(self: *MmapRegion) void {
        if (comptime builtin.os.tag == .freestanding) {
            self.* = undefined;
            return;
        }
        const mapped_len = self.data.len;
        const fd = self.fd;
        // Model eviction must release both the process mapping and its clean
        // page-cache residency. Repeatedly mapping different multi-GiB weight
        // files can otherwise leave recently active file pages charged to the
        // cgroup after munmap(), temporarily exhausting an explicit process
        // envelope even though the evicted model owns no live memory. Both
        // hints are best effort and affect only clean file-backed pages:
        // anonymous, dirty, writeback, and still-shared pages remain charged.
        if (self.discard_on_deinit and comptime supports_posix_file_advice) {
            advise(self.data.ptr, mapped_len, .dont_need);
        }
        std.posix.munmap(self.data);
        if (self.discard_on_deinit and comptime supports_posix_file_advice) {
            _ = c.posix_fadvise(
                fd,
                0,
                @intCast(mapped_len),
                c.POSIX_FADV_DONTNEED,
            );
        }
        if (self.owns_fd) closeFd(fd);
        self.* = undefined;
    }
};

pub fn mmapTempCopy(allocator: std.mem.Allocator, prefix: []const u8, bytes: []const u8) !MmapRegion {
    if (!comptime builtin.link_libc) return error.UnsupportedPlatform;
    if (bytes.len == 0) return error.EmptyFile;

    const nonce = mmap_temp_counter.fetchAdd(1, .monotonic);
    const path = try std.fmt.allocPrint(
        allocator,
        "/tmp/{s}-{d}-{d}.bin",
        .{ prefix, std.posix.system.getpid(), nonce },
    );
    defer allocator.free(path);
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    const fd = c.open(path_z.ptr, c.O_RDWR | c.O_CREAT | c.O_EXCL, @as(c.mode_t, 0o600));
    if (fd < 0) return error.CreateFailed;
    errdefer closeFd(@intCast(fd));
    var temp_unlinked = false;
    errdefer {
        if (!temp_unlinked) _ = c.unlink(path_z.ptr);
    }
    if (c.unlink(path_z.ptr) != 0) return error.UnlinkFailed;
    temp_unlinked = true;
    if (c.ftruncate(fd, @intCast(bytes.len)) != 0) return error.TruncateFailed;
    try writeAllAt(@intCast(fd), bytes, 0);

    const mapped = try std.posix.mmap(null, bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, @intCast(fd), 0);
    var region = MmapRegion{ .data = mapped, .fd = @intCast(fd) };
    region.adviseRandom();
    return region;
}

/// Read an entire file into an allocated buffer.
/// Max size is configurable (default 100MB for SafeTensors weights).
pub const default_read_file_max_bytes: usize = 100 * 1024 * 1024;
pub fn readFile(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    return readFileMax(allocator, path, default_read_file_max_bytes);
}

/// Read an entire file with a custom max size limit.
pub fn readFileMax(allocator: std.mem.Allocator, path: []const u8, max_size: usize) ![]u8 {
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);

    const size = try fileSizeFromFd(fd);
    if (size > max_size) return error.FileTooLarge;

    const buf = try allocator.alloc(u8, size);
    errdefer allocator.free(buf);

    var total: usize = 0;
    while (total < size) {
        const n = readAt(fd, buf[total..], total) catch break;
        if (n == 0) break;
        total += n;
    }

    if (total != size) return error.IncompleteRead;
    return buf;
}

/// Checkpoint implementation for callers performing ordinary local file reads.
pub const Uncontrolled = struct {
    io: ?std.Io = null,
    pub fn check(_: @This()) !void {}
};

/// Read a bounded metadata file with checkpoints between positional reads.
pub fn readFileWithControl(allocator: std.mem.Allocator, io: std.Io, path: []const u8, control: anytype) ![]u8 {
    try control.check();
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const size = std.math.cast(usize, (try file.stat(io)).size) orelse return error.FileTooLarge;
    if (size > default_read_file_max_bytes) return error.FileTooLarge;
    const bytes = try allocator.alloc(u8, size);
    errdefer allocator.free(bytes);
    var offset: usize = 0;
    while (offset < size) {
        try control.check();
        const target = bytes[offset..][0..@min(size - offset, 64 * 1024)];
        if (try file.readPositionalAll(io, target, offset) != target.len) return error.IncompleteRead;
        offset += target.len;
    }
    try control.check();
    return bytes;
}

/// Return the byte size of a file.
pub fn fileSize(allocator: std.mem.Allocator, path: []const u8) !u64 {
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);

    return try fileSizeFromFd(fd);
}

/// Content identity without mapping a large artifact/plugin into host memory.
/// Callers admitting this cold-path operation need only a bounded read buffer.
pub fn sha256File(allocator: std.mem.Allocator, path: []const u8) ![32]u8 {
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);
    var buffer: [64 * 1024]u8 = undefined;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var offset: u64 = 0;
    while (true) {
        const n = try readAt(fd, &buffer, offset);
        if (n == 0) break;
        hash.update(buffer[0..n]);
        offset = try std.math.add(u64, offset, n);
    }
    return hash.finalResult();
}

pub const FileIdentity = struct {
    size: u64,
    inode: u64,
    mtime_seconds: i64,
    mtime_nanoseconds: u32,
    device_major: u32,
    device_minor: u32,
    quick_fingerprint_sha256: [32]u8,
};

/// A read-only mapping and the identity computed from the same open file
/// description. Callers that validate deployment artifacts use this instead
/// of identifying one pathname open and mapping a later one, which would let
/// a concurrent rename substitute different bytes between the two operations.
pub const MmapRegionWithIdentity = struct {
    region: MmapRegion,
    identity: FileIdentity,
};

const file_identity_sample_bytes: u64 = 64 * 1024;
const file_identity_sample_points: u64 = 16;

fn fileIdentitySampleOffset(size: u64, sample_len: u64, point: u64, points: u64) u64 {
    if (size <= sample_len or points <= 1) return 0;
    const span = size - sample_len;
    return @intCast((@as(u128, span) * point) / (points - 1));
}

test "file identity sampling spans interior ranges" {
    const size: u64 = 16 * 1024 * 1024;
    const first = fileIdentitySampleOffset(size, file_identity_sample_bytes, 0, file_identity_sample_points);
    const middle = fileIdentitySampleOffset(size, file_identity_sample_bytes, 8, file_identity_sample_points);
    const last = fileIdentitySampleOffset(size, file_identity_sample_bytes, 15, file_identity_sample_points);
    try std.testing.expectEqual(@as(u64, 0), first);
    try std.testing.expect(middle > file_identity_sample_bytes);
    try std.testing.expect(middle < size - file_identity_sample_bytes);
    try std.testing.expectEqual(size - file_identity_sample_bytes, last);
}

/// Stable local identity for immutable deployment artifacts. A prepared model
/// pack binds to this tuple so admission can reject stale sidecars without
/// hashing a multi-gigabyte checkpoint on every process start.
pub fn fileIdentity(allocator: std.mem.Allocator, path: []const u8) !FileIdentity {
    if (comptime builtin.os.tag != .linux) return error.UnsupportedPlatform;
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);
    return fileIdentityFromFd(allocator, fd);
}

fn fileIdentityFromFd(allocator: std.mem.Allocator, fd: std.posix.fd_t) !FileIdentity {
    if (comptime builtin.os.tag != .linux) return error.UnsupportedPlatform;
    const linux = std.os.linux;
    var statx = std.mem.zeroes(linux.Statx);
    while (true) {
        switch (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{
            .SIZE = true,
            .INO = true,
            .MTIME = true,
        }, &statx))) {
            .SUCCESS => break,
            .INTR => continue,
            else => return error.StatFailed,
        }
    }
    if (!statx.mask.SIZE or !statx.mask.INO or !statx.mask.MTIME) return error.StatFailed;
    const sample_bytes: usize = @intCast(@min(statx.size, file_identity_sample_bytes));
    const sample = try allocator.alloc(u8, sample_bytes);
    defer allocator.free(sample);
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-file-identity-sampled-v2\x00");
    var size_le: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &size_le, statx.size, .little);
    hasher.update(&size_le);
    const points: u64 = if (statx.size <= sample_bytes) 1 else file_identity_sample_points;
    for (0..points) |point| {
        const offset = fileIdentitySampleOffset(
            statx.size,
            sample_bytes,
            point,
            points,
        );
        var offset_le: [@sizeOf(u64)]u8 = undefined;
        std.mem.writeInt(u64, &offset_le, offset, .little);
        hasher.update(&offset_le);
        try readRegionFromFd(fd, sample, offset);
        hasher.update(sample);
    }
    var quick_fingerprint: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&quick_fingerprint);
    return .{
        .size = statx.size,
        .inode = statx.ino,
        .mtime_seconds = statx.mtime.sec,
        .mtime_nanoseconds = statx.mtime.nsec,
        .device_major = statx.dev_major,
        .device_minor = statx.dev_minor,
        .quick_fingerprint_sha256 = quick_fingerprint,
    };
}

/// Open, identify, and mmap a file through one descriptor. The returned region
/// owns the descriptor and releases it from `MmapRegion.deinit`.
pub fn mmapFileWithIdentity(allocator: std.mem.Allocator, path: []const u8) !MmapRegionWithIdentity {
    if (comptime builtin.os.tag != .linux) return error.UnsupportedPlatform;
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const fd = try openReadOnlyZ(path_z);
    errdefer closeFd(fd);
    const identity = try fileIdentityFromFd(allocator, fd);
    if (identity.size == 0) return error.EmptyFile;
    const size = std.math.cast(usize, identity.size) orelse return error.FileTooLarge;
    const mapped = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, fd, 0);
    return .{
        .region = .{ .data = mapped, .fd = fd },
        .identity = identity,
    };
}

/// Read a byte range from a file using pread.
pub fn readRegion(allocator: std.mem.Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);

    const size: u64 = @intCast(try fileSizeFromFd(fd));
    const end = try std.math.add(u64, offset, len);
    if (end > size) return error.RegionOutOfBounds;

    const buf = try allocator.alloc(u8, len);
    errdefer allocator.free(buf);

    try readRegionFromFd(fd, buf, offset);
    return buf;
}

/// Read a byte range from a file into an existing buffer using pread.
pub fn readRegionInto(allocator: std.mem.Allocator, path: []const u8, offset: u64, buf: []u8) !void {
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);

    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);

    const size: u64 = @intCast(try fileSizeFromFd(fd));
    const end = try std.math.add(u64, offset, buf.len);
    if (end > size) return error.RegionOutOfBounds;

    try readRegionFromFd(fd, buf, offset);
}

/// Compare open filesystem objects, including the device so that unrelated
/// files with the same inode number on different mounts stay distinct.
pub fn sameOpenFile(a: std.posix.fd_t, b: std.posix.fd_t) !bool {
    if (a == b) return true;
    if (comptime builtin.os.tag == .linux) {
        const first = try statOpenFileLinux(a, .{ .INO = true });
        const second = try statOpenFileLinux(b, .{ .INO = true });
        if (!first.mask.INO or !second.mask.INO) return error.StatFailed;
        return first.ino == second.ino and first.dev_major == second.dev_major and first.dev_minor == second.dev_minor;
    }
    if (comptime !builtin.link_libc) {
        var first: [std.fs.max_path_bytes]u8 = undefined;
        var second: [std.fs.max_path_bytes]u8 = undefined;
        const af: std.Io.File = .{ .handle = a, .flags = .{ .nonblocking = false } };
        const bf: std.Io.File = .{ .handle = b, .flags = .{ .nonblocking = false } };
        const io = std.Options.debug_io;
        return std.mem.eql(u8, first[0..try af.realPath(io, &first)], second[0..try bf.realPath(io, &second)]);
    }
    var first: c.struct_stat = undefined;
    var second: c.struct_stat = undefined;
    if (c.fstat(a, &first) != 0 or c.fstat(b, &second) != 0) return error.StatFailed;
    if (comptime @hasField(c.struct_stat, "st_dev")) {
        return first.st_dev == second.st_dev and first.st_ino == second.st_ino;
    } else {
        return first.dev == second.dev and first.ino == second.ino;
    }
}

pub fn readRegionFromFd(fd: std.posix.fd_t, buf: []u8, offset: u64) !void {
    var total: usize = 0;
    while (total < buf.len) {
        const read_off = try std.math.add(u64, offset, total);
        const n = readAt(fd, buf[total..], read_off) catch break;
        if (n == 0) break;
        total += n;
    }
    if (total != buf.len) return error.IncompleteRead;
}

/// Read a large immutable file range directly into its final allocation.
pub fn readRegionParallelFromFd(fd: std.posix.fd_t, destination: []u8, offset: u64) !void {
    if (destination.len < 64 * 1024 * 1024) return readRegionFromFd(fd, destination, offset);
    _ = try std.math.add(u64, offset, destination.len);
    const Worker = struct {
        fd: std.posix.fd_t,
        bytes: []u8,
        start: u64,
        failure: ?anyerror = null,
        thread: ?std.Thread = null,

        fn read(self: *@This()) void {
            readRegionFromFd(self.fd, self.bytes, self.start) catch |err| {
                self.failure = err;
            };
        }
    };
    var workers: [8]Worker = undefined;
    const span = std.mem.alignForward(usize, try std.math.divCeil(usize, destination.len, workers.len), 64 * 1024);
    const count = try std.math.divCeil(usize, destination.len, span);
    for (workers[0..count], 0..) |*worker, i| {
        const start = i * span;
        const tail = destination[start..];
        worker.* = .{ .fd = fd, .bytes = tail[0..@min(span, tail.len)], .start = offset + start };
        if (i + 1 < count) worker.thread = std.Thread.spawn(.{}, Worker.read, .{worker}) catch null;
        if (worker.thread == null) worker.read();
    }
    // Complete every writer, including on short reads, before returning the
    // buffer to its caller or allowing its error cleanup to release it.
    for (workers[0..count]) |*worker| if (worker.thread) |thread| thread.join();
    for (workers[0..count]) |worker| if (worker.failure) |err| return err;
}

pub const FileAdvice = enum { normal, sequential, random, will_need, dont_need, no_reuse };

pub fn adviseFileRange(allocator: std.mem.Allocator, path: []const u8, offset: u64, len: usize, advice: FileAdvice) void {
    if (comptime !supports_posix_file_advice) return;
    const path_z = allocator.dupeSentinel(u8, path, 0) catch return;
    defer allocator.free(path_z);
    const fd = openReadOnlyZ(path_z) catch return;
    defer closeFd(fd);
    const c_advice: c_int = switch (advice) {
        .normal => c.POSIX_FADV_NORMAL,
        .sequential => c.POSIX_FADV_SEQUENTIAL,
        .random => c.POSIX_FADV_RANDOM,
        .will_need => c.POSIX_FADV_WILLNEED,
        .dont_need => c.POSIX_FADV_DONTNEED,
        .no_reuse => c.POSIX_FADV_NOREUSE,
    };
    _ = c.posix_fadvise(fd, @intCast(offset), @intCast(len), c_advice);
}

pub const FilePrefetchResult = struct {
    bytes: u64,
    workers: u8,
};

/// Populate the OS page cache with bounded parallel pread streams. This does
/// not retain userspace buffers and never changes the file. It is intended for
/// server startup prefetch, where CUDA admission happens later and consumes
/// the warmed pages through the normal validated loader.
pub fn prefetchFile(
    io: std.Io,
    allocator: std.mem.Allocator,
    path: []const u8,
    requested_workers: u8,
) !FilePrefetchResult {
    if (comptime !supports_posix_file_advice) return error.UnsupportedPlatform;
    const workers: usize = std.math.clamp(@as(usize, requested_workers), 1, 8);
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);
    const file_size = try fileSizeFromFd(fd);
    if (file_size == 0) return .{ .bytes = 0, .workers = @intCast(workers) };
    _ = c.posix_fadvise(fd, 0, @intCast(file_size), c.POSIX_FADV_WILLNEED);
    return prefetchFileContents(io, allocator, fd, file_size, workers);
}

/// Read a file once, in order, so the page cache holds it before a loader
/// that consumes every byte touches the mapping. A cold mapping is otherwise
/// read through page faults: one readahead window per fault where access is
/// sequential and one page per fault where the tensor region is advised
/// random, both several times slower than a plain read stream. Returns the
/// bytes read; zero where the platform has no file advice.
pub fn readAheadFile(allocator: std.mem.Allocator, path: []const u8) !u64 {
    if (comptime !supports_posix_file_advice) return 0;
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    const fd = try openReadOnlyZ(path_z);
    defer closeFd(fd);
    const file_size = try fileSizeFromFd(fd);
    if (file_size == 0) return 0;
    _ = c.posix_fadvise(fd, 0, @intCast(file_size), c.POSIX_FADV_SEQUENTIAL);
    const buffer = try std.heap.page_allocator.alloc(u8, 8 * 1024 * 1024);
    defer std.heap.page_allocator.free(buffer);
    var offset: u64 = 0;
    while (offset < file_size) {
        const n = try readAt(fd, buffer[0..@intCast(@min(file_size - offset, buffer.len))], offset);
        if (n == 0) return error.IncompleteRead;
        offset += n;
    }
    return offset;
}

fn prefetchFileContents(io: std.Io, allocator: std.mem.Allocator, fd: std.posix.fd_t, file_size: u64, workers: usize) !FilePrefetchResult {
    const Worker = struct {
        fd: std.posix.fd_t,
        start: u64,
        end: u64,
        bytes: u64 = 0,
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            const buffer = std.heap.page_allocator.alloc(u8, 8 * 1024 * 1024) catch {
                self.failure = error.OutOfMemory;
                return;
            };
            defer std.heap.page_allocator.free(buffer);
            var offset = self.start;
            while (offset < self.end) {
                const remaining: usize = @intCast(@min(
                    self.end - offset,
                    @as(u64, buffer.len),
                ));
                const n = readAt(self.fd, buffer[0..remaining], offset) catch |err| {
                    self.failure = err;
                    return;
                };
                if (n == 0) {
                    self.failure = error.IncompleteRead;
                    return;
                }
                offset += n;
                self.bytes += n;
            }
        }
    };

    if (workers == 1) {
        var state = Worker{ .fd = fd, .start = 0, .end = file_size };
        state.run();
        if (state.failure) |err| return err;
        if (state.bytes != file_size) return error.IncompleteRead;
        return .{ .bytes = state.bytes, .workers = 1 };
    }

    const states = try allocator.alloc(Worker, workers);
    defer allocator.free(states);
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (states, 0..) |*state, index| {
        const start = (@as(u64, file_size) * @as(u64, @intCast(index))) /
            @as(u64, @intCast(workers));
        const end = (@as(u64, file_size) * @as(u64, @intCast(index + 1))) /
            @as(u64, @intCast(workers));
        state.* = .{ .fd = fd, .start = start, .end = end };
        group.async(io, Worker.run, .{state});
    }
    try group.await(io);

    var total: u64 = 0;
    for (states) |state| {
        if (state.failure) |err| return err;
        total += state.bytes;
    }
    if (total != file_size) return error.IncompleteRead;
    return .{ .bytes = total, .workers = @intCast(workers) };
}

/// Check if a file exists at the given path.
/// Fallible counterpart for admission/discovery. Only absence means false.
pub fn fileExistsChecked(allocator: std.mem.Allocator, path: []const u8) !bool {
    const path_z = try allocator.dupeSentinel(u8, path, 0);
    defer allocator.free(path_z);
    return fileExistsZChecked(path_z);
}

pub fn fileExistsZChecked(path_z: [:0]const u8) !bool {
    const fd = openReadOnlyZ(path_z) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    defer closeFd(fd);
    return true;
}

pub fn fileExistsInDirChecked(allocator: std.mem.Allocator, dir: []const u8, name: []const u8) !bool {
    const path = try std.fs.path.join(allocator, &.{ dir, name });
    defer allocator.free(path);
    return fileExistsChecked(allocator, path);
}

pub fn fileExists(allocator: std.mem.Allocator, path: []const u8) bool {
    const path_z = allocator.dupeSentinel(u8, path, 0) catch return false;
    defer allocator.free(path_z);
    return fileExistsZ(path_z);
}

/// Check if a file exists (null-terminated path, no allocation).
pub fn fileExistsZ(path_z: [:0]const u8) bool {
    const fd = openReadOnlyZ(path_z) catch return false;
    closeFd(fd);
    return true;
}

/// Atomically publish a path without replacing an existing destination.
/// Prepared checkpoint directories use this after fully syncing a sibling
/// temporary directory, so concurrent creators cannot clobber each other.
pub fn renameNoReplace(allocator: std.mem.Allocator, old_path: []const u8, new_path: []const u8) !void {
    if (comptime builtin.os.tag != .linux) return error.UnsupportedPlatform;
    const old_z = try allocator.dupeSentinel(u8, old_path, 0);
    defer allocator.free(old_z);
    const new_z = try allocator.dupeSentinel(u8, new_path, 0);
    defer allocator.free(new_z);
    const linux = std.os.linux;
    switch (linux.errno(linux.renameat2(
        linux.AT.FDCWD,
        old_z.ptr,
        linux.AT.FDCWD,
        new_z.ptr,
        .{ .NOREPLACE = true },
    ))) {
        .SUCCESS => {},
        .EXIST => return error.PathAlreadyExists,
        .NOENT => return error.FileNotFound,
        .XDEV => return error.RenameAcrossMountPoints,
        .NOTDIR => return error.NotDir,
        .ACCES, .PERM => return error.AccessDenied,
        else => return error.RenameFailed,
    }
}

fn statOpenFileLinux(fd: std.posix.fd_t, mask: std.os.linux.STATX) error{StatFailed}!std.os.linux.Statx {
    const linux = std.os.linux;
    while (true) {
        var stat = std.mem.zeroes(linux.Statx);
        switch (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, mask, &stat))) {
            .SUCCESS => return stat,
            .INTR => continue,
            else => return error.StatFailed,
        }
    }
}

fn fileSizeFromFd(fd: std.posix.fd_t) !usize {
    if (comptime builtin.os.tag == .linux) {
        const stat = try statOpenFileLinux(fd, .{ .SIZE = true });
        if (!stat.mask.SIZE) return error.StatFailed;
        return @intCast(stat.size);
    } else if (comptime builtin.link_libc) {
        var stat_buf: c.struct_stat = undefined;
        if (c.fstat(fd, &stat_buf) != 0) return error.StatFailed;
        return @intCast(statSize(stat_buf));
    } else {
        const file: std.Io.File = .{ .handle = fd, .flags = .{ .nonblocking = false } };
        const stat = try file.stat(std.Options.debug_io);
        return @intCast(stat.size);
    }
}

fn statSize(stat: c.struct_stat) std.c.off_t {
    if (@hasField(c.struct_stat, "st_size")) return stat.st_size;
    return stat.size;
}

const Advice = enum { sequential, random, dont_need, populate_read };

fn openReadOnlyZ(path_z: [:0]const u8) !std.posix.fd_t {
    // std.posix.openatZ preserves actionable failures such as AccessDenied,
    // NotDir, and descriptor exhaustion while still retrying EINTR. Flattening
    // every failure to FileNotFound makes callers misreport operational faults
    // as absent model metadata.
    return std.posix.openatZ(std.posix.AT.FDCWD, path_z.ptr, .{ .ACCMODE = .RDONLY }, 0);
}

fn closeFd(fd: std.posix.fd_t) void {
    if (comptime builtin.os.tag == .freestanding) return;
    if (comptime builtin.link_libc) {
        _ = c.close(fd);
    } else {
        _ = std.posix.system.close(fd);
    }
}

fn readAt(fd: std.posix.fd_t, buf: []u8, offset: u64) !usize {
    // Prefer the raw Linux syscall even in libc-linked builds so the hot
    // prefetch/read path can distinguish and retry EINTR deterministically.
    if (builtin.os.tag == .linux) {
        while (true) {
            const rc = std.os.linux.pread(fd, buf.ptr, buf.len, @intCast(offset));
            switch (std.os.linux.errno(rc)) {
                .SUCCESS => return @intCast(rc),
                .INTR => continue,
                else => return error.ReadFailed,
            }
        }
    }
    if (comptime builtin.link_libc) {
        // Darwin rejects a single read above INT_MAX. The region reader
        // advances the destination and file offset after each partial read.
        const count = @min(buf.len, std.math.maxInt(i32));
        const file_offset = std.math.cast(std.c.off_t, offset) orelse return error.ReadFailed;
        while (true) {
            const n = c.pread(fd, buf.ptr, count, file_offset);
            switch (std.c.errno(n)) {
                .SUCCESS => return @intCast(n),
                .INTR => continue,
                else => return error.ReadFailed,
            }
        }
    }
    return error.ReadFailed;
}

fn writeAllAt(fd: std.posix.fd_t, bytes: []const u8, offset: u64) !void {
    var total: usize = 0;
    while (total < bytes.len) {
        const write_off = try std.math.add(u64, offset, total);
        const n = if (comptime builtin.link_libc) blk: {
            const rc = c.pwrite(fd, bytes.ptr + total, bytes.len - total, @intCast(write_off));
            if (rc < 0) return error.WriteFailed;
            break :blk @as(usize, @intCast(rc));
        } else blk: {
            if (builtin.os.tag == .linux) {
                while (true) {
                    const rc = std.os.linux.pwrite(fd, bytes.ptr + total, bytes.len - total, @intCast(write_off));
                    switch (std.os.linux.errno(rc)) {
                        .SUCCESS => break :blk @as(usize, @intCast(rc)),
                        .INTR => continue,
                        else => return error.WriteFailed,
                    }
                }
            }
            return error.WriteFailed;
        };
        if (n == 0) return error.IncompleteWrite;
        total += n;
    }
}

fn advise(ptr: [*]u8, len: usize, advice: Advice) void {
    _ = tryAdvise(ptr, len, advice);
}

fn tryAdvise(ptr: [*]u8, len: usize, advice: Advice) bool {
    if (comptime builtin.link_libc) {
        const c_advice: u32 = switch (advice) {
            .sequential => c.MADV_SEQUENTIAL,
            .random => c.MADV_RANDOM,
            .dont_need => c.MADV_DONTNEED,
            // Linux UAPI MADV_POPULATE_READ, introduced in 5.14. The Zig
            // standard library currently exposes the constants through PAGEOUT.
            .populate_read => if (comptime supports_posix_file_advice) 22 else return false,
        };
        const page_size = std.heap.pageSize();
        const start = @intFromPtr(ptr);
        const aligned_start = std.mem.alignBackward(usize, start, page_size);
        const prefix = start - aligned_start;
        const advised_len = len + prefix;
        const aligned_ptr: *align(std.heap.page_size_min) anyopaque = @ptrFromInt(aligned_start);
        return c.madvise(aligned_ptr, advised_len, c_advice) == 0;
    }
    return false;
}

/// Join a directory and filename, then check existence.
pub fn fileExistsInDir(allocator: std.mem.Allocator, dir: []const u8, name: []const u8) bool {
    const path = std.fmt.allocPrint(allocator, "{s}/{s}", .{ dir, name }) catch return false;
    defer allocator.free(path);
    return fileExists(allocator, path);
}

/// Join a directory and filename, then read the file.
pub fn readFileFromDir(allocator: std.mem.Allocator, dir: []const u8, name: []const u8) ![]u8 {
    const path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ dir, name });
    defer allocator.free(path);
    return readFile(allocator, path);
}

test "fileExistsZ on nonexistent" {
    try std.testing.expect(!fileExistsZ("/tmp/this_file_should_not_exist_antfly_zig_test"));
}

test "readFile preserves non-missing open failures" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "not-a-directory", .data = "file" });

    const path = try std.fs.path.join(allocator, &.{
        ".zig-cache",
        "tmp",
        tmp.sub_path[0..],
        "not-a-directory",
        "metadata.json",
    });
    defer allocator.free(path);

    try std.testing.expectError(error.NotDir, readFile(allocator, path));
}

test "sameOpenFile compares independent descriptors by device and inode" {
    if (comptime builtin.os.tag != .linux and !builtin.link_libc) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "first", .data = "same bytes" });
    try tmp.dir.writeFile(io, .{ .sub_path = "second", .data = "same bytes" });
    try tmp.dir.hardLink("first", tmp.dir, "alias", io, .{});
    const first = try tmp.dir.openFile(io, "first", .{});
    defer first.close(io);
    const alias = try tmp.dir.openFile(io, "alias", .{});
    defer alias.close(io);
    const second = try tmp.dir.openFile(io, "second", .{});
    defer second.close(io);
    try std.testing.expect(try sameOpenFile(first.handle, alias.handle));
    try std.testing.expect(!try sameOpenFile(first.handle, second.handle));
}

test "MmapRegion advice preserves readable mapped data" {
    const allocator = std.testing.allocator;

    // Write a temp file with known content.
    const path_buf = try std.fmt.allocPrint(allocator, "/tmp/antfly_mmap_test_data_{d}", .{std.posix.system.getpid()});
    defer allocator.free(path_buf);
    const payload = "Hello, mmap! This is test data for the MmapRegion verification test.";
    {
        var file = try std.Io.Dir.createFileAbsolute(std.testing.io, path_buf, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, payload);
    }
    defer std.Io.Dir.deleteFileAbsolute(std.testing.io, path_buf) catch {};

    // mmap and verify contents
    var region = try MmapRegion.init(allocator, path_buf);
    defer region.deinit();

    try std.testing.expectEqual(payload.len, region.data.len);
    try std.testing.expectEqualSlices(u8, payload, region.data[0..payload.len]);

    // adviseRandom should not fail
    region.adviseRandom();

    // Data should still be readable after advice change
    try std.testing.expectEqualSlices(u8, payload, region.data[0..payload.len]);

    // DONTNEED only releases clean page-cache residency. It must not invalidate
    // the mapping or change the file-backed contents.
    region.discardFileRange(7, 13);
    try std.testing.expectEqualSlices(u8, payload, region.data[0..payload.len]);
    try std.testing.expect(region.discard_on_deinit);
    region.preserveFileCacheOnDeinit();
    try std.testing.expect(!region.discard_on_deinit);
}

test "mmapTempCopy maps unlinked temp data" {
    const payload = "temporary mapped payload";
    var region = try mmapTempCopy(std.testing.allocator, "antfly-inference-mmap-temp-test", payload);
    defer region.deinit();

    try std.testing.expectEqual(payload.len, region.data.len);
    try std.testing.expectEqualSlices(u8, payload, region.data[0..payload.len]);
}

test "parallel checkpoint reads preserve unaligned extents and join on short reads" {
    if (comptime builtin.os.tag != .linux) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "bank", .{ .read = true });
    defer file.close(io);

    const count = 64 * 1024 * 1024 + 37;
    const offset = 19;
    const payload = try std.testing.allocator.alloc(u8, offset + count);
    defer std.testing.allocator.free(payload);
    for (payload, 0..) |*b, i| b.* = @truncate(i ^ (i >> 13) ^ (i >> 21));
    try file.writeStreamingAll(io, payload);
    const output = try std.testing.allocator.alloc(u8, count + 2);
    defer std.testing.allocator.free(output);
    @memset(output, 0xA5);
    try readRegionParallelFromFd(file.handle, output[1..][0..count], offset);
    try std.testing.expectEqualSlices(u8, payload[offset..], output[1..][0..count]);
    try std.testing.expectError(error.IncompleteRead, readRegionParallelFromFd(file.handle, output[1..][0..count], offset + 1));
    try std.testing.expectEqual(@as(u8, 0xA5), output[0]);
    try std.testing.expectEqual(@as(u8, 0xA5), output[count + 1]);
}

test "prefetchFile reads every byte with bounded workers" {
    if (comptime !link_libc or builtin.os.tag == .windows or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const path = try std.fmt.allocPrint(
        allocator,
        "/tmp/antfly-prefetch-test-{d}.bin",
        .{std.posix.system.getpid()},
    );
    defer allocator.free(path);
    defer std.Io.Dir.deleteFileAbsolute(std.testing.io, path) catch {};
    const payload = try allocator.alloc(u8, 1024 * 1024 + 37);
    defer allocator.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @truncate(index);
    var file = try std.Io.Dir.createFileAbsolute(std.testing.io, path, .{ .truncate = true });
    try file.writeStreamingAll(std.testing.io, payload);
    file.close(std.testing.io);

    if (comptime supports_posix_file_advice) try std.testing.expectEqual(@as(u64, payload.len), try readAheadFile(allocator, path));

    var inline_io = std.Io.Threaded.init(allocator, .{ .async_limit = .nothing, .concurrent_limit = .nothing });
    defer inline_io.deinit();
    for ([_]std.Io{ std.testing.io, inline_io.io() }) |io| {
        for ([_]u8{ 0, 4, 32 }) |workers| {
            const result = if (comptime supports_posix_file_advice)
                try prefetchFile(io, allocator, path, workers)
            else blk: {
                // Darwin lacks posix_fadvise but exercises the same bounded
                // pread/group implementation through an already-open file.
                const path_z = try allocator.dupeSentinel(u8, path, 0);
                defer allocator.free(path_z);
                const fd = try openReadOnlyZ(path_z);
                defer closeFd(fd);
                break :blk try prefetchFileContents(io, allocator, fd, try fileSizeFromFd(fd), std.math.clamp(@as(usize, workers), 1, 8));
            };
            try std.testing.expectEqual(@as(u64, payload.len), result.bytes);
            try std.testing.expectEqual(std.math.clamp(workers, 1, 8), result.workers);
        }
    }
}

pub fn writeF32LeFile(allocator: std.mem.Allocator, io: std.Io, path: []const u8, values: []const f32) !void {
    const byte_count = std.math.mul(usize, values.len, @sizeOf(f32)) catch return error.RequestTooLarge;
    const bytes = try allocator.alloc(u8, byte_count);
    defer allocator.free(bytes);
    for (values, 0..) |value, i| {
        std.mem.writeInt(u32, bytes[i * 4 ..][0..4], @bitCast(value), .little);
    }
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = bytes });
}

test "retained ONNX borrowed graph mappings leave acquisition handles open" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "graph", .data = "graph bytes" });
    const file = try tmp.dir.openFile(io, "graph", .{});
    defer file.close(io);
    var mapping = try MmapRegion.initFromFile(file, 1024);
    try std.testing.expectEqualStrings("graph bytes", mapping.data);
    mapping.deinit();
    var bytes: [11]u8 = undefined;
    try std.testing.expectEqual(@as(usize, bytes.len), try file.readPositionalAll(io, &bytes, 0));
    try std.testing.expectEqualStrings("graph bytes", &bytes);
    try std.testing.expectError(error.FileTooLarge, MmapRegion.initFromFile(file, 3));
}

test "consumer sequential advice is confined to the selected mapping span" {
    var region = try mmapTempCopy(std.testing.allocator, "native-cpu-sequential-scan", "checkpoint selected tensor trailing tensor");
    defer region.deinit();
    region.adviseRandom();
    var scan = MmapRegion.SequentialRead.begin(region.data, region.data[11..26]);
    scan.populateForRead();
    try std.testing.expectEqualSlices(u8, "selected tensor", scan.bytes);
    scan.deinit();
    scan.deinit();
    try std.testing.expectEqual(@as(usize, 0), scan.bytes.len);
    try std.testing.expectEqual(@as(usize, 0), MmapRegion.SequentialRead.begin(null, region.data).bytes.len);
    try std.testing.expectEqual(@as(usize, 0), MmapRegion.SequentialRead.begin(region.data, "heap allocation").bytes.len);
    try std.testing.expectEqual(@as(usize, 0), MmapRegion.SequentialRead.begin(region.data[11..26], region.data[11..27]).bytes.len);
    try std.testing.expectEqualSlices(u8, "checkpoint selected tensor trailing tensor", region.data);
}

test "Gemma4 CUDA uploaded mapping advice preserves unaligned bytes and neighboring tensors" {
    const a = std.testing.allocator;
    const bytes = try a.alloc(u8, 16384);
    defer a.free(bytes);
    for (bytes, 0..) |*byte, i| byte.* = @truncate(i * 37);
    var region = try mmapTempCopy(a, "uploaded-mapping", bytes);
    defer region.deinit();
    if (comptime supports_posix_file_advice) {
        try MmapRegion.releaseMappedPages(region.data[13..8197]);
        try MmapRegion.releaseMappedPages(&.{});
    }
    MmapRegion.adviseBytesDontNeed(region.data[13..8197]);
    MmapRegion.adviseBytesDontNeed(&.{});
    try std.testing.expectEqualSlices(u8, bytes, region.data);
    MmapRegion.adviseBytesDontNeed(region.data);
    try std.testing.expectEqualSlices(u8, bytes, region.data);
}
