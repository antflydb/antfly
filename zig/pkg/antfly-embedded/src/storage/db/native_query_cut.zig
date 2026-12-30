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

//! Durable query generations. Immutable runs are linked, committed WAL
//! prefixes are copied within a fixed budget, and readers never lock apply.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const backup = @import("native_backup.zig");
const seal = @import("native_backup_seal.zig");
const Namespace = @import("doc_identity_namespace.zig").Namespace;
const Cancellation = @import("antfly_cancellation").CancellationToken;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const A = std.mem.Allocator;
pub const ttl_ms = @import("native_query_cut_contract.zig").ttl_ms;
pub const max_cuts = 64;
pub const Limits = struct { max_cuts: usize = 64, max_bytes: u64 = 64 * 1024 * 1024 * 1024 };
pub const Request = @import("native_query_cut_contract.zig").Request;
pub const Control = struct {
    parent: Cancellation,
    deadline_ns: u64,
    pub fn forRequest(request: Request, parent: Cancellation) Control {
        const now = @import("antfly_platform").time.monotonicNs();
        const expiry = now +| (request.expires_ms -| nowMs()) *| std.time.ns_per_ms;
        return .{ .parent = parent, .deadline_ns = if (request.timeout_ms) |ms| @min(expiry, now +| ms *| std.time.ns_per_ms) else expiry };
    }
    fn check(raw: *const anyopaque) !void {
        const self: *const Control = @ptrCast(@alignCast(raw));
        try self.parent.check();
        if (@import("antfly_platform").time.monotonicNs() >= self.deadline_ns) return error.DeadlineExceeded;
    }
    fn cancelled(raw: *const anyopaque) bool {
        check(raw) catch return true;
        return false;
    }
    pub fn token(self: *const Control) Cancellation {
        return .{ .ptr = self, .is_cancelled_fn = cancelled, .check_fn = check };
    }
};
pub const Manifest = struct {
    version: u16 = 1,
    request: Request,
    namespace: Namespace,
    sequence: u64,
    files: []const seal.File,
    reuse_digest: ?[32]u8 = null,
};
pub fn nowMs() u64 {
    return @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
}
pub fn pathAlloc(a: A, db_path: []const u8, id: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{s}.query-pins/{s}", .{ db_path, id });
}
pub fn finish(a: A, io: std.Io, root: []const u8, request: Request, namespace: Namespace, sequence: u64, cancellation: Cancellation) !void {
    return finishWithReuseDigest(a, io, root, request, namespace, sequence, null, cancellation);
}
pub fn finishWithReuseDigest(a: A, io: std.Io, root: []const u8, request: Request, namespace: Namespace, sequence: u64, reuse_digest: ?[32]u8, cancellation: Cancellation) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const pa = arena.allocator();
    const inventory = try seal.inventoryAlloc(pa, io, root, cancellation);
    var files: std.ArrayList(seal.File) = .empty;
    for (inventory) |file| {
        if (std.mem.eql(u8, file.path, "query-cut.json") or std.mem.eql(u8, file.path, "query-remote.json")) continue;
        try files.append(pa, file);
    }
    try writeManifest(pa, io, root, .{ .request = request, .namespace = namespace, .sequence = sequence, .files = files.items, .reuse_digest = reuse_digest });
}

/// The caller supplies an arena and the immutable extents of the checkpoint.
/// Lite keeps mutable reader registration files beside its sealed image.
pub fn writeManifest(pa: A, io: std.Io, root: []const u8, manifest: Manifest) !void {
    const bytes = try std.json.Stringify.valueAlloc(pa, manifest, .{});
    if (bytes.len > backup.max_manifest_bytes) return error.QueryCandidateBudgetExceeded;
    _ = try backup.writeFileDurable(io, try std.fmt.allocPrint(pa, "{s}/query-cut.json", .{root}), bytes);
    try fs_paths.syncDirPortable(io, root);
}
/// Extend only an unpublished local warm hint. Call under the parent guard;
/// foreground bindings are immutable and never pass through this operation.
pub fn renewWarm(allocator: A, io: std.Io, root: []const u8, previous: Request, request: Request, namespace: Namespace, cancellation: Cancellation) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Expiry is optional hint metadata. Validate its original binding without
    // requiring that its old deadline still be current.
    const path = try std.fs.path.join(a, &.{ root, "query-cut.json" });
    const bytes = try backup.readFileAlloc(a, io, path, backup.max_manifest_bytes);
    var manifest = try record_reader.parseFromSliceLeaky(Manifest, a, bytes, .{});
    try validateManifestBinding(manifest, previous, namespace);
    try cancellation.check();
    manifest.request = request;
    _ = try backup.writeFileDurable(io, path, try std.json.Stringify.valueAlloc(a, manifest, .{}));
    try fs_paths.syncDirPortable(io, root);
}

/// Clone an already sealed local checkpoint under the parent publication
/// guard. The new manifest binds its own cursor expiry; no live read is reused.
pub fn clone(allocator: A, io: std.Io, source: []const u8, target: []const u8, previous: Request, request: Request, namespace: Namespace, cancellation: Cancellation) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try validate(a, io, source, previous, namespace, cancellation);
    const bytes = try backup.readFileAlloc(a, io, try std.fs.path.join(a, &.{ source, "query-cut.json" }), backup.max_manifest_bytes);
    const manifest = try record_reader.parseFromSliceLeaky(Manifest, a, bytes, .{});
    const staging = try std.fmt.allocPrint(a, "{s}.staging", .{target});
    try std.Io.Dir.cwd().deleteTree(io, staging);
    try fs_paths.createDirPathPortable(io, staging);
    errdefer std.Io.Dir.cwd().deleteTree(io, staging) catch {};
    for (manifest.files) |file| {
        try cancellation.check();
        const from = try std.fs.path.join(a, &.{ source, file.path });
        const to = try std.fs.path.join(a, &.{ staging, file.path });
        try fs_paths.createDirPathPortable(io, std.fs.path.dirname(to).?);
        try std.Io.Dir.cwd().hardLink(from, .cwd(), to, io, .{});
    }
    const rebound = try std.json.Stringify.valueAlloc(a, Manifest{ .request = request, .namespace = namespace, .sequence = manifest.sequence, .files = manifest.files, .reuse_digest = manifest.reuse_digest }, .{});
    _ = try backup.writeFileDurable(io, try std.fs.path.join(a, &.{ staging, "query-cut.json" }), rebound);
    _ = try seal.inventoryAlloc(a, io, staging, cancellation);
    try fs_paths.syncDirPortable(io, staging);
    try std.Io.Dir.rename(.cwd(), staging, .cwd(), target, io);
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(target).?);
}

pub fn validate(a: A, io: std.Io, root: []const u8, request: Request, namespace: Namespace, cancellation: Cancellation) !void {
    _ = try validateWithSourceProof(a, io, root, request, namespace, cancellation);
}
/// Validate committed metadata without touching payload files. Callers first
/// validate the request; readers separately validate the physical inventory.
/// Transport deadlines do not belong to an immutable generation's identity.
pub fn validateManifestBinding(manifest: Manifest, request: Request, namespace: Namespace) !void {
    if (manifest.version != 1 or !manifest.namespace.eql(namespace) or manifest.request.table_id != request.table_id or manifest.request.expires_ms != request.expires_ms or !std.mem.eql(u8, manifest.request.id, request.id)) return error.CatalogGenerationChanged;
    if (!manifest.request.indexesEqual(request)) return error.CatalogGenerationChanged;
    if (manifest.files.len > seal.max_files) return error.CatalogGenerationChanged;
}

/// Return the already-fenced owner proof only after validating this cut's
/// complete physical manifest. Legacy cuts deliberately return null.
pub fn validateWithSourceProof(a: A, io: std.Io, root: []const u8, request: Request, namespace: Namespace, cancellation: Cancellation) !?[32]u8 {
    return validateRetainedWithSourceProof(a, io, root, request, namespace, request.expires_ms, cancellation);
}

/// Validate a physical generation that an alias keeps readable until
/// `retained_until_ms`, possibly past the generation's own expiry. The binding
/// still names the generation's original request.
pub fn validateRetainedWithSourceProof(a: A, io: std.Io, root: []const u8, request: Request, namespace: Namespace, retained_until_ms: u64, cancellation: Cancellation) !?[32]u8 {
    var horizon = request;
    horizon.expires_ms = @max(request.expires_ms, retained_until_ms);
    try horizon.validate(nowMs());
    const path = try std.fmt.allocPrint(a, "{s}/query-cut.json", .{root});
    defer a.free(path);
    const bytes = backup.readFileAlloc(a, io, path, backup.max_manifest_bytes) catch |err| switch (err) {
        error.FileNotFound => return error.CatalogGenerationChanged,
        else => return err,
    };
    defer a.free(bytes);
    var parsed = record_reader.parseFromSlice(Manifest, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.CatalogGenerationChanged,
    };
    defer parsed.deinit();
    const manifest = parsed.value;
    try validateManifestBinding(manifest, request, namespace);
    for (manifest.files) |file| {
        try cancellation.check();
        if (std.fs.path.isAbsolute(file.path) or std.mem.indexOf(u8, file.path, "..") != null or std.mem.indexOfAny(u8, file.path, "\\\x00") != null) return error.CatalogGenerationChanged;
        const absolute = try std.fmt.allocPrint(a, "{s}/{s}", .{ root, file.path });
        defer a.free(absolute);
        const stat = backup.statRegularFile(io, absolute) catch |err| switch (err) {
            error.FileNotFound => return error.CatalogGenerationChanged,
            else => return err,
        };
        if (stat.inode != file.inode or stat.size != file.size or stat.mtime.toNanoseconds() != file.mtime_ns) return error.CatalogGenerationChanged;
    }
    return manifest.reuse_digest;
}

pub const Guard = struct {
    io: std.Io,
    file: std.Io.File,
    pub fn deinit(self: *Guard) void {
        self.file.unlock(self.io);
        self.file.close(self.io);
    }
};
/// Acquire while holding the parent guard, before validating/opening files.
/// The returned lease belongs to the frozen DB and outlives every file read.
pub fn readLease(a: A, io: std.Io, db_path: []const u8, id: []const u8, cancellation: Cancellation) !Guard {
    const path = try std.fmt.allocPrint(a, "{s}.query-pins/{s}.lease", .{ db_path, id });
    defer a.free(path);
    return readLeasePath(io, path, cancellation);
}
fn readLeasePath(io: std.Io, path: []const u8, cancellation: Cancellation) !Guard {
    try cancellation.check();
    const file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false });
    errdefer file.close(io);
    while (true) {
        try cancellation.check();
        if (try file.tryLock(io, .shared)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return .{ .io = io, .file = file };
}
const ReadLeaseOwner = struct {
    allocator: A,
    guard: Guard,

    fn release(raw: *anyopaque) callconv(.c) void {
        const self: *ReadLeaseOwner = @ptrCast(@alignCast(raw));
        const allocator = self.allocator;
        self.guard.deinit();
        allocator.destroy(self);
    }
};
pub fn readLeaseOwned(a: A, io: std.Io, db_path: []const u8, id: []const u8, cancellation: Cancellation) !@import("native_query_cut_contract.zig").ReadLease {
    var guard = try readLease(a, io, db_path, id, cancellation);
    return ownReadLease(a, &guard);
}
/// Shared reader exclusion for a durable generation outside query-cache GC.
pub fn readLeaseAtPathOwned(a: A, io: std.Io, path: []const u8, cancellation: Cancellation) !@import("native_query_cut_contract.zig").ReadLease {
    var guard = try readLeasePath(io, path, cancellation);
    return ownReadLease(a, &guard);
}
fn ownReadLease(a: A, guard: *Guard) !@import("native_query_cut_contract.zig").ReadLease {
    errdefer guard.deinit();
    const owner = try a.create(ReadLeaseOwner);
    owner.* = .{ .allocator = a, .guard = guard.* };
    return .{ .context = owner, .release = ReadLeaseOwner.release };
}

test "external lake native warming rejects canceled uncontended publication and reader locks" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("native-canceled-lock");
    defer directory.cleanup();
    const db_path = try std.fmt.allocPrint(a, "{s}/db", .{directory.path()});
    defer a.free(db_path);
    const id: [64]u8 = @splat('a');
    var stopped = std.atomic.Value(bool).init(true);
    const token: Cancellation = .fromAtomic(&stopped);
    try std.testing.expectError(error.Canceled, lock(a, io, db_path, token));
    var parent = try lock(a, io, db_path, .none);
    defer parent.deinit();
    try std.testing.expectError(error.Canceled, readLeaseOwned(a, io, db_path, &id, token));
    const path = try std.fmt.allocPrint(a, "{s}.query-pins/{s}.lease", .{ db_path, id });
    defer a.free(path);
    const exclusive = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false });
    defer exclusive.close(io);
    try std.testing.expect(try exclusive.tryLock(io, .exclusive));
    exclusive.unlock(io);
}

test "native query owned read lease releases failed admission and closes exactly once" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("native-owned-read-lease");
    defer directory.cleanup();
    const db_path = try std.fmt.allocPrint(a, "{s}/db", .{directory.path()});
    defer a.free(db_path);
    const id: [64]u8 = @splat('a');
    var parent = try lock(a, io, db_path, .none);
    defer parent.deinit();
    const path = try std.fmt.allocPrint(a, "{s}.query-pins/{s}.lease", .{ db_path, id });
    defer a.free(path);
    const exclusive = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false });
    defer exclusive.close(io);

    // The path allocation succeeds; boxing fails after the shared lock was
    // acquired. The failed owner must neither retain the lock nor leak memory.
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 1 });
    try std.testing.expectError(error.OutOfMemory, readLeaseOwned(failing.allocator(), io, db_path, &id, .none));
    try std.testing.expect(try exclusive.tryLock(io, .exclusive));
    exclusive.unlock(io);

    var lease = try readLeaseOwned(a, io, db_path, &id, .none);
    defer lease.deinit() catch unreachable;
    try std.testing.expect(!try exclusive.tryLock(io, .exclusive));
    try lease.deinit();
    try lease.deinit();
    try std.testing.expect(try exclusive.tryLock(io, .exclusive));
    exclusive.unlock(io);

    var invalid: @import("native_query_cut_contract.zig").ReadLease = .{ .version = 0, .context = @ptrFromInt(1), .release = @ptrFromInt(0x1000) };
    try std.testing.expectError(error.UnsupportedVersion, invalid.deinit());
    invalid.version = 1;
    invalid.release = null;
    try std.testing.expectError(error.InvalidArgument, invalid.deinit());
}

pub fn lock(a: A, io: std.Io, db_path: []const u8, cancellation: Cancellation) !Guard {
    try cancellation.check();
    const parent = try std.fmt.allocPrint(a, "{s}.query-pins", .{db_path});
    defer a.free(parent);
    try fs_paths.createDirPathPortable(io, parent);
    const path = try std.fmt.allocPrint(a, "{s}/.lock", .{parent});
    defer a.free(path);
    const file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false });
    errdefer file.close(io);
    while (true) {
        try cancellation.check();
        if (try file.tryLock(io, .exclusive)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return .{ .io = io, .file = file };
}
/// Invalid local generation metadata is disposable, but active local readers
/// still own their files. Call while holding the parent publication guard.
pub fn discardInvalidCache(a: A, io: std.Io, parent: []const u8, id: []const u8, root: []const u8) !void {
    const lease_path = try std.fmt.allocPrint(a, "{s}/{s}.lease", .{ parent, id });
    defer a.free(lease_path);
    const lease = try std.Io.Dir.cwd().createFile(io, lease_path, .{ .truncate = false });
    defer lease.close(io);
    if (!try lease.tryLock(io, .exclusive)) return error.QueryCandidateBudgetExceeded;
    defer lease.unlock(io);
    try std.Io.Dir.cwd().deleteTree(io, root);
    try std.Io.Dir.cwd().deleteFile(io, lease_path);
}

/// Dispose of a statement-owned local cut after its final reader closes.
/// Call under the publication guard; a remaining reader prevents deletion.
/// Cursor generations published to the repository must use expiry instead.
pub fn discardStatement(a: A, io: std.Io, db_path: []const u8, id: []const u8) !void {
    const parent = try std.fmt.allocPrint(a, "{s}.query-pins", .{db_path});
    defer a.free(parent);
    const root = try pathAlloc(a, db_path, id);
    defer a.free(root);
    try discardInvalidCache(a, io, parent, id, root);
}

/// Bounded admission and restart-safe expiry. Call under the store guard.
/// Active readers hold a per-cut lease; GC never removes their files.
pub const Durability = struct {
    ptr: *anyopaque,
    confirm: *const fn (*anyopaque, std.Io, []const u8, Manifest, Cancellation) anyerror!bool,
};
pub fn admit(a: A, io: std.Io, db_path: []const u8, id: []const u8, limits: Limits, cancellation: Cancellation) !void {
    return admitWithDurability(a, io, db_path, id, limits, cancellation, null);
}
pub fn admitWithDurability(a: A, io: std.Io, db_path: []const u8, id: []const u8, limits: Limits, cancellation: Cancellation, durability: ?Durability) !void {
    _ = try admitAvailable(a, io, db_path, id, limits, cancellation, durability);
}

/// The publication lock keeps this byte allowance valid until the caller publishes.
pub fn admitAvailable(a: A, io: std.Io, db_path: []const u8, id: []const u8, limits: Limits, cancellation: Cancellation, durability: ?Durability) !u64 {
    while (true) {
        try cancellation.check();
        if (try admitPass(a, io, db_path, id, limits, cancellation, durability)) |bytes| return bytes;
    }
}
fn admitPass(a: A, io: std.Io, db_path: []const u8, id: []const u8, limits: Limits, cancellation: Cancellation, durability: ?Durability) !?u64 {
    const parent = try std.fmt.allocPrint(a, "{s}.query-pins", .{db_path});
    defer a.free(parent);
    var dir = try std.Io.Dir.cwd().openDir(io, parent, .{ .iterate = true });
    defer dir.close(io);
    var iterator = dir.iterate();
    var retained: usize = 0;
    var existing = false;
    var bytes_retained: u64 = 0;
    var metadata_bytes: usize = 0;
    const Candidate = struct { id: [64]u8, expires_ms: u64 };
    var candidates: std.ArrayList(Candidate) = .empty;
    defer candidates.deinit(a);
    const Extent = struct { inode: u64, size: u64, mtime_ns: i128 };
    var extents: std.AutoHashMapUnmanaged(Extent, void) = .empty;
    defer extents.deinit(a);
    while (try iterator.next(io)) |entry| {
        try cancellation.check();
        if (entry.kind != .directory) continue;
        // The parent guard excludes every capture. These unpublished roots
        // can only belong to an interrupted predecessor.
        if (entry.name.len == 72 and std.mem.endsWith(u8, entry.name, ".staging")) {
            const stale = try std.fmt.allocPrint(a, "{s}/{s}", .{ parent, entry.name });
            defer a.free(stale);
            try std.Io.Dir.cwd().deleteTree(io, stale);
            continue;
        }
        if (entry.name.len != 64) continue;
        if (std.mem.eql(u8, entry.name, id)) existing = true;
        const root = try std.fmt.allocPrint(a, "{s}/{s}", .{ parent, entry.name });
        defer a.free(root);
        const manifest = try std.fmt.allocPrint(a, "{s}/query-cut.json", .{root});
        defer a.free(manifest);
        const bytes = backup.readFileAlloc(a, io, manifest, backup.max_manifest_bytes) catch |err| switch (err) {
            error.FileNotFound => {
                try discardInvalidCache(a, io, parent, entry.name, root);
                if (std.mem.eql(u8, entry.name, id)) existing = false;
                continue;
            },
            else => return err,
        };
        defer a.free(bytes);
        metadata_bytes = std.math.add(usize, metadata_bytes, bytes.len) catch return error.QueryCandidateBudgetExceeded;
        if (metadata_bytes > 64 * 1024 * 1024) return error.QueryCandidateBudgetExceeded;
        var parsed = record_reader.parseFromSlice(Manifest, a, bytes, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => {
                try discardInvalidCache(a, io, parent, entry.name, root);
                if (std.mem.eql(u8, entry.name, id)) existing = false;
                continue;
            },
        };
        defer parsed.deinit();
        if (parsed.value.request.expires_ms +| 30_000 < nowMs()) {
            const lease_path = try std.fmt.allocPrint(a, "{s}/{s}.lease", .{ parent, entry.name });
            defer a.free(lease_path);
            const lease = try std.Io.Dir.cwd().createFile(io, lease_path, .{ .truncate = false });
            defer lease.close(io);
            if (try lease.tryLock(io, .exclusive)) {
                defer lease.unlock(io);
                try std.Io.Dir.cwd().deleteTree(io, root);
                try std.Io.Dir.cwd().deleteFile(io, lease_path);
                continue;
            }
        }
        const warm_marker = try std.fs.path.join(a, &.{ root, ".local-warm" });
        defer a.free(warm_marker);
        const local_warm = exists: {
            std.Io.Dir.cwd().access(io, warm_marker, .{}) catch |err| switch (err) {
                error.FileNotFound => break :exists false,
                else => return err,
            };
            break :exists true;
        };
        // One unpublished slot has its own byte budget. It must never consume
        // a foreground cursor slot or evict a retained reader's local cache.
        if (local_warm) continue;
        retained += 1;
        if (durability != null and !std.mem.eql(u8, entry.name, id)) {
            try candidates.append(a, .{ .id = entry.name[0..64].*, .expires_ms = parsed.value.request.expires_ms });
        }
        if (parsed.value.files.len > seal.max_files) return error.QueryCandidateBudgetExceeded;
        for (parsed.value.files) |file| {
            try cancellation.check();
            const extent: Extent = .{ .inode = file.inode, .size = file.size, .mtime_ns = file.mtime_ns };
            if (extents.count() == 262144 and !extents.contains(extent)) return error.QueryCandidateBudgetExceeded;
            const entry_extent = try extents.getOrPut(a, extent);
            if (entry_extent.found_existing) continue;
            bytes_retained = std.math.add(u64, bytes_retained, file.size) catch return error.QueryCandidateBudgetExceeded;
        }
    }
    if (bytes_retained <= limits.max_bytes and retained <= limits.max_cuts and (existing or retained < limits.max_cuts)) return limits.max_bytes - bytes_retained;
    const proof = durability orelse return error.QueryCandidateBudgetExceeded;
    // Evict only idle local copies with a matching durable generation. A cursor
    // retains its remote authority and can reopen it without materializing files.
    // The parent publication guard prevents a new local reader during this check.
    stable_sort.sort(Candidate, candidates.items, {}, struct {
        fn less(_: void, left: Candidate, right: Candidate) bool {
            if (left.expires_ms != right.expires_ms) return left.expires_ms < right.expires_ms;
            return std.mem.lessThan(u8, &left.id, &right.id);
        }
    }.less);
    for (candidates.items) |candidate| {
        try cancellation.check();
        const lease_path = try std.fmt.allocPrint(a, "{s}/{s}.lease", .{ parent, candidate.id });
        defer a.free(lease_path);
        const lease = try std.Io.Dir.cwd().createFile(io, lease_path, .{ .truncate = false });
        defer lease.close(io);
        if (!try lease.tryLock(io, .exclusive)) continue;
        defer lease.unlock(io);
        const root = try std.fmt.allocPrint(a, "{s}/{s}", .{ parent, candidate.id });
        defer a.free(root);
        const manifest_path = try std.fmt.allocPrint(a, "{s}/query-cut.json", .{root});
        defer a.free(manifest_path);
        const bytes = try backup.readFileAlloc(a, io, manifest_path, backup.max_manifest_bytes);
        defer a.free(bytes);
        var manifest = try record_reader.parseFromSlice(Manifest, a, bytes, .{});
        defer manifest.deinit();
        if (!try proof.confirm(proof.ptr, io, root, manifest.value, cancellation)) continue;
        try cancellation.check();
        try std.Io.Dir.cwd().deleteTree(io, root);
        try std.Io.Dir.cwd().deleteFile(io, lease_path);
        return null; // Recompute shared-extent accounting after deletion.
    }
    return error.QueryCandidateBudgetExceeded;
}

test "retained native query identities reject expiration and path injection" {
    const id: [64]u8 = @splat('a');
    const request: Request = .{ .id = &id, .table_id = 1, .expires_ms = 60_001 };
    try request.validate(1);
    try std.testing.expectError(error.CatalogGenerationChanged, request.validate(60_001));
    var invalid = id;
    invalid[0] = '.';
    try std.testing.expectError(error.InvalidQueryRequest, (Request{ .id = &invalid, .table_id = 1, .expires_ms = 2 }).validate(1));
}

test "external lake native eviction requires idle durable proof and honors cancellation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("native-cache-proof");
    defer directory.cleanup();
    const db_path = try std.fmt.allocPrint(a, "{s}/db", .{directory.path()});
    defer a.free(db_path);
    const old_id: [64]u8 = @splat('a');
    const new_id: [64]u8 = @splat('b');
    const root = try pathAlloc(a, db_path, &old_id);
    defer a.free(root);
    try fs_paths.createDirPathPortable(io, root);
    const path = try std.fmt.allocPrint(a, "{s}/query-cut.json", .{root});
    defer a.free(path);
    const manifest = try std.json.Stringify.valueAlloc(a, Manifest{ .request = .{ .id = &old_id, .table_id = 7, .expires_ms = nowMs() + 300_000 }, .namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 1 }, .sequence = 1, .files = &.{} }, .{});
    defer a.free(manifest);
    _ = try backup.writeFileDurable(io, path, manifest);
    const Proof = struct {
        allowed: bool = false,
        cancel: bool = false,
        cancelled: bool = false,
        calls: usize = 0,
        fn confirm(raw: *anyopaque, _: std.Io, _: []const u8, _: Manifest, _: Cancellation) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.cancelled = self.cancel;
            return self.allowed;
        }
        fn check(raw: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            if (self.cancelled) return error.Cancelled;
        }
        fn isCancelled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.cancelled;
        }
    };
    var proof: Proof = .{};
    const capability: Durability = .{ .ptr = &proof, .confirm = Proof.confirm };
    const limits: Limits = .{ .max_cuts = 1 };
    var guard = try lock(a, io, db_path, .none);
    defer guard.deinit();
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, admit(a, io, db_path, &new_id, limits, .none));
    {
        var reader = try readLease(a, io, db_path, &old_id, .none);
        defer reader.deinit();
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, admitWithDurability(a, io, db_path, &new_id, limits, .none, capability));
        try std.testing.expectEqual(@as(usize, 0), proof.calls);
    }
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, admitWithDurability(a, io, db_path, &new_id, limits, .none, capability));
    try std.Io.Dir.accessAbsolute(io, root, .{});
    proof.allowed = true;
    proof.cancel = true;
    const token: Cancellation = .{ .ptr = &proof, .check_fn = Proof.check, .is_cancelled_fn = Proof.isCancelled };
    try std.testing.expectError(error.Cancelled, admitWithDurability(a, io, db_path, &new_id, limits, token, capability));
    try std.Io.Dir.accessAbsolute(io, root, .{});
    proof.cancel = false;
    proof.cancelled = false;
    try admitWithDurability(a, io, db_path, &new_id, limits, token, capability);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.accessAbsolute(io, root, .{}));
}

test "external lake native cache recomputes shared extent bytes after idle eviction" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("native-cache-shared-bytes");
    defer directory.cleanup();
    const db_path = try std.fmt.allocPrint(a, "{s}/db", .{directory.path()});
    defer a.free(db_path);
    const ids = [_][64]u8{ @splat('a'), @splat('b'), @splat('c') };
    for (ids, 0..) |id, i| {
        const root = try pathAlloc(a, db_path, &id);
        defer a.free(root);
        try fs_paths.createDirPathPortable(io, root);
        const path = try std.fmt.allocPrint(a, "{s}/query-cut.json", .{root});
        defer a.free(path);
        const files = [_]seal.File{.{ .path = "data.log", .size = 8, .inode = if (i < 2) 1 else 2, .mtime_ns = 1 }};
        const bytes = try std.json.Stringify.valueAlloc(a, Manifest{ .request = .{ .id = &id, .table_id = 7, .expires_ms = nowMs() + 300_000 + i }, .namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 1 }, .sequence = 1, .files = &files }, .{});
        defer a.free(bytes);
        _ = try backup.writeFileDurable(io, path, bytes);
    }
    const Proof = struct {
        fn confirm(raw: *anyopaque, _: std.Io, _: []const u8, _: Manifest, _: Cancellation) !bool {
            const calls: *usize = @ptrCast(@alignCast(raw));
            calls.* += 1;
            return true;
        }
    };
    var calls: usize = 0;
    var guard = try lock(a, io, db_path, .none);
    defer guard.deinit();
    const next_id: [64]u8 = @splat('d');
    try std.testing.expectEqual(@as(u64, 4), try admitAvailable(a, io, db_path, &next_id, .{ .max_bytes = 20 }, .none, null));
    try admitWithDurability(a, io, db_path, &ids[2], .{ .max_cuts = 3, .max_bytes = 8 }, .none, .{ .ptr = &calls, .confirm = Proof.confirm });
    // Removing one of two links cannot release their shared extent's budget.
    try std.testing.expectEqual(@as(usize, 2), calls);
    for (ids, 0..) |id, i| {
        const root = try pathAlloc(a, db_path, &id);
        defer a.free(root);
        if (i < 2) try std.testing.expectError(error.FileNotFound, std.Io.Dir.accessAbsolute(io, root, .{})) else try std.Io.Dir.accessAbsolute(io, root, .{});
    }
}

test "statement cut cleanup protects readers and immediately frees admission" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("statement-cut-release");
    defer directory.cleanup();
    const db_path = try std.fmt.allocPrint(a, "{s}/db", .{directory.path()});
    defer a.free(db_path);
    const id: [64]u8 = @splat('a');
    const next: [64]u8 = @splat('b');
    const root = try pathAlloc(a, db_path, &id);
    defer a.free(root);
    try fs_paths.createDirPathPortable(io, root);
    const manifest_path = try std.fmt.allocPrint(a, "{s}/query-cut.json", .{root});
    defer a.free(manifest_path);
    const bytes = try std.json.Stringify.valueAlloc(a, Manifest{ .request = .{ .id = &id, .table_id = 7, .expires_ms = nowMs() + 30_000 }, .namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 1 }, .sequence = 1, .files = &.{} }, .{});
    defer a.free(bytes);
    _ = try backup.writeFileDurable(io, manifest_path, bytes);
    var guard = try lock(a, io, db_path, .none);
    defer guard.deinit();
    {
        var reader = try readLease(a, io, db_path, &id, .none);
        defer reader.deinit();
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, discardStatement(a, io, db_path, &id));
        try std.Io.Dir.accessAbsolute(io, root, .{});
    }
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, admit(a, io, db_path, &next, .{ .max_cuts = 1 }, .none));
    try discardStatement(a, io, db_path, &id);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.accessAbsolute(io, root, .{}));
    try admit(a, io, db_path, &next, .{ .max_cuts = 1 }, .none);
}

test "logical value source reuse proof requires a validated complete cut" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("value-source-proof");
    defer directory.cleanup();
    try fs_paths.createDirPathPortable(io, directory.path());
    const source = try std.fmt.allocPrint(a, "{s}/source.data", .{directory.path()});
    defer a.free(source);
    _ = try backup.writeFileDurable(io, source, "original");
    const id: [64]u8 = @splat('c');
    const request: Request = .{ .id = &id, .table_id = 7, .expires_ms = nowMs() + 60000 };
    const namespace: Namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 1 };
    const proof: [32]u8 = @splat(77);
    try finishWithReuseDigest(a, io, directory.path(), request, namespace, 10, proof, .{});
    try std.testing.expectEqualSlices(u8, &proof, &(try validateWithSourceProof(a, io, directory.path(), request, namespace, .{})).?);
    _ = try backup.writeFileDurable(io, source, "different content");
    try std.testing.expectError(error.CatalogGenerationChanged, validateWithSourceProof(a, io, directory.path(), request, namespace, .{}));
    try finish(a, io, directory.path(), request, namespace, 11, .{});
    try std.testing.expect(try validateWithSourceProof(a, io, directory.path(), request, namespace, .{}) == null);
}

test "time series manifest binds indexes independently of transport deadline" {
    const id: [64]u8 = @splat('a');
    const namespace: Namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 1 };
    const request: Request = .{ .id = &id, .table_id = 7, .expires_ms = 300000, .timeout_ms = 100, .indexes = &.{ "a", "b" } };
    const manifest: Manifest = .{ .request = request, .namespace = namespace, .sequence = 1, .files = &.{} };
    var retry = request;
    retry.timeout_ms = 10;
    try validateManifestBinding(manifest, retry, namespace);
    retry.indexes = null;
    try std.testing.expectError(error.CatalogGenerationChanged, validateManifestBinding(manifest, retry, namespace));
    retry.indexes = &.{};
    try std.testing.expectError(error.CatalogGenerationChanged, validateManifestBinding(manifest, retry, namespace));
    retry.indexes = &.{ "b", "a" };
    try std.testing.expectError(error.CatalogGenerationChanged, validateManifestBinding(manifest, retry, namespace));
}

test "external lake native private GC expires idle cuts but preserves active reader leases" {
    const cut = @This();
    const fs = fs_paths;
    const Collector = @import("native_query_cut_gc.zig").Collector;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("private-expiry");
    defer directory.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const db = directory.path();
    const namespace = @import("doc_identity_namespace.zig").Namespace{ .table_id = 7, .shard_id = 1, .range_id = 1 };
    const now = cut.nowMs();
    const old: cut.Request = .{ .id = &@as([64]u8, @splat('a')), .table_id = 7, .expires_ms = now -| 60_000 };
    const fresh: cut.Request = .{ .id = &@as([64]u8, @splat('b')), .table_id = 7, .expires_ms = now + 300_000 };
    for ([_]cut.Request{ old, fresh }) |request| {
        const root = try cut.pathAlloc(scratch, db, request.id);
        try fs.createDirPathPortable(io, root);
        _ = try backup.writeFileDurable(io, try std.fs.path.join(scratch, &.{ root, "payload" }), "retained");
        try cut.finish(a, io, root, request, namespace, 1, .none);
    }
    const old_root = try cut.pathAlloc(scratch, db, old.id);
    const new_root = try cut.pathAlloc(scratch, db, fresh.id);
    var lease = try cut.readLease(a, io, db, old.id, .none);
    var lease_open = true;
    defer if (lease_open) lease.deinit();
    var collector: Collector = .{ .a = a };
    defer collector.deinit(io);
    for (0..256) |_| {
        if (try collector.step(io, db, now, 1, .none)) break;
    }
    try std.Io.Dir.cwd().access(io, old_root, .{});
    try std.Io.Dir.cwd().access(io, new_root, .{});
    lease.deinit();
    lease_open = false;
    var complete = false;
    for (0..256) |_| {
        if (try collector.step(io, db, now, 1, .none)) {
            complete = true;
            break;
        }
    }
    try std.testing.expect(complete);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, old_root, .{}));
    try std.Io.Dir.cwd().access(io, new_root, .{});
    const staging = try std.fmt.allocPrint(scratch, "{s}.staging", .{old_root});
    try fs.createDirPathPortable(io, staging);
    _ = try backup.writeFileDurable(io, try std.fs.path.join(scratch, &.{ staging, "partial" }), "partial");
    var retired = false;
    for (0..256) |_| {
        _ = try collector.step(io, db, now, 1, .none);
        if (collector.reaper != null) {
            retired = true;
            break;
        }
    }
    try std.testing.expect(retired);
    collector.deinit(io);
    const expired_cache = try std.fmt.allocPrint(scratch, "{s}.query-pins/.chunk-cache/1", .{db});
    try fs.createDirPathPortable(io, expired_cache);
    _ = try backup.writeFileDurable(io, try std.fs.path.join(scratch, &.{ expired_cache, "extent.json" }), "{}");
    complete = false;
    for (0..256) |_| {
        if (try collector.step(io, db, now, 1, .none)) {
            complete = true;
            break;
        }
    }
    try std.testing.expect(complete);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, staging, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, expired_cache, .{}));
}
