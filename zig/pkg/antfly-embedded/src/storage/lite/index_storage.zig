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

//! Internal index `Storage` adapter backed by native `.aflite` catalog pages.
//!
//! This is an incremental Lite-native index backend: existing Antfly index
//! implementations can still use their LSM storage contract, but their logical
//! files are stored under the dedicated native `.aflite` index checkpoint root
//! rather than in the internal bridge container. Public Lite status reports the
//! native catalog-page layout; this adapter is not a user-visible file format.

const std = @import("std");
const builtin = @import("builtin");
const Crc32 = @import("antfly_hash").Crc32;
const platform_sync = @import("antfly_platform").sync;
const staging = @import("artifact_staging.zig");
const artifact_spool = @import("../artifact_spool.zig");
const docstore = @import("docstore.zig");
const native = @import("native.zig");
const storage_io = @import("../lsm_backend/storage_io.zig");
const wal_trace = @import("../write_amplification_trace.zig");

const Allocator = std.mem.Allocator;
const AtomicWriteSink = storage_io.AtomicWriteSink;
const StorageIo = storage_io.Storage;
const SegmentSource = @import("../../segment_source.zig").Source;
const MappedArtifact = @import("../../segment_source.zig").MappedArtifact;

// Root leases use file descriptors and lock markers, independently of mmap.
const supports_native_artifact_leases = switch (builtin.os.tag) {
    .linux, .macos, .freebsd, .netbsd, .openbsd, .dragonfly => true,
    else => false,
};

const supports_mapped_artifacts = switch (builtin.os.tag) {
    .linux, .macos, .freebsd, .netbsd, .openbsd, .dragonfly => true,
    else => false,
};

pub const Store = struct {
    allocator: Allocator,
    docs: *docstore.Store,
    namespace_prefix: []const u8,

    const vtable: StorageIo.VTable = .{
        .private_scratch_directory = privateScratchDirectory,
        .create_dir_path = createDirPath,
        .virtual_directories = true,
        .read_file_alloc = readFileAlloc,
        .read_file_range_alloc = readFileRangeAlloc,
        .open_immutable_source = openImmutableSource,
        // Root leases require hosted file descriptors and lock markers.
        .open_leased_immutable_source = if (supports_native_artifact_leases) openLeasedImmutableSource else null,
        .map_immutable_artifact = if (supports_mapped_artifacts) mapImmutableArtifact else null,
        .file_size = fileSize,
        .read_file_trailer_alloc = readFileTrailerAlloc,
        .write_file_absolute = writeFileAbsolute,
        .append_file_absolute = appendFileAbsolute,
        .begin_atomic_write = beginAtomicWrite,
        .rename_absolute = renameAbsolute,
        .delete_file_absolute = deleteFileAbsolute,
        .delete_tree = deleteTree,
        .list_file_names_alloc = listFileNamesAlloc,
        .list_directory_names_alloc = listDirectoryNamesAlloc,
        .sync_contents_absolute = syncContentsAbsolute,
        .sync_parent_absolute = syncParentAbsolute,
        .now_ns = nowNs,
        .root_identity_alloc = rootIdentityAlloc,
        .requires_foreground_publication = requiresForegroundPublication,
        .rename_is_atomic = true,
    };

    const encrypted_vtable = blk: {
        var methods = vtable;
        methods.map_immutable_artifact = null;
        break :blk methods;
    };

    pub fn init(allocator: Allocator, docs: *docstore.Store) Store {
        return initWithNamespace(allocator, docs, "");
    }

    pub fn initWithNamespace(allocator: Allocator, docs: *docstore.Store, namespace_prefix: []const u8) Store {
        return .{
            .allocator = allocator,
            .docs = docs,
            .namespace_prefix = namespace_prefix,
        };
    }

    fn privateScratchDirectory(raw: *anyopaque) ?[]const u8 {
        const self: *Store = @ptrCast(@alignCast(raw));
        if (self.docs.file.requiresArtifactProtection()) return null;
        return std.fs.path.dirname(self.docs.file.path) orelse ".";
    }

    pub fn storage(self: *Store) StorageIo {
        return .{
            .ptr = self,
            .vtable = if (self.docs.file.requiresArtifactProtection()) &encrypted_vtable else &vtable,
        };
    }
};

fn createDirPath(ptr: *anyopaque, path: []const u8) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
}

fn lockStore(store: *docstore.Store) void {
    store.mutex.lock();
}

fn pinSnapshot(store: *docstore.Store) !docstore.Txn {
    // Admission pins the inode across replacement, then the reader frontier
    // fences in-place reuse for the full metadata/value read or traversal.
    return store.beginRead();
}

fn pathContains(prefix: []const u8, path: []const u8) bool {
    if (prefix.len == 0) return true;
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    if (path.len == prefix.len) return true;
    return path[prefix.len] == '/';
}

fn validateIndexPath(self: *const Store, path: []const u8) !void {
    if (path.len == 0) return error.InvalidNativeIndexPath;
    if (std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidNativeIndexPath;
    if (!pathContains(self.namespace_prefix, path)) return error.InvalidNativeIndexPath;
    if (self.namespace_prefix.len != 0) {
        if (path.len == self.namespace_prefix.len) return;
        var it = std.mem.splitScalar(u8, path[self.namespace_prefix.len + 1 ..], '/');
        while (it.next()) |segment| {
            if (segment.len == 0) return error.InvalidNativeIndexPath;
            if (std.mem.eql(u8, segment, ".") or std.mem.eql(u8, segment, "..")) return error.InvalidNativeIndexPath;
        }
    }
}

fn readFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    const checkpoint = snapshot.checkpoint;
    const file = try snapshot.readFile();

    return (try file.getIndexCatalogRecordLimitedAtCheckpointAlloc(allocator, path, max_bytes, checkpoint)) orelse error.FileNotFound;
}

fn readFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    const checkpoint = snapshot.checkpoint;
    const file = try snapshot.readFile();

    return (try file.getIndexCatalogRecordRangeAtCheckpointAlloc(allocator, path, offset, len, checkpoint)) orelse return error.FileNotFound;
}

// This handle pins the inode AND checkpoint for its entire lifetime, rather
// than reopening a pathname independently for every block. Vacuum, rename,
// deletion and page reuse cannot change bytes underneath a segment reader.
// This checkpoint-wide pin is for transient readers. Persistent SegmentShared
// readers need an owner lease and artifact-specific reclamation pins before
// using this capability, otherwise an old segment would retain unrelated pages.
fn openImmutableSource(ptr: *anyopaque, allocator: Allocator, path: []const u8) !SegmentSource {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    const State = struct {
        allocator: Allocator,
        snapshot: docstore.Txn,
        value: native.NativeFile.IndexValue,
        fn read(ptr_: *anyopaque, offset: u64, out: []u8) !void {
            const state: *@This() = @ptrCast(@alignCast(ptr_));
            try state.snapshot.readIndexValueInto(state.value, offset, out);
        }
        fn authenticate(ptr_: *anyopaque, offset: u64, length: u64, within: usize, out: []u8, expected: ?u32) !void {
            const state: *@This() = @ptrCast(@alignCast(ptr_));
            return state.snapshot.readAuthenticatedIndexValue(state.value, offset, length, within, out, expected);
        }
        fn checksum(ptr_: *anyopaque, offset: u64, length: u64) !u32 {
            const state: *@This() = @ptrCast(@alignCast(ptr_));
            return state.snapshot.checksumIndexValue(state.value, offset, length);
        }
        fn close(ptr_: *anyopaque) void {
            const state: *@This() = @ptrCast(@alignCast(ptr_));
            const a = state.allocator;
            state.value.deinit(a);
            state.snapshot.abort();
            a.destroy(state);
        }
    };
    const state = try allocator.create(State);
    errdefer allocator.destroy(state);
    var snapshot = try pinSnapshot(self.docs);
    errdefer snapshot.abort();
    const value = try snapshot.openIndexValue(allocator, path);
    state.* = .{ .allocator = allocator, .snapshot = snapshot, .value = value };
    return .{ .ranges = .{ .ptr = state, .length = value.length, .read_into = State.read, .close = State.close, .checksum = State.checksum, .read_authenticated = State.authenticate } };
}

// Long-lived sources own their I/O lifetime and lease only immutable roots.
fn openLeasedImmutableSource(ptr: *anyopaque, _: Allocator, path: []const u8) !SegmentSource {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    return self.docs.openArtifactSource(path);
}

fn mapImmutableArtifact(ptr: *anyopaque, allocator: Allocator, path: []const u8) !MappedArtifact {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    var value = try snapshot.openIndexValue(allocator, path);
    defer value.deinit(allocator);
    const lease = try self.docs.reserveArtifactBytes(value.length);
    errdefer docstore.ArtifactLease.release(lease);
    const mapped = try staging.mapSnapshot(allocator, self.docs, &snapshot, value);
    lease.noteMaterialized(value.length);
    return .{ .bytes = mapped, .context = lease, .release = docstore.ArtifactLease.release };
}

fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    const checkpoint = snapshot.checkpoint;
    const file = try snapshot.readFile();

    const size = (try file.getIndexCatalogRecordSizeAtCheckpoint(path, checkpoint)) orelse return error.FileNotFound;
    return @intCast(size);
}

fn readFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !storage_io.FileTrailer {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    const checkpoint = snapshot.checkpoint;
    const file = try snapshot.readFile();

    const size = (try file.getIndexCatalogRecordSizeAtCheckpoint(path, checkpoint)) orelse return error.FileNotFound;
    if (size < len) return error.EndOfStream;
    return .{
        .bytes = (try file.getIndexCatalogRecordRangeAtCheckpointAlloc(allocator, path, @intCast(size - len), len, checkpoint)) orelse return error.FileNotFound,
        .file_size = size,
    };
}

fn writeFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    try writeFileReserved(self, path, contents);
}

const CatalogWrite = struct {
    kind: enum { put, append, rename, delete },
    path: []const u8,
    value: []const u8 = "",
    fn apply(ptr: *anyopaque, file: *native.NativeFile) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        switch (self.kind) {
            .put => try file.putIndexCatalogRecord(self.path, self.value),
            .append => try file.appendIndexCatalogRecord(self.path, self.value),
            .rename => try file.renameIndexCatalogRecord(self.path, self.value),
            .delete => try file.deleteIndexCatalogRecord(self.path),
        }
    }
};

const indexScope = @import("redo_overlay.zig").indexFileScope;

test "lite detached index scope preserves long catalog names" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const name: [512]u8 = @splat('q');
    const base = "__antfly_lite/indexes/" ++ name;
    var short: [512]u8 = undefined;
    try std.testing.expectEqualStrings(base ++ "/index", (try indexScope(&short, arena.allocator(), base ++ "/segments/1")).?);
}

/// A detached writer's file write must not land over a newer owner's
/// version of that index (redo-diverted writes leave the catalog root that
/// admission compares in place); the per-index fence refuses it.
fn submitCatalogWrite(self: *Store, mutation: *CatalogWrite, durable: bool) !void {
    if (self.docs.write_target == null) return self.docs.submitIndexMutation(mutation, CatalogWrite.apply, durable);
    var arena = std.heap.ArenaAllocator.init(self.allocator);
    defer arena.deinit();
    var first: [512]u8 = undefined;
    var second: [512]u8 = undefined;
    const scope = try indexScope(&first, arena.allocator(), mutation.path);
    const target = if (mutation.kind == .rename) try indexScope(&second, arena.allocator(), mutation.value) else null;
    if (scope != null and target != null and !std.mem.eql(u8, scope.?, target.?))
        return self.docs.submitIndexMutationForScopes(&.{ scope.?, target.? }, mutation, CatalogWrite.apply);
    if (scope orelse target) |only| return self.docs.submitIndexMutationForScope(only, mutation, CatalogWrite.apply, durable);
    return self.docs.submitIndexMutation(mutation, CatalogWrite.apply, durable);
}

fn writeFileReserved(self: *Store, path: []const u8, contents: []const u8) !void {
    const wal_trace_scope = wal_trace.scope(.vfs_write);
    defer wal_trace_scope.end();
    var mutation = CatalogWrite{ .kind = .put, .path = path, .value = contents };
    try submitCatalogWrite(self, &mutation, true);
}

fn appendFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    const wal_trace_scope = wal_trace.scope(.vfs_append);
    defer wal_trace_scope.end();
    var mutation = CatalogWrite{ .kind = .append, .path = path, .value = contents };
    try submitCatalogWrite(self, &mutation, sync);
}

fn beginAtomicWrite(ptr: *anyopaque, allocator: Allocator, path: []const u8) !AtomicWriteSink {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    if (self.docs.read_only) return error.ReadOnly;
    return try NativeAtomicWriteSink.create(allocator, self, path);
}

fn renameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, old_path);
    try validateIndexPath(self, new_path);
    const wal_trace_scope = wal_trace.scope(.vfs_rename);
    defer wal_trace_scope.end();
    var mutation = CatalogWrite{ .kind = .rename, .path = old_path, .value = new_path };
    try submitCatalogWrite(self, &mutation, true);
}

fn deleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    const wal_trace_scope = wal_trace.scope(.vfs_delete);
    defer wal_trace_scope.end();
    var mutation = CatalogWrite{ .kind = .delete, .path = path };
    try submitCatalogWrite(self, &mutation, true);
}

fn deleteTree(ptr: *anyopaque, path: []const u8) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    const directory = if (std.mem.eql(u8, path, "/")) path else std.mem.trimEnd(u8, path, "/");
    try validateIndexPath(self, directory);
    const prefix = if (std.mem.eql(u8, directory, "/"))
        try self.allocator.dupe(u8, "/")
    else
        try std.fmt.allocPrint(self.allocator, "{s}/", .{directory});
    defer self.allocator.free(prefix);
    try self.docs.submitIndexTreeDeletion(prefix, directory);
}

fn listDirectoryNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    const directory = if (std.mem.eql(u8, path, "/")) path else std.mem.trimEnd(u8, path, "/");
    try validateIndexPath(self, directory);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    const file = try snapshot.readFile();
    const prefix = if (std.mem.eql(u8, directory, "/"))
        try allocator.dupe(u8, "/")
    else
        try std.fmt.allocPrint(allocator, "{s}/", .{directory});
    defer allocator.free(prefix);
    var cursor = try file.indexCatalogCursor(snapshot.checkpoint, prefix);
    defer cursor.deinit();
    var names = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (names.items) |name| allocator.free(name);
        names.deinit(allocator);
    }
    while (try cursor.next()) |record| {
        defer file.allocator.free(record.key);
        const relative = record.key[prefix.len..];
        const separator = std.mem.indexOfScalar(u8, relative, '/') orelse continue;
        if (separator == 0) continue;
        const name = relative[0..separator];
        // The catalog cursor is ordered; every child directory is contiguous.
        if (names.items.len != 0 and std.mem.eql(u8, names.items[names.items.len - 1], name)) continue;
        const owned = try allocator.dupe(u8, name);
        errdefer allocator.free(owned);
        try names.append(allocator, owned);
    }
    return try names.toOwnedSlice(allocator);
}

fn listFileNamesAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8) ![][]u8 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    const directory = if (std.mem.eql(u8, path, "/")) path else std.mem.trimEnd(u8, path, "/");
    try validateIndexPath(self, directory);
    var snapshot = try pinSnapshot(self.docs);
    defer snapshot.abort();
    const checkpoint = snapshot.checkpoint;
    const file = try snapshot.readFile();
    const prefix = if (std.mem.eql(u8, directory, "/"))
        try allocator.dupe(u8, "/")
    else
        try std.fmt.allocPrint(allocator, "{s}/", .{directory});
    defer allocator.free(prefix);
    // Only scoped stores validate every path component. The unscoped adapter
    // also accepts repeated/trailing separators, whose dirname semantics can
    // make a raw descendant key an immediate file. Preserve those keys through
    // the general prefix cursor rather than skipping their byte ranges.
    var cursor = if (self.namespace_prefix.len != 0)
        try file.indexCatalogDirectoryCursor(checkpoint, prefix)
    else
        try file.indexCatalogCursor(checkpoint, prefix);
    defer cursor.deinit();
    var names = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (names.items) |name| allocator.free(name);
        names.deinit(allocator);
    }
    while (try cursor.next()) |record| {
        defer file.allocator.free(record.key);
        const parent = std.fs.path.dirname(record.key) orelse continue;
        if (!std.mem.eql(u8, parent, directory)) continue;
        const name = try allocator.dupe(u8, std.fs.path.basename(record.key));
        errdefer allocator.free(name);
        try names.append(allocator, name);
    }
    return try names.toOwnedSlice(allocator);
}

fn syncContentsAbsolute(ptr: *anyopaque, path: []const u8) !void {
    const self: *Store = @ptrCast(@alignCast(ptr));
    try validateIndexPath(self, path);
    const wal_trace_scope = wal_trace.scope(.vfs_sync);
    defer wal_trace_scope.end();
    try self.docs.syncIndexContents();
}

fn syncParentAbsolute(ptr: *anyopaque, path: []const u8) !void {
    // A logical rename and its namespace update publish through one native
    // checkpoint. Syncing the container is therefore both the file-content
    // and logical-parent durability barrier.
    return try syncContentsAbsolute(ptr, path);
}

fn nowNs(ptr: *anyopaque) u64 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    const now = std.Io.Timestamp.now(self.docs.file.runtime(), .awake);
    return @intCast(now.toNanoseconds());
}

fn requiresForegroundPublication(ptr: *anyopaque) bool {
    const self: *Store = @ptrCast(@alignCast(ptr));
    return self.docs.file.externally_locked;
}

fn rootIdentityAlloc(
    ptr: *anyopaque,
    allocator: Allocator,
    root_dir: []const u8,
) ![]u8 {
    const self: *Store = @ptrCast(@alignCast(ptr));
    // Embedded connections coordinate publication with the native path lease.
    // Their independent cached LSM generations must not reserve one lifetime
    // process writer; a retired generation remains available to pinned cursors.
    if (self.docs.file.externally_locked) return try std.fmt.allocPrint(
        allocator,
        "aflite-connection:{x}\x00{s}",
        .{ @intFromPtr(self.docs), root_dir },
    );
    const io = self.docs.file.runtime();
    const canonical = if (std.fs.path.isAbsolute(self.docs.file.path))
        try std.Io.Dir.realPathFileAbsoluteAlloc(io, self.docs.file.path, allocator)
    else
        try std.Io.Dir.cwd().realPathFileAlloc(io, self.docs.file.path, allocator);
    defer allocator.free(canonical);
    return try std.fmt.allocPrint(
        allocator,
        "aflite-native:{s}\x00{s}",
        .{ canonical, root_dir },
    );
}

/// A fixed write buffer backed by a private staging file. Builders may patch
/// headers and checksum any range without keeping their output in memory.
/// Staging never reserves the document writer slot or pins a file generation;
/// finish imports it into the current generation under the publication mutex.
const NativeAtomicWriteSink = struct {
    const buffer_size = artifact_spool.block_size;
    allocator: Allocator,
    storage: *Store,
    path: []u8,
    stage: staging.Staging,
    persisted: usize = 0,
    buffered: usize = 0,
    buffer: [buffer_size]u8 = undefined,
    failure: ?anyerror = null,
    write_options: native.WriteOptions = .{},
    artifact_lease: ?*docstore.ArtifactLease = null,

    const vtable: AtomicWriteSink.VTable = .{
        .len = len,
        .append_slice = appendSlice,
        .write_at = writeAt,
        .crc32_prefix = crc32Prefix,
        .crc32_range = crc32Range,
        .finish = finish,
        .finish_source = if (supports_native_artifact_leases) finishSource else null,
        .finish_mapped = if (supports_mapped_artifacts) finishMapped else null,
        .abort = abort,
        .set_cache_intent = setCacheIntent,
    };

    const encrypted_vtable = blk: {
        var methods = vtable;
        methods.finish_mapped = null;
        break :blk methods;
    };

    fn create(allocator: Allocator, storage: *Store, path: []const u8) !AtomicWriteSink {
        const self = try allocator.create(NativeAtomicWriteSink);
        errdefer allocator.destroy(self);
        self.* = .{ .allocator = allocator, .storage = storage, .stage = .inherit(&storage.docs.file), .path = try allocator.dupe(u8, path) };
        return .{ .ptr = self, .vtable = if (self.stage.protected()) &encrypted_vtable else &vtable };
    }

    pub fn deinit(self: *NativeAtomicWriteSink) void {
        const io = self.storage.docs.file.runtime();
        if (self.stage.protected()) std.crypto.secureZero(u8, &self.buffer);
        self.stage.deinit(self.allocator, io);
        if (self.artifact_lease) |lease| docstore.ArtifactLease.release(lease);
        self.allocator.free(self.path);
        self.allocator.destroy(self);
    }

    fn reserveArtifact(self: *NativeAtomicWriteSink, length: usize) !void {
        const bytes = self.stage.wireLength(length);
        if (self.artifact_lease) |lease| {
            try self.storage.docs.growArtifactBytes(lease, bytes);
        } else {
            self.artifact_lease = try self.storage.docs.reserveArtifactBytes(bytes);
        }
    }

    fn ensureFile(self: *NativeAtomicWriteSink) !void {
        if (!self.stage.materialized()) try self.reserveArtifact(len(self));
        try self.stage.open(self.allocator, &self.storage.docs.file);
    }

    fn flush(self: *NativeAtomicWriteSink) !void {
        if (self.buffered == 0) return;
        try self.ensureFile();
        try self.stage.writeBlock(self.storage.docs.file.runtime(), self.persisted, self.buffer[0..self.buffered]);
        self.persisted += self.buffered;
        self.buffered = 0;
        self.artifact_lease.?.noteMaterialized(self.stage.wireLength(self.persisted));
    }

    fn len(ptr: *anyopaque) usize {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        return self.persisted + self.buffered;
    }

    fn appendSlice(ptr: *anyopaque, bytes: []const u8) !void {
        var zig017_return_error: ?anyerror = null;
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (self.failure) |err| return err;
        if (bytes.len > std.math.maxInt(u32) - len(ptr)) return zig017_failure: {
            zig017_return_error = error.RecordTooLarge;
            break :zig017_failure error.RecordTooLarge;
        };
        errdefer {
            if (zig017_return_error) |err| self.failure = err;
        }
        if (self.stage.materialized() or len(ptr) + bytes.len >= buffer_size) (self.reserveArtifact(len(ptr) + bytes.len) catch |err| {
            zig017_return_error = err;
            return err;
        });
        var offset: usize = 0;
        while (offset < bytes.len) {
            const n = @min(self.buffer.len - self.buffered, bytes.len - offset);
            @memcpy(self.buffer[self.buffered..][0..n], bytes[offset..][0..n]);
            self.buffered += n;
            offset += n;
            if (self.buffered == self.buffer.len) (self.flush() catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            });
        }
    }

    fn writeAt(ptr: *anyopaque, offset: usize, bytes: []const u8) !void {
        var zig017_return_error: ?anyerror = null;
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (self.failure) |err| return err;
        if (offset > len(ptr) or bytes.len > len(ptr) - offset) return zig017_failure: {
            zig017_return_error = error.InvalidAtomicWriteOffset;
            break :zig017_failure error.InvalidAtomicWriteOffset;
        };
        errdefer {
            if (zig017_return_error) |err| self.failure = err;
        }
        const on_disk = if (offset < self.persisted) @min(bytes.len, self.persisted - offset) else 0;
        if (on_disk > 0) (self.patchPersisted(bytes[0..on_disk], offset) catch |zig017_err| {
            zig017_return_error = zig017_err;
            return zig017_err;
        });
        if (on_disk < bytes.len) @memcpy(self.buffer[offset + on_disk - self.persisted ..][0 .. bytes.len - on_disk], bytes[on_disk..]);
    }

    fn patchPersisted(self: *NativeAtomicWriteSink, data: []const u8, offset: usize) !void {
        try self.stage.patch(self.storage.docs.file.runtime(), self.persisted, offset, data);
    }

    pub fn readPositionalAll(self: *NativeAtomicWriteSink, io: std.Io, out: []u8, offset: u64) !usize {
        return self.stage.read(io, self.persisted, offset, out);
    }

    fn crc32Prefix(ptr: *anyopaque, len_prefix: usize) !u32 {
        return try crc32Range(ptr, 0, len_prefix);
    }

    fn crc32Range(ptr: *anyopaque, offset: usize, range_len: usize) !u32 {
        var zig017_return_error: ?anyerror = null;
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        if (self.failure) |err| return err;
        if (offset > len(ptr) or range_len > len(ptr) - offset) return zig017_failure: {
            zig017_return_error = error.InvalidAtomicWriteOffset;
            break :zig017_failure error.InvalidAtomicWriteOffset;
        };
        errdefer {
            if (zig017_return_error) |err| self.failure = err;
        }
        var crc = Crc32.init();
        var scratch: [buffer_size]u8 = undefined;
        var used: usize = 0;
        defer if (self.stage.protected()) std.crypto.secureZero(u8, scratch[0..used]);
        var pos = offset;
        const end = offset + range_len;
        while (pos < @min(end, self.persisted)) {
            const n = @min(scratch.len, @min(end, self.persisted) - pos);
            used = @max(used, n);
            if ((self.readPositionalAll(self.storage.docs.file.runtime(), scratch[0..n], pos) catch |zig017_err| {
                zig017_return_error = zig017_err;
                return zig017_err;
            }) != n)
                return zig017_failure: {
                    zig017_return_error = error.EndOfStream;
                    break :zig017_failure error.EndOfStream;
                };
            crc.update(scratch[0..n]);
            pos += n;
        }
        if (pos < end) crc.update(self.buffer[pos - self.persisted .. end - self.persisted]);
        return crc.final();
    }

    fn setCacheIntent(ptr: *anyopaque, intent: storage_io.AtomicWriteCacheIntent) void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        self.write_options.payload_cache = switch (intent) {
            .normal => .normal,
            // Lite serves from a shared page cache and admits payload pages on read.
            .cold_sequential, .cached_sequential, .cold_sequential_small => .cold_sequential,
        };
    }

    fn finish(ptr: *anyopaque) !void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        defer self.deinit();
        if (self.failure) |err| return err;
        const wal_trace_scope = wal_trace.scope(.vfs_finish);
        defer wal_trace_scope.end();
        if (self.stage.materialized()) try self.flush();
        try self.storage.docs.submitIndexMutation(self, publish, true);
    }

    fn finishSource(ptr: *anyopaque) !@import("../../segment_source.zig").Source {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        defer self.deinit();
        if (self.failure) |err| return err;
        const wal_trace_scope = wal_trace.scope(.vfs_finish);
        defer wal_trace_scope.end();
        if (self.stage.materialized()) try self.flush();
        try self.storage.docs.submitIndexMutation(self, publish, true);
        return self.storage.docs.openArtifactSource(self.path);
    }

    fn finishMapped(ptr: *anyopaque) !MappedArtifact {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        defer self.deinit();
        if (self.failure) |err| return err;
        const wal_trace_scope = wal_trace.scope(.vfs_finish);
        defer wal_trace_scope.end();
        // Map the builder's existing staging inode, avoiding a second export
        // after native publication. Small buffered artifacts spill once here.
        try self.ensureFile();
        try self.flush();
        const mapped = try self.stage.map(self.persisted);
        errdefer std.posix.munmap(mapped);
        try self.storage.docs.submitIndexMutation(self, publish, true);
        const lease = self.artifact_lease.?;
        self.artifact_lease = null;
        return .{ .bytes = mapped, .context = lease, .release = docstore.ArtifactLease.release };
    }

    fn publish(ptr: *anyopaque, destination: *native.NativeFile) !void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        try self.stage.prepareImport(destination);
        if (self.stage.materialized()) {
            try destination.putIndexCatalogRecordFromReader(self.path, self, self.persisted, self.write_options);
        } else {
            try destination.putIndexCatalogRecordWithOptions(self.path, self.buffer[0..self.buffered], self.write_options);
        }
    }

    fn abort(ptr: *anyopaque) void {
        const self: *NativeAtomicWriteSink = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

fn testPath(allocator: Allocator, tmp: std.testing.TmpDir, name: []const u8) ![]u8 {
    return try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, name });
}

test "lite native repeated WAL reset does not publish unchanged control records" {
    const wal = @import("../lsm_backend/wal.zig");
    const State = @import("../lsm_backend/state.zig").State;
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-wal-reset.aflite");
    defer allocator.free(path);
    var docs = try docstore.Store.create(allocator, path, true);
    defer docs.close();
    // Isolate WAL publication from independent allocator service checkpoints.
    docs.maintenance_cancel.request();
    var indexes = Store.init(allocator, &docs);
    const storage = indexes.storage();
    const root = "/indexes/test";
    try wal.reset(storage, allocator, root);
    const empty = docs.file.activeCheckpoint();
    for (0..3) |_| try wal.reset(storage, allocator, root);
    try std.testing.expectEqualDeep(empty, docs.file.activeCheckpoint());

    var state: State = .{};
    defer state.deinit(allocator);
    try state.upsert(allocator, .{ .name = "docs" }, "a", "A", false);
    _ = try wal.appendStateWithOptions(storage, allocator, root, &state, false, .{ .segment_bytes = 32 });
    const retained = try wal.snapshotRetention(storage, allocator, root);
    try std.testing.expect(retained.bytes > 0);
    try wal.reset(storage, allocator, root);
    const after = try wal.snapshotRetention(storage, allocator, root);
    try std.testing.expectEqual(@as(u64, 0), after.bytes);
    const reset = docs.file.activeCheckpoint();
    try std.testing.expect(reset.commit_sequence > empty.commit_sequence);
    try wal.reset(storage, allocator, root);
    try std.testing.expectEqualDeep(reset, docs.file.activeCheckpoint());
}

test "lite native index storage persists logical files across reopen" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage.aflite");
    defer allocator.free(path);

    {
        var docs = try docstore.Store.create(allocator, path, true);
        defer docs.close();
        var index_store = Store.init(allocator, &docs);
        const storage = index_store.storage();

        try storage.createDirPath("/indexes/ft");
        try storage.writeFileAbsolute("/indexes/ft/a.tbl", "hello");
        try storage.appendFileAbsolute(allocator, "/indexes/ft/a.tbl", " world", true);

        var writer = try storage.beginAtomicWrite(allocator, "/indexes/ft/b.tbl");
        try writer.appendSlice("abc_____");
        try writer.writeAt(3, "def");
        try std.testing.expectEqual(Crc32.hash("abcdef__"), try writer.crc32Prefix(writer.len()));
        try writer.finish();

        const checkpoint = docs.file.activeCheckpoint();
        try std.testing.expectEqual(@as(u64, 0), checkpoint.catalog_root_page);
        // Under the redo log (the default), every one of these writes
        // diverts logically into the overlay and is never folded into a
        // real B-tree root until a checkpointRedoLog fold runs, so
        // index_catalog_root_page legitimately stays 0 here too -- the
        // data itself is still live and correctly readable through every
        // catalog read path (ReadView/MergedCursor), verified below via
        // snapshotIndexCatalogRecordsAlloc and, after reopen, readFileAlloc.
        const records = try docs.file.snapshotIndexCatalogRecordsAlloc(allocator);
        defer native.NativeFile.freeSnapshotCatalogRecords(allocator, records);
        try std.testing.expectEqual(@as(usize, 2), records.len);
    }

    {
        var docs = try docstore.Store.open(allocator, path, true);
        defer docs.close();
        var index_store = Store.init(allocator, &docs);
        const storage = index_store.storage();

        const got = try storage.readFileAlloc(allocator, "/indexes/ft/a.tbl", 64);
        defer allocator.free(got);
        try std.testing.expectEqualStrings("hello world", got);

        const range = try storage.readFileRangeAlloc(allocator, "/indexes/ft/b.tbl", 2, 4);
        defer allocator.free(range);
        try std.testing.expectEqualStrings("cdef", range);
    }
}

test "lite native index storage lists immediate live files within its namespace" {
    const alloc = std.testing.allocator;
    var fixture = try @import("../../common/test_directory.zig").TestDirectory.init("listing.aflite");
    defer fixture.cleanup();
    {
        var docs = try docstore.Store.create(alloc, fixture.path(), true);
        defer docs.close();
        var indexes = Store.init(alloc, &docs);
        const storage = indexes.storage();
        for ([_][]const u8{ "/a/blocks/live", "/a/blocks/deleted", "/a/blocks/renamed", "/a/blocks/nested/child", "/a/blocks-other/sibling", "/b/blocks/other" }) |path|
            try storage.writeFileAbsolute(path, "data");
        try storage.writeFileAbsolute("/a/blocks/live", "replacement");
        try storage.deleteFileAbsolute("/a/blocks/deleted");
        try storage.renameAbsolute("/a/blocks/renamed", "/a/blocks/moved");
    }
    // Listing works on a read-only checkpoint and does not resurrect old keys.
    var docs = try docstore.Store.open(alloc, fixture.path(), true);
    defer docs.close();
    const before = docs.file.activeCheckpoint().commit_sequence;
    var indexes = Store.initWithNamespace(alloc, &docs, "/a");
    const storage = indexes.storage();
    const Check = struct {
        fn run(a: Allocator, s: StorageIo) !void {
            const names = try s.listFileNamesAlloc(a, "/a/blocks/");
            defer StorageIo.freeFileNames(a, names);
            try std.testing.expectEqual(@as(usize, 2), names.len);
            try std.testing.expectEqualStrings("live", names[0]);
            try std.testing.expectEqualStrings("moved", names[1]);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Check.run, .{storage});
    const empty = try storage.listFileNamesAlloc(alloc, "/a/missing");
    defer StorageIo.freeFileNames(alloc, empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.listFileNamesAlloc(alloc, "/b/blocks"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.listFileNamesAlloc(alloc, "/a/../b"));
    try std.testing.expectEqual(before, docs.file.activeCheckpoint().commit_sequence);
}

test "lite native index storage root identity is physical and namespaced" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-identity.aflite");
    defer allocator.free(path);

    var first_identity: []u8 = undefined;
    {
        var docs = try docstore.Store.create(allocator, path, true);
        defer docs.close();
        var indexes = Store.init(allocator, &docs);
        const storage = indexes.storage();

        first_identity = try storage.rootIdentityAlloc(
            allocator,
            "__antfly_lite/tables/a/index_repair.checkpoint",
        );
        const other_namespace = try storage.rootIdentityAlloc(
            allocator,
            "__antfly_lite/tables/b/index_repair.checkpoint",
        );
        defer allocator.free(other_namespace);
        try std.testing.expect(!std.mem.eql(u8, first_identity, other_namespace));
    }
    defer allocator.free(first_identity);

    var reopened_docs = try docstore.Store.open(allocator, path, true);
    defer reopened_docs.close();
    var reopened_indexes = Store.init(allocator, &reopened_docs);
    const reopened_identity = try reopened_indexes.storage().rootIdentityAlloc(
        allocator,
        "__antfly_lite/tables/a/index_repair.checkpoint",
    );
    defer allocator.free(reopened_identity);
    try std.testing.expectEqualStrings(first_identity, reopened_identity);
}

test "lite native index reads remain pinned while newer checkpoints publish" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/index-pinned-checkpoint.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    var docs = try docstore.Store.create(allocator, path, true);
    defer docs.close();
    var indexes = Store.init(allocator, &docs);
    try writeFileAbsolute(&indexes, "segments/current", "generation-one");
    // A checkpoint value identifies a generation; a live read owns its page
    // retention. Exercise the real reader lease while the allocator reuses
    // pages for the next publication.
    var snapshot = try docs.beginRead();
    defer snapshot.abort();
    const pinned = snapshot.checkpoint;
    try writeFileAbsolute(&indexes, "segments/current", "generation-two");

    const old = (try docs.file.getIndexCatalogRecordAtCheckpointAlloc(allocator, "segments/current", pinned)) orelse return error.TestUnexpectedResult;
    defer allocator.free(old);
    try std.testing.expectEqualStrings("generation-one", old);

    const current = try readFileAlloc(&indexes, allocator, "segments/current", 1024);
    defer allocator.free(current);
    try std.testing.expectEqualStrings("generation-two", current);
}

test "lite native index storage can be scoped to the Lite index namespace" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage-namespace.aflite");
    defer allocator.free(path);

    var docs = try docstore.Store.create(allocator, path, true);
    defer docs.close();
    var index_store = Store.initWithNamespace(allocator, &docs, "__antfly_lite");
    const storage = index_store.storage();

    try storage.createDirPath("__antfly_lite/indexes/ft");
    try storage.writeFileAbsolute("__antfly_lite/indexes/ft/a.tbl", "scoped");
    const got = try storage.readFileAlloc(allocator, "__antfly_lite/indexes/ft/a.tbl", 64);
    defer allocator.free(got);
    try std.testing.expectEqualStrings("scoped", got);

    try std.testing.expectError(error.InvalidNativeIndexPath, storage.createDirPath("__antfly_lite_other/indexes/ft"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.writeFileAbsolute("__antfly_lite_other/indexes/ft/a.tbl", "bad"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.readFileAlloc(allocator, "__antfly_lite_other/indexes/ft/a.tbl", 64));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.beginAtomicWrite(allocator, "__antfly_lite_other/indexes/ft/a.tbl"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.renameAbsolute("__antfly_lite/indexes/ft/a.tbl", "__antfly_lite_other/indexes/ft/a.tbl"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.deleteTree("__antfly_lite_other"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.writeFileAbsolute("", "bad"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.writeFileAbsolute("__antfly_lite/indexes/ft/\x00bad", "bad"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.writeFileAbsolute("__antfly_lite/../outside", "bad"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.writeFileAbsolute("__antfly_lite/./indexes/ft/a.tbl", "bad"));
    try std.testing.expectError(error.InvalidNativeIndexPath, storage.writeFileAbsolute("__antfly_lite/indexes//ft/a.tbl", "bad"));
}

test "lite native index storage handles large files rename and delete tree" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage-large.aflite");
    defer allocator.free(path);

    const large = try allocator.alloc(u8, native.default_page_size * 3);
    defer allocator.free(large);
    for (large, 0..) |*byte, i| byte.* = @intCast(i % 251);

    var docs = try docstore.Store.createWithOptions(allocator, path, .{ .exclusive = true, .reclamation = .{ .page_reuse = false } });
    defer docs.close();
    var index_store = Store.init(allocator, &docs);
    const storage = index_store.storage();

    try storage.writeFileAbsolute("/dense/a/blob", large);
    try std.testing.expectEqual(@as(u64, @intCast(large.len)), try storage.fileSize("/dense/a/blob"));

    const append_suffix = " native append keeps old pages streaming";
    const before_append_page_count = docs.file.activeCheckpoint().page_count;
    try storage.appendFileAbsolute(allocator, "/dense/a/blob", append_suffix, true);
    // Under the redo log (the default), only the external value chain's own
    // tail pages are real (the "one page-shaped exception" a diverting
    // transactional commit still makes, per RedoCommitState's own doc
    // comment): one fresh tail page for the appended bytes, plus the
    // previous tail rewritten (copy-on-write) with its new `next` pointer.
    // The catalog entry's own update (new external_value_len/root) is
    // purely logical and costs no real pages, unlike the legacy B-tree
    // rebuild (tree node, free map, manifest reservation) this count used
    // to include.
    try std.testing.expectEqual(before_append_page_count + 2, docs.file.activeCheckpoint().page_count);
    try std.testing.expectEqual(@as(u64, @intCast(large.len + append_suffix.len)), try storage.fileSize("/dense/a/blob"));

    const before_rename_page_count = docs.file.activeCheckpoint().page_count;
    try storage.renameAbsolute("/dense/a/blob", "/dense/a/blob2");
    // A rename is a delete-old/put-new catalog mutation pair over the same
    // external value chain -- purely logical under redo diversion, no real
    // pages at all (unlike the legacy B-tree rebuild this count used to
    // include).
    try std.testing.expectEqual(before_rename_page_count, docs.file.activeCheckpoint().page_count);
    try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/dense/a/blob", 8));
    const after_rename_check = try docs.file.check();
    try std.testing.expect(after_rename_check.valid);

    const range_offset = native.default_page_size + 19;
    const range = try storage.readFileRangeAlloc(allocator, "/dense/a/blob2", range_offset, 41);
    defer allocator.free(range);
    try std.testing.expectEqualSlices(u8, large[range_offset..][0..41], range);

    var trailer = try storage.readFileTrailerAlloc(allocator, "/dense/a/blob2", 17);
    defer trailer.deinit(allocator);
    try std.testing.expectEqualSlices(u8, append_suffix[append_suffix.len - 17 ..], trailer.bytes);
    try std.testing.expectEqual(@as(u64, large.len + append_suffix.len), trailer.file_size);
    try std.testing.expectError(error.EndOfStream, storage.readFileRangeAlloc(allocator, "/dense/a/blob2", large.len + append_suffix.len - 4, 8));

    try storage.writeFileAbsolute("/dense/a/sub/file", "child");
    try storage.deleteTree("/dense/a");
    try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/dense/a/blob2", 8));
    try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/dense/a/sub/file", 8));

    const keys = try docs.file.snapshotIndexCatalogKeysAlloc(allocator);
    defer native.NativeFile.freeSnapshotCatalogKeys(allocator, keys);
    try std.testing.expectEqual(@as(usize, 0), keys.len);
}

test "lite native index storage aborts atomic writes without publishing partial files" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage-atomic-abort.aflite");
    defer allocator.free(path);

    {
        var docs = try docstore.Store.create(allocator, path, true);
        defer docs.close();
        var index_store = Store.init(allocator, &docs);
        const storage = index_store.storage();

        try storage.writeFileAbsolute("/indexes/ft/stable.tbl", "stable");

        var replace_writer = try storage.beginAtomicWrite(allocator, "/indexes/ft/stable.tbl");
        try replace_writer.appendSlice("partial replacement");
        replace_writer.abort();

        const stable = try storage.readFileAlloc(allocator, "/indexes/ft/stable.tbl", 64);
        defer allocator.free(stable);
        try std.testing.expectEqualStrings("stable", stable);

        var new_writer = try storage.beginAtomicWrite(allocator, "/indexes/ft/new.tbl");
        try new_writer.appendSlice("partial new file");
        new_writer.abort();

        try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/indexes/ft/new.tbl", 64));
    }

    {
        var reopened_docs = try docstore.Store.open(allocator, path, true);
        defer reopened_docs.close();
        var reopened_index_store = Store.init(allocator, &reopened_docs);
        const storage = reopened_index_store.storage();

        const stable = try storage.readFileAlloc(allocator, "/indexes/ft/stable.tbl", 64);
        defer allocator.free(stable);
        try std.testing.expectEqualStrings("stable", stable);
        try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/indexes/ft/new.tbl", 64));
    }
}

test "lite native staged abort removes staging despite pending cancellation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "canceled-staging.aflite");
    defer alloc.free(path);
    var pool = std.Io.Threaded.init(alloc, .{ .concurrent_limit = .limited(4) });
    defer pool.deinit();
    const io = pool.io();
    var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = io });
    defer docs.close();
    var indexes = Store.init(alloc, &docs);
    try indexes.storage().writeFileAbsolute("/published", "retained");
    const State = struct {
        started: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        failure: ?anyerror = null,
        fn run(i: std.Io, self: *@This(), storage: StorageIo) void {
            self.write(i, storage) catch |err| {
                self.failure = err;
                self.started.set(i);
            };
        }
        fn write(self: *@This(), i: std.Io, storage: StorageIo) !void {
            var sink = try storage.beginAtomicWrite(std.testing.allocator, "/block");
            defer sink.abort();
            const chunk: [64 * 1024]u8 = @splat('x');
            try sink.appendSlice(&chunk); // Force a physical staging file.
            const native_sink: *NativeAtomicWriteSink = @ptrCast(@alignCast(sink.ptr));
            if (native_sink.stage.tmp_path == null) {
                // Model a failed initial unlink on POSIX, retaining a named
                // staging inode so this exercises deletion on every host.
                const retained_path = try std.fs.path.join(std.testing.allocator, &.{ std.fs.path.dirname(native_sink.storage.docs.file.path).?, ".aflite-write-canceled-regression" });
                errdefer std.testing.allocator.free(retained_path);
                const retained_file = try std.Io.Dir.cwd().createFile(i, retained_path, .{ .read = true, .exclusive = true });
                if (native_sink.stage.file) |file| file.close(i);
                native_sink.stage.file = retained_file;
                native_sink.stage.tmp_path = retained_path;
            }
            self.started.set(i);
            // Re-arm the cancellation delivered by the gate so it is
            // deterministically pending when the deferred abort starts.
            self.release.wait(i) catch i.recancel();
        }
    };
    var state: State = .{};
    var child = try io.concurrent(State.run, .{ io, &state, indexes.storage() });
    state.started.waitUncancelable(io);
    child.cancel(io);
    if (state.failure) |err| return err;
    var iter = tmp.dir.iterate();
    while (try iter.next(io)) |entry| {
        try std.testing.expect(!std.mem.startsWith(u8, entry.name, ".aflite-write-"));
    }
    try std.testing.expectError(error.FileNotFound, indexes.storage().fileSize("/block"));
    const retained = try indexes.storage().readFileAlloc(alloc, "/published", 32);
    defer alloc.free(retained);
    try std.testing.expectEqualStrings("retained", retained);
}

test "lite native index storage read-only open rejects mutations" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage-readonly.aflite");
    defer allocator.free(path);

    {
        var docs = try docstore.Store.create(allocator, path, true);
        defer docs.close();
        var index_store = Store.init(allocator, &docs);
        const storage = index_store.storage();

        try storage.writeFileAbsolute("/indexes/ft/stable.tbl", "stable");
    }

    {
        var docs = try docstore.Store.open(allocator, path, true);
        defer docs.close();
        var index_store = Store.init(allocator, &docs);
        const storage = index_store.storage();

        const stable = try storage.readFileAlloc(allocator, "/indexes/ft/stable.tbl", 64);
        defer allocator.free(stable);
        try std.testing.expectEqualStrings("stable", stable);

        try std.testing.expectError(error.ReadOnly, storage.writeFileAbsolute("/indexes/ft/new.tbl", "new"));
        try std.testing.expectError(error.ReadOnly, storage.appendFileAbsolute(allocator, "/indexes/ft/stable.tbl", "!", true));
        try std.testing.expectError(error.ReadOnly, storage.renameAbsolute("/indexes/ft/stable.tbl", "/indexes/ft/renamed.tbl"));
        try std.testing.expectError(error.ReadOnly, storage.deleteFileAbsolute("/indexes/ft/stable.tbl"));
        try std.testing.expectError(error.ReadOnly, storage.deleteTree("/indexes/ft"));

        try std.testing.expectError(error.ReadOnly, storage.beginAtomicWrite(allocator, "/indexes/ft/atomic.tbl"));
    }

    {
        var reopened_docs = try docstore.Store.open(allocator, path, true);
        defer reopened_docs.close();
        var reopened_index_store = Store.init(allocator, &reopened_docs);
        const storage = reopened_index_store.storage();

        const stable = try storage.readFileAlloc(allocator, "/indexes/ft/stable.tbl", 64);
        defer allocator.free(stable);
        try std.testing.expectEqualStrings("stable", stable);
        try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/indexes/ft/new.tbl", 64));
        try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(allocator, "/indexes/ft/atomic.tbl", 64));
    }
}

test "lite native index storage recovers previous checkpoint after interrupted update" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage-crash-recovery.aflite");
    defer allocator.free(path);

    {
        var docs = try docstore.Store.createWithOptions(allocator, path, .{ .exclusive = true, .reclamation = .{ .page_reuse = false } });
        defer docs.close();
        var index_store = Store.init(allocator, &docs);
        const storage = index_store.storage();

        try storage.writeFileAbsolute("/indexes/ft/stable.tbl", "stable");
        const stable_sequence = docs.file.durableSequence();
        const stable_tail = docs.file.redo.?.writer.tail;

        var writer = try storage.beginAtomicWrite(allocator, "/indexes/ft/stable.tbl");
        try writer.appendSlice("replacement");
        // Interrupt the replacement before its durability barrier can publish.
        docs.file.test_fail_redo_sync = error.TestInjectedFailure;
        try std.testing.expectError(error.OutcomeUnknown, writer.finish());
        try std.testing.expectEqual(@as(?anyerror, null), docs.file.test_fail_redo_sync);
        try std.testing.expectEqual(stable_sequence, docs.file.durableSequence());
        try std.testing.expectEqual(stable_tail, docs.file.redo.?.writer.tail);
    }

    {
        var reopened_docs = try docstore.Store.open(allocator, path, true);
        defer reopened_docs.close();
        var reopened_index_store = Store.init(allocator, &reopened_docs);
        const storage = reopened_index_store.storage();

        const stable = try storage.readFileAlloc(allocator, "/indexes/ft/stable.tbl", 64);
        defer allocator.free(stable);
        try std.testing.expectEqualStrings("stable", stable);
    }
}

test "lite native index storage serializes physical writes without taking document writer slot" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-index-storage-single-writer.aflite");
    defer allocator.free(path);

    var docs = try docstore.Store.create(allocator, path, true);
    defer docs.close();
    var index_store = Store.init(allocator, &docs);
    const storage = index_store.storage();

    var writer = try storage.beginAtomicWrite(allocator, "/indexes/ft/a.tbl");
    try writer.appendSlice("pending");

    var doc_writer = try docs.beginWrite();
    defer doc_writer.abort();
    writer.abort();

    try storage.writeFileAbsolute("/indexes/ft/b.tbl", "released");

    try std.testing.expectError(error.FileBusy, docs.beginWrite());
}

test "lite native directory operations seek bounded prefixes independent of catalog history" {
    var checked_allocator = try @import("antfly_platform").allocator.CheckedTestAllocator.init();
    defer checked_allocator.deinit();
    const alloc = checked_allocator.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "catalog-directory-seek.aflite");
    defer alloc.free(path);
    var docs = try docstore.Store.createWithOptions(alloc, path, .{ .exclusive = true, .reclamation = .{ .retirement_work_pages = 1 } });
    defer docs.close();
    // Isolate query I/O from background retirement; foreground reuse stays on.
    docs.maintenance_cancel.request();
    var indexes = Store.init(alloc, &docs);
    const storage = indexes.storage();
    for (0..1000) |i| {
        var key: [32]u8 = undefined;
        try storage.writeFileAbsolute(try std.fmt.bufPrint(&key, "/unrelated/{d:0>8}", .{i}), "x");
        try storage.writeFileAbsolute("/unrelated/repeated", try std.fmt.bufPrint(&key, "{d}", .{i}));
    }
    try storage.writeFileAbsolute("/a", "exact");
    try storage.writeFileAbsolute("/a/one", "child");
    try storage.writeFileAbsolute("/a/sub/two", "nested");
    try storage.writeFileAbsolute("/a/deleted", "old");
    try storage.deleteFileAbsolute("/a/deleted");
    try storage.writeFileAbsolute("/a-other/keep", "neighbor");
    const before = docs.file.test_page_reads.load(.monotonic);
    const names = try storage.listFileNamesAlloc(alloc, "/a/");
    defer StorageIo.freeFileNames(alloc, names);
    try std.testing.expectEqual(@as(usize, 1), names.len);
    try std.testing.expectEqualStrings("one", names[0]);
    try std.testing.expect(docs.file.test_page_reads.load(.monotonic) - before <= 12);
    const before_missing = docs.file.test_page_reads.load(.monotonic);
    const missing = try storage.listFileNamesAlloc(alloc, "/absent");
    defer StorageIo.freeFileNames(alloc, missing);
    try std.testing.expectEqual(@as(usize, 0), missing.len);
    try std.testing.expect(docs.file.test_page_reads.load(.monotonic) - before_missing <= 6);
    const before_delete = docs.file.test_page_reads.load(.monotonic);
    try storage.deleteTree("/a/");
    try std.testing.expect(docs.file.test_page_reads.load(.monotonic) - before_delete <= 40);
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/a"));
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/a/one"));
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/a/sub/two"));
    try std.testing.expectEqual(@as(u64, 8), try storage.fileSize("/a-other/keep"));
    try std.testing.expectEqual(@as(u64, 1), try storage.fileSize("/unrelated/00000000"));
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

test "lite native staged atomic writes bound heap and survive concurrent commits and vacuum" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "staged-atomic.aflite");
    defer alloc.free(path);
    const expected = try alloc.alloc(u8, 8 * 1024 * 1024 + 137);
    defer alloc.free(expected);
    for (expected, 0..) |*byte, i| byte.* = @intCast(i % 251);
    var budget = @import("test_allocator.zig").BudgetAllocator{ .backing = alloc, .limit = 512 * 1024 };
    {
        var docs = try docstore.Store.createWithOptions(budget.allocator(), path, .{ .reclamation = .{ .page_reuse = false }, .no_sync = true, .io = std.testing.io });
        defer docs.close();
        // The redo log (the default) starts a background ride-along flush
        // loop on this Store's first commit (`applyMutationGroup`'s own
        // `ensureRideAlongFlushStarted` call, gated on `self.file.redo !=
        // null` -- a mechanism that does not exist at all for a legacy,
        // non-redo file). Left running, it can land its own ride-along
        // commit at an unpredictable point between this test's `before`
        // snapshot and `writer.finish()`, perturbing the exact
        // commit_sequence delta this test checks for reasons that have
        // nothing to do with what it is actually testing.
        docs.ride_along_flush_unavailable.store(true, .release);
        docs.file.page_cache_enabled.store(false, .monotonic);
        var indexes = Store.init(budget.allocator(), &docs);
        const storage = indexes.storage();
        try storage.writeFileAbsolute("/block", "old");
        var writer = try storage.beginAtomicWrite(budget.allocator(), "/block");
        var active = true;
        defer if (active) writer.abort();
        try writer.appendSlice(expected[0..33]);
        try writer.appendSlice(expected[33..]);
        try std.testing.expectEqual(expected.len, writer.len());
        const impl: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
        try std.testing.expect(impl.stage.file != null);
        if (comptime builtin.os.tag != .windows) try std.testing.expect(impl.stage.tmp_path == null);
        const patch_offsets = [_]usize{ 3, 65530, impl.persisted - 3, expected.len - 8 };
        for (patch_offsets) |offset| {
            const patch = "PATCHED!";
            try writer.writeAt(offset, patch);
            @memcpy(expected[offset..][0..patch.len], patch);
        }
        try std.testing.expectEqual(Crc32.hash(expected), try writer.crc32Prefix(expected.len));
        try std.testing.expectEqual(Crc32.hash(expected[65530..66530]), try writer.crc32Range(65530, 1000));
        try std.testing.expectEqual(Crc32.hash(expected[expected.len - 10 ..]), try writer.crc32Range(expected.len - 10, 10));
        try std.testing.expectEqual(Crc32.hash(""), try writer.crc32Range(expected.len, 0));
        try std.testing.expectError(error.InvalidAtomicWriteOffset, writer.writeAt(expected.len, "x"));
        try std.testing.expectError(error.InvalidAtomicWriteOffset, writer.crc32Range(expected.len, 1));
        const old = try storage.readFileAlloc(alloc, "/block", 10);
        defer alloc.free(old);
        try std.testing.expectEqualStrings("old", old);

        // A second staged writer and a document transaction can coexist. The
        // first sink is private and must not depend on the original generation.
        {
            var txn = try docs.beginWrite();
            errdefer txn.abort();
            try txn.put("doc", "committed");
            var other = try storage.beginAtomicWrite(budget.allocator(), "/other");
            try other.appendSlice(expected[0..70000]);
            try other.finish();
            try txn.commit();
        }
        _ = try docs.vacuum();
        const before = docs.file.activeCheckpoint();
        active = false;
        try writer.finish();
        try std.testing.expectEqual(before.commit_sequence + 1, docs.file.activeCheckpoint().commit_sequence);
        try std.testing.expect(budget.peak <= budget.limit);
        const actual = try storage.readFileAlloc(alloc, "/block", expected.len);
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, expected, actual);
        // Full integrity checking maintains a separate page reachability set.
        budget.limit = std.math.maxInt(usize);
        try std.testing.expect((try docs.checkWithCancel(null)).valid);
    }
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    const value = (try reopened.file.getIndexCatalogRecordAlloc(alloc, "/block")).?;
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, expected, value);
    const document = (try reopened.file.getDocumentAlloc(alloc, "doc")).?;
    defer alloc.free(document);
    try std.testing.expectEqualStrings("committed", document);
}

test "lite native staged atomic writes discard failed imports and poisoned sources" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "failed-staging.aflite");
    defer alloc.free(path);
    var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = std.testing.io });
    defer docs.close();
    var indexes = Store.init(alloc, &docs);
    const storage = indexes.storage();
    try storage.writeFileAbsolute("/stable", "old");
    const checkpoint = docs.file.activeCheckpoint();
    const bytes: [128 * 1024]u8 = @splat('v');
    for ([_]bool{ false, true }) |checksum_first| {
        var writer = try storage.beginAtomicWrite(alloc, "/stable");
        try writer.appendSlice(&bytes);
        const impl: *NativeAtomicWriteSink = @ptrCast(@alignCast(writer.ptr));
        try impl.stage.file.?.setLength(std.testing.io, 65536);
        if (checksum_first) {
            try std.testing.expectError(error.EndOfStream, writer.crc32Prefix(bytes.len));
            try std.testing.expectError(error.EndOfStream, writer.appendSlice("must not recover silently"));
        }
        try std.testing.expectError(error.EndOfStream, writer.finish());
        try std.testing.expect(std.meta.eql(checkpoint, docs.file.activeCheckpoint()));
        const value = try storage.readFileAlloc(alloc, "/stable", 10);
        defer alloc.free(value);
        try std.testing.expectEqualStrings("old", value);
    }
    var aborted = try storage.beginAtomicWrite(alloc, "/stable");
    try aborted.appendSlice(&bytes);
    aborted.abort();
    try std.testing.expect(std.meta.eql(checkpoint, docs.file.activeCheckpoint()));
    var empty = try storage.beginAtomicWrite(alloc, "/empty");
    try empty.finish();
    try std.testing.expectEqual(@as(u64, 0), try storage.fileSize("/empty"));
    var retry = try storage.beginAtomicWrite(alloc, "/stable");
    try retry.appendSlice(&bytes);
    try retry.finish();
    const value = try storage.readFileAlloc(alloc, "/stable", bytes.len);
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, &bytes, value);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

test "lite encrypted index spills patch and verify blocks before publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "index.aflite");
    defer a.free(path);
    const key_path = try testPath(a, tmp, "keyring");
    defer a.free(key_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data = "{\"active\":\"index\",\"keys\":[{\"id\":\"index\",\"key\":\"abababababababababababababababababababababababababababababababab\"}]}" });
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = key_path };
    var docs = try docstore.Store.createWithOptions(a, path, .{ .file_key_provider = ring.provider(), .io = io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var indexes = Store.init(a, &docs);
    const storage = indexes.storage();
    const block = artifact_spool.block_size;
    const bytes = try a.alloc(u8, block * 2 + 17);
    defer a.free(bytes);
    @memset(bytes, 's');
    // In-memory and spilled writers inherit the same policy. A missing
    // disposable key must never select a plaintext write or mapping.
    const plain_path = try testPath(a, tmp, "plain.aflite");
    defer a.free(plain_path);
    var plain = try docstore.Store.createWithOptions(a, plain_path, .{ .io = io, .reclamation = .{ .enabled = false } });
    defer plain.close();
    const Catalog = @import("native_catalog_sink.zig").Sink;
    const Sink = @import("../native_catalog_backend.zig").Sink;
    var protected_catalog: Catalog = .{ .store = &docs, .allocator = a };
    var plain_catalog: Catalog = .{ .store = &plain, .allocator = a };
    try std.testing.expect(Sink.protectScratch(protected_catalog.sink()));
    try std.testing.expect(!Sink.protectScratch(plain_catalog.sink()));
    {
        var small = try storage.beginAtomicWrite(a, "/small-run");
        defer small.abort();
        try small.appendSlice("private");
        const impl: *NativeAtomicWriteSink = @ptrCast(@alignCast(small.ptr));
        try std.testing.expect(!impl.stage.materialized());
        try std.testing.expectEqual(artifact_spool.wireLength(block + 1), impl.stage.wireLength(block + 1));
        try std.testing.expectError(error.ArtifactNotStaged, impl.stage.writeBlock(io, 0, "private"));
        try std.testing.expectError(error.ArtifactProtectionChanged, impl.stage.open(a, &plain.file));
        try std.testing.expectError(error.ArtifactProtectionChanged, impl.stage.prepareImport(&plain.file));
        var plain_stage = staging.Staging.inherit(&plain.file);
        defer plain_stage.deinit(a, io);
        try std.testing.expectError(error.ArtifactProtectionChanged, plain_stage.open(a, &docs.file));
        try std.testing.expectError(error.ArtifactProtectionChanged, plain_stage.prepareImport(&docs.file));
    }
    // Sharing the same wrapping key does not make two encrypted mounts
    // interchangeable, even when the destination is a forwarded writer.
    const other_path = try testPath(a, tmp, "other.aflite");
    defer a.free(other_path);
    var other = try docstore.Store.createWithOptions(a, other_path, .{ .file_key_provider = ring.provider(), .io = io, .reclamation = .{ .enabled = false } });
    defer other.close();
    {
        var stage = staging.Staging.inherit(&docs.file);
        defer stage.deinit(a, io);
        try std.testing.expectError(error.LiteFileKeyMismatch, stage.open(a, &other.file));
        try std.testing.expect(!stage.materialized());
        try std.testing.expectError(error.LiteFileKeyMismatch, stage.prepareImport(&other.file));
    }
    const Target = struct {
        fn resolve(ptr: *anyopaque) ?*docstore.Store {
            const target: *docstore.Store = @ptrCast(@alignCast(ptr));
            return target;
        }
    };
    for ([_]*docstore.Store{ &other, &plain }) |target| {
        docs.write_target = .{ .ptr = target, .resolve = Target.resolve };
        defer docs.write_target = null;
        try std.testing.expectError(error.LiteFileKeyMismatch, storage.writeFileAbsolute("/forwarded", "private"));
        var target_indexes = Store.init(a, target);
        try std.testing.expectError(error.FileNotFound, target_indexes.storage().readFileAlloc(a, "/forwarded", 64));
    }
    const marker = "sensitive index payload";
    @memcpy(bytes[7..][0..marker.len], marker);
    for ([_]enum { publish, corrupt, replay }{ .publish, .corrupt, .replay }) |mode| {
        var sink = try storage.beginAtomicWrite(a, "/index-run");
        var owned = true;
        defer if (owned) sink.abort();
        try sink.appendSlice(bytes);
        try sink.writeAt(block - 3, "changed");
        @memcpy(bytes[block - 3 ..][0..7], "changed");
        try sink.writeAt(block * 2 - 2, "patch");
        @memcpy(bytes[block * 2 - 2 ..][0..5], "patch");
        try std.testing.expectEqual(Crc32.hash(bytes), try sink.crc32Prefix(bytes.len));
        const impl: *NativeAtomicWriteSink = @ptrCast(@alignCast(sink.ptr));
        if (comptime supports_mapped_artifacts)
            try std.testing.expectError(error.MappedArtifactUnsupported, impl.stage.map(impl.persisted));
        try std.testing.expectError(error.LiteFileKeyMismatch, impl.stage.open(a, &other.file));
        try std.testing.expectError(error.LiteFileKeyMismatch, impl.stage.prepareImport(&other.file));
        const fd = impl.stage.file.?;
        const wire_len = artifact_spool.wireLength(2 * block);
        try std.testing.expectEqual(wire_len, (try fd.stat(io)).size);
        const wire = try a.alloc(u8, @intCast(wire_len));
        defer a.free(wire);
        try std.testing.expectEqual(wire.len, try fd.readPositionalAll(io, wire, 0));
        try std.testing.expect(std.mem.indexOf(u8, wire, marker) == null);
        try std.testing.expectError(error.MappedArtifactUnsupported, sink.finishMapped());
        try std.testing.expect(storage.privateScratchDirectory(".") == null);
        if (mode != .publish) {
            try sink.writeAt(block + 10, "unpublished");
            if (mode == .corrupt) {
                wire[0] ^= 1;
                try fd.writePositionalAll(io, wire[0..1], 0);
            } else {
                // This was valid ciphertext at the same offset before the patch.
                try fd.writePositionalAll(io, wire, 0);
            }
        }
        owned = false;
        if (mode != .publish) {
            try std.testing.expectError(error.AuthenticationFailed, sink.finish());
        } else try sink.finish();
        const published = try storage.readFileAlloc(a, "/index-run", bytes.len);
        defer a.free(published);
        try std.testing.expectEqualSlices(u8, bytes, published);
    }
    try storage.writeFileAbsolute("/inline", "private");
    {
        var snapshot = try pinSnapshot(&docs);
        defer snapshot.abort();
        try storage.writeFileAbsolute("/index-run", "replacement");
        _ = try docs.vacuum();
        try std.testing.expect((try snapshot.readFile()).requiresArtifactProtection());
        try std.testing.expect(docs.file.requiresArtifactProtection());
        // A pinned pre-vacuum generation and its successor retain the same
        // mounted file key even though they have different physical handles.
        var retained = staging.Staging.inherit(try snapshot.readFile());
        defer retained.deinit(a, io);
        try retained.prepareImport(&docs.file);
        const output = try tmp.dir.createFile(io, "export", .{ .read = true });
        defer output.close(io);
        for ([_][]const u8{ "/inline", "/index-run" }) |key| {
            var value = try snapshot.openIndexValue(a, key);
            defer value.deinit(a);
            if (std.mem.eql(u8, key, "/index-run")) {
                var sample: [marker.len]u8 = undefined;
                try snapshot.readIndexValueInto(value, 7, &sample);
                try std.testing.expectEqualStrings(marker, &sample);
            }
            try std.testing.expectError(error.MappedArtifactUnsupported, snapshot.copyIndexValueTo(value, output));
            try std.testing.expectEqual(0, (try output.stat(io)).size);
        }
    }
    try std.testing.expectError(error.MappedArtifactUnsupported, storage.mapImmutableArtifact(a, "/index-run"));
    if (comptime supports_mapped_artifacts)
        try std.testing.expectError(error.MappedArtifactUnsupported, mapImmutableArtifact(&indexes, a, "/index-run"));
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

test "lite native atomic writes spill with long database basenames" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // Valid under NAME_MAX=255, including the writer lock's .lock suffix.
    // Appending the former 50-byte staging suffix would exceed that limit.
    const name = z17RepeatString("x", 213) ++ ".aflite";
    const path = try testPath(alloc, tmp, name);
    defer alloc.free(path);
    const bytes: [128 * 1024 + 17]u8 = @splat('s');
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var indexes = Store.init(alloc, &docs);
        const storage = indexes.storage();
        var writer = try storage.beginAtomicWrite(alloc, "/long-name");
        var active = true;
        defer if (active) writer.abort();
        try writer.appendSlice(&bytes);
        active = false;
        try writer.finish();
        {
            var aborted = try storage.beginAtomicWrite(alloc, "/aborted");
            defer aborted.abort();
            try aborted.appendSlice(&bytes);
        }
        try std.testing.expectError(error.FileNotFound, storage.fileSize("/aborted"));
    }
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    const actual = (try reopened.file.getIndexCatalogRecordAlloc(alloc, "/long-name")).?;
    defer alloc.free(actual);
    try std.testing.expectEqualSlices(u8, &bytes, actual);
    try std.testing.expect((try reopened.file.check()).valid);
}

test "lite native cold atomic writes preserve hot pages with bounded cache admission" {
    for ([_]storage_io.AtomicWriteCacheIntent{ .cold_sequential, .cached_sequential }) |intent| {
        try checkAtomicWriteCacheAdmission(intent);
    }
}

fn checkAtomicWriteCacheAdmission(intent: storage_io.AtomicWriteCacheIntent) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "cold-atomic.aflite");
    defer alloc.free(path);
    const bytes = try alloc.alloc(u8, 2 * 1024 * 1024 + 17);
    defer alloc.free(bytes);
    for (bytes, 0..) |*byte, i| byte.* = @intCast(i % 251);
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        // Cache admission assertions need one stable file generation. Automatic
        // vacuum can replace the file and reclaim its cache during inspection;
        // concurrent maintenance is covered by the dedicated vacuum tests.
        docs.maintenance_start_suppressed = true;
        docs.file.page_cache.limit_bytes = 256 * 1024;
        var indexes = Store.init(alloc, &docs);
        const storage = indexes.storage();
        try storage.writeFileAbsolute("/hot", bytes[0..12000]);
        const hot = try storage.readFileAlloc(alloc, "/hot", 12000);
        defer alloc.free(hot);
        try std.testing.expectEqualSlices(u8, bytes[0..12000], hot);
        var hot_pages = std.ArrayList(u64).empty;
        defer hot_pages.deinit(alloc);
        var cached = docs.file.page_cache.pages.iterator();
        while (cached.next()) |entry| {
            if (entry.value_ptr.bytes[4] == @backingInt(native.PageKind.value)) try hot_pages.append(alloc, entry.key_ptr.*);
        }
        try std.testing.expect(hot_pages.items.len > 0);

        // Cover both the in-memory external-value path and the file importer.
        // The spilled payload is eight times the entire page-cache capacity.
        const cases = .{ .{ "/cold-buffered", @as(usize, 32000) }, .{ "/cold-staged", bytes.len } };
        inline for (cases) |case| {
            var writer = try storage.beginAtomicWrite(alloc, case[0]);
            var active = true;
            defer if (active) writer.abort();
            writer.setCacheIntent(intent);
            try writer.appendSlice(bytes[0..case[1]]);
            active = false;
            try writer.finish();
            for (hot_pages.items) |id| try std.testing.expect(docs.file.page_cache.pages.contains(id));
            cached = docs.file.page_cache.pages.iterator();
            var payload_pages: usize = 0;
            while (cached.next()) |entry| {
                if (entry.value_ptr.bytes[4] == @backingInt(native.PageKind.value)) payload_pages += 1;
            }
            try std.testing.expectEqual(hot_pages.items.len, payload_pages);
            // Under the redo log (the default), this single-key catalog
            // write diverts logically into the overlay and never builds a
            // real B-tree root page at all, so index_catalog_root_page
            // stays 0 here -- there is no catalog-tree page for cache
            // admission to pin in the first place. The external value
            // pages this loop actually exercises (hot_pages/payload_pages,
            // above) remain real, page-shaped writes under diversion, so
            // the cache-admission policy they verify is unaffected.
        }

        // Policy is local to the sink, and can be changed before publication.
        var normal = try storage.beginAtomicWrite(alloc, "/normal");
        var active = true;
        defer if (active) normal.abort();
        normal.setCacheIntent(.cold_sequential);
        try normal.appendSlice(bytes[0..32000]);
        normal.setCacheIntent(.normal);
        active = false;
        try normal.finish();
        var payload_pages: usize = 0;
        cached = docs.file.page_cache.pages.iterator();
        while (cached.next()) |entry| {
            if (entry.value_ptr.bytes[4] == @backingInt(native.PageKind.value)) payload_pages += 1;
        }
        try std.testing.expect(payload_pages > hot_pages.items.len);
        for (hot_pages.items) |id| try std.testing.expect(docs.file.page_cache.pages.contains(id));
    }
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    inline for (.{ .{ "/hot", @as(usize, 12000) }, .{ "/cold-buffered", @as(usize, 32000) }, .{ "/cold-staged", bytes.len }, .{ "/normal", @as(usize, 32000) } }) |case| {
        const actual = (try reopened.file.getIndexCatalogRecordAlloc(alloc, case[0])).?;
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, bytes[0..case[1]], actual);
    }
    try std.testing.expect((try reopened.file.check()).valid);
}

test "lite native directory cursor skips large subtrees and preserves boundary files" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "directory-subtree-skip.aflite");
    defer alloc.free(path);
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var indexes = Store.initWithNamespace(alloc, &docs, "/a");
        const storage = indexes.storage();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        var mutations = std.ArrayList(native.CatalogMutation).empty;
        for (0..4096) |i| {
            const dir = if (i < 2048) "sub" else "other";
            try mutations.append(scratch, .{ .key = try std.fmt.allocPrint(scratch, "/a/{s}/deep/{d:0>8}", .{ dir, i }), .value = "nested" });
        }
        for ([_][]const u8{ "/a", "/a/sub", "/a/sub.", "/a/sub0", "/a/submarine", "/a/other0", "/a/z", "/top" }) |key|
            try mutations.append(scratch, .{ .key = key, .value = "direct" });
        try docs.file.putIndexCatalogBatch(mutations.items);
        var snapshot = try docs.beginRead();
        defer snapshot.abort();
        const pinned = snapshot.checkpoint;
        const reads = docs.file.test_page_reads.load(.monotonic);
        const names = try storage.listFileNamesAlloc(alloc, "/a/");
        defer StorageIo.freeFileNames(alloc, names);
        const expected = [_][]const u8{ "other0", "sub", "sub.", "sub0", "submarine", "z" };
        try std.testing.expectEqual(expected.len, names.len);
        for (expected, names) |want, got| try std.testing.expectEqualStrings(want, got);
        try std.testing.expect(docs.file.test_page_reads.load(.monotonic) - reads <= 40);
        var unscoped = Store.init(alloc, &docs);
        const root_names = try unscoped.storage().listFileNamesAlloc(alloc, "/");
        defer StorageIo.freeFileNames(alloc, root_names);
        try std.testing.expectEqual(@as(usize, 2), root_names.len);
        try std.testing.expectEqualStrings("a", root_names[0]);
        try std.testing.expectEqualStrings("top", root_names[1]);
        // The cursor remains in its original checkpoint even after live
        // deletion. Seek-past must not silently rebind to the latest root.
        var cursor = try docs.file.indexCatalogDirectoryCursor(pinned, "/a/");
        defer cursor.deinit();
        try storage.deleteFileAbsolute("/a/sub0");
        var count: usize = 0;
        while (try cursor.next()) |entry| {
            defer alloc.free(entry.key);
            try std.testing.expectEqualStrings(expected[count], std.fs.path.basename(entry.key));
            count += 1;
        }
        try std.testing.expectEqual(expected.len, count);
    }
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    var indexes = Store.initWithNamespace(alloc, &reopened, "/a");
    const names = try indexes.storage().listFileNamesAlloc(alloc, "/a");
    defer StorageIo.freeFileNames(alloc, names);
    try std.testing.expectEqual(@as(usize, 5), names.len);
    try std.testing.expect((try reopened.file.check()).valid);
}

// Regression for the redo-only "directory listing comes back empty" bug: a
// large bare `putIndexCatalogBatch` diverts its own real pages into the
// shared redo overlay (never touching `appendLogicalMutation` -- see
// `RedoCommitState`'s own doc comment in native.zig, "only external value
// chains use this"), so it fills the log without ever staging a *logical*
// head for `checkpointRedoLog`'s own `has_logical_work` check. A later,
// ordinary small commit's own logical head is what actually triggers the
// opportunistic fold (`maybeAutoCheckpointRedoLog`), at which point
// `checkpointRedoLog` finally flushes the big batch's raw pages to their
// real locations and must publish a durable checkpoint that covers them --
// previously it only did so when something in the fold's own replayed
// heads genuinely changed `commit_sequence`; a small commit whose own
// value happens to match what's already on disk left `changed == false`,
// so the real pages were written but nothing durable ever pointed at them,
// and the fold's own epilogue then reset the log that was the only other
// record of them. Confirmed the data itself is not destroyed (the raw
// pages this fold flushes are byte-correct) -- only unreachable: before
// this fix, both the on-disk checkpoint slot and the redo log that could
// have recovered them were left pointing at nothing.
//
// This exact fold (any real `checkpointRedoLog` fold following a large
// bare/diverted batch, delete or not) used to also surface a second,
// separate `error.InvalidNativeAllocator` from `validateIndexedOwnership`:
// a page `redo_fold_retain_pending` retroactively retained as a plain
// continuation page was also, in the same persist cycle, selected by
// `allocator_v4.State.persist`'s own metadata/delta-chain rotation as a
// retirement candidate, double-booking it (both live-counted and pending
// retirement at once). Root cause: pages the ledger never counts the
// normal way -- the current free-map root, and anything still on the
// active snapshot/pending/delta chains -- are flushed raw by a bare
// commit's `PageWriteBatch.flushCount` under redo exactly like any other
// page-shaped write, so they can land in `redo_fold_retain_pending`
// alongside genuine, never-retained continuation pages. The retain loop
// could not tell them apart from `count() == 0` alone. Fixed by
// `allocator_v4.State.isSelfDescribingPage`, which the retain loop now
// consults before retaining: a page that is the ledger's own root or on
// its own metadata chains is skipped, never retained, leaving
// `preparePersist`'s rotation as its only owner. See `check()` below.
test "lite redo log checkpoint fold survives a close and reopen after a large diverted batch" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "redo-fold-survives-reopen.aflite");
    defer alloc.free(path);
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var indexes = Store.initWithNamespace(alloc, &docs, "/a");
        const storage = indexes.storage();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        var mutations = std.ArrayList(native.CatalogMutation).empty;
        for (0..4096) |i| {
            try mutations.append(scratch, .{ .key = try std.fmt.allocPrint(scratch, "/a/sub/deep/{d:0>8}", .{i}), .value = "nested" });
        }
        try docs.file.putIndexCatalogBatch(mutations.items);
        // The big batch alone never stages a logical head (it is
        // page-shaped only), so `checkpointRedoLog`'s own opportunistic
        // trigger right after it is a no-op. An ordinary small write is
        // what actually staged a logical head and triggers the real fold.
        try storage.writeFileAbsolute("/a/marker", "value");
        const names = try storage.listFileNamesAlloc(alloc, "/a/sub/deep");
        defer StorageIo.freeFileNames(alloc, names);
        try std.testing.expectEqual(@as(usize, 4096), names.len);
    }
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    var indexes = Store.initWithNamespace(alloc, &reopened, "/a");
    const names = try indexes.storage().listFileNamesAlloc(alloc, "/a/sub/deep");
    defer StorageIo.freeFileNames(alloc, names);
    try std.testing.expectEqual(@as(usize, 4096), names.len);
    const marker = try indexes.storage().readFileAlloc(alloc, "/a/marker", 16);
    defer alloc.free(marker);
    try std.testing.expectEqualStrings("value", marker);
    try std.testing.expect((try reopened.file.check()).valid);
}

test "lite native atomic imports batch writes and preserve publication on failed flush" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "batched-import.aflite");
    defer alloc.free(path);
    const bytes = try alloc.alloc(u8, 2 * 1024 * 1024 + 17);
    defer alloc.free(bytes);
    for (bytes, 0..) |*byte, i| byte.* = @intCast(i % 251);
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .reclamation = .{ .page_reuse = false }, .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var indexes = Store.init(alloc, &docs);
        const storage = indexes.storage();
        try storage.writeFileAbsolute("/value", "old");
        const old = docs.file.activeCheckpoint();
        // Fail after one complete page batch reached disk, and on the first
        // batch. Neither path may publish the unfinished replacement.
        for ([_]usize{ 0, 1 }) |after| {
            var writer = try storage.beginAtomicWrite(alloc, "/value");
            var active = true;
            defer if (active) writer.abort();
            try writer.appendSlice(bytes);
            docs.file.test_page_write_fail_after = after;
            active = false;
            try std.testing.expectError(error.TestPageWriteFailure, writer.finish());
            docs.file.test_page_write_fail_after = null;
            try std.testing.expect(std.meta.eql(old, docs.file.activeCheckpoint()));
            const value = try storage.readFileAlloc(alloc, "/value", 10);
            defer alloc.free(value);
            try std.testing.expectEqualStrings("old", value);
            var pinned = try docstore.Store.open(alloc, path, true);
            defer pinned.close();
            const disk = (try pinned.file.getIndexCatalogRecordAlloc(alloc, "/value")).?;
            defer alloc.free(disk);
            try std.testing.expectEqualStrings("old", disk);
        }
        var writer = try storage.beginAtomicWrite(alloc, "/value");
        var active = true;
        defer if (active) writer.abort();
        writer.setCacheIntent(.cold_sequential);
        try writer.appendSlice(bytes);
        const writes = docs.file.test_page_write_calls.load(.monotonic);
        const pages = docs.file.test_page_writes.load(.monotonic);
        active = false;
        try writer.finish();
        try std.testing.expect(docs.file.test_page_writes.load(.monotonic) - pages > 500);
        try std.testing.expect(docs.file.test_page_write_calls.load(.monotonic) - writes <= 40);
        // Buffered external values use the same batch writer.
        const buffered_writes = docs.file.test_page_write_calls.load(.monotonic);
        var buffered = try storage.beginAtomicWrite(alloc, "/buffered");
        var buffered_active = true;
        defer if (buffered_active) buffered.abort();
        try buffered.appendSlice(bytes[0..32000]);
        buffered_active = false;
        try buffered.finish();
        try std.testing.expect(docs.file.test_page_write_calls.load(.monotonic) - buffered_writes <= 5);
    }
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    const value = (try reopened.file.getIndexCatalogRecordAlloc(alloc, "/value")).?;
    defer alloc.free(value);
    try std.testing.expectEqualSlices(u8, bytes, value);
    const buffered = (try reopened.file.getIndexCatalogRecordAlloc(alloc, "/buffered")).?;
    defer alloc.free(buffered);
    try std.testing.expectEqualSlices(u8, bytes[0..32000], buffered);
    try std.testing.expect((try reopened.file.check()).valid);
}

test "lite native unscoped listings preserve accepted non-normalized keys" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "unscoped-path-listing.aflite");
    defer alloc.free(path);
    const keys = [_][]const u8{
        "/a//file",
        "/a/file/",
        // '!' sorts before '/', so a descendant can precede the trailing
        // separator alias. Merely trimming the first encountered key would
        // still skip the alias when jumping over this subtree.
        "/a/dir/!nested",
        "/a/dir//",
        "/a/dir/nested",
        "/a/dir0",
        "/a/normal",
    };
    const expected = [_][]const u8{ "file", "dir", "dir0", "file", "renamed" };
    {
        var docs = try docstore.Store.createWithOptions(alloc, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var indexes = Store.init(alloc, &docs);
        const storage = indexes.storage();
        for (keys) |key| try storage.writeFileAbsolute(key, key);
        try storage.renameAbsolute("/a/normal", "/a/renamed/");
        var writer = try storage.beginAtomicWrite(alloc, "/a//file");
        var active = true;
        defer if (active) writer.abort();
        try writer.appendSlice("updated");
        active = false;
        try writer.finish();
        const names = try storage.listFileNamesAlloc(alloc, "/a/");
        defer StorageIo.freeFileNames(alloc, names);
        try std.testing.expectEqual(expected.len, names.len);
        for (expected, names) |want, got| try std.testing.expectEqualStrings(want, got);
        const renamed = try storage.readFileAlloc(alloc, "/a/renamed/", 100);
        defer alloc.free(renamed);
        try std.testing.expectEqualStrings("/a/normal", renamed);
        // The production namespace contract rejects these aliases; it is
        // what makes subtree skipping safe for the scoped adapter.
        var scoped = Store.initWithNamespace(alloc, &docs, "/a");
        for ([_][]const u8{ "/a//other", "/a/other/", "/a/other//" }) |key|
            try std.testing.expectError(error.InvalidNativeIndexPath, scoped.storage().writeFileAbsolute(key, "invalid"));
    }
    var reopened = try docstore.Store.open(alloc, path, true);
    defer reopened.close();
    var indexes = Store.init(alloc, &reopened);
    const storage = indexes.storage();
    const names = try storage.listFileNamesAlloc(alloc, "/a");
    defer StorageIo.freeFileNames(alloc, names);
    try std.testing.expectEqual(expected.len, names.len);
    for (expected, names) |want, got| try std.testing.expectEqualStrings(want, got);
    const updated = try storage.readFileAlloc(alloc, "/a//file", 100);
    defer alloc.free(updated);
    try std.testing.expectEqualStrings("updated", updated);
    const trailing = try storage.readFileAlloc(alloc, "/a/file/", 100);
    defer alloc.free(trailing);
    try std.testing.expectEqualStrings("/a/file/", trailing);
    try std.testing.expect((try reopened.file.check()).valid);
}

test "lite index read limits reject from pinned metadata before payload allocation" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/limited-read.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
    defer docs.close();
    // Isolate query I/O accounting from background reclamation; foreground reuse remains enabled.
    docs.maintenance_cancel.request();
    docs.file.page_cache_enabled.store(false, .monotonic);
    const large = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(large);
    @memset(large, 'v');
    try docs.file.putIndexCatalogRecord("/scope/large", large);
    try docs.file.putIndexCatalogRecord("/scope/inline", "small");
    try docs.file.putIndexCatalogRecord("/scope/empty", "");
    var store = Store.initWithNamespace(a, &docs, "/scope");
    var budget = @import("test_allocator.zig").BudgetAllocator{ .backing = a, .limit = 0 };
    const before = docs.file.test_page_reads.load(.monotonic);
    try std.testing.expectError(error.FileTooBig, store.storage().readFileAlloc(budget.allocator(), "/scope/large", 1024));
    try std.testing.expectError(error.FileTooBig, store.storage().readFileAlloc(budget.allocator(), "/scope/inline", 4));
    try std.testing.expectError(error.FileNotFound, store.storage().readFileAlloc(budget.allocator(), "/scope/missing", 0));
    const empty = try store.storage().readFileAlloc(budget.allocator(), "/scope/empty", 0);
    budget.allocator().free(empty);
    try std.testing.expectEqual(@as(usize, 0), budget.peak);
    try std.testing.expect(docs.file.test_page_reads.load(.monotonic) - before <= 16);
    var snapshot = try docs.beginRead();
    defer snapshot.abort();
    const checkpoint = snapshot.checkpoint;
    try docs.file.putIndexCatalogRecord("/scope/large", "short");
    try std.testing.expectError(error.FileTooBig, docs.file.getIndexCatalogRecordLimitedAtCheckpointAlloc(budget.allocator(), "/scope/large", 1024, checkpoint));
    budget.limit = std.math.maxInt(usize);
    const current = try store.storage().readFileAlloc(budget.allocator(), "/scope/large", 5);
    defer budget.allocator().free(current);
    try std.testing.expectEqualStrings("short", current);
    const exact = (try docs.file.getIndexCatalogRecordLimitedAtCheckpointAlloc(a, "/scope/large", large.len, checkpoint)).?;
    defer a.free(exact);
    try std.testing.expectEqualSlices(u8, large, exact);
}

test "lite subtree deletion bounds heap across private batches and preserves snapshots" {
    const a = std.testing.allocator;
    var short_key_peak: ?usize = null;
    for ([_]struct { count: usize, key_len: usize }{
        .{ .count = 4096, .key_len = 128 },
        .{ .count = 16384, .key_len = 128 },
        .{ .count = 4096, .key_len = 1024 },
    }) |case| {
        const count = case.count;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/bounded-delete.aflite", .{tmp.sub_path});
        defer a.free(path);
        var budget = @import("test_allocator.zig").BudgetAllocator{ .backing = a };
        var docs = try docstore.Store.createWithOptions(budget.allocator(), path, .{ .reclamation = .{ .page_reuse = false }, .no_sync = true, .io = std.testing.io });
        defer docs.close();
        docs.file.page_cache_enabled.store(false, .monotonic);
        // perf/lwa-txn-overlay: see the matching comment in "lite subtree
        // deletion rolls back earlier private batches on failure" -- keep
        // the background idle-flush timer from folding the overlay (and
        // bumping `commit_sequence` an extra time) during this test's own
        // run.
        docs.ride_along_idle_ns = 10 * std.time.ns_per_s;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const mutations = try arena.allocator().alloc(native.CatalogMutation, count);
        for (mutations, 0..) |*mutation, i| {
            const key = try arena.allocator().alloc(u8, case.key_len);
            @memset(key, 'x');
            _ = try std.fmt.bufPrint(key[0..15], "/scope/{d:0>8}", .{i});
            mutation.* = .{ .key = key, .value = "" };
        }
        try docs.file.putIndexCatalogBatch(mutations);
        try docs.file.putIndexCatalogRecord("/scope", "exact");
        try docs.file.putIndexCatalogRecord("/scope-other/keep", "neighbor");
        const pinned = docs.file.activeCheckpoint();
        var store = Store.initWithNamespace(budget.allocator(), &docs, "/scope");
        const baseline = budget.live;
        budget.peak = baseline;
        budget.limit = baseline + 512 * 1024;
        try store.storage().deleteTree("/scope");
        try std.testing.expect(budget.peak - baseline <= 512 * 1024);
        // Bounded means independent of how many keys go: four times as many
        // of the same size cost about the same.
        if (case.key_len == 128) {
            if (short_key_peak) |first| {
                try std.testing.expect(budget.peak - baseline <= first + 64 * 1024);
            } else short_key_peak = budget.peak - baseline;
        }
        budget.limit = std.math.maxInt(usize);
        try std.testing.expectEqual(pinned.commit_sequence + 1, docs.file.activeCheckpoint().commit_sequence);
        try std.testing.expect((try docs.file.getIndexCatalogRecordSize("/scope")) == null);
        var cursor = try docs.file.indexCatalogCursor(docs.file.activeCheckpoint(), "/scope/");
        defer cursor.deinit();
        try std.testing.expect((try cursor.next()) == null);
        const old = (try docs.file.getIndexCatalogRecordAtCheckpointAlloc(a, "/scope", pinned)).?;
        defer a.free(old);
        try std.testing.expectEqualStrings("exact", old);
        try std.testing.expectEqual(@as(?usize, 0), try docs.file.getIndexCatalogRecordSizeAtCheckpoint(mutations[count / 2].key, pinned));
        const neighbor = (try docs.file.getIndexCatalogRecordAlloc(a, "/scope-other/keep")).?;
        defer a.free(neighbor);
        try std.testing.expectEqualStrings("neighbor", neighbor);
        try std.testing.expect((try docs.checkWithCancel(null)).valid);
    }
}

// perf/lwa-fold-boundary: the large-transaction fallback (§9.7e,
// `RedoCommitState.overLargeTransactionThreshold`) makes some of *this*
// transaction's own later private batches real, physical B-tree writes
// instead of diverting them -- but it must never be mistaken for a fold
// of anything *else*: an unrelated, still-unfolded commit from earlier in
// the same file's lifetime (never run through an explicit
// `checkpointRedoLog`) must survive both this large commit and a
// subsequent reopen unchanged. Deterministic regression test for the
// structural fold-boundary fix (`redo_folded_through`): before it, any
// real-publish path that advanced `commit_sequence` without folding
// could cause exactly this content to be silently skipped as "already
// checkpointed" on the next reopen.
test "lite subtree deletion's large-transaction fallback preserves an unrelated unfolded commit across reopen" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/large-txn-fold-boundary.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .reclamation = .{ .page_reuse = false }, .no_sync = true, .io = std.testing.io });
    var docs_open = true;
    defer if (docs_open) docs.close();
    docs.file.page_cache_enabled.store(false, .monotonic);
    // Keep the background idle-flush timer from opportunistically folding
    // the overlay (and bumping `commit_sequence`/`redo_folded_through` on
    // its own) during this test's own run -- same reasoning as the
    // sibling tests above.
    docs.ride_along_idle_ns = 10 * std.time.ns_per_s;

    // An earlier, wholly unrelated commit whose own mutation stays
    // overlay-only: never folded by an explicit `checkpointRedoLog`, and
    // not touched at all by the large transaction below. Through
    // `Store.beginWrite`/`Txn`, not a bare `docs.file.putDocument` call
    // (a bare, no-`Txn` commit always writes a real, physical page
    // directly, 4a7817f3dd, never diverting into the overlay regardless
    // of redo-log status) and not a raw `docs.file.beginTransaction()`
    // either (bypasses `Store`'s own mutex/staging machinery that
    // `deleteTree` below also needs, which deadlocked when tried).
    {
        var txn = try docs.beginWrite();
        errdefer txn.abort();
        try txn.put("doc:early", "unfolded");
        try txn.commit();
    }
    // root index 2 == `TransactionWrites.Root.documents` (not `pub`, so
    // named by its known-stable backing value here instead).
    try std.testing.expect(docs.file.redo.?.shared.count(std.testing.io, 2) > 0);

    // One single transaction (`deleteTree`'s own subtree walk) large
    // enough to cross `large_txn_fallback_bytes` (16 KiB default): per
    // §9.7e, this commit's own later private batches switch from
    // diverting into real, physical B-tree writes mid-transaction.
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const count = 16384;
    const mutations = try arena.allocator().alloc(native.CatalogMutation, count);
    for (mutations, 0..) |*mutation, i| {
        const key = try arena.allocator().alloc(u8, 128);
        @memset(key, 'x');
        _ = try std.fmt.bufPrint(key[0..15], "/scope/{d:0>8}", .{i});
        mutation.* = .{ .key = key, .value = "" };
    }
    try docs.file.putIndexCatalogBatch(mutations);
    try docs.file.putIndexCatalogRecord("/scope", "exact");
    // The last sorted row exists only in the old overlay. Later physical
    // delete batches must clear it along with the already folded rows.
    {
        var mutation = native.CatalogMutation{ .key = "/scope/overlay-only", .value = "old" };
        // This writes through the normal index queue below, using the same
        // index root and redo path as the tree delete.
        const Insert = struct {
            fn apply(ptr: *anyopaque, file: *native.NativeFile) !void {
                const record: *const native.CatalogMutation = @ptrCast(@alignCast(ptr));
                try file.putIndexCatalogBatch(&.{record.*});
            }
        };
        try docs.submitIndexMutation(&mutation, Insert.apply, true);
    }
    var store = Store.initWithNamespace(a, &docs, "/scope");
    try store.storage().deleteTree("/scope");

    // Still readable on the live handle immediately after the large
    // commit.
    const early = (try docs.file.getDocumentAlloc(a, "doc:early")).?;
    defer a.free(early);
    try std.testing.expectEqualStrings("unfolded", early);
    try std.testing.expectEqual(@as(?usize, null), try docs.file.getIndexCatalogRecordSize("/scope"));

    try std.testing.expectEqual(@as(?usize, null), try docs.file.getIndexCatalogRecordSize("/scope/overlay-only"));

    docs.close();
    docs_open = false;
    var reopened = try docstore.Store.openWithOptions(a, path, .{ .io = std.testing.io, .no_sync = true });
    defer reopened.close();
    const early_reopened = (try reopened.file.getDocumentAlloc(a, "doc:early")).?;
    defer a.free(early_reopened);
    try std.testing.expectEqualStrings("unfolded", early_reopened);
    try std.testing.expectEqual(@as(?usize, null), try reopened.file.getIndexCatalogRecordSize("/scope"));
    try std.testing.expectEqual(@as(?usize, null), try reopened.file.getIndexCatalogRecordSize("/scope/overlay-only"));
    try std.testing.expect((try reopened.checkWithCancel(null)).valid);
}

test "lite subtree deletion rolls back earlier private batches on failure" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/delete-rollback.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .reclamation = .{ .page_reuse = false }, .no_sync = true, .io = std.testing.io });
    defer docs.close();
    docs.file.page_cache_enabled.store(false, .monotonic);
    // perf/lwa-txn-overlay: long enough that the background idle-flush
    // timer (`maybeCheckpointRedoLogOnIdleTurn`, woken every
    // `ride_along_idle_ns`) cannot opportunistically fold the overlay
    // during this test's own run, which would add an extra, unrelated
    // `commit_sequence` bump on top of the one this test's own assertions
    // are about (same pattern as the "ride along" tests use).
    docs.ride_along_idle_ns = 10 * std.time.ns_per_s;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const mutations = try arena.allocator().alloc(native.CatalogMutation, 2048);
    for (mutations, 0..) |*mutation, i| mutation.* = .{
        .key = try std.fmt.allocPrint(arena.allocator(), "/scope/{d:0>8}", .{i}),
        .value = "original",
    };
    try docs.file.putIndexCatalogBatch(mutations);
    const pinned = docs.file.activeCheckpoint();
    const size = (try docs.file.file.stat(std.testing.io)).size;
    var store = Store.initWithNamespace(a, &docs, "/scope");
    // perf/lwa-txn-overlay: under the redo log (the default), a deleteTree
    // batch's mutations divert logically (`appendLogicalMutation`), never
    // building a real page at all -- `test_page_write_fail_after` (the
    // page-shaped fault hook) can never fire on this path, so this test
    // used to exercise nothing under the true default. Switched to
    // `test_logical_write_fail_after` (added alongside the logical
    // diversion path itself), which fires mid-batch the same way.
    const before = docs.file.test_logical_mutations.load(.monotonic);
    docs.file.test_logical_write_fail_after = 30;
    try std.testing.expectError(error.TestPageWriteFailure, store.storage().deleteTree("/scope"));
    docs.file.test_logical_write_fail_after = null;
    try std.testing.expect(docs.file.test_logical_mutations.load(.monotonic) > before);
    try std.testing.expectEqual(pinned.index_catalog_root_page, docs.file.activeCheckpoint().index_catalog_root_page);
    try std.testing.expectEqual(size, (try docs.file.file.stat(std.testing.io)).size);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
    const retained = (try docs.file.getIndexCatalogRecordAlloc(a, mutations[0].key)).?;
    defer a.free(retained);
    try std.testing.expectEqualStrings("original", retained);
    // Fail allocations both before scanning and after a private batch spills.
    for ([_]usize{ 0, 16, 512, 2048 }) |fail_index| {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
        store.allocator = failing.allocator();
        docs.file.allocator = failing.allocator();
        const result = store.storage().deleteTree("/scope");
        store.allocator = a;
        docs.file.allocator = a;
        try std.testing.expectError(error.OutOfMemory, result);
        try std.testing.expectEqual(pinned.index_catalog_root_page, docs.file.activeCheckpoint().index_catalog_root_page);
        try std.testing.expectEqual(size, (try docs.file.file.stat(std.testing.io)).size);
        try std.testing.expect((try docs.checkWithCancel(null)).valid);
    }
    try store.storage().deleteTree("/scope");
    try std.testing.expectEqual(pinned.commit_sequence + 1, docs.file.activeCheckpoint().commit_sequence);
    var cursor = try docs.file.indexCatalogCursor(docs.file.activeCheckpoint(), "/scope/");
    defer cursor.deinit();
    try std.testing.expect((try cursor.next()) == null);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "lite immutable segment sources pin bytes through replacement and release reader memory" {
    const a = std.testing.allocator;
    const segment = @import("../../segment.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "range-segment.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var store = Store.init(a, &docs);
    const storage = store.storage();
    var writer = segment.SegmentWriter.init(a);
    defer writer.deinit();
    try writer.addStoredDoc("doc", "body");
    const field = try writer.addField("large");
    const payload = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 'v');
    try writer.addSection(field, .vector, payload);
    const encoded = try writer.build();
    defer a.free(encoded);
    try storage.writeFileAbsolute("/segments/test", encoded);
    var budget = @import("test_allocator.zig").BudgetAllocator{ .backing = a, .limit = 64 * 1024 };
    var source = try storage.openImmutableSource(budget.allocator(), "/segments/test");
    var owns_source = true;
    defer if (owns_source) source.close();
    var reader = try segment.RangeSegmentReader.init(budget.allocator(), source, .{});
    owns_source = false;
    defer reader.deinit();
    // The pinned source resolves the same old inode/checkpoint after replacing
    // the path. Its range reads must never mix old metadata and new payload.
    try storage.writeFileAbsolute("/segments/test", "replacement");
    _ = try docs.vacuum();
    var out: [97]u8 = undefined;
    var checksum: [8192]u8 = undefined;
    try std.testing.expect(try reader.readSectionInto("large", .vector, 8191, &out, &checksum));
    try std.testing.expectEqualSlices(u8, payload[8191..][0..out.len], &out);
    try std.testing.expectEqual(@as(u32, 1), reader.doc_count);
    const id = (try reader.storedDocIdOwned(a, 0, 1024)).?;
    defer a.free(id);
    try std.testing.expectEqualStrings("doc", id);
    try std.testing.expectError(error.SegmentReadBudgetExceeded, reader.storedDocIdOwned(a, 0, 1));
    var scratch = segment.SegmentReadScratch.init(a, 64 * 1024);
    defer scratch.deinit();
    var stored = (try reader.storedDocOwned(a, &scratch, 0, 1024 * 1024)).?;
    defer stored.deinit(a);
    scratch.reset();
    try std.testing.expectEqualStrings("doc", stored.id);
    try std.testing.expectEqualStrings("body", stored.data);
    try std.testing.expectError(error.SegmentReadBudgetExceeded, reader.storedDocOwned(a, &scratch, 0, 1));
    try std.testing.expect(budget.peak < 64 * 1024);
    std.debug.print("LITE_RANGE_READER segment_bytes={d} source_and_navigation_peak={d}\n", .{ encoded.len, budget.peak });
    try std.testing.expectError(error.EndOfStream, reader.readSectionInto("large", .vector, payload.len, &out, &checksum));
}

test "lite immutable segment sources preserve inline empty and missing values" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "range-inline.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var store = Store.init(a, &docs);
    const storage = store.storage();
    try storage.writeFileAbsolute("/inline", "original");
    try storage.writeFileAbsolute("/empty", "");
    var source = try storage.openImmutableSource(a, "/inline");
    defer source.close();
    var empty = try storage.openImmutableSource(a, "/empty");
    defer empty.close();
    try storage.deleteFileAbsolute("/inline");
    try storage.writeFileAbsolute("/empty", "new");
    var out: [8]u8 = undefined;
    try source.readInto(0, &out);
    try std.testing.expectEqualStrings("original", &out);
    try empty.readInto(0, out[0..0]);
    try std.testing.expectEqual(@as(u64, 0), empty.len());
    try std.testing.expectError(error.EndOfStream, empty.readInto(0, &out));
    try std.testing.expectError(error.FileNotFound, storage.openImmutableSource(a, "/inline"));
    try std.testing.expectError(error.FileNotFound, storage.openImmutableSource(a, "/missing"));
}

test "lite mapped immutable artifacts bound heap and survive replacement vacuum and owner close" {
    if (!supports_mapped_artifacts) return error.SkipZigTest;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "mapped-artifact.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
    var closed = false;
    defer if (!closed) docs.close();
    var store = Store.init(a, &docs);
    const storage = store.storage();
    const bytes = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(bytes);
    for (bytes, 0..) |*byte, i| byte.* = @truncate(i);
    var budget = @import("test_allocator.zig").BudgetAllocator{ .backing = a, .limit = 128 * 1024 };
    var writer = try storage.beginAtomicWrite(budget.allocator(), "/mapped");
    var active = true;
    defer if (active) writer.abort();
    try writer.appendSlice(bytes);
    active = false;
    var published = try writer.vtable.finish_mapped.?(writer.ptr);
    defer published.deinit();
    try std.testing.expectEqualSlices(u8, bytes, published.bytes);
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    var recovered = try storage.vtable.map_immutable_artifact.?(storage.ptr, budget.allocator(), "/mapped");
    defer recovered.deinit();
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    try std.testing.expectEqualSlices(u8, bytes, recovered.bytes);
    try std.testing.expectEqual(@as(?u64, null), docs.file.minimum_reader_sequence);
    try storage.writeFileAbsolute("/mapped", "replacement");
    _ = try docs.vacuum();
    try std.testing.expectEqual(@as(u64, 0), docs.retired_file_bytes);
    docs.close();
    closed = true;
    try std.testing.expectEqualSlices(u8, bytes, published.bytes);
    try std.testing.expectEqualSlices(u8, bytes, recovered.bytes);
    std.debug.print("LITE_MAPPED_ARTIFACT segment_bytes={d} materialization_heap_peak={d} retained_heap={d}\n", .{ bytes.len, budget.peak, budget.live });
}

test "lite mapped publication failure consumes writer and preserves old artifact" {
    if (!supports_mapped_artifacts) return error.SkipZigTest;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "mapped-failure.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var store = Store.init(a, &docs);
    const storage = store.storage();
    try storage.writeFileAbsolute("/mapped", "old");
    var budget = @import("test_allocator.zig").BudgetAllocator{ .backing = a, .limit = 128 * 1024 };
    var writer = try storage.beginAtomicWrite(budget.allocator(), "/mapped");
    try writer.appendSlice("new");
    // "new" is a 3-byte inline value -- under the redo log's default
    // diversion this catalog mutation never touches a real page at all
    // (`flushTransactionWrites`'s own diverting branch), so
    // `test_page_write_fail_after` would never fire.
    // `test_logical_write_fail_after` is its counterpart for a purely
    // logical diverting mutation.
    docs.file.test_logical_write_fail_after = 0;
    try std.testing.expectError(error.TestPageWriteFailure, writer.vtable.finish_mapped.?(writer.ptr));
    docs.file.test_logical_write_fail_after = null;
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    const retained = try storage.readFileAlloc(a, "/mapped", 100);
    defer a.free(retained);
    try std.testing.expectEqualStrings("old", retained);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

test "lite mapped artifact capacity leases bound growth and release claims" {
    if (!supports_mapped_artifacts) return error.SkipZigTest;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "mapped-capacity.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var store = Store.init(a, &docs);
    const storage = store.storage();
    try storage.writeFileAbsolute("/mapped", "old");
    const current = (try docs.reclamationStatus()).totalBytes();
    docs.maintenance_policy.options.max_storage_bytes = current + 4096;
    var first = try storage.mapImmutableArtifact(a, "/mapped");
    try std.testing.expectEqual(@as(u64, 4096), (try docs.reclamationStatus()).artifact_file_bytes);
    try std.testing.expectError(error.LiteStorageBudgetExceeded, storage.mapImmutableArtifact(a, "/mapped"));
    first.deinit();
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).artifact_file_bytes);
    var again = try storage.mapImmutableArtifact(a, "/mapped");
    again.deinit();
    // A pending staging append must be admitted before copying or writing it.
    const before = docs.file.activeCheckpoint();
    const bytes = try a.alloc(u8, 65536);
    defer a.free(bytes);
    @memset(bytes, 'x');
    var writer = try storage.beginAtomicWrite(a, "/mapped");
    defer writer.abort();
    try std.testing.expectError(error.LiteStorageBudgetExceeded, writer.appendSlice(bytes));
    try std.testing.expectEqual(@as(usize, 0), writer.len());
    try std.testing.expectEqualDeep(before, docs.file.activeCheckpoint());
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).artifact_file_bytes);
}

test "lite mapped artifact disk admission includes concurrent future claims" {
    const Probe = struct {
        available_bytes: u64 = 1024 * 1024,
        calls: usize = 0,
        fail_on: usize = std.math.maxInt(usize),
        fn available(ptr: *anyopaque, _: []const u8) !u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.calls == self.fail_on) return error.TestCapacityFailure;
            return self.available_bytes;
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "mapped-disk.aflite");
    defer a.free(path);
    var probe = Probe{};
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .disk_headroom_bytes = 0, .capacity_probe = .{ .context = &probe, .available = Probe.available } } });
    defer docs.close();
    probe.available_bytes = 8192;
    const first = try docs.reserveArtifactBytes(4096);
    defer docstore.ArtifactLease.release(first);
    try std.testing.expectError(error.LiteInsufficientDiskSpace, docs.reserveArtifactBytes(8192));
    const second = try docs.reserveArtifactBytes(4096);
    docstore.ArtifactLease.release(second);
    try std.testing.expectEqual(@as(u64, 4096), (try docs.reclamationStatus()).artifact_file_bytes);
    // Roll back both accounting counters if refreshing native admission fails.
    probe.fail_on = probe.calls + 2;
    try std.testing.expectError(error.TestCapacityFailure, docs.reserveArtifactBytes(4096));
    try std.testing.expectEqual(@as(u64, 4096), (try docs.reclamationStatus()).artifact_file_bytes);
}

test "lite mapped read only views report unavailable when directory cannot write" {
    if (!supports_mapped_artifacts) return error.SkipZigTest;
    const a = std.testing.allocator;
    // chmod requires a real directory fd; Linux path-only (O_PATH) handles
    // cannot be passed to fchmod.
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "mapped-readonly.aflite");
    defer a.free(path);
    {
        var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var store = Store.init(a, &docs);
        try store.storage().writeFileAbsolute("/mapped", "immutable");
    }
    var docs = try docstore.Store.openWithOptions(a, path, .{ .read_only = true, .io = std.testing.io });
    defer docs.close();
    var store = Store.init(a, &docs);
    try tmp.dir.setPermissions(std.testing.io, .fromMode(0o555));
    defer tmp.dir.setPermissions(std.testing.io, .fromMode(0o700)) catch {};
    const result = store.storage().mapImmutableArtifact(a, "/mapped");
    if (result) |mapped| {
        // Privileged runners can still create files in a read-only directory.
        var owned = mapped;
        owned.deinit();
        return error.SkipZigTest;
    } else |err| {
        try std.testing.expectEqual(error.MappedArtifactUnavailable, err);
    }
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).artifact_file_bytes);
    const bytes = try store.storage().readFileAlloc(a, "/mapped", 100);
    defer a.free(bytes);
    try std.testing.expectEqualStrings("immutable", bytes);
}

test "lite artifact leases expire detached caches and retain active readers through close" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Markers = struct {
        fn count(path: []const u8) !usize {
            var dir = try std.Io.Dir.cwd().openDir(std.testing.io, std.fs.path.dirname(path).?, .{ .iterate = true });
            defer dir.close(std.testing.io);
            var iterator = dir.iterate();
            var total: usize = 0;
            while (try iterator.next(std.testing.io)) |entry| {
                if (entry.name.len == ".aflite-lease-".len + 32 and std.mem.startsWith(u8, entry.name, ".aflite-lease-")) total += 1;
            }
            return total;
        }
    };
    inline for (.{ false, true }) |active| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try testPath(a, tmp, "detached-cache.aflite");
        defer a.free(path);
        var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = io, .reclamation = .{ .enabled = false } });
        var docs_open = true;
        defer if (docs_open) docs.close();
        docs.maintenance_start_suppressed = true;
        var indexes = Store.init(a, &docs);
        try indexes.storage().writeFileAbsolute("/cached", "immutable payload");
        var source = try docs.openArtifactSource("/cached");
        defer source.close();
        source.enableIdleExpiry();
        if (active) {
            try std.testing.expect(source.acquireUse());
            _ = try docs.vacuum();
        }
        try std.testing.expectEqual(@as(usize, 1), try Markers.count(path));
        docs.close();
        docs_open = false;
        if (active) {
            // The retired inode and its accounting survive owner teardown
            // until the final active reader returns its use token.
            try std.testing.expectEqual(@as(usize, 1), try Markers.count(path));
            var bytes: [9]u8 = undefined;
            try source.readInto(0, &bytes);
            try std.testing.expectEqualStrings("immutable", &bytes);
            source.releaseUse();
        }
        try std.testing.expect(!source.acquireUse());
        try std.testing.expectEqual(@as(usize, 0), try Markers.count(path));
    }
}

test "lite artifact leases survive owner close and do not pin document retirement" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "owned-source.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .page_reuse = true } });
    var docs_open = true;
    defer if (docs_open) docs.close();
    docs.maintenance_start_suppressed = true;
    // This store's own debt (the lease's artifact and the loop's own
    // "/other" churn below) is pure logical redo-overlay content -- a
    // catalog-direct external value, never page-shaped -- so nothing
    // here ever crosses `maybeAutoCheckpointRedoLog`'s own byte
    // threshold. The only thing that ever folds it is the ride-along
    // idle-flush timer's own `maybeCheckpointRedoLogOnIdleTurn`, gated
    // on real idleness (never on busy wakes, see that function's own
    // doc comment), debounced against both the last commit and the
    // last fold -- deliberately left at its production default
    // (50ms), not shrunk: shrinking it below the time consecutive
    // writes in the loop below actually take (under load, that can
    // exceed a few ms) would let the timer catch "idle" *between*
    // individual writes and fold once per write instead of batching
    // the whole loop's debt into one fold on the explicit idle wait
    // after it -- exactly the write-amplification regression this
    // same idle gate exists to avoid.
    var store = Store.init(a, &docs);
    const storage = store.storage();
    const payload = try a.alloc(u8, 256 * 1024);
    defer a.free(payload);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i);
    try storage.writeFileAbsolute("/leased", payload);
    var source = try storage.openLeasedImmutableSource(a, "/leased");
    defer source.close();
    try std.testing.expect(docs.file.minimum_reader_sequence == null);
    try storage.deleteFileAbsolute("/leased");
    for (0..12) |_| {
        try storage.writeFileAbsolute("/other", payload);
        try storage.deleteFileAbsolute("/other");
        try docs.maintainOnce(false);
    }
    // Past the loop, wait for the background idle-flush timer to fold
    // everything the loop queued in one pass. Poll the ledger's own
    // "nothing left superseded" signal (`docstore.waitForRedoFold`, the
    // same deadline+yield pattern "lite ride-along idle-flush timer
    // alone makes N ride-alongs durable with exactly 1 sync" uses for
    // its own background commit) rather than a fixed sleep: under heavy
    // concurrent load on this box, a fixed window flakes on whether the
    // fold actually ran before the assertion below reads the numbers.
    try docstore.waitForRedoFold(&docs);
    try std.testing.expect((try docs.reclamationStatus()).reused_pages > 0);
    var out: [137]u8 = undefined;
    try source.readInto(12345, &out);
    try std.testing.expectEqualSlices(u8, payload[12345..][0..out.len], &out);
    docs.close();
    docs_open = false;
    // A new owner must keep a previous owner's still-locked lease alive.
    var reopened = try docstore.Store.openWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .page_reuse = true } });
    defer reopened.close();
    reopened.maintenance_start_suppressed = true;
    try reopened.maintainOnce(false);
    try source.readInto(19999, &out);
    try std.testing.expectEqualSlices(u8, payload[19999..][0..out.len], &out);
    // The source has its own runtime and native descriptor after owner close.
    source.close();
    source = .{ .contiguous = "" };
    try reopened.maintainOnce(false);
    var cursor = try reopened.file.metadataCatalogCursor(reopened.file.activeCheckpoint(), native.NativeFile.artifact_lease_key_prefix);
    defer cursor.deinit();
    try std.testing.expect((try cursor.next()) == null);
    try std.testing.expect((try reopened.checkWithCancel(null)).valid);
}

// Regression (perf/lwa-lease-fold): deterministic, no maintenance loop, no
// budget -- an explicit `checkpointRedoLog` fold, called directly, used to
// retire the leased chain's own pages out from under the still-open lease
// whenever the lease's own catalog record (an alias pointing at the exact
// same `external_value_root_page`, never a new chain) and the original
// key's own supersession landed in the same fold window: `checkpointRedoLog`
// retained the chain once (via the generic staged-page sweep or the
// surviving alias's own write) and then *also* queued it for retirement,
// releasing the alias's only hold on it. Draining that bogus retirement
// (a second `checkpointRedoLog`/`reclaimPages` call, or ordinary maintenance)
// then genuinely reused the page, corrupting the lease's own bytes.
test "lite fold with an open lease never corrupts the leased bytes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "lease-fold-corruption.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .page_reuse = true } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var store = Store.init(a, &docs);
    const storage = store.storage();
    const payload = try a.alloc(u8, 256 * 1024);
    defer a.free(payload);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i);
    try storage.writeFileAbsolute("/leased", payload);
    var source = try storage.openLeasedImmutableSource(a, "/leased");
    defer source.close();
    // The lease's own catalog record and the original key's own delete
    // both land in the same, still-unfolded redo window.
    try storage.deleteFileAbsolute("/leased");
    // Force the fold the lease is supposed to survive, directly -- no
    // maintenance loop, no budget, no reliance on background timing.
    try docs.checkpointRedoLog();
    var out: [4096]u8 = undefined;
    try source.readInto(0, &out);
    try std.testing.expectEqualSlices(u8, payload[0..out.len], &out);
    try source.readInto(payload.len - out.len, &out);
    try std.testing.expectEqualSlices(u8, payload[payload.len - out.len ..], &out);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
    // A second fold (nothing new superseded this time) must not disturb
    // the still-live lease either, and page reuse driven by unrelated
    // churn afterward must not land on the lease's own pages.
    try docs.checkpointRedoLog();
    for (0..8) |_| {
        try storage.writeFileAbsolute("/other", payload);
        try storage.deleteFileAbsolute("/other");
    }
    try docs.checkpointRedoLog();
    _ = try docs.file.reclaimPages(8192);
    try source.readInto(0, &out);
    try std.testing.expectEqualSlices(u8, payload[0..out.len], &out);
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

test "lite artifact leases close without reentering writer admission" {
    const Admission = struct {
        calls: usize = 0,
        fn enter(ptr: *anyopaque, _: docstore.PublicationScope) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.FileBusy;
        }
        fn leave(_: *anyopaque) void {}
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "source-close-no-admission.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var adapter = Store.init(a, &docs);
    try adapter.storage().writeFileAbsolute("/segment", "immutable");
    var source = try docs.openArtifactSource("/segment");
    defer source.close();
    var admission: Admission = .{};
    docs.setWriterAdmission(.{ .ptr = &admission, .enter = Admission.enter, .leave = Admission.leave });
    source.close();
    docs.setWriterAdmission(null);
    try std.testing.expectEqual(@as(usize, 0), admission.calls);
    try docs.maintainOnce(false);
    var cursor = try docs.file.metadataCatalogCursor(docs.file.activeCheckpoint(), native.NativeFile.artifact_lease_key_prefix);
    defer cursor.deinit();
    try std.testing.expect((try cursor.next()) == null);
}

test "lite artifact leases share immutable inputs across serving owners without publication" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "shared-source.aflite");
    defer a.free(path);
    var first = try docstore.Store.createWithOptions(a, path, .{ .externally_locked = true, .no_sync = true, .io = std.testing.io });
    var first_open = true;
    defer if (first_open) first.close();
    first.maintenance_start_suppressed = true;
    var adapter = Store.init(a, &first);
    const payload: [32768]u8 = @splat('a');
    try adapter.storage().writeFileAbsolute("/segment", &payload);
    var one = try first.openArtifactSource("/segment");
    defer one.close();
    var second = try docstore.Store.openWithOptions(a, path, .{ .externally_locked = true, .no_sync = true, .io = std.testing.io });
    defer second.close();
    second.maintenance_start_suppressed = true;
    const before = second.file.header;
    var two = try second.openArtifactSource("/segment");
    defer two.close();
    try std.testing.expectEqual(one.ranges.ptr, two.ranges.ptr);
    try std.testing.expectEqualDeep(before, second.file.header);
    one.enableIdleExpiry();
    first.close();
    first_open = false;
    var out: [64]u8 = undefined;
    try two.readInto(123, &out);
    try std.testing.expectEqualSlices(u8, payload[123..][0..out.len], &out);
    // Reusing the pathname with different content must create a new source.
    var second_adapter = Store.init(a, &second);
    const changed: [32768]u8 = @splat('b');
    try second_adapter.storage().writeFileAbsolute("/segment", &changed);
    var three = try second.openArtifactSource("/segment");
    defer three.close();
    try std.testing.expect(one.ranges.ptr != three.ranges.ptr);
    try three.readInto(123, &out);
    try std.testing.expectEqualSlices(u8, changed[123..][0..out.len], &out);
    try two.readInto(123, &out);
    try std.testing.expectEqualSlices(u8, payload[123..][0..out.len], &out);
}

test "lite artifact leases transfer retired inode accounting between readers" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "source-account.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .page_reuse = true } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var store = Store.init(a, &docs);
    const storage = store.storage();
    const payload = try a.alloc(u8, 256 * 1024);
    defer a.free(payload);
    @memset(payload, 7);
    try storage.writeFileAbsolute("/leased", payload);
    var one = try storage.openLeasedImmutableSource(a, "/leased");
    defer one.close();
    var two = try storage.openLeasedImmutableSource(a, "/leased");
    defer two.close();
    var ordinary = try docs.beginRead();
    var ordinary_open = true;
    defer if (ordinary_open) ordinary.abort();
    const before = (try docs.file.file.stat(docs.file.runtime())).size;
    _ = try docs.vacuum();
    try std.testing.expectEqual(before, (try docs.reclamationStatus()).retired_file_bytes);
    ordinary.abort();
    ordinary_open = false;
    try std.testing.expectEqual(before, (try docs.reclamationStatus()).retired_file_bytes);
    one.close();
    one = .{ .contiguous = "" };
    try std.testing.expectEqual(before, (try docs.reclamationStatus()).retired_file_bytes);
    var out: [10]u8 = undefined;
    try two.readInto(200000, &out);
    try std.testing.expectEqualSlices(u8, payload[0..10], &out);
    two.close();
    two = .{ .contiguous = "" };
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).retired_file_bytes);
    var cursor = try docs.file.metadataCatalogCursor(docs.file.activeCheckpoint(), native.NativeFile.artifact_lease_key_prefix);
    defer cursor.deinit();
    // Temporary references were not copied into the new inode.
    try std.testing.expect((try cursor.next()) == null);
}

test "lite artifact leases bounded range scope reduces source identity reads" {
    const a = std.testing.allocator;
    const segment = @import("../../segment.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "scope-reads.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .page_reuse = true } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var store = Store.init(a, &docs);
    const storage = store.storage();
    var writer = segment.SegmentWriter.init(a);
    defer writer.deinit();
    const count = 4096;
    for (0..count) |doc| {
        var id: [32]u8 = undefined;
        try writer.addStoredDoc(try std.fmt.bufPrint(&id, "article-{d:0>6}", .{doc}), "body");
    }
    const bytes = try writer.build();
    defer a.free(bytes);
    try storage.writeFileAbsolute("/segment", bytes);
    var source = try storage.openLeasedImmutableSource(a, "/segment");
    var source_open = true;
    defer if (source_open) source.close();
    var reader = try segment.RangeSegmentReader.init(a, source, .{});
    source_open = false;
    defer reader.deinit();
    // Native artifact and integrity caches may already eliminate physical
    // reads. Measure calls to that source separately from actual disk reads.
    const Counting = struct {
        original: segment.SegmentSource,
        calls: usize = 0,
        fn read(ptr: *anyopaque, offset: u64, out_bytes: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try self.original.readInto(offset, out_bytes);
        }
        fn close(_: *anyopaque) void {}
    };
    var counting = Counting{ .original = reader.source };
    reader.source = .{ .ranges = .{ .ptr = &counting, .length = counting.original.len(), .read_into = Counting.read, .close = Counting.close } };
    defer reader.source = counting.original;
    const registry = docs.artifact_registry.?;
    const native_before = registry.testPageReads();
    for (0..count) |doc| {
        const id = (try reader.storedDocIdOwned(a, @intCast(doc), 32)).?;
        a.free(id);
    }
    const baseline = counting.calls;
    const native_uncached = registry.testPageReads() - native_before;
    counting.calls = 0;
    var scope = try segment.RangeSegmentReader.ReadScope.init(a, &reader, 256 * 1024);
    defer scope.deinit();
    const native_scoped_before = registry.testPageReads();
    for (0..count) |doc| {
        const id = (try scope.storedDocIdOwned(a, @intCast(doc), 32)).?;
        defer a.free(id);
        var expected: [32]u8 = undefined;
        try std.testing.expectEqualStrings(try std.fmt.bufPrint(&expected, "article-{d:0>6}", .{doc}), id);
    }
    const cached = counting.calls;
    const native_cached = registry.testPageReads() - native_scoped_before;
    try std.testing.expect(baseline >= count);
    try std.testing.expect(cached < baseline / 16);
    try std.testing.expect(scope.cache.retainedBytes() <= 256 * 1024);
    std.debug.print("LITE_RANGE_SCOPE documents={d} uncached_provider_calls={d} cached_provider_calls={d} uncached_native_page_reads={d} cached_native_page_reads={d} cache_bytes={d}\n", .{ count, baseline, cached, native_uncached, native_cached, scope.cache.retainedBytes() });
}

test "lite artifact leases orphan service advances past live markers with bounded work" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "orphan-sweep.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false, .page_reuse = true } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var markers: [65]std.Io.File = undefined;
    var marker_count: usize = 0;
    defer for (markers[0..marker_count]) |file| file.close(std.testing.io);
    const prefix = native.NativeFile.artifact_lease_key_prefix;
    for (0..66) |i| {
        var identity: [32]u8 = undefined;
        _ = try std.fmt.bufPrint(&identity, "{x:0>32}", .{i});
        const key = try std.mem.concat(a, u8, &.{ prefix, &identity });
        defer a.free(key);
        try docs.file.putCatalogBatch(&.{.{ .key = key, .value = "lease fixture" }});
        if (i < markers.len) {
            const name = try std.mem.concat(a, u8, &.{ ".aflite-lease-", &identity });
            defer a.free(name);
            const marker_path = try std.fs.path.join(a, &.{ std.fs.path.dirname(path).?, name });
            defer a.free(marker_path);
            markers[marker_count] = try std.Io.Dir.cwd().createFile(std.testing.io, marker_path, .{ .read = true, .exclusive = true, .lock = .exclusive, .lock_nonblocking = true });
            marker_count += 1;
        }
    }
    const artifact = @import("artifact_source.zig");
    var sweep = artifact.SweepCursor{};
    try std.testing.expectEqual(@as(usize, 0), try artifact.cleanupOrphans(&docs.file, &sweep));
    try std.testing.expect(sweep.valid);
    try std.testing.expectEqual(@as(usize, 1), try artifact.cleanupOrphans(&docs.file, &sweep));
    try std.testing.expect(!sweep.valid);
    for (markers[0..marker_count]) |file| file.close(std.testing.io);
    marker_count = 0;
    try std.testing.expectEqual(@as(usize, 64), try artifact.cleanupOrphans(&docs.file, &sweep));
    try std.testing.expectEqual(@as(usize, 1), try artifact.cleanupOrphans(&docs.file, &sweep));
    try std.testing.expect((try docs.checkWithCancel(null)).valid);
}

test "lite lsm artifact sources reuse navigation without checkpoint pins and survive vacuum" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "lsm-source-leases.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var indexes = Store.init(a, &docs);
    const storage = indexes.storage();
    var backend = @import("../lsm_backend.zig").Backend.init(a, .{ .storage = storage });
    defer backend.close();
    try storage.writeFileAbsolute("/runs/one", "immutable run payload");
    const before = docs.file.activeCheckpoint().commit_sequence;
    for (0..128) |i| {
        const bytes = try backend.readRunRangeAlloc(a, "/runs/one", 0, 9);
        defer a.free(bytes);
        try std.testing.expectEqualStrings("immutable", bytes);
        if (i > 0) try std.testing.expectEqual(before + 1, docs.file.activeCheckpoint().commit_sequence);
    }
    try std.testing.expectEqual(@as(usize, 1), backend.run_sources.items.len);
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).retained_readers);
    const old_use = backend.retainCachedRunSource("/runs/one").?;
    var old_use_open = true;
    defer if (old_use_open) old_use.release();
    try storage.writeFileAbsolute("/runs/one", "replacement run");
    _ = try docs.vacuum();
    const old = try backend.readRunRangeAlloc(a, "/runs/one", 0, 9);
    defer a.free(old);
    try std.testing.expectEqualStrings("immutable", old);
    old_use.release();
    old_use_open = false;
    const reopened = try backend.readRunRangeAlloc(a, "/runs/one", 0, 11);
    defer a.free(reopened);
    try std.testing.expectEqualStrings("replacement", reopened);
    var pinned: [24]?*@import("../lsm_backend/source_lease.zig").Lease = @splat(null);
    defer for (&pinned) |*lease| if (lease.*) |owned| {
        owned.release();
    };
    for (0..24) |i| {
        var buf: [64]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "/runs/{d}", .{i});
        try storage.writeFileAbsolute(key, "run");
        const bytes = try backend.readRunRangeAlloc(a, key, 0, 3);
        a.free(bytes);
        pinned[i] = backend.retainCachedRunSource(key).?;
    }
    const sequence = docs.file.activeCheckpoint().commit_sequence;
    for (0..4) |_| for (0..24) |i| {
        var buf: [64]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "/runs/{d}", .{i});
        const bytes = try backend.readRunRangeAlloc(a, key, 0, 3);
        a.free(bytes);
    };
    try std.testing.expectEqual(sequence, docs.file.activeCheckpoint().commit_sequence);
    for (&pinned) |*lease| {
        lease.*.?.release();
        lease.* = null;
    }
    backend.trimRunSources();
    try std.testing.expect(backend.run_sources.items.len <= 16);
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).retired_file_bytes);
}

test "lite lsm merge cursor retains active run sources and trims idle leases on close" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "lsm-cursor-leases.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var indexes = Store.init(a, &docs);
    const Backend = @import("../lsm_backend.zig").Backend;
    const options = @import("../lsm_backend.zig").Options{ .storage = indexes.storage(), .flush_threshold = 1, .compact_threshold_runs = 100, .l0_overlap_compact_threshold_runs = 100, .l0_hard_limit_runs = 100, .table_block_compression = .none };
    {
        var backend = try Backend.open(a, "/cursor-runs", options);
        defer backend.close();
        var runtime = try backend.runtimeStore(a, .{ .name = "docs" });
        defer runtime.deinit();
        for (0..24) |i| {
            var first: [32]u8 = undefined;
            var last: [32]u8 = undefined;
            var txn = try runtime.beginWrite();
            errdefer txn.abort();
            try txn.put(try std.fmt.bufPrint(&first, "a{d:0>2}", .{i}), "first");
            try txn.put(try std.fmt.bufPrint(&last, "z{d:0>2}", .{i}), "last");
            try txn.commit();
        }
    }
    var backend = try Backend.open(a, "/cursor-runs", options);
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{ .name = "docs" });
    defer runtime.deinit();
    var read = try runtime.beginRead();
    defer read.abort();
    var cursor = try read.openCursor();
    var cursor_open = true;
    defer if (cursor_open) cursor.close();
    _ = (try cursor.first()).?;
    try std.testing.expect(backend.run_sources.items.len > 16);
    var count: usize = 1;
    while (try cursor.next()) |_| count += 1;
    try std.testing.expectEqual(@as(usize, 48), count);
    cursor.close();
    cursor_open = false;
    try std.testing.expect(backend.run_sources.items.len <= 16);
    try std.testing.expectEqualStrings("first", try read.get("a00"));
}

test "lite lsm idle run source releases retired inode during vacuum" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "review-idle.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var indexes = Store.init(a, &docs);
    const storage = indexes.storage();
    var backend = @import("../lsm_backend.zig").Backend.init(a, .{ .storage = storage });
    defer backend.close();
    try storage.writeFileAbsolute("/runs/idle", "unchanged immutable run");
    const bytes = try backend.readRunRangeAlloc(a, "/runs/idle", 0, 9);
    a.free(bytes);
    _ = try docs.vacuum();
    const status = try docs.reclamationStatus();
    try std.testing.expectEqual(@as(u64, 0), status.retained_readers);
    try std.testing.expectEqual(@as(usize, 1), backend.run_sources.items.len);
    try std.testing.expectEqual(@as(u64, 0), status.retired_file_bytes);
    try std.testing.expectEqual(@as(u64, 0), docs.artifact_registry.?.testPageReads());
    const reopened = try backend.readRunRangeAlloc(a, "/runs/idle", 0, 9);
    defer a.free(reopened);
    try std.testing.expectEqualStrings("unchanged", reopened);
    try std.testing.expectEqual(@as(usize, 1), backend.run_sources.items.len);
}

test "lite lsm concurrent cold reads share one source open" {
    const Hook = struct {
        fn read(backend: *@import("../lsm_backend.zig").Backend) anyerror!void {
            const bytes = try backend.readRunRangeAlloc(std.testing.allocator, "/runs/cold", 0, 9);
            defer std.testing.allocator.free(bytes);
            try std.testing.expectEqualStrings("immutable", bytes);
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "lsm-cold-flight.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    docs.maintenance_start_suppressed = true;
    var indexes = Store.init(a, &docs);
    try indexes.storage().writeFileAbsolute("/runs/cold", "immutable run");
    const before = docs.file.activeCheckpoint().commit_sequence;
    var backend = @import("../lsm_backend.zig").Backend.init(a, .{ .storage = indexes.storage() });
    defer backend.close();
    var readers: [16]std.Io.Future(anyerror!void) = undefined;
    var started: usize = 0;
    lockStore(&docs);
    var locked = true;
    defer {
        if (locked) docs.mutex.unlock();
        for (readers[0..started]) |*reader| reader.await(std.testing.io) catch {};
    }
    for (&readers) |*reader| {
        reader.* = try std.testing.io.concurrent(Hook.read, .{&backend});
        started += 1;
    }
    const deadline = std.Io.Clock.awake.now(std.testing.io).addDuration(.fromSeconds(5));
    while (true) {
        platform_sync.lockYielding(&backend.run_source_mutex);
        const joined = backend.run_source_opens.items.len == 1 and backend.run_source_opens.items[0].refs == readers.len;
        backend.run_source_mutex.unlock();
        if (joined) break;
        if (std.Io.Clock.awake.now(std.testing.io).nanoseconds > deadline.nanoseconds) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    docs.mutex.unlock();
    locked = false;
    for (&readers) |*reader| try reader.await(std.testing.io);
    try std.testing.expectEqual(before + 1, docs.file.activeCheckpoint().commit_sequence);
    try std.testing.expectEqual(@as(usize, 1), backend.run_sources.items.len);
    try std.testing.expectEqual(@as(usize, 0), backend.run_source_opens.items.len);
}

test "lite atomic publication returns owned immutable source without requiring mapping" {
    if (!supports_native_artifact_leases) return error.SkipZigTest;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "published-source.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    var docs_open = true;
    defer if (docs_open) docs.close();
    var store = Store.init(a, &docs);
    var storage = store.storage();
    var source_only_storage = storage.vtable.*;
    source_only_storage.map_immutable_artifact = null;
    storage.vtable = &source_only_storage;
    var writer = try storage.beginAtomicWrite(a, "/published");
    var active = true;
    defer if (active) writer.abort();
    try writer.appendSlice("original");
    try std.testing.expect(writer.vtable.finish_source != null);
    var source_only_writer = writer.vtable.*;
    source_only_writer.finish_mapped = null;
    writer.vtable = &source_only_writer;
    active = false;
    var source = try writer.finishSource();
    defer source.close();
    try storage.writeFileAbsolute("/published", "replacement");
    docs.close();
    docs_open = false;
    var bytes: [8]u8 = undefined;
    try source.readInto(0, &bytes);
    try std.testing.expectEqualStrings("original", &bytes);
}

test "lite mapped artifacts and spilled writers obey process descriptor pressure" {
    if (!supports_mapped_artifacts) return error.SkipZigTest;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "descriptor-pressure.aflite");
    defer a.free(path);
    var docs = try docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var store = Store.init(a, &docs);
    const storage = store.storage();
    try storage.writeFileAbsolute("/mapped", "pinned bytes");
    var native_storage = try storage_io.NativeStorage.init(a, .threaded);
    defer native_storage.deinit();
    var pool = storage_io.NativeStoragePool.init(a);
    defer pool.deinit();
    const stats = pool.snapshotStats();
    var occupying = try native_storage.acquireFdPermits(stats.fd_admission_capacity - stats.fd_persistent_reserve - stats.fd_mapping_reserve);
    defer occupying.release();
    try std.testing.expectError(error.StorageDescriptorPressure, storage.mapImmutableArtifact(a, "/mapped"));
    var writer = try storage.beginAtomicWrite(a, "/spilled");
    const bytes: [65 * 1024]u8 = @splat('x');
    try std.testing.expectError(error.StorageDescriptorPressure, writer.appendSlice(&bytes));
    writer.abort();
    occupying.release();
    var mapped = try storage.mapImmutableArtifact(a, "/mapped");
    defer mapped.deinit();
    try std.testing.expectEqualStrings("pinned bytes", mapped.bytes);
    // Only the mapping's byte lease survives materialization, not its FD permit.
    try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_admitted_descriptors);
}
