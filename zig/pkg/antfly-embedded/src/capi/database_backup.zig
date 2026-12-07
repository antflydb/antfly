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

//! Database-scoped, backend-independent .afb primary images. Derived index
//! files are rebuilt in the unpublished destination, never copied as paths.
//! Capturing all owners together retains local UNIQUE/FK generations and
//! claims without pretending that a single-table transfer owns its parents.
const h = @import("handles.zig");
const std = h.std;
const tables = @import("tables.zig");
const portable = @import("../storage/portable_backup.zig");
const store_mod = @import("../storage/docstore.zig");
const lite_restore = @import("../storage/lite/portable_restore.zig");
const magic = "ANTFLYDBAFB\x00\x01";
const max_tables = 4096;
const catalog_key = @import("../storage/lite/embedded_catalog.zig").key;

fn imageKey(key: []const u8) bool {
    // Keep the engine's portable primary boundary. Source index checkpoints,
    // inventory certificates, producer leases, and applied watermarks describe
    // the old backend and must be rebuilt against the destination's replay cut.
    return portable.isPortableStoreKey(key) or
        std.mem.startsWith(u8, key, "\x00\x00__metadata__:relational_integrity") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:relational_check_progress") or
        std.mem.startsWith(u8, key, "\x00\x00__metadata__:relational_index_progress:") or
        std.mem.startsWith(u8, key, "\x00\x00__metadata__:document_revision_v2:") or
        std.mem.startsWith(u8, key, "\x00\x00__columnar__:");
}

pub fn exportDatabase(handle: *h.Handle, out: *std.ArrayList(u8)) !void {
    return exportTables(handle, out, null);
}

pub fn exportTables(handle: *h.Handle, out: *std.ArrayList(u8), selected: ?[]const []const u8) !void {
    var output = std.Io.Writer.Allocating.fromArrayList(handle.alloc, out);
    defer out.* = output.toArrayList();
    try exportTablesToWriter(handle, &output.writer, selected);
}

fn exportTablesToWriter(handle: *h.Handle, sink: *std.Io.Writer, selected: ?[]const []const u8) !void {
    try tables.requireDatabase(handle);
    try tables.loadCatalog(handle);
    var requested: std.StringHashMapUnmanaged(void) = .empty;
    defer requested.deinit(handle.alloc);
    if (selected) |names| {
        for (names) |name| {
            if (std.mem.eql(u8, name, "default")) continue;
            if ((try requested.getOrPut(handle.alloc, name)).found_existing) return error.InvalidArgument;
            _ = try tables.get(handle, name);
        }
    } else try tables.load(handle);
    const count = if (selected != null) requested.count() + 1 else handle.embedded_tables.count() + 1;
    if (count > max_tables) return error.SqlProgramLimitExceeded;
    const owners = try handle.alloc.alloc(*h.db_mod.DB, count);
    defer handle.alloc.free(owners);
    const names = try handle.alloc.alloc([]const u8, count);
    defer handle.alloc.free(names);
    owners[0] = &handle.db;
    names[0] = "default";
    var iterator = handle.embedded_tables.valueIterator();
    var used: usize = 1;
    while (iterator.next()) |entry| {
        const table = entry.*;
        if (selected != null and !requested.contains(table.name)) continue;
        owners[used] = &table.db;
        names[used] = table.name;
        used += 1;
    }
    // Portable exports include serving catalogs, never an unpublished shadow.
    // Finish accepted replacements before freezing the logical image.
    for (owners) |owner| if (owner.hasPendingGraphReplacements()) try owner.runUntilIdle();
    // Reserve all native capture leases before exporting any table. API
    // serialization excludes embedded commits; these leases also exclude
    // background mutations. Native intents are excluded from the image.
    const fences = try handle.alloc.alloc(h.db_mod.DB.StatementReadFence, count);
    defer handle.alloc.free(fences);
    var held: usize = 0;
    defer for (fences[0..held]) |*fence| fence.release();
    const io = handle.db.backend_runtime.io() orelse return error.SqlStatementReadUnavailable;
    const deadline = std.Io.Clock.awake.now(io).addDuration(.fromSeconds(5));
    while (held < count) {
        if (try owners[held].tryEmbeddedBackupReadFence()) |fence| {
            fences[held] = fence;
            held += 1;
        } else {
            for (fences[0..held]) |*fence| fence.release();
            held = 0;
            if (std.Io.Clock.awake.now(io).nanoseconds >= deadline.nanoseconds) return error.SqlStatementReadUnavailable;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
    }
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var buffer: [8192]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var hashing = sink.hashed(&hash, &buffer);
    const out = &hashing.writer;
    try out.writeAll(magic);
    try out.writeInt(u32, @intCast(count), .little);
    try out.writeInt(u64, handle.embedded_next_table_id, .little);
    for (owners, names) |db, name| {
        const jobs = try db.graphReplacementStatusAlloc(handle.alloc);
        defer jobs.deinit();
        var policy = try db.local_execution.row_policy_gate.enterRaw();
        defer policy.release();
        try out.writeInt(u32, @intCast(name.len), .little);
        try out.writeAll(name);
        try out.writeInt(u64, db.core.identity_namespace.table_id, .little);
        try out.writeInt(u64, db.core.identity_namespace.shard_id, .little);
        try out.writeInt(u64, db.core.identity_namespace.range_id, .little);
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        var cursor = try read.openCursor();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter("");
        while (entry) |kv| : (entry = try cursor.next()) {
            if (!imageKey(kv.key)) continue;
            const keys = @import("../storage/internal_keys.zig");
            const unpublished = for (jobs.value) |job| {
                if (keys.matchesGraphEdgeIndexName(kv.key, job.name) or
                    keys.matchesGraphRetirementIndexName(kv.key, job.name) or
                    keys.matchesGraphAssetStateIndexName(kv.key, job.name) or
                    keys.matchesGraphEdgeContenderIndexName(kv.key, job.name) or
                    keys.matchesGraphGlobalEdgeContenderIndexName(kv.key, job.name)) break true;
            } else false;
            if (unpublished) continue;
            try out.writeInt(u32, @intCast(kv.key.len), .little);
            try out.writeInt(u64, @intCast(kv.value.len), .little);
            try out.writeAll(kv.key);
            try out.writeAll(kv.value);
        }
        try out.writeInt(u32, 0, .little);
    }
    try out.flush();
    try sink.writeAll(&hash.finalResult());
}

pub fn exportEncryptedFile(handle: *h.Handle, path: []const u8, keyring_path: []const u8, selected: ?[]const []const u8) !void {
    const a = handle.alloc;
    const io = handle.db.backend_runtime.io() orelse return error.SqlStatementReadUnavailable;
    var staged = try @import("../common/backup_files.zig").StagedOutput.create(a, io, path);
    defer staged.deinit(a, io);
    var buffer: [8192]u8 = undefined;
    var writer = staged.file.writer(io, &buffer);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    var archive = try @import("../storage/encrypted_backup.zig").Sealer.init(a, io, ring.provider(), "", &writer.interface);
    defer archive.deinit(a);
    var limited = @import("../storage/lite/restore_staging.zig").LimitedWriter.init(&archive.interface, lite_restore.max_afb_file_bytes);
    exportTablesToWriter(handle, &limited.interface, selected) catch |err| {
        if (limited.exceeded) return error.BackupExpansionLimitExceeded;
        return err;
    };
    try archive.finish();
    try writer.end();
    try staged.publish(io);
}

const Reader = struct {
    bytes: []const u8,
    offset: usize = 0,
    fn take(self: *Reader, length: usize) ![]const u8 {
        if (length > self.bytes.len - self.offset) return error.InvalidBackupRequest;
        const result = self.bytes[self.offset..][0..length];
        self.offset += length;
        return result;
    }
    fn int(self: *Reader, comptime T: type) !T {
        return std.mem.readInt(T, (try self.take(@sizeOf(T)))[0..@sizeOf(T)], .little);
    }
    pub fn next(self: *Reader) !?store_mod.KVPair {
        const key_len = try self.int(u32);
        if (key_len == 0) return null;
        const value_len = std.math.cast(usize, try self.int(u64)) orelse return error.InvalidBackupRequest;
        return .{ .key = try self.take(key_len), .value = try self.take(value_len) };
    }
};
const Image = struct { name: []const u8, id: u64, shard_id: u64, range_id: u64, entries: []const u8 = "" };
/// Borrows immutable entry spans from the input for the lifetime of the restore.
pub const Archive = struct {
    arena: std.heap.ArenaAllocator,
    next_id: u64,
    images: []const Image,
    pub fn deinit(self: *Archive) void {
        self.arena.deinit();
    }
    pub fn rootIdentity(self: *const Archive) h.db_mod.DocIdentityNamespace {
        const root = self.images[0];
        return .{ .table_id = root.id, .shard_id = root.shard_id, .range_id = root.range_id };
    }
};

fn validateImageHeader(previous_images: []const Image, next_id: u64, name: []const u8, id: u64, shard_id: u64, range_id: u64) !void {
    if (id == 0 or shard_id == 0 or range_id == 0 or (previous_images.len != 0 and id >= next_id) or std.mem.indexOfScalar(u8, name, 0) != null or !std.unicode.utf8ValidateSlice(name)) return error.InvalidBackupRequest;
    if (previous_images.len == 0 and !std.mem.eql(u8, name, "default")) return error.InvalidBackupRequest;
    if (previous_images.len != 0 and (id != shard_id or id != range_id)) return error.InvalidBackupRequest;
    for (previous_images) |previous| if (id == previous.id or std.mem.eql(u8, name, previous.name)) return error.InvalidBackupRequest;
}

pub fn parse(alloc: std.mem.Allocator, bytes: []const u8) !Archive {
    if (bytes.len < magic.len + 12 + 32 or !std.mem.startsWith(u8, bytes, magic)) return error.InvalidBackupRequest;
    const payload = bytes[0 .. bytes.len - 32];
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(payload, &digest, .{});
    if (!std.mem.eql(u8, &digest, bytes[bytes.len - 32 ..])) return error.InvalidBackupRequest;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    var reader = Reader{ .bytes = payload, .offset = magic.len };
    const count = try reader.int(u32);
    if (count == 0 or count > max_tables) return error.InvalidBackupRequest;
    const next_id = try reader.int(u64);
    if (next_id < 2) return error.InvalidBackupRequest;
    const images = try owned.alloc(Image, count);
    for (images, 0..) |*image, ordinal| {
        const length = try reader.int(u32);
        if (length == 0 or length > 1024) return error.InvalidBackupRequest;
        const name = try reader.take(length);
        const id = try reader.int(u64);
        const shard_id = try reader.int(u64);
        const range_id = try reader.int(u64);
        try validateImageHeader(images[0..ordinal], next_id, name, id, shard_id, range_id);
        const start = reader.offset;
        var previous: []const u8 = "";
        while (true) {
            const key_len = try reader.int(u32);
            if (key_len == 0) break;
            const value_len = std.math.cast(usize, try reader.int(u64)) orelse return error.InvalidBackupRequest;
            const key = try reader.take(key_len);
            _ = try reader.take(value_len);
            if (!imageKey(key) or std.mem.order(u8, previous, key) != .lt) return error.InvalidBackupRequest;
            previous = key;
        }
        image.* = .{ .name = name, .id = id, .shard_id = shard_id, .range_id = range_id, .entries = payload[start..reader.offset] };
    }
    if (reader.offset != reader.bytes.len) return error.InvalidBackupRequest;
    return .{ .arena = arena, .next_id = next_id, .images = images };
}

/// AFE frames authenticate before their plaintext enters the unpublished
/// destination. The AFB digest and AFE terminator must both pass before the
/// generation can be published. No archive-sized payload spans are retained.
pub const StreamArchive = struct {
    source: *@import("../storage/encrypted_backup.zig").Opener,
    authenticated: bool = false,
    input: *std.Io.Reader.Limited,
    arena: std.heap.ArenaAllocator,
    images: []Image = &.{},
    next_id: u64 = 0,
    chunk: []const u8 = "",
    remaining: u64,
    hash: std.crypto.hash.sha2.Sha256 = .init(.{}),

    pub fn init(a: std.mem.Allocator, source: *@import("../storage/encrypted_backup.zig").Opener, input: *std.Io.Reader.Limited, max_payload: u64) !StreamArchive {
        var self: StreamArchive = .{ .source = source, .input = input, .arena = .init(a), .remaining = max_payload };
        errdefer self.deinit();
        var signature: [magic.len]u8 = undefined;
        try self.readAll(&signature, true);
        if (!std.mem.eql(u8, &signature, magic)) return error.InvalidBackupRequest;
        const count = try self.int(u32);
        self.next_id = try self.int(u64);
        if (count == 0 or count > max_tables or self.next_id < 2) return error.InvalidBackupRequest;
        self.images = try self.arena.allocator().alloc(Image, count);
        try self.readImageHeader(0);
        return self;
    }

    pub fn deinit(self: *StreamArchive) void {
        self.arena.deinit();
    }

    pub fn rootIdentity(self: *const StreamArchive) h.db_mod.DocIdentityNamespace {
        const root = self.images[0];
        return .{ .table_id = root.id, .shard_id = root.shard_id, .range_id = root.range_id };
    }

    fn part(self: *StreamArchive, len: usize, hash: bool) ![]const u8 {
        if (len > self.remaining) return error.InvalidBackupRequest;
        if (self.chunk.len == 0) self.chunk = try self.source.nextFrame() orelse return error.InvalidBackupRequest;
        const n = @min(self.chunk.len, len);
        const bytes = self.chunk[0..n];
        self.chunk = self.chunk[n..];
        self.remaining -= n;
        if (hash) self.hash.update(bytes);
        return bytes;
    }

    fn readAll(self: *StreamArchive, dest: []u8, hash: bool) !void {
        var offset: usize = 0;
        while (offset < dest.len) {
            const bytes = try self.part(dest.len - offset, hash);
            @memcpy(dest[offset..][0..bytes.len], bytes);
            offset += bytes.len;
        }
    }

    fn int(self: *StreamArchive, comptime T: type) !T {
        var buf: [@sizeOf(T)]u8 = undefined;
        try self.readAll(&buf, true);
        return std.mem.readInt(T, &buf, .little);
    }

    fn readImageHeader(self: *StreamArchive, ordinal: usize) !void {
        const len = try self.int(u32);
        if (len == 0 or len > 1024) return error.InvalidBackupRequest;
        const name = try self.arena.allocator().alloc(u8, len);
        try self.readAll(name, true);
        const id = try self.int(u64);
        const shard_id = try self.int(u64);
        const range_id = try self.int(u64);
        try validateImageHeader(self.images[0..ordinal], self.next_id, name, id, shard_id, range_id);
        self.images[ordinal] = .{ .name = name, .id = id, .shard_id = shard_id, .range_id = range_id };
    }

    fn readOwned(self: *StreamArchive, a: std.mem.Allocator, len: usize) ![]u8 {
        // Grow only after a frame authenticates, even if the inner length
        // claims the entire archive and the source ends in this frame.
        if (len == 0) return a.alloc(u8, 0);
        const first = try self.part(len, true);
        if (first.len == len) return a.dupe(u8, first);
        var bytes: std.ArrayList(u8) = .empty;
        defer {
            std.crypto.secureZero(u8, bytes.items);
            bytes.deinit(a);
        }
        try bytes.appendSlice(a, first);
        while (bytes.items.len < len) try bytes.appendSlice(a, try self.part(len - bytes.items.len, true));
        return bytes.toOwnedSlice(a);
    }

    fn finish(self: *StreamArchive) !void {
        const expected = self.hash.finalResult();
        var digest: [32]u8 = undefined;
        try self.readAll(&digest, false);
        if (!std.mem.eql(u8, &expected, &digest) or self.chunk.len != 0 or try self.source.nextFrame() != null)
            return error.InvalidBackupRequest;
        var extra: [1]u8 = undefined;
        if (self.input.remaining != .nothing or try self.input.unlimited.readSliceShort(&extra) != 0) return error.SourceFileChanged;
        self.authenticated = true;
    }
};

const StreamEntries = struct {
    source: *StreamArchive,
    alloc: std.mem.Allocator,
    batch: std.ArrayList(store_mod.KVPair) = .empty,
    previous_key: []u8 = &.{},

    fn discard(self: *StreamEntries, bytes: []const u8) void {
        std.crypto.secureZero(u8, @constCast(bytes));
        self.alloc.free(bytes);
    }

    fn deinit(self: *StreamEntries) void {
        self.releaseBatch();
        self.discard(self.previous_key);
        self.batch.deinit(self.alloc);
    }

    pub fn releaseBatch(self: *StreamEntries) void {
        // Keep the final key to validate ordering across write batches.
        for (self.batch.items, 0..) |kv, i| {
            self.discard(kv.value);
            if (i + 1 < self.batch.items.len) self.discard(kv.key) else {
                self.discard(self.previous_key);
                self.previous_key = @constCast(kv.key);
            }
        }
        self.batch.clearRetainingCapacity();
    }

    pub fn next(self: *StreamEntries) !?store_mod.KVPair {
        const k = try self.source.int(u32);
        if (k == 0) return null;
        const v = std.math.cast(usize, try self.source.int(u64)) orelse return error.InvalidBackupRequest;
        const key = try self.source.readOwned(self.alloc, k);
        errdefer self.discard(key);
        const previous = if (self.batch.getLastOrNull()) |kv| kv.key else self.previous_key;
        if (!imageKey(key) or std.mem.order(u8, previous, key) != .lt) return error.InvalidBackupRequest;
        const value = try self.source.readOwned(self.alloc, v);
        errdefer self.discard(value);
        const entry: store_mod.KVPair = .{ .key = key, .value = value };
        try self.batch.append(self.alloc, entry);
        return entry;
    }
};

pub fn validate(alloc: std.mem.Allocator, bytes: []const u8) !void {
    var archive = try parse(alloc, bytes);
    defer archive.deinit();
}

const DirectoryKeys = @import("directory_keys.zig").Mount;

fn configureDormant(opts: *h.db_mod.OpenOptions) void {
    opts.start_index_workers = false;
    opts.start_optional_runtimes = false;
    opts.start_optional_runtime_workers = false;
    opts.start_independent_maintenance = false;
    opts.start_resolver_workers = false;
    opts.defer_derived_replay_on_open = true;
    opts.defer_index_backfill_on_open = true;
}

const ImageAction = enum { stage, activate, stage_and_activate };

fn applyImage(db: *h.db_mod.DB, alloc: std.mem.Allocator, image: Image, comptime action: ImageAction, reader: anytype) !void {
    const identity: h.db_mod.DocIdentityNamespace = .{ .table_id = image.id, .shard_id = image.shard_id, .range_id = image.range_id };
    switch (action) {
        .stage => return db.stageEmbeddedImageIntoUnpublishedEmpty(alloc, reader, identity),
        .activate => try db.activateStagedEmbeddedImage(identity),
        .stage_and_activate => try db.importEmbeddedImageIntoUnpublishedEmpty(alloc, reader, identity),
    }
    try lite_restore.finalizeRestoredLiteDb(alloc, db);
}

fn populateImage(alloc: std.mem.Allocator, root: *h.db_mod.DB, backend: ?*h.lite_backend.Handle, path: []const u8, ordinal: usize, image: Image, comptime action: ImageAction, reader: anytype, directory_keys: ?*DirectoryKeys) !void {
    if (ordinal == 0) return applyImage(root, alloc, image, action, reader);
    const namespace = try @import("../storage/lite/embedded_catalog.zig").namespaceAlloc(alloc, image.id);
    defer alloc.free(namespace);
    const child_path = if (backend != null) try alloc.dupe(u8, path) else try std.fs.path.join(alloc, &.{ path, namespace });
    defer alloc.free(child_path);
    var opts = h.db_mod.OpenOptions{ .identity_namespace = .{ .table_id = image.id, .shard_id = image.shard_id, .range_id = image.range_id }, .backend_runtime = root.backend_runtime };
    var owner: [64]u8 = undefined;
    if (directory_keys) |keys| opts.primary_backend.lsm.directory_key = keys.table(image.id, &owner);
    if (backend) |selected| try selected.configureDbOpenOptionsForNamespace(&opts, namespace);
    if (action == .stage) configureDormant(&opts);
    var db = try h.db_mod.DB.open(alloc, child_path, opts);
    defer db.close();
    try applyImage(&db, alloc, image, action, reader);
    if (action == .stage) try db.closeFallible();
}

fn stageFreshLiteImage(alloc: std.mem.Allocator, backend: *h.lite_backend.Handle, ordinal: usize, image: Image, reader: *StreamEntries) !void {
    var opts: h.db_mod.OpenOptions = .{};
    if (ordinal == 0) {
        try backend.configureDbOpenOptions(&opts);
    } else {
        const namespace = try @import("../storage/lite/embedded_catalog.zig").namespaceAlloc(alloc, image.id);
        defer alloc.free(namespace);
        try backend.configureDbOpenOptionsForNamespace(&opts, namespace);
    }
    // Passing the pointer borrows the physical store. Its generation key and
    // namespace prefix stay with the exclusive staging backend.
    var store = try store_mod.DocStore.openRuntime(alloc, opts.primary_runtime_store orelse return error.UnsupportedOperation);
    defer store.close();
    try h.db_mod.DB.stageFreshEmbeddedStore(alloc, &store, reader, .{ .table_id = image.id, .shard_id = image.shard_id, .range_id = image.range_id });
}

/// Stage into an exclusively created Lite backend or an unpublished directory
/// generation. Only the authenticated archive can advance to activation.
pub fn stageStream(archive: *StreamArchive, alloc: std.mem.Allocator, backend: ?*h.lite_backend.Handle, path: []const u8, root_options: h.db_mod.OpenOptions, directory_keys: ?*DirectoryKeys) !void {
    if (backend != null and directory_keys != null) return error.InvalidArgument;
    var directory_root: ?h.db_mod.DB = null;
    defer if (directory_root) |*root| root.close();
    if (backend == null) {
        var opts = root_options;
        configureDormant(&opts);
        directory_root = try h.db_mod.DB.open(alloc, path, opts);
    }
    for (0..archive.images.len) |ordinal| {
        if (ordinal != 0) try archive.readImageHeader(ordinal);
        var reader: StreamEntries = .{ .source = archive, .alloc = alloc };
        defer reader.deinit();
        const image = archive.images[ordinal];
        if (backend) |lite| {
            try stageFreshLiteImage(alloc, lite, ordinal, image, &reader);
        } else {
            try populateImage(alloc, &directory_root.?, null, path, ordinal, image, .stage, &reader, directory_keys);
        }
    }
    try archive.finish();
    if (directory_root) |*root| try root.closeFallible();
}

/// Populates all namespaces before the caller publishes the enclosing file or
/// directory generation. The supplied root and backend remain caller-owned.
pub fn populate(alloc: std.mem.Allocator, root: *h.db_mod.DB, backend: ?*h.lite_backend.Handle, path: []const u8, archive: anytype, directory_keys: ?*DirectoryKeys) !void {
    if (@TypeOf(archive) == *StreamArchive and !archive.authenticated) return error.InvalidBackupRequest;
    for (archive.images, 0..) |image, ordinal| {
        if (@TypeOf(archive) == *StreamArchive) {
            try populateImage(alloc, root, backend, path, ordinal, image, .activate, {}, directory_keys);
        } else {
            var reader: Reader = .{ .bytes = image.entries };
            try populateImage(alloc, root, backend, path, ordinal, image, .stage_and_activate, &reader, directory_keys);
        }
    }
    // Reconstruct only live catalog entries; dropped physical namespaces and
    // transaction receipts are deliberately outside the portable image.
    const records = try alloc.alloc(struct { name: []const u8, id: u64 }, archive.images.len - 1);
    defer alloc.free(records);
    for (records, archive.images[1..]) |*record, image| record.* = .{ .name = image.name, .id = image.id };
    const catalog = try std.json.Stringify.valueAlloc(alloc, .{ .next_id = archive.next_id, .tables = records }, .{});
    defer alloc.free(catalog);
    var write = try root.core.store.beginWriteTxn();
    errdefer write.abort();
    try write.put(catalog_key, catalog);
    try write.commit();
    try root.sync(true);
}

pub fn importLite(handle: *h.Handle, archive: anytype) !void {
    const Populate = struct {
        fn stage(backup: *StreamArchive, alloc: std.mem.Allocator, backend: *h.lite_backend.Handle, path: []const u8, opts: h.db_mod.OpenOptions) !void {
            try stageStream(backup, alloc, backend, path, opts, null);
        }

        fn run(backup: @TypeOf(archive), alloc: std.mem.Allocator, prepared: *lite_restore.LiteDb) !void {
            try populate(alloc, &prepared.db, &prepared.backend, prepared.db.core.path, backup, null);
        }
    };
    const backend = if (handle.owned_lite_backend) |*selected| selected else return error.InvalidArgument;
    try lite_restore.importStagedIntoLiteDb(handle.alloc, &handle.db, backend, archive.rootIdentity(), archive, if (@TypeOf(archive) == *StreamArchive) Populate.stage else null, Populate.run);
    handle.embedded_catalog_loaded = false;
}

/// File-backed archive spans avoid an archive-sized allocation during restore.
/// The import heap holds the catalog and one bounded primary write batch.
pub const MappedBackup = struct {
    file: std.Io.File,
    bytes: []align(std.heap.page_size_min) u8,
    pub fn open(io: std.Io, path: []const u8) !MappedBackup {
        const file = try std.Io.Dir.cwd().openFile(io, path, .{ .lock = .shared });
        errdefer file.close(io);
        const stat = try file.stat(io);
        if (stat.size == 0 or stat.size > lite_restore.max_afb_file_bytes) return error.InvalidBackupRequest;
        const length = std.math.cast(usize, stat.size) orelse return error.InvalidBackupRequest;
        const bytes = try std.posix.mmap(null, length, .{ .READ = true }, .{ .TYPE = .PRIVATE }, file.handle, 0);
        return .{ .file = file, .bytes = bytes };
    }
    pub fn deinit(self: *MappedBackup, io: std.Io) void {
        std.posix.munmap(self.bytes);
        self.file.close(io);
    }
};

test "fresh embedded archive staging refuses an occupied physical namespace before consuming input" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(folder);
    const path = try std.fs.path.join(a, &.{ folder, "unpublished.aflite" });
    defer a.free(path);
    var backend = try h.lite_backend.Handle.createWithOptions(a, path, .{ .exclusive = true, .io = io, .no_sync = true });
    defer backend.deinit();
    var opts: h.db_mod.OpenOptions = .{};
    try backend.configureDbOpenOptionsForNamespace(&opts, "embedded/tables/2");
    var store = try store_mod.DocStore.openRuntime(a, opts.primary_runtime_store.?);
    defer store.close();
    try store.putBatch(&.{.{ .key = "previous", .value = "preserve" }}, &.{});
    var input: Reader = .{ .bytes = &.{} };
    try std.testing.expectError(error.LiteImportTargetNotEmpty, h.db_mod.DB.stageFreshEmbeddedStore(a, &store, &input, .{ .table_id = 2, .shard_id = 2, .range_id = 2 }));
    // A distinct empty namespace may share this already populated file.
    try backend.configureDbOpenOptionsForNamespace(&opts, "embedded/tables/3");
    var empty_store = try store_mod.DocStore.openRuntime(a, opts.primary_runtime_store.?);
    defer empty_store.close();
    var empty_image: Reader = .{ .bytes = &.{ 0, 0, 0, 0 } };
    try h.db_mod.DB.stageFreshEmbeddedStore(a, &empty_store, &empty_image, .{ .table_id = 3, .shard_id = 3, .range_id = 3 });
    const previous = try store.get(a, "previous");
    defer a.free(previous);
    try std.testing.expectEqualStrings("preserve", previous);
}

test "streamed embedded archive verifies both footers and key ordering across released batches" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const codec = @import("../storage/encrypted_backup.zig");
    const keys = @import("../storage/internal_keys.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "keyring", a);
    defer a.free(path);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = path };
    const cases = enum { valid, bad_inner, bad_outer, trailing, unordered };
    for ([_]cases{ .valid, .bad_inner, .bad_outer, .trailing, .unordered }) |case| {
        var inner: std.Io.Writer.Allocating = .init(a);
        defer inner.deinit();
        const w = &inner.writer;
        try w.writeAll(magic);
        try w.writeInt(u32, 1, .little);
        try w.writeInt(u64, 2, .little);
        try w.writeInt(u32, 7, .little);
        try w.writeAll("default");
        for (0..3) |_| try w.writeInt(u64, 1, .little);
        for (0..2) |index| {
            try w.writeInt(u32, 2, .little);
            try w.writeInt(u64, 300_000, .little);
            try w.writeByte(keys.user_namespace);
            try w.writeByte(if (index == 0 or case == .unordered) 'a' else 'b');
            try w.splatByteAll('x', 300_000);
        }
        try w.writeInt(u32, 0, .little);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(inner.written(), &digest, .{});
        if (case == .bad_inner) digest[0] ^= 1;
        try w.writeAll(&digest);
        var plain: std.Io.Reader = .fixed(inner.written());
        var wire: std.Io.Writer.Allocating = .init(a);
        defer wire.deinit();
        try codec.seal(a, io, ring.provider(), "", &plain, &wire.writer);
        if (case == .bad_outer) wire.written()[wire.written().len - 1] ^= 1;
        const size = wire.written().len;
        if (case == .trailing) try wire.writer.writeByte(0);
        var raw: std.Io.Reader = .fixed(wire.written());
        var buf: [1024]u8 = undefined;
        var input = raw.limited(.limited(size), &buf);
        var source = try codec.Opener.init(a, ring.provider(), &input.interface, inner.written().len);
        defer source.deinit(a);
        var archive = try StreamArchive.init(a, &source, &input, size);
        defer archive.deinit();
        var reader: StreamEntries = .{ .source = &archive, .alloc = a };
        defer reader.deinit();
        try std.testing.expect(!archive.authenticated);
        const first = (try reader.next()).?;
        try std.testing.expectEqual(@as(usize, 300_000), first.value.len);
        reader.releaseBatch();
        if (case == .unordered) {
            try std.testing.expectError(error.InvalidBackupRequest, reader.next());
            try std.testing.expect(!archive.authenticated);
            continue;
        }
        const second = (try reader.next()).?;
        try std.testing.expectEqual(@as(u8, 'b'), second.key[1]);
        try std.testing.expect(std.mem.allEqual(u8, second.value, 'x'));
        try std.testing.expect(try reader.next() == null);
        switch (case) {
            .valid => try archive.finish(),
            .bad_inner => try std.testing.expectError(error.InvalidBackupRequest, archive.finish()),
            .bad_outer => try std.testing.expectError(error.InvalidEncryptedBackup, archive.finish()),
            .trailing => try std.testing.expectError(error.SourceFileChanged, archive.finish()),
            .unordered => unreachable,
        }
        try std.testing.expectEqual(case == .valid, archive.authenticated);
    }
}
