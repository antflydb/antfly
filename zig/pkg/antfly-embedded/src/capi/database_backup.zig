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
const record_reader = @import("antfly-json").records;
const tables = @import("tables.zig");
const portable = @import("../storage/portable_backup.zig");
const store_mod = @import("../storage/docstore.zig");
const lite_restore = @import("../storage/lite/portable_restore.zig");
const Publication = @import("../common/backup_files.zig").Publication;
const archive_codec = @import("../storage/encrypted_backup.zig");
const magic = archive_codec.embedded_magic;
const managed_magic = archive_codec.managed_embedded_magic;
const catalog_mod = @import("../storage/lite/embedded_catalog.zig");
const protected = @import("protected_tables.zig");
const mutation_revision = @import("../storage/document_mutation_revision.zig");
const relational_index_jobs = @import("../storage/db/relational/indexes/jobs.zig");
const max_tables = 4096;
const max_policy_bytes = 512 * 1024;
const max_policies_bytes = 16 * 1024 * 1024;
const catalog_key = catalog_mod.key;
const dependencies = @import("context_dependencies.zig");
const ctx = @import("../storage/db/enrichment/context_sources.zig");

fn imageKey(key: []const u8) bool {
    // Keep the engine's portable primary boundary. Source index checkpoints,
    // inventory certificates, producer leases, and applied watermarks describe
    // the old backend and must be rebuilt against the destination's replay cut.
    // Accept legacy relational progress entries so older archives still parse.
    return portable.isPortableStoreKey(key) or
        std.mem.startsWith(u8, key, "\x00\x00__metadata__:relational_integrity") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:relational_check_progress") or
        std.mem.startsWith(u8, key, relational_index_jobs.progress_prefix) or
        std.mem.startsWith(u8, key, mutation_revision.prefix) or
        std.mem.startsWith(u8, key, mutation_revision.released_prefix) or
        std.mem.startsWith(u8, key, "\x00\x00__columnar__:");
}

pub fn exportDatabase(handle: *h.Handle, out: *std.ArrayList(u8)) !void {
    return exportTables(handle, out, null);
}

pub fn exportTables(handle: *h.Handle, out: *std.ArrayList(u8), selected: ?[]const []const u8) !void {
    var output = std.Io.Writer.Allocating.fromArrayList(handle.alloc, out);
    defer out.* = output.toArrayList();
    try exportTablesToWriter(handle, &output.writer, selected, null);
}

fn exportTablesToWriter(handle: *h.Handle, sink: *std.Io.Writer, selected: ?[]const []const u8, encrypted_output: ?[]const u8) !void {
    try tables.requireDatabase(handle);
    try tables.loadCatalog(handle);
    if (selected == null and handle.pending_enrollments.count() != 0) return error.Forbidden;
    var requested: std.StringHashMapUnmanaged(void) = .empty;
    defer requested.deinit(handle.alloc);
    if (selected) |names| {
        for (names) |name| {
            if (std.mem.eql(u8, name, "default")) continue;
            if ((try requested.getOrPut(handle.alloc, name)).found_existing) return error.InvalidArgument;
            const id = handle.embedded_table_records.get(name) orelse return error.UndefinedTable;
            if (!handle.protected_records.contains(id)) _ = try tables.get(handle, name);
        }
    } else try tables.loadOrdinary(handle);
    var managed: std.ArrayList(catalog_mod.Record) = .empty;
    defer managed.deinit(handle.alloc);
    var entries = handle.embedded_table_records.iterator();
    while (entries.next()) |entry| {
        if (selected != null and !requested.contains(entry.key_ptr.*)) continue;
        if (handle.protected_records.get(entry.value_ptr.*)) |policy| {
            if (encrypted_output == null or handle.protected_authority == null) return error.Forbidden;
            try policy.value.requireStable();
            var captured = policy.value;
            captured.retired_generations = null;
            try managed.append(handle.alloc, .{ .id = entry.value_ptr.*, .name = entry.key_ptr.*, .protection = captured });
        }
    }
    const total: usize = if (selected != null) requested.count() + 1 else handle.embedded_table_records.count() + 1;
    if (total > max_tables) return error.SqlProgramLimitExceeded;
    const count = total - managed.items.len;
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
    const io = handle.db.backend_runtime.filesystemIo() orelse return error.MissingBackendRuntimeIo;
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
    try out.writeAll(if (managed.items.len == 0) magic else managed_magic);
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
        var revisions: mutation_revision.ArchiveRevisions = .{};
        var entry = try cursor.seekAtOrAfter("");
        while (entry) |kv| : (entry = try cursor.next()) {
            if (!imageKey(kv.key) or std.mem.startsWith(u8, kv.key, relational_index_jobs.progress_prefix)) continue;
            const keys = @import("../storage/internal_keys.zig");
            const unpublished = for (jobs.value) |job| {
                if (keys.matchesGraphEdgeIndexName(kv.key, job.name) or
                    keys.matchesGraphRetirementIndexName(kv.key, job.name) or
                    keys.matchesGraphAssetStateIndexName(kv.key, job.name) or
                    keys.matchesGraphEdgeContenderIndexName(kv.key, job.name) or
                    keys.matchesGraphGlobalEdgeContenderIndexName(kv.key, job.name)) break true;
            } else false;
            if (unpublished) continue;
            try revisions.check(kv.key, kv.value);
            try out.writeInt(u32, @intCast(kv.key.len), .little);
            try out.writeInt(u64, @intCast(kv.value.len), .little);
            try out.writeAll(kv.key);
            try out.writeAll(kv.value);
        }
        try out.writeInt(u32, 0, .little);
    }
    if (managed.items.len > 0) try writeManagedSnapshots(handle, io, out, managed.items, encrypted_output.?);
    try out.flush();
    const digest = hash.finalResult();
    try sink.writeAll(&digest);
    if (managed.items.len > 0) try sink.writeAll(&authorityTag(handle.protected_authority.?.secret, &digest));
}

fn authorityTag(secret: []const u8, digest: *const [32]u8) [32]u8 {
    const Mac = std.crypto.auth.hmac.sha2.HmacSha256;
    var mac = Mac.init(secret);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&mac));
    mac.update("antfly/embedded/protected-backup/v1\x00");
    mac.update(digest);
    var tag: [32]u8 = undefined;
    mac.final(&tag);
    return tag;
}

fn writeManagedSnapshots(handle: *h.Handle, io: std.Io, out: *std.Io.Writer, records: []const catalog_mod.Record, encrypted_output: []const u8) !void {
    const authority = handle.protected_authority orelse return error.Forbidden;
    if (authority.field == null) return error.ProtectedFieldKeyRequired;
    try out.writeInt(u64, authority.revision.load(.acquire), .little);
    try out.writeInt(u64, authority.epoch.load(.acquire), .little);
    try out.writeInt(u32, @intCast(records.len), .little);
    // At most one stable, already encrypted child is staged at a time. Its
    // file and field envelopes remain bound to the original policy and file ID.
    const dir = try std.mem.concat(handle.alloc, u8, &.{ encrypted_output, ".children" });
    defer handle.alloc.free(dir);
    try std.Io.Dir.cwd().createDir(io, dir, .fromMode(0o700));
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch |err| std.log.err("cannot remove encrypted backup staging {s}: {s}", .{ dir, @errorName(err) });
    const path = try std.fs.path.join(handle.alloc, &.{ dir, "child.aflite" });
    defer handle.alloc.free(path);
    var policy_bytes: usize = 0;
    for (records) |record| {
        const descriptor = try std.json.Stringify.valueAlloc(handle.alloc, record, .{});
        defer handle.alloc.free(descriptor);
        policy_bytes += descriptor.len;
        if (descriptor.len > max_policy_bytes or policy_bytes > max_policies_bytes) return error.BackupManifestTooLarge;
        const owner = try tables.getProtected(handle, record.name);
        switch (owner) {
            inline else => |table| try table.copyArchiveSnapshot(authority.secret, path),
        }
        defer std.Io.Dir.cwd().deleteFile(io, path) catch |err| std.log.err("cannot remove encrypted backup child {s}: {s}", .{ path, @errorName(err) });
        var file = try std.Io.Dir.cwd().openFile(io, path, .{ .lock = .shared });
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file or stat.size == 0 or stat.size > lite_restore.max_afb_file_bytes) return error.BackupExpansionLimitExceeded;
        try out.writeInt(u32, @intCast(descriptor.len), .little);
        try out.writeAll(descriptor);
        try out.writeInt(u64, stat.size, .little);
        var buf: [64 * 1024]u8 = undefined;
        var reader = file.reader(io, &buf);
        try reader.interface.streamExact64(out, stat.size);
        const after = try file.stat(io);
        if (after.size != stat.size or !std.meta.eql(after.mtime, stat.mtime) or !std.meta.eql(after.ctime, stat.ctime)) return error.SourceFileChanged;
    }
}

fn exportLimited(handle: *h.Handle, sink: *std.Io.Writer, selected: ?[]const []const u8, encrypted_output: ?[]const u8) !void {
    var limited = @import("../storage/lite/restore_staging.zig").LimitedWriter.init(sink, lite_restore.max_afb_file_bytes);
    exportTablesToWriter(handle, &limited.interface, selected, encrypted_output) catch |err| {
        if (limited.exceeded) return error.BackupExpansionLimitExceeded;
        return err;
    };
}

/// The SDK's explicit plaintext file operation replaces an existing .afb.
/// Never pass a staging path as encrypted_output for this writer.
pub fn exportPlainFile(handle: *h.Handle, path: []const u8, selected: ?[]const []const u8, connection: ?*const @import("lite_connection.zig").Connection) !void {
    const io = handle.db.backend_runtime.filesystemIo() orelse return error.MissingBackendRuntimeIo;
    var inputs: std.ArrayList(?[]const u8) = .empty;
    defer inputs.deinit(handle.alloc);
    if (handle.embedded_path) |file| try inputs.append(handle.alloc, file);
    if (handle.directory_keys) |keys| try inputs.append(handle.alloc, keys.keyring.path);
    // The maintenance guard holds the path gate through publication. Protect
    // every connection's keyring, including those using another profile.
    if (connection) |link| {
        try inputs.append(handle.alloc, link.path);
        for (link.gate.owners.items) |owner| {
            for (owner.connections.items) |peer| {
                if (peer.file_keyring_path) |ring| try inputs.append(handle.alloc, ring);
            }
        }
    }
    var staged = try @import("../common/backup_files.zig").StagedOutput.createReplacement(handle.alloc, io, path, inputs.items, .{});
    defer staged.deinit(handle.alloc, io);
    var buffer: [8192]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var writer = staged.file.writer(io, &buffer);
    try exportLimited(handle, &writer.interface, selected, null);
    try writer.end();
    try staged.replaceVerified(io, try staged.file.stat(io));
}

pub fn exportEncryptedFile(handle: *h.Handle, path: []const u8, keyring_path: []const u8, selected: ?[]const []const u8) !void {
    const a = handle.alloc;
    const io = handle.db.backend_runtime.filesystemIo() orelse return error.MissingBackendRuntimeIo;
    var staged = try @import("../common/backup_files.zig").StagedOutput.create(a, io, path);
    defer staged.deinit(a, io);
    var buffer: [8192]u8 = undefined;
    var writer = staged.file.writer(io, &buffer);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    var archive = try @import("../storage/encrypted_backup.zig").Sealer.init(a, io, ring.provider(), "", &writer.interface);
    defer archive.deinit(a);
    try exportLimited(handle, &archive.interface, selected, staged.path);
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
    declarations: []const ctx.DeclaredEnrichment,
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
    var declarations: std.ArrayListUnmanaged(ctx.DeclaredEnrichment) = .empty;
    for (images, 0..) |*image, ordinal| {
        const length = try reader.int(u32);
        if (length == 0 or length > 1024) return error.InvalidBackupRequest;
        const name = try reader.take(length);
        const id = try reader.int(u64);
        const shard_id = try reader.int(u64);
        const range_id = try reader.int(u64);
        try validateImageHeader(images[0..ordinal], next_id, name, id, shard_id, range_id);
        const start = reader.offset;
        var revisions: mutation_revision.ArchiveRevisions = .{};
        var previous: []const u8 = "";
        while (true) {
            const key_len = try reader.int(u32);
            if (key_len == 0) break;
            const value_len = std.math.cast(usize, try reader.int(u64)) orelse return error.InvalidBackupRequest;
            const key = try reader.take(key_len);
            const value = try reader.take(value_len);
            try revisions.check(key, value);
            if (std.mem.eql(u8, key, @import("../storage/db/artifact_inventory.zig").enrichment_key))
                try appendDeclarations(arena.allocator(), alloc, &declarations, if (ordinal == 0) null else id, value);
            if (!imageKey(key) or std.mem.order(u8, previous, key) != .lt) return error.InvalidBackupRequest;
            previous = key;
        }
        image.* = .{ .name = name, .id = id, .shard_id = shard_id, .range_id = range_id, .entries = payload[start..reader.offset] };
    }
    if (reader.offset != reader.bytes.len) return error.InvalidBackupRequest;
    return .{ .arena = arena, .next_id = next_id, .images = images, .declarations = declarations.items };
}

/// A shared lock protects the open inode but cannot prevent a directory
/// or projected keyring from being replaced while an import is running.
/// Borrow both names through publication. Rechecking them never loads keys.
const LockedInput = struct {
    const generation = @import("../common/backup_generation.zig");

    io: std.Io,
    file: std.Io.File,
    initial: std.Io.File.Stat,
    selection: union(enum) {
        plain: []const u8,
        encrypted: generation.Binding,
    },

    fn open(io: std.Io, path: []const u8, keyring: ?[]const u8) !LockedInput {
        // A mounted import holds the catalog lock. Never wait on another
        // process's archive writer while other users wait for that catalog.
        const file = try std.Io.Dir.cwd().openFile(io, path, .{ .lock = .shared, .lock_nonblocking = true });
        errdefer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file) return error.InvalidBackupRequest;
        if (keyring != null) {
            if (stat.size > @import("../common/backup_files.zig").default_input_limit) return error.BackupInputLimitExceeded;
        } else if (stat.size == 0 or stat.size > lite_restore.max_afb_file_bytes) return error.InvalidBackupRequest;
        return .{
            .io = io,
            .file = file,
            .initial = stat,
            .selection = if (keyring) |keys|
                .{ .encrypted = try generation.Binding.capture(io, path, keys) }
            else
                .{ .plain = path },
        };
    }

    fn checkUnchanged(self: *const LockedInput) !void {
        if (!generation.localArtifactStatsEqual(self.initial, try self.file.stat(self.io))) return error.SourceFileChanged;
        switch (self.selection) {
            .plain => |path| try generation.verifySourcePath(self.io, path, self.initial),
            .encrypted => |binding| try binding.check(self.io, self.initial),
        }
    }
};

/// Owns a locked AFE input and its streaming reader chain. Initialize at its
/// final address and keep it alive until the archive is no longer in use.
pub const EncryptedInput = struct {
    const codec = @import("../storage/encrypted_backup.zig");

    locked: LockedInput,
    file_buffer: [8192]u8,
    reader: std.Io.File.Reader,
    limit_buffer: [8192]u8,
    limited: std.Io.Reader.Limited,
    hash_buffer: [8192]u8,
    hashed: std.Io.Reader.Hashed(std.crypto.hash.sha2.Sha256),
    source: codec.Opener,
    archive: StreamArchive,

    pub fn init(self: *EncryptedInput, alloc: std.mem.Allocator, io: std.Io, path: []const u8, keyring: []const u8, expected: ?[32]u8) !void {
        if (!std.mem.endsWith(u8, path, ".afe") or keyring.len == 0) return error.InvalidArgument;
        self.locked = try LockedInput.open(io, path, keyring);
        errdefer self.locked.file.close(io);
        const stat = self.locked.initial;
        self.reader = self.locked.file.reader(io, &self.file_buffer);
        self.limited = self.reader.interface.limited(.limited64(stat.size), &self.limit_buffer);
        var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = alloc, .io = io, .path = keyring };
        const max_bytes = lite_restore.max_afb_file_bytes;
        // Hash the original ciphertext on the same pass as authentication.
        // Unpinned restores retain the direct reader and skip hashing.
        const stream = if (expected != null) blk: {
            self.hashed = .init(&self.limited.interface, .init(.{}), &self.hash_buffer);
            break :blk &self.hashed.reader;
        } else &self.limited.interface;
        self.source = try codec.Opener.init(alloc, ring.provider(), stream, max_bytes);
        errdefer self.source.deinit(alloc);
        self.archive = try StreamArchive.init(alloc, &self.source, &self.limited, @min(stat.size, max_bytes), &self.locked);
        if (expected) |digest| self.archive.pin = .{ .encrypted = .{ .expected = digest, .hash = &self.hashed.hasher } };
    }

    pub fn deinit(self: *EncryptedInput, alloc: std.mem.Allocator, io: std.Io) void {
        self.archive.deinit();
        self.source.deinit(alloc);
        self.locked.file.close(io);
    }
};

/// AFE frames authenticate before their plaintext enters the unpublished
/// destination. The AFB digest and AFE terminator must both pass before the
/// generation can be published. No archive-sized payload spans are retained.
pub const StreamArchive = struct {
    source: ?*@import("../storage/encrypted_backup.zig").Opener,
    locked: ?*const LockedInput,
    pin: ?union(enum) {
        plain: [32]u8,
        encrypted: struct { expected: [32]u8, hash: *std.crypto.hash.sha2.Sha256 },
    } = null,
    verified: bool = false,
    plain_buffer: []u8 = &.{},
    has_managed: bool = false,
    authority: ?*protected.Mount = null,
    managed_records: []catalog_mod.Record = &.{},
    input: *std.Io.Reader.Limited,
    arena: std.heap.ArenaAllocator,
    images: []Image = &.{},
    declarations: std.ArrayListUnmanaged(ctx.DeclaredEnrichment) = .empty,
    next_id: u64 = 0,
    chunk: []const u8 = "",
    remaining: u64,
    hash: std.crypto.hash.sha2.Sha256 = .init(.{}),

    fn init(a: std.mem.Allocator, source: ?*@import("../storage/encrypted_backup.zig").Opener, input: *std.Io.Reader.Limited, max_payload: u64, locked: ?*const LockedInput) !StreamArchive {
        var self: StreamArchive = .{ .source = source, .locked = locked, .input = input, .arena = .init(a), .remaining = max_payload };
        errdefer self.deinit();
        if (source == null) self.plain_buffer = try self.arena.allocator().alloc(u8, 256 * 1024);
        var signature: [magic.len]u8 = undefined;
        try self.readAll(&signature, true);
        self.has_managed = std.mem.eql(u8, &signature, managed_magic);
        if (self.has_managed and source == null) return error.InvalidBackupRequest;
        if (!self.has_managed and !std.mem.eql(u8, &signature, magic)) return error.InvalidBackupRequest;
        const count = try self.int(u32);
        self.next_id = try self.int(u64);
        if (count == 0 or count > max_tables or self.next_id < 2) return error.InvalidBackupRequest;
        self.images = try self.arena.allocator().alloc(Image, count);
        try self.readImageHeader(0);
        return self;
    }

    pub fn deinit(self: *StreamArchive) void {
        std.crypto.secureZero(u8, self.plain_buffer);
        self.arena.deinit();
    }

    /// Check again after staging work, just before publishing the result.
    pub fn checkUnchanged(self: *const StreamArchive) !void {
        if (self.locked) |locked| try locked.checkUnchanged();
    }

    pub fn authorizeProtected(self: *StreamArchive, authority: ?*protected.Mount) !void {
        if (!self.has_managed) return;
        const mount = authority orelse return error.Forbidden;
        if (mount.field == null) return error.Forbidden;
        self.authority = mount;
    }

    pub fn rootIdentity(self: *const StreamArchive) h.db_mod.DocIdentityNamespace {
        const root = self.images[0];
        return .{ .table_id = root.id, .shard_id = root.shard_id, .range_id = root.range_id };
    }

    fn frameSize(self: *StreamArchive) usize {
        return if (self.source) |opener| opener.buffer.len else self.plain_buffer.len;
    }

    fn nextFrame(self: *StreamArchive) !?[]const u8 {
        if (self.source) |opener| return opener.nextFrame();
        const n = try self.input.interface.readSliceShort(self.plain_buffer);
        return if (n == 0) null else self.plain_buffer[0..n];
    }

    fn part(self: *StreamArchive, len: usize, hash: bool) ![]const u8 {
        if (len > self.remaining) return error.InvalidBackupRequest;
        if (self.chunk.len == 0) self.chunk = try self.nextFrame() orelse return error.InvalidBackupRequest;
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
        // Grow only as input arrives, even if the inner length
        // claims the entire archive and the source ends in this frame.
        if (len == 0) return a.alloc(u8, 0);
        const first = try self.part(len, true);
        if (first.len == len) return a.dupe(u8, first);
        // One frame of lookahead covers most split values. Never reserve
        // the entire untrusted length up front. For larger records grow
        // geometrically, capping the last allocation at the exact length.
        var bytes = try a.alloc(u8, @min(len, first.len +| self.frameSize()));
        var used = first.len;
        @memcpy(bytes[0..used], first);
        errdefer {
            std.crypto.secureZero(u8, bytes[0..used]);
            a.free(bytes);
        }
        while (used < len) {
            const next = try self.part(len - used, true);
            const end = used + next.len;
            if (end > bytes.len) {
                // A key or record header can leave the first frame short.
                // Round growth to frames and include a final partial frame
                // when it would otherwise force another full-value copy.
                const frame = self.frameSize();
                const doubled = std.mem.alignBackward(usize, bytes.len +| (frame - 1), frame) *| 2;
                const capacity = if (len -| doubled < frame) len else doubled;
                // A moving realloc could release decrypted bytes without
                // wiping them. Only let the allocator grow in place.
                if (a.resize(bytes, capacity)) {
                    bytes = bytes.ptr[0..capacity];
                } else {
                    const replacement = try a.alloc(u8, capacity);
                    @memcpy(replacement[0..used], bytes[0..used]);
                    std.crypto.secureZero(u8, bytes[0..used]);
                    a.free(bytes);
                    bytes = replacement;
                }
            }
            @memcpy(bytes[used..end], next);
            used = end;
        }
        return bytes;
    }

    fn finish(self: *StreamArchive) !void {
        // AFB ends with the checksum of all preceding bytes. Finalize a
        // copy here so a whole-file pin can include the trailer without a
        // second read, a second hash of the payload, or a path reopen.
        var payload = self.hash;
        const expected = payload.finalResult();
        var digest: [32]u8 = undefined;
        try self.readAll(&digest, false);
        if (!std.mem.eql(u8, &expected, &digest)) return error.InvalidBackupRequest;
        if (self.has_managed) {
            const authority = self.authority orelse return error.Forbidden;
            var supplied: [32]u8 = undefined;
            try self.readAll(&supplied, false);
            if (!std.crypto.timing_safe.eql([32]u8, supplied, authorityTag(authority.secret, &digest))) return error.Forbidden;
        }
        if (self.chunk.len != 0 or try self.nextFrame() != null) return error.InvalidBackupRequest;
        var extra: [1]u8 = undefined;
        if (self.input.remaining != .nothing or try self.input.unlimited.readSliceShort(&extra) != 0) return error.SourceFileChanged;
        if (self.pin) |pin| switch (pin) {
            .plain => |identity| {
                if (self.source != null or self.has_managed) return error.InvalidBackupRequest;
                self.hash.update(&digest);
                if (!std.mem.eql(u8, &identity, &self.hash.finalResult())) return error.BackupArtifactIntegrityMismatch;
            },
            .encrypted => |ciphertext| {
                if (self.source == null) return error.InvalidBackupRequest;
                if (!std.mem.eql(u8, &ciphertext.expected, &ciphertext.hash.finalResult())) return error.BackupArtifactIntegrityMismatch;
            },
        };
        try self.checkUnchanged();
        self.verified = true;
    }
};

const StreamEntries = struct {
    source: *StreamArchive,
    table_id: ?u64 = null,
    alloc: std.mem.Allocator,
    batch: std.ArrayList(store_mod.KVPair) = .empty,
    previous_key: []u8 = &.{},
    reuse_large_values: bool = false,
    spare: ?[]u8 = null,

    lite_store: ?*@import("../storage/lite/docstore.zig").Store = null,
    key_prefix: []const u8 = "",

    pub fn prepareBatch(self: *StreamEntries, entries: []const store_mod.KVPair) !void {
        const store = self.lite_store orelse return;
        var page_size = store.file.header.page_size;
        for (entries) |entry| {
            page_size = @max(page_size, try store.file.pageSizeForDocumentWrite(self.key_prefix, entry.key, entry.value.len));
        }
        if (page_size > store.file.header.page_size) try store.widenPortableGeneration(page_size);
    }

    fn discard(self: *StreamEntries, bytes: []const u8) void {
        std.crypto.secureZero(u8, @constCast(bytes));
        self.alloc.free(bytes);
    }

    fn deinit(self: *StreamEntries) void {
        self.releaseBatch();
        self.dropSpare();
        self.discard(self.previous_key);
        self.batch.deinit(self.alloc);
    }

    fn dropSpare(self: *StreamEntries) void {
        if (self.spare) |buffer| self.alloc.free(buffer);
        self.spare = null;
    }

    fn readValue(self: *StreamEntries, len: usize) ![]u8 {
        const buffer = self.spare orelse return self.source.readOwned(self.alloc, len);
        std.debug.assert(buffer.len == len);
        self.spare = null;
        errdefer self.discard(buffer);
        try self.source.readAll(buffer, true);
        return buffer;
    }

    pub fn releaseBatch(self: *StreamEntries) void {
        // Keep the final key to validate ordering across write batches.
        for (self.batch.items, 0..) |kv, i| {
            // A value at least as large as the staging budget ends its
            // batch. Wipe it before retaining it for the next record only.
            if (self.reuse_large_values and kv.value.len >= 1024 * 1024 and i + 1 == self.batch.items.len) {
                std.debug.assert(self.spare == null);
                self.spare = @constCast(kv.value);
                std.crypto.secureZero(u8, self.spare.?);
            } else self.discard(kv.value);
            if (i + 1 < self.batch.items.len) self.discard(kv.key) else {
                self.discard(self.previous_key);
                self.previous_key = @constCast(kv.key);
            }
        }
        self.batch.clearRetainingCapacity();
    }

    pub fn next(self: *StreamEntries) !?store_mod.KVPair {
        const k = try self.source.int(u32);
        if (k == 0) {
            self.dropSpare();
            return null;
        }
        const v = std.math.cast(usize, try self.source.int(u64)) orelse return error.InvalidBackupRequest;
        // Release before reading a different size or an oversized key.
        // A new length must still earn its allocation frame by frame.
        if (self.spare) |buffer| if (buffer.len != v or k > 4096) self.dropSpare();
        const key = try self.source.readOwned(self.alloc, k);
        errdefer self.discard(key);
        const previous = if (self.batch.getLastOrNull()) |kv| kv.key else self.previous_key;
        if (!imageKey(key) or std.mem.order(u8, previous, key) != .lt) return error.InvalidBackupRequest;
        const value = try self.readValue(v);
        errdefer self.discard(value);
        if (std.mem.eql(u8, key, @import("../storage/db/artifact_inventory.zig").enrichment_key))
            try appendDeclarations(self.source.arena.allocator(), self.alloc, &self.source.declarations, self.table_id, value);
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

fn applyImage(db: *h.db_mod.DB, alloc: std.mem.Allocator, image: Image, comptime action: ImageAction, reader: anytype, require_indexes: bool, index_context: ?*const ctx.InboundIndex, id: ?u64) !void {
    const identity: h.db_mod.DocIdentityNamespace = .{ .table_id = image.id, .shard_id = image.shard_id, .range_id = image.range_id };
    var profile = lite_restore.RestoreWorkProfile.init();
    switch (action) {
        .stage => return db.stageEmbeddedImageIntoUnpublishedEmpty(alloc, reader, identity),
        .activate => try db.activateStagedEmbeddedImage(identity),
        .stage_and_activate => try db.importEmbeddedImageIntoUnpublishedEmpty(alloc, reader, identity),
    }
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    try stageContext(arena.allocator(), db, index_context.?, id);
    profile.mark(db, "activate_image");
    try lite_restore.finalizeRestoredLiteDb(alloc, db);
    if (require_indexes and db.core.index_manager.hasLoadFailures()) return error.RestoreProjectionCorrupt;
    if (db.core.relational_indexes.acquire()) |snapshot| {
        var pinned = snapshot;
        defer pinned.deinit();
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        const owner = try relational_index_jobs.ownership(&read);
        for (pinned.plan.boundIndexes()) |index| {
            if ((try relational_index_jobs.statusWithOwnership(&read, index, owner)).state != .ready)
                return error.RelationalIndexNotReady;
        }
    }
}

fn populateImage(alloc: std.mem.Allocator, root: *h.db_mod.DB, backend: ?*h.lite_backend.Handle, path: []const u8, ordinal: usize, image: Image, comptime action: ImageAction, reader: anytype, directory_keys: ?*DirectoryKeys, index_context: ?*const ctx.InboundIndex) !void {
    if (ordinal == 0) return applyImage(root, alloc, image, action, reader, directory_keys != null, index_context, null);
    const namespace = try @import("../storage/lite/embedded_catalog.zig").namespaceAlloc(alloc, image.id);
    defer alloc.free(namespace);
    const child_path = if (backend != null) try alloc.dupe(u8, path) else try std.fs.path.join(alloc, &.{ path, namespace });
    defer alloc.free(child_path);
    var opts = h.db_mod.OpenOptions{ .identity_namespace = .{ .table_id = image.id, .shard_id = image.shard_id, .range_id = image.range_id }, .backend_runtime = root.backend_runtime };
    var owner: [64]u8 = undefined;
    if (directory_keys) |keys| opts.primary_backend.lsm.directory_key = keys.table(image.id, &owner);
    if (backend) |selected| try selected.configureDbOpenOptionsForNamespace(&opts, namespace);
    if (action == .stage) configureDormant(&opts);
    if (action != .stage) lite_restore.configureUnpublishedIndexes(&opts, action == .activate);
    var db = try h.db_mod.DB.open(alloc, child_path, opts);
    defer db.close();
    try applyImage(&db, alloc, image, action, reader, directory_keys != null, index_context, image.id);
    if (action == .stage) try db.closeFallible();
}

fn stageFreshLiteImage(alloc: std.mem.Allocator, backend: *h.lite_backend.Handle, ordinal: usize, image: Image, reader: *StreamEntries) !void {
    var opts: h.db_mod.OpenOptions = .{};
    const key_prefix = if (ordinal == 0) root: {
        try backend.configureDbOpenOptions(&opts);
        break :root null;
    } else named: {
        const namespace = try @import("../storage/lite/embedded_catalog.zig").namespaceAlloc(alloc, image.id);
        defer alloc.free(namespace);
        try backend.configureDbOpenOptionsForNamespace(&opts, namespace);
        break :named try backend.documentPrefixAlloc(alloc, namespace);
    };
    defer if (key_prefix) |prefix| alloc.free(prefix);
    reader.lite_store = backend.native_docstore;
    reader.key_prefix = key_prefix orelse "";
    defer {
        reader.lite_store = null;
        reader.key_prefix = "";
    }
    // Passing the pointer borrows the physical store. Its generation key and
    // namespace prefix stay with the exclusive staging backend.
    var store = try store_mod.DocStore.openRuntime(alloc, opts.primary_runtime_store orelse return error.UnsupportedOperation);
    defer store.close();
    try h.db_mod.DB.stageFreshEmbeddedStore(alloc, &store, reader, .{ .table_id = image.id, .shard_id = image.shard_id, .range_id = image.range_id });
}

fn stageManaged(archive: *StreamArchive, alloc: std.mem.Allocator, io: std.Io, path: []const u8) !void {
    const authority = archive.authority orelse return error.Forbidden;
    const revision = try archive.int(u64);
    const epoch = try archive.int(u64);
    if (revision == 0 or epoch == 0 or revision > authority.revision.load(.acquire) or epoch > authority.epoch.load(.acquire)) return error.Forbidden;
    const n = try archive.int(u32);
    if (n == 0 or n > max_tables - archive.images.len) return error.InvalidBackupRequest;
    const owned = archive.arena.allocator();
    const records = try owned.alloc(catalog_mod.Record, n);
    var policy_bytes: usize = 0;
    const dir = try std.fs.path.join(alloc, &.{ path, "embedded", "tables" });
    defer alloc.free(dir);
    try std.Io.Dir.cwd().createDirPath(io, dir);
    for (records) |*slot| {
        const len = try archive.int(u32);
        if (len == 0 or len > max_policy_bytes or len > max_policies_bytes - policy_bytes) return error.BackupManifestTooLarge;
        policy_bytes += len;
        const bytes = try alloc.alloc(u8, len);
        defer alloc.free(bytes);
        try archive.readAll(bytes, true);
        slot.* = try record_reader.parseFromSliceLeaky(catalog_mod.Record, owned, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
        const desc = slot.protection orelse return error.InvalidBackupRequest;
        try desc.requireStable();
        if (desc.retired_generations != null) return error.InvalidBackupRequest;
        if (slot.id == archive.images[0].id or slot.name.len > 1024 or std.mem.indexOfScalar(u8, slot.name, 0) != null) return error.InvalidBackupRequest;
        try catalog_mod.validate(alloc, .{ .next_id = archive.next_id, .tables = &.{slot.*} });
        _ = try authority.config(desc);
        const size = try archive.int(u64);
        if (size == 0 or size > archive.remaining) return error.InvalidBackupRequest;
        const child = try protected.pathAlloc(alloc, path, slot.*);
        defer alloc.free(child);
        var file = try Publication.createPrivate(io, .cwd(), child, .{ .exclusive = true });
        defer file.close(io);
        var offset: u64 = 0;
        while (offset < size) {
            const part = try archive.part(@intCast(@min(size - offset, 64 * 1024)), true);
            try file.writePositionalAll(io, part, offset);
            offset += part.len;
        }
        try file.sync(io);
    }
    const fs = @import("antfly_runtime_fs").fs_paths;
    try fs.syncDirPortable(io, dir);
    try fs.syncDirPortable(io, std.fs.path.dirname(dir).?);
    try fs.syncDirPortable(io, path);
    archive.managed_records = records;
}

fn verifyManagedChildren(archive: *StreamArchive, alloc: std.mem.Allocator, io: std.Io, path: []const u8) !void {
    const authority = archive.authority orelse return error.Forbidden;
    const values = @import("../storage/lite/protected_documents.zig");
    for (archive.managed_records) |*record| {
        const desc = record.protection.?;
        const config = try authority.config(desc);
        const child = try protected.pathAlloc(alloc, path, record.*);
        defer alloc.free(child);
        const owner: protected.Owner = if (desc.relational_schema) |schema|
            .{ .relational = try values.ColumnTable.open(alloc, io, child, config, schema, true) }
        else
            .{ .document = try values.Table.open(alloc, io, child, config, true) };
        defer owner.close();
        const actual = switch (owner) {
            inline else => |table| try table.verifiedArchiveFileId(authority.secret),
        };
        const enrolled = desc.enrolled_file_id orelse return error.InvalidEmbeddedTableCatalog;
        if (!std.mem.eql(u8, &actual, &enrolled)) return error.InvalidEmbeddedTableCatalog;
    }
}

/// Stage into an exclusively created Lite backend or an unpublished directory
/// generation. Only the authenticated archive can advance to activation.
pub fn stageStream(archive: *StreamArchive, alloc: std.mem.Allocator, backend: ?*h.lite_backend.Handle, path: []const u8, root_options: h.db_mod.OpenOptions, directory_keys: ?*DirectoryKeys) !void {
    if (backend != null and directory_keys != null) return error.InvalidArgument;
    if (archive.has_managed and (backend != null or archive.authority == null or archive.authority.?.field == null)) return error.Forbidden;
    var directory_root: ?h.db_mod.DB = null;
    defer if (directory_root) |*root| root.close();
    if (backend == null) {
        var opts = root_options;
        configureDormant(&opts);
        directory_root = try h.db_mod.DB.open(alloc, path, opts);
    }
    for (0..archive.images.len) |ordinal| {
        if (ordinal != 0) try archive.readImageHeader(ordinal);
        // Frame-spanning values are disposable after each staging batch.
        // Keep their large allocations out of the libc heap used by the
        // long-lived database. Preserve custom allocator limits and faults.
        var reader: StreamEntries = .{
            .source = archive,
            .table_id = if (ordinal == 0) null else archive.images[ordinal].id,
            .alloc = lite_restore.unpublishedRuntimeAllocator(alloc),
            .reuse_large_values = @import("builtin").link_libc and alloc.vtable == std.heap.c_allocator.vtable,
        };
        defer reader.deinit();
        const image = archive.images[ordinal];
        if (backend) |lite| {
            try stageFreshLiteImage(alloc, lite, ordinal, image, &reader);
        } else {
            try populateImage(alloc, &directory_root.?, null, path, ordinal, image, .stage, &reader, directory_keys, null);
        }
    }
    const managed_io = if (archive.has_managed) blk: {
        const root = if (directory_root) |*root| root else return error.InvalidBackupRequest;
        break :blk root.backend_runtime.filesystemIo() orelse return error.MissingBackendRuntimeIo;
    } else null;
    if (managed_io) |io| try stageManaged(archive, alloc, io, path);
    try archive.finish();
    if (managed_io) |io| try verifyManagedChildren(archive, alloc, io, path);
    if (directory_root) |*root| try root.closeFallible();
}

/// Portable images exclude host routing metadata. Rebuild it from the
/// imported producer catalogs while each namespace is still unpublished.
/// Only context declarations outlive decoding a single catalog.
fn appendDeclarations(a: std.mem.Allocator, scratch: std.mem.Allocator, declared: *std.ArrayListUnmanaged(ctx.DeclaredEnrichment), id: ?u64, raw: []const u8) !void {
    const Entry = struct { name: []const u8, context_sources_json: []const u8 = "" };
    const parsed = record_reader.parseFromSlice([]const Entry, scratch, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidBackupRequest,
    };
    defer parsed.deinit();
    var identity: ?[]const u8 = null;
    for (parsed.value) |entry| {
        if (entry.context_sources_json.len == 0) continue;
        if (identity == null) identity = if (id) |table| try dependencies.identityAlloc(a, table) else dependencies.root_identity;
        try declared.append(a, .{
            .table_id = identity.?,
            .name = try a.dupe(u8, entry.name),
            .context_sources_json = try a.dupe(u8, entry.context_sources_json),
        });
    }
}

fn stageContext(a: std.mem.Allocator, db: *h.db_mod.DB, index: *const ctx.InboundIndex, id: ?u64) !void {
    if (index.by_table.count() == 0 and !db.core.index_manager.hasAssetContextSources()) return;
    const identity = if (id) |value| try dependencies.identityAlloc(a, value) else dependencies.root_identity;
    const inbound = try dependencies.inboundConfigs(a, index, identity);
    if (inbound.items.len != 0 or db.core.index_manager.hasAssetContextSources())
        try db.setContextDependencyHost(identity, inbound.items, null, null);
}

/// Populates all namespaces before the caller publishes the enclosing file or
/// directory generation. The supplied root and backend remain caller-owned.
pub fn populate(alloc: std.mem.Allocator, root: *h.db_mod.DB, backend: ?*h.lite_backend.Handle, path: []const u8, archive: anytype, directory_keys: ?*DirectoryKeys) !void {
    if (@TypeOf(archive) == *StreamArchive and !archive.verified) return error.InvalidBackupRequest;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const declarations = if (@TypeOf(archive) == *StreamArchive) archive.declarations.items else archive.declarations;
    const index = try ctx.InboundIndex.build(arena.allocator(), alloc, declarations, .borrow);
    for (archive.images, 0..) |image, ordinal| {
        if (@TypeOf(archive) == *StreamArchive) {
            try populateImage(alloc, root, backend, path, ordinal, image, .activate, {}, directory_keys, &index);
        } else {
            var reader: Reader = .{ .bytes = image.entries };
            try populateImage(alloc, root, backend, path, ordinal, image, .stage_and_activate, &reader, directory_keys, &index);
        }
    }
    // Reconstruct only live catalog entries; dropped physical namespaces and
    // transaction receipts are deliberately outside the portable image.
    const managed: []const catalog_mod.Record = if (@TypeOf(archive) == *StreamArchive) archive.managed_records else &.{};
    const ordinary = archive.images[1..];
    const records = try alloc.alloc(catalog_mod.Record, ordinary.len + managed.len);
    defer alloc.free(records);
    for (records[0..ordinary.len], ordinary) |*record, image| record.* = .{ .name = image.name, .id = image.id };
    @memcpy(records[ordinary.len..], managed);
    const catalog = try catalog_mod.encode(alloc, .{ .next_id = archive.next_id, .tables = records });
    defer alloc.free(catalog);
    var write = try root.core.store.beginWriteTxn();
    errdefer write.abort();
    try write.put(catalog_key, catalog);
    try write.commit();
    try root.sync(true);
}

pub fn activateStream(archive: *StreamArchive, alloc: std.mem.Allocator, backend: *h.lite_backend.Handle, path: []const u8, opts: h.db_mod.OpenOptions) !void {
    const Activate = struct {
        fn run(backup: *StreamArchive, allocator: std.mem.Allocator, prepared: *lite_restore.LiteDb) !void {
            try populate(allocator, &prepared.db, &prepared.backend, prepared.db.core.path, backup, null);
        }
    };
    var profile = lite_restore.RestoreWorkProfile.init();
    try stageStream(archive, alloc, backend, path, opts, null);
    var prepared = try lite_restore.activateUnpublishedLite(alloc, backend, path, opts, &profile, archive, true, Activate.run);
    prepared.db.close();
    backend.* = prepared.backend;
}

pub fn importLite(handle: *h.Handle, archive: anytype) !void {
    const Populate = struct {
        fn stage(backup: *StreamArchive, alloc: std.mem.Allocator, backend: *h.lite_backend.Handle, path: []const u8, opts: h.db_mod.OpenOptions) !void {
            try stageStream(backup, alloc, backend, path, opts, null);
        }

        fn run(backup: @TypeOf(archive), alloc: std.mem.Allocator, prepared: *lite_restore.LiteDb) !void {
            try populate(alloc, &prepared.db, &prepared.backend, prepared.db.core.path, backup, null);
            if (@TypeOf(backup) == *StreamArchive) try backup.checkUnchanged();
        }
    };
    const backend = if (handle.owned_lite_backend) |*selected| selected else return error.InvalidArgument;
    try lite_restore.importStagedIntoLiteDb(handle.alloc, &handle.db, backend, archive.rootIdentity(), archive, if (@TypeOf(archive) == *StreamArchive) Populate.stage else null, Populate.run);
    handle.embedded_catalog_loaded = false;
}

/// Stable storage for the self-referential reader chain. Keep the shared
/// lock through publication and consume exactly the observed file length.
pub const PlainInput = struct {
    locked: LockedInput,
    file_buffer: [8192]u8,
    reader: std.Io.File.Reader,
    limit_buffer: [8192]u8,
    limited: std.Io.Reader.Limited,
    archive: StreamArchive,

    pub fn init(self: *PlainInput, alloc: std.mem.Allocator, io: std.Io, path: []const u8) !void {
        self.locked = try LockedInput.open(io, path, null);
        errdefer self.locked.file.close(io);
        errdefer self.wipeBuffers();
        const stat = self.locked.initial;
        self.reader = self.locked.file.reader(io, &self.file_buffer);
        self.limited = self.reader.interface.limited(.limited64(stat.size), &self.limit_buffer);
        self.archive = try StreamArchive.init(alloc, null, &self.limited, stat.size, &self.locked);
    }

    pub fn deinit(self: *PlainInput, io: std.Io) void {
        self.archive.deinit();
        self.locked.file.close(io);
        self.wipeBuffers();
    }

    fn wipeBuffers(self: *PlainInput) void {
        std.crypto.secureZero(u8, &self.file_buffer);
        std.crypto.secureZero(u8, &self.limit_buffer);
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

test "embedded archive staging cannot grant a server table ID from another metadata incarnation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const audiences = @import("../storage/db/enrichment/context_dependency_store.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(folder);
    const path = try std.fs.path.join(a, &.{ folder, "unpublished.aflite" });
    defer a.free(path);
    var backend = try h.lite_backend.Handle.createWithOptions(a, path, .{ .exclusive = true, .io = io, .no_sync = true });
    defer backend.deinit();
    var opts: h.db_mod.OpenOptions = .{};
    try backend.configureDbOpenOptionsForNamespace(&opts, "embedded/tables/3");
    var store = try store_mod.DocStore.openRuntime(a, opts.primary_runtime_store.?);
    defer store.close();

    const prior = audiences.publication_audience_prefix ++ "historical\x00\x00restore:missing";
    const local = audiences.publication_audience_prefix ++ "local\x00\x00";
    const omitted = audiences.publication_audience_prefix ++ "omitted\x00\x00lite:42";
    const recorded = audiences.publication_audience_prefix ++ "summary\x00\x00";
    var image: std.Io.Writer.Allocating = .init(a);
    defer image.deinit();
    for ([_][]const u8{ prior, local, local ++ "lite:3", omitted, recorded ++ "srv:3" }) |key| {
        try image.writer.writeInt(u32, @intCast(key.len), .little);
        try image.writer.writeInt(u64, 0, .little);
        try image.writer.writeAll(key);
    }
    try image.writer.writeInt(u32, 0, .little);
    var reader: Reader = .{ .bytes = image.written() };
    try h.db_mod.DB.stageFreshEmbeddedStore(a, &store, &reader, .{ .table_id = 3, .shard_id = 3, .range_id = 3 });

    try std.testing.expectError(error.NotFound, store.get(a, recorded ++ "srv:3"));
    for ([_][]const u8{ prior, local, local ++ "lite:3", omitted, recorded ++ "restore:unbound:srv:3" }) |key| {
        const value = try store.get(a, key);
        defer a.free(value);
        try std.testing.expectEqualStrings("", value);
    }
    var txn = try store.beginReadTxn();
    defer txn.abort();
    var adapter: audiences.TxnReader(@TypeOf(txn)) = .{ .txn = &txn };
    try audiences.requirePublicationAudience(a, adapter.reader(), &.{"local"}, &.{ "", "lite:3" });
    try std.testing.expectError(error.Forbidden, audiences.requirePublicationAudience(a, adapter.reader(), &.{"omitted"}, &.{"lite:3"}));
    try std.testing.expectError(error.Forbidden, audiences.requirePublicationAudience(a, adapter.reader(), &.{"summary"}, &.{"srv:3"}));
}

fn writeTestArchiveHeader(w: *std.Io.Writer) !void {
    try w.writeAll(magic);
    try w.writeInt(u32, 1, .little);
    try w.writeInt(u64, 2, .little);
    try w.writeInt(u32, 7, .little);
    try w.writeAll("default");
    for (0..3) |_| try w.writeInt(u64, 1, .little);
}

test "streamed embedded archive requires the selected file and keyring through publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var inner: std.Io.Writer.Allocating = .init(a);
    defer inner.deinit();
    try writeTestArchiveHeader(&inner.writer);
    try inner.writer.writeInt(u32, 0, .little);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(inner.written(), &digest, .{});
    try inner.writer.writeAll(&digest);
    try tmp.dir.createDir(io, "current", .default_dir);
    const input = "current/source.afb";
    try tmp.dir.writeFile(io, .{ .sub_path = input, .data = inner.written() });
    const path = try tmp.dir.realPathFileAlloc(io, input, a);
    defer a.free(path);
    {
        const writer = try tmp.dir.openFile(io, input, .{ .mode = .read_write, .lock = .exclusive, .lock_nonblocking = true });
        defer writer.close(io);
        var blocked: PlainInput = undefined;
        try std.testing.expectError(error.WouldBlock, blocked.init(a, io, path));
    }
    {
        var plain: PlainInput = undefined;
        try plain.init(a, io, path);
        defer plain.deinit(io);
        try std.testing.expectEqual(@as(u32, 0), try plain.archive.int(u32));
        // Replacing the containing directory leaves the open file unchanged.
        try tmp.dir.rename("current", tmp.dir, "retained", io);
        try tmp.dir.createDir(io, "current", .default_dir);
        try tmp.dir.writeFile(io, .{ .sub_path = input, .data = inner.written() });
        try std.testing.expect(LockedInput.generation.localArtifactStatsEqual(plain.locked.initial, try plain.locked.file.stat(io)));
        try std.testing.expectError(error.SourceFileChanged, plain.archive.finish());
        try std.testing.expect(!plain.archive.verified);
    }

    const keys =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data = keys });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keyring", a);
    defer a.free(key_path);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = key_path };
    var raw: std.Io.Reader = .fixed(inner.written());
    var wire: std.Io.Writer.Allocating = .init(a);
    defer wire.deinit();
    try archive_codec.seal(a, io, ring.provider(), "", &raw, &wire.writer);
    try tmp.dir.writeFile(io, .{ .sub_path = "source.afe", .data = wire.written() });
    const encrypted_path = try tmp.dir.realPathFileAlloc(io, "source.afe", a);
    defer a.free(encrypted_path);
    // Even a valid pin cannot establish that a projected keyring remained
    // selected while indexes were being rebuilt. Both replacements below
    // keep the original bytes and change only the file generation.
    std.crypto.hash.sha2.Sha256.hash(wire.written(), &digest, .{});
    for ([_]bool{ false, true }) |replace_keys| {
        var encrypted: EncryptedInput = undefined;
        try encrypted.init(a, io, encrypted_path, key_path, if (replace_keys) digest else null);
        defer encrypted.deinit(a, io);
        try std.testing.expectEqual(@as(u32, 0), try encrypted.archive.int(u32));
        try encrypted.archive.finish();
        try encrypted.archive.checkUnchanged();
        try tmp.dir.writeFile(io, .{ .sub_path = "replacement", .data = if (replace_keys) keys else wire.written() });
        try tmp.dir.rename("replacement", tmp.dir, if (replace_keys) "keyring" else "source.afe", io);
        try std.testing.expectError(error.SourceFileChanged, encrypted.archive.checkUnchanged());
    }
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
    const cases = enum { valid, bad_inner, bad_outer, trailing, unordered, truncated_value };
    for ([_]cases{ .valid, .bad_inner, .bad_outer, .trailing, .unordered, .truncated_value }) |case| {
        const value_len: usize = if (case == .valid or case == .bad_inner) 1_300_000 else 300_000;
        var inner: std.Io.Writer.Allocating = .init(a);
        defer inner.deinit();
        const w = &inner.writer;
        try writeTestArchiveHeader(w);
        for (0..2) |index| {
            try w.writeInt(u32, 2, .little);
            try w.writeInt(u64, if (case == .truncated_value) 1 << 30 else value_len, .little);
            try w.writeByte(keys.user_namespace);
            try w.writeByte(if (index == 0 or case == .unordered) 'a' else 'b');
            try w.splatByteAll('x', value_len);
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
        var archive = try StreamArchive.init(a, &source, &input, if (case == .truncated_value) 2 << 30 else size, null);
        defer archive.deinit();
        // A split value fits with only its final allocation plus keys and
        // batch bookkeeping. A second full-size buffer would exhaust this.
        const limit = try a.alloc(u8, if (case == .truncated_value) 2 << 20 else value_len + 4096);
        defer a.free(limit);
        var fixed = std.heap.FixedBufferAllocator.init(limit);
        var reader: StreamEntries = .{ .source = &archive, .alloc = if (case == .valid or case == .truncated_value) fixed.allocator() else a };
        defer reader.deinit();
        reader.reuse_large_values = true;
        try reader.batch.ensureTotalCapacity(reader.alloc, 1);
        try std.testing.expect(!archive.verified);
        if (case == .truncated_value) {
            // The declared value spans far more than the authenticated
            // input. Exhaust the frames without reserving a gigabyte.
            try std.testing.expectError(error.InvalidBackupRequest, reader.next());
            try std.testing.expect(!archive.verified);
            continue;
        }
        const first = (try reader.next()).?;
        try std.testing.expectEqual(value_len, first.value.len);
        reader.releaseBatch();
        if (case == .valid) {
            try std.testing.expect(reader.spare.?.ptr == first.value.ptr);
            try std.testing.expect(std.mem.allEqual(u8, reader.spare.?, 0));
        }
        if (case == .unordered) {
            try std.testing.expectError(error.InvalidBackupRequest, reader.next());
            try std.testing.expect(!archive.verified);
            continue;
        }
        const second = (try reader.next()).?;
        if (case == .valid) try std.testing.expect(first.value.ptr == second.value.ptr);
        try std.testing.expect(reader.spare == null);
        try std.testing.expectEqual(@as(u8, 'b'), second.key[1]);
        try std.testing.expect(std.mem.allEqual(u8, second.value, 'x'));
        try std.testing.expect(try reader.next() == null);
        switch (case) {
            .valid => try archive.finish(),
            .bad_inner => try std.testing.expectError(error.InvalidBackupRequest, archive.finish()),
            .bad_outer => try std.testing.expectError(error.InvalidEncryptedBackup, archive.finish()),
            .trailing => try std.testing.expectError(error.SourceFileChanged, archive.finish()),
            .unordered, .truncated_value => unreachable,
        }
        try std.testing.expectEqual(case == .valid, archive.verified);
    }
}
