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
const Crc32 = @import("antfly_hash").Crc32;
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const lsm_backend = @import("../lsm_backend/storage_io.zig");

const Protection = @import("../lsm_backend/wal_cipher.zig").Protection;
const frame = @import("../lsm_backend/wal_checkpoint.zig");

const rebuild_state_name = "rebuild.state";
const rebuild_state_generation_separator = ".g-";
const rebuild_state_magic = "AFRBST01";
const rebuild_state_version_legacy_envelope: u32 = 1;
const rebuild_state_version: u32 = 2;
const rebuild_state_owner_bytes = @sizeOf(u64);
const rebuild_state_flags_bytes = @sizeOf(u8);
const rebuild_state_flag_complete: u8 = 1;
const rebuild_state_key_length_bytes = @sizeOf(u32);
const rebuild_state_checksum_bytes = @sizeOf(u32);
const rebuild_state_v1_header_bytes = rebuild_state_magic.len + @sizeOf(@TypeOf(rebuild_state_version)) + rebuild_state_key_length_bytes;
const rebuild_state_header_bytes = rebuild_state_magic.len + @sizeOf(@TypeOf(rebuild_state_version)) + rebuild_state_owner_bytes + rebuild_state_flags_bytes + rebuild_state_key_length_bytes;
const rebuild_state_max_key_bytes = @import("artifact_publication.zig").max_cursor_bytes;
const rebuild_state_max_encoded_bytes = rebuild_state_header_bytes + rebuild_state_max_key_bytes + rebuild_state_checksum_bytes;
const rebuild_state_max_read_bytes = rebuild_state_max_encoded_bytes + frame.overhead + 1;
const rebuild_state_temp_attempts = 16;

const PublishFaultPoint = enum {
    after_temp_sync,
    after_rename,
};

/// Test-only crash seam shared by callers verifying destructive rebuild order.
/// Production publication never consults this value.
pub var test_publish_fault: ?PublishFaultPoint = null;

pub const LoadResult = union(enum) {
    absent,
    legacy,
    corrupt,
    valid: []u8,

    pub fn deinit(self: *LoadResult, alloc: Allocator) void {
        switch (self.*) {
            .valid => |key| {
                std.crypto.secureZero(u8, key);
                alloc.free(key);
            },
            else => {},
        }
        self.* = undefined;
    }
};

const DecodedCursor = struct {
    owner_generation: ?u64,
    complete: bool,
    key: []u8,
};

const DecodedLoadResult = union(enum) {
    absent,
    legacy,
    corrupt,
    valid: DecodedCursor,

    pub fn deinit(self: *DecodedLoadResult, alloc: Allocator) void {
        switch (self.*) {
            .valid => |cursor| {
                std.crypto.secureZero(u8, cursor.key);
                alloc.free(cursor.key);
            },
            else => {},
        }
        self.* = undefined;
    }
};

pub const RebuildState = struct {
    root_path: []const u8,
    storage: ?lsm_backend.Storage = null,
    /// Immutable catalog-generation identity. A same-name index replacement
    /// receives a new coverage generation, so an old worker can never publish
    /// a cursor that the replacement generation will accept.
    owner_generation: ?u64 = null,

    /// A path alone authorizes status inspection. Only the index owner can
    /// enable publication, automatic migration or removal of a cursor.
    protection: union(enum) {
        inspection,
        plaintext,
        directory: struct { parent: *const Protection, identity: [32]u8 },
    } = .inspection,

    pub fn forPlaintext(self: RebuildState) RebuildState {
        var state = self;
        if (state.protection == .inspection) state.protection = .plaintext;
        return state;
    }

    fn requireWriter(self: RebuildState) !void {
        if (self.protection == .inspection) return error.RebuildStateOwnerRequired;
    }

    /// Only borrow the mount. Configuration names can be released before
    /// the next batch, so commit them and the generation to a fixed identity.
    pub fn withProtection(self: RebuildState, owner: *const Protection, index_name: []const u8, kind: []const u8) RebuildState {
        var state = self;
        state.protection = .{ .directory = .{ .parent = owner, .identity = self.indexIdentity(index_name, kind) } };
        return state;
    }

    fn indexIdentity(self: RebuildState, index_name: []const u8, kind: []const u8) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        var fields: [16]u8 = undefined;
        std.mem.writeInt(u64, fields[0..8], self.owner_generation orelse 0, .little);
        std.mem.writeInt(u64, fields[8..16], kind.len, .little);
        hash.update(&fields);
        hash.update(kind);
        hash.update(index_name);
        return hash.finalResult();
    }

    /// Check an already bound cursor before opening a detached projection.
    /// The cursor cannot acquire write authority from a path or a missing key.
    pub fn requireIndexOwner(self: RebuildState, owner: ?*const Protection, index_name: []const u8, kind: []const u8) !void {
        if ((self.owner_generation orelse 0) == 0) return error.RebuildStateOwnerRequired;
        switch (self.protection) {
            .inspection => return error.RebuildStateOwnerRequired,
            .plaintext => if (owner != null) return error.LsmDirectoryIndexProtectionRequired,
            .directory => |binding| {
                if (owner == null or binding.parent != owner.? or binding.parent.index_format != .graph)
                    return error.LsmDirectoryIndexProtectionRequired;
                if (!std.mem.eql(u8, &binding.identity, &self.indexIdentity(index_name, kind)))
                    return error.InvalidRebuildState;
            },
        }
    }

    fn decode(self: RebuildState, alloc: Allocator, encoded: []const u8) !DecodedLoadResult {
        const binding = switch (self.protection) {
            .directory => |binding| binding,
            .inspection, .plaintext => {
                // Status probes can report an active marker without its key.
                // A plaintext writer must never migrate a sealed cursor as
                // though its ciphertext were a released raw resume key.
                if (frame.isAesVersion(frame.version(encoded)))
                    return if (self.protection == .inspection) .legacy else .corrupt;
                return decodeStateLoadResult(alloc, encoded);
            },
        };
        var scope = binding.parent.deriveIndex(&binding.identity, "antfly/directory/index-rebuild-cursor/v1");
        defer scope.deinit();
        const plain = frame.open(alloc, &scope, encoded) catch |err| switch (err) {
            error.InvalidManifest, error.LsmProtectionModeMismatch, error.AuthenticationFailed => return .corrupt,
            else => return err,
        };
        defer alloc.free(plain);
        defer std.crypto.secureZero(u8, plain);
        return decodeStateLoadResult(alloc, plain);
    }

    pub fn init(root_path: []const u8) RebuildState {
        return .{ .root_path = root_path };
    }

    pub fn initWithStorage(root_path: []const u8, storage: ?lsm_backend.Storage) RebuildState {
        return .{ .root_path = root_path, .storage = storage };
    }

    pub fn initOwned(root_path: []const u8, storage: ?lsm_backend.Storage, owner_generation: u64) RebuildState {
        std.debug.assert(owner_generation != 0);
        return .{
            .root_path = root_path,
            .storage = storage,
            .owner_generation = owner_generation,
        };
    }

    pub fn check(self: RebuildState, alloc: Allocator) !?[]u8 {
        if (builtin.os.tag == .freestanding) {
            if (self.storage == null) return null;
            return try self.checkWithIo(alloc, undefined);
        }
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        return try self.checkWithIo(alloc, io_impl.io());
    }

    pub fn checkWithIo(self: RebuildState, alloc: Allocator, io: std.Io) !?[]u8 {
        // Freestanding stores have no crash recovery boundary: every open
        // rebuilds in memory, so no durable cursor is required.
        if (builtin.os.tag == .freestanding) return null;
        return switch (try self.loadWithIo(alloc, io)) {
            .absent => null,
            .valid => |key| key,
            .legacy => blk: {
                // Status callers only need to know that a rebuild is active.
                // Its owner must publish a safe restart before resuming a
                // legacy cursor or one from a prior catalog generation.
                if (self.protection != .inspection) try self.restartWithIo(io);
                break :blk try alloc.dupe(u8, "");
            },
            .corrupt => error.InvalidRebuildState,
        };
    }

    pub fn loadWithIo(self: RebuildState, alloc: Allocator, io: std.Io) !LoadResult {
        var decoded = try self.loadDecodedWithIo(alloc, io);
        defer decoded.deinit(alloc);
        return switch (decoded) {
            .absent => .absent,
            .legacy => .legacy,
            .corrupt => .corrupt,
            .valid => |cursor| blk: {
                if (self.owner_generation) |expected_owner| {
                    if (cursor.owner_generation != expected_owner) break :blk .legacy;
                }
                if (cursor.complete) break :blk .absent;
                // Transfer the decoded key without a second plaintext copy.
                const key = cursor.key;
                decoded = .absent;
                break :blk .{ .valid = key };
            },
        };
    }

    fn loadDecodedWithIo(self: RebuildState, alloc: Allocator, io: std.Io) !DecodedLoadResult {
        if (builtin.os.tag == .freestanding and self.storage == null) return .absent;
        const path = try self.pathAlloc(alloc);
        defer alloc.free(path);
        const loaded = try self.loadDecodedAtPathWithIo(alloc, io, path);
        if (loaded != .absent or self.owner_generation == null) return loaded;

        // A pre-generation rebuild may be in flight during an upgrade. Its
        // cursor cannot prove ownership, but its presence does prove that a
        // rebuild was active. Return it so checkWithIo migrates to a safe
        // generation-owned restart rather than silently treating it as done.
        const legacy_path = try self.legacyPathAlloc(alloc);
        defer alloc.free(legacy_path);
        return try self.loadDecodedAtPathWithIo(alloc, io, legacy_path);
    }

    fn loadDecodedAtPathWithIo(
        self: RebuildState,
        alloc: Allocator,
        io: std.Io,
        path: []const u8,
    ) !DecodedLoadResult {
        if (self.storage) |storage| {
            const encoded = storage.readFileAlloc(alloc, path, rebuild_state_max_read_bytes) catch |err| switch (err) {
                error.FileNotFound, error.NotDir => return .absent,
                error.FileTooBig, error.StreamTooLong => return .corrupt,
                else => return err,
            };
            defer alloc.free(encoded);
            return try self.decode(alloc, encoded);
        }
        return try loadDecodedPathWithIo(self, alloc, io, path);
    }

    pub fn update(self: RebuildState, key: []const u8) !void {
        if (builtin.os.tag == .freestanding) {
            if (self.storage == null) return;
            return try self.updateWithIo(undefined, key);
        }
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        try self.updateWithIo(io_impl.io(), key);
    }

    pub fn updateWithIo(self: RebuildState, io: std.Io, key: []const u8) !void {
        if (builtin.os.tag == .freestanding) return;
        try self.requireWriter();
        const alloc = std.heap.page_allocator;
        const encoded = try encodeState(alloc, self.owner_generation, false, key);
        defer alloc.free(encoded);
        try self.publishEncodedWithIo(alloc, io, encoded);
    }

    /// Publishes a safe cursor at the beginning of the current owner
    /// generation and retires any pre-generation cursor. Callers use this in
    /// mutation-owning maintenance, never in readiness probes.
    pub fn restartWithIo(self: RebuildState, io: std.Io) !void {
        if (self.owner_generation != null) {
            try self.publishOwnedRestartWithIo(io);
            try self.removeLegacyAfterMigrationWithIo(io);
            return;
        }
        try self.updateWithIo(io, "");
    }

    pub fn clear(self: RebuildState) !void {
        if (builtin.os.tag == .freestanding) {
            if (self.storage == null) return;
            return try self.clearWithIo(undefined);
        }
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        try self.clearWithIo(io_impl.io());
    }

    pub fn clearWithIo(self: RebuildState, io: std.Io) !void {
        if (builtin.os.tag == .freestanding) return;
        try self.requireWriter();
        const path = try self.pathAlloc(std.heap.page_allocator);
        defer std.heap.page_allocator.free(path);
        if (self.storage) |storage| {
            storage.deleteFileAbsolute(path) catch |err| switch (err) {
                error.FileNotFound, error.NotDir => return,
                else => return err,
            };
            storage.syncParentAbsolute(path) catch |err| switch (err) {
                error.DurableDirectorySyncUnsupported => return,
                else => return error.RebuildStateDurabilityUncertain,
            };
            return;
        }
        deleteFileWithIo(io, path) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return,
            else => return err,
        };
        try syncPublishedParent(io, path);
    }

    /// Clears both the current generation cursor and a possible pre-generation
    /// cursor. This is idempotent and belongs to execution/cleanup paths.
    pub fn clearAllWithIo(self: RebuildState, io: std.Io) !void {
        try self.clearWithIo(io);
        try self.removeLegacyAfterMigrationWithIo(io);
    }

    pub fn estimateProgress(self: RebuildState, range_start: []const u8, range_end: []const u8, alloc: Allocator) !?f64 {
        const resume_key = (try self.check(alloc)) orelse return null;
        defer alloc.free(resume_key);
        defer if (self.protection == .directory) std.crypto.secureZero(u8, resume_key);
        return estimateProgressForKey(range_start, range_end, resume_key);
    }

    pub fn pathAlloc(self: RebuildState, alloc: Allocator) ![]u8 {
        if (self.protection == .directory) try self.protection.directory.parent.requireIndexMetadata();
        if (self.owner_generation) |owner| {
            return try std.fmt.allocPrint(
                alloc,
                "{s}/{s}{s}{x:0>16}",
                .{ self.root_path, rebuild_state_name, rebuild_state_generation_separator, owner },
            );
        }
        return try self.legacyPathAlloc(alloc);
    }

    fn legacyPathAlloc(self: RebuildState, alloc: Allocator) ![]u8 {
        return try std.fmt.allocPrint(alloc, "{s}/{s}", .{ self.root_path, rebuild_state_name });
    }

    fn publishOwnedRestartWithIo(self: RebuildState, io: std.Io) !void {
        const owner = self.owner_generation orelse return error.RebuildStateOwnerRequired;
        const alloc = std.heap.page_allocator;
        const encoded = try encodeState(alloc, owner, false, "");
        defer alloc.free(encoded);
        try self.publishEncodedWithIo(alloc, io, encoded);
    }

    fn removeLegacyAfterMigrationWithIo(self: RebuildState, io: std.Io) !void {
        try self.requireWriter();
        if (self.owner_generation == null) return;
        const alloc = std.heap.page_allocator;
        const path = try self.legacyPathAlloc(alloc);
        defer alloc.free(path);
        if (self.storage) |storage| {
            storage.deleteFileAbsolute(path) catch |err| switch (err) {
                error.FileNotFound, error.NotDir => return,
                else => return err,
            };
            storage.syncParentAbsolute(path) catch |err| switch (err) {
                error.DurableDirectorySyncUnsupported => return,
                else => return error.RebuildStateDurabilityUncertain,
            };
            return;
        }
        deleteFileWithIo(io, path) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return,
            else => return err,
        };
        try syncPublishedParent(io, path);
    }

    fn publishEncodedWithIo(self: RebuildState, alloc: Allocator, io: std.Io, plain: []u8) !void {
        try self.requireWriter();
        defer if (self.protection == .directory) std.crypto.secureZero(u8, plain);
        const path = try self.pathAlloc(alloc);
        defer alloc.free(path);
        const encoded = if (self.protection == .directory) sealed: {
            const binding = self.protection.directory;
            var scope = binding.parent.deriveIndex(&binding.identity, "antfly/directory/index-rebuild-cursor/v1");
            defer scope.deinit();
            break :sealed try frame.seal(alloc, &scope, plain);
        } else plain;
        defer if (self.protection == .directory) alloc.free(encoded);
        if (self.storage) |storage| {
            var sink = try storage.beginAtomicWrite(alloc, path);
            var sink_active = true;
            defer if (sink_active) sink.abort();
            try sink.appendSlice(encoded);
            sink_active = false;
            try sink.finish();
            return;
        }

        const tmp_path = try writeExclusiveTempStateFile(alloc, io, path, encoded);
        defer alloc.free(tmp_path);
        var tmp_exists = true;
        defer if (tmp_exists) deleteFileWithIo(io, tmp_path) catch {};
        try injectPublishFault(.after_temp_sync);
        renameWithIo(io, tmp_path, path) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return error.RebuildStateOwnerStale,
            else => return err,
        };
        tmp_exists = false;
        try injectPublishFault(.after_rename);
        try syncPublishedParent(io, path);
    }
};

pub const max_sealed_bytes = rebuild_state_max_encoded_bytes + frame.overhead;

/// Verify a retained physical cursor without opening a live database or
/// applying migration/restart policy. The path identifies name and owner,
/// while the writer also binds the index kind. Only that finite set of
/// native domains is valid. Never return document keys to the audit caller.
pub fn verifyRetainedCursor(alloc: Allocator, parent: *const Protection, name: []const u8, generation: u64, wire: []const u8) !void {
    try parent.requireIndexMetadata();
    if (name.len == 0 or wire.len > max_sealed_bytes or wire.len < frame.overhead or
        !frame.isAesVersion(frame.version(wire))) return error.InvalidRebuildState;
    const raw = if (generation == 0) RebuildState.init("") else RebuildState.initOwned("", null, generation);
    for (std.enums.values(@import("types.zig").IndexKind)) |kind| {
        var cursor = try raw.withProtection(parent, name, @tagName(kind)).decode(alloc, wire);
        defer cursor.deinit(alloc);
        if (cursor == .valid) {
            if (cursor.valid.owner_generation != raw.owner_generation) return error.InvalidRebuildState;
            return;
        }
    }
    return error.InvalidRebuildState;
}

pub fn ownerGenerationFromPath(path: []const u8) ?u64 {
    const prefix = rebuild_state_name ++ rebuild_state_generation_separator;
    const basename = std.fs.path.basename(path);
    if (!std.mem.startsWith(u8, basename, prefix)) return null;
    const encoded = basename[prefix.len..];
    if (encoded.len != 16) return null;
    const generation = std.fmt.parseInt(u64, encoded, 16) catch return null;
    return if (generation == 0) null else generation;
}

fn injectPublishFault(point: PublishFaultPoint) !void {
    if (!builtin.is_test) return;
    if (test_publish_fault == point) return error.TestRebuildStateCrash;
}

fn loadDecodedPathWithIo(self: RebuildState, alloc: Allocator, io: std.Io, path: []const u8) !DecodedLoadResult {
    // The freestanding path reads through RebuildState.storage above. There is
    // no process cwd to consult when that storage is absent.
    if (comptime builtin.os.tag == .freestanding) return .absent;
    const encoded = std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(rebuild_state_max_read_bytes)) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return .absent,
        error.StreamTooLong => return .corrupt,
        else => return err,
    };
    defer alloc.free(encoded);
    return try self.decode(alloc, encoded);
}

fn decodeStateLoadResult(alloc: Allocator, encoded: []const u8) !DecodedLoadResult {
    if (!std.mem.startsWith(u8, encoded, rebuild_state_magic)) {
        // The old on-disk format was exactly the raw resume key.
        return if (encoded.len <= rebuild_state_max_key_bytes) .legacy else .corrupt;
    }
    const cursor = decodeState(alloc, encoded) catch |err| switch (err) {
        error.InvalidRebuildState => return .corrupt,
        else => return err,
    };
    return .{ .valid = cursor };
}

fn writeExclusiveTempStateFile(alloc: Allocator, io: std.Io, path: []const u8, contents: []const u8) ![]u8 {
    for (0..rebuild_state_temp_attempts) |_| {
        var entropy: [@sizeOf(u128)]u8 = undefined;
        try io.randomSecure(&entropy);
        const nonce = std.mem.readInt(u128, &entropy, .little);
        const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp-{x}", .{ path, nonce });
        writeStateFile(io, tmp_path, contents, true) catch |err| switch (err) {
            error.PathAlreadyExists => {
                alloc.free(tmp_path);
                continue;
            },
            error.FileNotFound, error.NotDir => {
                alloc.free(tmp_path);
                return error.RebuildStateOwnerStale;
            },
            else => {
                deleteFileWithIo(io, tmp_path) catch {};
                alloc.free(tmp_path);
                return err;
            },
        };
        return tmp_path;
    }
    return error.RebuildStateTempCollision;
}

fn renameWithIo(io: std.Io, old_path: []const u8, new_path: []const u8) !void {
    if (std.fs.path.isAbsolute(new_path)) {
        try std.Io.Dir.renameAbsolute(old_path, new_path, io);
    } else {
        try std.Io.Dir.rename(std.Io.Dir.cwd(), old_path, std.Io.Dir.cwd(), new_path, io);
    }
}

fn deleteFileWithIo(io: std.Io, path: []const u8) !void {
    if (std.fs.path.isAbsolute(path)) {
        try std.Io.Dir.deleteFileAbsolute(io, path);
    } else {
        try std.Io.Dir.cwd().deleteFile(io, path);
    }
}

fn syncPublishedParent(io: std.Io, path: []const u8) !void {
    fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".") catch |narrow_err| {
        // The generic std.Io implementation exposes a target- and backend-
        // specific inferred error set. Widen it at this policy boundary so
        // the portable unsupported case remains expressible even when the
        // native backend cannot produce that tag.
        const err: anyerror = narrow_err;
        // Platforms without durable directory sync have an explicit
        // best-effort publication policy. Do not report an ordinary write
        // failure after the atomic replacement is already visible.
        if (err == error.DurableDirectorySyncUnsupported) return;
        return error.RebuildStateDurabilityUncertain;
    };
}

fn encodeState(alloc: Allocator, owner_generation: ?u64, complete: bool, key: []const u8) ![]u8 {
    if (key.len > rebuild_state_max_key_bytes or key.len > std.math.maxInt(u32)) {
        return error.RebuildStateTooLarge;
    }

    const encoded_len = if (owner_generation == null)
        rebuild_state_v1_header_bytes + key.len + rebuild_state_checksum_bytes
    else
        rebuild_state_header_bytes + key.len + rebuild_state_checksum_bytes;
    const encoded = try alloc.alloc(u8, encoded_len);
    @memcpy(encoded[0..rebuild_state_magic.len], rebuild_state_magic);

    var pos = rebuild_state_magic.len;
    const version = if (owner_generation == null) rebuild_state_version_legacy_envelope else rebuild_state_version;
    std.mem.writeInt(u32, encoded[pos..][0..@sizeOf(@TypeOf(rebuild_state_version))], version, .little);
    pos += @sizeOf(@TypeOf(rebuild_state_version));
    if (owner_generation) |owner| {
        std.mem.writeInt(u64, encoded[pos..][0..rebuild_state_owner_bytes], owner, .little);
        pos += rebuild_state_owner_bytes;
        encoded[pos] = if (complete) rebuild_state_flag_complete else 0;
        pos += rebuild_state_flags_bytes;
    } else if (complete) {
        return error.RebuildStateOwnerRequired;
    }
    std.mem.writeInt(u32, encoded[pos..][0..rebuild_state_key_length_bytes], @intCast(key.len), .little);
    pos += rebuild_state_key_length_bytes;
    @memcpy(encoded[pos .. pos + key.len], key);
    pos += key.len;
    std.mem.writeInt(u32, encoded[pos..][0..rebuild_state_checksum_bytes], Crc32.hash(encoded[0..pos]), .little);
    return encoded;
}

fn decodeState(alloc: Allocator, encoded: []const u8) !DecodedCursor {
    if (encoded.len < rebuild_state_v1_header_bytes + rebuild_state_checksum_bytes) {
        return error.InvalidRebuildState;
    }
    if (!std.mem.eql(u8, encoded[0..rebuild_state_magic.len], rebuild_state_magic)) {
        return error.InvalidRebuildState;
    }

    var pos = rebuild_state_magic.len;
    const version = std.mem.readInt(u32, encoded[pos..][0..@sizeOf(@TypeOf(rebuild_state_version))], .little);
    if (version != rebuild_state_version_legacy_envelope and version != rebuild_state_version) {
        return error.InvalidRebuildState;
    }
    pos += @sizeOf(@TypeOf(rebuild_state_version));

    const owner_generation: ?u64 = if (version == rebuild_state_version) blk: {
        if (encoded.len < rebuild_state_header_bytes + rebuild_state_checksum_bytes) {
            return error.InvalidRebuildState;
        }
        const owner = std.mem.readInt(u64, encoded[pos..][0..rebuild_state_owner_bytes], .little);
        if (owner == 0) return error.InvalidRebuildState;
        pos += rebuild_state_owner_bytes;
        break :blk owner;
    } else null;
    const flags: u8 = if (version == rebuild_state_version) blk: {
        const value = encoded[pos];
        if (value & ~rebuild_state_flag_complete != 0) return error.InvalidRebuildState;
        pos += rebuild_state_flags_bytes;
        break :blk value;
    } else 0;
    const key_len: usize = std.mem.readInt(u32, encoded[pos..][0..rebuild_state_key_length_bytes], .little);
    pos += rebuild_state_key_length_bytes;
    if (key_len > rebuild_state_max_key_bytes or encoded.len - pos - rebuild_state_checksum_bytes != key_len) {
        return error.InvalidRebuildState;
    }

    const checksum_offset = encoded.len - rebuild_state_checksum_bytes;
    const stored_checksum = std.mem.readInt(u32, encoded[checksum_offset..][0..rebuild_state_checksum_bytes], .little);
    if (stored_checksum != Crc32.hash(encoded[0..checksum_offset])) {
        return error.InvalidRebuildState;
    }
    const complete = flags & rebuild_state_flag_complete != 0;
    if (complete and key_len != 0) return error.InvalidRebuildState;
    return .{
        .owner_generation = owner_generation,
        .complete = complete,
        .key = try alloc.dupe(u8, encoded[pos..checksum_offset]),
    };
}

fn writeStateFile(io: std.Io, path: []const u8, contents: []const u8, exclusive: bool) !void {
    var file = try fs_paths.createFilePortable(io, path, .{ .truncate = true, .exclusive = exclusive });
    defer file.close(io);

    var buf: [4096]u8 = undefined;
    var writer = file.writer(io, &buf);
    try writer.interface.writeAll(contents);
    try writer.end();
    try file.sync(io);
}

pub fn estimateProgressForKey(range_start: []const u8, range_end: []const u8, current_key: []const u8) f64 {
    const start_val = keyToU64(range_start);
    const end_val = keyToU64(range_end);
    const cur_val = keyToU64(current_key);

    if (end_val <= start_val) return if (current_key.len == 0) 0.0 else 1.0;
    if (cur_val <= start_val) return 0.0;
    if (cur_val >= end_val) return 1.0;

    const range: f64 = @floatFromInt(end_val - start_val);
    const pos: f64 = @floatFromInt(cur_val - start_val);
    return pos / range;
}

fn keyToU64(key: []const u8) u64 {
    if (key.len == 0) return 0;
    var buf: [8]u8 = .{ 0, 0, 0, 0, 0, 0, 0, 0 };
    const copy_len = @min(key.len, 8);
    @memcpy(buf[0..copy_len], key[0..copy_len]);
    return std.mem.readInt(u64, &buf, .big);
}

fn createTestStateRoot(path: []const u8) !void {
    try fs_paths.createDirPathPortable(std.testing.io, path);
}

test "protected rebuild state binds index kind name generation and mounted owner" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    var parent = Protection.initForDirectory(io, &@splat(1), @splat(2));
    defer parent.deinit();
    var foreign = Protection.initForDirectory(io, &@splat(1), @splat(3));
    defer foreign.deinit();
    const raw = RebuildState.initOwned("__test/managed", storage, 41);
    const state = raw.withProtection(&parent, "people", "full_text");
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, state.updateWithIo(io, "blocked"));
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, state.clearWithIo(io));
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, state.checkWithIo(a, io));
    parent.index_format = .graph;
    foreign.index_format = .graph;
    const graph = raw.withProtection(&parent, "people", "graph");
    try graph.requireIndexOwner(&parent, "people", "graph");
    try raw.forPlaintext().requireIndexOwner(null, "people", "graph");
    try std.testing.expectError(error.RebuildStateOwnerRequired, raw.requireIndexOwner(null, "people", "graph"));
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, raw.forPlaintext().requireIndexOwner(&parent, "people", "graph"));
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, graph.requireIndexOwner(null, "people", "graph"));
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, graph.requireIndexOwner(&foreign, "people", "graph"));
    try std.testing.expectError(error.InvalidRebuildState, graph.requireIndexOwner(&parent, "other", "graph"));
    try std.testing.expectError(error.InvalidRebuildState, state.requireIndexOwner(&parent, "people", "graph"));
    var stale = graph;
    stale.owner_generation = 42;
    try std.testing.expectError(error.InvalidRebuildState, stale.requireIndexOwner(&parent, "people", "graph"));
    const path = try state.pathAlloc(a);
    defer a.free(path);
    const marker = "private-rebuild-resume-key";
    for ([_]@import("../lsm_backend/wal_cipher.zig").Suite{.aes256_gcm}) |suite| {
        parent.setWriteSuite(suite);
        try state.updateWithIo(io, marker);
        const wire = try storage.readFileAlloc(a, path, rebuild_state_max_read_bytes);
        defer a.free(wire);
        try std.testing.expect(std.mem.indexOf(u8, wire, marker) == null);
        try verifyRetainedCursor(a, &parent, "people", 41, wire);
        try std.testing.expectError(error.InvalidRebuildState, verifyRetainedCursor(a, &parent, "other", 41, wire));
        try std.testing.expectError(error.InvalidRebuildState, verifyRetainedCursor(a, &parent, "people", 42, wire));
        try std.testing.expectError(error.InvalidRebuildState, verifyRetainedCursor(a, &foreign, "people", 41, wire));
        try std.testing.expectEqual(suite == .aes256_gcm, frame.isAesVersion(frame.version(wire)));
        // A status probe can observe the in-flight rebuild without migrating
        // the ciphertext as a raw key or gaining a writable handle.
        const pending = (try raw.checkWithIo(a, io)).?;
        defer a.free(pending);
        try std.testing.expectEqualStrings("", pending);
        try std.testing.expectError(error.RebuildStateOwnerRequired, raw.updateWithIo(io, "blocked"));
        try std.testing.expectError(error.RebuildStateOwnerRequired, raw.restartWithIo(io));
        try std.testing.expectError(error.RebuildStateOwnerRequired, raw.clearAllWithIo(io));
        try std.testing.expectError(error.InvalidRebuildState, raw.forPlaintext().checkWithIo(a, io));
        const after = try storage.readFileAlloc(a, path, rebuild_state_max_read_bytes);
        defer a.free(after);
        try std.testing.expectEqualSlices(u8, wire, after);
        const loaded = (try state.checkWithIo(a, io)).?;
        defer a.free(loaded);
        try std.testing.expectEqualStrings(marker, loaded);
        try std.testing.expectError(error.InvalidRebuildState, raw.withProtection(&parent, "people", "graph").checkWithIo(a, io));
        try std.testing.expectError(error.InvalidRebuildState, raw.withProtection(&parent, "other", "full_text").checkWithIo(a, io));
        try std.testing.expectError(error.InvalidRebuildState, raw.withProtection(&foreign, "people", "full_text").checkWithIo(a, io));
        const other = RebuildState.initOwned(raw.root_path, storage, 42).withProtection(&parent, "people", "full_text");
        const other_path = try other.pathAlloc(a);
        defer a.free(other_path);
        try storage.writeFileAbsolute(other_path, wire);
        try std.testing.expectError(error.InvalidRebuildState, other.checkWithIo(a, io));
        wire[wire.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidRebuildState, verifyRetainedCursor(a, &parent, "people", 41, wire));
        try storage.writeFileAbsolute(path, wire);
        try std.testing.expectError(error.InvalidRebuildState, state.checkWithIo(a, io));
        try raw.forPlaintext().updateWithIo(io, marker);
        try std.testing.expectError(error.InvalidRebuildState, state.checkWithIo(a, io));
    }
}

test "rebuild state round trips and clears" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    const state = RebuildState.init(path).forPlaintext();
    try std.testing.expect((try state.check(std.testing.allocator)) == null);
    try createTestStateRoot(path);
    try state.update("doc:m");
    const loaded = (try state.check(std.testing.allocator)) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(loaded);
    try std.testing.expectEqualStrings("doc:m", loaded);
    try state.update("");
    const empty = (try state.check(std.testing.allocator)) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(empty);
    try std.testing.expectEqualStrings("", empty);
    try state.clear();
    try std.testing.expect((try state.check(std.testing.allocator)) == null);
}

test "rebuild state rejects key corruption" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-corrupt", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    const state = RebuildState.init(path).forPlaintext();
    try createTestStateRoot(path);
    try state.update("doc:m");
    const state_path = try state.pathAlloc(std.testing.allocator);
    defer std.testing.allocator.free(state_path);
    const encoded = try std.Io.Dir.cwd().readFileAlloc(
        std.testing.io,
        state_path,
        std.testing.allocator,
        .limited(rebuild_state_max_encoded_bytes),
    );
    defer std.testing.allocator.free(encoded);
    encoded[rebuild_state_v1_header_bytes + 4] = 'z';
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = state_path, .data = encoded });

    try std.testing.expectError(error.InvalidRebuildState, state.check(std.testing.allocator));
    // Validation quarantines the cursor; it must not silently clear it.
    try std.testing.expectError(error.InvalidRebuildState, state.check(std.testing.allocator));
}

test "rebuild state rejects truncation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-truncated", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    const state = RebuildState.init(path).forPlaintext();
    try createTestStateRoot(path);
    try state.update("doc:m");
    const state_path = try state.pathAlloc(std.testing.allocator);
    defer std.testing.allocator.free(state_path);
    const encoded = try std.Io.Dir.cwd().readFileAlloc(
        std.testing.io,
        state_path,
        std.testing.allocator,
        .limited(rebuild_state_max_encoded_bytes),
    );
    defer std.testing.allocator.free(encoded);
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = state_path, .data = encoded[0 .. encoded.len - 1] });

    try std.testing.expectError(error.InvalidRebuildState, state.check(std.testing.allocator));
}

test "rebuild state upgrades legacy cursor by restarting from scratch" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-legacy", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try createTestStateRoot(path);

    const state = RebuildState.init(path).forPlaintext();
    const state_path = try state.pathAlloc(std.testing.allocator);
    defer std.testing.allocator.free(state_path);
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = state_path, .data = "doc:m" });

    var legacy = try state.loadWithIo(std.testing.allocator, std.testing.io);
    defer legacy.deinit(std.testing.allocator);
    try std.testing.expect(legacy == .legacy);

    const restart_key = (try state.checkWithIo(std.testing.allocator, std.testing.io)) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(restart_key);
    try std.testing.expectEqualStrings("", restart_key);

    var migrated = try state.loadWithIo(std.testing.allocator, std.testing.io);
    defer migrated.deinit(std.testing.allocator);
    switch (migrated) {
        .valid => |key| try std.testing.expectEqualStrings("", key),
        else => return error.TestExpectedValidRebuildState,
    }
}

test "rebuild state update does not recreate vanished owner directory" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-stale-owner", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try createTestStateRoot(path);
    try std.Io.Dir.cwd().deleteTree(std.testing.io, path);

    const state = RebuildState.init(path).forPlaintext();
    try std.testing.expectError(error.RebuildStateOwnerStale, state.updateWithIo(std.testing.io, "doc:m"));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, path, .{}));
}

test "rebuild state uses injected durable storage" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const storage = memory.storage();
    const state = RebuildState.initWithStorage("__test/indexes/search", storage).forPlaintext();

    try std.testing.expect((try state.checkWithIo(alloc, std.testing.io)) == null);
    try state.updateWithIo(std.testing.io, "doc:m");
    const loaded = (try state.checkWithIo(alloc, std.testing.io)) orelse return error.TestExpectedEqual;
    defer alloc.free(loaded);
    try std.testing.expectEqualStrings("doc:m", loaded);

    const state_path = try state.pathAlloc(alloc);
    defer alloc.free(state_path);
    const encoded = try storage.readFileAlloc(alloc, state_path, rebuild_state_max_encoded_bytes);
    defer alloc.free(encoded);
    try std.testing.expectEqualStrings(rebuild_state_magic, encoded[0..rebuild_state_magic.len]);

    try state.clearWithIo(std.testing.io);
    try std.testing.expect((try state.checkWithIo(alloc, std.testing.io)) == null);
}

test "rebuild state generation owner fences same-name replacement ABA" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-aba", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try createTestStateRoot(path);

    const old_generation = RebuildState.initOwned(path, null, 41).forPlaintext();
    const replacement = RebuildState.initOwned(path, null, 42).forPlaintext();
    try old_generation.updateWithIo(std.testing.io, "doc:m");

    // The replacement cannot even observe the old generation's plausible
    // cursor. Its normal empty-index path starts a new rebuild.
    try std.testing.expect((try replacement.checkWithIo(std.testing.allocator, std.testing.io)) == null);
    try replacement.updateWithIo(std.testing.io, "");
    try replacement.updateWithIo(std.testing.io, "doc:f");

    // A stale worker may keep running, but it can only mutate its own
    // generation namespace. No timing interleaving can clobber generation 42.
    try old_generation.updateWithIo(std.testing.io, "doc:z");
    try old_generation.clearWithIo(std.testing.io);

    const current = (try replacement.checkWithIo(std.testing.allocator, std.testing.io)) orelse
        return error.TestExpectedEqual;
    defer std.testing.allocator.free(current);
    try std.testing.expectEqualStrings("doc:f", current);
}

test "rebuild state owned completion cannot erase replacement cursor" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-owned-clear", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try createTestStateRoot(path);

    const old_generation = RebuildState.initOwned(path, null, 71).forPlaintext();
    const replacement = RebuildState.initOwned(path, null, 72).forPlaintext();
    try old_generation.updateWithIo(std.testing.io, "doc:b");
    try old_generation.clearWithIo(std.testing.io);
    try std.testing.expect((try old_generation.checkWithIo(std.testing.allocator, std.testing.io)) == null);

    try replacement.updateWithIo(std.testing.io, "");
    try replacement.updateWithIo(std.testing.io, "doc:q");
    try old_generation.clearWithIo(std.testing.io);
    const current = (try replacement.checkWithIo(std.testing.allocator, std.testing.io)) orelse
        return error.TestExpectedEqual;
    defer std.testing.allocator.free(current);
    try std.testing.expectEqualStrings("doc:q", current);
}

test "rebuild state owned migration safely restarts an in-flight legacy cursor" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-owner-migration", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try createTestStateRoot(path);

    const legacy = RebuildState.init(path).forPlaintext();
    try legacy.updateWithIo(std.testing.io, "doc:m");

    const owned = RebuildState.initOwned(path, null, 91).forPlaintext();
    const restart = (try owned.checkWithIo(std.testing.allocator, std.testing.io)) orelse
        return error.TestExpectedEqual;
    defer std.testing.allocator.free(restart);
    try std.testing.expectEqualStrings("", restart);

    const owned_path = try owned.pathAlloc(std.testing.allocator);
    defer std.testing.allocator.free(owned_path);
    try std.testing.expect(std.mem.endsWith(u8, owned_path, "rebuild.state.g-000000000000005b"));

    // Migration retires the unowned marker only after the owned restart is
    // durable. Completion therefore cannot rediscover the legacy cursor and
    // spuriously restart the same generation forever.
    try owned.clearWithIo(std.testing.io);
    try std.testing.expect((try owned.checkWithIo(std.testing.allocator, std.testing.io)) == null);
}

test "rebuild state nonmutating load reports owned legacy without migration" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/rebuild-state-owner-inspect", .{tmp.sub_path});
    defer alloc.free(path);
    try createTestStateRoot(path);

    const legacy = RebuildState.init(path).forPlaintext();
    try legacy.updateWithIo(std.testing.io, "doc:m");
    const legacy_path = try legacy.pathAlloc(alloc);
    defer alloc.free(legacy_path);
    const before = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, legacy_path, alloc, .limited(rebuild_state_max_encoded_bytes));
    defer alloc.free(before);

    const owned = RebuildState.initOwned(path, null, 91);
    var loaded = try owned.loadWithIo(alloc, std.testing.io);
    defer loaded.deinit(alloc);
    try std.testing.expect(loaded == .legacy);
    const pending = (try owned.checkWithIo(alloc, std.testing.io)).?;
    defer alloc.free(pending);
    try std.testing.expectEqualStrings("", pending);

    const owned_path = try owned.pathAlloc(alloc);
    defer alloc.free(owned_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, owned_path, .{}));
    const after = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, legacy_path, alloc, .limited(rebuild_state_max_encoded_bytes));
    defer alloc.free(after);
    try std.testing.expectEqualStrings(before, after);
    // Resolving this index as plaintext grants migration to its owner.
    const writer = owned.forPlaintext();
    const restart = (try writer.checkWithIo(alloc, std.testing.io)).?;
    defer alloc.free(restart);
    try std.testing.expectEqualStrings("", restart);
    try std.Io.Dir.cwd().access(std.testing.io, owned_path, .{});
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, legacy_path, .{}));
}

test "rebuild state publication crash boundaries preserve a valid state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/rebuild-state-publication-crash", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try createTestStateRoot(path);

    const state = RebuildState.initOwned(path, null, 101).forPlaintext();
    try state.updateWithIo(std.testing.io, "doc:a");

    test_publish_fault = .after_temp_sync;
    defer test_publish_fault = null;
    try std.testing.expectError(
        error.TestRebuildStateCrash,
        state.updateWithIo(std.testing.io, "doc:b"),
    );
    var loaded = (try state.checkWithIo(std.testing.allocator, std.testing.io)) orelse
        return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("doc:a", loaded);
    std.testing.allocator.free(loaded);

    // A crash after rename has an ambiguous acknowledgement but never a
    // partial cursor: recovery sees the fully checksummed replacement.
    test_publish_fault = .after_rename;
    try std.testing.expectError(
        error.TestRebuildStateCrash,
        state.updateWithIo(std.testing.io, "doc:c"),
    );
    loaded = (try state.checkWithIo(std.testing.allocator, std.testing.io)) orelse
        return error.TestExpectedEqual;
    defer std.testing.allocator.free(loaded);
    try std.testing.expectEqualStrings("doc:c", loaded);
}

test "rebuild state estimates progress from resume key" {
    const progress = estimateProgressForKey("doc:a", "doc:z", "doc:m");
    try std.testing.expect(progress > 0.0);
    try std.testing.expect(progress < 1.0);
}

test "privacy rebuild cursor round trips an admitted large document identity" {
    const a = std.testing.allocator;
    const key = try a.alloc(u8, 1_100_000);
    defer a.free(key);
    @memset(key, 'x');
    const encoded = try encodeState(a, 7, false, key);
    defer a.free(encoded);
    const restored = try decodeState(a, encoded);
    defer a.free(restored.key);
    try std.testing.expectEqual(@as(?u64, 7), restored.owner_generation);
    try std.testing.expect(!restored.complete);
    try std.testing.expectEqualSlices(u8, key, restored.key);
}
