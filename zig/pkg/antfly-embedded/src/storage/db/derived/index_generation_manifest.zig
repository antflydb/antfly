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

//! Durable readiness identity for a shadow index generation.
//!
//! The active-root pointer may select a shadow only after this checksummed,
//! fsync+rename manifest exists. A directory alone is never publication proof.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const fs_paths = @import("antfly_runtime_fs").fs_paths;

const Allocator = std.mem.Allocator;
const Storage = @import("../../lsm_backend.zig").Storage;
const Protection = @import("../../lsm_backend/wal_cipher.zig").Protection;
const frame = @import("../../lsm_backend/wal_checkpoint.zig");
const pointer = @import("../../lsm_backend/index_root_pointer.zig");
pub const file_name = ".antfly-index-generation";
const magic = "AFIDXGN1";
const legacy_version: u32 = 1;
const version: u32 = 2;
const max_index_name_bytes: usize = 4 * 1024;
pub const max_manifest_bytes: usize = 8 * 1024;

/// Bind the receipt to its published shadow root and logical index without
/// coupling it to the absolute location of the database. Restore writes the
/// receipt before it renames the canonical directory into its final place.
pub const Context = struct {
    files: ?Storage = null,
    parent: ?*const Protection,
    publication_path: ?[]const u8 = null,

    fn fixture() Context {
        if (!@import("builtin").is_test) @compileError("bind a generation to its storage mount");
        return .{ .parent = null };
    }

    fn derive(self: Context, path: []const u8) !?Protection {
        const parent = self.parent orelse return null;
        const name = std.fs.path.basename(path);
        try parent.requireNamedIndex(name);
        // Restore stages in the canonical index directory. Only the shadow
        // root may change on publication, never the index being certified.
        const staging = std.fs.path.dirname(path) orelse return error.InvalidIndexGenerationManifest;
        if (!std.mem.eql(u8, std.fs.path.basename(staging), "indexes")) return error.InvalidIndexGenerationManifest;
        const target = self.publication_path orelse path;
        const indexes = std.fs.path.dirname(target) orelse return error.InvalidIndexGenerationManifest;
        const shadow = std.fs.path.dirname(indexes) orelse return error.InvalidIndexGenerationManifest;
        if (!std.mem.eql(u8, name, std.fs.path.basename(target)) or
            !pointer.validRepairIndexComponents(std.fs.path.basename(shadow), std.fs.path.basename(indexes), name))
            return error.InvalidIndexGenerationManifest;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(std.fs.path.basename(shadow));
        hash.update("/");
        hash.update(std.fs.path.basename(target));
        return parent.deriveIndex(&hash.finalResult(), "antfly/directory/index-generation/v1");
    }
};

pub const PhysicalFormat = enum(u16) {
    /// Generic LSM-backed physical generation used by pre-native indexes and
    /// by non-dense derived indexes.
    legacy_lsm = 1,
    /// Native HBC WAL + immutable segment generation. V2 active-root pointers
    /// deliberately keep binaries that do not understand this format out.
    dense_native_v2 = 2,
};

pub const Manifest = struct {
    generation_id: u128,
    config_hash: u64,
    ready_applied_sequence: u64,
    physical_format: PhysicalFormat,
    index_name: []u8,

    /// Bind the selected locator to the entire authenticated READY record.
    /// The relative path survives a move of the owning database directory.
    pub fn identity(self: Manifest, relative: []const u8) [32]u8 {
        var fixed: [42]u8 = undefined;
        std.mem.writeInt(u128, fixed[0..16], self.generation_id, .little);
        std.mem.writeInt(u64, fixed[16..24], self.config_hash, .little);
        std.mem.writeInt(u64, fixed[24..32], self.ready_applied_sequence, .little);
        std.mem.writeInt(u16, fixed[32..34], @backingInt(self.physical_format), .little);
        std.mem.writeInt(u64, fixed[34..42], self.index_name.len, .little);
        var h = std.crypto.hash.sha2.Sha256.init(.{});
        h.update("antfly/ready/v1");
        h.update(&fixed);
        h.update(self.index_name);
        h.update(relative);
        return h.finalResult();
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.index_name);
        self.* = undefined;
    }
};

/// Domain result for activation certification. Structural outcomes are kept
/// distinct from operational I/O errors so recovery code can quarantine a bad
/// generation without treating allocation, cancellation, or device failures
/// as evidence that the durable artifact itself is invalid.
pub const ReadyCertification = union(enum) {
    ready: u64,
    missing,
    invalid,
    identity_mismatch,
};

pub fn writeReady(
    alloc: Allocator,
    index_path: []const u8,
    generation_id: u128,
    index_name: []const u8,
    config_hash: u64,
    ready_applied_sequence: u64,
) !void {
    return writeReadyForPhysicalFormat(
        alloc,
        index_path,
        generation_id,
        index_name,
        config_hash,
        ready_applied_sequence,
        .legacy_lsm,
    );
}

pub fn writeReadyForPhysicalFormat(
    alloc: Allocator,
    index_path: []const u8,
    generation_id: u128,
    index_name: []const u8,
    config_hash: u64,
    ready_applied_sequence: u64,
    physical_format: PhysicalFormat,
) !void {
    return writeReadyForPhysicalFormatWithStorage(.fixture(), alloc, index_path, generation_id, index_name, config_hash, ready_applied_sequence, physical_format);
}

pub fn writeReadyForPhysicalFormatWithStorage(
    context: Context,
    alloc: Allocator,
    index_path: []const u8,
    generation_id: u128,
    index_name: []const u8,
    config_hash: u64,
    ready_applied_sequence: u64,
    physical_format: PhysicalFormat,
) !void {
    if (generation_id == 0 or index_name.len == 0 or index_name.len > max_index_name_bytes) {
        return error.InvalidIndexGenerationManifest;
    }
    if (context.parent != null and !std.mem.eql(u8, index_name, std.fs.path.basename(index_path)))
        return error.InvalidIndexGenerationManifest;
    const path = try manifestPathAlloc(alloc, index_path);
    defer alloc.free(path);
    const plain = try encode(alloc, generation_id, index_name, config_hash, ready_applied_sequence, physical_format);
    defer alloc.free(plain);
    defer if (context.parent != null) std.crypto.secureZero(u8, plain);
    var scope = try context.derive(index_path);
    defer if (scope) |*key| key.deinit();
    const raw = if (scope) |*key| try frame.seal(alloc, key, plain) else plain;
    defer if (context.parent != null) alloc.free(raw);
    if (context.files) |files| {
        try files.createDirPath(index_path);
        const staging = try std.fmt.allocPrint(alloc, "{s}.tmp", .{path});
        defer alloc.free(staging);
        try files.writeFileAbsolute(staging, raw);
        errdefer files.deleteFileAbsolute(staging) catch {};
        try files.syncFileContentsAbsolute(staging);
        try files.renameAbsolute(staging, path);
        try files.syncParentAbsolute(path);
        return;
    }
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp", .{path});
    defer alloc.free(tmp_path);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    // The Storage-backed branch above creates the generation directory before
    // writing into it (`files.createDirPath`). A fresh shadow candidate's
    // directory may not exist yet on this plain-filesystem path either -- a
    // brand-new replica's first repair quantum reaches this manifest write
    // before anything else has created `index_path`. Without this, createFile
    // fails ENOENT every attempt and the durable repair intent can never
    // leave the generation it just finished building.
    try fs_paths.createDirPathPortable(io, index_path);
    {
        var file = try fs_paths.createFilePortable(io, tmp_path, .{ .truncate = true });
        defer file.close(io);
        var writer_buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &writer_buffer);
        try writer.interface.writeAll(raw);
        try writer.end();
        try file.sync(io);
    }
    std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), path, io) catch |err| {
        std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
        return err;
    };
    try fs_paths.syncDirPortable(io, index_path);
}

pub fn load(alloc: Allocator, index_path: []const u8) !Manifest {
    return loadWithStorage(.fixture(), alloc, index_path);
}

pub fn loadWithStorage(context: Context, alloc: Allocator, index_path: []const u8) !Manifest {
    const path = try manifestPathAlloc(alloc, index_path);
    defer alloc.free(path);
    const raw = if (context.files) |files|
        try files.readFileAlloc(alloc, path, max_manifest_bytes)
    else
        try readLocalManifestAlloc(alloc, path);
    defer alloc.free(raw);
    return decodeWithContext(context, alloc, index_path, raw);
}

/// Verify an already pinned read without reopening the path during an audit.
pub fn decodeWithContext(context: Context, alloc: Allocator, index_path: []const u8, raw: []const u8) !Manifest {
    if (raw.len > max_manifest_bytes) return error.InvalidIndexGenerationManifest;
    var scope = try context.derive(index_path);
    if (scope) |*key| {
        defer key.deinit();
        const plain = frame.open(alloc, key, raw) catch |err| switch (err) {
            error.InvalidManifest, error.LsmProtectionModeMismatch, error.AuthenticationFailed => return error.InvalidIndexGenerationManifest,
            else => return err,
        };
        defer alloc.free(plain);
        defer std.crypto.secureZero(u8, plain);
        var manifest = try decode(alloc, plain);
        errdefer manifest.deinit(alloc);
        if (!std.mem.eql(u8, manifest.index_name, std.fs.path.basename(index_path)))
            return error.InvalidIndexGenerationManifest;
        return manifest;
    }
    return try decode(alloc, raw);
}

/// WebAssembly builds have no local filesystem; they always pass `Storage`.
fn readLocalManifestAlloc(alloc: Allocator, path: []const u8) ![]u8 {
    if (comptime @import("builtin").cpu.arch.isWasm()) {
        return error.Unsupported;
    } else {
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        return try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_manifest_bytes));
    }
}

pub fn validateReady(
    alloc: Allocator,
    index_path: []const u8,
    expected_generation_id: ?u128,
    expected_index_name: []const u8,
    expected_config_hash: u64,
) !u64 {
    return validateReadyWithStorage(.fixture(), alloc, index_path, expected_generation_id, expected_index_name, expected_config_hash);
}

pub fn validateReadyWithStorage(
    context: Context,
    alloc: Allocator,
    index_path: []const u8,
    expected_generation_id: ?u128,
    expected_index_name: []const u8,
    expected_config_hash: u64,
) !u64 {
    var manifest = try loadReadyWithStorage(
        context,
        alloc,
        index_path,
        expected_generation_id,
        expected_index_name,
        expected_config_hash,
    );
    defer manifest.deinit(alloc);
    return manifest.ready_applied_sequence;
}

/// Return the authenticated format and source cut from the same read that
/// certified the identity. The caller owns the returned manifest.
pub fn loadReadyWithStorage(
    context: Context,
    alloc: Allocator,
    index_path: []const u8,
    expected_generation_id: ?u128,
    expected_index_name: []const u8,
    expected_config_hash: u64,
) !Manifest {
    var manifest = try loadNamedWithStorage(context, alloc, index_path, expected_index_name);
    errdefer manifest.deinit(alloc);
    if (expected_generation_id) |generation_id| {
        if (manifest.generation_id != generation_id) return error.IndexGenerationManifestMismatch;
    }
    if (manifest.config_hash != expected_config_hash) return error.IndexGenerationManifestMismatch;
    return manifest;
}

/// Active-root selection checks the policy binding on this same read.
/// New candidates always require an exact definition via loadReadyWithStorage.
pub fn loadNamedWithStorage(context: Context, alloc: Allocator, index_path: []const u8, expected_index_name: []const u8) !Manifest {
    var manifest = loadWithStorage(context, alloc, index_path) catch |err| switch (err) {
        error.FileTooBig, error.StreamTooLong => return error.InvalidIndexGenerationManifest,
        else => return err,
    };
    errdefer manifest.deinit(alloc);
    if (!std.mem.eql(u8, manifest.index_name, expected_index_name)) return error.IndexGenerationManifestMismatch;
    return manifest;
}

pub fn certifyReady(
    alloc: Allocator,
    index_path: []const u8,
    expected_generation_id: ?u128,
    expected_index_name: []const u8,
    expected_config_hash: u64,
) !ReadyCertification {
    return certifyReadyWithStorage(.fixture(), alloc, index_path, expected_generation_id, expected_index_name, expected_config_hash);
}

pub fn certifyReadyWithStorage(
    context: Context,
    alloc: Allocator,
    index_path: []const u8,
    expected_generation_id: ?u128,
    expected_index_name: []const u8,
    expected_config_hash: u64,
) !ReadyCertification {
    const sequence = validateReadyWithStorage(
        context,
        alloc,
        index_path,
        expected_generation_id,
        expected_index_name,
        expected_config_hash,
    ) catch |err| switch (err) {
        error.FileNotFound => return .missing,
        error.InvalidIndexGenerationManifest => return .invalid,
        error.IndexGenerationManifestMismatch => return .identity_mismatch,
        else => return err,
    };
    return .{ .ready = sequence };
}

fn manifestPathAlloc(alloc: Allocator, index_path: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}/{s}", .{ index_path, file_name });
}

fn encode(
    alloc: Allocator,
    generation_id: u128,
    index_name: []const u8,
    config_hash: u64,
    sequence: u64,
    physical_format: PhysicalFormat,
) ![]u8 {
    return encodeForVersion(
        alloc,
        generation_id,
        index_name,
        config_hash,
        sequence,
        physical_format,
        version,
    );
}

fn encodeForVersion(
    alloc: Allocator,
    generation_id: u128,
    index_name: []const u8,
    config_hash: u64,
    sequence: u64,
    physical_format: PhysicalFormat,
    record_version: u32,
) ![]u8 {
    if (record_version != legacy_version and record_version != version) {
        return error.InvalidIndexGenerationManifest;
    }
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, magic);
    try appendInt(alloc, &out, u32, record_version);
    try appendInt(alloc, &out, u128, generation_id);
    try appendInt(alloc, &out, u64, config_hash);
    try appendInt(alloc, &out, u64, sequence);
    if (record_version >= version) {
        try appendInt(alloc, &out, u16, @backingInt(physical_format));
    }
    try appendInt(alloc, &out, u32, @intCast(index_name.len));
    try out.appendSlice(alloc, index_name);
    try appendInt(alloc, &out, u32, Crc32.hash(out.items));
    return try out.toOwnedSlice(alloc);
}

fn decode(alloc: Allocator, raw: []const u8) !Manifest {
    if (raw.len < magic.len + 4 + 16 + 8 + 8 + 4 + 4 or !std.mem.eql(u8, raw[0..magic.len], magic)) {
        return error.InvalidIndexGenerationManifest;
    }
    const payload_end = raw.len - 4;
    if (Crc32.hash(raw[0..payload_end]) != std.mem.readInt(u32, raw[payload_end..][0..4], .little)) {
        return error.InvalidIndexGenerationManifest;
    }
    var pos: usize = magic.len;
    const record_version = try readInt(raw[0..payload_end], &pos, u32);
    if (record_version != legacy_version and record_version != version) return error.InvalidIndexGenerationManifest;
    const generation_id = try readInt(raw[0..payload_end], &pos, u128);
    const config_hash = try readInt(raw[0..payload_end], &pos, u64);
    const sequence = try readInt(raw[0..payload_end], &pos, u64);
    const physical_format: PhysicalFormat = if (record_version >= version) switch (try readInt(
        raw[0..payload_end],
        &pos,
        u16,
    )) {
        @backingInt(PhysicalFormat.legacy_lsm) => .legacy_lsm,
        @backingInt(PhysicalFormat.dense_native_v2) => .dense_native_v2,
        else => return error.InvalidIndexGenerationManifest,
    } else .legacy_lsm;
    const name_len = try readInt(raw[0..payload_end], &pos, u32);
    if (generation_id == 0 or name_len == 0 or name_len > max_index_name_bytes or pos + name_len != payload_end) {
        return error.InvalidIndexGenerationManifest;
    }
    return .{
        .generation_id = generation_id,
        .config_hash = config_hash,
        .ready_applied_sequence = sequence,
        .physical_format = physical_format,
        .index_name = try alloc.dupe(u8, raw[pos .. pos + name_len]),
    };
}

fn appendInt(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), comptime T: type, value: T) !void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    try out.appendSlice(alloc, &bytes);
}

fn readInt(raw: []const u8, pos: *usize, comptime T: type) !T {
    if (pos.* + @sizeOf(T) > raw.len) return error.InvalidIndexGenerationManifest;
    const value = std.mem.readInt(T, raw[pos.*..][0..@sizeOf(T)], .little);
    pos.* += @sizeOf(T);
    return value;
}

test "index generation manifest is durable and fenced by identity" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    try writeReady(alloc, path, 91, "dense_idx", 44, 123);
    try std.testing.expectEqual(@as(u64, 123), try validateReady(alloc, path, 91, "dense_idx", 44));
    try std.testing.expectError(error.IndexGenerationManifestMismatch, validateReady(alloc, path, 92, "dense_idx", 44));
    try std.testing.expectError(error.IndexGenerationManifestMismatch, validateReady(alloc, path, 91, "other", 44));

    const mismatched = try certifyReady(alloc, path, 92, "dense_idx", 44);
    try std.testing.expectEqual(ReadyCertification.identity_mismatch, std.meta.activeTag(mismatched));
    const manifest_path = try manifestPathAlloc(alloc, path);
    defer alloc.free(manifest_path);
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{
        .sub_path = manifest_path,
        .data = "invalid",
    });
    const invalid = try certifyReady(alloc, path, 91, "dense_idx", 44);
    try std.testing.expectEqual(ReadyCertification.invalid, std.meta.activeTag(invalid));
    try std.Io.Dir.cwd().deleteFile(std.testing.io, manifest_path);
    const missing = try certifyReady(alloc, path, 91, "dense_idx", 44);
    try std.testing.expectEqual(ReadyCertification.missing, std.meta.activeTag(missing));
}

test "index generation manifest write creates its own directory tree (regression)" {
    // A fresh shadow candidate whose corpus produced no physical segment
    // files yet (e.g. a replica catching up a nearly-empty full-text index)
    // reaches this manifest write as the very first thing ever written into
    // its generation directory. The plain-filesystem path (no Storage
    // abstraction) must create that directory itself, exactly like the
    // Storage-backed branch already does with `files.createDirPath`, or
    // `createFile` fails ENOENT every single repair attempt and the durable
    // repair intent can never leave `catching_up`.
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(
        &path_buffer,
        ".zig-cache/tmp/{s}/repair-shadow-1/indexes/full_text_idx",
        .{tmp.sub_path},
    );
    try writeReadyForPhysicalFormat(alloc, path, 91, "full_text_idx", 44, 123, .legacy_lsm);
    try std.testing.expectEqual(@as(u64, 123), try validateReady(alloc, path, 91, "full_text_idx", 44));
}

test "index generation manifest identifies native physical generations" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    try writeReadyForPhysicalFormat(alloc, path, 92, "dense_idx", 45, 124, .dense_native_v2);
    var manifest = try load(alloc, path);
    defer manifest.deinit(alloc);
    try std.testing.expectEqual(PhysicalFormat.dense_native_v2, manifest.physical_format);
}

test "index generation manifest decodes legacy v1 as LSM physical format" {
    const alloc = std.testing.allocator;
    const raw = try encodeForVersion(alloc, 93, "old_dense_idx", 46, 125, .legacy_lsm, legacy_version);
    defer alloc.free(raw);
    var manifest = try decode(alloc, raw);
    defer manifest.deinit(alloc);
    try std.testing.expectEqual(PhysicalFormat.legacy_lsm, manifest.physical_format);
    try std.testing.expectEqual(@as(u64, 125), manifest.ready_applied_sequence);
}

test "index generation manifest external storage preserves certification (#1210)" {
    const alloc = std.testing.allocator;
    var files = @import("../../lsm_backend/mod.zig").MemoryStorage.init(alloc);
    defer files.deinit();
    const path = "/virtual/shadow/indexes/img";
    try writeReadyForPhysicalFormatWithStorage(.{ .files = files.storage(), .parent = null }, alloc, path, 91, "img", 44, 123, .dense_native_v2);
    try std.testing.expectEqual(@as(u64, 123), try validateReadyWithStorage(.{ .files = files.storage(), .parent = null }, alloc, path, 91, "img", 44));
    try std.testing.expectError(error.IndexGenerationManifestMismatch, validateReadyWithStorage(.{ .files = files.storage(), .parent = null }, alloc, path, 92, "img", 44));
    const manifest_path = try manifestPathAlloc(alloc, path);
    defer alloc.free(manifest_path);
    const raw = try files.storage().readFileAlloc(alloc, manifest_path, max_manifest_bytes);
    defer alloc.free(raw);
    raw[0] ^= 1;
    try files.storage().writeFileAbsolute(manifest_path, raw);
    try std.testing.expectError(error.InvalidIndexGenerationManifest, validateReadyWithStorage(.{ .files = files.storage(), .parent = null }, alloc, path, 91, "img", 44));
}

test "index generation manifest inherits directory protection through staging and publication" {
    const a = std.testing.allocator;
    var files = @import("../../lsm_backend/mod.zig").MemoryStorage.init(a);
    defer files.deinit();
    const storage = files.storage();
    var parent = Protection.initForDirectory(std.testing.io, &@splat(1), @splat(2));
    defer parent.deinit();
    var other = Protection.initForDirectory(std.testing.io, &@splat(1), @splat(3));
    defer other.deinit();
    const context = Context{ .files = storage, .parent = &parent };
    const name = "sensitive-index-identifier";
    const path = "/db/.repair-shadow-42/indexes/" ++ name;
    const canonical = "/db/indexes/" ++ name;
    const target = path ++ "/" ++ file_name;
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, writeReadyForPhysicalFormatWithStorage(context, a, path, 42, name, 44, 123, .dense_native_v2));
    try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(a, target, max_manifest_bytes));
    parent.index_format = .graph;
    other.index_format = .graph;
    for ([_]@import("../../lsm_backend/wal_cipher.zig").Suite{.aes256_gcm}) |suite| {
        parent.setWriteSuite(suite);
        var staging = context;
        staging.publication_path = path;
        try writeReadyForPhysicalFormatWithStorage(staging, a, canonical, 42, name, 44, 123, .dense_native_v2);
        const wire = try storage.readFileAlloc(a, canonical ++ "/" ++ file_name, max_manifest_bytes);
        defer a.free(wire);
        try std.testing.expectEqual(suite == .aes256_gcm, frame.isAesVersion(frame.version(wire)));
        try std.testing.expect(std.mem.indexOf(u8, wire, name) == null);
        try std.testing.expect(!std.mem.startsWith(u8, wire, magic));
        try storage.createDirPath(path);
        try storage.writeFileAbsolute(target, wire);
        try std.testing.expectEqual(@as(u64, 123), try validateReadyWithStorage(context, a, path, 42, name, 44));
        try std.testing.expectError(error.IndexGenerationManifestMismatch, validateReadyWithStorage(context, a, path, 43, name, 44));
        try std.testing.expectError(error.InvalidIndexGenerationManifest, loadWithStorage(.{ .files = storage, .parent = &other }, a, path));
        for ([_][]const u8{ "/db/.repair-shadow-43/indexes/" ++ name, "/db/.repair-shadow-42/indexes/other" }) |sibling| {
            try storage.createDirPath(sibling);
            const sibling_path = try manifestPathAlloc(a, sibling);
            defer a.free(sibling_path);
            try storage.writeFileAbsolute(sibling_path, wire);
            try std.testing.expectError(error.InvalidIndexGenerationManifest, loadWithStorage(context, a, sibling));
        }
        wire[wire.len - 1] ^= 1;
        try storage.writeFileAbsolute(target, wire);
        try std.testing.expectError(error.InvalidIndexGenerationManifest, loadWithStorage(context, a, path));
        try writeReadyForPhysicalFormatWithStorage(.{ .files = storage, .parent = null }, a, path, 42, name, 44, 123, .dense_native_v2);
        try std.testing.expectError(error.InvalidIndexGenerationManifest, validateReadyWithStorage(context, a, path, 42, name, 44));
    }
}

test "index generation manifest rejects protected staging and receipt identity mismatches" {
    const a = std.testing.allocator;
    var files = @import("../../lsm_backend/mod.zig").MemoryStorage.init(a);
    defer files.deinit();
    const storage = files.storage();
    var parent = Protection.initForDirectory(std.testing.io, &@splat(1), @splat(2));
    defer parent.deinit();
    parent.index_format = .graph;
    const context = Context{ .files = storage, .parent = &parent };
    const canonical = "/db/indexes/people";
    const target = "/db/.repair-shadow-42/indexes/people";
    const write = writeReadyForPhysicalFormatWithStorage;
    try std.testing.expectError(error.InvalidIndexGenerationManifest, write(context, a, target, 42, "other", 44, 123, .legacy_lsm));
    try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(a, target ++ "/" ++ file_name, max_manifest_bytes));
    var staged = context;
    for ([_][]const u8{ "/db/.repair-shadow-42/indexes/other", "/db/.repair-shadow-/indexes/people", "/db/other/indexes/people" }) |invalid| {
        staged.publication_path = invalid;
        try std.testing.expectError(error.InvalidIndexGenerationManifest, write(staged, a, canonical, 42, "people", 44, 123, .dense_native_v2));
        try std.testing.expectError(error.FileNotFound, storage.readFileAlloc(a, canonical ++ "/" ++ file_name, max_manifest_bytes));
    }

    // A reader must reject inconsistent authenticated bytes even when the
    // caller (such as an inventory scan) did not supply an expected name.
    var key = (try context.derive(target)).?;
    defer key.deinit();
    const plain = try encode(a, 42, "other", 44, 123, .dense_native_v2);
    defer a.free(plain);
    const sealed = try frame.seal(a, &key, plain);
    defer a.free(sealed);
    try std.testing.expectError(error.InvalidIndexGenerationManifest, decodeWithContext(context, a, target, sealed));
}
