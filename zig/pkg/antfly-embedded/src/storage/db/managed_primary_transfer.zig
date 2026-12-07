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

//! Republish the exact immutable primary image under a fresh directory key.
//! The source is the sealed primary-lsm subtree, already checked against the
//! transport's inventory. The caller owns the surrounding snapshot lineage.
const std = @import("std");
const keys = @import("../../common/directory_key.zig");
const wal = @import("../lsm_backend/wal_cipher.zig");
const checkpoint = @import("../lsm_backend/wal_checkpoint.zig");
const cipher = @import("../lsm_backend/run_cipher.zig");
const repository = @import("../lsm_backend/repository.zig");
const manifest = @import("../lsm/manifest.zig");
const generation = @import("generation_lifecycle.zig");
const Cancellation = @import("antfly_cancellation").CancellationToken;
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;

fn readControl(a: Allocator, io: std.Io, dir: Dir, name: []const u8, limit: usize) ![]u8 {
    const file = try dir.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size == 0 or stat.size > limit) return error.InvalidNativeCheckpoint;
    const bytes = try a.alloc(u8, @intCast(stat.size));
    errdefer a.free(bytes);
    if (try file.readPositionalAll(io, bytes, 0) != bytes.len) return error.InvalidNativeCheckpoint;
    return bytes;
}

fn loadManifest(a: Allocator, io: std.Io, source: Dir, protection: *const wal.Protection) !manifest.BorrowedManifest {
    const encoded = try readControl(a, io, source, "manifest.bin", checkpoint.max_manifest_bytes);
    defer a.free(encoded);
    if (checkpoint.version(encoded) != checkpoint.managed_directory_version) return error.InvalidNativeCheckpoint;
    const raw = try checkpoint.open(a, protection, encoded);
    errdefer {
        std.crypto.secureZero(u8, raw);
        a.free(raw);
    }
    // Native pins export a complete manifest, without journal edits or GC.
    if (!std.mem.startsWith(u8, raw, manifest.magic)) return error.InvalidNativeCheckpoint;
    return manifest.decodeBorrowedOwnedAlloc(a, raw);
}

fn checkSourceLayout(io: std.Io, source: Dir) !void {
    var it = source.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind == .directory and std.mem.eql(u8, entry.name, "runs")) continue;
        if (entry.kind == .file) {
            // A reader of a sealed cut may already have created its lock files.
            for ([_][]const u8{ keys.basename, "manifest.bin", "wal.lock", "writer.lock" }) |name| {
                if (std.mem.eql(u8, entry.name, name)) break;
            } else return error.InvalidNativeCheckpoint;
        } else return error.InvalidNativeCheckpoint;
    }
}

fn readRange(ptr: *anyopaque, offset: u64, bytes: []u8) anyerror!void {
    const reader: *std.Io.File.Reader = @ptrCast(@alignCast(ptr));
    try reader.seekTo(offset);
    try reader.interface.readSliceAll(bytes);
}

fn releaseBorrowedReader(_: *anyopaque) void {}

fn copyRuns(a: Allocator, io: std.Io, source: Dir, target: Dir, parsed: *const manifest.BorrowedManifest, old: *const cipher.Protection, fresh: *const cipher.Protection, cancellation: Cancellation) !void {
    try target.createDir(io, "runs", .default_dir);
    const inputs = source.openDir(io, "runs", .{ .iterate = true, .follow_symlinks = false }) catch |err| {
        if (err == error.FileNotFound and parsed.runs.len == 0) return;
        return err;
    };
    defer inputs.close(io);
    var it = inputs.iterate();
    var count: usize = 0;
    while (try it.next(io)) |entry| {
        try cancellation.check();
        if (entry.kind != .file or count == parsed.runs.len) return error.InvalidNativeCheckpoint;
        count += 1;
    }
    if (count != parsed.runs.len) return error.InvalidNativeCheckpoint;
    if (count == 0) return;
    const outputs = try target.openDir(io, "runs", .{});
    defer outputs.close(io);
    const writer = try a.create(cipher.Writer);
    defer a.destroy(writer);
    // The cipher opens the footer once, then reads contiguous pages. Keep
    // ciphertext input batched and memory bounded even on filesystems without mmap.
    const read_buffer = try a.alloc(u8, cipher.batch_blocks * cipher.block_len);
    defer a.free(read_buffer);
    for (parsed.runs) |run| {
        try cancellation.check();
        if (run.id == 0 or run.id >= parsed.next_run_id) return error.InvalidNativeCheckpoint;
        // Only authenticated numerical IDs select files under this directory.
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d}.tbl", .{run.id});
        const input = try inputs.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
        defer input.close(io);
        const stat = try input.stat(io);
        if (stat.kind != .file or stat.size == 0) return error.InvalidNativeCheckpoint;
        try repository.validateManifestRunPhysicalSize(run.size_bytes, stat.size);
        var file_reader = input.reader(io, read_buffer);
        var reader = try cipher.Reader.open(.{ .ranges = .{ .ptr = &file_reader, .length = stat.size, .read_into = readRange, .close = releaseBorrowedReader } }, old, run.id);
        defer reader.deinit();
        const file = try outputs.createFile(io, name, .{ .exclusive = true });
        defer file.close(io);
        var dest = file.writer(io, &.{});
        try writer.reencrypt(&reader, &dest.interface, fresh, run.id, cancellation);
        try dest.end();
    }
}

/// Populate an empty private directory. Its enclosing generation owner must
/// discard it on failure and seal both the current and frozen cuts together.
pub fn writeUnpublished(a: Allocator, io: std.Io, source: Dir, source_key: keys.Managed, output: Dir, destination_key: keys.Managed, cancellation: Cancellation) !void {
    try cancellation.check();
    if (std.mem.eql(u8, source_key.owner, destination_key.owner)) return error.LsmSplitRequiresDistinctStore;
    var entries = output.iterate();
    if (try entries.next(io) != null) return error.InvalidNativeCheckpointDestination;
    try checkSourceLayout(io, source);
    const envelope = try readControl(a, io, source, keys.basename, keys.max_envelope_bytes);
    defer a.free(envelope);
    var current = try keys.open(a, source_key, envelope);
    defer current.deinit();
    var old = wal.Protection.initForManaged(io, &current);
    defer old.deinit();
    var parsed = try loadManifest(a, io, source, &old);
    defer {
        std.crypto.secureZero(u8, parsed.raw);
        parsed.deinit(a);
    }
    if (parsed.obsolete_paths.len != 0 or parsed.next_run_id == 0) return error.InvalidNativeCheckpoint;

    var next = try keys.Material.create(destination_key.io);
    defer next.deinit();
    next.protect_text_indexes = destination_key.protect_text_indexes;
    next.protect_sparse_indexes = destination_key.protect_sparse_indexes;
    if (std.crypto.timing_safe.eql([32]u8, next.key, current.key) or std.mem.eql(u8, &next.store_id, &current.store_id)) return error.InvalidNativeCheckpointDestination;
    const wrapped = try next.wrap(a, destination_key.io, destination_key);
    defer a.free(wrapped);
    var verified = try keys.open(a, destination_key, wrapped);
    defer verified.deinit();
    if (!std.crypto.timing_safe.eql([32]u8, next.key, verified.key) or !std.mem.eql(u8, &next.store_id, &verified.store_id)) return error.AuthenticationFailed;
    var fresh = wal.Protection.initForManaged(destination_key.io, &verified);
    defer fresh.deinit();
    const sealed = try checkpoint.seal(a, &fresh, parsed.raw);
    defer a.free(sealed);

    try copyRuns(a, io, source, output, &parsed, &old.runs.?, &fresh.runs.?, cancellation);
    try output.writeFile(io, .{ .sub_path = keys.basename, .data = wrapped });
    try output.writeFile(io, .{ .sub_path = "manifest.bin", .data = sealed });
    try cancellation.check();
}

/// The destination parent must exist. Publication refuses an existing
/// destination and uses the normal recoverable generation transition. The
/// owner-supplied key providers must outlive this synchronous operation.
pub fn republish(a: Allocator, io: std.Io, source_root: []const u8, source_key: keys.Managed, destination_root: []const u8, destination_key: keys.Managed, cancellation: Cancellation) !void {
    try cancellation.check();
    const source = try Dir.cwd().openDir(io, source_root, .{ .iterate = true, .follow_symlinks = false });
    defer source.close(io);
    const source_path = try source.realPathFileAlloc(io, ".", a);
    defer a.free(source_path);
    const dest_parent = try Dir.cwd().realPathFileAlloc(io, std.fs.path.dirname(destination_root) orelse ".", a);
    defer a.free(dest_parent);
    if (std.mem.eql(u8, source_path, dest_parent) or (std.mem.startsWith(u8, dest_parent, source_path) and dest_parent.len > source_path.len and std.fs.path.isSep(dest_parent[source_path.len]))) return error.InvalidNativeCheckpointDestination;

    var transition = try generation.beginProcessExclusiveWithIo(destination_root, io);
    defer transition.deinit();
    try transition.reconcilePublished();
    if (Dir.cwd().statFile(io, destination_root, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;

    var stage = try transition.beginStaging();
    defer stage.deinit();
    {
        const output = try Dir.cwd().openDir(io, stage.path(), .{ .iterate = true });
        defer output.close(io);
        try writeUnpublished(a, io, source, source_key, output, destination_key, cancellation);
    }
    if (try stage.publishNew() != .durable) return error.DurabilityOutcomeUnknown;
}
