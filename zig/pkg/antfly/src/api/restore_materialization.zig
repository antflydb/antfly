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

//! Durable, bounded source materialization. Only manifest-declared primary and
//! catalog files are needed to decode rows; fresh targets rebuild projections.
const std = @import("std");
const backups = @import("backups.zig");
const native = @import("antfly_local_sources").storage_db_native_backup;
const fs = @import("antfly_runtime_fs").fs_paths;
const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
const Sha = std.crypto.hash.sha2.Sha256;
pub const chunk_bytes = 8 * 1024 * 1024;
/// Each range is durable before the next is applied, so a step that runs out of
/// time keeps most of what it fetched.
const range_bytes = 2 * 1024 * 1024;
const max_step_ranges = 32;

const Checkpoint = struct {
    version: u8 = 1,
    scope: staging.Digest,
    file: usize = 0,
    offset: u64 = 0,
    hash_words: [8]u32 = Sha.init(.{}).s,
    hash_tail: [64]u8 = @splat(0),
    hash_tail_len: u8 = 0,
    pub fn jsonStringify(self: @This(), jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }
    fn hash(self: Checkpoint) !Sha {
        if (self.version != 1 or self.hash_tail_len >= 64 or self.offset % 64 != self.hash_tail_len) return error.InvalidRestoreSourceCheckpoint;
        return .{ .s = self.hash_words, .buf = self.hash_tail, .buf_len = self.hash_tail_len, .total_len = self.offset };
    }
    fn setHash(self: *Checkpoint, value: Sha) void {
        self.hash_words = value.s;
        self.hash_tail = @splat(0);
        @memcpy(self.hash_tail[0..value.buf_len], value.buf[0..value.buf_len]);
        self.hash_tail_len = value.buf_len;
        self.offset = value.total_len;
    }
};

fn writeAtomic(alloc: std.mem.Allocator, io: std.Io, path: []const u8, bytes: []const u8) !void {
    const temp = try std.fmt.allocPrint(alloc, "{s}.next", .{path});
    defer alloc.free(temp);
    _ = try native.writeFileDurable(io, temp, bytes);
    try std.Io.Dir.rename(.cwd(), temp, .cwd(), path, io);
    try fs.syncDirPortable(io, std.fs.path.dirname(path).?);
}

fn save(alloc: std.mem.Allocator, io: std.Io, root: []const u8, checkpoint: Checkpoint) !void {
    const raw = try std.json.Stringify.valueAlloc(alloc, checkpoint, .{});
    defer alloc.free(raw);
    const encoded = try alloc.alloc(u8, raw.len + 32);
    defer alloc.free(encoded);
    @memcpy(encoded[0..raw.len], raw);
    @memcpy(encoded[raw.len..], &staging.digest(raw));
    const temp = try std.fmt.allocPrint(alloc, "{s}/progress.next", .{root});
    defer alloc.free(temp);
    const path = try std.fmt.allocPrint(alloc, "{s}/progress", .{root});
    defer alloc.free(path);
    _ = try native.writeFileDurable(io, temp, encoded);
    try std.Io.Dir.rename(.cwd(), temp, .cwd(), path, io);
    try fs.syncDirPortable(io, root);
}

/// The ranges one step fetches, in the order it applies them.
const Plan = struct {
    ranges: [max_step_ranges]backups.RangeRead = undefined,
    /// Position of each range's file in the manifest.
    files: [max_step_ranges]usize = undefined,
    len: usize = 0,
    remaining: usize,
    max_range: usize = range_bytes,

    /// Splitting a range only pays when the parts are fetched in parallel.
    fn init(location: *const backups.BackupLocation, byte_budget: usize) Plan {
        return .{ .remaining = byte_budget, .max_range = if (location.* == .file) chunk_bytes else range_bytes };
    }

    /// Plans the next range of a file that is durable up to `offset`. Returns
    /// false when the file is fully planned or the step is full.
    fn add(self: *Plan, file: usize, path: []const u8, size: u64, offset: u64) bool {
        var start = offset;
        if (self.len > 0 and self.files[self.len - 1] == file) {
            const last = self.ranges[self.len - 1];
            start = last.offset + last.length;
            if (start == size) return false;
        }
        if (self.remaining == 0 or self.len == max_step_ranges) return false;
        const length = @min(size - start, self.remaining, self.max_range);
        self.ranges[self.len] = .{ .relative_path = path, .file_size = size, .offset = start, .length = length };
        self.files[self.len] = file;
        self.len += 1;
        self.remaining -= @intCast(length);
        return true;
    }

    /// Whether the last planned range completes this file.
    fn completes(self: *const Plan, file: usize) bool {
        if (self.len == 0 or self.files[self.len - 1] != file) return false;
        const last = self.ranges[self.len - 1];
        return last.offset + last.length == last.file_size;
    }
};

test "restore materialization plans bounded ranges across files" {
    const mib = 1024 * 1024;
    var plan: Plan = .{ .remaining = chunk_bytes };
    while (plan.add(0, "a", 5 * mib, mib)) {}
    try std.testing.expect(plan.completes(0));
    while (plan.add(1, "empty", 0, 0)) {}
    try std.testing.expect(plan.completes(1));
    while (plan.add(2, "b", 9 * mib, 0)) {}
    try std.testing.expect(!plan.completes(2));
    const expected = [_]struct { usize, u64, u64 }{ .{ 0, mib, 2 * mib }, .{ 0, 3 * mib, 2 * mib }, .{ 1, 0, 0 }, .{ 2, 0, 2 * mib }, .{ 2, 2 * mib, 2 * mib } };
    try std.testing.expectEqual(expected.len, plan.len);
    for (expected, plan.files[0..plan.len], plan.ranges[0..plan.len]) |want, file, range| {
        try std.testing.expectEqual(want[0], file);
        try std.testing.expectEqual(want[1], range.offset);
        try std.testing.expectEqual(want[2], range.length);
    }
}

test "restore materialization resumes a remote archive and rejects changed bytes" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const object_storage = @import("antfly_local_sources").storage_object_storage;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const body = try alloc.alloc(u8, 5 * 1024 * 1024 + 3);
    defer alloc.free(body);
    for (body, 0..) |*byte, index| byte.* = @truncate(index / 251);

    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var location: backups.BackupLocation = .{ .remote = try @import("antfly_local_sources").api_local_backups.RemoteBackupStore.initWithClient(alloc, memory.client(), "bucket", "backups") };
    defer location.deinit(alloc);
    const client = &location.remote.client;
    try client.makeBucket("bucket");
    var stored = try client.putObject("bucket", "backups/snap.afb", body, .{});
    stored.deinit(alloc);

    var source: @import("../metadata/restore_staging.zig").SourceArtifact = .{
        .target_group_id = 1,
        .source_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .format = .portable,
        .snapshot_path = "snap.afb",
        .artifact_size_bytes = body.len,
        .artifact_sha256 = undefined,
        .repository_schema_digest = @splat(4),
    };
    Sha.hash(body, &source.artifact_sha256, .{});
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = source.artifact_sha256,
        .source_descriptor_digest = try source.digest(alloc),
        .source_namespace = source.source_namespace,
        .target_namespace = .{ .table_id = 2, .shard_id = 2, .range_id = 2 },
        .target_schema_digest = @splat(3),
    };
    const range: @import("antfly_local_sources").storage_docstore.ByteRange = .{ .start = "", .end = "" };
    const budget = 3 * 1024 * 1024;

    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/good", .{tmp.sub_path});
    defer alloc.free(root);
    for ([_]usize{ budget, body.len }) |durable| {
        try std.testing.expect(!try stepPortableWithBudget(alloc, io, &location, source, scope, range, root, .none, budget));
        const copied = try tmp.dir.readFileAlloc(io, "good/source.afb", alloc, .unlimited);
        defer alloc.free(copied);
        try std.testing.expectEqualSlices(u8, body[0..durable], copied);
    }

    // A replaced object of the same size fails the digest of the whole file,
    // and keeps failing.
    const bad_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/bad", .{tmp.sub_path});
    defer alloc.free(bad_root);
    try std.testing.expect(!try stepPortableWithBudget(alloc, io, &location, source, scope, range, bad_root, .none, budget));
    body[body.len - 1] ^= 1;
    stored = try client.putObject("bucket", "backups/snap.afb", body, .{});
    stored.deinit(alloc);
    for (0..2) |_| try std.testing.expectError(error.BackupArtifactIntegrityMismatch, stepPortableWithBudget(alloc, io, &location, source, scope, range, bad_root, .none, budget));
    // So does one of another size.
    stored = try client.putObject("bucket", "backups/snap.afb", body[1..], .{});
    stored.deinit(alloc);
    try std.testing.expectError(error.SourceFileChanged, stepPortableWithBudget(alloc, io, &location, source, scope, range, bad_root, .none, budget));
}

/// Returns a parsed, authenticated manifest only once all decoder files are
/// durable. Every unsuccessful slice retains its verified byte/hash prefix.
pub fn step(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !?native.LoadedManifest {
    return stepWithBudget(alloc, io, location, source, scope, root, cancellation, chunk_bytes);
}

/// Portable uses the identical durable SHA prefix as native objects, followed
/// by an atomic logical-object/row cursor inside a disposable LSM decoder.
pub fn stepPortableWithBudget(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange, root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !bool {
    if (byte_budget == 0 or byte_budget > chunk_bytes or source.format != .portable or !std.mem.eql(u8, &try source.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    if (@as(u8, @intFromBool(source.cohort_seal != null)) + @intFromBool(source.rewrite != null) + @intFromBool(source.repository_schema_digest != null) != 1) return error.RestoreSourceProofMissing;
    try cancellation.check();
    try fs.createDirPathPortable(io, root);
    const state_path = try std.fmt.allocPrint(alloc, "{s}/progress", .{root});
    defer alloc.free(state_path);
    const raw = native.readFileAlloc(alloc, io, state_path, 4096) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (raw) |bytes| alloc.free(bytes);
    var checkpoint: Checkpoint = .{ .scope = scope.digest() };
    if (raw) |bytes| {
        if (bytes.len < 32 or !std.mem.eql(u8, bytes[bytes.len - 32 ..], &staging.digest(bytes[0 .. bytes.len - 32]))) return error.InvalidRestoreSourceCheckpoint;
        var parsed = try std.json.parseFromSlice(Checkpoint, alloc, bytes[0 .. bytes.len - 32], .{});
        defer parsed.deinit();
        checkpoint = parsed.value;
        if (!std.mem.eql(u8, &checkpoint.scope, &scope.digest()) or checkpoint.file > 1 or checkpoint.offset > source.artifact_size_bytes) return error.InvalidRestoreSourceCheckpoint;
    }
    const artifact_path = try std.fmt.allocPrint(alloc, "{s}/source.afb", .{root});
    defer alloc.free(artifact_path);
    const artifact = try fs.createFilePortable(io, artifact_path, .{ .read = true, .truncate = false });
    defer artifact.close(io);
    if (checkpoint.file == 0) {
        if ((try artifact.stat(io)).size < checkpoint.offset) return error.InvalidRestoreSourceCheckpoint;
        const Apply = struct {
            alloc: std.mem.Allocator,
            io: std.Io,
            root: []const u8,
            source: *const @import("../metadata/restore_staging.zig").SourceArtifact,
            artifact: std.Io.File,
            checkpoint: *Checkpoint,

            pub fn consume(self: *const @This(), _: usize, bytes: []const u8) !void {
                const progress = self.checkpoint;
                var hash = try progress.hash();
                try self.artifact.writePositionalAll(self.io, bytes, progress.offset);
                hash.update(bytes);
                progress.setHash(hash);
                if (progress.offset == self.source.artifact_size_bytes) {
                    var digest: [32]u8 = undefined;
                    hash.final(&digest);
                    if (!std.mem.eql(u8, &digest, &self.source.artifact_sha256)) return error.BackupArtifactIntegrityMismatch;
                    try self.artifact.setLength(self.io, self.source.artifact_size_bytes);
                    progress.file = 1;
                }
                try self.artifact.sync(self.io);
                try fs.syncDirPortable(self.io, self.root);
                try save(self.alloc, self.io, self.root, progress.*);
            }
        };
        var plan: Plan = .init(location, byte_budget);
        while (plan.add(0, source.snapshot_path, source.artifact_size_bytes, checkpoint.offset)) {}
        const apply: Apply = .{ .alloc = alloc, .io = io, .root = root, .source = &source, .artifact = artifact, .checkpoint = &checkpoint };
        try backups.readRangesFromLocationUsingIo(alloc, io, location, plan.ranges[0..plan.len], cancellation, &apply);
        return false;
    }
    if (checkpoint.offset != source.artifact_size_bytes or (try artifact.stat(io)).size != source.artifact_size_bytes) return error.InvalidRestoreSourceCheckpoint;
    var finished_hash = try checkpoint.hash();
    var finished_digest: [32]u8 = undefined;
    finished_hash.final(&finished_digest);
    if (!std.mem.eql(u8, &finished_digest, &source.artifact_sha256)) return error.InvalidRestoreSourceCheckpoint;
    return stepPortableDecoder(alloc, io, artifact, source, scope, owner_range, root, cancellation);
}

/// Shared bounded logical import after either repository checksum verification
/// or the peer transport's exact immutable certificate verification.
pub fn stepPortableDecoder(alloc: std.mem.Allocator, io: std.Io, artifact: std.Io.File, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange, root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    try cancellation.check();
    if (source.format != .portable or (@as(u8, @intFromBool(source.cohort_seal != null)) + @intFromBool(source.rewrite != null) + @intFromBool(source.repository_schema_digest != null) != 1) or
        !std.mem.eql(u8, &try source.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    const decoder = @import("antfly_local_sources").storage_portable_decoder;
    const proof: decoder.Proof = if (source.rewrite) |rewrite| .{ .source_copy = .{
        .scope = rewrite.source_scope orelse return error.RestoreSourceProofMissing,
        .applied_index = rewrite.source_applied_index,
        .retained_start = rewrite.retained_start,
    } } else if (source.repository_schema_digest) |schema_digest| .{ .repository_snapshot = .{ .namespace = scope.source_namespace, .schema_digest = schema_digest, .artifact_digest = source.artifact_sha256 } } else .{ .cohort = .{ .seal = source.cohort_seal.?, .namespace = scope.source_namespace } };
    return decoder.step(alloc, io, artifact, .{ .proof = proof, .artifact_size = source.artifact_size_bytes, .scope = scope.digest(), .owner_range = owner_range, .root = root }, cancellation);
}

/// Portable archives intentionally omit routing metadata. Only a private,
/// disposable decoder reconstructs it from the target owner's authenticated
/// immutable plan/bootstrap. Persist before decoder publication; a replay may
/// confirm the same range but must never replace a different bound range.
pub fn bindPortableDecoderRange(alloc: std.mem.Allocator, store: *@import("antfly_local_sources").storage_docstore.DocStore, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange) !void {
    return @import("antfly_local_sources").storage_portable_decoder.bindRange(alloc, store, owner_range);
}

pub fn stepWithBudget(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !?native.LoadedManifest {
    if (byte_budget == 0 or byte_budget > chunk_bytes) return error.InvalidBackupRange;
    try cancellation.check();
    if (source.native_manifest_size_bytes == 0 or source.native_manifest_sha256.len != 64 or !std.mem.eql(u8, &try source.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    try fs.createDirPathPortable(io, root);
    const manifest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, native.manifest_file_name });
    defer alloc.free(manifest_path);
    const raw = native.readFileAlloc(alloc, io, manifest_path, native.max_manifest_bytes) catch |err| switch (err) {
        error.FileNotFound => blk: {
            const remote_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ source.snapshot_path, native.manifest_file_name });
            defer alloc.free(remote_path);
            const fetched = backups.readFileFromLocationUsingIoLimited(alloc, io, location, remote_path, native.max_manifest_bytes) catch |read_err| switch (read_err) {
                error.FileNotFound => return error.BackupArtifactMissing,
                else => return read_err,
            };
            errdefer alloc.free(fetched);
            var digest: [32]u8 = undefined;
            Sha.hash(fetched, &digest, .{});
            if (fetched.len != source.native_manifest_size_bytes or !std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), source.native_manifest_sha256)) return error.BackupArtifactIntegrityMismatch;
            try writeAtomic(alloc, io, manifest_path, fetched);
            break :blk fetched;
        },
        else => return err,
    };
    defer alloc.free(raw);
    var manifest_digest: [32]u8 = undefined;
    Sha.hash(raw, &manifest_digest, .{});
    if (raw.len != source.native_manifest_size_bytes or !std.mem.eql(u8, &std.fmt.bytesToHex(manifest_digest, .lower), source.native_manifest_sha256)) return error.BackupArtifactIntegrityMismatch;
    var loaded = try native.parseManifestBytes(alloc, raw);
    if (source.repository_schema_digest != null) {
        const origin = loaded.value().primary.origin orelse {
            loaded.deinit();
            return error.RestoreSourceProofMissing;
        };
        const namespace = origin.namespace orelse {
            loaded.deinit();
            return error.RestoreSourceProofMissing;
        };
        if (!namespace.eql(source.source_namespace)) {
            loaded.deinit();
            return error.BackupIntegrityFailure;
        }
    }
    var keep = false;
    defer if (!keep) loaded.deinit();
    if (source.cohort_seal) |seal| {
        const receipt_path = try std.fmt.allocPrint(alloc, "{s}/backup-seal-receipt.json", .{root});
        defer alloc.free(receipt_path);
        const receipt = native.readFileAlloc(alloc, io, receipt_path, 4096) catch |err| switch (err) {
            error.FileNotFound => blk: {
                const remote = try std.fmt.allocPrint(alloc, "{s}/backup-seal-receipt.json", .{source.snapshot_path});
                defer alloc.free(remote);
                const value = backups.readFileFromLocationUsingIoLimited(alloc, io, location, remote, 4096) catch |read_err| switch (read_err) {
                    error.FileNotFound => return error.BackupArtifactMissing,
                    else => return read_err,
                };
                errdefer alloc.free(value);
                try writeAtomic(alloc, io, receipt_path, value);
                break :blk value;
            },
            else => return err,
        };
        defer alloc.free(receipt);
        _ = try @import("antfly_local_sources").storage_db_native_backup_seal.exportedBytes(alloc, io, root, seal);
    }
    // Physical LSM checkpoints are independently readable. Logical backups
    // use the shared portable/logical importer, not an invented physical codec.
    if (!std.mem.eql(u8, loaded.value().primary.artifact_format, "antfly-lsm-checkpoint")) return error.UnsupportedBackupFormat;
    const checkpoint_path = try std.fmt.allocPrint(alloc, "{s}/progress", .{root});
    defer alloc.free(checkpoint_path);
    const encoded = native.readFileAlloc(alloc, io, checkpoint_path, 4096) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (encoded) |bytes| alloc.free(bytes);
    var checkpoint: Checkpoint = .{ .scope = scope.digest() };
    if (encoded) |bytes| {
        if (bytes.len < 32 or !std.mem.eql(u8, bytes[bytes.len - 32 ..], &staging.digest(bytes[0 .. bytes.len - 32]))) return error.InvalidRestoreSourceCheckpoint;
        var parsed = try std.json.parseFromSlice(Checkpoint, alloc, bytes[0 .. bytes.len - 32], .{});
        defer parsed.deinit();
        checkpoint = parsed.value;
        if (!std.mem.eql(u8, &checkpoint.scope, &scope.digest()) or checkpoint.file > loaded.value().artifacts.len) return error.InvalidRestoreSourceCheckpoint;
    }
    _ = try checkpoint.hash();
    if (checkpoint.file == loaded.value().artifacts.len and checkpoint.offset != 0) return error.InvalidRestoreSourceCheckpoint;
    const artifacts = loaded.value().artifacts;
    var paths = std.heap.ArenaAllocator.init(alloc);
    defer paths.deinit();
    var plan: Plan = .init(location, byte_budget);
    // Where the checkpoint stands once every planned range is applied.
    var end = checkpoint.file;
    while (end < artifacts.len and end - checkpoint.file < max_step_ranges) : (end += 1) {
        const artifact = artifacts[end];
        const offset = if (end == checkpoint.file) checkpoint.offset else 0;
        if (artifact.role == .projection or artifact.role == .shared_acceleration) {
            if (offset != 0) return error.InvalidRestoreSourceCheckpoint;
            continue;
        }
        if (offset > artifact.size_bytes) return error.InvalidRestoreSourceCheckpoint;
        const from = try std.fmt.allocPrint(paths.allocator(), "{s}/{s}", .{ source.snapshot_path, artifact.path });
        while (plan.add(end, from, artifact.size_bytes, offset)) {}
        if (!plan.completes(end)) break;
    }
    const Apply = struct {
        alloc: std.mem.Allocator,
        io: std.Io,
        root: []const u8,
        artifacts: []const native.Artifact,
        plan: *const Plan,
        checkpoint: *Checkpoint,

        pub fn consume(self: *const @This(), index: usize, bytes: []const u8) !void {
            // Skips the artifacts in between that this decoder does not need.
            self.checkpoint.file = self.plan.files[index];
            try applyNativeRange(self.alloc, self.io, self.root, self.artifacts[self.checkpoint.file], self.checkpoint, bytes);
        }
    };
    const apply: Apply = .{ .alloc = alloc, .io = io, .root = root, .artifacts = artifacts, .plan = &plan, .checkpoint = &checkpoint };
    try backups.readRangesFromLocationUsingIo(alloc, io, location, plan.ranges[0..plan.len], cancellation, &apply);
    if (checkpoint.file < end) checkpoint.file = end;
    if (end < artifacts.len) {
        try save(alloc, io, root, checkpoint);
        return null;
    }
    keep = true;
    return loaded;
}

/// Appends one range to its file and makes both the file and the progress durable.
fn applyNativeRange(alloc: std.mem.Allocator, io: std.Io, root: []const u8, artifact: native.Artifact, checkpoint: *Checkpoint, bytes: []const u8) !void {
    const destination = try std.fmt.allocPrint(alloc, "{s}/files/{s}", .{ root, artifact.install_path });
    defer alloc.free(destination);
    try fs.createDirPathPortable(io, std.fs.path.dirname(destination).?);
    const first_chunk = checkpoint.offset == 0;
    var hash = try checkpoint.hash();
    const file = try fs.createFilePortable(io, destination, .{ .truncate = false });
    defer file.close(io);
    if ((try file.stat(io)).size < checkpoint.offset) return error.InvalidRestoreSourceCheckpoint;
    try file.writePositionalAll(io, bytes, checkpoint.offset);
    hash.update(bytes);
    checkpoint.setHash(hash);
    if (checkpoint.offset == artifact.size_bytes) {
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        if (!std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), artifact.sha256)) return error.BackupArtifactIntegrityMismatch;
        try file.setLength(io, artifact.size_bytes);
        checkpoint.file += 1;
        checkpoint.setHash(Sha.init(.{}));
    }
    try file.sync(io);
    if (first_chunk) {
        // A durable progress record must never certify a file whose newly
        // created directory entry can disappear after a power loss.
        var parent = std.fs.path.dirname(destination).?;
        while (parent.len > root.len) {
            try fs.syncDirPortable(io, parent);
            parent = std.fs.path.dirname(parent) orelse return error.InvalidRestoreSourceCheckpoint;
        }
    }
    try save(alloc, io, root, checkpoint.*);
}

/// A deterministic existing-generation sibling survives loss of the worker
/// between the directory rename and publication. The cache root is already
/// scope-specific; the full digest additionally binds the durable stage name.
pub fn stagePath(alloc: std.mem.Allocator, live: []const u8, scope: staging.Scope) ![]u8 {
    return std.fmt.allocPrint(alloc, "{s}.restore-stage-0-{s}", .{ live, std.fmt.bytesToHex(scope.digest(), .lower) });
}

pub fn hasScope(alloc: std.mem.Allocator, io: std.Io, root: []const u8, scope: staging.Scope) !bool {
    const path = try std.fmt.allocPrint(alloc, "{s}/restore-source.scope", .{root});
    defer alloc.free(path);
    const bytes = native.readFileAlloc(alloc, io, path, 64) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    defer alloc.free(bytes);
    if (!std.mem.eql(u8, bytes, &scope.digest())) return error.RestoreStagingScopeChanged;
    return true;
}

/// All files and their parents were fsynced before progress advanced. The
/// decoder's scope marker certifies its one-time validation. Final installation
/// is therefore a directory rename, not O(number of files) hardlinks/resyncs.
pub fn installDurableTree(alloc: std.mem.Allocator, io: std.Io, root: []const u8, destination: []const u8, scope: staging.Scope) !void {
    if (try hasScope(alloc, io, destination, scope)) {
        try fs.syncDirPortable(io, root);
        try fs.syncDirPortable(io, std.fs.path.dirname(destination).?);
        return;
    }
    const files = try std.fmt.allocPrint(alloc, "{s}/files", .{root});
    defer alloc.free(files);
    if (!try hasScope(alloc, io, files, scope)) return error.InvalidRestoreSourceCheckpoint;
    try std.Io.Dir.rename(.cwd(), files, .cwd(), destination, io);
    try fs.syncDirPortable(io, root);
    try fs.syncDirPortable(io, std.fs.path.dirname(destination).?);
}
