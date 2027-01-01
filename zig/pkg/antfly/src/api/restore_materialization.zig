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
const record_reader = @import("antfly-json").records;
const backups = @import("backups.zig");
const local = @import("antfly_local_sources");
const native = local.storage_db_native_backup;
const directory_key = local.common_directory_key;
const spool_mod = @import("restore_spool.zig");
const progress_domain = "antfly/restore/spool/repository-progress/v1";
const native_progress_domain = "antfly/restore/spool/native-progress/v1";
pub const native_protected_progress_name = "progress.enc";
pub const native_vector_progress_name = "progress-vectors.enc";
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

pub fn writeAtomic(alloc: std.mem.Allocator, io: std.Io, path: []const u8, bytes: []const u8) !void {
    const temp = try std.fmt.allocPrint(alloc, "{s}.next", .{path});
    defer alloc.free(temp);
    _ = try native.writeFileDurable(io, temp, bytes);
    try std.Io.Dir.rename(.cwd(), temp, .cwd(), path, io);
    try fs.syncDirPortable(io, std.fs.path.dirname(path).?);
}

fn save(alloc: std.mem.Allocator, io: std.Io, path: []const u8, checkpoint: Checkpoint, cipher: ?*const spool_mod.Cipher) !void {
    const raw = try std.json.Stringify.valueAlloc(alloc, checkpoint, .{});
    defer {
        if (cipher != null) std.crypto.secureZero(u8, raw);
        alloc.free(raw);
    }
    const encoded = try alloc.alloc(u8, raw.len + if (cipher == null) @as(usize, 32) else spool_mod.overhead);
    defer alloc.free(encoded);
    if (cipher) |key| {
        try key.sealAt(io, native_progress_domain, 0, &checkpoint.scope, raw, encoded);
    } else {
        @memcpy(encoded[0..raw.len], raw);
        @memcpy(encoded[raw.len..], &staging.digest(raw));
    }
    try writeAtomic(alloc, io, path, encoded);
}

const local_native_pin_domain = "antfly/restore/legacy-native-manifest/v1";
const local_native_pin_size = 8 + Sha.digest_length;

pub const LocalNativePin = struct {
    size: u64,
    sha256: [64]u8,

    pub fn apply(self: *const LocalNativePin, source: SourceArtifact) SourceArtifact {
        var result = source;
        result.native_manifest_size_bytes = self.size;
        result.native_manifest_sha256 = &self.sha256;
        return result;
    }
};

const SourceArtifact = @import("../metadata/restore_staging.zig").SourceArtifact;

pub fn readLocalNativePin(alloc: std.mem.Allocator, io: std.Io, root: []const u8, scope: staging.Scope, protection: ?directory_key.Managed) !?LocalNativePin {
    const path = try std.fmt.allocPrint(alloc, "{s}/legacy-manifest/identity.enc", .{root});
    defer alloc.free(path);
    const bytes = native.readFileAlloc(alloc, io, path, local_native_pin_size + spool_mod.overhead) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer alloc.free(bytes);
    if (bytes.len != local_native_pin_size + spool_mod.overhead) return error.InvalidRestoreSourceCheckpoint;
    const key = protection orelse return error.LsmDirectoryKeyRequired;
    var cipher = try spool_mod.openCipher(alloc, io, std.fs.path.dirname(path).?, path, key);
    defer cipher.deinit();
    var proof: [local_native_pin_size]u8 = undefined;
    cipher.openAt(local_native_pin_domain, 0, &scope.digest(), bytes, &proof) catch return error.InvalidRestoreSourceCheckpoint;
    const size = std.mem.readInt(u64, proof[0..8], .little);
    if (size == 0 or size > native.max_manifest_bytes) return error.InvalidRestoreSourceCheckpoint;
    return .{ .size = size, .sha256 = std.fmt.bytesToHex(proof[8..].*, .lower) };
}

/// Upgrade an already authorized whole-tree declaration without changing its
/// replicated descriptor. The bounded cursor trusts this pin only after local
/// AEAD verification under the exact original restore scope.
pub fn pinLegacyNativeForOwner(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, shard: *const backups.ShardSnapshot, source: SourceArtifact, root: []const u8, scope: staging.Scope, key: directory_key.Managed, cancellation: @import("antfly_cancellation").CancellationToken) !?LocalNativePin {
    if (try readLocalNativePin(alloc, io, root, scope, key)) |existing| return existing;
    var verified = (try local.api_local_backups.verifiedLegacyNativeManifestIdentity(
        alloc,
        io,
        location,
        shard,
        source.repository_schema_digest != null,
        source.cohort_seal,
        cancellation,
    )) orelse return null;
    defer verified.deinit(alloc);
    try cancellation.check();

    const path = try std.fmt.allocPrint(alloc, "{s}/legacy-manifest/identity.enc", .{root});
    defer alloc.free(path);
    const parent = std.fs.path.dirname(path).?;
    try fs.createDirPathPortable(io, parent);
    var cipher = try spool_mod.openCipher(alloc, io, parent, path, key);
    defer cipher.deinit();
    var proof: [local_native_pin_size]u8 = undefined;
    std.mem.writeInt(u64, proof[0..8], verified.size_bytes, .little);
    _ = try std.fmt.hexToBytes(proof[8..], verified.sha256);
    var sealed: [local_native_pin_size + spool_mod.overhead]u8 = undefined;
    try cipher.sealAt(io, local_native_pin_domain, 0, &scope.digest(), &proof, &sealed);
    try writeAtomic(alloc, io, path, &sealed);
    try fs.syncDirPortable(io, root);
    try fs.syncDirPortable(io, std.fs.path.dirname(root) orelse return error.InvalidRestoreSourceCheckpoint);
    return .{ .size = verified.size_bytes, .sha256 = verified.sha256[0..64].* };
}

fn forgetLegacyNativeProgress(alloc: std.mem.Allocator, io: std.Io, root: []const u8) !void {
    var removed = false;
    for ([_][]const u8{ "progress", "progress.next" }) |name| {
        const path = try std.fs.path.join(alloc, &.{ root, name });
        defer alloc.free(path);
        std.Io.Dir.cwd().deleteFile(io, path) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        removed = true;
    }
    if (removed) try fs.syncDirPortable(io, root);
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

test "restore materialization streams a pinned manifest and preserves the last verified copy on interruption" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    const decoder = try std.fs.path.join(a, &.{ root, "files" });
    defer a.free(decoder);
    const input = try std.fs.path.join(a, &.{ root, native.manifest_file_name });
    defer a.free(input);
    const retained = try std.fs.path.join(a, &.{ decoder, retained_native_manifest });
    defer a.free(retained);
    const temp = try std.fmt.allocPrint(a, "{s}.next", .{retained});
    defer a.free(temp);
    // More than two copy chunks, with no room for a full encoded buffer
    // in the allocator supplied to the retain operation.
    const body = try a.alloc(u8, 600 * 1024 + 7);
    defer a.free(body);
    for (body, 0..) |*byte, index| byte.* = @truncate(index / 251);
    var digest: [32]u8 = undefined;
    Sha.hash(body, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    const source: SourceArtifact = .{
        .target_group_id = 1,
        .source_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .format = .native,
        .snapshot_path = "snapshot",
        .artifact_size_bytes = body.len,
        .artifact_sha256 = digest,
        .native_manifest_size_bytes = body.len,
        .native_manifest_sha256 = &hex,
    };
    _ = try native.writeFileDurable(io, input, body);
    var buffer: [4096]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&buffer);
    try retainPinnedNativeManifest(scratch.allocator(), io, root, decoder, source, .none);
    const Deadline = struct {
        remaining: usize = 2,
        fn check(ptr: *const anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            if (self.remaining == 0) return error.DeadlineExceeded;
            self.remaining -= 1;
        }
    };
    var deadline: Deadline = .{};
    try std.testing.expectError(error.DeadlineExceeded, retainPinnedNativeManifest(scratch.allocator(), io, root, decoder, source, .{ .ptr = &deadline, .check_fn = Deadline.check }));
    try std.testing.expectError(error.FileNotFound, native.statRegularFile(io, temp));
    body[body.len - 1] ^= 1;
    _ = try native.writeFileDurable(io, input, body);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, retainPinnedNativeManifest(scratch.allocator(), io, root, decoder, source, .none));
    try std.testing.expectError(error.FileNotFound, native.statRegularFile(io, temp));
    const published = try native.readFileAlloc(a, io, retained, body.len);
    defer a.free(published);
    try requireNativeManifestDigest(source, published);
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
    // This deadline has no transport probe. Even if the object store already
    // fetched the second range, it must not reach the durable consumer.
    {
        const Deadline = struct {
            fn check(ptr: *const anyopaque) anyerror!void {
                const file: *const spool_mod.Spool = @ptrCast(@alignCast(ptr));
                if ((try file.file.stat(file.io)).size != 0) return error.DeadlineExceeded;
            }
        };
        try fs.createDirPathPortable(io, root);
        var partial = try spool_mod.Spool.open(alloc, io, root, body.len, null);
        defer partial.deinit();
        try std.testing.expectError(error.DeadlineExceeded, stepPortableDownload(alloc, io, &location, source, scope, root, &partial, .{ .ptr = &partial, .check_fn = Deadline.check }, budget));
        try std.testing.expectEqual(@as(u64, range_bytes), (try partial.file.stat(io)).size);
    }
    // Reopen the cursor and finish the original budget with just its suffix.
    for ([_]usize{ budget, body.len }, 0..) |durable, index| {
        const remaining: usize = if (index == 0) budget - range_bytes else budget;
        try std.testing.expect(!try stepPortableWithBudget(alloc, io, &location, source, scope, range, root, null, .none, remaining));
        const copied = try tmp.dir.readFileAlloc(io, "good/source.afb", alloc, .unlimited);
        defer alloc.free(copied);
        try std.testing.expectEqualSlices(u8, body[0..durable], copied);
    }

    // A replaced object of the same size fails the digest of the whole file,
    // and keeps failing.
    const bad_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/bad", .{tmp.sub_path});
    defer alloc.free(bad_root);
    try std.testing.expect(!try stepPortableWithBudget(alloc, io, &location, source, scope, range, bad_root, null, .none, budget));
    body[body.len - 1] ^= 1;
    stored = try client.putObject("bucket", "backups/snap.afb", body, .{});
    stored.deinit(alloc);
    for (0..2) |_| try std.testing.expectError(error.BackupArtifactIntegrityMismatch, stepPortableWithBudget(alloc, io, &location, source, scope, range, bad_root, null, .none, budget));
    // So does one of another size.
    stored = try client.putObject("bucket", "backups/snap.afb", body[1..], .{});
    stored.deinit(alloc);
    try std.testing.expectError(error.SourceFileChanged, stepPortableWithBudget(alloc, io, &location, source, scope, range, bad_root, null, .none, budget));
}

/// Returns an authenticated logical manifest for the logical downloader, or a
/// physical manifest once its decoder files are durable.
pub fn step(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !?native.LoadedManifest {
    return stepWithBudget(alloc, io, location, source, null, scope, root, null, cancellation, chunk_bytes);
}

/// Portable uses the identical durable SHA prefix as native objects, followed
/// by an atomic logical-object/row cursor inside a disposable LSM decoder.
pub fn stepPortableWithBudget(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange, root: []const u8, protection: ?directory_key.Managed, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !bool {
    if (byte_budget == 0 or byte_budget > chunk_bytes or source.format != .portable or !std.mem.eql(u8, &try source.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    if (@as(u8, @intFromBool(source.cohort_seal != null)) + @intFromBool(source.rewrite != null) + @intFromBool(source.repository_schema_digest != null) != 1) return error.RestoreSourceProofMissing;
    try cancellation.check();
    try fs.createDirPathPortable(io, root);
    var artifact = try spool_mod.Spool.open(alloc, io, root, source.artifact_size_bytes, protection);
    defer artifact.deinit();
    if (!try stepPortableDownload(alloc, io, location, source, scope, root, &artifact, cancellation, byte_budget)) return false;
    return stepPortableDecoder(alloc, io, artifact.reader(), source, scope, owner_range, root, protection, cancellation);
}

/// Download and authenticate a bounded archive prefix before either decoder
/// consumes it. The caller owns the spool and holds the generation lock.
pub fn stepPortableDownload(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, root: []const u8, artifact: *spool_mod.Spool, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !bool {
    if (byte_budget == 0 or byte_budget > chunk_bytes or source.format != .portable or
        !std.mem.eql(u8, &scope.source_artifact_digest, &source.artifact_sha256)) return error.RestoreSourceProofMissing;
    const progress = try stepVerifiedDownload(alloc, io, location, .{
        .path = source.snapshot_path,
        .size = source.artifact_size_bytes,
        .digest = source.artifact_sha256,
    }, scope, root, artifact, cancellation, byte_budget);
    return progress.status == .reopened;
}

pub const Download = struct {
    path: []const u8,
    size: u64,
    digest: staging.Digest,
};

pub const DownloadProgress = struct {
    status: enum { pending, committed, reopened },
    bytes_read: usize = 0,
};

/// The caller pins the download declaration, either directly in the restore
/// scope or through an authenticated native manifest.
pub fn stepVerifiedDownload(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, source: Download, scope: staging.Scope, root: []const u8, artifact: *spool_mod.Spool, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !DownloadProgress {
    if (byte_budget == 0 or byte_budget > chunk_bytes or artifact.total != source.size) return error.InvalidBackupRange;
    try cancellation.check();
    const state_path = try std.fmt.allocPrint(alloc, "{s}/progress", .{root});
    defer alloc.free(state_path);
    const max_progress = 4096 + if (artifact.cipher == null) @as(usize, 0) else spool_mod.block_bytes + spool_mod.overhead;
    const raw = native.readFileAlloc(alloc, io, state_path, max_progress) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (raw) |bytes| alloc.free(bytes);
    const tail: []u8 = if (artifact.cipher != null) try alloc.alloc(u8, spool_mod.block_bytes) else &.{};
    defer if (artifact.cipher != null) {
        std.crypto.secureZero(u8, tail);
        alloc.free(tail);
    };
    var checkpoint: Checkpoint = .{ .scope = scope.digest() };
    var tail_len: usize = 0;
    if (raw) |bytes| {
        if (artifact.cipher) |*cipher| {
            if (bytes.len < spool_mod.overhead + 4) return error.InvalidRestoreSourceCheckpoint;
            const decoded = try alloc.alloc(u8, bytes.len - spool_mod.overhead);
            defer {
                std.crypto.secureZero(u8, decoded);
                alloc.free(decoded);
            }
            cipher.openAt(progress_domain, 0, &scope.digest(), bytes, decoded) catch return error.InvalidRestoreSourceCheckpoint;
            const json_len = std.mem.readInt(u32, decoded[0..4], .little);
            if (json_len > decoded.len - 4) return error.InvalidRestoreSourceCheckpoint;
            tail_len = decoded.len - 4 - json_len;
            if (tail_len >= tail.len) return error.InvalidRestoreSourceCheckpoint;
            @memcpy(tail[0..tail_len], decoded[4 + json_len ..]);
            checkpoint = try parseTransferCheckpoint(alloc, decoded[4..][0..json_len]);
        } else {
            if (bytes.len < 32 or !std.mem.eql(u8, bytes[bytes.len - 32 ..], &staging.digest(bytes[0 .. bytes.len - 32]))) return error.InvalidRestoreSourceCheckpoint;
            checkpoint = try parseTransferCheckpoint(alloc, bytes[0 .. bytes.len - 32]);
        }
    }
    if (!std.mem.eql(u8, &checkpoint.scope, &scope.digest()) or checkpoint.file > 1 or checkpoint.offset > source.size or
        (artifact.cipher != null and tail_len != if (checkpoint.file == 0) checkpoint.offset % spool_mod.block_bytes else 0))
        return error.InvalidRestoreSourceCheckpoint;
    const physical_size = (try artifact.file.stat(io)).size;
    if (physical_size < try artifact.physicalSize(checkpoint.offset)) return error.InvalidRestoreSourceCheckpoint;
    if (checkpoint.file == 0) {
        const Apply = struct {
            alloc: std.mem.Allocator,
            io: std.Io,
            root: []const u8,
            state_path: []const u8,
            source: Download,
            artifact: *spool_mod.Spool,
            checkpoint: *Checkpoint,
            tail: []u8,
            tail_len: *usize,

            pub fn consume(self: *const @This(), _: usize, bytes: []u8) !void {
                try applyDownloadRange(self.alloc, self.io, self.root, self.state_path, self.source, self.artifact, self.checkpoint, self.tail, self.tail_len, bytes);
            }
        };
        var plan: Plan = .init(location, byte_budget);
        const start = checkpoint.offset;
        while (plan.add(0, source.path, source.size, start)) {}
        const apply: Apply = .{ .alloc = alloc, .io = io, .root = root, .state_path = state_path, .source = source, .artifact = artifact, .checkpoint = &checkpoint, .tail = tail, .tail_len = &tail_len };
        try backups.readRangesFromLocationUsingIo(alloc, io, location, plan.ranges[0..plan.len], cancellation, &apply);
        return .{ .status = if (checkpoint.file == 1) .committed else .pending, .bytes_read = @intCast(checkpoint.offset - start) };
    }
    if (checkpoint.offset != source.size or physical_size != try artifact.physicalSize(source.size)) return error.InvalidRestoreSourceCheckpoint;
    var finished_hash = try checkpoint.hash();
    var finished_digest: [32]u8 = undefined;
    finished_hash.final(&finished_digest);
    if (!std.mem.eql(u8, &finished_digest, &source.digest)) return error.InvalidRestoreSourceCheckpoint;
    return .{ .status = .reopened };
}

fn applyDownloadRange(alloc: std.mem.Allocator, io: std.Io, root: []const u8, state_path: []const u8, source: Download, artifact: *spool_mod.Spool, checkpoint: *Checkpoint, tail: []u8, tail_len: *usize, bytes: []u8) !void {
    var hash = try checkpoint.hash();
    if (bytes.len != 0) tail_len.* = try artifact.append(checkpoint.offset, bytes, tail);
    hash.update(bytes);
    checkpoint.setHash(hash);
    if (checkpoint.offset == source.size) {
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        if (!std.mem.eql(u8, &digest, &source.digest)) return error.BackupArtifactIntegrityMismatch;
        try artifact.file.setLength(io, try artifact.physicalSize(source.size));
        checkpoint.file = 1;
    }
    try artifact.file.sync(io);
    try fs.syncDirPortable(io, root);
    if (artifact.cipher) |*cipher| {
        const json = try std.json.Stringify.valueAlloc(alloc, checkpoint.*, .{});
        defer {
            std.crypto.secureZero(u8, json);
            alloc.free(json);
        }
        const payload = try alloc.alloc(u8, 4 + json.len + tail_len.* + spool_mod.overhead);
        defer {
            std.crypto.secureZero(u8, payload);
            alloc.free(payload);
        }
        std.mem.writeInt(u32, payload[0..4], @intCast(json.len), .little);
        @memcpy(payload[4..][0..json.len], json);
        @memcpy(payload[4 + json.len ..][0..tail_len.*], tail[0..tail_len.*]);
        try cipher.sealAt(io, progress_domain, 0, &checkpoint.scope, payload[0 .. payload.len - spool_mod.overhead], payload);
        try writeAtomic(alloc, io, state_path, payload);
    } else try save(alloc, io, state_path, checkpoint.*, null);
}

fn parseTransferCheckpoint(alloc: std.mem.Allocator, bytes: []const u8) !Checkpoint {
    var parsed = record_reader.parseFromSlice(Checkpoint, alloc, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidRestoreSourceCheckpoint,
    };
    defer parsed.deinit();
    return parsed.value;
}

/// Shared bounded logical import after either repository checksum verification
/// or the peer transport's exact immutable certificate verification.
pub fn stepPortableDecoder(alloc: std.mem.Allocator, io: std.Io, artifact: local.storage_backup_codec.FileReader, source: @import("../metadata/restore_staging.zig").SourceArtifact, scope: staging.Scope, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange, root: []const u8, protection: ?directory_key.Managed, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    try cancellation.check();
    if (source.format != .portable or (@as(u8, @intFromBool(source.cohort_seal != null)) + @intFromBool(source.rewrite != null) + @intFromBool(source.repository_schema_digest != null) != 1) or
        !std.mem.eql(u8, &try source.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    const decoder = @import("antfly_local_sources").storage_portable_decoder;
    const proof: decoder.Proof = if (source.rewrite) |rewrite| .{ .source_copy = .{
        .scope = rewrite.source_scope orelse return error.RestoreSourceProofMissing,
        .applied_index = rewrite.source_applied_index,
        .retained_start = rewrite.retained_start,
    } } else if (source.repository_schema_digest) |schema_digest| .{ .repository_snapshot = .{ .namespace = scope.source_namespace, .schema_digest = schema_digest, .artifact_digest = source.artifact_sha256 } } else .{ .cohort = .{ .seal = source.cohort_seal.?, .namespace = scope.source_namespace } };
    return decoder.step(alloc, io, artifact.file, .{ .proof = proof, .artifact_size = source.artifact_size_bytes, .scope = scope.digest(), .owner_range = owner_range, .root = root, .directory_key = protection, .archive_view = artifact.view }, cancellation);
}

/// Portable archives intentionally omit routing metadata. Only a private,
/// disposable decoder reconstructs it from the target owner's authenticated
/// immutable plan/bootstrap. Persist before decoder publication; a replay may
/// confirm the same range but must never replace a different bound range.
pub fn bindPortableDecoderRange(alloc: std.mem.Allocator, store: *@import("antfly_local_sources").storage_docstore.DocStore, owner_range: @import("antfly_local_sources").storage_docstore.ByteRange) !void {
    return @import("antfly_local_sources").storage_portable_decoder.bindRange(alloc, store, owner_range);
}

pub fn stepWithBudget(alloc: std.mem.Allocator, io: std.Io, location: *backups.BackupLocation, declaration: SourceArtifact, pin: ?*const LocalNativePin, scope: staging.Scope, root: []const u8, protection: ?directory_key.Managed, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !?native.LoadedManifest {
    if (byte_budget == 0 or byte_budget > chunk_bytes) return error.InvalidBackupRange;
    try cancellation.check();
    if (!std.mem.eql(u8, &try declaration.digest(alloc), &scope.source_descriptor_digest)) return error.RestoreSourceProofMissing;
    const source = if (pin) |verified| verified.apply(declaration) else declaration;
    if (source.native_manifest_size_bytes == 0 or source.native_manifest_sha256.len != 64) return error.RestoreSourceProofMissing;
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
            try requireNativeManifestDigest(source, fetched);
            try writeAtomic(alloc, io, manifest_path, fetched);
            break :blk fetched;
        },
        else => return err,
    };
    var loaded = try parsePinnedNativeManifest(alloc, source, raw);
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
    const logical = native.isLogical(loaded.value());
    const has_vectors = native.hasSourceVectors(loaded.value());
    if (logical and !has_vectors) {
        keep = true;
        return loaded;
    }
    if (logical and protection == null) return error.UnsupportedBackupFormat;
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
    const vector_spool = @import("restore_vector_spool.zig");
    const protect_primary = protection != null and vector_spool.plaintextPrimary(loaded.value());
    const protect_vectors = protection != null and has_vectors;
    const protected_name = if (protect_primary) "progress-primary.enc" else if (protect_vectors) native_vector_progress_name else native_protected_progress_name;
    const protected_path = try std.fs.path.join(alloc, &.{ root, protected_name });
    defer alloc.free(protected_path);
    const checkpoint_path = if (protection != null) protected_path else try std.fs.path.join(alloc, &.{ root, "progress" });
    defer if (protection == null) alloc.free(checkpoint_path);
    var protection_cipher: ?spool_mod.Cipher = if (protection) |managed| try spool_mod.openCipher(alloc, io, root, protected_path, managed) else unprotected: {
        try spool_mod.requireUnprotected(alloc, io, root, protected_path);
        break :unprotected null;
    };
    defer if (protection_cipher) |*key| key.deinit();
    const cipher = if (protection_cipher) |*key| key else null;
    // Older protected owners wrote an unkeyed cursor. Re-read the source
    // to authenticate the staged prefix under the current policy.
    const encoded = native.readFileAlloc(alloc, io, checkpoint_path, 4096 + spool_mod.overhead) catch |err| switch (err) {
        error.FileNotFound => fresh: {
            if (protect_primary) {
                // No protected cursor attests to any earlier materialization.
                const files = try std.fs.path.join(alloc, &.{ root, "files" });
                defer alloc.free(files);
                try std.Io.Dir.cwd().deleteTree(io, files);
            } else if (protect_vectors) {
                const plain_vectors = try std.fs.path.join(alloc, &.{ root, "files", "source-vectors" });
                defer alloc.free(plain_vectors);
                try std.Io.Dir.cwd().deleteTree(io, plain_vectors);
            }
            if (cipher != null) try forgetLegacyNativeProgress(alloc, io, root);
            break :fresh null;
        },
        else => return err,
    };
    defer if (encoded) |bytes| alloc.free(bytes);
    const scope_digest = scope.digest();
    var checkpoint: Checkpoint = .{ .scope = scope_digest };
    if (encoded) |bytes| {
        if (cipher) |key| {
            if (bytes.len < spool_mod.overhead) return error.InvalidRestoreSourceCheckpoint;
            const decoded = try alloc.alloc(u8, bytes.len - spool_mod.overhead);
            defer {
                std.crypto.secureZero(u8, decoded);
                alloc.free(decoded);
            }
            key.openAt(native_progress_domain, 0, &scope_digest, bytes, decoded) catch return error.InvalidRestoreSourceCheckpoint;
            checkpoint = try parseTransferCheckpoint(alloc, decoded);
        } else {
            if (bytes.len < 32 or !std.mem.eql(u8, bytes[bytes.len - 32 ..], &staging.digest(bytes[0 .. bytes.len - 32]))) return error.InvalidRestoreSourceCheckpoint;
            checkpoint = try parseTransferCheckpoint(alloc, bytes[0 .. bytes.len - 32]);
        }
        if (!std.mem.eql(u8, &checkpoint.scope, &scope_digest) or checkpoint.file > loaded.value().artifacts.len) return error.InvalidRestoreSourceCheckpoint;
    } else if (protect_primary) {
        // Commit the discard of any untrusted plaintext prefix before recording
        // an empty protected cursor. The first part may durably accept ranges
        // and then stop before stepPart returns. A retry must preserve its
        // authenticated progress instead of deleting the whole decoder tree.
        try fs.syncDirPortable(io, root);
        try cancellation.check();
        try save(alloc, io, checkpoint_path, checkpoint, cipher.?);
    }
    _ = try checkpoint.hash();
    if (checkpoint.file == loaded.value().artifacts.len and checkpoint.offset != 0) return error.InvalidRestoreSourceCheckpoint;
    var vector_cipher: ?spool_mod.Cipher = null;
    defer if (vector_cipher) |*key| key.deinit();
    const artifacts = loaded.value().artifacts;
    var paths = std.heap.ArenaAllocator.init(alloc);
    defer paths.deinit();
    var plan: Plan = .init(location, byte_budget);
    // Where the checkpoint stands once every planned range is applied.
    const first_file = checkpoint.file;
    var end = first_file;
    while (end < artifacts.len and end - first_file < max_step_ranges) : (end += 1) {
        try cancellation.check();
        const artifact = artifacts[end];
        const source_vector = native.isSourceVectorPath(artifact.path);
        const offset = if (end == checkpoint.file) checkpoint.offset else 0;
        if (artifact.role == .projection or artifact.role == .shared_acceleration or (logical and !source_vector)) {
            if (offset != 0) return error.InvalidRestoreSourceCheckpoint;
            continue;
        }
        if (offset > artifact.size_bytes) return error.InvalidRestoreSourceCheckpoint;
        if (protect_primary or (protect_vectors and source_vector)) {
            // Finish ordered decoder ranges before switching to a vector's
            // authenticated spool. Each part has its own resumable cursor.
            if (plan.len != 0 or plan.remaining == 0) break;
            checkpoint.file = end;
            if (offset != 0) return error.InvalidRestoreSourceCheckpoint;
            const tree = try std.fs.path.join(alloc, &.{ root, "files", if (protect_primary) vector_spool.primary_basename else vector_spool.basename });
            defer alloc.free(tree);
            if (vector_cipher == null) vector_cipher = try vector_spool.openTree(alloc, io, tree, scope, protection.?, true);
            const progress = try vector_spool.stepPart(alloc, io, location, source.snapshot_path, tree, artifact, scope, &vector_cipher.?, cancellation, plan.remaining);
            plan.remaining -= progress.bytes_read;
            if (progress.status == .pending) {
                // A pending part advances only its own range cursor. Save the
                // outer cursor if we skipped files or have no durable one yet.
                if (checkpoint.file != first_file or (encoded == null and !protect_primary))
                    try save(alloc, io, checkpoint_path, checkpoint, cipher);
                return null;
            }
            checkpoint.file += 1;
            try save(alloc, io, checkpoint_path, checkpoint, cipher);
            continue;
        }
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
        checkpoint_path: []const u8,
        cipher: ?*const spool_mod.Cipher,

        pub fn consume(self: *const @This(), index: usize, bytes: []u8) !void {
            // Skips the artifacts in between that this decoder does not need.
            self.checkpoint.file = self.plan.files[index];
            try applyNativeRange(self.alloc, self.io, self.root, self.artifacts[self.checkpoint.file], self.checkpoint, bytes, self.checkpoint_path, self.cipher);
        }
    };
    const apply: Apply = .{ .alloc = alloc, .io = io, .root = root, .artifacts = artifacts, .plan = &plan, .checkpoint = &checkpoint, .checkpoint_path = checkpoint_path, .cipher = cipher };
    try backups.readRangesFromLocationUsingIo(alloc, io, location, plan.ranges[0..plan.len], cancellation, &apply);
    if (checkpoint.file < end) checkpoint.file = end;
    if (end < artifacts.len) {
        try save(alloc, io, checkpoint_path, checkpoint, cipher);
        return null;
    }
    // Only a physical decoder promotes files/ itself. A logical decoder
    // keeps its vectors here across store and journal turns and retains
    // the pinned manifest directly in the final publication candidate.
    if (logical) {
        try cancellation.check();
    } else {
        const files = try std.fs.path.join(alloc, &.{ root, "files" });
        defer alloc.free(files);
        try retainPinnedNativeManifest(alloc, io, root, files, source, cancellation);
    }
    keep = true;
    return loaded;
}

pub const retained_native_manifest = "restore-source.native-manifest";

/// The decoded manifest owns its strings. The source descriptor pins the
/// exact encoded bytes, which may be needed again after a long restore.
pub fn retainPinnedNativeManifest(
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    decoder: []const u8,
    source: SourceArtifact,
    cancellation: @import("antfly_cancellation").CancellationToken,
) !void {
    try cancellation.check();
    const original = try std.fs.path.join(alloc, &.{ root, native.manifest_file_name });
    defer alloc.free(original);
    const retained = try std.fs.path.join(alloc, &.{ decoder, retained_native_manifest });
    defer alloc.free(retained);
    const temp = try std.fmt.allocPrint(alloc, "{s}.next", .{retained});
    defer alloc.free(temp);
    native.copyVerifiedManifest(io, original, temp, source.native_manifest_size_bytes, source.native_manifest_sha256, cancellation) catch |err| switch (err) {
        error.NativeBackupArtifactIntegrityMismatch, error.SourceFileChanged => return error.BackupArtifactIntegrityMismatch,
        else => return err,
    };
    errdefer std.Io.Dir.cwd().deleteFile(io, temp) catch {};
    try cancellation.check();
    try std.Io.Dir.rename(.cwd(), temp, .cwd(), retained, io);
    try fs.syncDirPortable(io, decoder);
}

pub fn readPinnedNativeManifest(alloc: std.mem.Allocator, io: std.Io, root: []const u8, source: @import("../metadata/restore_staging.zig").SourceArtifact) ![]u8 {
    const path = try std.fs.path.join(alloc, &.{ root, native.manifest_file_name });
    defer alloc.free(path);
    const bytes = try native.readFileAlloc(alloc, io, path, native.max_manifest_bytes);
    errdefer alloc.free(bytes);
    try requireNativeManifestDigest(source, bytes);
    return bytes;
}

fn parsePinnedNativeManifest(alloc: std.mem.Allocator, source: SourceArtifact, raw: []u8) !native.LoadedManifest {
    requireNativeManifestDigest(source, raw) catch |err| {
        alloc.free(raw);
        return err;
    };
    return native.parseOwnedManifestBytes(alloc, raw);
}

fn requireNativeManifestDigest(source: @import("../metadata/restore_staging.zig").SourceArtifact, bytes: []const u8) !void {
    var digest: [32]u8 = undefined;
    Sha.hash(bytes, &digest, .{});
    if (bytes.len != source.native_manifest_size_bytes or !std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), source.native_manifest_sha256))
        return error.BackupArtifactIntegrityMismatch;
}

/// The restore plan pins the native manifest. That manifest pins the whole
/// source envelope, so its owner may be used only after both hashes match.
/// A reopened decoder repeats this bounded verification before calling KMS.
pub fn loadRetainedNativeManifest(alloc: std.mem.Allocator, io: std.Io, decoder: []const u8, work_root: []const u8, source: @import("../metadata/restore_staging.zig").SourceArtifact) !?native.LoadedManifest {
    if (source.format != .native or source.native_manifest_size_bytes == 0) return null;
    const retained_path = try std.fs.path.join(alloc, &.{ decoder, retained_native_manifest });
    defer alloc.free(retained_path);
    const raw = native.readFileAlloc(alloc, io, retained_path, native.max_manifest_bytes) catch |err| switch (err) {
        error.FileNotFound => old: {
            // Previously materialized decoders kept the manifest beside the
            // progress journal. A restart can still authenticate those bytes.
            const previous = try std.fs.path.join(alloc, &.{ work_root, native.manifest_file_name });
            defer alloc.free(previous);
            break :old try native.readFileAlloc(alloc, io, previous, native.max_manifest_bytes);
        },
        else => return err,
    };
    return try parsePinnedNativeManifest(alloc, source, raw);
}

pub fn nativeDirectoryOwner(alloc: std.mem.Allocator, io: std.Io, decoder: []const u8, manifest: *const native.Manifest) !?[]u8 {
    const expected = for (manifest.artifacts) |artifact| {
        if (artifact.role == .primary and std.mem.eql(u8, artifact.path, "primary-lsm/" ++ directory_key.basename)) break artifact;
    } else return null;
    const envelope_path = try std.fs.path.join(alloc, &.{ decoder, expected.install_path });
    defer alloc.free(envelope_path);
    const encoded = try native.readFileAlloc(alloc, io, envelope_path, directory_key.max_envelope_bytes);
    defer alloc.free(encoded);
    var digest: [32]u8 = undefined;
    Sha.hash(encoded, &digest, .{});
    if (encoded.len != expected.size_bytes or !std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), expected.sha256))
        return error.BackupArtifactIntegrityMismatch;
    const view = try local.common_secret_record.decode(encoded);
    return try alloc.dupe(u8, view.identity.key);
}

/// Appends one range to its file and makes both the file and the progress durable.
fn applyNativeRange(alloc: std.mem.Allocator, io: std.Io, root: []const u8, artifact: native.Artifact, checkpoint: *Checkpoint, bytes: []const u8, checkpoint_path: []const u8, cipher: ?*const spool_mod.Cipher) !void {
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
    try save(alloc, io, checkpoint_path, checkpoint.*, cipher);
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
