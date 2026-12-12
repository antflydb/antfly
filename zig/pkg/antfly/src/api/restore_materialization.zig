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
        var hash = try checkpoint.hash();
        const bytes = try backups.readFileRangeFromLocationUsingIo(alloc, io, location, source.path, source.size, checkpoint.offset, byte_budget, cancellation);
        defer {
            if (artifact.cipher != null) std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        if (bytes.len != 0) tail_len = try artifact.append(checkpoint.offset, bytes, tail);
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
            const json = try std.json.Stringify.valueAlloc(alloc, checkpoint, .{});
            defer {
                std.crypto.secureZero(u8, json);
                alloc.free(json);
            }
            const payload = try alloc.alloc(u8, 4 + json.len + tail_len + spool_mod.overhead);
            defer {
                std.crypto.secureZero(u8, payload);
                alloc.free(payload);
            }
            std.mem.writeInt(u32, payload[0..4], @intCast(json.len), .little);
            @memcpy(payload[4..][0..json.len], json);
            @memcpy(payload[4 + json.len ..][0..tail_len], tail[0..tail_len]);
            try cipher.sealAt(io, progress_domain, 0, &scope.digest(), payload[0 .. payload.len - spool_mod.overhead], payload);
            try writeAtomic(alloc, io, state_path, payload);
        } else try save(alloc, io, state_path, checkpoint, null);
        return .{ .status = if (checkpoint.file == 1) .committed else .pending, .bytes_read = bytes.len };
    }
    if (checkpoint.offset != source.size or physical_size != try artifact.physicalSize(source.size)) return error.InvalidRestoreSourceCheckpoint;
    var finished_hash = try checkpoint.hash();
    var finished_digest: [32]u8 = undefined;
    finished_hash.final(&finished_digest);
    if (!std.mem.eql(u8, &finished_digest, &source.digest)) return error.InvalidRestoreSourceCheckpoint;
    return .{ .status = .reopened };
}

fn parseTransferCheckpoint(alloc: std.mem.Allocator, bytes: []const u8) !Checkpoint {
    var parsed = std.json.parseFromSlice(Checkpoint, alloc, bytes, .{}) catch |err| switch (err) {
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
    defer alloc.free(raw);
    try requireNativeManifestDigest(source, raw);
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
    const protect_vectors = protection != null and has_vectors;
    const protected_name = if (protect_vectors) native_vector_progress_name else native_protected_progress_name;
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
            if (protect_vectors) {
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
    }
    _ = try checkpoint.hash();
    if (checkpoint.file == loaded.value().artifacts.len and checkpoint.offset != 0) return error.InvalidRestoreSourceCheckpoint;
    var vector_cipher: ?spool_mod.Cipher = null;
    defer if (vector_cipher) |*key| key.deinit();
    var remaining: usize = byte_budget;
    var visited: usize = 0;
    while (checkpoint.file < loaded.value().artifacts.len) {
        try cancellation.check();
        if (visited == 32) {
            try save(alloc, io, checkpoint_path, checkpoint, cipher);
            return null;
        }
        visited += 1;
        const artifact = loaded.value().artifacts[checkpoint.file];
        const source_vector = native.isSourceVectorPath(artifact.path);
        if (artifact.role == .projection or artifact.role == .shared_acceleration or (logical and !source_vector)) {
            if (checkpoint.offset != 0) return error.InvalidRestoreSourceCheckpoint;
            checkpoint.file += 1;
            continue;
        }
        if (checkpoint.offset > artifact.size_bytes) return error.InvalidRestoreSourceCheckpoint;
        if (remaining == 0) {
            try save(alloc, io, checkpoint_path, checkpoint, cipher);
            return null;
        }
        if (protect_vectors and source_vector) {
            if (checkpoint.offset != 0) return error.InvalidRestoreSourceCheckpoint;
            const tree = try std.fs.path.join(alloc, &.{ root, "files", vector_spool.basename });
            defer alloc.free(tree);
            if (vector_cipher == null) vector_cipher = try vector_spool.openTree(alloc, io, tree, scope, protection.?, true);
            const progress = try vector_spool.stepPart(alloc, io, location, source.snapshot_path, tree, artifact, scope, &vector_cipher.?, cancellation, remaining);
            remaining -= progress.bytes_read;
            if (progress.status == .pending) {
                try save(alloc, io, checkpoint_path, checkpoint, cipher);
                return null;
            }
            checkpoint.file += 1;
            try save(alloc, io, checkpoint_path, checkpoint, cipher);
            continue;
        }
        const from = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ source.snapshot_path, artifact.path });
        defer alloc.free(from);
        const destination = try std.fmt.allocPrint(alloc, "{s}/files/{s}", .{ root, artifact.install_path });
        defer alloc.free(destination);
        try fs.createDirPathPortable(io, std.fs.path.dirname(destination).?);
        const bytes = try backups.readFileRangeFromLocationUsingIo(alloc, io, location, from, artifact.size_bytes, checkpoint.offset, remaining, cancellation);
        defer {
            if (cipher != null) std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        const first_chunk = checkpoint.offset == 0;
        var hash = try checkpoint.hash();
        const file = try fs.createFilePortable(io, destination, .{ .truncate = false });
        defer file.close(io);
        if ((try file.stat(io)).size < checkpoint.offset) return error.InvalidRestoreSourceCheckpoint;
        try file.writePositionalAll(io, bytes, checkpoint.offset);
        hash.update(bytes);
        checkpoint.setHash(hash);
        remaining -= bytes.len;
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
        try save(alloc, io, checkpoint_path, checkpoint, cipher);
    }
    const retained = try std.fs.path.join(alloc, &.{ root, "files", retained_native_manifest });
    defer alloc.free(retained);
    try writeAtomic(alloc, io, retained, raw);
    keep = true;
    return loaded;
}

pub const retained_native_manifest = "restore-source.native-manifest";

pub fn readPinnedNativeManifest(alloc: std.mem.Allocator, io: std.Io, root: []const u8, source: @import("../metadata/restore_staging.zig").SourceArtifact) ![]u8 {
    const path = try std.fs.path.join(alloc, &.{ root, native.manifest_file_name });
    defer alloc.free(path);
    const bytes = try native.readFileAlloc(alloc, io, path, native.max_manifest_bytes);
    errdefer alloc.free(bytes);
    try requireNativeManifestDigest(source, bytes);
    return bytes;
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
    defer alloc.free(raw);
    try requireNativeManifestDigest(source, raw);
    return try native.parseManifestBytes(alloc, raw);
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
