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

//! A protected seed is one generation-bound backup stream. The encrypted
//! manifest carries the checkpoint proof floors. Its payload uses the same
//! ordered rows as a released plaintext checkpoint, without a plaintext file.
const std = @import("std");
const local = @import("antfly_local_sources");
const backup = local.storage_encrypted_backup;
const files = local.common_backup_files;
const Keyring = local.common_secret_keyring.Keyring;
const Sha = std.crypto.hash.sha2.Sha256;
const Allocator = std.mem.Allocator;
const effects = @import("metadata_effects.zig");
const Artifact = effects.CheckpointArtifact;
const validation = @import("validation.zig");
const max_bytes = @import("seed_topology.zig").max_file_bytes;
const invalid = error.InvalidMetadataHACheckpoint;
pub const scope = "antfly/standby/metadata-seed/v1";
pub const Receipt = @import("../retained_receipt.zig").Seed(scope);
const binding = Receipt.identity;

pub fn requireProtected(mount: local.storage_backend_erased.ArtifactProtection, generation: []const u8, keyring_path: []const u8) !void {
    if (mount != .protected) return error.ManagedApplySnapshotProtectionRequired;
    try validate(generation, keyring_path);
}

fn validate(generation: []const u8, keyring_path: []const u8) !void {
    if (!validation.isIdentifier(generation)) return error.InvalidSeedGeneration;
    if (validation.classifyHotStandbyString(keyring_path) != .ok or keyring_path.len > std.fs.max_path_bytes or
        std.mem.indexOfScalar(u8, keyring_path, 0) != null) return error.InvalidConfiguration;
}

pub fn writeRows(txn: anytype, output: anytype) !void {
    var cursor = try txn.openCursor();
    defer cursor.close();
    var entry = try cursor.first();
    while (entry) |row| : (entry = try cursor.next()) {
        try output.write(&try effects.checkpointHeader(row.key.len, row.value.len));
        try output.write(row.key);
        try output.write(row.value);
    }
}

const FrameWriter = struct {
    stream: *std.Io.Writer,

    fn write(self: FrameWriter, bytes: []const u8) !void {
        try self.stream.writeAll(bytes);
    }
};

pub fn seal(a: Allocator, io: std.Io, path: []const u8, generation: []const u8, keyring_path: []const u8, policies: effects.ProofPolicies, txn: anytype) !Artifact {
    try validate(generation, keyring_path);
    var ring = Keyring{ .alloc = a, .io = io, .path = keyring_path };
    var output = try @import("seed_files.zig").atomic(io, path, .create);
    defer output.deinit(io);
    var buffer: [32 * 1024]u8 = undefined;
    var writer = output.file.writer(io, &buffer);
    var hash_buffer: [4096]u8 = undefined;
    var hashed = writer.interface.hashed(Sha.init(.{}), &hash_buffer);
    const member = files.authSeedMember(generation);
    var stream = try backup.Sealer.initScoped(a, io, ring.provider(), binding(&member), policies.checkpointMagic(), &hashed.writer);
    defer stream.deinit(a);
    try writeRows(txn, FrameWriter{ .stream = &stream.interface });
    try stream.finish();
    try hashed.writer.flush();
    try writer.end();
    const bytes = writer.logicalPos();
    if (bytes > max_bytes) return error.MetadataHACheckpointTooLarge;
    if (try output.file.length(io) != bytes) return invalid;
    try output.file.sync(io);
    try output.link(io);
    try @import("antfly_runtime_fs").fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
    return .{ .size_bytes = bytes, .sha256 = hashed.hasher.finalResult() };
}

pub const Row = struct {
    key: []const u8,
    value: []const u8,
    owned: ?[]u8 = null,

    pub fn release(self: Row, a: Allocator) void {
        if (self.owned) |bytes| {
            std.crypto.secureZero(u8, bytes);
            a.free(bytes);
        }
    }
};

/// A row that fits in the current authenticated frame borrows it until the
/// next advance. Only a row crossing a frame boundary needs an allocation.
const Rows = struct {
    stream: *backup.Opener,
    pending: []const u8 = &.{},
    remaining: u64,
    hash: *Sha,
    expected: ?Artifact,
    digest: ?[32]u8 = null,

    fn readAll(self: *Rows, destination: []u8) !void {
        var rest = destination;
        while (rest.len != 0) {
            if (self.pending.len == 0) self.pending = try self.stream.nextFrame() orelse return invalid;
            const n = @min(rest.len, self.pending.len);
            @memcpy(rest[0..n], self.pending[0..n]);
            self.pending = self.pending[n..];
            rest = rest[n..];
        }
    }

    pub fn next(self: *Rows, a: Allocator) !?Row {
        if (self.digest != null) return null;
        if (self.pending.len == 0) {
            self.pending = try self.stream.nextFrame() orelse {
                // nextFrame proves both the authenticated terminator and EOF.
                // Check the topology binding before committing the final batch.
                const digest = self.hash.finalResult();
                if (self.expected) |artifact| if (!std.mem.eql(u8, &digest, &artifact.sha256)) return invalid;
                self.digest = digest;
                return null;
            };
        }
        var header: [12]u8 = undefined;
        try self.readAll(&header);
        const key_len = std.mem.readInt(u32, header[0..4], .little);
        const value_len = std.mem.readInt(u64, header[4..12], .little);
        const length = std.math.add(u64, key_len, value_len) catch return invalid;
        if (key_len == 0 or length > effects.max_row_bytes or length + header.len > self.remaining) return invalid;
        self.remaining -= length + header.len;
        const n: usize = @intCast(length);
        if (n <= self.pending.len) {
            const bytes = self.pending[0..n];
            self.pending = self.pending[n..];
            return .{ .key = bytes[0..key_len], .value = bytes[key_len..] };
        }
        const bytes = try a.alloc(u8, n);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            a.free(bytes);
        }
        try self.readAll(bytes);
        return .{ .key = bytes[0..key_len], .value = bytes[key_len..], .owned = bytes };
    }
};

const Scanned = struct {
    receipt: Receipt,
    size_bytes: u64,
    stream_id: [32]u8,
    cipher: backup.Cipher,
    manifest_bytes: u64,
    payload_bytes: u64,
};

fn scan(a: Allocator, io: std.Io, path: []const u8, generation: []const u8, keyring_path: []const u8, max_input_bytes: u64, expected: ?Artifact, context: anytype, comptime consume: anytype) !Scanned {
    try validate(generation, keyring_path);
    const input = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
    defer input.close(io);
    const stat = try input.stat(io);
    if (stat.kind != .file or stat.size < backup.magic.len or stat.size > max_bytes) return invalid;
    if (expected) |artifact| if (stat.size != artifact.size_bytes) return invalid;
    if (stat.size > max_input_bytes) return error.BackupExpansionLimitExceeded;
    const ring_stat = try files.keyringStat(io, keyring_path);
    var ring = Keyring{ .alloc = a, .io = io, .path = keyring_path };
    var buffer: [32 * 1024]u8 = undefined;
    var reader = input.reader(io, &buffer);
    var limit_buffer: [4096]u8 = undefined;
    var limited = reader.interface.limited(.limited64(stat.size), &limit_buffer);
    var hash_buffer: [4096]u8 = undefined;
    var hashed = limited.interface.hashed(Sha.init(.{}), &hash_buffer);
    const member = files.authSeedMember(generation);
    var stream = try backup.Opener.initScoped(a, ring.provider(), &hashed.reader, binding(&member), stat.size);
    defer stream.deinit(a);
    if (stream.manifest.bytes.len != 8) return invalid;
    const policies = try effects.ProofPolicies.fromCheckpoint(stream.manifest.bytes[0..8]);
    var rows = Rows{ .stream = &stream, .remaining = stat.size, .hash = &hashed.hasher, .expected = expected };
    try consume(context, io, policies, &rows);
    const digest = rows.digest orelse return invalid;
    var extra: [1]u8 = undefined;
    if (limited.remaining != .nothing or try reader.interface.readSliceShort(&extra) != 0) return error.SourceFileChanged;
    try files.verifySourcePath(io, path, stat);
    try files.verifySourcePath(io, keyring_path, ring_stat);
    const archive = try stream.completedVerification(a);
    defer archive.deinit(a);
    return .{
        .receipt = try Receipt.verified(&member, digest, archive),
        .size_bytes = stat.size,
        .stream_id = archive.stream_id,
        .cipher = archive.cipher,
        .manifest_bytes = archive.manifest_bytes,
        .payload_bytes = archive.payload_bytes,
    };
}

/// The receiver is a fresh unpublished store. Keep the descriptor pinned
/// for decryption, digest verification and the entire bounded import.
pub fn read(a: Allocator, io: std.Io, path: []const u8, generation: []const u8, keyring_path: []const u8, expected: Artifact, receiver: anytype, comptime consume: anytype) !void {
    const checked = try scan(a, io, path, generation, keyring_path, expected.size_bytes, expected, receiver, consume);
    try checked.receipt.require(generation, &std.fmt.bytesToHex(expected.sha256, .lower));
}

/// Both restore and inventory enforce the same row ordering, policy floors
/// and activation keys. Restore also reopens the written authority to verify
/// its relation checkpoints and enrollment chains before publication.
pub fn observeRow(policies: effects.ProofPolicies, seen: *effects.ProofPolicies, row: Row, previous: ?[]const u8) !void {
    const group = local.common_group_ids.main_metadata_group_id;
    if (!policies.native_restore and @import("../../metadata/store_root_enrollment.zig").nativeRestorePqRequiredParent(group, row.key) != null) return invalid;
    if (!policies.managed_checkpoint and @import("../../metadata/managed_checkpoint_rollout.zig").isRecordKey(row.key)) return invalid;
    if (@import("../../metadata/managed_checkpoint_change.zig").recordGroup(row.key) catch return invalid) |found| {
        if (!policies.managed_checkpoint or found != group) return invalid;
    }
    if (@import("../../metadata/managed_successor_archive.zig").recordGroup(row.key) catch return invalid) |found| {
        if (!policies.managed_checkpoint or found != group) return invalid;
    }
    try policies.observeFloor(seen, group, .{ .key = row.key, .value = row.value }, invalid);
    if (std.mem.eql(u8, row.key, effects.outbox_key)) return error.MetadataHAOutboxPending;
    if (previous) |before| if (!std.mem.lessThan(u8, before, row.key)) return invalid;
}

const Check = struct {
    allocator: Allocator,
    checkpoint: ?*Sha = null,
};

fn checkRows(check: Check, _: std.Io, policies: effects.ProofPolicies, rows: *Rows) !void {
    const a = check.allocator;
    // AFVER001 names the logical checkpoint, whereas the retained file
    // identity covers the entire encrypted stream. Reconstruct the former
    // only for the verifier, using the original eight policy bytes.
    if (check.checkpoint) |hash| hash.update(rows.stream.manifest.bytes);
    var seen: effects.ProofPolicies = .{};
    var previous: ?[]u8 = null;
    defer if (previous) |key| {
        std.crypto.secureZero(u8, key);
        a.free(key);
    };
    while (try rows.next(a)) |row| {
        defer row.release(a);
        try observeRow(policies, &seen, row, previous);
        if (check.checkpoint) |hash| {
            hash.update(&try effects.checkpointHeader(row.key.len, row.value.len));
            hash.update(row.key);
            hash.update(row.value);
        }
        const next_key = try a.dupe(u8, row.key);
        if (previous) |key| {
            std.crypto.secureZero(u8, key);
            a.free(key);
        }
        previous = next_key;
    }
    if (!policies.sameFloors(seen)) return invalid;
}

pub fn openRetained(a: Allocator, io: std.Io, path: []const u8, generation: []const u8, keyring_path: []const u8, size_bytes: u64, sha256: []const u8) !Receipt {
    const checked = try scan(a, io, path, generation, keyring_path, size_bytes, null, Check{ .allocator = a }, checkRows);
    if (checked.size_bytes != size_bytes) return invalid;
    try checked.receipt.require(generation, sha256);
    return checked.receipt;
}

pub fn verify(a: Allocator, io: std.Io, path: []const u8, generation: []const u8, keyring_path: []const u8, max_input_bytes: u64) ![]u8 {
    var checkpoint = Sha.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&checkpoint));
    const checked = try scan(a, io, path, generation, keyring_path, max_input_bytes, null, Check{ .allocator = a, .checkpoint = &checkpoint }, checkRows);
    const logical = std.fmt.bytesToHex(checkpoint.finalResult(), .lower);
    const dependency = checked.receipt.envelope.dependency();
    const digest = std.fmt.bytesToHex(checked.receipt.sha256, .lower);
    return dependency.reportJson(a, .backup_stream, .{
        .format = "metadata_seed",
        .metadata_validated = true,
        .checkpoint_sha256 = logical[0..],
        .generation = generation,
        .size_bytes = checked.size_bytes,
        .sha256 = digest[0..],
        .stream_id = checked.stream_id[0..],
        .cipher = checked.cipher.name(),
        .manifest_bytes = checked.manifest_bytes,
        .payload_bytes = checked.payload_bytes,
    }, .{});
}
