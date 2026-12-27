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

//! Encrypted temporary inputs for unmanifested native logical restores.
const std = @import("std");
const local = @import("antfly_local_sources");
const core = local.storage_db_core;
const native_seal = local.storage_db_native_backup_seal;
const Spool = @import("restore_spool.zig").Spool;
const vector_spool = @import("restore_vector_spool.zig");
const spool_mod = @import("restore_spool.zig");
const fs = @import("antfly_runtime_fs").fs_paths;

const native = local.storage_db_native_backup;
const staging = local.storage_db_restore_staging_contract;
const repository = @import("backups.zig");

pub fn findArtifact(manifest: *const native.Manifest, path: []const u8) ?native.Artifact {
    for (manifest.artifacts) |artifact| {
        if (std.mem.eql(u8, artifact.path, path)) return artifact;
    }
    return null;
}

pub fn stepPinnedPart(alloc: std.mem.Allocator, io: std.Io, location: *repository.BackupLocation, snapshot_path: []const u8, artifact: native.Artifact, scope: staging.Scope, root: []const u8, protection: ?local.common_directory_key.Managed, cancellation: @import("antfly_cancellation").CancellationToken, byte_budget: usize) !?Spool {
    const directory = try std.fs.path.join(alloc, &.{ root, "logical-inputs", artifact.path });
    defer alloc.free(directory);
    const from = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_path, artifact.path });
    defer alloc.free(from);
    var digest: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, artifact.sha256) catch return error.InvalidNativeBackupManifest;

    try fs.createDirPathPortable(io, directory);
    var spool = try Spool.open(alloc, io, directory, artifact.size_bytes, protection);
    errdefer spool.deinit();
    const materialization = @import("restore_materialization.zig");
    const progress = try materialization.stepVerifiedDownload(alloc, io, location, .{
        .path = from,
        .size = artifact.size_bytes,
        .digest = digest,
    }, scope, directory, &spool, cancellation, byte_budget);
    if (progress.status != .reopened) {
        spool.deinit();
        return null;
    }
    return spool;
}

pub const Inputs = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    key: local.common_directory_key.Managed,
    tail: *[spool_mod.block_bytes]u8,
    store: ?Part = null,
    journal: ?Part = null,
    descriptor: Metadata = .{},
    cohort_receipt: Metadata = .{},
    capture_receipt: bool = false,
    has_native_manifest: bool = false,
    vectors: ?vector_spool.LegacyTransfer = null,

    const Metadata = struct {
        bytes: [native_seal.max_export_receipt_bytes]u8 = undefined,
        len: ?usize = null,

        fn append(self: *Metadata, size: u64, offset: u64, bytes: []const u8) !void {
            if (size > self.bytes.len or offset > size or bytes.len > size - offset)
                return error.InvalidTableFile;
            @memcpy(self.bytes[@intCast(offset)..][0..bytes.len], bytes);
            if (offset + bytes.len == size) self.len = @intCast(size);
        }

        pub fn data(self: *const Metadata) ?[]const u8 {
            const len = self.len orelse return null;
            return self.bytes[0..len];
        }
    };

    const Part = struct {
        spool: Spool,
        offset: u64 = 0,

        pub fn reader(self: *Part) !local.storage_backup_codec.FileReader {
            if (self.offset != self.spool.total) return error.BackupArtifactIntegrityMismatch;
            return self.spool.reader();
        }
    };

    pub fn deinit(self: *Inputs) void {
        if (self.store) |*part| part.spool.deinit();
        if (self.journal) |*part| part.spool.deinit();
        if (self.vectors) |*transfer| transfer.deinit();
        std.crypto.secureZero(u8, self.tail);
        std.crypto.secureZero(u8, &self.descriptor.bytes);
        std.crypto.secureZero(u8, &self.cohort_receipt.bytes);
    }

    pub fn finishVectors(self: *const Inputs) !?[]const u8 {
        if (self.vectors) |*transfer| return transfer.finish();
        return null;
    }

    pub fn sink(self: *Inputs) local.api_local_backups.NativeTreeSink {
        return .{ .ptr = self, .write = write };
    }

    fn append(self: *Inputs, part: *?Part, name: []const u8, size: u64, offset: u64, bytes: []const u8) !void {
        if (part.* == null) {
            if (offset != 0) return error.BackupArtifactIntegrityMismatch;
            const root = try std.fs.path.join(self.alloc, &.{ self.path, name });
            defer self.alloc.free(root);
            try fs.createDirPathPortable(self.io, root);
            part.* = .{ .spool = try Spool.open(self.alloc, self.io, root, size, self.key) };
        }
        const open = &part.*.?;
        if (open.offset != offset or open.spool.total != size) return error.BackupArtifactIntegrityMismatch;
        if (bytes.len != 0) {
            _ = try open.spool.append(offset, bytes, self.tail);
            open.offset += bytes.len;
        }
    }

    fn write(ptr: *anyopaque, path: []const u8, size: u64, offset: u64, bytes: []const u8) !void {
        const self: *Inputs = @ptrCast(@alignCast(ptr));
        if (std.mem.eql(u8, path, local.storage_db_native_backup.manifest_file_name))
            self.has_native_manifest = true;
        if (self.has_native_manifest) return;
        if (native.isSourceVectorPath(path)) {
            if (self.vectors) |*transfer| try transfer.write(path, size, offset, bytes, self.tail);
            return;
        }
        if (std.mem.eql(u8, path, "store.bin"))
            return self.append(&self.store, "store", size, offset, bytes);
        if (std.mem.eql(u8, path, "change-journal.bin"))
            return self.append(&self.journal, "journal", size, offset, bytes);
        if (std.mem.eql(u8, path, core.logical_snapshot_manifest_file_name))
            return self.descriptor.append(size, offset, bytes);
        if (self.capture_receipt and std.mem.eql(u8, path, native_seal.export_receipt_name))
            return self.cohort_receipt.append(size, offset, bytes);
    }
};

test "restore owner verified decoder stages native logical inputs as ciphertext" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const backups = local.api_local_backups;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    var local_location: backups.BackupLocation = .{ .file = root };
    const sample = "native source archive private input";
    const store_bytes = try alloc.alloc(u8, spool_mod.block_bytes + sample.len);
    defer alloc.free(store_bytes);
    @memset(store_bytes[0..spool_mod.block_bytes], 'a');
    @memcpy(store_bytes[spool_mod.block_bytes..], sample);
    try backups.writeFileToLocation(alloc, &local_location, "native/store.bin", store_bytes, "application/octet-stream");
    try backups.writeFileToLocation(alloc, &local_location, "native/change-journal.bin", sample, "application/octet-stream");
    try backups.writeFileToLocation(alloc, &local_location, "native/indexes/unused", sample, "application/octet-stream");
    const source = try std.fs.path.join(alloc, &.{ root, "native" });
    defer alloc.free(source);
    var checksum = try backups.artifactIntegrityAlloc(alloc, io, .native, source);
    defer checksum.deinit(alloc);
    const shard: backups.ShardSnapshot = .{ .group_id = 1, .start_key = "", .snapshot_path = "native", .artifact_size_bytes = checksum.size_bytes, .artifact_sha256 = checksum.sha256 };

    var memory = backups.object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var remote_location: backups.BackupLocation = .{ .remote = try backups.RemoteBackupStore.initWithClient(alloc, memory.client(), "bucket", "repository") };
    defer remote_location.deinit(alloc);
    try remote_location.remote.uploadDirectoryRecursive(alloc, io, source, shard.snapshot_path, .none);

    const keyring_path = try std.fs.path.join(alloc, &.{ root, "keys.json" });
    defer alloc.free(keyring_path);
    {
        const keyring_file = try std.Io.Dir.cwd().createFile(io, keyring_path, .{ .permissions = .fromMode(0o600) });
        defer keyring_file.close(io);
        try keyring_file.writeStreamingAll(io, "{\"active\":\"test\",\"keys\":[{\"id\":\"test\",\"key\":\"" ++ "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef" ++ "\"}]}");
    }
    var keyring: local.common_secret_keyring.Keyring = .{ .alloc = alloc, .io = io, .path = keyring_path };
    const scratch = try std.fs.path.join(alloc, &.{ root, "scratch" });
    defer alloc.free(scratch);
    const tail = try alloc.create([spool_mod.block_bytes]u8);
    defer alloc.destroy(tail);
    for ([_]*backups.BackupLocation{ &local_location, &remote_location }) |location| {
        defer std.Io.Dir.cwd().deleteTree(io, scratch) catch {};
        var inputs: Inputs = .{ .alloc = alloc, .io = io, .path = scratch, .key = .{ .io = io, .provider = keyring.provider(), .owner = "restore-test" }, .tail = tail };
        defer inputs.deinit();
        try backups.verifyNativeTreeStreaming(alloc, io, location, &shard, inputs.sink(), .none);
        try std.testing.expect(inputs.descriptor.data() == null);
        const unused = try std.fs.path.join(alloc, &.{ scratch, "indexes" });
        defer alloc.free(unused);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, unused, .{}));
        const store = &inputs.store.?;
        const body = store.spool.file;
        var frame: [sample.len + spool_mod.overhead]u8 = undefined;
        const at = try store.spool.physicalSize(spool_mod.block_bytes);
        try std.testing.expectEqual(frame.len, try body.readPositionalAll(io, &frame, at));
        try std.testing.expect(std.mem.indexOf(u8, &frame, sample) == null);
        var plain: [sample.len]u8 = undefined;
        const reader = try store.reader();
        frame[0] ^= 1;
        try body.writePositionalAll(io, &frame, at);
        try std.testing.expectError(error.SourceSnapshotCorrupt, reader.readAt(&plain, spool_mod.block_bytes));
        frame[0] ^= 1;
        try body.writePositionalAll(io, &frame, at);
        try std.testing.expectEqual(plain.len, try reader.readAt(&plain, spool_mod.block_bytes));
        try std.testing.expectEqualStrings(sample, &plain);
        const journal = try inputs.journal.?.reader();
        try std.testing.expectEqual(plain.len, try journal.readAt(&plain, 0));
        try std.testing.expectEqualStrings(sample, &plain);

        // An injected checkpoint manifest must fail the original tree hash
        // before the owner may select the manifested restore path.
        try backups.writeFileToLocation(alloc, location, "native/native-generation.json", "injected", "application/json");
        const tampered = try std.fs.path.join(alloc, &.{ root, "tampered" });
        defer alloc.free(tampered);
        defer std.Io.Dir.cwd().deleteTree(io, tampered) catch {};
        var rejected: Inputs = .{ .alloc = alloc, .io = io, .path = tampered, .key = inputs.key, .tail = tail };
        defer rejected.deinit();
        try std.testing.expectError(error.BackupArtifactIntegrityMismatch, backups.verifyNativeTreeStreaming(alloc, io, location, &shard, rejected.sink(), .none));
        try std.testing.expect(rejected.has_native_manifest);
    }
}
