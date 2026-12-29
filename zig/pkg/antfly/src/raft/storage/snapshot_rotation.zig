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

//! Offline rotation of ordinary data voter snapshots. A retained link has
//! its own lifetime, so replacing one name must never mutate another inode.
const std = @import("std");
const fs = @import("antfly_runtime_fs").fs_paths;
const RaftOwner = @import("../../storage/replica_protection.zig").Raft;
const replica = @import("../../replication/replica_root.zig");
const encrypted = @import("snapshot_payload_encryption.zig");
const payload_store = @import("snapshot_payload_store.zig");
const snapshot_files = @import("../../storage/snapshot_files.zig");
const Dir = std.Io.Dir;
const File = std.Io.File;
const A = std.mem.Allocator;

const apply_snapshot = @import("../../data/storage/managed_apply_snapshot.zig");

pub const Transfer = apply_snapshot.RetainedCheckpoint.Transfer;

pub const Input = struct {
    transfer: ?Transfer = null,
    path: []const u8,
    owner: []const u8,
    keyring: []const u8,
    replacement: ?[]const u8,
    index: u64,
    term: u64,
    max_bytes: u64,
};

fn requireSameFile(before: File.Stat, after: File.Stat) !void {
    if (!snapshot_files.sameVersion(before, after)) return error.SourceFileChanged;
}

fn openSource(dir: Dir, io: std.Io, name: []const u8, limit: u64, original: *File.Stat) !File {
    const source = try snapshot_files.Published.openFile(io, dir, name, limit, error.InvalidSnapshot);
    original.* = source.before;
    return source.file;
}

fn encode(a: A, input: Input, result: *const encrypted.Verification, size: u64, keys: ?apply_snapshot.TransferReport, returned: ?apply_snapshot.NativeReturnReport) ![]u8 {
    if (keys) |report| {
        if (report.index != result.receipt.identity.index) return error.SnapshotPayloadIdentityMismatch;
    }
    const fields = .{
        .format = "raft_snapshot",
        .owner = input.owner,
        .index = result.receipt.identity.index,
        .term = result.receipt.identity.term,
        .size_bytes = size,
        .sha256 = std.fmt.bytesToHex(result.sha256, .lower),
        .digest = std.fmt.bytesToHex(result.receipt.digest, .lower),
        .ciphertext_digest = std.fmt.bytesToHex(result.ciphertext_digest, .lower),
        .cipher = result.cipher,
        .changed = result.changed,
        .native_return = returned,
        .transfer_scope = if (keys) |ids| ids.transfer_scope else null,
        .transfer_ciphers = if (keys) |ids| ids.transfer_ciphers else null,
        .transfer_dependencies = if (keys) |ids| ids.transfer_dependencies else null,
        .transfer_materialization = if (keys) |ids| ids.transfer_materialization else null,
        .payload_key_id = if (keys) |ids| ids.payload_key_id else null,
        .witness_key_id = if (keys) |ids| ids.witness_key_id else null,
        .primary_key_id = if (keys) |ids| ids.primary_key_id else null,
        .frozen_key_id = if (keys) |ids| ids.frozen_key_id else null,
    };
    const dep = result.dependency();
    if (keys != null) return dep.reportJson(a, .raft_snapshot, fields, .{});
    return dep.reportJson(a, .raft_snapshot, fields, .{ .emit_null_optional_fields = false });
}

const TransferInspection = struct {
    checkpoint: *apply_snapshot.RetainedCheckpoint,
    group: u64,
    index: u64,
    term: u64,
    max_bytes: u64,

    fn init(checkpoint: *apply_snapshot.RetainedCheckpoint, group: u64, input: anytype) @This() {
        return .{ .checkpoint = checkpoint, .group = group, .index = input.index, .term = input.term, .max_bytes = input.max_bytes };
    }

    pub fn inspect(self: *@This(), reader: *std.Io.Reader, witness: []const u8) !void {
        try self.checkpoint.verifyTransfer(self.group, self.index, self.term, reader, witness, self.max_bytes);
    }
};

/// A checksummed Raft container has no authenticated WAL owner. Its sealed
/// transfer authenticates the group and materialization under a separate key.
pub const InnerInput = struct {
    path: []const u8,
    group: u64,
    index: u64,
    term: u64,
    max_bytes: u64,
    transfer: Transfer,
};

pub fn verifyInner(a: A, io: std.Io, input: InnerInput) ![]u8 {
    if (input.group == 0 or input.index == 0 or input.term == 0 or input.max_bytes == 0) return error.InvalidArguments;
    var checkpoint = try apply_snapshot.RetainedCheckpoint.beginRaftTransfer(a, io, input.transfer);
    defer checkpoint.deinit();
    const source = try snapshot_files.Published.openFile(io, .cwd(), input.path, input.max_bytes, error.InvalidSnapshot);
    defer source.file.close(io);
    var inspection = TransferInspection.init(&checkpoint, input.group, input);
    const result = try payload_store.inspectClearTransfer(a, io, source.file, input.index, input.term, &inspection);
    const keys = try checkpoint.report(false) orelse return error.InvalidSnapshot;
    if (keys.index != result.receipt.identity.index) return error.SnapshotPayloadIdentityMismatch;
    if (keys.witness_key_id == null or keys.primary_key_id == null or checkpoint.nativeReturn() != null) return error.InvalidSnapshot;
    try source.requireCurrent(io, .cwd());

    // A distinct report prevents a transfer-only audit from being consumed
    // as evidence for a protected journal or its wrapping-key retirement.
    return std.json.Stringify.valueAlloc(a, .{
        .format = "raft_snapshot_transfer",
        .outer_protected = false,
        .group = input.group,
        .index = result.receipt.identity.index,
        .term = result.receipt.identity.term,
        .size_bytes = source.before.size,
        .sha256 = std.fmt.bytesToHex(result.sha256, .lower),
        .digest = std.fmt.bytesToHex(result.receipt.digest, .lower),
        .transfer_scope = keys.transfer_scope,
        .transfer_ciphers = keys.transfer_ciphers,
        .transfer_dependencies = keys.transfer_dependencies,
        .transfer_materialization = keys.transfer_materialization,
        .payload_key_id = keys.payload_key_id,
        .witness_key_id = keys.witness_key_id,
        .primary_key_id = keys.primary_key_id,
        .frozen_key_id = keys.frozen_key_id,
    }, .{});
}

pub fn run(a: A, io: std.Io, input: Input) ![]u8 {
    var checkpoint = try apply_snapshot.RetainedCheckpoint.begin(a, io, .raft, .{
        .journal = input.keyring,
        .replacement = input.replacement,
        .transfer = input.transfer,
    });
    defer checkpoint.deinit();
    var inspection: TransferInspection = undefined;
    const inspector: ?*TransferInspection = if (input.transfer != null) blk: {
        inspection = TransferInspection.init(&checkpoint, (try RaftOwner.parse(input.owner)).group, input);
        break :blk &inspection;
    } else null;
    const current: encrypted.Config = .{ .owner = input.owner, .keyring_path = input.keyring };
    const replacement = input.replacement orelse {
        var before: File.Stat = undefined;
        const file = try openSource(.cwd(), io, input.path, input.max_bytes, &before);
        defer file.close(io);
        const verified = try encrypted.verifyInspected(a, io, file, input.index, input.term, current, inspector);
        try requireSameFile(before, try Dir.cwd().statFile(io, input.path, .{ .follow_symlinks = false }));
        return encode(a, input, &verified, before.size, try checkpoint.report(false), checkpoint.nativeReturn());
    };

    // Catalog-managed cohort snapshots have additional pinned evidence.
    // Their wrappers must not be changed by an ordinary voter operation.
    _ = try RaftOwner.parse(input.owner);
    const name = std.fs.path.basename(input.path);
    const parent = std.fs.path.dirname(input.path) orelse return error.InvalidSnapshot;
    const retained = std.mem.eql(u8, std.fs.path.basename(parent), "retained");
    const base = if (retained) std.fs.path.dirname(parent) orelse return error.InvalidSnapshot else parent;
    if (!std.mem.eql(u8, std.fs.path.basename(base), "snapshots")) return error.InvalidSnapshot;
    if (retained) {
        if (!payload_store.isRetainedPayloadName(name)) return error.InvalidSnapshotRetention;
    } else {
        var buf: [64]u8 = undefined;
        const expected = try std.fmt.bufPrint(&buf, "state-{d}-{d}.snap", .{ input.index, input.term });
        if (!std.mem.eql(u8, name, expected)) return error.SnapshotPayloadIdentityMismatch;
    }

    const root = try Dir.cwd().openDir(io, std.fs.path.dirname(base) orelse ".", .{ .iterate = true, .follow_symlinks = false });
    defer root.close(io);
    const lock = try replica.lockReplica(io, root);
    defer lock.close(io);
    if (try replica.hasEnrollment(io, root)) return error.QuePaxaReplicaRoot;
    const snapshots = try root.openDir(io, "snapshots", .{ .follow_symlinks = false });
    defer snapshots.close(io);
    const dir = if (retained) try snapshots.openDir(io, "retained", .{ .follow_symlinks = false }) else snapshots;
    defer if (retained) dir.close(io);

    // Stage even retained replacements in snapshots/. The normal orphan
    // collector recognizes this name if the process dies before rename.
    var random: [8]u8 = undefined;
    try io.randomSecure(&random);
    var tmp_buf: [96]u8 = undefined;
    const tmp = try std.fmt.bufPrint(&tmp_buf, "state-{d}-{d}.snap.tmp-{d}", .{
        input.index, input.term, std.mem.readInt(u64, &random, .little),
    });
    var pending = false;
    defer if (pending) snapshot_files.discardFile(io, snapshots, tmp);
    var candidate: File.Stat = undefined;
    var original: File.Stat = undefined;
    const result = blk: {
        const file = try openSource(dir, io, name, input.max_bytes, &original);
        defer file.close(io);
        const staged = try snapshots.createFile(io, tmp, .{ .exclusive = true, .read = true, .permissions = .fromMode(0o600) });
        defer staged.close(io);
        pending = true;
        const outcome = try encrypted.rewrapInspected(a, io, file, staged, input.index, input.term, current, .{ .owner = input.owner, .keyring_path = replacement }, inspector);
        if (outcome.changed) try staged.sync(io);
        candidate = try staged.stat(io);
        break :blk outcome;
    };
    try requireSameFile(original, try dir.statFile(io, name, .{ .follow_symlinks = false }));
    try requireSameFile(candidate, try snapshots.statFile(io, tmp, .{ .follow_symlinks = false }));
    try checkpoint.requireStable(result.changed);
    if (result.changed) {
        try Dir.rename(snapshots, tmp, dir, name, io);
    } else {
        try snapshots.deleteFile(io, tmp);
    }
    pending = false;
    // Rename can advance ctime. Match the staged inode and contents first,
    // then pin its installed generation across both directory barriers.
    const installed = try dir.statFile(io, name, .{ .follow_symlinks = false });
    var expected = if (result.changed) candidate else original;
    if (result.changed) expected.ctime = installed.ctime;
    try requireSameFile(expected, installed);
    // Retry both directory barriers even if a previous rename succeeded.
    if (retained) try fs.syncDirectoryHandlePortable(io, dir);
    try fs.syncDirectoryHandlePortable(io, snapshots);
    try requireSameFile(installed, try Dir.cwd().statFile(io, input.path, .{ .follow_symlinks = false }));
    return encode(a, input, &result, installed.size, try checkpoint.report(result.changed), checkpoint.nativeReturn());
}
