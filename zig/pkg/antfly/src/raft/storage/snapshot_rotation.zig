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
const replica = @import("../../replication/replica_root.zig");
const encrypted = @import("snapshot_payload_encryption.zig");
const Dir = std.Io.Dir;
const File = std.Io.File;
const A = std.mem.Allocator;

const apply_snapshot = @import("../../data/storage/managed_apply_snapshot.zig");

pub const Transfer = struct {
    keyring: []const u8,
    scope: [16]u8,
};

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
    if (before.kind != after.kind or before.inode != after.inode or before.size != after.size or
        !std.meta.eql(before.mtime, after.mtime) or !std.meta.eql(before.ctime, after.ctime)) return error.SourceFileChanged;
}

fn openSource(dir: Dir, io: std.Io, name: []const u8, limit: u64, original: *File.Stat) !File {
    const info = try dir.statFile(io, name, .{ .follow_symlinks = false });
    if (info.kind != .file) return error.InvalidSnapshot;
    if (info.size > limit) return error.SnapshotPayloadTooLarge;
    const file = try dir.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
    errdefer file.close(io);
    try requireSameFile(info, try file.stat(io));
    original.* = info;
    return file;
}

fn encode(a: A, input: Input, result: *const encrypted.Verification, size: u64, keys: ?apply_snapshot.TransferKeys) ![]u8 {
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
        .transfer_scope = if (input.transfer) |transfer| std.fmt.bytesToHex(transfer.scope, .lower) else null,
        .transfer_ciphers = if (keys) |ids| ids.ciphers else null,
        .transfer_dependencies = if (keys) |ids| ids.descriptors() else null,
        .transfer_materialization = if (keys) |ids| std.fmt.bytesToHex(ids.materialization, .lower) else null,
        .payload_key_id = if (keys) |ids| ids.payload.key_id else null,
        .witness_key_id = if (keys != null and keys.?.witness != null) keys.?.witness.?.key_id else null,
        .primary_key_id = if (keys != null and keys.?.primary != null) keys.?.primary.?.key_id else null,
        .frozen_key_id = if (keys != null and keys.?.frozen != null) keys.?.frozen.?.key_id else null,
    };
    const dep = result.dependency();
    if (keys != null) return dep.reportJson(a, .raft_snapshot, fields, .{});
    return dep.reportJson(a, .raft_snapshot, fields, .{ .emit_null_optional_fields = false });
}

fn groupFromOwner(owner: []const u8) !u64 {
    const prefix = "antfly/data-raft/wal/v1/";
    if (!std.mem.startsWith(u8, owner, prefix)) return error.InvalidSnapshot;
    var parts = std.mem.splitScalar(u8, owner[prefix.len..], '/');
    const root = parts.first();
    if (root.len != 32 or std.mem.allEqual(u8, root, '0')) return error.InvalidSnapshot;
    for (root) |ch| if (!std.ascii.isHex(ch) or std.ascii.isUpper(ch)) return error.InvalidSnapshot;
    const group = try std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidSnapshot, 10);
    const node = try std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidSnapshot, 10);
    var canonical: [128]u8 = undefined;
    if (group == 0 or node == 0 or !std.mem.eql(u8, owner, try std.fmt.bufPrint(&canonical, prefix ++ "{s}/{d}/{d}", .{ root, group, node }))) return error.InvalidSnapshot;
    return group;
}

fn verifyTransfer(a: A, io: std.Io, file: File, input: Input, current: encrypted.Config, transfer: Transfer, before: File.Stat) ![]u8 {
    const group = try groupFromOwner(input.owner);
    var ring: @import("antfly_local_sources").common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring };
    const authority: apply_snapshot.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
    var audit: encrypted.CiphertextAudit = .{};
    var opened = try encrypted.Open.initAudited(a, file, io, input.index, input.term, current, &audit);
    var transferred = false;
    defer if (!transferred) opened.deinit();
    audit.frames = .init(.{});
    const witness = try opened.manifest(a);
    defer {
        std.crypto.secureZero(u8, witness);
        a.free(witness);
    }
    const stream = try encrypted.BodyReader.fromOpened(a, opened, witness, .{});
    transferred = true;
    defer stream.deinit();
    const keys = try authority.verifyTransferKeys(a, io, group, input.index, input.term, &stream.interface, witness, input.max_bytes);
    defer keys.deinit(a);
    try stream.finish();
    const verified = try encrypted.finishAudit(&stream.opened);
    try requireSameFile(before, try Dir.cwd().statFile(io, input.path, .{ .follow_symlinks = false }));
    return encode(a, input, &verified, before.size, keys);
}

pub fn run(a: A, io: std.Io, input: Input) ![]u8 {
    if (input.transfer != null and input.replacement != null) return error.InvalidArguments;
    const current: encrypted.Config = .{ .owner = input.owner, .keyring_path = input.keyring };
    const replacement = input.replacement orelse {
        var before: File.Stat = undefined;
        const file = try openSource(.cwd(), io, input.path, input.max_bytes, &before);
        defer file.close(io);
        if (input.transfer) |transfer| return verifyTransfer(a, io, file, input, current, transfer, before);
        const verified = try encrypted.verify(a, io, file, input.index, input.term, current);
        try requireSameFile(before, try Dir.cwd().statFile(io, input.path, .{ .follow_symlinks = false }));
        return encode(a, input, &verified, before.size, null);
    };

    // Catalog-managed cohort snapshots have additional pinned evidence.
    // Their wrappers must not be changed by an ordinary voter operation.
    if (!std.mem.startsWith(u8, input.owner, "antfly/data-raft/wal/v1/")) return error.InvalidSnapshot;
    const name = std.fs.path.basename(input.path);
    const parent = std.fs.path.dirname(input.path) orelse return error.InvalidSnapshot;
    const retained = std.mem.eql(u8, std.fs.path.basename(parent), "retained");
    const base = if (retained) std.fs.path.dirname(parent) orelse return error.InvalidSnapshot else parent;
    if (!std.mem.eql(u8, std.fs.path.basename(base), "snapshots")) return error.InvalidSnapshot;
    if (retained) {
        if (name.len != 69 or !std.mem.endsWith(u8, name, ".snap")) return error.InvalidSnapshotRetention;
        for (name[0..64]) |byte| if (!std.ascii.isHex(byte)) return error.InvalidSnapshotRetention;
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
    defer if (pending) snapshots.deleteFile(io, tmp) catch {};
    var candidate: File.Stat = undefined;
    var original: File.Stat = undefined;
    const result = blk: {
        const file = try openSource(dir, io, name, input.max_bytes, &original);
        defer file.close(io);
        const staged = try snapshots.createFile(io, tmp, .{ .exclusive = true, .read = true, .permissions = .fromMode(0o600) });
        defer staged.close(io);
        pending = true;
        const outcome = try encrypted.rewrap(a, io, file, staged, input.index, input.term, current, .{ .owner = input.owner, .keyring_path = replacement });
        if (outcome.changed) try staged.sync(io);
        candidate = try staged.stat(io);
        break :blk outcome;
    };
    try requireSameFile(original, try dir.statFile(io, name, .{ .follow_symlinks = false }));
    try requireSameFile(candidate, try snapshots.statFile(io, tmp, .{ .follow_symlinks = false }));
    if (result.changed) {
        try Dir.rename(snapshots, tmp, dir, name, io);
    } else {
        try snapshots.deleteFile(io, tmp);
    }
    pending = false;
    // Retry both directory barriers even if a previous rename succeeded.
    if (retained) try fs.syncDirectoryHandlePortable(io, dir);
    try fs.syncDirectoryHandlePortable(io, snapshots);
    return encode(a, input, &result, if (result.changed) candidate.size else original.size, null);
}
