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

//! Read-only audit of a quiescent filesystem artifact or logical replication
//! root. Bind all files (including non-secret fences) to the inventory hash.
//! The separately trusted namespace is required before any payload is read.
const std = @import("std");
const Fs = @import("fs_store.zig").FsStore;
const store = @import("store.zig");
const pages = @import("antfly_local_sources").common_authenticated_pages;
const Sha = std.crypto.hash.sha2.Sha256;
const Digest = [32]u8;
const Allocator = std.mem.Allocator;

const Counts = struct {
    aes: u64 = 0,
    logical: u64 = 0,
    physical: u64 = 0,

    fn record(self: *Counts, size: u64, aes: bool) !void {
        if (!aes) return error.UnsupportedArtifactCipher;
        self.aes += 1;
        self.logical = try std.math.add(u64, self.logical, size);
    }
};

fn less(_: void, a: Digest, b: Digest) bool {
    return std.mem.lessThan(u8, &a, &b);
}

fn fileDigest(file: std.Io.File, io: std.Io, size: u64, scratch: []u8) !Digest {
    var hash = Sha.init(.{});
    var offset: u64 = 0;
    while (offset < size) {
        const buf = scratch[0..@min(scratch.len, size - offset)];
        if (try file.readPositionalAll(io, buf, offset) != buf.len) return error.SourceFileChanged;
        hash.update(buf);
        offset += buf.len;
    }
    return hash.finalResult();
}

fn verifyFloor(io: std.Io, file: std.Io.File, name: []const u8) !void {
    var domain: Digest = undefined;
    if (name.len != 64) return error.ArtifactUploadFenceCorrupt;
    _ = try std.fmt.hexToBytes(&domain, name);
    if (!std.mem.eql(u8, name, &std.fmt.bytesToHex(domain, .lower))) return error.ArtifactUploadFenceCorrupt;
    _ = try Fs.readScopeFloorFile(io, file, domain);
}

const floor_prefix = ".upload-fences-v1/floors/";

const Retention = @import("retained_closure.zig").Record;

pub const SpoolBinding = struct { id: []const u8, retention: ?Retention = null };

pub fn spoolBinding(io: std.Io, file: std.Io.File, path: []const u8, encoded: *[175]u8) !?SpoolBinding {
    const inventory = ".upload-inventory/";
    if (std.mem.startsWith(u8, path, inventory)) {
        const relative = path[inventory.len..];
        const record = try Retention.fromInventory(relative) orelse return null;
        return .{ .id = relative, .retention = record };
    }
    if (std.mem.startsWith(u8, path, ".upload-fences-v1/locks/") and try file.length(io) == 0) return null;
    if (std.mem.startsWith(u8, path, floor_prefix)) {
        try verifyFloor(io, file, path[floor_prefix.len..]);
        return null;
    }
    var parts = std.mem.splitScalar(u8, path, '/');
    const family = parts.next().?;
    const first = parts.next() orelse return error.InvalidArtifactId;
    const second = parts.next() orelse return error.InvalidArtifactId;
    const id = if (std.mem.eql(u8, family, "sha256") and first.len == 2 and second.len == 62)
        try std.fmt.bufPrint(encoded, "sha256:{s}{s}", .{ first, second })
    else if (std.mem.eql(u8, family, "graph") and first.len == 64 and second.len == 32)
        try std.fmt.bufPrint(encoded, "sha256:{s}:graph:{s}:{s}", .{ parts.next() orelse return error.InvalidArtifactId, first, second })
    else
        return error.InvalidArtifactId;
    if (parts.next() != null) return error.InvalidArtifactId;
    _ = try store.sha256ChecksumFromArtifactId(id);
    return .{ .id = id };
}

fn spoolPayload(fs: *const Fs, io: std.Io, file: std.Io.File, path: []const u8, counts: *Counts, scratch: []u8) !void {
    var encoded: [175]u8 = undefined;
    const binding = try spoolBinding(io, file, path, &encoded) orelse return;
    var reader = try fs.mount.?.reader(file, io, binding.id, .none);
    defer reader.deinit();
    // A retained certificate is addressed by its source, not by its own
    // digest. Authenticate every page and require a bounded record size.
    if (binding.retention) |record| try record.checkSize(reader.length);
    var hash = Sha.init(.{});
    var offset: u64 = 0;
    while (offset < reader.length) {
        const buf = scratch[0..@min(scratch.len, reader.length - offset)];
        try reader.readInto(offset, buf);
        if (binding.retention == null) hash.update(buf);
        offset += buf.len;
    }
    if (binding.retention == null) {
        const checksum = try store.sha256ChecksumFromArtifactId(binding.id);
        if (!std.mem.eql(u8, checksum, &std.fmt.bytesToHex(hash.finalResult(), .lower))) return error.ArtifactIntegrityMismatch;
    }
    try counts.record(reader.length, reader.suite == .aes_256_gcm);
}

const Verifier = @import("objectstore").FilesystemClient.ProtectedObjects;

pub const ObjectBinding = struct { bucket: []const u8, key: []const u8 };

/// Null denotes operational metadata, never an unrecognized payload.
pub fn objectBinding(io: std.Io, file: std.Io.File, path: []const u8) !?ObjectBinding {
    var parts = std.mem.splitScalar(u8, path, '/');
    if (!std.mem.eql(u8, parts.next().?, "buckets")) return error.InvalidArtifactId;
    const bucket = parts.next() orelse return error.InvalidArtifactId;
    const kind = parts.next() orelse return error.InvalidArtifactId;
    const key = parts.rest();
    if (bucket.len == 0 or key.len == 0) return error.InvalidArtifactId;
    if (std.mem.eql(u8, kind, "artifact-inventory")) {
        var segments = std.mem.splitScalar(u8, key, '/');
        while (segments.next()) |segment| {
            if (std.mem.eql(u8, segment, "native-query-links")) return error.LinkedGenerationRequiresDrain;
        }
        return null;
    }
    if ((std.mem.eql(u8, kind, "locks") or (std.mem.eql(u8, kind, "objects") and std.mem.startsWith(u8, key, ".upload-fences-v1/locks/"))) and try file.length(io) == 0) return null;
    if (std.mem.eql(u8, kind, "objects") and std.mem.startsWith(u8, key, floor_prefix)) {
        try verifyFloor(io, file, key[floor_prefix.len..]);
        return null;
    }
    // A leftover staging file has no committed object binding. Do not accept
    // it as evidence of a fully authenticated copy.
    if (!std.mem.eql(u8, kind, "objects")) return error.InvalidArtifactId;
    return .{ .bucket = bucket, .key = key };
}

fn objectPayload(verifier: *const Verifier, io: std.Io, file: std.Io.File, path: []const u8, counts: *Counts, scratch: []u8) !void {
    const binding = try objectBinding(io, file, path) orelse return;
    const result = try verifier.verify(io, file, binding.bucket, binding.key, scratch);
    try counts.record(result.length, result.aes256_gcm);
}

/// Document jobs share content-addressed storage with the pgwire spool.
/// They have a distinct envelope owner and may carry a local spool.
pub const Layout = union(enum) {
    objects,
    spool,
    documents: [64]u8,

    pub fn open(self: Layout, a: Allocator, io: std.Io, directory: []const u8, keyring: []const u8, expected: ?Digest) !Fs {
        switch (self) {
            .objects => return Fs.openArtifacts(a, directory, keyring, expected orelse return error.InvalidArguments),
            .spool => return Fs.openReplicationSpool(a, directory, keyring),
            .documents => |owner| {
                var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = keyring };
                var fs = try Fs.openProtected(a, directory, .{ .owner = &owner, .provider = ring.provider() });
                errdefer fs.deinit();
                if (expected) |pin| if (!std.meta.eql(fs.objectNamespace(), pin)) return error.InvalidArtifactKey;
                return fs;
            },
        }
    }
};

pub fn rewrapDocuments(a: Allocator, io: std.Io, directory: []const u8, owner: [64]u8, namespace: Digest, current: []const u8, replacement: []const u8) !void {
    const layout = Layout{ .documents = owner };
    var fs = try layout.open(a, io, directory, current, namespace);
    defer fs.deinit();
    var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = replacement };
    try fs.rewrap(.{ .owner = &owner, .provider = ring.provider() });
    var check = try layout.open(a, io, directory, replacement, namespace);
    defer check.deinit();
}

pub fn run(a: Allocator, io: std.Io, directory: []const u8, expected: ?Digest, keyring: []const u8, layout: Layout, limit: u64) ![]u8 {
    const dir = try std.Io.Dir.cwd().openDir(io, directory, .{ .iterate = true, .follow_symlinks = false });
    defer dir.close(io);
    const lock = try dir.openFile(io, "artifact.key.lock", .{ .follow_symlinks = false });
    defer lock.close(io);
    try lock.lock(io, .shared);
    defer lock.unlock(io);
    const marker = try dir.statFile(io, "artifact.key", .{ .follow_symlinks = false });
    if (marker.kind != .file or marker.size > limit) return error.InvalidArtifactKey;
    var fs = try layout.open(a, io, directory, keyring, expected);
    defer fs.deinit();
    const namespace = expected orelse if (layout == .documents) fs.objectNamespace() else return error.InvalidArguments;
    if (layout == .spool) _ = try fs.verifySpoolIdentity(io, namespace);
    if (layout == .documents) _ = try fs.existingSpoolIdentity(io);
    var verifier: ?Verifier = if (layout != .objects) null else try Verifier.init(a, pages, &fs.mount.?.key);
    defer if (verifier) |*v| v.deinit();
    const dependency = fs.keyDependency().?;
    var envelope: Digest = undefined;
    Sha.hash(fs.mount.?.encoded, &envelope, .{});
    var counts: Counts = .{};
    var leaves: std.ArrayList(Digest) = .empty;
    defer leaves.deinit(a);
    const scratch = try a.alloc(u8, 256 * 1024);
    defer {
        std.crypto.secureZero(u8, scratch);
        a.free(scratch);
    }
    var found_key = false;
    var found_lock = false;
    var walker = try dir.walk(a);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        if (entry.kind == .directory) continue;
        if (entry.kind != .file or leaves.items.len >= 2 * 1024 * 1024) return error.InvalidArtifactInventory;
        const file = try dir.openFile(io, entry.path, .{ .follow_symlinks = false });
        defer file.close(io);
        const before = try file.stat(io);
        if (before.kind != .file or before.size > limit - counts.physical) return error.BackupInputLimitExceeded;
        counts.physical += before.size;
        const digest = try fileDigest(file, io, before.size, scratch);
        if (std.mem.eql(u8, entry.path, "artifact.key")) {
            if (!std.meta.eql(digest, envelope)) return error.SourceFileChanged;
            found_key = true;
        } else if (std.mem.eql(u8, entry.path, "artifact.key.lock")) {
            if (before.size != 0 or before.inode != (try lock.stat(io)).inode) return error.SourceFileChanged;
            found_lock = true;
        } else if (layout != .objects) try spoolPayload(&fs, io, file, entry.path, &counts, scratch) else try objectPayload(&verifier.?, io, file, entry.path, &counts, scratch);
        const after = try dir.statFile(io, entry.path, .{ .follow_symlinks = false });
        if (after.kind != .file or before.inode != after.inode or before.size != after.size or before.ctime.toNanoseconds() != after.ctime.toNanoseconds()) return error.SourceFileChanged;
        var leaf = Sha.init(.{});
        leaf.update(entry.path);
        leaf.update(&digest);
        try leaves.append(a, leaf.finalResult());
    }
    if (!found_key or !found_lock) return error.InvalidArtifactInventory;
    std.mem.sortUnstable(Digest, leaves.items, {}, less);
    var tree = Sha.init(.{});
    tree.update("antfly/artifact-inventory/v1\x00");
    tree.update(std.mem.sliceAsBytes(leaves.items));
    // The spool namespace also depends on the inventory incarnation.
    // Identify the actual root key across rewraps and retained copies.
    var data_key_id: Digest = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(&data_key_id, "antfly/artifact-data-key-id/v1", &fs.mount.?.key);
    const data_key_label = "artifact-data:v1:" ++ std.fmt.bytesToHex(&data_key_id, .lower);
    return dependency.reportJson(a, .root_envelope, .{
        .data_key_id = &data_key_label,
        .format = @as([]const u8, switch (layout) {
            .spool => "pgwire_spool",
            .documents => "workflow_artifacts",
            .objects => "artifact_root",
        }),
        .namespace = &std.fmt.bytesToHex(&namespace, .lower),
        .sha256 = &std.fmt.bytesToHex(tree.finalResult(), .lower),
        .envelope_sha256 = &std.fmt.bytesToHex(&envelope, .lower),
        .verified_object_count = counts.aes,
        .file_count = leaves.items.len,
        .logical_bytes = counts.logical,
        .physical_bytes = counts.physical,
        .object_cipher_counts = .{ .@"aes256-gcm" = counts.aes },
    }, .{});
}
