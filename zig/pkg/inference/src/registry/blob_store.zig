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

//! Content-addressed blob store shared by every managed model installation.
//!
//! Verified artifacts are cloned into `<models_dir>/.antfly-blobs/sha256/
//! <aa>/<digest>`. A later pull of any model or variant whose artifact has the
//! same SHA-256 clones the blob into its staging tree instead of downloading
//! it again, and a finished download that duplicates an existing blob is
//! replaced by a clone of that blob so the bytes are stored once.
//!
//! Clones, not hard links. A copy-on-write clone (APFS `clonefile`, Btrfs/XFS
//! `FICLONE`) shares data blocks but gets its own inode and metadata. Loaded
//! runtimes fingerprint artifacts by inode, size, mtime and ctime; a shared
//! hard-link inode would let one installation's pull, prune or removal change
//! another installation's ctime and force spurious reloads or snapshot
//! conflicts. Clones keep every installation's identity independent, and a
//! write to one clone can never reach another.
//!
//! Filesystems without clones (ext4, tmpfs, cross-device stores) never get a
//! store copy, because a full copy would double disk use. Pulls there behave
//! exactly as before: every operation here is best effort and never fails the
//! caller's pull.
//!
//! Garbage collection is receipt-driven: a blob is unreferenced when no
//! published managed receipt under the models directory names its digest.
//! Deleting a blob only releases blocks no installation still shares.

const std = @import("std");
const builtin = @import("builtin");

/// Hidden from model discovery, which skips dot-prefixed entries.
pub const dir_name = ".antfly-blobs";
const digest_hex_len = 64;
const temp_suffix = ".antfly-blob-tmp";

pub fn storeDirAlloc(allocator: std.mem.Allocator, models_dir: []const u8) ![]u8 {
    return std.fs.path.join(allocator, &.{ models_dir, dir_name });
}

pub fn isDigest(hex: []const u8) bool {
    if (hex.len != digest_hex_len) return false;
    for (hex) |c| if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return false;
    return true;
}

pub fn blobPathAlloc(allocator: std.mem.Allocator, store_dir: []const u8, sha256_hex: []const u8) ![]u8 {
    return std.fmt.allocPrint(allocator, "{s}/sha256/{s}/{s}", .{ store_dir, sha256_hex[0..2], sha256_hex });
}

fn fileSha256Matches(io: std.Io, path: []const u8, expected_hex: []const u8) !bool {
    var file = std.Io.Dir.cwd().openFile(io, path, .{}) catch |err| switch (err) {
        error.Canceled => return err,
        else => return false,
    };
    defer file.close(io);
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [64 * 1024]u8 = undefined;
    while (true) {
        const n = file.readStreaming(io, &.{buf[0..]}) catch |err| switch (err) {
            error.EndOfStream => 0,
            error.Canceled => return err,
            else => return false,
        };
        if (n == 0) break;
        hasher.update(buf[0..n]);
    }
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    const actual = std.fmt.bytesToHex(digest, .lower);
    return std.ascii.eqlIgnoreCase(&actual, expected_hex);
}

const Darwin = struct {
    const CLONE_NOFOLLOW: u32 = 0x0001;
    extern "c" fn clonefile(src: [*:0]const u8, dst: [*:0]const u8, flags: u32) c_int;
};

/// FICLONE: _IOW(0x94, 9, int).
const linux_ficlone: u32 = 0x40049409;

/// Create `dst` (which must not exist) as a copy-on-write clone of `src`.
/// Returns false when the platform or filesystem cannot clone.
fn cloneNew(allocator: std.mem.Allocator, io: std.Io, src: []const u8, dst: []const u8) !bool {
    switch (builtin.os.tag) {
        .macos, .ios, .tvos, .watchos, .visionos => {
            if (!builtin.link_libc) return false;
            const src_z = try allocator.dupeSentinel(u8, src, 0);
            defer allocator.free(src_z);
            const dst_z = try allocator.dupeSentinel(u8, dst, 0);
            defer allocator.free(dst_z);
            while (true) switch (std.posix.errno(Darwin.clonefile(src_z.ptr, dst_z.ptr, Darwin.CLONE_NOFOLLOW))) {
                .SUCCESS => return true,
                .INTR => continue,
                else => return false,
            };
        },
        .linux => {
            const cwd = std.Io.Dir.cwd();
            var source = cwd.openFile(io, src, .{}) catch |err| switch (err) {
                error.Canceled => return err,
                else => return false,
            };
            defer source.close(io);
            var dest = cwd.createFile(io, dst, .{ .exclusive = true }) catch |err| switch (err) {
                error.Canceled => return err,
                else => return false,
            };
            const rc = std.os.linux.ioctl(dest.handle, linux_ficlone, @as(usize, @intCast(source.handle)));
            dest.close(io);
            if (std.os.linux.errno(rc) != .SUCCESS) {
                cwd.deleteFile(io, dst) catch {};
                return false;
            }
            return true;
        },
        else => return false,
    }
}

/// Atomically replace (or create) `dst` with a clone of `src`: clone to a
/// sibling temporary name, then rename over the destination so readers never
/// see it missing. Returns false when cloning is unavailable.
const CloneMode = union(enum) {
    publish,
    repair,
    materialize: struct { digest: []const u8, max_bytes: u64 },
};

fn cloneOver(allocator: std.mem.Allocator, io: std.Io, src: []const u8, dst: []const u8, mode: CloneMode) !bool {
    const cwd = std.Io.Dir.cwd();
    var nonce: [16]u8 = undefined;
    io.random(&nonce);
    // A killed clone can always be collected from the store. Its temporary
    // must never become an unlisted file in a published staging tree.
    const blob = if (mode == .materialize) src else dst;
    const temp = try std.fmt.allocPrint(allocator, "{s}/.{s}{s}", .{ std.fs.path.dirname(blob) orelse ".", std.fmt.bytesToHex(nonce, .lower), temp_suffix });
    defer allocator.free(temp);
    if (!try cloneNew(allocator, io, src, temp)) return false;
    defer cwd.deleteFile(io, temp) catch {};
    if (mode == .materialize) {
        // Verify the private snapshot we will publish. The store pathname
        // can be replaced or pruned by another process at any time.
        const stat = try cwd.statFile(io, temp, .{ .follow_symlinks = false });
        if (stat.kind != .file) return false;
        if (stat.size > mode.materialize.max_bytes) return false;
        if (!try fileSha256Matches(io, temp, mode.materialize.digest)) return false;
    }
    const file = try cwd.openFile(io, temp, .{});
    defer file.close(io);
    try file.sync(io);
    if (mode == .publish) {
        try std.Io.Dir.renamePreserve(cwd, temp, cwd, dst, io);
    } else try std.Io.Dir.rename(cwd, temp, cwd, dst, io);
    return true;
}

fn bestEffortClone(allocator: std.mem.Allocator, io: std.Io, src: []const u8, dst: []const u8, mode: CloneMode) !bool {
    return cloneOver(allocator, io, src, dst, mode) catch |err| switch (err) {
        error.Canceled, error.OutOfMemory => return err,
        else => false,
    };
}

/// Clone a verified blob into `dest_path` instead of downloading it. Returns
/// true when `dest_path` now holds the expected bytes. A damaged blob is rejected and repaired by the next adoption.
pub fn reuse(
    allocator: std.mem.Allocator,
    io: std.Io,
    store_dir: []const u8,
    sha256_hex: []const u8,
    dest_path: []const u8,
    max_bytes: u64,
) !bool {
    if (!isDigest(sha256_hex)) return false;
    const blob = try blobPathAlloc(allocator, store_dir, sha256_hex);
    defer allocator.free(blob);
    const cwd = std.Io.Dir.cwd();
    cwd.access(io, blob, .{}) catch |err| switch (err) {
        error.Canceled => return err,
        else => return false,
    };
    if (std.fs.path.dirname(dest_path)) |parent| cwd.createDirPath(io, parent) catch |err| switch (err) {
        error.Canceled => return err,
        else => return false,
    };
    return bestEffortClone(allocator, io, blob, dest_path, .{ .materialize = .{ .digest = sha256_hex, .max_bytes = max_bytes } });
}

/// Record a verified artifact in the store, and when an identical blob was
/// already stored, replace `path` with a clone of it so both installations
/// share the same blocks. Never fails the caller's pull.
pub fn adopt(
    allocator: std.mem.Allocator,
    io: std.Io,
    store_dir: []const u8,
    sha256_hex: []const u8,
    path: []const u8,
) !void {
    if (!isDigest(sha256_hex)) return;
    const blob = try blobPathAlloc(allocator, store_dir, sha256_hex);
    defer allocator.free(blob);
    const cwd = std.Io.Dir.cwd();
    cwd.createDirPath(io, std.fs.path.dirname(blob).?) catch |err| switch (err) {
        error.Canceled => return err,
        else => return,
    };

    if (cwd.access(io, blob, .{})) |_| {} else |err| switch (err) {
        error.Canceled => return err,
        error.FileNotFound => {
            // Concurrent first publishers keep the winner's inode and share
            // its blocks, even when both have already downloaded the bytes.
            if (try bestEffortClone(allocator, io, path, blob, .publish)) return;
            cwd.access(io, blob, .{}) catch |check_err| switch (check_err) {
                error.Canceled => return check_err,
                else => return,
            };
        },
        else => return,
    }
    // The staged artifact has already been verified. A larger cache entry
    // cannot be its clone and need not be read before repair.
    const verified = cwd.statFile(io, path, .{}) catch |err| switch (err) {
        error.Canceled => return err,
        else => return,
    };
    if (try bestEffortClone(allocator, io, blob, path, .{ .materialize = .{ .digest = sha256_hex, .max_bytes = verified.size } })) return;
    // Missing or damaged store entry. Publish a complete clone of the
    // verified staging artifact under its digest.
    _ = try bestEffortClone(allocator, io, path, blob, .repair);
}

pub const PruneStats = struct {
    blobs_removed: u64 = 0,
    bytes_removed: u64 = 0,
    blobs_kept: u64 = 0,
    bytes_kept: u64 = 0,
};

/// Remove blobs whose digest is not in `referenced` (the SHA-256 digests named
/// by published receipts). With `dry_run`, only report. Byte counts are the
/// logical blob sizes; space actually released excludes blocks still shared
/// with installations.
pub fn prune(
    allocator: std.mem.Allocator,
    io: std.Io,
    models_dir: []const u8,
    referenced: *const std.StringHashMapUnmanaged(void),
    dry_run: bool,
) !PruneStats {
    var stats: PruneStats = .{};
    const store_path = try storeDirAlloc(allocator, models_dir);
    defer allocator.free(store_path);
    var store = std.Io.Dir.cwd().openDir(io, store_path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return stats,
        else => return err,
    };
    defer store.close(io);
    var top = store.openDir(io, "sha256", .{ .iterate = true, .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return stats,
        else => return err,
    };
    defer top.close(io);
    var shards = top.iterate();
    while (try shards.next(io)) |shard| {
        if (shard.kind != .directory or shard.name.len != 2 or !std.ascii.isHex(shard.name[0]) or !std.ascii.isHex(shard.name[1])) continue;
        var dir = top.openDir(io, shard.name, .{ .iterate = true, .follow_symlinks = false }) catch continue;
        defer dir.close(io);
        var entries = dir.iterate();
        while (try entries.next(io)) |entry| {
            // Leftover temporaries from an interrupted clone.
            if (std.mem.endsWith(u8, entry.name, temp_suffix)) {
                if (!dry_run) dir.deleteFile(io, entry.name) catch {};
                continue;
            }
            if (entry.kind != .file or !isDigest(entry.name) or !std.mem.startsWith(u8, entry.name, shard.name)) continue;
            const stat = dir.statFile(io, entry.name, .{ .follow_symlinks = false }) catch continue;
            if (referenced.contains(entry.name)) {
                stats.blobs_kept += 1;
                stats.bytes_kept += stat.size;
                continue;
            }
            if (!dry_run) dir.deleteFile(io, entry.name) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            stats.blobs_removed += 1;
            stats.bytes_removed += stat.size;
        }
    }
    return stats;
}

fn testRoot(allocator: std.mem.Allocator, tmp: *std.testing.TmpDir) ![]u8 {
    return std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
}

fn sha256Hex(bytes: []const u8) [64]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// Store tests need a cloning filesystem (APFS, Btrfs, XFS).
fn requireClones(allocator: std.mem.Allocator, io: std.Io, tmp: *std.testing.TmpDir, root: []const u8) !void {
    try tmp.dir.writeFile(io, .{ .sub_path = "probe", .data = "probe" });
    const src = try std.fs.path.join(allocator, &.{ root, "probe" });
    defer allocator.free(src);
    const dst = try std.fs.path.join(allocator, &.{ root, "probe.clone" });
    defer allocator.free(dst);
    if (!try cloneNew(allocator, io, src, dst)) return error.SkipZigTest;
}

test "blob store clones identical artifacts without sharing inodes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try testRoot(a, &tmp);
    defer a.free(root);
    try requireClones(a, io, &tmp, root);
    const store = try storeDirAlloc(a, root);
    defer a.free(store);

    const payload = "identical weights";
    const digest = sha256Hex(payload);
    try tmp.dir.createDirPath(io, "first");
    try tmp.dir.createDirPath(io, "second");
    try tmp.dir.writeFile(io, .{ .sub_path = "first/model.gguf", .data = payload });
    try tmp.dir.writeFile(io, .{ .sub_path = "second/model.gguf", .data = payload });
    const first = try std.fs.path.join(a, &.{ root, "first/model.gguf" });
    defer a.free(first);
    const second = try std.fs.path.join(a, &.{ root, "second/model.gguf" });
    defer a.free(second);

    const first_before = try tmp.dir.statFile(io, "first/model.gguf", .{});
    try adopt(a, io, store, &digest, first);
    try adopt(a, io, store, &digest, second);

    const blob = try blobPathAlloc(a, store, &digest);
    defer a.free(blob);
    const blob_stat = try std.Io.Dir.cwd().statFile(io, blob, .{});
    const s1 = try tmp.dir.statFile(io, "first/model.gguf", .{});
    const s2 = try tmp.dir.statFile(io, "second/model.gguf", .{});
    // Every installation keeps an independent identity: storing a blob never
    // touches the source inode's metadata.
    try std.testing.expect(s1.inode != s2.inode and s1.inode != blob_stat.inode);
    try std.testing.expectEqual(first_before.inode, s1.inode);
    try std.testing.expect(std.meta.eql(first_before.ctime, s1.ctime));
    try std.testing.expectEqual(@as(@TypeOf(s1.nlink), 1), s1.nlink);
    const got = try tmp.dir.readFileAlloc(io, "second/model.gguf", a, .limited(1024));
    defer a.free(got);
    try std.testing.expectEqualStrings(payload, got);
}

test "blob store reuse clones a verified blob and rejects a damaged one" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try testRoot(a, &tmp);
    defer a.free(root);
    try requireClones(a, io, &tmp, root);
    const store = try storeDirAlloc(a, root);
    defer a.free(store);

    const payload = "tokenizer bytes";
    const digest = sha256Hex(payload);
    try tmp.dir.createDirPath(io, "seed");
    try tmp.dir.writeFile(io, .{ .sub_path = "seed/tokenizer.json", .data = payload });
    const seed = try std.fs.path.join(a, &.{ root, "seed/tokenizer.json" });
    defer a.free(seed);
    try adopt(a, io, store, &digest, seed);

    const staged = try std.fs.path.join(a, &.{ root, "staging/nested/tokenizer.json" });
    defer a.free(staged);
    try std.testing.expect(!try reuse(a, io, store, &digest, staged, payload.len - 1));
    try std.testing.expect(try reuse(a, io, store, &digest, staged, 1024));
    const got = try tmp.dir.readFileAlloc(io, "staging/nested/tokenizer.json", a, .limited(1024));
    defer a.free(got);
    try std.testing.expectEqualStrings(payload, got);

    // Damage cannot reach staging, and adoption repairs the blob.
    const blob = try blobPathAlloc(a, store, &digest);
    defer a.free(blob);
    try std.Io.Dir.cwd().deleteFile(io, blob);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = blob, .data = "oversized corrupted payload" });
    const other = try std.fs.path.join(a, &.{ root, "other/tokenizer.json" });
    defer a.free(other);
    try std.testing.expect(!try reuse(a, io, store, &digest, other, 1024));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, other, .{}));
    try adopt(a, io, store, &digest, seed);
    try std.testing.expect(try reuse(a, io, store, &digest, other, 1024));
}

test "blob store reuse reports a missing blob without touching the destination" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try testRoot(a, &tmp);
    defer a.free(root);
    const store = try storeDirAlloc(a, root);
    defer a.free(store);
    const digest = sha256Hex("absent");
    const dest = try std.fs.path.join(a, &.{ root, "m/model.gguf" });
    defer a.free(dest);
    try std.testing.expect(!try reuse(a, io, store, &digest, dest, 1024));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, dest, .{}));
    // Malformed digests are never used as store paths.
    try std.testing.expect(!try reuse(a, io, store, "../../etc/passwd", dest, 1024));
}

test "blob store prune removes only blobs no receipt references" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try testRoot(a, &tmp);
    defer a.free(root);
    const store = try storeDirAlloc(a, root);
    defer a.free(store);

    const kept_digest = sha256Hex("kept");
    const gone_digest = sha256Hex("gone");
    for ([_]struct { digest: [64]u8, bytes: []const u8 }{ .{ .digest = kept_digest, .bytes = "kept" }, .{ .digest = gone_digest, .bytes = "gone" } }) |blob| {
        const path = try blobPathAlloc(a, store, &blob.digest);
        defer a.free(path);
        try std.Io.Dir.cwd().createDirPath(io, std.fs.path.dirname(path).?);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = blob.bytes });
    }
    var referenced: std.StringHashMapUnmanaged(void) = .empty;
    defer referenced.deinit(a);
    try referenced.put(a, &kept_digest, {});

    const dry = try prune(a, io, root, &referenced, true);
    try std.testing.expectEqual(@as(u64, 1), dry.blobs_removed);
    const done = try prune(a, io, root, &referenced, false);
    try std.testing.expectEqual(@as(u64, 1), done.blobs_removed);
    try std.testing.expectEqual(@as(u64, 1), done.blobs_kept);
    const again = try prune(a, io, root, &referenced, false);
    try std.testing.expectEqual(@as(u64, 0), again.blobs_removed);
}
