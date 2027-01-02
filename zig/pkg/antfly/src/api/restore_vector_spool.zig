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

//! Authenticated physical primary and source-vector files for the read-only restore decoder.
const std = @import("std");
const local = @import("antfly_local_sources");
const native = local.storage_db_native_backup;
const source_mod = local.segment_source;
const Storage = local.storage_lsm_backend.Storage;
const staging = local.storage_db_restore_staging_contract;
const spool = @import("restore_spool.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const sha = std.crypto.hash.sha2.Sha256;
const materialization = @import("restore_materialization.zig");

pub const basename = ".restore-vector-spool";
pub const marker_name = "scope.enc";
const marker_domain = "antfly/restore/vector-tree/v1";
pub const inventory_name = "inventory.enc";
const inventory_domain = "antfly/restore/verified-vector-inventory/v1";
const inventory_record_bytes = 12;

pub const primary_basename = ".restore-primary-spool";

/// The authenticated manifest determines whether the physical primary needs
/// an encrypted decoder. Never infer this policy from missing local files.
pub fn plaintextPrimary(manifest: *const native.Manifest) bool {
    if (native.isLogical(manifest)) return false;
    for (manifest.artifacts) |artifact| {
        if (artifact.role == .primary and std.mem.eql(u8, artifact.path, "primary-lsm/" ++ local.common_directory_key.basename)) return false;
    }
    return true;
}

/// A materialized primary is a retained decoder. Give it its own auditable
/// directory envelope, independent of the resumable transfer's progress key.
fn primaryCipher(alloc: std.mem.Allocator, io: std.Io, tree: []const u8, key: local.common_directory_key.Managed, create: bool) !spool.Cipher {
    const directory = local.common_directory_key;
    const path = try std.fs.path.join(alloc, &.{ std.fs.path.dirname(tree).?, directory.basename });
    defer alloc.free(path);
    var material = blk: {
        const bytes = native.readFileAlloc(alloc, io, path, directory.max_envelope_bytes) catch |err| {
            if (err != error.FileNotFound or !create) return err;
            var fresh = try directory.Material.create(io);
            defer std.crypto.secureZero(u8, &fresh.key);
            errdefer fresh.deinit();
            const wrapped = try fresh.wrapTracked(alloc, io, key);
            defer alloc.free(wrapped.encoded);
            fresh.registration = try wrapped.dependency.register(alloc);
            try materialization.writeAtomic(alloc, io, path, wrapped.encoded);
            break :blk fresh;
        };
        defer alloc.free(bytes);
        break :blk try directory.open(alloc, key, bytes);
    };
    defer material.deinit();
    var cipher: spool.Cipher = .{
        .file = .{ .key = undefined, .file_id = material.store_id, .suite = .aes256_gcm },
        .registration = try material.takeRegistration(),
    };
    std.crypto.auth.hmac.sha2.HmacSha256.create(&cipher.file.key, "antfly/restore/physical-primary/v1", &material.key);
    return cipher;
}

pub fn openTree(alloc: std.mem.Allocator, io: std.Io, path: []const u8, scope: staging.Scope, key: local.common_directory_key.Managed, create: bool) !spool.Cipher {
    const marker = try std.fs.path.join(alloc, &.{ path, marker_name });
    defer alloc.free(marker);
    const binding = scope.digest();
    const record = native.readFileAlloc(alloc, io, marker, spool.overhead) catch |err| switch (err) {
        error.FileNotFound => if (create) null else return err,
        else => return err,
    };
    defer if (record) |bytes| alloc.free(bytes);
    if (create) try fs.createDirPathPortable(io, path);
    var cipher = if (std.mem.eql(u8, std.fs.path.basename(path), primary_basename))
        try primaryCipher(alloc, io, path, key, create and record == null)
    else
        try spool.openCipher(alloc, io, path, marker, key);
    errdefer cipher.deinit();
    if (record) |bytes| {
        if (bytes.len != spool.overhead) return error.InvalidRestoreSourceCheckpoint;
        cipher.openAt(marker_domain, 0, &binding, bytes, &.{}) catch return error.InvalidRestoreSourceCheckpoint;
    } else {
        var sealed: [spool.overhead]u8 = undefined;
        try cipher.sealAt(io, marker_domain, 0, &binding, &.{}, &sealed);
        // A protected marker, envelope and their directory must survive before
        // any durable cursor can acknowledge this tree.
        try materialization.writeAtomic(alloc, io, marker, &sealed);
        const parent = std.fs.path.dirname(path).?;
        try fs.syncDirPortable(io, parent);
        try fs.syncDirPortable(io, std.fs.path.dirname(parent).?);
    }
    return cipher;
}

fn partPath(alloc: std.mem.Allocator, root: []const u8, identity: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    sha.hash(identity, &digest, .{});
    return std.fs.path.join(alloc, &.{ root, &std.fmt.bytesToHex(digest, .lower) });
}

fn openPart(alloc: std.mem.Allocator, io: std.Io, root: []const u8, identity: []const u8, size: u64, cipher: *const spool.Cipher) !spool.Spool {
    const part = try partPath(alloc, root, identity);
    defer alloc.free(part);
    try fs.createDirPathPortable(io, part);
    const path = try std.fs.path.join(alloc, &.{ part, "body.enc" });
    defer alloc.free(path);
    return spool.Spool.openTreeFile(alloc, io, path, size, cipher, identity, false);
}

/// Receives the vector files in the same order and from the same bytes as
/// the whole-tree digest. Call finish only after the digest has matched.
pub const LegacyTransfer = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    scope: staging.Scope,
    key: local.common_directory_key.Managed,
    cipher: ?spool.Cipher = null,
    inventory: std.ArrayList(u8) = .empty,
    active: ?spool.Spool = null,
    active_name_start: usize = 0,
    active_offset: u64 = 0,

    pub fn deinit(self: *LegacyTransfer) void {
        if (self.active) |*file| file.deinit();
        if (self.cipher) |*cipher| cipher.deinit();
        std.crypto.secureZero(u8, self.inventory.items);
        self.inventory.deinit(self.alloc);
    }

    pub fn write(self: *LegacyTransfer, path: []const u8, size: u64, offset: u64, bytes: []const u8, tail: []u8) !void {
        if (offset == 0) {
            if (self.active != null or !native.isSourceVectorPath(path)) return error.BackupArtifactIntegrityMismatch;
            const available = native.max_manifest_bytes - self.inventory.items.len;
            if (available < inventory_record_bytes or path.len > available - inventory_record_bytes)
                return error.NativeBackupManifestTooLarge;
            if (self.cipher == null) self.cipher = try openTree(self.alloc, self.io, self.root, self.scope, self.key, true);
            try self.inventory.ensureUnusedCapacity(self.alloc, inventory_record_bytes + path.len);
            var header: [inventory_record_bytes]u8 = undefined;
            std.mem.writeInt(u64, header[0..8], size, .little);
            std.mem.writeInt(u32, header[8..12], @intCast(path.len), .little);
            self.active = try openPart(self.alloc, self.io, self.root, path, size, &self.cipher.?);
            self.active_offset = 0;
            self.inventory.appendSliceAssumeCapacity(&header);
            self.active_name_start = self.inventory.items.len;
            self.inventory.appendSliceAssumeCapacity(path);
        }

        const active = if (self.active) |*file| file else return error.BackupArtifactIntegrityMismatch;
        if (self.active_offset != offset or active.total != size or
            !std.mem.eql(u8, self.inventory.items[self.active_name_start..], path))
            return error.BackupArtifactIntegrityMismatch;
        if (bytes.len != 0) _ = try active.append(offset, bytes, tail);
        self.active_offset += bytes.len;
        if (self.active_offset == size) {
            try active.file.sync(self.io);
            active.deinit();
            self.active = null;
        }
    }

    pub fn finish(self: *const LegacyTransfer) !?[]const u8 {
        if (self.active != null) return error.BackupArtifactIntegrityMismatch;
        const cipher = if (self.cipher) |*key| key else return null;
        const path = try std.fs.path.join(self.alloc, &.{ self.root, inventory_name });
        defer self.alloc.free(path);
        const sealed = try self.alloc.alloc(u8, self.inventory.items.len + spool.overhead);
        defer self.alloc.free(sealed);
        try cipher.sealAt(self.io, inventory_domain, 0, &self.scope.digest(), self.inventory.items, sealed);
        try materialization.writeAtomic(self.alloc, self.io, path, sealed);
        return self.root;
    }
};

pub fn stepPart(alloc: std.mem.Allocator, io: std.Io, location: *@import("backups.zig").BackupLocation, snapshot: []const u8, root: []const u8, artifact: native.Artifact, scope: staging.Scope, cipher: *const spool.Cipher, cancellation: @import("antfly_cancellation").CancellationToken, limit: usize) !materialization.DownloadProgress {
    const part = try partPath(alloc, root, artifact.install_path);
    defer alloc.free(part);
    const from = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot, artifact.path });
    defer alloc.free(from);
    var digest: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, artifact.sha256) catch return error.InvalidNativeBackupManifest;
    var file = try openPart(alloc, io, root, artifact.install_path, artifact.size_bytes, cipher);
    defer file.deinit();
    // Persist the new part directory before its first range can commit,
    // including when a later range times out in this same step.
    try fs.syncDirPortable(io, root);
    return materialization.stepVerifiedDownload(alloc, io, location, .{
        .path = from,
        .size = artifact.size_bytes,
        .digest = digest,
    }, scope, part, &file, cancellation, limit);
}

/// Keep the resumable transfer intact until the logical decoder publishes.
/// Link only immutable ciphertext and its credentials into the candidate.
fn retainTree(alloc: std.mem.Allocator, io: std.Io, source_root: []const u8, decoder: []const u8, files: *const std.StringHashMapUnmanaged(u64), retain_inventory: bool, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    const destination = try std.fs.path.join(alloc, &.{ decoder, basename });
    defer alloc.free(destination);
    try fs.createDirPathPortable(io, destination);
    for ([_][]const u8{ marker_name, spool.key_name }) |control| try link(alloc, io, source_root, destination, control);
    if (retain_inventory) try link(alloc, io, source_root, destination, inventory_name);
    var names = files.keyIterator();
    while (names.next()) |name| {
        try cancellation.check();
        const from = try partPath(alloc, source_root, name.*);
        defer alloc.free(from);
        const to = try partPath(alloc, destination, name.*);
        defer alloc.free(to);
        try fs.createDirPathPortable(io, to);
        try link(alloc, io, from, to, "body.enc");
    }
}

fn loadInventory(alloc: std.mem.Allocator, io: std.Io, root: []const u8, scope: staging.Scope, cipher: *const spool.Cipher, files: *std.StringHashMapUnmanaged(u64)) ![]u8 {
    const path = try std.fs.path.join(alloc, &.{ root, inventory_name });
    defer alloc.free(path);
    const sealed = try native.readFileAlloc(alloc, io, path, native.max_manifest_bytes + spool.overhead);
    defer alloc.free(sealed);
    if (sealed.len < spool.overhead + inventory_record_bytes) return error.InvalidRestoreSourceCheckpoint;
    const bytes = try alloc.alloc(u8, sealed.len - spool.overhead);
    errdefer alloc.free(bytes);
    cipher.openAt(inventory_domain, 0, &scope.digest(), sealed, bytes) catch return error.InvalidRestoreSourceCheckpoint;
    var remaining: []const u8 = bytes;
    while (remaining.len != 0) {
        if (remaining.len < inventory_record_bytes) return error.InvalidRestoreSourceCheckpoint;
        const size = std.mem.readInt(u64, remaining[0..8], .little);
        const name_len = std.mem.readInt(u32, remaining[8..12], .little);
        remaining = remaining[inventory_record_bytes..];
        if (name_len > remaining.len) return error.InvalidRestoreSourceCheckpoint;
        const name = remaining[0..name_len];
        if (!native.isSourceVectorPath(name)) return error.InvalidRestoreSourceCheckpoint;
        const entry = try files.getOrPut(alloc, name);
        if (entry.found_existing) return error.InvalidRestoreSourceCheckpoint;
        entry.value_ptr.* = size;
        remaining = remaining[name_len..];
    }
    return bytes;
}

fn link(alloc: std.mem.Allocator, io: std.Io, from: []const u8, to: []const u8, name: []const u8) !void {
    const source = try std.fs.path.join(alloc, &.{ from, name });
    defer alloc.free(source);
    const destination = try std.fs.path.join(alloc, &.{ to, name });
    defer alloc.free(destination);
    try std.Io.Dir.hardLink(.cwd(), source, .cwd(), destination, io, .{});
}

pub const View = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []u8,
    db_prefix: []u8,
    manifest: ?native.LoadedManifest,
    legacy_inventory: ?[]u8,
    files: std.StringHashMapUnmanaged(u64) = .empty,
    cipher: spool.Cipher,
    refs: std.atomic.Value(usize) = .init(1),
    mutex: std.Io.Mutex = .init,
    active_identity: []const u8 = "",
    active: ?spool.Spool = null,

    pub fn open(alloc: std.mem.Allocator, io: std.Io, decoder: []const u8, staged_tree: ?[]const u8, loaded: *?native.LoadedManifest, scope: staging.Scope, key: local.common_directory_key.Managed) !*View {
        const physical = if (loaded.*) |*manifest| plaintextPrimary(manifest.value()) else false;
        const root = if (staged_tree) |path| try alloc.dupe(u8, path) else try std.fs.path.join(alloc, &.{ decoder, if (physical) primary_basename else basename });
        errdefer alloc.free(root);
        const db_prefix = try std.fmt.allocPrint(alloc, "{s}/", .{decoder});
        errdefer alloc.free(db_prefix);
        var cipher = try openTree(alloc, io, root, scope, key, false);
        errdefer cipher.deinit();
        var files: std.StringHashMapUnmanaged(u64) = .empty;
        errdefer files.deinit(alloc);
        const legacy_inventory = if (loaded.*) |*manifest| witnessed: {
            for (manifest.value().artifacts) |artifact| {
                if (native.isSourceVectorPath(artifact.install_path) or (physical and artifact.role != .projection and artifact.role != .shared_acceleration))
                    try files.put(alloc, artifact.install_path, artifact.size_bytes);
            }
            break :witnessed null;
        } else try loadInventory(alloc, io, root, scope, &cipher, &files);
        errdefer if (legacy_inventory) |bytes| alloc.free(bytes);
        if (files.count() == 0) return error.InvalidRestoreSourceCheckpoint;
        const self = try alloc.create(View);
        self.* = .{ .alloc = alloc, .io = io, .root = root, .db_prefix = db_prefix, .manifest = loaded.*, .legacy_inventory = legacy_inventory, .files = files, .cipher = cipher };
        cipher.file.deinit();
        loaded.* = null;
        return self;
    }

    pub fn linkInto(self: *const View, decoder: []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        try retainTree(self.alloc, self.io, self.root, decoder, &self.files, self.legacy_inventory != null, cancellation);
    }

    pub fn release(self: *View) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        if (self.active) |*file| file.deinit();
        self.cipher.deinit();
        self.files.deinit(self.alloc);
        if (self.manifest) |*manifest| manifest.deinit();
        if (self.legacy_inventory) |bytes| self.alloc.free(bytes);
        self.alloc.free(self.db_prefix);
        self.alloc.free(self.root);
        self.alloc.destroy(self);
    }

    pub fn storage(self: *View) Storage {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn cast(ptr: *anyopaque) *View {
        return @ptrCast(@alignCast(ptr));
    }

    fn lease(ptr: *anyopaque) !Storage.Lease {
        const self = cast(ptr);
        _ = self.refs.fetchAdd(1, .monotonic);
        return .{ .view = self.storage(), .release = drop };
    }

    fn drop(ptr: *anyopaque) void {
        cast(ptr).release();
    }

    fn find(self: *View, path: []const u8) !struct { []const u8, u64 } {
        if (!std.mem.startsWith(u8, path, self.db_prefix)) return error.FileNotFound;
        const entry = self.files.getEntry(path[self.db_prefix.len..]) orelse return error.FileNotFound;
        return .{ entry.key_ptr.*, entry.value_ptr.* };
    }

    fn size(ptr: *anyopaque, path: []const u8) !u64 {
        return (try cast(ptr).find(path))[1];
    }

    fn readPart(self: *View, identity: []const u8, total: u64, offset: u64, out: []u8) !void {
        if (offset > total or out.len > total - offset) return error.EndOfStream;
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        if (self.active == null or !std.mem.eql(u8, self.active_identity, identity)) {
            if (self.active) |*file| file.deinit();
            self.active = null;
            const part = try partPath(self.alloc, self.root, identity);
            defer self.alloc.free(part);
            const path = try std.fs.path.join(self.alloc, &.{ part, "body.enc" });
            defer self.alloc.free(path);
            self.active = try spool.Spool.openTreeFile(self.alloc, self.io, path, total, &self.cipher, identity, true);
            self.active_identity = identity;
        }
        var reader = self.active.?.reader();
        if (try reader.readAt(out, offset) != out.len) return error.EndOfStream;
    }

    fn readInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        const self = cast(ptr);
        const identity, const total = try self.find(path);
        try self.readPart(identity, total, offset, out);
    }

    fn readRange(ptr: *anyopaque, alloc: std.mem.Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        const bytes = try alloc.alloc(u8, len);
        errdefer alloc.free(bytes);
        try readInto(ptr, path, offset, bytes);
        return bytes;
    }

    fn readAll(ptr: *anyopaque, alloc: std.mem.Allocator, path: []const u8, limit: usize) ![]u8 {
        const total = try size(ptr, path);
        if (total > limit) return error.FileTooBig;
        return readRange(ptr, alloc, path, 0, @intCast(total));
    }

    const Range = struct {
        view: *View,
        alloc: std.mem.Allocator,
        identity: []const u8,
        size: u64,

        fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
            const self: *Range = @ptrCast(@alignCast(ptr));
            try self.view.readPart(self.identity, self.size, offset, out);
        }
        fn close(ptr: *anyopaque) void {
            const self: *Range = @ptrCast(@alignCast(ptr));
            self.view.release();
            self.alloc.destroy(self);
        }
    };

    fn openRange(ptr: *anyopaque, alloc: std.mem.Allocator, path: []const u8) !source_mod.Source {
        const self = cast(ptr);
        const identity, const total = try self.find(path);
        const range = try alloc.create(Range);
        _ = self.refs.fetchAdd(1, .monotonic);
        range.* = .{ .view = self, .alloc = alloc, .identity = identity, .size = total };
        return .{ .ranges = .{ .ptr = range, .length = total, .read_into = Range.read, .close = Range.close } };
    }

    fn readonly(_: *anyopaque, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn write(_: *anyopaque, _: []const u8, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn now(ptr: *anyopaque) u64 {
        const value = std.Io.Clock.awake.now(cast(ptr).io).toNanoseconds();
        return if (value <= 0) 0 else @intCast(@min(value, std.math.maxInt(u64)));
    }

    const vtable: Storage.VTable = .{
        .acquire_lease = lease,
        .create_dir_path = readonly,
        .read_file_alloc = readAll,
        .read_file_range_alloc = readRange,
        .read_file_range_into = readInto,
        .open_leased_immutable_source = openRange,
        .authenticated_immutable_ranges = true,
        .file_size = size,
        .write_file_absolute = write,
        .rename_absolute = write,
        .delete_file_absolute = readonly,
        .delete_tree = readonly,
        .now_ns = now,
    };
};
