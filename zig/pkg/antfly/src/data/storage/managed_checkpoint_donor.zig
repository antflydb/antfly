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

//! Private managed checkpoint staging. The server serializes each slot under
//! the replica owner lock, including all senders, retries and final cleanup.
//! A local receipt is never evidence of membership or permission to install.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const change = @import("../../metadata/managed_checkpoint_change.zig");
const successor = @import("../../metadata/managed_checkpoint_successor.zig");
const wire = @import("managed_apply_snapshot.zig");
const Files = @import("../managed_learner_transfer.zig").Files;
const private = @import("../../storage/snapshot_files.zig");
const syncDir = @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable;
const record = local.common_secret_record;
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
const Dir = std.Io.Dir;
const File = std.Io.File;
const Sha = std.crypto.hash.sha2.Sha256;
const staging = "managed-checkpoint-staging";
// Withdraw the receipt last so a retry can authenticate a partial cleanup.
const members = [_][]const u8{ "projection", "primary", "manifest", "receipt" };

pub const Slot = union(enum) {
    source: successor.Seal,
    converted: change.Reference,

    // Both seals use fresh randomness. Resolve a lost response by the cut
    // before enrollment and by the authenticated operation after exit.
    fn name(self: Slot, a: A) ![]u8 {
        switch (self) {
            .source => |seal| {
                if (std.mem.allEqual(u8, &seal.manifest_sha256, 0)) return error.InvalidCheckpointActivation;
                return sourceName(a, seal.cut);
            },
            .converted => |ref| {
                try ref.validate();
                return std.fmt.allocPrint(a, "converted-{d}-{x}", .{ ref.data_group, &ref.operation });
            },
        }
    }

    fn authenticate(self: Slot, a: A, authority: wire.Authority, seal: successor.Seal, encrypted: []const u8) !wire.CohortManifest {
        switch (self) {
            .source => |expected| if (!std.meta.eql(expected, seal)) return error.CheckpointActivationChanged,
            .converted => |ref| if (ref.data_group != seal.cut.group) return error.CheckpointActivationChanged,
        }
        if (encrypted.len == 0 or encrypted.len > change.max_manifest) return error.InvalidSnapshot;
        var digest: [32]u8 = undefined;
        Sha.hash(encrypted, &digest, .{});
        if (!std.meta.eql(digest, seal.manifest_sha256)) return error.CheckpointActivationChanged;
        return authority.openCohortManifest(a, seal.cut, encrypted);
    }
};

// Locate every seal for this physical voter in this exact roster without
// guessing earlier log positions or opening another group's keyring. The
// prefix is a lookup hint. Only an authenticated canonical slot can retire.
fn sourcePrefix(a: A, group: u64, donor: u64, cohort: [32]u8) ![]u8 {
    var hash = Sha.init(.{});
    hash.update("antfly/managed-checkpoint/source-owner/v1");
    for ([_]u64{ group, donor }) |value| {
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, value, .big);
        hash.update(&bytes);
    }
    hash.update(&cohort);
    const digest = hash.finalResult();
    return std.fmt.allocPrint(a, "source-{x}-", .{&digest});
}

fn sourceName(a: A, cut: wire.CohortCut) ![]u8 {
    if (cut.group == 0 or cut.term == 0 or cut.index == 0 or cut.donor == 0 or std.mem.allEqual(u8, &cut.cohort, 0))
        return error.InvalidCheckpointActivation;
    var hash = Sha.init(.{});
    hash.update("antfly/managed-checkpoint/source-slot/v1");
    for ([_]u64{ cut.group, cut.term, cut.index, cut.donor }) |value| {
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, value, .big);
        hash.update(&bytes);
    }
    hash.update(&cut.cohort);
    const digest = hash.finalResult();
    const prefix = try sourcePrefix(a, cut.group, cut.donor, cut.cohort);
    defer a.free(prefix);
    return std.fmt.allocPrint(a, "{s}{x}", .{ prefix, &digest });
}

pub const Stored = struct {
    seal: successor.Seal,
    files: Files,

    /// Releases only the caller's buffers. Cleanup is a distinct owner action.
    pub fn deinit(self: *Stored, a: A) void {
        a.free(self.files.sealed_manifest);
        a.free(self.files.projection_path);
        a.free(self.files.primary_path);
        self.* = undefined;
    }
};

fn receiptIdentity(authority: wire.Authority, name: []const u8, key: []u8) !record.Identity {
    return .{
        .scope = "antfly/data-raft/managed-checkpoint-donor/v1",
        .key = try std.fmt.bufPrint(key, "{x}/{s}", .{ &authority.scope, name }),
        .revision = 1,
    };
}

fn openPrivate(io: std.Io, parent: Dir, name: []const u8) !Dir {
    const named = try parent.statFile(io, name, .{ .follow_symlinks = false });
    if (named.kind != .directory) return error.InvalidSnapshotStagingFile;
    const dir = try parent.openDir(io, name, .{ .iterate = true, .follow_symlinks = false });
    errdefer dir.close(io);
    const held = try dir.statFile(io, ".", .{ .follow_symlinks = false });
    if (named.inode != held.inode) return error.SourceFileChanged;
    if (comptime @import("builtin").os.tag != .windows) {
        if (held.permissions.toMode() & 0o077 != 0) return error.InvalidSnapshotStagingFile;
    }
    return dir;
}

/// Root is the server-owned replica root. The same private directory also
/// contains resumable incoming partial transfers with disjoint names.
pub fn directory(a: A, io: std.Io, root: []const u8) ![]u8 {
    const parent = try Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
    defer parent.close(io);
    parent.createDir(io, staging, .fromMode(0o700)) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };
    const child = try openPrivate(io, parent, staging);
    defer child.close(io);
    try syncDir(io, parent);
    return std.fs.path.join(a, &.{ root, staging });
}

fn requirePrivate(info: File.Stat) !void {
    if (!private.canLink(info) or info.nlink != 1) return error.InvalidSnapshotStagingFile;
}

fn unchanged(before: File.Stat, after: File.Stat) !void {
    try requirePrivate(after);
    if (before.inode != after.inode or before.size != after.size or
        !std.meta.eql(before.mtime, after.mtime) or !std.meta.eql(before.ctime, after.ctime))
        return error.SourceFileChanged;
}

fn openFile(io: std.Io, parent: Dir, path: []const u8) !File {
    const named = try parent.statFile(io, path, .{ .follow_symlinks = false });
    try requirePrivate(named);
    const file = try parent.openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
    errdefer file.close(io);
    try unchanged(named, try file.stat(io));
    return file;
}

fn readSmall(a: A, io: std.Io, dir: Dir, name: []const u8) ![]u8 {
    const file = try openFile(io, dir, name);
    defer file.close(io);
    const before = try file.stat(io);
    if (before.size == 0 or before.size > change.max_manifest) return error.InvalidSnapshot;
    const bytes = try a.alloc(u8, @intCast(before.size));
    errdefer a.free(bytes);
    if (try file.readPositionalAll(io, bytes, 0) != bytes.len) return error.SourceFileChanged;
    try unchanged(before, try file.stat(io));
    return bytes;
}

fn writeSmall(io: std.Io, dir: Dir, name: []const u8, bytes: []const u8) !void {
    if (bytes.len == 0 or bytes.len > change.max_manifest) return error.InvalidSnapshot;
    const file = try private.create(io, dir, name, .exclusive);
    defer file.close(io);
    try file.writePositionalAll(io, bytes, 0);
    try file.sync(io);
}

// Before admitting any input into durable staging, check the complete
// scoped stream. A manifest naming an ordinary plaintext file is insufficient.
// Only ciphertext matching that same digest may be copied and published.
fn stream(a: A, io: std.Io, parent: Dir, path: []const u8, expected: wire.CohortFile, context: Context, copy: ?Copy) !void {
    try context.ensureActive();
    const source = try openFile(io, parent, path);
    defer source.close(io);
    const before = try source.stat(io);
    if (before.size != expected.bytes) return error.InvalidSnapshot;
    if (copy) |target| {
        var buffer: [32 * 1024]u8 = undefined;
        var reader = source.reader(io, &buffer);
        var opener = try local.storage_encrypted_backup.Opener.initScoped(a, target.provider, &reader.interface, target.binding, expected.bytes);
        defer opener.deinit(a);
        while (try opener.nextFrame()) |_| try context.ensureActive();
        try unchanged(before, try source.stat(io));
    }
    const output = if (copy) |target| try private.create(io, target.dir, target.name, .exclusive) else null;
    defer if (output) |file| file.close(io);
    var hash = Sha.init(.{});
    var scratch: [64 * 1024]u8 = undefined;
    var offset: u64 = 0;
    while (offset < before.size) {
        try context.ensureActive();
        const bytes = scratch[0..@min(scratch.len, before.size - offset)];
        if (try source.readPositionalAll(io, bytes, offset) != bytes.len) return error.SourceFileChanged;
        hash.update(bytes);
        if (output) |file| try file.writePositionalAll(io, bytes, offset);
        offset += bytes.len;
    }
    if (!std.meta.eql(hash.finalResult(), expected.sha256)) return error.InvalidSnapshot;
    try unchanged(before, try source.stat(io));
    if (output) |file| try file.sync(io);
}

const Copy = struct { dir: Dir, name: []const u8, provider: record.KeyProvider, binding: record.Identity };

fn checkMembers(io: std.Io, dir: Dir) !void {
    var iter = dir.iterate();
    while (try iter.next(io)) |entry| {
        for (members) |member| {
            if (std.mem.eql(u8, entry.name, member)) break;
        } else return error.InvalidSnapshotStagingFile;
        try requirePrivate(try dir.statFile(io, entry.name, .{ .follow_symlinks = false }));
    }
}

fn removePartial(io: std.Io, root: Dir, partial: []const u8) !void {
    {
        const dir = openPrivate(io, root, partial) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(io);
        try checkMembers(io, dir);
        for (members) |member| {
            if (std.mem.eql(u8, member, "receipt")) try syncDir(io, dir);
            dir.deleteFile(io, member) catch |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            };
        }
        try syncDir(io, dir);
    }
    try root.deleteDir(io, partial);
    try syncDir(io, root);
}

pub fn load(a: A, io: std.Io, dir: []const u8, authority: wire.Authority, slot: Slot, context: Context) !?Stored {
    try context.ensureActive();
    const name = try slot.name(a);
    defer a.free(name);
    return loadAt(a, io, dir, authority, name, .{ .pinned = slot }, context);
}

/// The caller pins the local applied cut before looking up the receipt.
/// An untrusted path, digest or timestamp cannot supply that position.
pub fn loadSource(a: A, io: std.Io, dir: []const u8, authority: wire.Authority, cut: wire.CohortCut, context: Context) !?Stored {
    try context.ensureActive();
    const name = try sourceName(a, cut);
    defer a.free(name);
    return loadAt(a, io, dir, authority, name, .{ .before_enrollment = cut }, context);
}

const Expected = union(enum) { pinned: Slot, before_enrollment: wire.CohortCut };

fn loadAt(a: A, io: std.Io, dir: []const u8, authority: wire.Authority, name: []const u8, expected: Expected, context: Context) !?Stored {
    const root = try openPrivate(io, .cwd(), dir);
    defer root.close(io);
    const child = openPrivate(io, root, name) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer child.close(io);
    try checkMembers(io, child);
    const observed = try readReceipt(a, io, child, authority, name);
    const slot: Slot = switch (expected) {
        .pinned => |value| value,
        .before_enrollment => |cut| if (std.meta.eql(observed.cut, cut))
            .{ .source = observed }
        else
            return error.CheckpointActivationChanged,
    };
    const sealed = try readSmall(a, io, child, "manifest");
    errdefer a.free(sealed);
    const manifest = try slot.authenticate(a, authority, observed, sealed);
    try stream(a, io, child, "projection", manifest.projection, context, null);
    try stream(a, io, child, "primary", manifest.primary, context, null);
    const projection = try std.fs.path.join(a, &.{ dir, name, "projection" });
    errdefer a.free(projection);
    const primary = try std.fs.path.join(a, &.{ dir, name, "primary" });
    errdefer a.free(primary);
    try context.ensureActive();
    // A prior process may have stopped just after the atomic rename.
    try syncDir(io, root);
    return .{ .seal = observed, .files = .{ .sealed_manifest = sealed, .projection_path = projection, .primary_path = primary } };
}

fn readReceipt(a: A, io: std.Io, child: Dir, authority: wire.Authority, name: []const u8) !successor.Seal {
    const receipt = try readSmall(a, io, child, "receipt");
    defer a.free(receipt);
    var key: [224]u8 = undefined;
    var clear = try record.open(a, authority.provider, try receiptIdentity(authority, name, &key), receipt);
    defer clear.deinit(a);
    const parsed = try record_reader.parseFromSlice(successor.Seal, a, clear.bytes, .{});
    defer parsed.deinit();
    return parsed.value;
}

/// Copy from private materializations. Inputs remain caller-owned on every
/// outcome. An ambiguous publication is resolved by load, never overwrite.
pub fn save(a: A, io: std.Io, dir: []const u8, authority: wire.Authority, slot: Slot, seal: successor.Seal, files: Files, context: Context) !void {
    try context.ensureActive();
    const name = try slot.name(a);
    defer a.free(name);
    const manifest = try slot.authenticate(a, authority, seal, files.sealed_manifest);
    if (try load(a, io, dir, authority, slot, context)) |stored| {
        var existing = stored;
        defer existing.deinit(a);
        if (!std.meta.eql(existing.seal, seal)) return error.CheckpointActivationChanged;
        return;
    }
    const encoded = try std.json.Stringify.valueAlloc(a, seal, .{});
    defer a.free(encoded);
    var key: [224]u8 = undefined;
    const receipt = try record.seal(a, io, authority.provider, try receiptIdentity(authority, name, &key), encoded);
    defer a.free(receipt);
    const root = try openPrivate(io, .cwd(), dir);
    defer root.close(io);
    const partial = try std.fmt.allocPrint(a, "{s}.partial", .{name});
    defer a.free(partial);
    try syncDir(io, root);
    try removePartial(io, root, partial);
    try root.createDir(io, partial, .fromMode(0o700));
    errdefer removePartial(io, root, partial) catch {};
    {
        const child = try openPrivate(io, root, partial);
        defer child.close(io);
        // A crash while copying a large pair must leave a verifiable owner.
        try writeSmall(io, child, "receipt", receipt);
        try syncDir(io, child);
        try stream(a, io, .cwd(), files.projection_path, manifest.projection, context, .{
            .dir = child,
            .name = "projection",
            .provider = authority.provider,
            .binding = try authority.cohortProjectionIdentity(seal.cut, &key),
        });
        try stream(a, io, .cwd(), files.primary_path, manifest.primary, context, .{
            .dir = child,
            .name = "primary",
            .provider = authority.provider,
            .binding = try authority.cohortPrimaryIdentity(seal.cut, &key),
        });
        try writeSmall(io, child, "manifest", files.sealed_manifest);
        try syncDir(io, child);
    }
    try context.ensureActive();
    try Dir.renamePreserve(root, partial, root, name, io);
    try syncDir(io, root);
}

const Retiring = struct {
    seal: successor.Seal,
    partial: bool,
    inode: @FieldType(File.Stat, "inode"),
};

/// Called under the owner lock only after checking the published archive,
/// predecessor roster and physical enrollment. Any of those old voters may
/// have sealed an earlier cut before the successful source was selected.
pub fn cleanupSources(a: A, io: std.Io, dir: []const u8, authority: wire.Authority, through: successor.Seal, donor: u64, context: Context) !void {
    try context.ensureActive();
    const prefix = try sourcePrefix(a, through.cut.group, donor, through.cut.cohort);
    defer a.free(prefix);
    const root = try openPrivate(io, .cwd(), dir);
    defer root.close(io);
    try syncDir(io, root);
    // Bound memory even after repeated pre-enrollment attempts. Complete
    // each scan before modifying the directory and restart after a full page.
    while (true) {
        var page: [16]Retiring = undefined;
        var count: usize = 0;
        var iter = root.iterate();
        while (try iter.next(io)) |entry| {
            try context.ensureActive();
            if (!std.mem.startsWith(u8, entry.name, prefix)) continue;
            const partial = std.mem.endsWith(u8, entry.name, ".partial");
            const name = if (partial) entry.name[0 .. entry.name.len - ".partial".len] else entry.name;
            if (name.len != prefix.len + 64) return error.InvalidSnapshotStagingFile;
            const child = try openPrivate(io, root, entry.name);
            defer child.close(io);
            try checkMembers(io, child);
            const seal = try readReceipt(a, io, child, authority, name);
            const canonical = try (Slot{ .source = seal }).name(a);
            defer a.free(canonical);
            const cut = seal.cut;
            if (!std.mem.eql(u8, canonical, name) or cut.group != through.cut.group or
                cut.donor != donor or !std.meta.eql(cut.cohort, through.cut.cohort))
                return error.CheckpointActivationChanged;
            if (cut.index > through.cut.index) continue;
            if (cut.term > through.cut.term or (cut.index == through.cut.index and cut.term != through.cut.term))
                return error.CheckpointActivationChanged;
            if (cut.index == through.cut.index and donor == through.cut.donor and !std.meta.eql(seal, through))
                return error.CheckpointActivationChanged;
            page[count] = .{ .seal = seal, .partial = partial, .inode = (try child.statFile(io, ".", .{})).inode };
            count += 1;
            if (count == page.len) break;
        }
        for (page[0..count]) |item| try retireSource(a, io, root, authority, item, context);
        if (count < page.len) return;
    }
}

fn retireSource(a: A, io: std.Io, root: Dir, authority: wire.Authority, item: Retiring, context: Context) !void {
    try context.ensureActive();
    const slot: Slot = .{ .source = item.seal };
    const name = try slot.name(a);
    defer a.free(name);
    const partial = try std.fmt.allocPrint(a, "{s}.partial", .{name});
    defer a.free(partial);
    const path = if (item.partial) partial else name;
    {
        const child = try openPrivate(io, root, path);
        defer child.close(io);
        if ((try child.statFile(io, ".", .{})).inode != item.inode) return error.SourceFileChanged;
        try checkMembers(io, child);
        if (!std.meta.eql(try readReceipt(a, io, child, authority, name), item.seal)) return error.SourceFileChanged;
        // A partial may have stopped during the first stream or the last
        // unlink. Its durable receipt still binds its exact scoped owner.
        const encrypted: ?[]u8 = readSmall(a, io, child, "manifest") catch |err| switch (err) {
            error.FileNotFound => if (item.partial) null else return err,
            else => return err,
        };
        if (encrypted) |bytes| {
            defer a.free(bytes);
            const manifest = try slot.authenticate(a, authority, item.seal, bytes);
            if (!item.partial) {
                try stream(a, io, child, "projection", manifest.projection, context, null);
                try stream(a, io, child, "primary", manifest.primary, context, null);
            }
        }
    }
    try context.ensureActive();
    if (!item.partial) {
        try Dir.renamePreserve(root, name, root, partial, io);
        try syncDir(io, root);
    }
    try removePartial(io, root, partial);
}

/// Retire only the converted slot for this verified operation.
pub fn cleanup(a: A, io: std.Io, dir: []const u8, ref: change.Reference) !void {
    const name = try (Slot{ .converted = ref }).name(a);
    defer a.free(name);
    const partial = try std.fmt.allocPrint(a, "{s}.partial", .{name});
    defer a.free(partial);
    const root = try openPrivate(io, .cwd(), dir);
    defer root.close(io);
    try syncDir(io, root);
    try removePartial(io, root, partial);
    {
        const child = openPrivate(io, root, name) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer child.close(io);
        try checkMembers(io, child);
    }
    try Dir.renamePreserve(root, name, root, partial, io);
    try syncDir(io, root);
    try removePartial(io, root, partial);
}

test "managed checkpoint activation donor cold publication binds seal, operation and exact encrypted pair" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    const dir = std.fs.path.dirname(key_path).?;
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const authority: wire.Authority = .{ .scope = @splat(42), .provider = ring.provider() };
    const projection = try std.fs.path.join(a, &.{ dir, "donor.projection" });
    defer a.free(projection);
    const primary = try std.fs.path.join(a, &.{ dir, "donor.primary" });
    defer a.free(primary);
    const cut: wire.CohortCut = .{ .group = 37, .term = 8, .index = 17, .donor = 1, .cohort = @splat(14) };
    var manifest: wire.CohortManifest = .{ .cut = cut, .primary_receipt = null, .decoder = .{}, .projection = undefined, .primary = undefined };
    const parts = [_]enum { projection, primary }{ .projection, .primary };
    for (parts, [_][]const u8{ projection, primary }) |part, name| {
        const file = try private.create(io, .cwd(), name, .exclusive);
        defer file.close(io);
        var key: [224]u8 = undefined;
        const identity = switch (part) {
            .projection => try authority.cohortProjectionIdentity(cut, &key),
            .primary => try authority.cohortPrimaryIdentity(cut, &key),
        };
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        var cipher = try local.storage_encrypted_backup.Sealer.initScoped(a, io, authority.provider, identity, "test", &writer.interface);
        defer cipher.deinit(a);
        try cipher.interface.writeAll("private replica content");
        try cipher.finish();
        try writer.end();
        const measured = try wire.CohortFile.measure(io, name);
        switch (part) {
            .projection => manifest.projection = measured,
            .primary => manifest.primary = measured,
        }
    }
    const sealed = try authority.sealCohortManifest(a, io, manifest);
    defer a.free(sealed);
    const seal = try successor.Seal.open(a, authority, cut, sealed);
    const source: Slot = .{ .source = seal };
    const converted: Slot = .{ .converted = .{ .data_group = cut.group, .operation = @splat(7) } };
    const files: Files = .{ .sealed_manifest = sealed, .projection_path = projection, .primary_path = primary };
    const stage = try directory(a, io, dir);
    defer a.free(stage);
    const root = try openPrivate(io, .cwd(), stage);
    defer root.close(io);
    const stopped: std.atomic.Value(bool) = .init(true);
    const canceled: Context = .{ .cancellation = .fromAtomic(&stopped) };
    try t.expectError(error.Canceled, save(a, io, stage, authority, source, seal, files, canceled));
    try t.expect(try load(a, io, stage, authority, source, .{}) == null);

    // Recreate a crash after writing one member. Reclaim only that slot.
    const name = try source.name(a);
    defer a.free(name);
    const partial = try std.fmt.allocPrint(a, "{s}.partial", .{name});
    defer a.free(partial);
    try root.createDir(io, partial, .fromMode(0o700));
    {
        const child = try openPrivate(io, root, partial);
        defer child.close(io);
        try writeSmall(io, child, "manifest", sealed);
    }
    try t.expect(try load(a, io, stage, authority, source, .{}) == null);
    // A valid envelope over hashes alone is not a scoped encrypted stream.
    const clear = try std.fs.path.join(a, &.{ dir, "unsealed" });
    defer a.free(clear);
    try writeSmall(io, tmp.dir, "unsealed", "plaintext checkpoint material cannot be staged");
    var invalid = manifest;
    invalid.primary = try wire.CohortFile.measure(io, clear);
    const bad_manifest = try authority.sealCohortManifest(a, io, invalid);
    defer a.free(bad_manifest);
    const bad_seal = try successor.Seal.open(a, authority, cut, bad_manifest);
    try t.expectError(error.InvalidEncryptedBackup, save(a, io, stage, authority, converted, bad_seal, .{
        .sealed_manifest = bad_manifest,
        .projection_path = projection,
        .primary_path = clear,
    }, .{}));
    try t.expect(try load(a, io, stage, authority, converted, .{}) == null);
    try Dir.hardLink(.cwd(), primary, root, "alias", io, .{});
    try t.expectError(error.InvalidSnapshotStagingFile, save(a, io, stage, authority, source, seal, files, .{}));
    try root.deleteFile(io, "alias");
    try save(a, io, stage, authority, source, seal, files, .{});
    try save(a, io, stage, authority, converted, seal, files, .{});
    try save(a, io, stage, authority, converted, seal, files, .{});
    const resealed = try authority.sealCohortManifest(a, io, manifest);
    defer a.free(resealed);
    var different = files;
    different.sealed_manifest = resealed;
    const other = try successor.Seal.open(a, authority, cut, resealed);
    {
        var retry = (try loadSource(a, io, stage, authority, cut, .{})).?;
        defer retry.deinit(a);
        try t.expectEqualDeep(seal, retry.seal);
        try t.expectEqualSlices(u8, sealed, retry.files.sealed_manifest);
        var newer = cut;
        newer.index += 1;
        try t.expect(try loadSource(a, io, stage, authority, newer, .{}) == null);
        try t.expectError(error.CheckpointActivationChanged, save(a, io, stage, authority, .{ .source = other }, other, different, .{}));
        try t.expectError(error.CheckpointActivationChanged, cleanupSources(a, io, stage, authority, other, cut.donor, .{}));
    }
    try t.expectError(error.CheckpointActivationChanged, save(a, io, stage, authority, converted, other, different, .{}));
    try t.expectError(error.CheckpointActivationChanged, save(a, io, stage, authority, source, other, different, .{}));

    // A different owner or an earlier publication cannot collect this cut.
    try t.expectError(error.Canceled, cleanupSources(a, io, stage, authority, seal, cut.donor, canceled));
    try cleanupSources(a, io, stage, authority, seal, cut.donor + 1, .{});
    var prior = seal;
    prior.cut.index -= 1;
    try cleanupSources(a, io, stage, authority, prior, cut.donor, .{});
    prior = seal;
    prior.cut.group += 1;
    try cleanupSources(a, io, stage, authority, prior, cut.donor, .{});
    prior = seal;
    prior.cut.cohort[0] ^= 1;
    try cleanupSources(a, io, stage, authority, prior, cut.donor, .{});
    {
        var retained = (try loadSource(a, io, stage, authority, cut, .{})).?;
        defer retained.deinit(a);
        try t.expectEqualDeep(seal, retained.seal);
    }
    // Cold finish on a non-selected predecessor. A misplaced receipt
    // cannot authorize cleanup even under the expected directory name.
    var later = seal;
    later.cut.index += 1;
    later.cut.donor += 1;
    {
        const child = try openPrivate(io, root, name);
        defer child.close(io);
        try Dir.renamePreserve(child, "receipt", root, "saved", io);
        try t.expectError(error.FileNotFound, cleanupSources(a, io, stage, authority, later, cut.donor, .{}));
        try Dir.renamePreserve(root, "saved", child, "receipt", io);
        var different_scope = authority;
        different_scope.scope[0] ^= 1;
        try t.expectError(error.CorruptInput, cleanupSources(a, io, stage, different_scope, later, cut.donor, .{}));
    }
    try cleanupSources(a, io, stage, authority, later, cut.donor, .{});
    try t.expect(try loadSource(a, io, stage, authority, cut, .{}) == null);
    try save(a, io, stage, authority, source, seal, files, .{});

    try Dir.cwd().deleteFile(io, primary);
    try Dir.cwd().deleteFile(io, projection);
    const reopened = try directory(a, io, dir);
    defer a.free(reopened);
    var stored = (try load(a, io, reopened, authority, converted, .{})).?;
    defer stored.deinit(a);
    try t.expectEqualDeep(seal, stored.seal);
    try t.expectEqualSlices(u8, sealed, stored.files.sealed_manifest);
    try t.expectEqualDeep(manifest.primary, try wire.CohortFile.measure(io, stored.files.primary_path));
    try t.expectEqualDeep(manifest.projection, try wire.CohortFile.measure(io, stored.files.projection_path));

    var foreign = converted;
    foreign.converted.operation[0] ^= 1;
    const original = try converted.name(a);
    defer a.free(original);
    const swapped = try foreign.name(a);
    defer a.free(swapped);
    try Dir.renamePreserve(root, original, root, swapped, io);
    try t.expectError(error.CorruptInput, load(a, io, reopened, authority, foreign, .{}));
    try Dir.renamePreserve(root, swapped, root, original, io);
    try cleanupSources(a, io, stage, authority, seal, cut.donor, .{});
    try cleanupSources(a, io, stage, authority, seal, cut.donor, .{});
    try t.expect(try load(a, io, stage, authority, source, .{}) == null);

    {
        const file = try Dir.cwd().openFile(io, stored.files.primary_path, .{ .mode = .read_write });
        defer file.close(io);
        var first: [1]u8 = undefined;
        try t.expectEqual(1, try file.readPositionalAll(io, &first, 0));
        first[0] ^= 1;
        try file.writePositionalAll(io, &first, 0);
    }
    try t.expectError(error.InvalidSnapshot, load(a, io, stage, authority, converted, .{}));
    try cleanup(a, io, stage, converted.converted);
    try root.symLink(io, "unrelated", partial, .{ .is_directory = true });
    try t.expectError(error.InvalidSnapshotStagingFile, cleanupSources(a, io, stage, authority, seal, cut.donor, .{}));
    try root.deleteFile(io, partial);
}

test "managed checkpoint activation donor finish resumes bounded pages of authenticated partials" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const authority: wire.Authority = .{ .scope = @splat(42), .provider = ring.provider() };
    const stage = try directory(a, io, std.fs.path.dirname(key_path).?);
    defer a.free(stage);
    const root = try openPrivate(io, .cwd(), stage);
    defer root.close(io);
    const through: successor.Seal = .{
        .cut = .{ .group = 37, .term = 8, .index = 17, .donor = 2, .cohort = @splat(14) },
        .manifest_sha256 = @splat(55),
    };
    var local_seal = through;
    local_seal.cut.donor = 1;
    // Fill more than one cleanup page, including a later, still-pinned
    // cut. A receipt alone can survive either end of a partial write.
    for (1..19) |index| {
        local_seal.cut.index = index;
        const name = try sourceName(a, local_seal.cut);
        defer a.free(name);
        const partial = try std.fmt.allocPrint(a, "{s}.partial", .{name});
        defer a.free(partial);
        try root.createDir(io, partial, .fromMode(0o700));
        const child = try openPrivate(io, root, partial);
        defer child.close(io);
        const encoded = try std.json.Stringify.valueAlloc(a, local_seal, .{});
        defer a.free(encoded);
        var key: [224]u8 = undefined;
        const receipt = try record.seal(a, io, authority.provider, try receiptIdentity(authority, name, &key), encoded);
        defer a.free(receipt);
        try writeSmall(io, child, "receipt", receipt);
    }
    try cleanupSources(a, io, stage, authority, through, 1, .{});
    const newer = try sourceName(a, local_seal.cut);
    defer a.free(newer);
    const retained = try std.fmt.allocPrint(a, "{s}.partial", .{newer});
    defer a.free(retained);
    var iter = root.iterate();
    try t.expectEqualStrings(retained, (try iter.next(io)).?.name);
    try t.expect(try iter.next(io) == null);
    try cleanupSources(a, io, stage, authority, local_seal, 1, .{});
    iter = root.iterate();
    try t.expect(try iter.next(io) == null);
}
