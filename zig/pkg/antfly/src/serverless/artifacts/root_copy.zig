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

//! Offline filesystem object migration. Only a fully reopened, verified
//! generation may acquire the requested destination name.
const std = @import("std");
const objectstore = @import("objectstore");
const Objects = objectstore.FilesystemClient.ProtectedObjects;
const pages = @import("antfly_local_sources").common_authenticated_pages;
const Fs = @import("fs_store.zig").FsStore;
const audit = @import("root_audit.zig");
const A = std.mem.Allocator;
const Io = std.Io;
const Digest = [32]u8;
const Sha = std.crypto.hash.sha2.Sha256;
const cwd = Io.Dir.cwd;
const sync = objectstore.durable_directory.sync;

pub const Source = union(enum) {
    plaintext,
    protected: struct { namespace: Digest, keyring: []const u8 },
};

fn less(_: void, a: Digest, b: Digest) bool {
    return std.mem.lessThan(u8, &a, &b);
}

fn generation(path: []const u8, info: Io.File.Stat) Digest {
    var hash = Sha.init(.{});
    hash.update(path);
    hash.update(std.mem.asBytes(&info.inode));
    hash.update(std.mem.asBytes(&info.size));
    const changed = info.ctime.toNanoseconds();
    hash.update(std.mem.asBytes(&changed));
    hash.update(&.{@backingInt(info.kind)});
    return hash.finalResult();
}

const Copy = struct {
    root: []const u8,
    transfer: union(enum) {
        objects: struct { origin: Objects.Origin, destination: *const Objects },
        spool: struct { source: *const Fs, destination: *const Fs, identity: ?[68]u8 },
    },
    scratch: []u8,

    fn member(self: Copy, a: A, io: Io, dir: Io.Dir, path: []const u8, info: Io.File.Stat) !void {
        if (std.mem.eql(u8, path, "artifact.key") or std.mem.eql(u8, path, "artifact.key.lock")) {
            const plaintext = switch (self.transfer) {
                .objects => |objects| objects.origin == .plaintext,
                .spool => |spool| spool.source.mount == null,
            };
            if (plaintext or info.kind != .file) return error.ArtifactKeyRequired;
            if (std.mem.eql(u8, path, "artifact.key.lock") and info.size != 0) return error.InvalidArtifactKey;
            return;
        }
        const target = try std.fs.path.join(a, &.{ self.root, path });
        defer a.free(target);
        if (info.kind == .directory) {
            try cwd().createDir(io, target, .fromMode(0o700));
        } else {
            const file = try dir.openFile(io, path, .{ .follow_symlinks = false });
            defer file.close(io);
            const out = try cwd().createFile(io, target, .{ .exclusive = true, .permissions = .fromMode(0o600) });
            defer out.close(io);
            const copied = switch (self.transfer) {
                .objects => |objects| blk: {
                    const object = try audit.objectBinding(io, file, path) orelse break :blk false;
                    try objects.destination.copy(io, objects.origin, file, out, object.bucket, object.key);
                    break :blk true;
                },
                .spool => |spool| blk: {
                    if (std.mem.eql(u8, path, ".upload-inventory/.spool-identity-v1")) {
                        const identity = spool.identity orelse return error.InvalidArtifactInventory;
                        try out.writePositionalAll(io, &identity, 0);
                        break :blk true;
                    }
                    var encoded: [175]u8 = undefined;
                    const binding = try audit.spoolBinding(io, file, path, &encoded) orelse break :blk false;
                    try spool.destination.mount.?.copyFrom(a, io, binding.id, spool.source.mount, file, out, self.scratch);
                    break :blk true;
                },
            };
            if (!copied) {
                // Upload inventory and verified fence records stay in their
                // operational format. They contain no object payloads.
                var offset: u64 = 0;
                while (offset < info.size) {
                    const buf = self.scratch[0..@min(self.scratch.len, info.size - offset)];
                    if (try file.readPositionalAll(io, buf, offset) != buf.len) return error.SourceFileChanged;
                    try out.writePositionalAll(io, buf, offset);
                    offset += buf.len;
                }
            }
            try out.sync(io);
            if (!std.meta.eql(generation(path, info), generation(path, try file.stat(io)))) return error.SourceFileChanged;
        }
        try sync(io, std.fs.path.dirname(target).?);
    }
};

// Include directories so additions and removals during a long scan also
// invalidate the copy. Only fixed-size generation hashes survive each entry.
fn scan(a: A, io: Io, root: []const u8, limit: u64, copy: ?Copy) !Digest {
    const dir = try cwd().openDir(io, root, .{ .iterate = true, .follow_symlinks = false });
    defer dir.close(io);
    var walker = try dir.walk(a);
    defer walker.deinit();
    var leaves: std.ArrayList(Digest) = .empty;
    defer leaves.deinit(a);
    try leaves.append(a, generation("", try dir.stat(io)));
    var bytes: u64 = 0;
    var files: usize = 0;
    while (try walker.next(io)) |entry| {
        if (entry.kind != .file and entry.kind != .directory) return error.InvalidArtifactInventory;
        const info = try dir.statFile(io, entry.path, .{ .follow_symlinks = false });
        if (info.kind != entry.kind) return error.SourceFileChanged;
        if (info.kind == .file) {
            files += 1;
            if (files > 2 * 1024 * 1024 or info.size > limit - bytes) return error.BackupInputLimitExceeded;
            bytes += info.size;
        }
        try leaves.append(a, generation(entry.path, info));
        if (copy) |job| try job.member(a, io, dir, entry.path, info);
    }
    std.mem.sortUnstable(Digest, leaves.items, {}, less);
    var digest: Digest = undefined;
    Sha.hash(std.mem.sliceAsBytes(leaves.items), &digest, .{});
    return digest;
}

pub const Target = union(enum) { objects, spool: Digest, documents: [64]u8 };

pub fn run(a: A, io: Io, source: []const u8, origin: Source, target: Target, output: []const u8, keyring: []const u8, limit: u64) ![]u8 {
    const layout: audit.Layout = switch (target) {
        .objects => .objects,
        .spool => .spool,
        .documents => |owner| .{ .documents = owner },
    };
    const spool_pin = if (target == .spool) target.spool else null;
    for ([_][]const u8{ source, output, keyring }) |path| if (!std.fs.path.isAbsolute(path)) return error.InvalidArguments;
    const parent = std.fs.path.dirname(output) orelse return error.InvalidArguments;
    const base = std.fs.path.basename(output);
    if (base.len == 0 or std.mem.eql(u8, base, ".") or std.mem.eql(u8, base, "..")) return error.InvalidArguments;
    const real_source = try cwd().realPathFileAlloc(io, source, a);
    defer a.free(real_source);
    const real_parent = try cwd().realPathFileAlloc(io, parent, a);
    defer a.free(real_parent);
    if (std.mem.startsWith(u8, real_parent, real_source) and (real_source.len == 1 or real_parent.len == real_source.len or real_parent[real_source.len] == '/')) return error.InvalidArguments;
    if (cwd().statFile(io, output, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;
    const dir = try cwd().openDir(io, source, .{ .follow_symlinks = false });
    defer dir.close(io);
    const lock = if (origin == .protected) try dir.openFile(io, "artifact.key.lock", .{ .follow_symlinks = false }) else null;
    defer if (lock) |file| file.close(io);
    if (lock) |file| try file.lock(io, .shared);
    defer if (lock) |file| file.unlock(io);
    var old = switch (origin) {
        .plaintext => try Fs.openDirectory(a, source, .plaintext, .existing),
        .protected => |prior| try layout.open(a, io, source, prior.keyring, prior.namespace),
    };
    defer old.deinit();
    const logical = if (spool_pin) |pin| try old.verifySpoolIdentity(io, pin) else if (target == .documents) try old.existingSpoolIdentity(io) else null;

    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const staging = try std.fmt.allocPrint(a, "{s}/.antfly-object-copy-{s}", .{ real_parent, std.fmt.bytesToHex(nonce, .lower) });
    defer a.free(staging);
    try cwd().createDir(io, staging, .fromMode(0o700));
    defer cwd().deleteTree(io, staging) catch {};
    const root = try std.fs.path.join(a, &.{ staging, "root" });
    defer a.free(root);
    var namespace: Digest = undefined;
    const before = blk: {
        const scratch = try a.alloc(u8, 256 * 1024);
        defer {
            std.crypto.secureZero(u8, scratch);
            a.free(scratch);
        }
        if (target != .objects) {
            var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = keyring };
            var fresh = if (target == .spool) try Fs.createProtectedSpool(a, io, root, keyring) else try Fs.createProtected(a, root, .{ .owner = &target.documents, .provider = ring.provider() });
            defer fresh.deinit();
            const identity = if (logical) |id| try fresh.successorIdentity(id) else null;
            // A shared document directory keeps its artifact namespace.
            // The local spool successor authenticates only its own slots.
            namespace = if (target == .spool) identity.?[36..68].* else fresh.objectNamespace();
            const generation_before = try scan(a, io, source, limit, .{
                .root = root,
                .transfer = .{ .spool = .{ .source = &old, .destination = &fresh, .identity = identity } },
                .scratch = scratch,
            });
            // Released plaintext spools only created floors on retirement.
            // Establish the protected invariant before audit and publication.
            if (origin == .plaintext and logical != null) try fresh.spoolFloors(io, .enroll);
            break :blk generation_before;
        }
        namespace = try Fs.provisionArtifacts(a, root, keyring);
        var fresh = try Fs.openArtifacts(a, root, keyring, namespace);
        defer fresh.deinit();
        var reader: ?Objects = if (old.mount) |m| try Objects.init(a, pages, &m.key) else null;
        defer if (reader) |*r| r.deinit();
        var writer = try Objects.init(a, pages, &fresh.mount.?.key);
        defer writer.deinit();
        break :blk try scan(a, io, source, limit, .{
            .root = root,
            .transfer = .{ .objects = .{ .origin = if (reader) |*r| .{ .protected = r } else .plaintext, .destination = &writer } },
            .scratch = scratch,
        });
    };
    // Output includes authentication tags and a new envelope. Only source
    // bytes count against the operator's input limit.
    const report = try audit.run(a, io, root, namespace, keyring, layout, std.math.maxInt(u64));
    errdefer a.free(report);
    if (spool_pin) |pin| {
        if (!std.meta.eql(logical.?, try old.verifySpoolIdentity(io, pin))) return error.SourceFileChanged;
    }
    if (target == .documents) {
        var verified = try layout.open(a, io, root, keyring, namespace);
        defer verified.deinit();
        if (!std.meta.eql(logical, try verified.existingSpoolIdentity(io)) or
            !std.meta.eql(logical, try old.existingSpoolIdentity(io))) return error.SourceFileChanged;
    }
    if (!std.meta.eql(before, try scan(a, io, source, limit, null))) return error.SourceFileChanged;
    try Io.Dir.renamePreserve(.cwd(), root, .cwd(), output, io);
    try sync(io, parent);
    return report;
}
