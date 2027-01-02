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

//! Durable retention certificates for immutable filesystem upload namespaces.
//! Namespace inode/ctime/mtime are the incarnation: managed deletion, atomic
//! replacement and directory restoration invalidate all affected certificates.
//! Payload hashes remain verified by normal reads. This is never a proof for
//! a mutable backend or a substitute for a publication/reader lease.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const api = @import("store.zig");
const Fs = @import("fs_store.zig").FsStore;
const Token = @import("antfly_cancellation").CancellationToken;
const A = std.mem.Allocator;
const Certificate = struct { version: u8 = 1, root: []const u8, witnesses: []const api.RetentionWitness };
const Pending = struct { arena: std.heap.ArenaAllocator, root: []const u8, witnesses: []const api.RetentionWitness, fresh: api.UploadScope, epoch: ?[16]u8 };
pending: std.ArrayList(Pending) = .empty,
// Parallel native families share this queue. Hold one blocking mutex through
// inheritance and sealing so roots, arenas and the sealing batch move together.
mutex: std.Io.Mutex = .init,
const Self = @This();

/// Names in this inventory are independent of the mount point. Use the
/// same identity for page protection, root copies and recovery verification.
/// Object IDs always start with "sha256:" so they cannot name these records.
pub const Record = union(enum) {
    epoch: api.UploadScope,
    closure: [32]u8,

    const epochs = ".retention-epochs-v1/";
    const closures = ".retained-closures-v1/";
    pub const Name = [128]u8;

    fn certificate(id: []const u8) !Record {
        _ = try api.sha256ChecksumFromArtifactId(id);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(id, &digest, .{});
        return .{ .closure = digest };
    }

    pub fn name(self: Record, buf: *Name) ![]const u8 {
        switch (self) {
            .epoch => |scope| {
                try scope.validate();
                return std.fmt.bufPrint(buf, epochs ++ "{s}/{s}", .{ std.fmt.bytesToHex(scope.domain, .lower), std.fmt.bytesToHex(scope.attempt, .lower) });
            },
            .closure => |digest| return std.fmt.bufPrint(buf, closures ++ "{s}", .{std.fmt.bytesToHex(digest, .lower)}),
        }
    }

    /// Control files outside these directories retain their own formats.
    /// Reject unfinished publication names and noncanonical spellings.
    pub fn fromInventory(relative: []const u8) !?Record {
        const record: Record = if (std.mem.startsWith(u8, relative, epochs)) epoch: {
            const rest = relative[epochs.len..];
            if (rest.len != 97 or rest[64] != '/') return error.InvalidArtifactInventory;
            var scope: api.UploadScope = undefined;
            _ = std.fmt.hexToBytes(&scope.domain, rest[0..64]) catch return error.InvalidArtifactInventory;
            _ = std.fmt.hexToBytes(&scope.attempt, rest[65..]) catch return error.InvalidArtifactInventory;
            break :epoch .{ .epoch = scope };
        } else if (std.mem.startsWith(u8, relative, closures)) closure: {
            const rest = relative[closures.len..];
            if (rest.len != 64) return error.InvalidArtifactInventory;
            var digest: [32]u8 = undefined;
            _ = std.fmt.hexToBytes(&digest, rest) catch return error.InvalidArtifactInventory;
            break :closure .{ .closure = digest };
        } else return null;
        var buf: Name = undefined;
        if (!std.mem.eql(u8, relative, try record.name(&buf))) return error.InvalidArtifactInventory;
        return record;
    }

    fn limit(self: Record) usize {
        return switch (self) {
            .epoch => 16,
            .closure => 1024 * 1024,
        };
    }

    pub fn checkSize(self: Record, length: u64) !void {
        const minimum: u64 = switch (self) {
            .epoch => 16,
            .closure => 41,
        };
        if (length < minimum or length > self.limit()) return error.InvalidRetentionCertificate;
    }

    fn path(self: Record, fs: *Fs, a: A) ![]u8 {
        var buf: Name = undefined;
        return std.fs.path.join(a, &.{ fs.inventory_root, try self.name(&buf) });
    }

    fn read(self: Record, fs: *Fs, a: A, io: std.Io, token: Token) ![]u8 {
        try token.check();
        const owned = try self.path(fs, fs.alloc);
        defer fs.alloc.free(owned);
        const target = try fs.liveMember(io, owned);
        var buf: Name = undefined;
        // Bound allocation even if a file advertises an oversized body.
        const maximum = self.limit() + 1;
        const bytes = if (fs.mount) |mount|
            try mount.readAt(a, io, target.dir, target.path, try self.name(&buf), 0, maximum, null, null, token)
        else
            try target.dir.readFileAlloc(io, target.path, a, .limited(maximum));
        errdefer a.free(bytes);
        try self.checkSize(bytes.len);
        try token.check();
        return bytes;
    }
};

pub fn deinit(self: *Self, a: A) void {
    for (self.pending.items) |*pending| pending.arena.deinit();
    self.pending.deinit(a);
}
pub fn witness(fs: *Fs, scope: api.UploadScope, token: Token) !?api.RetentionWitness {
    try token.check();
    try scope.validate();
    const path = try std.fs.path.join(fs.alloc, &.{ fs.root_dir, "graph", &std.fmt.bytesToHex(&scope.domain, .lower), &std.fmt.bytesToHex(&scope.attempt, .lower) });
    defer fs.alloc.free(path);
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const dir = fs.openMemberDir(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return null,
        else => return err,
    };
    defer dir.close(io);
    const stat = try dir.stat(io);
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("native-artifact-filesystem-retention-v1");
    hash.update(fs.root_dir);
    hash.update(&scope.domain);
    hash.update(&scope.attempt);
    hash.update(std.mem.asBytes(&stat.inode));
    const times = [2]i128{ stat.mtime.toNanoseconds(), stat.ctime.toNanoseconds() };
    hash.update(std.mem.asBytes(&times));
    // Managed destructive operations advance a random durable epoch before
    // mutation, independent of filesystem timestamp granularity.
    if (try readEpochWithIo(fs, io, scope, token)) |epoch| hash.update(&epoch);
    var stamp: [32]u8 = undefined;
    hash.final(&stamp);
    try token.check();
    return .{ .scope = scope, .stamp = stamp };
}
fn epochPath(fs: *Fs, a: A, scope: api.UploadScope) ![]u8 {
    return (Record{ .epoch = scope }).path(fs, a);
}
fn readEpoch(fs: *Fs, scope: api.UploadScope, token: Token) !?[16]u8 {
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    return readEpochWithIo(fs, threaded.io(), scope, token);
}
fn readEpochWithIo(fs: *Fs, io: std.Io, scope: api.UploadScope, token: Token) !?[16]u8 {
    const bytes = (Record{ .epoch = scope }).read(fs, fs.alloc, io, token) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer fs.alloc.free(bytes);
    return bytes[0..16].*;
}
/// Restoration tooling must call this before changing immutable payloads in
/// place. Ordinary uploads replace directory entries; their inode stamps also
/// invalidate proofs. GC/delete call this before each destructive mutation.
pub fn invalidate(fs: *Fs, scope: api.UploadScope, token: Token) !void {
    try scope.validate();
    try token.check();
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var epoch: [16]u8 = undefined;
    io.random(&epoch);
    try fs.writeRetention(io, .{ .epoch = scope }, &epoch, token);
}

fn pathAlloc(fs: *Fs, a: A, id: []const u8) ![]u8 {
    return (try Record.certificate(id)).path(fs, a);
}
fn load(fs: *Fs, a: A, id: []const u8, token: Token) !Certificate {
    try token.check();
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const bytes = try (try Record.certificate(id)).read(fs, a, threaded.io(), token);
    if (bytes.len < 41 or !std.mem.eql(u8, bytes[0..9], "AFRETAIN1")) return error.InvalidRetentionCertificate;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes[41..], &digest, .{});
    if (!std.mem.eql(u8, &digest, bytes[9..41])) return error.InvalidRetentionCertificate;
    const cert = try record_reader.parseFromSliceLeaky(Certificate, a, bytes[41..], .{});
    if (cert.version != 1 or !std.mem.eql(u8, cert.root, id) or cert.witnesses.len == 0 or cert.witnesses.len > 4096) return error.InvalidRetentionCertificate;
    const root_scope = (try api.uploadScopeFromArtifactId(id)) orelse return error.InvalidRetentionCertificate;
    var includes_root = false;
    for (cert.witnesses) |entry| {
        if (std.meta.eql(entry.scope, root_scope)) includes_root = true;
        try entry.scope.validate();
        if (!std.mem.eql(u8, &root_scope.domain, &entry.scope.domain)) return error.InvalidRetentionCertificate;
    }
    if (!includes_root) return error.InvalidRetentionCertificate;
    return cert;
}
fn valid(fs: *Fs, witnesses: []const api.RetentionWitness, token: Token) !bool {
    for (witnesses) |entry| {
        const current = (try witness(fs, entry.scope, token)) orelse return false;
        if (!std.mem.eql(u8, &current.stamp, &entry.stamp)) return false;
    }
    return true;
}
pub fn forgetNamespace(fs: *Fs, scope: api.UploadScope) !void {
    const path = try epochPath(fs, fs.alloc, scope);
    defer fs.alloc.free(path);
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    const target = try fs.liveMember(threaded.io(), path);
    target.dir.deleteFile(threaded.io(), target.path) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    try target.syncParent(threaded.io());
}
pub fn forget(fs: *Fs, id: []const u8) !void {
    const path = try pathAlloc(fs, fs.alloc, id);
    defer fs.alloc.free(path);
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    const target = try fs.liveMember(threaded.io(), path);
    target.dir.deleteFile(threaded.io(), target.path) catch |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    };
}
pub fn retained(fs: *Fs, id: []const u8, token: Token) !bool {
    var arena = std.heap.ArenaAllocator.init(fs.alloc);
    defer arena.deinit();
    const cert = load(fs, arena.allocator(), id, token) catch |err| {
        try token.check();
        if (err == error.PgSpoolStorageUnsupported) return err;
        return false;
    };
    return valid(fs, cert.witnesses, token);
}
pub fn remember(fs: *Fs, id: []const u8, witnesses: []const api.RetentionWitness, token: Token) !void {
    if (witnesses.len == 0 or witnesses.len > 4096 or !try valid(fs, witnesses, token)) return;
    const record = try Record.certificate(id);
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    var scope_fence = if (try api.uploadScopeFromArtifactId(id)) |scope| try fs.scopeWriteGuard(threaded.io(), scope, token) else null;
    defer if (scope_fence) |*guard| guard.deinit();
    const bytes = try std.json.Stringify.valueAlloc(fs.alloc, Certificate{ .root = id, .witnesses = witnesses }, .{});
    defer fs.alloc.free(bytes);
    if (bytes.len > 1024 * 1024 - 41) return;
    const framed = try fs.alloc.alloc(u8, 41 + bytes.len);
    defer fs.alloc.free(framed);
    @memcpy(framed[0..9], "AFRETAIN1");
    std.crypto.hash.sha2.Sha256.hash(bytes, framed[9..41], .{});
    @memcpy(framed[41..], bytes);
    try fs.writeRetention(threaded.io(), record, framed, token);
}
pub fn inherit(self: *Self, fs: *Fs, id: []const u8, previous: ?[]const u8, fresh: api.UploadScope, token: Token) !void {
    try token.check();
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();
    try self.mutex.lock(io);
    defer self.mutex.unlock(io);
    try token.check();
    try fs.requireSpoolMounted(io);
    if (!std.meta.eql((try api.uploadScopeFromArtifactId(id)) orelse return error.InvalidRetentionCertificate, fresh)) return error.InvalidRetentionCertificate;
    // Same-attempt descendants inherit an unsealed proof by construction.
    // Replace the advisory ancestor entry so per-file checkpoints cannot fill
    // the bounded directory and prevent certifying the final serving root.
    if (previous) |old| for (self.pending.items) |*pending| {
        if (std.mem.eql(u8, pending.root, old) and std.meta.eql(pending.fresh, fresh)) {
            if (pending.root.len == id.len) @memcpy(@constCast(pending.root), id) else pending.root = try pending.arena.allocator().dupe(u8, id);
            return;
        }
    };
    if (self.pending.items.len == 64) return;
    var arena = std.heap.ArenaAllocator.init(fs.alloc);
    var keep = false;
    defer if (!keep) arena.deinit();
    const a = arena.allocator();
    var witnesses: []const api.RetentionWitness = &.{};
    if (previous) |old| {
        const cert = load(fs, a, old, token) catch |err| {
            try token.check();
            if (err == error.PgSpoolStorageUnsupported) return err;
            return;
        };
        if (!try valid(fs, cert.witnesses, token)) return;
        witnesses = cert.witnesses;
        for (witnesses) |entry| {
            if (!std.mem.eql(u8, &entry.scope.domain, &fresh.domain)) return;
            // A namespace already covered by the base cannot be resealed.
            if (std.meta.eql(entry.scope, fresh)) return;
        }
    }
    if (witnesses.len == 4096) return;
    const owned = try a.dupe(u8, id);
    try self.pending.append(fs.alloc, .{ .arena = arena, .root = owned, .witnesses = witnesses, .fresh = fresh, .epoch = try readEpoch(fs, fresh, token) });
    keep = true;
}
pub fn seal(self: *Self, fs: *Fs, token: Token) !void {
    try token.check();
    var threaded = std.Io.Threaded.init(fs.alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();
    try self.mutex.lock(io);
    defer self.mutex.unlock(io);
    try token.check();
    try fs.requireSpoolMounted(io);
    defer {
        for (self.pending.items) |*pending| pending.arena.deinit();
        self.pending.clearRetainingCapacity();
    }
    for (self.pending.items) |*pending| {
        if (!std.meta.eql(pending.epoch, try readEpoch(fs, pending.fresh, token))) continue;
        const fresh = (try witness(fs, pending.fresh, token)) orelse continue;
        if (!std.meta.eql(pending.epoch, try readEpoch(fs, pending.fresh, token))) continue;
        const a = pending.arena.allocator();
        const witnesses = try a.alloc(api.RetentionWitness, pending.witnesses.len + 1);
        @memcpy(witnesses[0..pending.witnesses.len], pending.witnesses);
        witnesses[pending.witnesses.len] = fresh;
        try remember(fs, pending.root, witnesses, token);
    }
}

test "managed runtime retention records follow the mounted key across enrollment rewrap and cold copy" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", temp);
    const source = try std.fs.path.join(temp, &.{ parent, "source" });
    const managed = try std.fs.path.join(temp, &.{ parent, "managed" });
    const copied = try std.fs.path.join(temp, &.{ parent, "copied" });
    const first = try std.fs.path.join(temp, &.{ parent, "first" });
    const second = try std.fs.path.join(temp, &.{ parent, "second" });
    try tmp.dir.writeFile(io, .{ .sub_path = "first", .data =
        \\{"active":"a","keys":[{"id":"a","key":"abababababababababababababababababababababababababababababababab"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "second", .data =
        \\{"active":"b","keys":[{"id":"b","key":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"}]}
    });
    const owner: [64]u8 = @splat('a');
    const audit = @import("root_audit.zig");
    const copy = @import("root_copy.zig");
    const layout = audit.Layout{ .documents = owner };
    const scope: api.UploadScope = .{ .domain = @splat(7), .attempt = @splat(3) };
    const max_bytes = 16 * 1024 * 1024;
    var epoch: [16]u8 = undefined;
    const id = source_id: {
        var plain = try Fs.init(a, source);
        defer plain.deinit();
        var unsealed = plain.artifactStore();
        var root = try unsealed.putScoped(scope, "source", .none);
        defer root.deinit(a);
        try invalidate(&plain, scope, .none);
        epoch = (try readEpoch(&plain, scope, .none)).?;
        const evidence = (try unsealed.retentionWitness(scope, .none)).?;
        try unsealed.rememberClosure(root.artifact_id, &.{evidence}, .none);
        try t.expect(try unsealed.retainedClosure(root.artifact_id, .none));
        break :source_id try temp.dupe(u8, root.artifact_id);
    };
    const enrollment = try copy.run(a, io, source, .plaintext, .{ .documents = owner }, managed, first, max_bytes);
    defer a.free(enrollment);
    const Report = struct { verified_object_count: u64, data_key_id: []const u8 };
    const before = try std.json.parseFromSliceLeaky(Report, temp, enrollment, .{ .ignore_unknown_fields = true });
    try t.expectEqual(3, before.verified_object_count);

    var held = try layout.open(a, io, managed, first, null);
    defer held.deinit();
    var mounted = held.artifactStore();
    const namespace = held.objectNamespace();
    try t.expectEqualDeep(epoch, (try readEpoch(&held, scope, .none)).?);
    // The copied root must earn new witnesses for its own filesystem generation.
    try t.expect(!try mounted.retainedClosure(id, .none));
    const witness_now = (try mounted.retentionWitness(scope, .none)).?;
    try mounted.rememberClosure(id, &.{witness_now}, .none);
    try t.expect(try mounted.retainedClosure(id, .none));
    const certificate_path = try pathAlloc(&held, temp, id);
    const original = try std.Io.Dir.cwd().readFileAlloc(io, certificate_path, temp, .limited(max_bytes));
    try t.expect(std.mem.indexOf(u8, original, "AFRETAIN1") == null);
    try t.expect(std.mem.indexOf(u8, original, id) == null);
    const epoch_path = try epochPath(&held, temp, scope);
    const sealed_epoch = try std.Io.Dir.cwd().readFileAlloc(io, epoch_path, temp, .limited(max_bytes));
    try t.expect(sealed_epoch.len > epoch.len);
    try t.expect(std.mem.indexOf(u8, sealed_epoch, &epoch) == null);
    try audit.rewrapDocuments(a, io, managed, owner, namespace, first, second);
    var next = try layout.open(a, io, managed, second, namespace);
    defer next.deinit();
    try t.expectEqualStrings("a", held.keyDependency().?.key_id);
    try t.expectEqualStrings("b", next.keyDependency().?.key_id);
    try t.expect(try mounted.retainedClosure(id, .none));
    try t.expect(try retained(&next, id, .none));

    const report = try copy.run(a, io, managed, .{ .protected = .{ .namespace = namespace, .keyring = second } }, .{ .documents = owner }, copied, second, max_bytes);
    defer a.free(report);
    const after = try std.json.parseFromSliceLeaky(Report, temp, report, .{ .ignore_unknown_fields = true });
    try t.expectEqual(before.verified_object_count, after.verified_object_count);
    try t.expect(!std.mem.eql(u8, before.data_key_id, after.data_key_id));
    var rebuilt = try layout.open(a, io, copied, second, null);
    defer rebuilt.deinit();
    try t.expectEqualDeep(epoch, (try readEpoch(&rebuilt, scope, .none)).?);
    try t.expectEqualStrings(id, (try load(&rebuilt, temp, id, .none)).root);
    try t.expect(!try retained(&rebuilt, id, .none));
    const new_path = try pathAlloc(&rebuilt, temp, id);
    const resealed = try std.Io.Dir.cwd().readFileAlloc(io, new_path, temp, .limited(max_bytes));
    try t.expect(!std.mem.eql(u8, original, resealed));
    // A complete file from another root must not count as recovered data.
    try @import("fs_store.zig").writeFileAtomicallyWithCancellation(new_path, original, .none);
    if (audit.run(a, io, copied, null, second, layout, max_bytes)) |unexpected| {
        a.free(unexpected);
        return error.TestExpectedError;
    } else |err| try t.expectEqual(error.ArtifactIntegrityMismatch, err);
}

test "external lake retained closure certificates survive reopen inherit deltas and invalidate lost artifacts" {
    const a = std.testing.allocator;
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("retained-closure");
    defer directory.cleanup();
    const first_scope: api.UploadScope = .{ .domain = @splat(7), .attempt = @splat(3) };
    const next_scope: api.UploadScope = .{ .domain = @splat(7), .attempt = @splat(4) };
    var fs = try Fs.init(a, directory.path());
    defer fs.deinit();
    var store = fs.artifactStore();
    store.upload_scope = first_scope;
    var root = try store.put("root");
    defer root.deinit(a);
    var leaf = try store.put("leaf");
    defer leaf.deinit(a);
    try store.inheritClosure(root.artifact_id, null, .none);
    try store.sealClosures(.none);
    try std.testing.expect(try store.retainedClosure(root.artifact_id, .none));
    // Proofs are durable backend state, independent of a query or builder cache.
    var reopened = try Fs.init(a, directory.path());
    defer reopened.deinit();
    var fresh = reopened.artifactStore();
    try std.testing.expect(try fresh.retainedClosure(root.artifact_id, .none));
    fresh.upload_scope = next_scope;
    var next = try fresh.put("next root");
    defer next.deinit(a);
    try fresh.inheritClosure(next.artifact_id, root.artifact_id, .none);
    // Other indexes may still upload in the new attempt before final sealing.
    var extra = try fresh.put("other index");
    defer extra.deinit(a);
    try fresh.sealClosures(.none);
    try std.testing.expect(try fresh.retainedClosure(next.artifact_id, .none));
    try fresh.delete(leaf.artifact_id);
    try std.testing.expect(!try fresh.retainedClosure(root.artifact_id, .none));
    try std.testing.expect(!try fresh.retainedClosure(next.artifact_id, .none));
    fresh.upload_scope = first_scope;
    var replacement = try fresh.putScoped(first_scope, "leaf", .none);
    defer replacement.deinit(a);
    try std.testing.expect(!try fresh.retainedClosure(root.artifact_id, .none));
    // A fresh audit may re-certify restored namespaces, but an old certificate
    // cannot gain authority merely because its content-addressed leaf returns.
    const witnesses = [_]api.RetentionWitness{ (try fresh.retentionWitness(first_scope, .none)).?, (try fresh.retentionWitness(next_scope, .none)).? };
    try fresh.rememberClosure(next.artifact_id, &witnesses, .none);
    try std.testing.expect(try fresh.retainedClosure(next.artifact_id, .none));
    const path = try pathAlloc(&reopened, a, next.artifact_id);
    defer a.free(path);
    try @import("fs_store.zig").writeFileAtomicallyWithCancellation(path, "corrupt certificate", .none);
    try std.testing.expect(!try fresh.retainedClosure(next.artifact_id, .none));
}

test "external lake retained closure pending descendants stay bounded and reject build time deletion" {
    const a = std.testing.allocator;
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("pending-closure-chain");
    defer directory.cleanup();
    var fs = try Fs.init(a, directory.path());
    defer fs.deinit();
    var store = fs.artifactStore();
    store.upload_scope = .{ .domain = @splat(7), .attempt = @splat(2) };
    var root = try store.put("first");
    defer root.deinit(a);
    try store.inheritClosure(root.artifact_id, null, .none);
    for (0..100) |n| {
        var bytes: [32]u8 = undefined;
        var next = try store.put(try std.fmt.bufPrint(&bytes, "root-{d}", .{n}));
        store.inheritClosure(next.artifact_id, root.artifact_id, .none) catch |err| {
            next.deinit(a);
            return err;
        };
        root.deinit(a);
        root = next;
        try std.testing.expectEqual(@as(usize, 1), fs.retention.pending.items.len);
    }
    try store.sealClosures(.none);
    try std.testing.expect(try store.retainedClosure(root.artifact_id, .none));
    store.upload_scope = .{ .domain = @splat(7), .attempt = @splat(3) };
    var leaf = try store.put("referenced leaf");
    defer leaf.deinit(a);
    var next = try store.put("next root");
    defer next.deinit(a);
    try store.inheritClosure(next.artifact_id, root.artifact_id, .none);
    try store.delete(leaf.artifact_id);
    try store.sealClosures(.none);
    try std.testing.expect(!try store.retainedClosure(next.artifact_id, .none));
}

test "external lake retained closure parallel descendants and sealing preserve every family" {
    const a = std.testing.allocator;
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("parallel-retained-closure");
    defer directory.cleanup();
    var fs = try Fs.init(a, directory.path());
    defer fs.deinit();
    var store = fs.artifactStore();
    store.upload_scope = .{ .domain = @splat(7), .attempt = @splat(5) };
    var roots: [32][3]?api.ArtifactMetadata = @splat(@splat(null));
    defer for (&roots) |*family| {
        for (family) |*root| if (root.*) |*value| value.deinit(a);
    };
    // Complete immutable uploads before sealing; no later directory mutation
    // can invalidate a proof while this test races advisory queue operations.
    for (&roots, 0..) |*family, index| for (family, 0..) |*root, revision| {
        var bytes: [64]u8 = undefined;
        root.* = try store.put(try std.fmt.bufPrint(&bytes, "family-{d}-revision-{d}", .{ index, revision }));
    };
    const Worker = struct {
        fn run(owner: *api.ArtifactStore, family: ?*const [3]?api.ArtifactMetadata, failure: *?anyerror) void {
            execute(owner, family) catch |err| {
                failure.* = err;
            };
        }
        fn execute(owner: *api.ArtifactStore, family: ?*const [3]?api.ArtifactMetadata) !void {
            if (family) |chain| {
                var previous: ?[]const u8 = null;
                for (chain) |root| {
                    try owner.inheritClosure(root.?.artifact_id, previous, .none);
                    previous = root.?.artifact_id;
                }
            } else {
                for (0..8) |_| try owner.sealClosures(.none);
            }
        }
    };
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    var group: std.Io.Group = .init;
    defer group.cancel(threaded.io());
    var failures: [32]?anyerror = @splat(null);
    for (&roots, 0..) |*family, index| group.async(threaded.io(), Worker.run, .{ &store, family, &failures[index] });
    try group.await(threaded.io());
    for (failures) |failure| if (failure) |err| return err;
    try std.testing.expectEqual(@as(usize, 32), fs.retention.pending.items.len);
    // Publication seals after builders drain. Race independent seal callers to
    // ensure only one can consume or destroy the pending arenas at a time.
    for (0..8) |index| group.async(threaded.io(), Worker.run, .{ &store, null, &failures[index] });
    try group.await(threaded.io());
    for (failures) |failure| if (failure) |err| return err;
    try store.sealClosures(.none);
    try std.testing.expectEqual(@as(usize, 0), fs.retention.pending.items.len);
    for (roots) |family| try std.testing.expect(try store.retainedClosure(family[2].?.artifact_id, .none));
}
