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

//! All filesystem workflow stores inherit the session mount. Runtime stores
//! remain borrowed from the owner that opened their backend.
const std = @import("std");
const local = @import("antfly_local_sources");
const Managed = local.common_directory_key.Managed;
const DocStore = local.storage_docstore.DocStore;
const FsStore = @import("../serverless/artifacts/fs_store.zig").FsStore;

pub const Role = @import("../storage/workflow_directory.zig").Role;

pub const NodeDirectory = struct {
    root: []const u8,
    issuer: enum { metadata, data },
};

/// Repair and reprocessing use disjoint prefixes in one issuer journal, as
/// they do in standalone mode. A stable address lets both stores share the
/// first open even if the API server moves during initialization. The
/// reprocessing store owns the journal until all API jobs have drained.
pub const IssuerJournal = struct {
    alloc: std.mem.Allocator,
    storage: Context,
    path: []u8,
    opened: ?OpenedStore,
    mutex: std.atomic.Mutex = .unlocked,

    pub fn create(a: std.mem.Allocator, dir: NodeDirectory, storage: Context) !*IssuerJournal {
        const journal = try a.create(IssuerJournal);
        errdefer a.destroy(journal);
        const path = try std.fs.path.join(a, &.{ dir.root, switch (dir.issuer) {
            .metadata => "metadata-api-artifact-reprocess-jobs",
            .data => "api-artifact-reprocess-jobs",
        } });
        errdefer a.free(path);
        journal.* = .{
            .alloc = a,
            .storage = storage,
            .path = path,
            .opened = try storage.reopenIfPresent(a, .artifact_reprocess, path),
        };
        return journal;
    }

    pub fn ensureOpen(self: *IssuerJournal) !*OpenedStore {
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (self.opened == null)
            self.opened = try self.storage.open(self.alloc, .artifact_reprocess, self.path);
        return &self.opened.?;
    }

    pub fn destroy(self: *IssuerJournal) void {
        if (self.opened) |*opened| opened.deinit();
        self.alloc.free(self.path);
        self.alloc.destroy(self);
    }
};

pub const ReservedJobId = struct { job_id: u64, next_job_id: u64 };

pub fn issuerSeed(io: std.Io) u52 {
    var seed: u64 = undefined;
    io.random(std.mem.asBytes(&seed));
    return @truncate(seed);
}

/// Each distributed gateway has independent counters. Seed a new sequence
/// once so retries at another issuer cannot predictably select its first
/// job. Keep at least 2^51 exact JSON integers above the largest seed.
/// The caller holds its store lock and commits the counter with the job.
pub fn reserveJobId(next: *u64, issuer_seed: ?u52) !ReservedJobId {
    if (issuer_seed) |seed| {
        const first: u64 = 1 << 51;
        if (next.* < first) next.* = first + seed;
        if (next.* > std.math.maxInt(u53)) return error.JobIdExhausted;
    }
    const id = next.*;
    next.* = std.math.add(u64, id, 1) catch return error.JobIdExhausted;
    return .{ .job_id = id, .next_job_id = next.* };
}

pub const Context = struct {
    session: ?Managed,

    pub fn open(self: Context, a: std.mem.Allocator, role: Role, path: []const u8) !OpenedStore {
        return self.openDirectory(a, role, path, true);
    }

    /// A fresh issuer stays lazy. Once allocated, even an empty directory must
    /// pass the existing-store admission path before this node can serve.
    pub fn reopenIfPresent(self: Context, a: std.mem.Allocator, role: Role, path: []const u8) !?OpenedStore {
        const io = if (self.session) |key| key.io else std.Io.Threaded.global_single_threaded.io();
        const stat = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        if (stat.kind != .directory) return error.InvalidWorkflowDirectory;
        return try self.openDirectory(a, role, path, false);
    }

    fn openDirectory(self: Context, a: std.mem.Allocator, role: Role, path: []const u8, create_if_missing: bool) !OpenedStore {
        var key = self.session;
        const owner = if (key) |*managed| try a.dupe(u8, &role.owner(managed.owner)) else null;
        errdefer if (owner) |bytes| a.free(bytes);
        if (key) |*managed| managed.owner = owner.?;
        const path_z = try a.dupeSentinel(u8, path, 0);
        errdefer a.free(path_z);
        const docs = try a.create(DocStore);
        errdefer a.destroy(docs);
        docs.* = try DocStore.open(a, path_z, .{ .directory_key = key, .create_if_missing = create_if_missing });
        return .{ .alloc = a, .docstore = docs, .path_z = path_z, .owner = owner };
    }

    pub fn documents(self: Context, a: std.mem.Allocator, path: []const u8) !FsStore {
        const key = self.session orelse return FsStore.init(a, path);
        // The artifact envelope has a distinct scope from the job directory.
        const owner = Role.document.owner(key.owner);
        const config = FsStore.Protection{ .provider = key.provider, .owner = &owner };
        const cwd = std.Io.Dir.cwd();
        const stat = cwd.statFile(key.io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => {
                if (std.fs.path.dirname(path)) |parent| try cwd.createDirPath(key.io, parent);
                return FsStore.createProtected(a, path, config);
            },
            else => return err,
        };
        if (stat.kind != .directory) return error.InvalidArtifactKey;
        // Never initialize a missing envelope over existing objects.
        return FsStore.openProtected(a, path, config);
    }
};

pub const OpenedStore = struct {
    alloc: std.mem.Allocator,
    path_z: ?[:0]u8 = null,
    owner: ?[]u8 = null,
    docstore: *DocStore,

    /// Test fixtures without an API owner. Production filesystem callers
    /// must choose the workflow role through Context.open.
    pub fn open(a: std.mem.Allocator, path: []const u8) !OpenedStore {
        if (!@import("builtin").is_test) @compileError("use the API workflow storage context");
        return (Context{ .session = null }).open(a, .join, path);
    }

    pub fn openRuntime(a: std.mem.Allocator, runtime: *local.storage_backend_erased.Store) !OpenedStore {
        const docs = try a.create(DocStore);
        errdefer a.destroy(docs);
        docs.* = try DocStore.openRuntime(a, runtime);
        return .{ .alloc = a, .docstore = docs };
    }

    pub fn deinit(self: *OpenedStore) void {
        self.docstore.close();
        self.alloc.destroy(self.docstore);
        if (self.path_z) |path| self.alloc.free(path);
        if (self.owner) |owner| self.alloc.free(owner);
        self.* = undefined;
    }
};

test "api managed workflow storage migrates plaintext jobs and artifacts and rotates independent keys" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const workflow = @import("../storage/workflow_directory.zig");
    const copy = @import("../serverless/artifacts/root_copy.zig");
    const audit = @import("../serverless/artifacts/root_audit.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const paths = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", paths);
    const job = try std.fs.path.join(paths, &.{ root, "jobs" });
    const source = try std.fs.path.join(paths, &.{ root, "plain" });
    const target = try std.fs.path.join(paths, &.{ root, "encrypted" });
    const fresh = try std.fs.path.join(paths, &.{ root, "rekeyed" });
    const old = try std.fs.path.join(paths, &.{ root, "old" });
    const new = try std.fs.path.join(paths, &.{ root, "new" });
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "new", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const session = "sessions/17";
    var ring = local.common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = old };
    var context = Context{ .session = .{ .io = io, .owner = session, .provider = ring.provider() } };
    const payload = "released workflow";
    {
        var plain = try OpenedStore.open(a, job);
        defer plain.deinit();
        try plain.docstore.put("job", payload);
    }
    for (0..2) |_| {
        const report = try workflow.encrypt(a, io, job, session, .research, old);
        defer a.free(report);
        var reopened = try context.open(a, .research, job);
        defer reopened.deinit();
        const result = try reopened.docstore.get(a, "job");
        defer a.free(result);
        try std.testing.expectEqualStrings(payload, result);
    }

    const bytes = try a.alloc(u8, 1024 * 1024 + 19);
    defer a.free(bytes);
    io.random(bytes);
    var logical: [32]u8 = undefined;
    var meta = blk: {
        var plain = try FsStore.init(a, source);
        defer plain.deinit();
        logical = (try plain.spoolArtifactStore(.none)).namespace_identity.?;
        break :blk try plain.put(a, bytes);
    };
    defer meta.deinit(a);
    const owner = Role.document.owner(session);
    const layout = audit.Layout{ .documents = owner };
    try std.testing.expectError(error.BackupInputLimitExceeded, copy.run(a, io, source, .plaintext, .{ .documents = owner }, target, old, 8));
    const report = try copy.run(a, io, source, .plaintext, .{ .documents = owner }, target, old, 1 << 24);
    defer a.free(report);
    const verified = try audit.run(a, io, target, null, old, layout, 1 << 24);
    defer a.free(verified);
    try std.testing.expectEqualStrings(report, verified);
    const namespace = blk: {
        var files = try context.documents(a, target);
        defer files.deinit();
        break :blk files.objectNamespace();
    };
    try std.testing.expectError(error.InvalidArtifactKey, audit.rewrapDocuments(a, io, target, owner, @splat(0), old, new));
    try audit.rewrapDocuments(a, io, target, owner, namespace, old, new);
    ring.path = new;
    const changed = try copy.run(a, io, target, .{ .protected = .{ .namespace = namespace, .keyring = new } }, .{ .documents = owner }, fresh, new, 1 << 24);
    defer a.free(changed);
    for ([_][]const u8{ target, fresh }, 0..) |path, i| {
        var files = try context.documents(a, path);
        defer files.deinit();
        try std.testing.expectEqual(i == 0, std.meta.eql(namespace, files.objectNamespace()));
        try std.testing.expectEqualStrings("b", files.keyDependency().?.key_id);
        try std.testing.expectEqualDeep(logical, (try files.spoolArtifactStore(.none)).namespace_identity.?);
        const restored = try files.getAlloc(a, meta.artifact_id);
        defer a.free(restored);
        try std.testing.expectEqualSlices(u8, bytes, restored);
    }
}
