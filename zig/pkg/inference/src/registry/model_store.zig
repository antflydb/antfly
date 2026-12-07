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

//! Maintenance of the managed models directory: removing an installation and
//! garbage-collecting what pulls leave behind.
//!
//! Both operations touch only the filesystem and follow the same locking
//! protocol as `ModelRegistry.pull`, so they are safe beside running pulls and
//! loaded runtimes:
//!
//!   1. the per-installation download lock (`.<leaf>.antfly-download.lock`)
//!      excludes a concurrent pull of the same installation;
//!   2. the catalog publication journal and the exclusive parent lease exclude
//!      readers and publish a new catalog generation, so listing caches and
//!      model selection observe the change.
//!
//! Removal renames the installation to `.<leaf>.antfly-removed-<nonce>` under
//! those locks and deletes the tree afterwards. A crash in between leaves a
//! hidden tombstone that discovery ignores and `prune` deletes; it is never a
//! publication backup, so recovery cannot resurrect a removed model.

const std = @import("std");
const download = @import("download.zig");
const managed_receipt = @import("managed_receipt.zig");
const blob_store = @import("blob_store.zig");
const catalog_publication = @import("catalog_publication.zig");
const publication_lease = @import("publication_lease.zig");
const install_layout = @import("install_layout.zig");

pub const RemoveResult = struct {
    /// Install directory that was removed.
    path: []u8,
    bytes: u64,

    pub fn deinit(self: *RemoveResult, allocator: std.mem.Allocator) void {
        allocator.free(self.path);
    }
};

fn treeBytes(io: std.Io, path: []const u8) u64 {
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return 0;
    defer dir.close(io);
    var walker = dir.walk(std.heap.page_allocator) catch return 0;
    defer walker.deinit();
    var total: u64 = 0;
    while (walker.next(io) catch null) |entry| {
        if (entry.kind != .file) continue;
        const stat = entry.dir.statFile(io, entry.basename, .{ .follow_symlinks = false }) catch continue;
        total += stat.size;
    }
    return total;
}

fn nonceAlloc(allocator: std.mem.Allocator, io: std.Io) ![]u8 {
    var bytes: [8]u8 = undefined;
    io.random(&bytes);
    return std.fmt.allocPrint(allocator, "{s}", .{std.fmt.bytesToHex(bytes, .lower)});
}

/// Remove one managed installation. `install_dir` is the directory a pull
/// created, from `registry.modelInstallDirAlloc(models_dir, ref)`; it must lie
/// inside `models_dir`. Returns error.ModelNotInstalled when it is absent.
pub fn remove(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, install_dir: []const u8) !RemoveResult {
    if (!std.mem.startsWith(u8, install_dir, models_dir) or install_dir.len <= models_dir.len + 1 or install_dir[models_dir.len] != '/')
        return error.ModelArtifactOutsideRoot;
    const destination = try allocator.dupe(u8, install_dir);
    errdefer allocator.free(destination);
    const cwd = std.Io.Dir.cwd();
    cwd.access(io, destination, .{}) catch |err| switch (err) {
        error.FileNotFound => return error.ModelNotInstalled,
        else => return err,
    };
    const parent = std.fs.path.dirname(destination) orelse models_dir;

    // Same lock order as a pull: installation lock, then catalog publication.
    const lock_path = try download.managedModelLockPathAlloc(allocator, destination);
    defer allocator.free(lock_path);
    var lock = try cwd.createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive });
    defer lock.close(io);

    const relative = std.mem.trimStart(u8, destination[models_dir.len..], "/");
    var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relative);
    defer publication.deinit();
    // Settle an interrupted publication of this installation first so the
    // directory removed below is the one readers currently see.
    try publication.recoverDestination();
    cwd.access(io, destination, .{}) catch |err| switch (err) {
        error.FileNotFound => return error.ModelNotInstalled,
        else => return err,
    };
    const bytes = treeBytes(io, destination);

    // Exclusive parent lease: no reader may be constructing from the
    // installation while it disappears. The journal marks the catalog as
    // changing until finish() publishes a new stable generation.
    try publication.start();

    // Drop recovery and resume state first. Without a backup, recovery has
    // nothing it could restore over the removal.
    for ([_][]const u8{ download.managed_download_backup_suffix, download.managed_download_staging_suffix }) |suffix| {
        const sibling = try download.managedSiblingPath(allocator, destination, suffix);
        defer allocator.free(sibling);
        try download.removeTreeIfExists(cwd, io, sibling);
    }
    const nonce = try nonceAlloc(allocator, io);
    defer allocator.free(nonce);
    const tombstone_suffix = try std.fmt.allocPrint(allocator, "{s}{s}", .{ download.managed_removed_marker, nonce });
    defer allocator.free(tombstone_suffix);
    const tombstone = try download.managedSiblingPath(allocator, destination, tombstone_suffix);
    defer allocator.free(tombstone);
    try std.Io.Dir.rename(cwd, destination, cwd, tombstone, io);
    try download.syncManagedDirectory(io, parent);
    try publication.finish();

    // Outside the namespace mutation: deleting a hidden tombstone needs no
    // locks, and prune finishes the job if this is interrupted.
    download.removeTreeIfExists(cwd, io, tombstone) catch {};
    return .{ .path = destination, .bytes = bytes };
}

pub const MigrationReport = struct {
    /// Legacy installations moved into the repository container.
    migrated: u32 = 0,
    /// Legacy installations removed because the container already held the
    /// same variant.
    duplicates_removed: u32 = 0,
};

const migrating_suffix = ".antfly-migrating";

fn relativeTo(models_dir: []const u8, path: []const u8) []const u8 {
    return std.mem.trimStart(u8, path[models_dir.len..], "/");
}

fn renameDurably(io: std.Io, from: []const u8, to: []const u8) !void {
    const cwd = std.Io.Dir.cwd();
    try std.Io.Dir.rename(cwd, from, cwd, to, io);
    try download.syncManagedDirectory(io, std.fs.path.dirname(to) orelse ".");
    const from_parent = std.fs.path.dirname(from) orelse ".";
    if (!std.mem.eql(u8, from_parent, std.fs.path.dirname(to) orelse ".")) try download.syncManagedDirectory(io, from_parent);
}

/// Carry a failed pull's resume state to the installation's new location.
fn moveSibling(allocator: std.mem.Allocator, io: std.Io, from_install: []const u8, to_install: []const u8, suffix: []const u8) !void {
    const from = try download.managedSiblingPath(allocator, from_install, suffix);
    defer allocator.free(from);
    const to = try download.managedSiblingPath(allocator, to_install, suffix);
    defer allocator.free(to);
    std.Io.Dir.cwd().access(io, from, .{}) catch return;
    std.Io.Dir.cwd().access(io, to, .{}) catch {
        try renameDurably(io, from, to);
        return;
    };
    try download.removeTreeIfExists(std.Io.Dir.cwd(), io, from);
}

/// Second half of a flat conversion: `<owner>/.<name>.antfly-migrating` ->
/// `<owner>/<name>/default`. Called both by a conversion and to finish one a
/// crash interrupted. The caller holds the catalog publication and the
/// exclusive lease on `<owner>`.
fn completeFlatConversion(allocator: std.mem.Allocator, io: std.Io, repo: []const u8, migrating: []const u8) !bool {
    const cwd = std.Io.Dir.cwd();
    cwd.access(io, migrating, .{}) catch return false;
    try cwd.createDirPath(io, repo);
    const target = try std.fs.path.join(allocator, &.{ repo, install_layout.default_install_name });
    defer allocator.free(target);
    cwd.access(io, target, .{}) catch {
        try renameDurably(io, migrating, target);
        return true;
    };
    // A default installation was published meanwhile; the moved legacy copy
    // is superseded and only awaits deletion.
    const tombstone_suffix = try std.fmt.allocPrint(allocator, "{s}migrated", .{download.managed_removed_marker});
    defer allocator.free(tombstone_suffix);
    const tombstone = try download.managedSiblingPath(allocator, repo, tombstone_suffix);
    defer allocator.free(tombstone);
    try renameDurably(io, migrating, tombstone);
    return false;
}

/// Convert a legacy flat installation at `<owner>/<name>` into
/// `<owner>/<name>/default`, or finish a conversion a crash interrupted.
fn migrateFlat(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, repo: []const u8, report: *MigrationReport) !void {
    const cwd = std.Io.Dir.cwd();
    const migrating = try download.managedSiblingPath(allocator, repo, migrating_suffix);
    defer allocator.free(migrating);
    const interrupted = if (cwd.access(io, migrating, .{})) |_| true else |_| false;
    // Hand-placed models (no publication markers) keep the legacy location:
    // moving them would hide them from unqualified lookup.
    if (!interrupted and !(install_layout.hasFlatContent(io, repo) and hasManagedMarkers(io, repo))) return;

    // Exclude a legacy-layout pull of the same installation.
    const lock_path = try download.managedModelLockPathAlloc(allocator, repo);
    defer allocator.free(lock_path);
    var lock = try cwd.createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive });
    defer lock.close(io);

    var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, repo));
    defer publication.deinit();
    if (!interrupted) {
        // Settle an interrupted legacy publication before moving it.
        try publication.recoverDestination();
        if (!(install_layout.hasFlatContent(io, repo) and hasManagedMarkers(io, repo))) return publication.finish();
    }
    // Exclusive lease on <owner>: no reader may resolve the legacy path while
    // it moves. The journal keeps the catalog marked as changing meanwhile.
    try publication.start();
    if (!interrupted) try renameDurably(io, repo, migrating);
    if (try completeFlatConversion(allocator, io, repo, migrating)) report.migrated += 1;
    const target = try std.fs.path.join(allocator, &.{ repo, install_layout.default_install_name });
    defer allocator.free(target);
    try moveSibling(allocator, io, repo, target, download.managed_download_staging_suffix);
    try publication.finish();
}

fn hasManagedMarkers(io: std.Io, path: []const u8) bool {
    var dir = std.Io.Dir.cwd().openDir(io, path, .{}) catch return false;
    defer dir.close(io);
    for ([_][]const u8{ managed_receipt.complete_filename, managed_receipt.plan_filename, managed_receipt.in_progress_filename }) |marker| {
        dir.access(io, marker, .{}) catch continue;
        return true;
    }
    return false;
}

fn sameVariant(allocator: std.mem.Allocator, io: std.Io, install: []const u8, owner: []const u8, name: []const u8, variant: []const u8) bool {
    var receipt = (managed_receipt.loadValidated(allocator, io, install) catch return false) orelse return false;
    defer receipt.deinit();
    const source = receipt.parsed.value.source orelse return false;
    return std.mem.eql(u8, source.owner, owner) and std.mem.eql(u8, source.name, name) and std.mem.eql(u8, source.variant, variant);
}

/// Move one legacy `<owner>/<name>--antfly-<hash>` installation into the
/// container. Its receipt names the variant; without a valid receipt the
/// directory is left where it is (still resolvable through legacy paths).
fn migrateVariantLeaf(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, owner: []const u8, name: []const u8, legacy: []const u8, report: *MigrationReport) !void {
    const cwd = std.Io.Dir.cwd();
    const variant = blk: {
        var receipt = (managed_receipt.loadValidated(allocator, io, legacy) catch return) orelse return;
        defer receipt.deinit();
        const source = receipt.parsed.value.source orelse return;
        if (!std.mem.eql(u8, source.owner, owner) or !std.mem.eql(u8, source.name, name)) return;
        break :blk try allocator.dupe(u8, source.variant);
    };
    defer allocator.free(variant);

    const repo = try install_layout.repoDirAlloc(allocator, models_dir, owner, name);
    defer allocator.free(repo);
    // A hand-placed flat model at <owner>/<name> cannot become a container.
    if (install_layout.hasFlatContent(io, repo)) return;
    try cwd.createDirPath(io, repo);

    var target = try install_layout.installDirAlloc(allocator, models_dir, owner, name, variant);
    defer allocator.free(target);
    if (cwd.access(io, target, .{})) |_| {
        if (sameVariant(allocator, io, target, owner, name, variant)) {
            // The container already holds this variant: the legacy copy is redundant.
            var removed = try remove(allocator, io, models_dir, legacy);
            removed.deinit(allocator);
            report.duplicates_removed += 1;
            return;
        }
        allocator.free(target);
        target = try install_layout.alternateInstallDirAlloc(allocator, models_dir, owner, name, variant);
        if (cwd.access(io, target, .{})) |_| return else |_| {}
    } else |_| {}

    // Same lock order as pull: installation locks, then catalog publication.
    const legacy_lock_path = try download.managedModelLockPathAlloc(allocator, legacy);
    defer allocator.free(legacy_lock_path);
    var legacy_lock = try cwd.createFile(io, legacy_lock_path, .{ .truncate = false, .lock = .exclusive });
    defer legacy_lock.close(io);
    const target_lock_path = try download.managedModelLockPathAlloc(allocator, target);
    defer allocator.free(target_lock_path);
    var target_lock = try cwd.createFile(io, target_lock_path, .{ .truncate = false, .lock = .exclusive });
    defer target_lock.close(io);

    // Settle the legacy installation's own interrupted publication first.
    {
        var legacy_publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, legacy));
        defer legacy_publication.deinit();
        try legacy_publication.recoverDestination();
        try legacy_publication.finish();
    }
    cwd.access(io, legacy, .{}) catch return;

    var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, target));
    defer publication.deinit();
    // Exclusive leases on both parents: readers of the legacy path (<owner>)
    // and of the container (<owner>/<name>) wait for the move.
    try publication.start();
    var legacy_lease = try publication_lease.Lease.exclusive(allocator, io, legacy);
    defer legacy_lease.deinit(io);
    try renameDurably(io, legacy, target);
    try moveSibling(allocator, io, legacy, target, download.managed_download_staging_suffix);
    try publication.finish();
    report.migrated += 1;
}

/// Move every legacy installation of `owner/name` into its repository
/// container. Idempotent and crash-safe; pulls call it before installing.
pub fn migrateLegacy(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, owner: []const u8, name: []const u8) !MigrationReport {
    var report: MigrationReport = .{};
    const repo = try install_layout.repoDirAlloc(allocator, models_dir, owner, name);
    defer allocator.free(repo);
    try migrateFlat(allocator, io, models_dir, repo, &report);

    const owner_dir = std.fs.path.dirname(repo).?;
    var leaves = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (leaves.items) |leaf| allocator.free(leaf);
        leaves.deinit(allocator);
    }
    {
        var dir = std.Io.Dir.cwd().openDir(io, owner_dir, .{ .iterate = true }) catch return report;
        defer dir.close(io);
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            if (entry.kind != .directory or !install_layout.isLegacyVariantLeaf(name, entry.name)) continue;
            try leaves.append(allocator, try std.fs.path.join(allocator, &.{ owner_dir, entry.name }));
        }
    }
    for (leaves.items) |legacy| try migrateVariantLeaf(allocator, io, models_dir, owner, name, legacy, &report);
    return report;
}

pub const PruneReport = struct {
    blobs: blob_store.PruneStats = .{},
    staging_removed: u64 = 0,
    staging_bytes: u64 = 0,
    tombstones_removed: u64 = 0,
    tombstone_bytes: u64 = 0,
    /// Staging trees skipped because a pull currently holds their lock.
    staging_in_use: u64 = 0,
    /// Legacy flat installations whose interrupted conversion was finished.
    conversions_finished: u64 = 0,

    pub fn reclaimableBytes(self: PruneReport) u64 {
        return self.blobs.bytes_removed + self.staging_bytes + self.tombstone_bytes;
    }
};

const max_install_depth = 3;

/// Collect the SHA-256 digests every published receipt names, walking
/// `<models>/<owner>/<name>` and legacy `<models>/<task>/<owner>/<name>`.
fn collectReferenced(
    allocator: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    depth: usize,
    digests: *std.StringHashMapUnmanaged(void),
    arena: std.mem.Allocator,
) !void {
    if (depth > 0) {
        if (managed_receipt.loadValidated(allocator, io, path) catch null) |receipt_value| {
            var receipt = receipt_value;
            defer receipt.deinit();
            for (receipt.artifacts) |artifact| {
                const digest = artifact.sha256 orelse continue;
                if (!blob_store.isDigest(digest)) continue;
                try digests.put(arena, try arena.dupe(u8, digest), {});
            }
            return;
        }
    }
    if (depth >= max_install_depth) return;
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return;
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind != .directory or entry.name[0] == '.') continue;
        const child = try std.fs.path.join(allocator, &.{ path, entry.name });
        defer allocator.free(child);
        try collectReferenced(allocator, io, child, depth + 1, digests, arena);
    }
}

/// Remove abandoned staging trees and removal tombstones beside installations.
fn pruneSiblings(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, path: []const u8, depth: usize, dry_run: bool, report: *PruneReport) !void {
    if (depth >= max_install_depth) return;
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return;
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind != .directory) continue;
        const child = try std.fs.path.join(allocator, &.{ path, entry.name });
        defer allocator.free(child);
        if (entry.name[0] != '.') {
            try pruneSiblings(allocator, io, models_dir, child, depth + 1, dry_run, report);
            continue;
        }
        if (std.mem.endsWith(u8, entry.name, migrating_suffix)) {
            // `.<name>.antfly-migrating`: finish moving it into <name>/default.
            report.conversions_finished += 1;
            if (!dry_run) {
                const repo = try std.fs.path.join(allocator, &.{ path, entry.name[1 .. entry.name.len - migrating_suffix.len] });
                defer allocator.free(repo);
                var ignored: MigrationReport = .{};
                try migrateFlat(allocator, io, models_dir, repo, &ignored);
            }
            continue;
        }
        if (std.mem.indexOf(u8, entry.name, download.managed_removed_marker) != null) {
            report.tombstones_removed += 1;
            report.tombstone_bytes += treeBytes(io, child);
            if (!dry_run) try download.removeTreeIfExists(std.Io.Dir.cwd(), io, child);
            continue;
        }
        if (!std.mem.endsWith(u8, entry.name, download.managed_download_staging_suffix)) continue;
        // `.<leaf>.antfly-download-staging` pairs with `.<leaf>.antfly-download.lock`.
        const leaf = entry.name[1 .. entry.name.len - download.managed_download_staging_suffix.len];
        const lock_name = try std.fmt.allocPrint(allocator, ".{s}{s}", .{ leaf, download.managed_download_lock_filename });
        defer allocator.free(lock_name);
        const lock_path = try std.fs.path.join(allocator, &.{ path, lock_name });
        defer allocator.free(lock_path);
        // A pull holds its lock for the whole download; never touch its staging.
        var lock = std.Io.Dir.cwd().createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
            error.WouldBlock => {
                report.staging_in_use += 1;
                continue;
            },
            else => return err,
        };
        defer lock.close(io);
        report.staging_removed += 1;
        report.staging_bytes += treeBytes(io, child);
        if (!dry_run) try download.removeTreeIfExists(std.Io.Dir.cwd(), io, child);
    }
}

/// Garbage-collect the models directory. Abandoned staging trees discard the
/// resume state of failed pulls; a later pull downloads those files again.
pub fn prune(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, dry_run: bool) !PruneReport {
    var report: PruneReport = .{};
    try pruneSiblings(allocator, io, models_dir, models_dir, 0, dry_run, &report);

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    var digests: std.StringHashMapUnmanaged(void) = .empty;
    try collectReferenced(allocator, io, models_dir, 0, &digests, arena_state.allocator());
    report.blobs = try blob_store.prune(allocator, io, models_dir, &digests, dry_run);
    return report;
}

fn testModelsDir(allocator: std.mem.Allocator, tmp: *std.testing.TmpDir) ![]u8 {
    return std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models" });
}

fn sha256Hex(bytes: []const u8) [64]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

fn writeInstall(io: std.Io, dir: std.Io.Dir, sub_path: []const u8, variant: []const u8, payload: []const u8) !void {
    try dir.createDirPath(io, sub_path);
    var buf: [256]u8 = undefined;
    const model_path = try std.fmt.bufPrint(&buf, "{s}/model.gguf", .{sub_path});
    try dir.writeFile(io, .{ .sub_path = model_path, .data = payload });
    const digest = sha256Hex(payload);
    var receipt_buf: [1024]u8 = undefined;
    const receipt = try std.fmt.bufPrint(&receipt_buf,
        \\{{"version":2,"source":{{"owner":"acme","name":"model","variant":"{s}"}},"artifacts":[{{"path":"model.gguf","size":{d},"sha256":"{s}"}}]}}
    , .{ variant, payload.len, digest });
    var receipt_path_buf: [256]u8 = undefined;
    const receipt_path = try std.fmt.bufPrint(&receipt_path_buf, "{s}/{s}", .{ sub_path, managed_receipt.complete_filename });
    try dir.writeFile(io, .{ .sub_path = receipt_path, .data = receipt });
}

test "model store remove deletes exactly one installation and publishes a stable catalog" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);

    const variant_dir = "models/acme/model--antfly-0123456789abcdef";
    try writeInstall(io, tmp.dir, "models/acme/model", "auto", "auto weights");
    try writeInstall(io, tmp.dir, variant_dir, "gguf", "gguf weights");
    const install = try std.fs.path.join(a, &.{ models, "acme/model" });
    defer a.free(install);
    // Leftover resume and recovery state for the removed installation.
    try tmp.dir.createDirPath(io, "models/acme/.model.antfly-download-staging");

    var removed = try remove(a, io, models, install);
    defer removed.deinit(a);
    // Size covers the payload plus its receipt.
    try std.testing.expect(removed.bytes > "auto weights".len);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/model", .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.model.antfly-download-staging", .{}));
    // The explicit variant is a separate installation and is untouched.
    try tmp.dir.access(io, variant_dir, .{});
    try std.testing.expectEqual(@TypeOf((try catalog_publication.read(a, io, models)).kind).publication, (try catalog_publication.read(a, io, models)).kind);
    // No hidden tombstone survives a completed removal.
    var owner = try tmp.dir.openDir(io, "models/acme", .{ .iterate = true });
    defer owner.close(io);
    var it = owner.iterate();
    while (try it.next(io)) |entry| try std.testing.expect(std.mem.indexOf(u8, entry.name, download.managed_removed_marker) == null);

    try std.testing.expectError(error.ModelNotInstalled, remove(a, io, models, install));
    try std.testing.expectError(error.ModelArtifactOutsideRoot, remove(a, io, models, "elsewhere/model"));
}

test "model store prune collects tombstones, idle staging, and unreferenced blobs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);

    try writeInstall(io, tmp.dir, "models/acme/model", "auto", "live weights");
    try tmp.dir.createDirPath(io, "models/acme/.gone.antfly-download-staging/onnx");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/.gone.antfly-download-staging/onnx/model.onnx.part", .data = "partial" });
    try tmp.dir.createDirPath(io, "models/acme/.old.antfly-removed-0011223344556677");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/.old.antfly-removed-0011223344556677/model.gguf", .data = "removed" });

    // One referenced blob, one orphan.
    const store = try blob_store.storeDirAlloc(a, models);
    defer a.free(store);
    for ([_][]const u8{ "live weights", "orphan weights" }) |payload| {
        const digest = sha256Hex(payload);
        const blob = try blob_store.blobPathAlloc(a, store, &digest);
        defer a.free(blob);
        try std.Io.Dir.cwd().createDirPath(io, std.fs.path.dirname(blob).?);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = blob, .data = payload });
    }

    const dry = try prune(a, io, models, true);
    try std.testing.expectEqual(@as(u64, 1), dry.staging_removed);
    try std.testing.expectEqual(@as(u64, 1), dry.tombstones_removed);
    try std.testing.expectEqual(@as(u64, 1), dry.blobs.blobs_removed);
    try tmp.dir.access(io, "models/acme/.gone.antfly-download-staging", .{});

    const done = try prune(a, io, models, false);
    try std.testing.expectEqual(@as(u64, "partial".len + "removed".len + "orphan weights".len), done.reclaimableBytes());
    try std.testing.expectEqual(@as(u64, 1), done.blobs.blobs_kept);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.gone.antfly-download-staging", .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.old.antfly-removed-0011223344556677", .{}));
    try tmp.dir.access(io, "models/acme/model/model.gguf", .{});
}

test "model store prune never touches staging owned by a running pull" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    try tmp.dir.createDirPath(io, "models/acme/.busy.antfly-download-staging");
    var held = try tmp.dir.createFile(io, "models/acme/.busy.antfly-download.lock", .{ .truncate = false, .lock = .exclusive });
    defer held.close(io);

    const report = try prune(a, io, models, false);
    try std.testing.expectEqual(@as(u64, 1), report.staging_in_use);
    try std.testing.expectEqual(@as(u64, 0), report.staging_removed);
    try tmp.dir.access(io, "models/acme/.busy.antfly-download-staging", .{});
}

test "model store migrates legacy flat and variant installations into the repository container" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);

    const legacy_gguf = try install_layout.legacyInstallDirAlloc(a, "models", "acme", "model", "gguf");
    defer a.free(legacy_gguf);
    try writeInstall(io, tmp.dir, "models/acme/model", "auto", "auto weights");
    try writeInstall(io, tmp.dir, legacy_gguf, "gguf", "gguf weights");
    // Resume state of a failed legacy pull follows the installation.
    try tmp.dir.createDirPath(io, "models/acme/.model.antfly-download-staging");

    const report = try migrateLegacy(a, io, models, "acme", "model");
    try std.testing.expectEqual(@as(u32, 2), report.migrated);
    try tmp.dir.access(io, "models/acme/model/default/model.gguf", .{});
    try tmp.dir.access(io, "models/acme/model/default/" ++ managed_receipt.complete_filename, .{});
    try tmp.dir.access(io, "models/acme/model/gguf/model.gguf", .{});
    try tmp.dir.access(io, "models/acme/model/.default.antfly-download-staging", .{});
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, legacy_gguf, .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.model.antfly-download-staging", .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.model.antfly-migrating", .{}));
    const repo = try std.fs.path.join(a, &.{ models, "acme/model" });
    defer a.free(repo);
    try std.testing.expect(install_layout.isInstallContainer(io, repo));
    try std.testing.expectEqual(@TypeOf((try catalog_publication.read(a, io, models)).kind).publication, (try catalog_publication.read(a, io, models)).kind);

    // Idempotent.
    const again = try migrateLegacy(a, io, models, "acme", "model");
    try std.testing.expectEqual(@as(u32, 0), again.migrated);
}

test "model store migration drops a legacy copy of a variant the container already holds" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    const legacy_gguf = try install_layout.legacyInstallDirAlloc(a, "models", "acme", "model", "gguf");
    defer a.free(legacy_gguf);
    try writeInstall(io, tmp.dir, "models/acme/model/gguf", "gguf", "current");
    try writeInstall(io, tmp.dir, legacy_gguf, "gguf", "stale");

    const report = try migrateLegacy(a, io, models, "acme", "model");
    try std.testing.expectEqual(@as(u32, 1), report.duplicates_removed);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, legacy_gguf, .{}));
    const kept = try tmp.dir.readFileAlloc(io, "models/acme/model/gguf/model.gguf", a, .limited(64));
    defer a.free(kept);
    try std.testing.expectEqualStrings("current", kept);
}

test "model store leaves hand-placed flat models in place and finishes interrupted conversions" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);

    // Hand-placed: no publication markers.
    try tmp.dir.createDirPath(io, "models/acme/manual");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/manual/config.json", .data = "{}" });
    const manual = try migrateLegacy(a, io, models, "acme", "manual");
    try std.testing.expectEqual(@as(u32, 0), manual.migrated);
    try tmp.dir.access(io, "models/acme/manual/config.json", .{});

    // A conversion interrupted after its first rename.
    try writeInstall(io, tmp.dir, "models/acme/.half.antfly-migrating", "auto", "half weights");
    const dry = try prune(a, io, models, true);
    try std.testing.expectEqual(@as(u64, 1), dry.conversions_finished);
    _ = try prune(a, io, models, false);
    try tmp.dir.access(io, "models/acme/half/default/model.gguf", .{});
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.half.antfly-migrating", .{}));
}
