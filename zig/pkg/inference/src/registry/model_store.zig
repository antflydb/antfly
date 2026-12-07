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
const ModelRef = install_layout.ModelRef;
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
pub fn remove(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, install_dir: []const u8, ref: ModelRef) !RemoveResult {
    const root = std.mem.trimEnd(u8, models_dir, "/");
    if (!std.mem.startsWith(u8, install_dir, root) or install_dir.len <= root.len + 1 or install_dir[root.len] != '/')
        return error.ModelArtifactOutsideRoot;
    const destination = try allocator.dupe(u8, install_dir);
    errdefer allocator.free(destination);
    const cwd = std.Io.Dir.cwd();
    if (!try download.pathExists(cwd, io, destination)) {
        const backup = try download.managedSiblingPath(allocator, destination, download.managed_download_backup_suffix);
        defer allocator.free(backup);
        if (!try download.pathExists(cwd, io, backup)) {
            const lock_path = try download.managedModelLockPathAlloc(allocator, destination);
            defer allocator.free(lock_path);
            if (!try download.pathExists(cwd, io, lock_path)) return error.ModelNotInstalled;
        }
    }
    try publication_lease.Lease.assertMutable(allocator, io, models_dir);
    const canonical_root = try cwd.realPathFileAlloc(io, models_dir, allocator);
    defer allocator.free(canonical_root);
    try checkDirectoryWithinRoot(allocator, io, canonical_root, std.fs.path.dirname(destination).?);

    // Same lock order as a pull: installation lock, then catalog publication.
    const lock_path = try download.managedModelLockPathAlloc(allocator, destination);
    defer allocator.free(lock_path);
    var lock = try cwd.createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive });
    defer lock.close(io);

    return removeLocked(allocator, io, models_dir, destination, ref);
}

/// The caller owns the destination's download lock and transfers its path on success.
fn removeLocked(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, destination: []u8, ref: ModelRef) !RemoveResult {
    const cwd = std.Io.Dir.cwd();
    const parent = std.fs.path.dirname(destination) orelse models_dir;
    const nonce = try nonceAlloc(allocator, io);
    defer allocator.free(nonce);
    const tombstone_suffix = try std.fmt.allocPrint(allocator, "{s}{s}", .{ download.managed_removed_marker, nonce });
    defer allocator.free(tombstone_suffix);
    const tombstone = try download.managedSiblingPath(allocator, destination, tombstone_suffix);
    defer allocator.free(tombstone);
    {
        var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, destination));
        defer publication.deinit();
        try publication.recoverDestination();
        var receipt = (try managed_receipt.loadValidated(allocator, io, destination)) orelse {
            try publication.finish();
            return error.ModelNotInstalled;
        };
        defer receipt.deinit();
        if (!install_layout.matchesRef(&receipt, ref)) {
            try publication.finish();
            return error.ModelNotInstalled;
        }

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
        try std.Io.Dir.rename(cwd, destination, cwd, tombstone, io);
        try download.syncManagedDirectory(io, parent);
        try publication.finish();
    }
    const bytes = treeBytes(io, tombstone);
    // Outside the namespace mutation: deleting a hidden tombstone needs no
    // locks, and prune finishes the job if this is interrupted.
    download.removeTreeIfExists(cwd, io, tombstone) catch {};
    return .{ .path = destination, .bytes = bytes };
}

/// Check all physical locations, including a backup-only interrupted publication.
/// Each candidate is authenticated under its download and catalog locks.
pub fn removeRef(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, ref: ModelRef) !RemoveResult {
    for ([_]install_layout.Location{ .primary, .alternate, .legacy }) |location| {
        const path = try location.path(allocator, models_dir, ref);
        defer allocator.free(path);
        return remove(allocator, io, models_dir, path, ref) catch |err| switch (err) {
            error.ModelNotInstalled, error.NotDir => continue,
            else => return err,
        };
    }
    return error.ModelNotInstalled;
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
    return std.mem.trimStart(u8, path[std.mem.trimEnd(u8, models_dir, "/").len..], "/");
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
    if (!try download.pathExists(std.Io.Dir.cwd(), io, from)) return;
    if (!try download.pathExists(std.Io.Dir.cwd(), io, to)) {
        try renameDurably(io, from, to);
        return;
    }
    try download.removeTreeIfExists(std.Io.Dir.cwd(), io, from);
}

/// Second half of a flat conversion: `<owner>/.<name>.antfly-migrating` ->
/// `<owner>/<name>/default`. Called both by a conversion and to finish one a
/// crash interrupted. The caller holds the catalog publication and the
/// exclusive lease on `<owner>`.
fn completeFlatConversion(allocator: std.mem.Allocator, io: std.Io, repo: []const u8, migrating: []const u8) !bool {
    const cwd = std.Io.Dir.cwd();
    if (!try download.pathExists(cwd, io, migrating)) return false;
    try cwd.createDirPath(io, repo);
    const target = try std.fs.path.join(allocator, &.{ repo, install_layout.default_install_name });
    defer allocator.free(target);
    if (!try download.pathExists(cwd, io, target)) {
        try renameDurably(io, migrating, target);
        return true;
    }
    var receipt = (try managed_receipt.loadValidated(allocator, io, target)) orelse return error.ManagedModelIdentityMismatch;
    defer receipt.deinit();
    if (!install_layout.matchesRef(&receipt, .{ .owner = std.fs.path.basename(std.fs.path.dirname(repo).?), .name = std.fs.path.basename(repo), .variant = "auto" })) return error.ManagedModelIdentityMismatch;
    // A default installation was published meanwhile; the moved legacy copy
    // is superseded and only awaits deletion.
    const tombstone_suffix = try std.fmt.allocPrint(allocator, "{s}migrated", .{download.managed_removed_marker});
    defer allocator.free(tombstone_suffix);
    const tombstone = try download.managedSiblingPath(allocator, repo, tombstone_suffix);
    defer allocator.free(tombstone);
    try renameDurably(io, migrating, tombstone);
    return false;
}

fn lockRepository(allocator: std.mem.Allocator, io: std.Io, repo: []const u8) !std.Io.File {
    const lock_path = try download.managedModelLockPathAlloc(allocator, repo);
    defer allocator.free(lock_path);
    return std.Io.Dir.cwd().createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive });
}

/// The repository's legacy download lock protects the choice between a flat
/// install and a container across both halves of migration.
fn migrateFlatLocked(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, repo: []const u8, report: *MigrationReport) !void {
    const cwd = std.Io.Dir.cwd();
    const migrating = try download.managedSiblingPath(allocator, repo, migrating_suffix);
    defer allocator.free(migrating);
    if (cwd.statFile(io, repo, .{ .follow_symlinks = false })) |stat| {
        if (stat.kind == .sym_link) return;
    } else |err| if (err != error.FileNotFound) return err;
    const backup = try download.managedSiblingPath(allocator, repo, download.managed_download_backup_suffix);
    defer allocator.free(backup);
    // Hand-placed models (no publication markers) keep the legacy location:
    // moving them would hide them from unqualified lookup.
    if (!try download.pathExists(cwd, io, migrating) and !try download.pathExists(cwd, io, backup) and !hasManagedMarkers(io, repo)) return;

    var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, repo));
    defer publication.deinit();
    const interrupted = try download.pathExists(cwd, io, migrating);
    if (!interrupted) {
        // Settle an interrupted legacy publication before moving it.
        try publication.recoverDestination();
        if (!(install_layout.hasFlatContent(io, repo) and hasManagedMarkers(io, repo))) return publication.finish();
    }
    // The spelling of a legacy hashed leaf is also a syntactically valid
    // repository name. Its receipt owns it even if that spelling is pulled.
    const original = if (interrupted) migrating else repo;
    if (managed_receipt.loadValidated(allocator, io, original) catch |err| switch (err) {
        error.InvalidManagedDownload, error.IncompleteManagedDownload => null,
        else => return err,
    }) |value| {
        var receipt = value;
        defer receipt.deinit();
        if (receipt.parsed.value.source) |source| {
            if (!std.mem.eql(u8, source.owner, std.fs.path.basename(std.fs.path.dirname(repo).?)) or
                !std.mem.eql(u8, source.name, std.fs.path.basename(repo)) or
                !std.mem.eql(u8, source.variant, "auto")) return error.ManagedModelIdentityMismatch;
        }
    }
    // Exclusive lease on <owner>: no reader may resolve the legacy path while
    // it moves. The journal keeps the catalog marked as changing meanwhile.
    try publication.start();
    if (!interrupted) try renameDurably(io, repo, migrating);
    try cwd.createDirPath(io, repo);
    const target = try std.fs.path.join(allocator, &.{ repo, install_layout.default_install_name });
    defer allocator.free(target);
    try moveSibling(allocator, io, repo, target, download.managed_download_staging_suffix);
    if (try completeFlatConversion(allocator, io, repo, migrating)) report.migrated += 1;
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

/// Move one legacy `<owner>/<name>--antfly-<hash>` installation into the
/// container. Its receipt names the variant; without a valid receipt the
/// directory is left where it is (still resolvable through legacy paths).
fn migrateVariantLeaf(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, owner: []const u8, name: []const u8, legacy: []const u8, report: *MigrationReport) !void {
    const cwd = std.Io.Dir.cwd();
    const legacy_lock_path = try download.managedModelLockPathAlloc(allocator, legacy);
    defer allocator.free(legacy_lock_path);
    var legacy_lock = try cwd.createFile(io, legacy_lock_path, .{ .truncate = false, .lock = .exclusive });
    defer legacy_lock.close(io);
    {
        var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, legacy));
        defer publication.deinit();
        try publication.recoverDestination();
        try publication.finish();
    }
    var receipt = (managed_receipt.loadValidated(allocator, io, legacy) catch |err| switch (err) {
        error.InvalidManagedDownload, error.IncompleteManagedDownload, error.ModelArtifactOutsideRoot, error.InvalidModelArtifactPath => return,
        else => return err,
    }) orelse return;
    defer receipt.deinit();
    const source = receipt.parsed.value.source orelse return;
    if (!std.mem.eql(u8, source.owner, owner) or !std.mem.eql(u8, source.name, name)) return;
    const ref = ModelRef{ .owner = owner, .name = name, .variant = source.variant };
    if (!install_layout.modelVariantIsSafe(ref.variant)) return;
    const expected_legacy = try install_layout.legacyModelInstallDirAlloc(allocator, models_dir, ref);
    defer allocator.free(expected_legacy);
    if (!std.mem.eql(u8, legacy, expected_legacy)) return;
    const repo = try install_layout.repoDirAlloc(allocator, models_dir, owner, name);
    defer allocator.free(repo);
    if (install_layout.hasFlatContent(io, repo)) return;
    try cwd.createDirPath(io, repo);
    var locked = try install_layout.lockPullDestination(allocator, io, models_dir, ref);
    defer locked.deinit(allocator, io);
    const target = locked.path;
    {
        var recovery = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, target));
        defer recovery.deinit();
        try recovery.recoverDestination();
        try recovery.finish();
    }
    if (try download.pathExists(cwd, io, target)) {
        var installed = (try managed_receipt.loadValidated(allocator, io, target)) orelse return;
        defer installed.deinit();
        if (!install_layout.matchesRef(&installed, ref)) return;
        const owned = try allocator.dupe(u8, legacy);
        errdefer allocator.free(owned);
        var removed = try removeLocked(allocator, io, models_dir, owned, ref);
        removed.deinit(allocator);
        report.duplicates_removed += 1;
        return;
    }

    var publication = try catalog_publication.Publication.prepare(allocator, io, models_dir, relativeTo(models_dir, target));
    defer publication.deinit();
    // Exclusive leases on both parents: readers of the legacy path (<owner>)
    // and of the container (<owner>/<name>) wait for the move.
    try publication.start();
    var legacy_lease = try publication_lease.Lease.exclusive(allocator, io, legacy);
    defer legacy_lease.deinit(io);
    try moveSibling(allocator, io, legacy, target, download.managed_download_staging_suffix);
    try renameDurably(io, legacy, target);
    try publication.finish();
    report.migrated += 1;
}

fn checkDirectoryWithinRoot(allocator: std.mem.Allocator, io: std.Io, root: []const u8, candidate: []const u8) !void {
    const path = std.Io.Dir.cwd().realPathFileAlloc(io, candidate, allocator) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer allocator.free(path);
    if (!managed_receipt.pathIsWithinRoot(root, path)) return error.ModelArtifactOutsideRoot;
}

/// Move every legacy installation of `owner/name` into its repository
/// container. Idempotent and crash-safe; pulls call it before installing.
pub fn migrateLegacy(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, owner: []const u8, name: []const u8) !MigrationReport {
    try publication_lease.Lease.assertMutable(allocator, io, models_dir);
    var report: MigrationReport = .{};
    const repo = try install_layout.repoDirAlloc(allocator, models_dir, owner, name);
    defer allocator.free(repo);
    const owner_dir = std.fs.path.dirname(repo).?;
    try std.Io.Dir.cwd().createDirPath(io, models_dir);
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, models_dir, allocator);
    defer allocator.free(root);
    try checkDirectoryWithinRoot(allocator, io, root, owner_dir);
    try checkDirectoryWithinRoot(allocator, io, root, repo);
    try std.Io.Dir.cwd().createDirPath(io, owner_dir);
    var lock = try lockRepository(allocator, io, repo);
    defer lock.close(io);
    try migrateFlatLocked(allocator, io, models_dir, repo, &report);

    var leaves = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (leaves.items) |leaf| allocator.free(leaf);
        leaves.deinit(allocator);
    }
    {
        var dir = try std.Io.Dir.cwd().openDir(io, owner_dir, .{ .iterate = true });
        defer dir.close(io);
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            if (entry.kind != .directory or !install_layout.isLegacyVariantLeaf(name, entry.name)) continue;
            const leaf = try std.fs.path.join(allocator, &.{ owner_dir, entry.name });
            errdefer allocator.free(leaf);
            try leaves.append(allocator, leaf);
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
        if (managed_receipt.loadValidated(allocator, io, path) catch |err| switch (err) {
            error.InvalidManagedDownload, error.IncompleteManagedDownload, error.InvalidModelArtifactPath, error.ModelArtifactOutsideRoot, error.FileNotFound, error.NotDir, error.IsDir, error.SymLinkLoop, error.StreamTooLong => null,
            else => return err,
        }) |receipt_value| {
            var receipt = receipt_value;
            defer receipt.deinit();
            for (receipt.artifacts) |artifact| {
                const digest = artifact.sha256 orelse continue;
                if (!blob_store.isDigest(digest)) continue;
                if (!digests.contains(digest)) try digests.put(arena, try arena.dupe(u8, digest), {});
            }
            return;
        }
    }
    if (depth >= max_install_depth or (depth >= 2 and install_layout.hasFlatContent(io, path))) return;
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind != .directory) continue;
        const pending = entry.name[0] == '.';
        if (pending) {
            // A preview leaves interrupted migrations in place. Their receipt
            // will be published unless a newer default already occupies the target.
            const repo = migratingRepoName(entry.name, depth) orelse continue;
            const target = try std.fs.path.join(allocator, &.{ path, repo, install_layout.default_install_name });
            defer allocator.free(target);
            if (try download.pathExists(std.Io.Dir.cwd(), io, target)) continue;
        }
        const child = try std.fs.path.join(allocator, &.{ path, entry.name });
        defer allocator.free(child);
        if (pending and !hasManagedMarkers(io, child)) continue;
        try collectReferenced(allocator, io, child, depth + 1, digests, arena);
    }
}

fn migratingRepoName(name: []const u8, depth: usize) ?[]const u8 {
    if (depth != 1 or name.len <= migrating_suffix.len + 1 or name[0] != '.' or !std.mem.endsWith(u8, name, migrating_suffix)) return null;
    const repo = name[1 .. name.len - migrating_suffix.len];
    return if (install_layout.hubRepoComponentIsSafe(repo)) repo else null;
}

fn isRemovalTombstone(name: []const u8) bool {
    const marker = std.mem.lastIndexOf(u8, name, download.managed_removed_marker) orelse return false;
    if (marker <= 1) return false;
    const nonce = name[marker + download.managed_removed_marker.len ..];
    if (std.mem.eql(u8, nonce, "migrated")) return true;
    if (nonce.len != 16) return false;
    for (nonce) |byte| if (!std.ascii.isHex(byte)) return false;
    return true;
}

/// Remove abandoned staging trees and removal tombstones beside installations.
fn pruneSiblings(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, path: []const u8, depth: usize, dry_run: bool, report: *PruneReport) !void {
    if (depth >= max_install_depth or (depth >= 2 and install_layout.hasFlatContent(io, path))) return;
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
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
        if (migratingRepoName(entry.name, depth)) |name| {
            if (!hasManagedMarkers(io, child)) continue;
            // `.<name>.antfly-migrating`: finish moving it into <name>/default.
            report.conversions_finished += 1;
            if (!dry_run) {
                const repo = try std.fs.path.join(allocator, &.{ path, name });
                defer allocator.free(repo);
                var ignored: MigrationReport = .{};
                var lock = try lockRepository(allocator, io, repo);
                defer lock.close(io);
                try migrateFlatLocked(allocator, io, models_dir, repo, &ignored);
            }
            continue;
        }
        if (isRemovalTombstone(entry.name)) {
            report.tombstones_removed += 1;
            report.tombstone_bytes += treeBytes(io, child);
            if (!dry_run) try download.removeTreeIfExists(std.Io.Dir.cwd(), io, child);
            continue;
        }
        if (entry.name.len <= download.managed_download_staging_suffix.len + 1 or !std.mem.endsWith(u8, entry.name, download.managed_download_staging_suffix)) continue;
        // `.<leaf>.antfly-download-staging` pairs with `.<leaf>.antfly-download.lock`.
        const leaf = entry.name[1 .. entry.name.len - download.managed_download_staging_suffix.len];
        const lock_name = try std.fmt.allocPrint(allocator, ".{s}{s}", .{ leaf, download.managed_download_lock_filename });
        defer allocator.free(lock_name);
        const lock_path = try std.fs.path.join(allocator, &.{ path, lock_name });
        defer allocator.free(lock_path);
        // A pull holds its lock for the whole download; never touch its staging.
        const lock: ?std.Io.File = (if (dry_run)
            std.Io.Dir.cwd().openFile(io, lock_path, .{ .lock = .exclusive, .lock_nonblocking = true })
        else
            std.Io.Dir.cwd().createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true })) catch |err| switch (err) {
            error.FileNotFound => if (dry_run) null else return err,
            error.WouldBlock => {
                report.staging_in_use += 1;
                continue;
            },
            else => return err,
        };
        defer if (lock) |held| held.close(io);
        report.staging_removed += 1;
        report.staging_bytes += treeBytes(io, child);
        if (!dry_run) try download.removeTreeIfExists(std.Io.Dir.cwd(), io, child);
    }
}

/// Garbage-collect the models directory. Abandoned staging trees discard the
/// resume state of failed pulls; a later pull downloads those files again.
pub fn prune(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, dry_run: bool) !PruneReport {
    if (!dry_run) try publication_lease.Lease.assertMutable(allocator, io, models_dir);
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

test "bare model resolution requires a default receipt for that repository" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try testModelsDir(a, &tmp);
    defer a.free(root);
    const leaf = "models/acme/model/default";
    try writeInstall(io, tmp.dir, leaf, "gguf", "other variant");
    try std.testing.expect(try install_layout.managedDefaultDirAlloc(a, io, root, "acme/model") == null);
    try writeInstall(io, tmp.dir, leaf, "auto", "default weights");
    const resolved = (try install_layout.managedDefaultDirAlloc(a, io, root, "acme/model")).?;
    defer a.free(resolved);
    try std.testing.expect(std.mem.endsWith(u8, resolved, "acme/model/default"));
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

    const ref = try ModelRef.parse("acme/model");
    try std.testing.expectError(error.ModelNotInstalled, remove(a, io, models, install, try ModelRef.parse("acme/model:onnx")));
    var removed = try remove(a, io, models, install, ref);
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

    try std.testing.expectError(error.ModelNotInstalled, remove(a, io, models, install, ref));
    try std.testing.expectError(error.ModelArtifactOutsideRoot, remove(a, io, models, "elsewhere/model", ref));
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
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.gone.antfly-download.lock", .{}));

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
    try tmp.dir.createDirPath(io, "models/acme/.busy.antfly-removed-variant.antfly-download-staging");
    var held = try tmp.dir.createFile(io, "models/acme/.busy.antfly-removed-variant.antfly-download.lock", .{ .truncate = false, .lock = .exclusive });
    defer held.close(io);

    const report = try prune(a, io, models, false);
    try std.testing.expectEqual(@as(u64, 1), report.staging_in_use);
    try std.testing.expectEqual(@as(u64, 0), report.staging_removed);
    try tmp.dir.access(io, "models/acme/.busy.antfly-removed-variant.antfly-download-staging", .{});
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
    try writeInstall(io, tmp.dir, "models/acme/.model.antfly-migrating", "auto", "half weights");
    const store = try blob_store.storeDirAlloc(a, models);
    defer a.free(store);
    const blob = try blob_store.blobPathAlloc(a, store, &sha256Hex("half weights"));
    defer a.free(blob);
    try std.Io.Dir.cwd().createDirPath(io, std.fs.path.dirname(blob).?);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = blob, .data = "half weights" });
    const dry = try prune(a, io, models, true);
    try std.testing.expectEqual(@as(u64, 1), dry.conversions_finished);
    try std.testing.expectEqual(@as(u64, 1), dry.blobs.blobs_kept);
    const applied = try prune(a, io, models, false);
    try std.testing.expectEqual(dry.blobs, applied.blobs);
    try tmp.dir.access(io, "models/acme/model/default/model.gguf", .{});
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/.model.antfly-migrating", .{}));
}

test "model store refuses removal of hand-placed directories and immutable catalogs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    try tmp.dir.createDirPath(io, "models/acme/model");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/model/config.json", .data = "{}" });
    const path = try std.fs.path.join(a, &.{ models, "acme/model" });
    defer a.free(path);
    try std.testing.expectError(error.ModelNotInstalled, remove(a, io, models, path, try ModelRef.parse("acme/model")));
    try tmp.dir.access(io, "models/acme/model/config.json", .{});
    try tmp.dir.writeFile(io, .{ .sub_path = "models/COMPLETE", .data = "CATALOG.json SHA256SUMS" });
    try std.testing.expectError(error.ReadOnlyFileSystem, prune(a, io, models, false));
    try std.testing.expectError(error.ReadOnlyFileSystem, migrateLegacy(a, io, models, "acme", "model"));
}

test "model store recovers legacy backup before creating the container" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    try writeInstall(io, tmp.dir, "models/acme/.model.antfly-download-backup", "auto", "previous");
    const report = try migrateLegacy(a, io, models, "acme", "model");
    try std.testing.expectEqual(@as(u32, 1), report.migrated);
    try tmp.dir.access(io, "models/acme/model/default/model.gguf", .{});
}

test "model store migrates and removes a colon-qualified variant" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    const ref = try ModelRef.parse("acme/model:gguf:Q4");
    const legacy = try install_layout.legacyModelInstallDirAlloc(a, "models", ref);
    defer a.free(legacy);
    try writeInstall(io, tmp.dir, legacy, ref.variant, "payload");
    const report = try migrateLegacy(a, io, models, ref.owner, ref.name);
    try std.testing.expectEqual(@as(u32, 1), report.migrated);
    const path = try install_layout.modelInstallDirAlloc(a, models, ref);
    defer a.free(path);
    var removed = try remove(a, io, models, path, ref);
    defer removed.deinit(a);
}

test "remove by reference settles a backup-only publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    try writeInstall(io, tmp.dir, "models/acme/model/.default.antfly-download-backup", "auto", "prior");
    var removed = try removeRef(a, io, models, try ModelRef.parse("acme/model"));
    defer removed.deinit(a);
    try std.testing.expect(removed.bytes >= "prior".len);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "models/acme/model/default", .{}));
}

test "a repository name cannot take over another installation's legacy leaf" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try testModelsDir(a, &tmp);
    defer a.free(models);
    const ref = try ModelRef.parse("acme/model:gguf");
    const legacy = try install_layout.legacyModelInstallDirAlloc(a, "models", ref);
    defer a.free(legacy);
    try writeInstall(io, tmp.dir, legacy, "gguf", "existing");
    try std.testing.expectError(error.ManagedModelIdentityMismatch, migrateLegacy(a, io, models, "acme", std.fs.path.basename(legacy)));
    try tmp.dir.access(io, legacy, .{});
}
