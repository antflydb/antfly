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

//! Versioned, self-contained native DB snapshot generations.
//!
//! The table-level backup manifest treats each shard snapshot as one opaque
//! tree. This manifest lives inside that tree and binds the primary snapshot,
//! generated index files, projection checkpoints, and repair metadata into one
//! generation. Legacy snapshots have no manifest and intentionally retain the
//! deferred runtime-repair restore path.

const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const snapshot_files = @import("antfly_runtime_fs").snapshot_files;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const native_artifact_sink = @import("../native_artifact_sink.zig");
const lsm_backend = @import("../lsm_backend/mod.zig");
const NativeFileGeneration = lsm_backend.storage_io.NativeFileGeneration;
const wal_checkpoint = @import("../lsm_backend/wal_checkpoint.zig");
const directory_key = @import("../../common/directory_key.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Sha256 = std.crypto.hash.sha2.Sha256;

/// V6 adds explicit source-root provenance. Read the existing V5 and released
/// V3 inventories too, without inventing provenance for those images. V1/V2/V4
/// were development formats. V0.2.0 backups lack a manifest and use repair.
pub const format_version: u32 = 6;
const protected_format_version: u32 = 7;
pub const manifest_file_name = "native-generation.json";
const indexes_directory_name = "indexes";
const applied_checkpoint_file_name = "derived_apply.checkpoint";
const repair_checkpoint = @import("derived/index_repair_state.zig");
const repair_checkpoint_file_name = repair_checkpoint.file_name;
pub const primary_lsm_directory_name = "primary-lsm";
pub const max_manifest_bytes: usize = 16 * 1024 * 1024;
const max_artifacts: usize = 1_000_000;

pub const Projection = struct {
    name: []const u8,
    kind: []const u8,
    config_hash: u64,
    coverage_generation: u64,
    checkpoint_generation: u64,
    applied_sequence: u64,
    target_sequence: u64,
    artifact_format: []const u8,
    artifact_version: u32,
    /// Physical backend and codec are part of the native compatibility
    /// contract. Native is deliberately not source-portable; a mismatch is a
    /// per-projection repair condition, never permission to trust watermarks.
    backend_id: []const u8,
    codec_version: u32,
    artifact_state: ProjectionArtifactState,
    repair_reason: []const u8,
};

pub const ProjectionArtifactState = enum {
    complete,
    repair_required,
};

pub const writeHistoricalRestorePrimary = @import("managed_primary_transfer.zig").writeHistoricalRestore;
pub const writeUnpublishedManagedPrimary = @import("managed_primary_transfer.zig").writeUnpublished;
pub const enrollPinnedPrimary = @import("managed_primary_transfer.zig").enrollPinnedPrimary;
pub const StreamingEnrollment = @import("managed_primary_transfer.zig").StreamingEnrollment;
pub const PortablePrimary = @import("managed_primary_transfer.zig").PortablePrimary;
pub const republishManagedPrimary = @import("managed_primary_transfer.zig").republish;
pub const verifyManagedPrimaryCheckpoint = @import("managed_primary_transfer.zig").verifyCheckpoint;
pub const verifyManagedIndexCheckpoint = @import("managed_primary_transfer.zig").verifyIndexCheckpoint;

pub const Origin = @import("native_backup_origin.zig").Origin;
pub const InstalledOrigin = @import("native_backup_origin.zig").Installation;
pub const loadInstalledOrigin = @import("native_backup_origin.zig").loadInstallation;
pub const Primary = struct {
    /// The format/version pair is the restore compatibility contract.
    /// `source_backend` is diagnostic for logical images and must identify the
    /// owning physical codec for backend-native checkpoints.
    artifact_format: []const u8,
    artifact_version: u32,
    source_backend: []const u8,
    /// Present on new captures; released images without this evidence remain
    /// restorable but cannot authenticate physical schema-owner root adoption.
    origin: ?Origin = null,
    /// Protected cohort images require a decoder that carries the program
    /// commitment into restore staging. Older native readers reject v7.
    row_policy_digest: ?[32]u8 = null,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            if (!(comptime std.mem.eql(u8, field, "row_policy_digest")) or self.row_policy_digest != null) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

pub const ArtifactRole = enum {
    legacy,
    primary,
    projection,
    /// Table-wide exact-vector blocks are shared by every dense projection.
    /// They are an acceleration plane: loss or corruption never invalidates
    /// the independently complete posting generations or primary vectors.
    shared_acceleration,
    metadata,
};

pub const Artifact = struct {
    /// Stable path inside the portable snapshot generation.
    path: []const u8,
    /// Authenticated runtime-relative destination. Snapshot namespaces do not
    /// implicitly define the live database layout.
    install_path: []const u8 = "",
    size_bytes: u64,
    sha256: []const u8,
    role: ArtifactRole,
    projection_name: []const u8,
};

pub const Manifest = struct {
    format_version: u32,
    capture_target_sequence: u64,
    artifacts: []const Artifact,
    projections: []const Projection,
    primary: Primary,
};

pub const InvalidProjectionReason = enum {
    missing_artifact,
    integrity_mismatch,
    backend_mismatch,
    config_mismatch,
    coverage_mismatch,
    checkpoint_mismatch,
    capture_repair_required,
    unreadable,
};

pub const InvalidProjection = struct {
    name: []u8,
    reason: InvalidProjectionReason,
};

pub const LoadedManifest = struct {
    alloc: Allocator,
    parsed: std.json.Parsed(Manifest),
    invalid_projections: std.ArrayListUnmanaged(InvalidProjection) = .empty,
    shared_acceleration_invalid: bool = false,

    pub fn deinit(self: *LoadedManifest) void {
        for (self.invalid_projections.items) |invalid| self.alloc.free(invalid.name);
        self.invalid_projections.deinit(self.alloc);
        self.parsed.deinit();
        self.* = undefined;
    }

    pub fn value(self: *const LoadedManifest) *const Manifest {
        return &self.parsed.value;
    }

    pub fn projectionInvalid(self: *const LoadedManifest, name: []const u8) bool {
        for (self.invalid_projections.items) |invalid| {
            if (std.mem.eql(u8, invalid.name, name)) return true;
        }
        return false;
    }

    pub fn invalidateProjection(
        self: *LoadedManifest,
        name: []const u8,
        reason: InvalidProjectionReason,
    ) !void {
        for (self.invalid_projections.items) |*invalid| {
            if (!std.mem.eql(u8, invalid.name, name)) continue;
            // Integrity/missing evidence is more actionable than a later
            // compatibility observation over the same projection.
            if (@backingInt(reason) < @backingInt(invalid.reason)) invalid.reason = reason;
            return;
        }
        const owned = try self.alloc.dupe(u8, name);
        errdefer self.alloc.free(owned);
        try self.invalid_projections.append(self.alloc, .{
            .name = owned,
            .reason = reason,
        });
    }

    pub fn discardInvalidProjectionArtifacts(self: *const LoadedManifest, io: Io, destination_root: []const u8) !void {
        for (self.invalid_projections.items) |invalid| {
            try validateProjectionName(invalid.name);
            const path = try std.fmt.allocPrint(self.alloc, "{s}/{s}/{s}", .{
                destination_root,
                indexes_directory_name,
                invalid.name,
            });
            defer self.alloc.free(path);
            try std.Io.Dir.cwd().deleteTree(io, path);
        }
        if (self.shared_acceleration_invalid) {
            const path = try std.fmt.allocPrint(self.alloc, "{s}/vector-blocks", .{destination_root});
            defer self.alloc.free(path);
            try std.Io.Dir.cwd().deleteTree(io, path);
            try fs_paths.syncDirPortable(io, destination_root);
        }
        const indexes_path = try std.fmt.allocPrint(self.alloc, "{s}/{s}", .{ destination_root, indexes_directory_name });
        defer self.alloc.free(indexes_path);
        fs_paths.syncDirPortable(io, indexes_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    }
};

/// One exact native-generation artifact selected while the DB capture fence is
/// held. Immutable files are hardlinked into a private pin tree; mutable WALs
/// acquire stable descriptor leases at their committed prefix; control records
/// are emitted from the already-decoded manifest. Corpus-byte copying therefore
/// occurs only after mutation admission reopens.
pub const ExplicitPinSpec = struct {
    relative_path: []const u8,
    expected_immutable_file: ?lsm_backend.storage_io.NativeFileIdentity = null,
    /// For replaceable graph paths, verify the generation selected before
    /// collecting the remaining index specs, even if the path still exists.
    selected_generation: ?NativeFileGeneration = null,
    source: union(enum) {
        immutable_file: []const u8,
        committed_prefix: struct {
            storage: lsm_backend.Storage,
            path: []const u8,
            bytes: u64,
        },
        bytes: []const u8,
    },
};

fn validateProjectionName(name: []const u8) !void {
    if (name.len == 0 or name.len > 255 or std.fs.path.isAbsolute(name) or
        std.mem.indexOfAny(u8, name, "/\\\x00") != null or
        std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, ".."))
    {
        return error.InvalidNativeBackupManifest;
    }
}

const OwnedArtifact = struct {
    path: []u8,
    install_path: []u8,
    size_bytes: u64,
    sha256: []u8,
    role: ArtifactRole,
    projection_name: []const u8,

    pub fn deinit(self: *OwnedArtifact, alloc: Allocator) void {
        alloc.free(self.path);
        alloc.free(self.install_path);
        alloc.free(self.sha256);
    }
};

/// Collects manifest identities at the durable write boundary. Checkpoint
/// backends stream SHA-256 through this sink while copying, eliminating the
/// former second walk and corpus-sized reread of the staged generation.
pub const ArtifactReceiptCollector = struct {
    alloc: Allocator,
    snapshot_root: []const u8,
    projections: []const Projection,
    artifacts: std.ArrayListUnmanaged(OwnedArtifact) = .empty,

    pub fn init(
        alloc: Allocator,
        snapshot_root: []const u8,
        projections: []const Projection,
    ) ArtifactReceiptCollector {
        return .{
            .alloc = alloc,
            .snapshot_root = snapshot_root,
            .projections = projections,
        };
    }

    pub fn deinit(self: *ArtifactReceiptCollector) void {
        for (self.artifacts.items) |*artifact| artifact.deinit(self.alloc);
        self.artifacts.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn sink(self: *ArtifactReceiptCollector) native_artifact_sink.Sink {
        return .{ .ptr = self, .record_fn = record };
    }

    fn record(
        ptr: *anyopaque,
        absolute_path: []const u8,
        size_bytes: u64,
        digest: [Sha256.digest_length]u8,
    ) !void {
        const self: *ArtifactReceiptCollector = @ptrCast(@alignCast(ptr));
        if (absolute_path.len <= self.snapshot_root.len or
            !std.mem.eql(u8, absolute_path[0..self.snapshot_root.len], self.snapshot_root) or
            absolute_path[self.snapshot_root.len] != '/')
        {
            return error.InvalidNativeBackupArtifactPath;
        }
        const relative = absolute_path[self.snapshot_root.len + 1 ..];
        try validateRelativePath(relative);
        if (std.mem.eql(u8, relative, manifest_file_name)) return error.InvalidNativeBackupArtifactPath;
        if (self.artifacts.items.len == max_artifacts) return error.NativeBackupManifestTooLarge;
        const ownership = try artifactOwnership(relative, self.projections);
        const owned_path = try self.alloc.dupe(u8, relative);
        errdefer self.alloc.free(owned_path);
        const install_path = try artifactInstallPathAlloc(self.alloc, relative, ownership.role);
        errdefer self.alloc.free(install_path);
        const hex = std.fmt.bytesToHex(digest, .lower);
        const sha256 = try self.alloc.dupe(u8, &hex);
        errdefer self.alloc.free(sha256);
        try self.artifacts.append(self.alloc, .{
            .path = owned_path,
            .install_path = install_path,
            .size_bytes = size_bytes,
            .sha256 = sha256,
            .role = ownership.role,
            .projection_name = ownership.projection_name,
        });
    }
};

const PinnedArtifactFile = struct {
    const Source = union(enum) {
        pinned_file: struct {
            path: []u8,
            stat: std.Io.File.Stat,
        },
        leased_prefix: struct {
            reader: lsm_backend.storage_io.ColdSequentialReader,
            bytes: u64,
        },
    };

    relative_path: []u8,
    source: Source,

    pub fn deinit(self: *PinnedArtifactFile, alloc: Allocator) void {
        alloc.free(self.relative_path);
        switch (self.source) {
            .pinned_file => |file| alloc.free(file.path),
            .leased_prefix => |*prefix| prefix.reader.deinit(),
        }
        self.* = undefined;
    }
};

/// Exact generated generation selected under the capture fence. Hardlinks pin
/// immutable segments without consuming one descriptor each; stable reader
/// leases pin append-only WAL prefixes. Final inode, size, and mtime checks
/// reject a backend that mutates a hardlinked immutable inode in place.
pub const PinnedGeneratedArtifacts = struct {
    alloc: Allocator,
    io: Io,
    pin_root: []u8,
    files: []PinnedArtifactFile,
    pin_present: bool = true,

    pub fn walPrefixBytes(self: *const PinnedGeneratedArtifacts) !u64 {
        var total: u64 = 0;
        for (self.files) |file| switch (file.source) {
            .leased_prefix => |prefix| total = std.math.add(u64, total, prefix.bytes) catch return error.FileTooBig,
            else => {},
        };
        return total;
    }

    /// Converts descriptor-only WAL leases to bounded durable prefixes while
    /// linking immutable files. The entire byte budget is admitted first.
    pub fn seal(self: *PinnedGeneratedArtifacts, root: []const u8, cancellation: CancellationToken, wal_budget: u64) !u64 {
        if (try self.walPrefixBytes() > wal_budget) return error.BackupSealWalBudgetExceeded;
        var total: u64 = 0;
        for (self.files) |*file| {
            try cancellation.check();
            const target = try std.fmt.allocPrint(self.alloc, "{s}/{s}", .{ root, file.relative_path });
            defer self.alloc.free(target);
            const size = switch (file.source) {
                .pinned_file => |source| blk: {
                    const stat = try pinArtifactFile(self.io, source.path, target);
                    if (!NativeFileGeneration.fromStat(source.stat).matches(stat)) return error.SourceFileChanged;
                    break :blk stat.size;
                },
                .leased_prefix => |*prefix| try copyLeasedPrefixDurable(self.alloc, self.io, &prefix.reader, prefix.bytes, target, cancellation, null),
            };
            total = std.math.add(u64, total, size) catch return error.FileTooBig;
        }
        try fs_paths.syncDirPortable(self.io, root);
        return total;
    }

    pub fn deinit(self: *PinnedGeneratedArtifacts) void {
        if (self.pin_present) cleanupPinTree(self.io, self.pin_root);
        for (self.files) |*file| file.deinit(self.alloc);
        self.alloc.free(self.files);
        self.alloc.free(self.pin_root);
        self.* = undefined;
    }

    pub fn materialize(
        self: *PinnedGeneratedArtifacts,
        snapshot_root: []const u8,
        cancellation: CancellationToken,
    ) !u64 {
        return try self.materializeWithSink(snapshot_root, cancellation, null);
    }

    pub fn materializeWithSink(
        self: *PinnedGeneratedArtifacts,
        snapshot_root: []const u8,
        cancellation: CancellationToken,
        sink: ?native_artifact_sink.Sink,
    ) !u64 {
        var total: u64 = 0;
        for (self.files) |*pinned| {
            try ensureActive(cancellation);
            const destination = try std.fmt.allocPrint(self.alloc, "{s}/{s}", .{ snapshot_root, pinned.relative_path });
            defer self.alloc.free(destination);
            const copied = switch (pinned.source) {
                .pinned_file => try copyPinnedFileDurable(self.io, pinned, destination, cancellation, sink),
                .leased_prefix => |*prefix| try copyLeasedPrefixDurable(
                    self.alloc,
                    self.io,
                    &prefix.reader,
                    prefix.bytes,
                    destination,
                    cancellation,
                    sink,
                ),
            };
            total = std.math.add(u64, total, copied) catch return error.FileTooBig;
        }
        try std.Io.Dir.cwd().deleteTree(self.io, self.pin_root);
        self.pin_present = false;
        try fs_paths.syncDirPortable(self.io, snapshot_root);
        return total;
    }
};

// Pin cleanup must finish even when cancellation arrives just before unwind.
// Restore protection before closing leases which may release their I/O runtime.
fn cleanupPinTree(io: Io, pin_root: []const u8) void {
    const previous = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(previous);
    std.Io.Dir.cwd().deleteTree(io, pin_root) catch {};
}

pub fn pinGeneratedArtifacts(
    alloc: Allocator,
    io: Io,
    source_root: []const u8,
    pin_root: []const u8,
    cancellation: CancellationToken,
) !PinnedGeneratedArtifacts {
    return try pinGeneratedArtifactsForProjections(
        alloc,
        io,
        source_root,
        pin_root,
        null,
        cancellation,
    );
}

/// Pins only the small generation checkpoints which are not owned by a
/// physical index backend. This operation is constant in corpus and segment
/// count and is safe to perform while the revision fence is held.
pub fn pinGeneratedCheckpointMetadata(
    alloc: Allocator,
    io: Io,
    source_root: []const u8,
    pin_root: []const u8,
    cancellation: CancellationToken,
) !PinnedGeneratedArtifacts {
    try ensureActive(cancellation);
    try fs_paths.createDirPathPortable(io, pin_root);
    errdefer cleanupPinTree(io, pin_root);
    var files = std.ArrayListUnmanaged(PinnedArtifactFile).empty;
    errdefer {
        for (files.items) |*file| file.deinit(alloc);
        files.deinit(alloc);
    }
    inline for (.{ applied_checkpoint_file_name, repair_checkpoint_file_name }) |name| {
        try ensureActive(cancellation);
        const source = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ source_root, name });
        defer alloc.free(source);
        if (try pathExists(io, source)) {
            const relative = try alloc.dupe(u8, name);
            const pinned_path = std.fmt.allocPrint(alloc, "{s}/{s}", .{ pin_root, relative }) catch |err| {
                alloc.free(relative);
                return err;
            };
            const stat = pinArtifactFile(io, source, pinned_path) catch |err| {
                alloc.free(pinned_path);
                alloc.free(relative);
                return err;
            };
            files.append(alloc, .{ .relative_path = relative, .source = .{ .pinned_file = .{ .path = pinned_path, .stat = stat } } }) catch |err| {
                alloc.free(pinned_path);
                alloc.free(relative);
                return err;
            };
        }
    }
    return try finishPinnedArtifacts(alloc, io, pin_root, &files);
}

fn finishPinnedArtifacts(
    alloc: Allocator,
    io: Io,
    pin_root: []const u8,
    files: *std.ArrayListUnmanaged(PinnedArtifactFile),
) !PinnedGeneratedArtifacts {
    stable_sort.sort(PinnedArtifactFile, files.items, {}, struct {
        fn lessThan(_: void, lhs: PinnedArtifactFile, rhs: PinnedArtifactFile) bool {
            return std.mem.order(u8, lhs.relative_path, rhs.relative_path) == .lt;
        }
    }.lessThan);
    if (files.items.len > 1) {
        for (files.items[1..], files.items[0 .. files.items.len - 1]) |current, previous| {
            if (std.mem.eql(u8, current.relative_path, previous.relative_path))
                return error.InvalidNativeBackupArtifactPath;
        }
    }
    const owned_pin_root = try alloc.dupe(u8, pin_root);
    errdefer alloc.free(owned_pin_root);
    const owned_files = try files.toOwnedSlice(alloc);
    return .{
        .alloc = alloc,
        .io = io,
        .pin_root = owned_pin_root,
        .files = owned_files,
    };
}

/// Pins a manifest-derived file inventory without walking a live projection
/// directory. The operation is O(number of referenced immutable files) and
/// reads no WAL or corpus payload bytes.
pub fn pinExplicitArtifacts(
    alloc: Allocator,
    io: Io,
    pin_root: []const u8,
    specs: []const ExplicitPinSpec,
    cancellation: CancellationToken,
) !PinnedGeneratedArtifacts {
    try ensureActive(cancellation);
    try fs_paths.createDirPathPortable(io, pin_root);
    errdefer cleanupPinTree(io, pin_root);
    var files = std.ArrayListUnmanaged(PinnedArtifactFile).empty;
    errdefer {
        for (files.items) |*file| file.deinit(alloc);
        files.deinit(alloc);
    }
    try files.ensureTotalCapacity(alloc, specs.len);
    for (specs) |spec| {
        try ensureActive(cancellation);
        try validateRelativePath(spec.relative_path);
        const relative = try alloc.dupe(u8, spec.relative_path);
        errdefer alloc.free(relative);
        var pinned_path: ?[]u8 = null;
        errdefer if (pinned_path) |path| alloc.free(path);
        var leased_reader: ?lsm_backend.storage_io.ColdSequentialReader = null;
        errdefer if (leased_reader) |*reader| reader.deinit();
        const source: PinnedArtifactFile.Source = switch (spec.source) {
            .immutable_file => |source_path| blk: {
                const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ pin_root, relative });
                pinned_path = path;
                const stat = try pinArtifactFile(io, source_path, path);
                if (spec.selected_generation) |expected| if (!expected.matches(stat)) return error.SourceFileChanged;
                if (spec.expected_immutable_file) |expected| try expected.verifyLink(io, path);
                break :blk .{ .pinned_file = .{ .path = path, .stat = stat } };
            },
            .committed_prefix => |prefix| blk: {
                const reader = try prefix.storage.beginStableSequentialRead(alloc, prefix.path);
                leased_reader = reader;
                break :blk .{ .leased_prefix = .{ .reader = reader, .bytes = prefix.bytes } };
            },
            .bytes => |body| blk: {
                const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ pin_root, relative });
                pinned_path = path;
                if (std.fs.path.dirname(path)) |parent|
                    try fs_paths.createDirPathPortable(io, parent);
                _ = try writeFileDurable(io, path, body);
                break :blk .{ .pinned_file = .{ .path = path, .stat = try statRegularFile(io, path) } };
            },
        };
        pinned_path = null;
        leased_reader = null;
        files.appendAssumeCapacity(.{
            .relative_path = relative,
            .source = source,
        });
    }
    return try finishPinnedArtifacts(alloc, io, pin_root, &files);
}

/// Pins only projection generations whose physical backend has an immutable
/// native checkpoint. Omitted projections remain represented in the manifest
/// as durable repair work; their live mutable files are never hardlinked.
pub fn pinGeneratedArtifactsForProjections(
    alloc: Allocator,
    io: Io,
    source_root: []const u8,
    pin_root: []const u8,
    projections: ?[]const Projection,
    cancellation: CancellationToken,
) !PinnedGeneratedArtifacts {
    try ensureActive(cancellation);
    var included_projections = std.StringHashMapUnmanaged(void).empty;
    defer included_projections.deinit(alloc);
    if (projections) |inventory| {
        try included_projections.ensureTotalCapacity(alloc, @intCast(inventory.len));
        for (inventory) |projection| {
            if (projection.artifact_state != .complete) continue;
            const entry = included_projections.getOrPutAssumeCapacity(projection.name);
            if (entry.found_existing) return error.InvalidNativeBackupManifest;
        }
    }
    try fs_paths.createDirPathPortable(io, pin_root);
    errdefer cleanupPinTree(io, pin_root);
    var files = std.ArrayListUnmanaged(PinnedArtifactFile).empty;
    errdefer {
        for (files.items) |*file| file.deinit(alloc);
        files.deinit(alloc);
    }

    const source_indexes = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ source_root, indexes_directory_name });
    defer alloc.free(source_indexes);
    if (try pathExists(io, source_indexes)) {
        var indexes = if (std.fs.path.isAbsolute(source_indexes))
            try std.Io.Dir.openDirAbsolute(io, source_indexes, .{ .iterate = true })
        else
            try std.Io.Dir.cwd().openDir(io, source_indexes, .{ .iterate = true });
        defer indexes.close(io);
        var walker = try indexes.walk(alloc);
        defer walker.deinit();
        while (try walker.next(io)) |entry| {
            try ensureActive(cancellation);
            switch (entry.kind) {
                .directory => {},
                .file => {
                    // A forced LSM checkpoint has already manifested all
                    // captured state into immutable runs. Segment payloads
                    // remain appendable after admission reopens and therefore
                    // must not be hardlinked into the generation. LSM recovery
                    // creates fresh WAL control/payload files from the pinned
                    // manifest and runs.
                    if (std.mem.endsWith(u8, entry.path, ".log")) continue;
                    if (projections != null) {
                        const separator = std.mem.indexOfAny(u8, entry.path, "/\\");
                        const index_name = if (separator) |offset| entry.path[0..offset] else entry.path;
                        if (!included_projections.contains(index_name)) continue;
                    }
                    const source = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ source_indexes, entry.path });
                    defer alloc.free(source);
                    const relative = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ indexes_directory_name, entry.path });
                    errdefer alloc.free(relative);
                    if (std.fs.path.sep != '/') {
                        for (relative) |*byte| if (byte.* == std.fs.path.sep) {
                            byte.* = '/';
                        };
                    }
                    const pinned_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ pin_root, relative });
                    errdefer alloc.free(pinned_path);
                    const stat = try pinArtifactFile(io, source, pinned_path);
                    try files.append(alloc, .{ .relative_path = relative, .source = .{ .pinned_file = .{ .path = pinned_path, .stat = stat } } });
                },
                else => return error.UnsupportedFileType,
            }
        }
    }

    inline for (.{ applied_checkpoint_file_name, repair_checkpoint_file_name }) |name| {
        try ensureActive(cancellation);
        const source = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ source_root, name });
        defer alloc.free(source);
        if (try pathExists(io, source)) {
            const relative = try alloc.dupe(u8, name);
            errdefer alloc.free(relative);
            const pinned_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ pin_root, relative });
            errdefer alloc.free(pinned_path);
            const stat = try pinArtifactFile(io, source, pinned_path);
            try files.append(alloc, .{ .relative_path = relative, .source = .{ .pinned_file = .{ .path = pinned_path, .stat = stat } } });
        }
    }

    return try finishPinnedArtifacts(alloc, io, pin_root, &files);
}

pub fn capture(
    alloc: Allocator,
    io: Io,
    source_root: []const u8,
    snapshot_root: []const u8,
    capture_target_sequence: u64,
    projections: []const Projection,
) !u64 {
    var copied_bytes = try stageGeneratedArtifacts(alloc, io, source_root, snapshot_root);
    copied_bytes = std.math.add(u64, copied_bytes, try finalizeCapture(
        alloc,
        io,
        snapshot_root,
        capture_target_sequence,
        projections,
    )) catch return error.FileTooBig;
    return copied_bytes;
}

/// Compatibility helper for callers that do not manage a separate pin phase.
/// DB-native capture uses `pinGeneratedArtifacts` directly so materialization
/// can run after mutation admission reopens.
pub fn stageGeneratedArtifacts(
    alloc: Allocator,
    io: Io,
    source_root: []const u8,
    snapshot_root: []const u8,
) !u64 {
    return try stageGeneratedArtifactsWithCancellation(alloc, io, source_root, snapshot_root, .none);
}

pub fn stageGeneratedArtifactsWithCancellation(
    alloc: Allocator,
    io: Io,
    source_root: []const u8,
    snapshot_root: []const u8,
    cancellation: CancellationToken,
) !u64 {
    const pin_root = try std.fmt.allocPrint(alloc, "{s}/.generated-pin", .{snapshot_root});
    defer alloc.free(pin_root);
    var pinned = try pinGeneratedArtifacts(alloc, io, source_root, pin_root, cancellation);
    defer pinned.deinit();
    return try pinned.materialize(snapshot_root, cancellation);
}

/// Hashes an immutable staged generation and writes its manifest. Callers must
/// publish the directory only after this succeeds.
pub fn finalizeCapture(
    alloc: Allocator,
    io: Io,
    snapshot_root: []const u8,
    capture_target_sequence: u64,
    projections: []const Projection,
) !u64 {
    return try finalizeCaptureWithCancellation(
        alloc,
        io,
        snapshot_root,
        capture_target_sequence,
        projections,
        .none,
    );
}

pub fn finalizeCaptureWithCancellation(
    alloc: Allocator,
    io: Io,
    snapshot_root: []const u8,
    capture_target_sequence: u64,
    projections: []const Projection,
    cancellation: CancellationToken,
) !u64 {
    return try finalizeCaptureGenerationWithCancellation(
        alloc,
        io,
        snapshot_root,
        capture_target_sequence,
        projections,
        .{
            .artifact_format = "antfly-kv-stream",
            .artifact_version = 2,
            .source_backend = "unknown",
        },
        cancellation,
    );
}

pub fn finalizeCaptureGenerationWithCancellation(
    alloc: Allocator,
    io: Io,
    snapshot_root: []const u8,
    capture_target_sequence: u64,
    projections: []const Projection,
    primary: Primary,
    cancellation: CancellationToken,
) !u64 {
    try ensureActive(cancellation);
    try validateProjectionInventory(capture_target_sequence, projections);
    try validatePrimary(primary);
    var artifacts = try collectArtifacts(alloc, io, snapshot_root, projections, cancellation);
    defer {
        for (artifacts.items) |*artifact| artifact.deinit(alloc);
        artifacts.deinit(alloc);
    }
    return try writeManifestFromArtifacts(
        alloc,
        io,
        snapshot_root,
        capture_target_sequence,
        projections,
        primary,
        artifacts.items,
        cancellation,
    );
}

pub fn finalizeCaptureGenerationFromReceiptsWithCancellation(
    alloc: Allocator,
    io: Io,
    collector: *ArtifactReceiptCollector,
    capture_target_sequence: u64,
    primary: Primary,
    cancellation: CancellationToken,
) !u64 {
    try ensureActive(cancellation);
    try validateProjectionInventory(capture_target_sequence, collector.projections);
    try validatePrimary(primary);
    stable_sort.sort(OwnedArtifact, collector.artifacts.items, {}, struct {
        fn lessThan(_: void, lhs: OwnedArtifact, rhs: OwnedArtifact) bool {
            return std.mem.order(u8, lhs.path, rhs.path) == .lt;
        }
    }.lessThan);
    if (collector.artifacts.items.len > 1) {
        for (collector.artifacts.items[1..], collector.artifacts.items[0 .. collector.artifacts.items.len - 1]) |current, previous| {
            if (std.mem.eql(u8, current.path, previous.path)) return error.InvalidNativeBackupManifest;
        }
    }
    return try writeManifestFromArtifacts(
        alloc,
        io,
        collector.snapshot_root,
        capture_target_sequence,
        collector.projections,
        primary,
        collector.artifacts.items,
        cancellation,
    );
}

fn writeManifestFromArtifacts(
    alloc: Allocator,
    io: Io,
    snapshot_root: []const u8,
    capture_target_sequence: u64,
    projections: []const Projection,
    primary: Primary,
    artifacts: []const OwnedArtifact,
    cancellation: CancellationToken,
) !u64 {
    if (artifacts.len == 0) return error.NativeBackupGenerationEmpty;

    const manifest_artifacts = try alloc.alloc(Artifact, artifacts.len);
    defer alloc.free(manifest_artifacts);
    for (artifacts, 0..) |artifact, i| {
        manifest_artifacts[i] = .{
            .path = artifact.path,
            .install_path = artifact.install_path,
            .size_bytes = artifact.size_bytes,
            .sha256 = artifact.sha256,
            .role = artifact.role,
            .projection_name = artifact.projection_name,
        };
    }
    const manifest = Manifest{
        .format_version = if (primary.row_policy_digest != null) protected_format_version else format_version,
        .capture_target_sequence = capture_target_sequence,
        .artifacts = manifest_artifacts,
        .projections = projections,
        .primary = primary,
    };
    try validatePrimaryInventory(&manifest);
    const encoded = try std.json.Stringify.valueAlloc(alloc, manifest, .{});
    defer alloc.free(encoded);
    try ensureActive(cancellation);
    if (encoded.len > max_manifest_bytes) return error.NativeBackupManifestTooLarge;

    const manifest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, manifest_file_name });
    defer alloc.free(manifest_path);
    const manifest_bytes = try writeFileDurable(io, manifest_path, encoded);
    try fs_paths.syncDirPortable(io, snapshot_root);
    return manifest_bytes;
}

/// Validates every declared artifact before copying generated state into the
/// unpublished destination generation. A null result identifies a legacy
/// native snapshot and leaves the destination untouched.
pub fn validateAndMaterialize(
    alloc: Allocator,
    io: Io,
    snapshot_root: []const u8,
    destination_root: []const u8,
) !?LoadedManifest {
    return try validateAndMaterializeWithCancellation(
        alloc,
        io,
        snapshot_root,
        destination_root,
        .none,
    );
}

pub fn validateAndMaterializeWithCancellation(
    alloc: Allocator,
    io: Io,
    snapshot_root: []const u8,
    destination_root: []const u8,
    cancellation: CancellationToken,
) !?LoadedManifest {
    try ensureActive(cancellation);
    const manifest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, manifest_file_name });
    defer alloc.free(manifest_path);
    const raw = readFileAlloc(alloc, io, manifest_path, max_manifest_bytes) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    const manifest_size = raw.len;
    var loaded = try parseOwnedManifestBytes(alloc, raw);
    errdefer loaded.deinit();
    const manifest = loaded.value();

    for (manifest.artifacts) |artifact| {
        try ensureActive(cancellation);
        const source = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, artifact.path });
        defer alloc.free(source);
        const stat = statRegularFile(io, source) catch |err| switch (err) {
            error.FileNotFound => {
                if (try downgradeProjectionArtifactFailure(&loaded, artifact, .missing_artifact)) continue;
                return error.NativeBackupArtifactMissing;
            },
            else => return err,
        };
        if (stat.size != artifact.size_bytes) {
            if (try downgradeProjectionArtifactFailure(&loaded, artifact, .integrity_mismatch)) continue;
            return error.NativeBackupArtifactIntegrityMismatch;
        }
        var digest: [Sha256.digest_length]u8 = undefined;
        hashFile(io, source, stat, &digest, cancellation) catch |err| switch (err) {
            error.SourceFileChanged => {
                if (try downgradeProjectionArtifactFailure(&loaded, artifact, .integrity_mismatch)) continue;
                return err;
            },
            else => return err,
        };
        const actual = std.fmt.bytesToHex(digest, .lower);
        if (!std.mem.eql(u8, &actual, artifact.sha256)) {
            if (try downgradeProjectionArtifactFailure(&loaded, artifact, .integrity_mismatch)) continue;
            return error.NativeBackupArtifactIntegrityMismatch;
        }
    }

    try validateCompleteInventory(alloc, io, snapshot_root, manifest, manifest_size, cancellation);
    for (manifest.artifacts) |artifact| {
        try ensureActive(cancellation);
        if (!isGeneratedArtifact(artifact.path)) continue;
        if (artifact.role == .projection and loaded.projectionInvalid(artifact.projection_name)) continue;
        if (artifact.role == .shared_acceleration and loaded.shared_acceleration_invalid) continue;
        const source = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, artifact.path });
        defer alloc.free(source);
        const destination = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ destination_root, artifact.install_path });
        defer alloc.free(destination);
        _ = try copyArtifact(io, source, destination, cancellation, null, ExpectedFile.fromArtifact(artifact));
    }
    return loaded;
}

/// Parses current and released v0.2.1+ generation schemas and validates their complete
/// logical inventory before any artifact bytes are admitted. The caller may
/// then materialize exactly the declared files from a local or remote source.
pub fn parseManifestBytes(alloc: Allocator, raw: []const u8) !LoadedManifest {
    return validateDecodedManifest(alloc, try decodeManifestBytes(alloc, raw));
}

/// Consumes an input allocated with `alloc` on success or failure. Release
/// the encoded copy before indexing artifact paths or reading the corpus.
pub fn parseOwnedManifestBytes(alloc: Allocator, raw: []u8) !LoadedManifest {
    const parsed = blk: {
        defer alloc.free(raw);
        break :blk try decodeManifestBytes(alloc, raw);
    };
    return validateDecodedManifest(alloc, parsed);
}

fn decodeManifestBytes(alloc: Allocator, raw: []const u8) !std.json.Parsed(Manifest) {
    if (raw.len == 0 or raw.len > max_manifest_bytes)
        return error.InvalidNativeBackupManifest;
    return record_reader.parseFromSlice(Manifest, alloc, raw, .{ .allocate = .alloc_always }) catch
        return error.InvalidNativeBackupManifest;
}

fn validateDecodedManifest(alloc: Allocator, parsed: std.json.Parsed(Manifest)) !LoadedManifest {
    var loaded = LoadedManifest{ .alloc = alloc, .parsed = parsed };
    errdefer loaded.deinit();
    const manifest = loaded.value();
    const protected = manifest.format_version == protected_format_version;
    if (protected != (manifest.primary.row_policy_digest != null) or
        (!protected and manifest.format_version != format_version and manifest.format_version != 5 and manifest.format_version != 3) or
        manifest.artifacts.len == 0 or
        manifest.artifacts.len > max_artifacts)
    {
        return error.InvalidNativeBackupManifest;
    }
    try validateProjectionInventory(manifest.capture_target_sequence, manifest.projections);
    if (!protected and manifest.format_version != format_version and manifest.primary.origin != null)
        return error.InvalidNativeBackupManifest;
    try validatePrimary(manifest.primary);

    if (manifest.format_version == 3) {
        // Released v0.2.1-v0.2.5 writers authenticate snapshot-relative
        // paths and roles. Their fixed install mapping predates install_path;
        // recover exactly that mapping, then run the same ownership checks.
        const owned = parsed.arena.allocator();
        const artifacts = try owned.dupe(Artifact, manifest.artifacts);
        for (artifacts) |*artifact| {
            if (artifact.install_path.len != 0 or artifact.role == .shared_acceleration)
                return error.InvalidNativeBackupManifest;
            artifact.install_path = try artifactInstallPath(artifact.path, artifact.role);
        }
        loaded.parsed.value.artifacts = artifacts;
    }

    var previous_path: ?[]const u8 = null;
    var install_paths = std.StringHashMapUnmanaged(void).empty;
    defer install_paths.deinit(alloc);
    try install_paths.ensureTotalCapacity(alloc, @intCast(manifest.artifacts.len));
    for (manifest.artifacts) |artifact| {
        try validateRelativePath(artifact.path);
        try validateRelativePath(artifact.install_path);
        if (std.mem.eql(u8, artifact.path, manifest_file_name) or
            artifact.sha256.len != Sha256.digest_length * 2)
        {
            return error.InvalidNativeBackupManifest;
        }
        for (artifact.sha256) |byte| {
            if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f'))
                return error.InvalidNativeBackupManifest;
        }
        if (previous_path) |previous| {
            if (std.mem.order(u8, previous, artifact.path) != .lt)
                return error.InvalidNativeBackupManifest;
        }
        previous_path = artifact.path;
        try validateArtifactOwnership(artifact, manifest.projections);
        const install_entry = install_paths.getOrPutAssumeCapacity(artifact.install_path);
        if (install_entry.found_existing) return error.InvalidNativeBackupManifest;
    }
    try validateProjectionArtifactInventory(alloc, manifest);
    try validatePrimaryInventory(manifest);
    for (manifest.projections) |projection| {
        if (projection.artifact_state == .repair_required)
            try loaded.invalidateProjection(projection.name, .capture_repair_required);
        // Installing half a graph would turn the missing side into an
        // apparently empty store. Rebuild the pair from the primary instead.
        if (wal_checkpoint.isManagedVersion(manifest.primary.artifact_version) and
            projection.artifact_state == .complete and std.mem.eql(u8, projection.kind, "graph") and
            !hasGraphCheckpoints(manifest, projection.name))
            try loaded.invalidateProjection(projection.name, .missing_artifact);
        // Released v3 captures have neither current full-text provenance nor
        // native dense physical generations. Admit their authenticated primary
        // image and let the existing durable restore repair rebuild these
        // projections before publication, rather than opening them read-only.
        if (manifest.format_version == 3 and
            (std.mem.eql(u8, projection.kind, "full_text") or
                std.mem.eql(u8, projection.kind, "dense_vector")))
            try loaded.invalidateProjection(projection.name, .backend_mismatch);
    }
    return loaded;
}

pub fn declaredGenerationBytes(manifest: *const Manifest, manifest_size_bytes: u64) !u64 {
    var total = manifest_size_bytes;
    for (manifest.artifacts) |artifact| {
        total = std.math.add(u64, total, artifact.size_bytes) catch
            return error.NativeBackupManifestTooLarge;
    }
    return total;
}

fn downgradeProjectionArtifactFailure(
    loaded: *LoadedManifest,
    artifact: Artifact,
    reason: InvalidProjectionReason,
) !bool {
    if (artifact.role == .shared_acceleration) {
        loaded.shared_acceleration_invalid = true;
        return true;
    }
    if (artifact.role != .projection or artifact.projection_name.len == 0) {
        return false;
    }
    try loaded.invalidateProjection(artifact.projection_name, reason);
    return true;
}

fn validateArtifactOwnership(artifact: Artifact, projections: []const Projection) !void {
    const expected = try artifactOwnership(artifact.path, projections);
    if (artifact.role != expected.role) return error.InvalidNativeBackupManifest;
    const expected_install_path = try artifactInstallPath(artifact.path, expected.role);
    if (!std.mem.eql(u8, artifact.install_path, expected_install_path))
        return error.InvalidNativeBackupManifest;
    switch (artifact.role) {
        .projection => {
            if (artifact.projection_name.len == 0 or
                !std.mem.eql(u8, artifact.projection_name, expected.projection_name))
            {
                return error.InvalidNativeBackupManifest;
            }
        },
        .primary, .shared_acceleration, .metadata => if (artifact.projection_name.len != 0)
            return error.InvalidNativeBackupManifest,
        .legacy => return error.InvalidNativeBackupManifest,
    }
}

fn validateProjectionArtifactInventory(alloc: Allocator, manifest: *const Manifest) !void {
    const artifact_counts = try alloc.alloc(usize, manifest.projections.len);
    defer alloc.free(artifact_counts);
    @memset(artifact_counts, 0);
    for (manifest.artifacts) |artifact| {
        if (artifact.role != .projection) continue;
        const projection_index = findProjectionIndex(manifest.projections, artifact.projection_name) orelse
            return error.InvalidNativeBackupManifest;
        artifact_counts[projection_index] += 1;
    }
    for (manifest.projections, artifact_counts) |projection, artifact_count| {
        switch (projection.artifact_state) {
            .complete => if (!std.mem.eql(u8, projection.kind, "algebraic") and artifact_count == 0)
                return error.InvalidNativeBackupManifest,
            .repair_required => if (artifact_count != 0 or projection.repair_reason.len == 0)
                return error.InvalidNativeBackupManifest,
        }
    }
}

fn validateProjectionInventory(capture_target_sequence: u64, projections: []const Projection) !void {
    if (projections.len > max_artifacts) return error.InvalidNativeBackupManifest;
    var previous_name: ?[]const u8 = null;
    for (projections) |projection| {
        try validateProjectionName(projection.name);
        if (projection.name.len == 0 or
            projection.kind.len == 0 or
            !std.mem.eql(u8, projection.artifact_format, "antfly-managed-index-tree") or
            projection.artifact_version != 1 or
            projection.backend_id.len == 0 or
            std.mem.eql(u8, projection.backend_id, "unknown") or
            projection.codec_version == 0 or
            (projection.artifact_state == .complete and projection.repair_reason.len != 0) or
            (projection.artifact_state == .repair_required and projection.repair_reason.len == 0) or
            projection.target_sequence != capture_target_sequence or
            projection.applied_sequence != projection.target_sequence)
        {
            return error.InvalidNativeBackupManifest;
        }
        if (previous_name) |previous| {
            // Capture emits canonical order. Strict ordering simultaneously
            // rejects duplicate identities and makes a same-length inventory
            // a one-to-one mapping during DB-level config validation.
            if (std.mem.order(u8, previous, projection.name) != .lt)
                return error.InvalidNativeBackupManifest;
        }
        previous_name = projection.name;
    }
}

fn validatePrimary(primary: Primary) !void {
    if (primary.origin) |origin| try origin.validate();
    if (primary.source_backend.len == 0) return error.InvalidNativeBackupManifest;
    if (std.mem.eql(u8, primary.artifact_format, "antfly-kv-stream")) {
        if (primary.artifact_version != 2) return error.InvalidNativeBackupManifest;
        return;
    }
    if (!std.mem.eql(u8, primary.artifact_format, "antfly-lsm-checkpoint") or
        !std.mem.eql(u8, primary.source_backend, "lsm")) return error.InvalidNativeBackupManifest;
    _ = try wal_checkpoint.credentialForVersion(primary.artifact_version);
}

pub fn isLogical(manifest: *const Manifest) bool {
    return std.mem.eql(u8, manifest.primary.artifact_format, "antfly-kv-stream");
}

pub fn isSourceVectorPath(path: []const u8) bool {
    return std.mem.startsWith(u8, path, "source-vectors/");
}

pub fn hasSourceVectors(manifest: *const Manifest) bool {
    for (manifest.artifacts) |artifact| {
        if (isSourceVectorPath(artifact.path)) return true;
    }
    return false;
}

fn validatePrimaryInventory(manifest: *const Manifest) !void {
    const physical = std.mem.eql(u8, manifest.primary.artifact_format, "antfly-lsm-checkpoint");
    const has_store = manifestContainsArtifact(manifest, "store.bin");
    const has_lsm_manifest = manifestContainsArtifact(manifest, primary_lsm_directory_name ++ "/manifest.bin");
    const key_path = primary_lsm_directory_name ++ "/" ++ directory_key.basename;
    const managed = physical and wal_checkpoint.isManagedVersion(manifest.primary.artifact_version);
    if (manifestContainsArtifact(manifest, key_path) != managed) return error.InvalidNativeBackupManifest;
    if (physical) {
        if (has_store or !has_lsm_manifest) return error.InvalidNativeBackupManifest;
    } else if (!has_store or has_lsm_manifest) {
        return error.InvalidNativeBackupManifest;
    }

    for (manifest.artifacts) |artifact| {
        if (!std.mem.startsWith(u8, artifact.path, primary_lsm_directory_name ++ "/")) continue;
        if (std.mem.eql(u8, artifact.path, key_path)) {
            if (artifact.size_bytes == 0 or artifact.size_bytes > directory_key.max_envelope_bytes) return error.InvalidNativeBackupManifest;
            continue;
        }
        if (!physical or !validLsmCheckpointArtifactPath(artifact.path))
            return error.InvalidNativeBackupManifest;
    }
}

test "directory native checkpoint credentials reject unknown physical versions before mounting" {
    const mount: @import("protection.zig").Mount = .{ .primary = null };
    const io = std.testing.io;
    const plain = try mount.checkpoint(io, 1);
    try std.testing.expect(plain.directory_key == null and plain.wal_protection == null);
    try std.testing.expect(plain.backend.read_only and !plain.backend.create_if_missing);
    for ([_]u32{ 2, wal_checkpoint.directory_aes_version }) |v|
        try std.testing.expectError(error.LsmWalKeyRequired, mount.checkpoint(io, v));
    try std.testing.expectError(error.LsmDirectoryKeyRequired, mount.checkpoint(io, wal_checkpoint.managed_aes_version));
    for ([_]u32{ 0, 3, 4, 5, 8, std.math.maxInt(u32) }) |v| {
        try std.testing.expectError(error.InvalidNativeBackupManifest, mount.checkpoint(io, v));
        try std.testing.expectError(error.InvalidNativeBackupManifest, validatePrimary(.{
            .source_backend = "lsm",
            .artifact_format = "antfly-lsm-checkpoint",
            .artifact_version = v,
        }));
    }
}

test "native backup origin releases the encoded protected manifest before restore" {
    const hash: [64]u8 = @splat('a');
    const files = [_]Artifact{
        .{ .path = "primary-lsm/" ++ directory_key.basename, .install_path = directory_key.basename, .role = .primary, .size_bytes = 256, .sha256 = &hash, .projection_name = "" },
        .{ .path = "primary-lsm/manifest.bin", .install_path = "manifest.bin", .role = .primary, .size_bytes = 128, .sha256 = &hash, .projection_name = "" },
    };
    var snapshot: Manifest = .{
        .format_version = protected_format_version,
        .capture_target_sequence = 1,
        .artifacts = &files,
        .projections = &.{},
        .primary = .{
            .source_backend = "lsm",
            .artifact_format = "antfly-lsm-checkpoint",
            .artifact_version = wal_checkpoint.managed_aes_version,
            .row_policy_digest = @as([32]u8, @splat(17)),
        },
    };
    const json = try std.json.Stringify.valueAlloc(std.testing.allocator, snapshot, .{});
    defer std.testing.allocator.free(json);

    var measured = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const a = measured.allocator();
    {
        // Trailing whitespace increases the encoded size without adding a
        // second large logical inventory to the live restore handle.
        const encoded_len = 256 * 1024;
        const raw = try a.alloc(u8, encoded_len);
        @memcpy(raw[0..json.len], json);
        @memset(raw[json.len..], ' ');
        var loaded = try parseOwnedManifestBytes(a, raw);
        defer loaded.deinit();
        try std.testing.expect(measured.allocated_bytes - measured.freed_bytes < encoded_len);
        try std.testing.expectEqualDeep(snapshot.artifacts, loaded.value().artifacts);
        try std.testing.expectEqualDeep(snapshot.primary.row_policy_digest, loaded.value().primary.row_policy_digest);
        try std.testing.expectEqual(@as(u64, encoded_len + 384), try declaredGenerationBytes(loaded.value(), encoded_len));
    }
    // Both syntax errors and an otherwise valid checkpoint missing its
    // wrapped key must release ownership on the failure path too.
    try std.testing.expectError(error.InvalidNativeBackupManifest, parseOwnedManifestBytes(a, try a.dupe(u8, "{")));
    snapshot.artifacts = files[1..];
    const incomplete = try std.json.Stringify.valueAlloc(a, snapshot, .{});
    try std.testing.expectError(error.InvalidNativeBackupManifest, parseOwnedManifestBytes(a, incomplete));
    try std.testing.expectEqual(measured.allocated_bytes, measured.freed_bytes);
}

test "native backup origin releases a repair name if growing the repair list fails" {
    var measured = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
    var generation: LoadedManifest = .{ .alloc = measured.allocator(), .parsed = undefined };
    defer generation.invalid_projections.deinit(generation.alloc);
    try std.testing.expectError(error.OutOfMemory, generation.invalidateProjection("search", .missing_artifact));
    try std.testing.expectEqual(0, generation.invalid_projections.items.len);
    try std.testing.expectEqual(measured.allocated_bytes, measured.freed_bytes);
}

test "directory native checkpoint inventory requires the bounded wrapped key for managed versions" {
    var files = [_]Artifact{
        .{ .path = "primary-lsm/" ++ directory_key.basename, .role = .primary, .size_bytes = 256, .sha256 = "", .projection_name = "" },
        .{ .path = "primary-lsm/manifest.bin", .role = .primary, .size_bytes = 128, .sha256 = "", .projection_name = "" },
    };
    var manifest = Manifest{ .format_version = format_version, .capture_target_sequence = 0, .artifacts = &files, .projections = &.{}, .primary = .{ .source_backend = "lsm", .artifact_format = "antfly-lsm-checkpoint", .artifact_version = wal_checkpoint.managed_aes_version } };
    try validatePrimaryInventory(&manifest);
    files[0].size_bytes = directory_key.max_envelope_bytes + 1;
    try std.testing.expectError(error.InvalidNativeBackupManifest, validatePrimaryInventory(&manifest));
    files[0].size_bytes = 256;
    manifest.artifacts = files[1..];
    try std.testing.expectError(error.InvalidNativeBackupManifest, validatePrimaryInventory(&manifest));
    manifest.primary.artifact_version = 1;
    try validatePrimary(manifest.primary);
    try validatePrimaryInventory(&manifest);
    for ([_]u32{ 3, 4, 5 }) |unsupported| {
        manifest.primary.artifact_version = unsupported;
        try std.testing.expectError(error.InvalidNativeBackupManifest, validatePrimary(manifest.primary));
    }
    manifest.primary.artifact_version = wal_checkpoint.directory_aes_version;
    try validatePrimary(manifest.primary);
    try validatePrimaryInventory(&manifest);
    manifest.artifacts = &files;
    try std.testing.expectError(error.InvalidNativeBackupManifest, validatePrimaryInventory(&manifest));
}

fn validLsmCheckpointArtifactPath(path: []const u8) bool {
    const prefix = primary_lsm_directory_name ++ "/";
    const relative = path[prefix.len..];
    if (std.mem.eql(u8, relative, "manifest.bin")) return true;
    const runs_prefix = "runs/";
    if (!std.mem.startsWith(u8, relative, runs_prefix) or
        !std.mem.endsWith(u8, relative, ".tbl")) return false;
    const run_id = relative[runs_prefix.len .. relative.len - ".tbl".len];
    if (run_id.len == 0 or std.mem.indexOfScalar(u8, run_id, '/') != null) return false;
    _ = std.fmt.parseInt(u64, run_id, 10) catch return false;
    return true;
}

fn isGeneratedArtifact(path: []const u8) bool {
    return std.mem.startsWith(u8, path, "source-vectors/") or
        std.mem.startsWith(u8, path, indexes_directory_name ++ "/") or
        std.mem.startsWith(u8, path, primary_lsm_directory_name ++ "/") or
        std.mem.eql(u8, path, applied_checkpoint_file_name) or
        std.mem.eql(u8, path, repair_checkpoint_file_name);
}

fn collectArtifacts(
    alloc: Allocator,
    io: Io,
    root: []const u8,
    projections: []const Projection,
    cancellation: CancellationToken,
) !std.ArrayListUnmanaged(OwnedArtifact) {
    var result = std.ArrayListUnmanaged(OwnedArtifact).empty;
    errdefer {
        for (result.items) |*artifact| artifact.deinit(alloc);
        result.deinit(alloc);
    }
    var dir = if (std.fs.path.isAbsolute(root))
        try std.Io.Dir.openDirAbsolute(io, root, .{ .iterate = true })
    else
        try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true });
    defer dir.close(io);
    var walker = try dir.walk(alloc);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        try ensureActive(cancellation);
        switch (entry.kind) {
            .directory => {},
            .file => {
                if (std.mem.eql(u8, entry.path, manifest_file_name)) continue;
                if (result.items.len == max_artifacts) return error.NativeBackupManifestTooLarge;
                try validateRelativePath(entry.path);
                const path = try alloc.dupe(u8, entry.path);
                errdefer alloc.free(path);
                const absolute = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, entry.path });
                defer alloc.free(absolute);
                const stat = try statRegularFile(io, absolute);
                var digest: [Sha256.digest_length]u8 = undefined;
                try hashFile(io, absolute, stat, &digest, cancellation);
                const hex = std.fmt.bytesToHex(digest, .lower);
                const sha256 = try alloc.dupe(u8, &hex);
                errdefer alloc.free(sha256);
                const ownership = try artifactOwnership(entry.path, projections);
                const install_path = try artifactInstallPathAlloc(alloc, entry.path, ownership.role);
                errdefer alloc.free(install_path);
                try result.append(alloc, .{
                    .path = path,
                    .install_path = install_path,
                    .size_bytes = stat.size,
                    .sha256 = sha256,
                    .role = ownership.role,
                    .projection_name = ownership.projection_name,
                });
            },
            else => return error.UnsupportedFileType,
        }
    }
    stable_sort.sort(OwnedArtifact, result.items, {}, struct {
        fn lessThan(_: void, lhs: OwnedArtifact, rhs: OwnedArtifact) bool {
            return std.mem.order(u8, lhs.path, rhs.path) == .lt;
        }
    }.lessThan);
    return result;
}

const ArtifactOwnership = struct {
    role: ArtifactRole,
    projection_name: []const u8 = "",
};

fn artifactInstallPathAlloc(alloc: Allocator, snapshot_path: []const u8, role: ArtifactRole) ![]u8 {
    return try alloc.dupe(u8, try artifactInstallPath(snapshot_path, role));
}

fn artifactInstallPath(snapshot_path: []const u8, role: ArtifactRole) ![]const u8 {
    const install_path = switch (role) {
        .shared_acceleration => blk: {
            const prefix = indexes_directory_name ++ "/";
            if (!std.mem.startsWith(u8, snapshot_path, prefix))
                return error.InvalidNativeBackupArtifactPath;
            break :blk snapshot_path[prefix.len..];
        },
        .primary => if (std.mem.startsWith(u8, snapshot_path, primary_lsm_directory_name ++ "/"))
            snapshot_path[(primary_lsm_directory_name ++ "/").len..]
        else
            snapshot_path,
        .projection, .metadata => snapshot_path,
        .legacy => return error.InvalidNativeBackupManifest,
    };
    if (install_path.len == 0) return error.InvalidNativeBackupArtifactPath;
    try validateRelativePath(install_path);
    return install_path;
}

fn artifactOwnership(path: []const u8, projections: []const Projection) !ArtifactOwnership {
    if (std.mem.eql(u8, path, "store.bin") or
        std.mem.eql(u8, path, "change-journal.bin") or
        std.mem.startsWith(u8, path, "source-vectors/") or
        std.mem.startsWith(u8, path, primary_lsm_directory_name ++ "/"))
    {
        return .{ .role = .primary };
    }
    if (std.mem.eql(u8, path, applied_checkpoint_file_name) or
        std.mem.eql(u8, path, repair_checkpoint_file_name))
    {
        return .{ .role = .metadata };
    }
    if (std.mem.startsWith(u8, path, indexes_directory_name ++ "/")) {
        const suffix = path[(indexes_directory_name ++ "/").len..];
        const separator = std.mem.indexOfScalar(u8, suffix, '/') orelse
            return error.InvalidNativeBackupArtifactPath;
        const index_name = suffix[0..separator];
        if (std.mem.eql(u8, index_name, "vector-blocks"))
            return .{ .role = .shared_acceleration };
        const projection_index = findProjectionIndex(projections, index_name) orelse
            return error.NativeBackupProjectionMismatch;
        return .{ .role = .projection, .projection_name = projections[projection_index].name };
    }
    return error.InvalidNativeBackupManifest;
}

fn findProjectionIndex(projections: []const Projection, name: []const u8) ?usize {
    var low: usize = 0;
    var high = projections.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        switch (std.mem.order(u8, projections[mid].name, name)) {
            .lt => low = mid + 1,
            .gt => high = mid,
            .eq => return mid,
        }
    }
    return null;
}

const WalFrames = @import("../protected_vector_wal.zig");

pub const ProjectionCiphers = struct {
    aes256_gcm_artifacts: u64 = 0,
    wal_extents: u64 = 0,
    wal_ciphers: WalFrames.CipherCounts = .{},
    cipher_free_controls: u64 = 0,

    pub fn total(self: ProjectionCiphers) u64 {
        return self.aes256_gcm_artifacts +
            self.wal_extents + self.cipher_free_controls;
    }

    fn addControl(self: *ProjectionCiphers, control: WalFrames.VerifiedControl) void {
        switch (control.suite) {
            .aes256_gcm => self.aes256_gcm_artifacts += 1,
        }
    }

    fn addWal(self: *ProjectionCiphers, counts: WalFrames.CipherCounts) void {
        self.wal_extents += 1;
        self.wal_ciphers.aes256_gcm_records += counts.aes256_gcm_records;
    }

    fn addRun(self: *ProjectionCiphers, suite: @import("../lsm_backend/run_cipher.zig").Suite) void {
        switch (suite) {
            .aes_256_gcm => self.aes256_gcm_artifacts += 1,
        }
    }

    fn addCheckpoint(self: *ProjectionCiphers, checkpoint: @import("managed_primary_transfer.zig").CipherInventory) void {
        self.aes256_gcm_artifacts += checkpoint.aes256_gcm_runs;
        self.aes256_gcm_artifacts += 1;
    }
};

const IndexLsmScope = @import("../lsm_backend/wal_cipher.zig").IndexLsmScope;
const graph_checkpoints = [_]struct { path: []const u8, scope: IndexLsmScope }{
    .{ .path = "forward/manifest.bin", .scope = .graph_forward },
    .{ .path = "reverse/manifest.bin", .scope = .graph_reverse },
};

fn hasGraphCheckpoints(snapshot: *const Manifest, name: []const u8) bool {
    // The validated artifact inventory is sorted and names are at most 255 bytes.
    var path: ["indexes/".len + 255 + "/forward/manifest.bin".len]u8 = undefined;
    inline for (graph_checkpoints) |entry| {
        const required = std.fmt.bufPrint(&path, "indexes/{s}/" ++ entry.path, .{name}) catch return false;
        const artifact = findArtifact(snapshot, required) orelse return false;
        if (artifact.role != .projection or !std.mem.eql(u8, artifact.projection_name, name)) return false;
    }
    return true;
}

const ProjectionArtifactPath = struct {
    rest: []const u8,
    projection: Projection,

    fn parse(artifact: Artifact, projections: []const Projection) ?ProjectionArtifactPath {
        if (artifact.role != .projection) return null;
        const idx = findProjectionIndex(projections, artifact.projection_name) orelse return null;
        const projection = projections[idx];
        if (projection.artifact_state != .complete) return null;
        if (!std.mem.startsWith(u8, artifact.path, "indexes/")) return null;
        const suffix = artifact.path["indexes/".len..];
        if (suffix.len <= projection.name.len or !std.mem.startsWith(u8, suffix, projection.name) or
            suffix[projection.name.len] != '/') return null;
        return .{ .rest = suffix[projection.name.len + 1 ..], .projection = projection };
    }

    fn checkpointScope(self: ProjectionArtifactPath) ?IndexLsmScope {
        if (std.mem.eql(u8, self.projection.kind, "full_text")) {
            if (std.mem.eql(u8, self.rest, "index/manifest.bin")) return .text_catalog;
            if (std.mem.eql(u8, self.rest, "wal/manifest.bin")) return .text_wal;
        }
        if (std.mem.eql(u8, self.projection.kind, "graph")) {
            inline for (graph_checkpoints) |entry| {
                if (std.mem.eql(u8, self.rest, entry.path)) return entry.scope;
            }
        }
        if (!std.mem.eql(u8, self.rest, "manifest.bin")) return null;
        if (std.mem.eql(u8, self.projection.kind, "sparse_vector")) return .sparse;
        if (std.mem.eql(u8, self.projection.kind, "dense_vector")) return .hbc_compatibility;
        return null;
    }
};

fn numberedArtifact(path: []const u8, prefix: []const u8, suffix: []const u8) ?u64 {
    if (path.len <= prefix.len + suffix.len or !std.mem.startsWith(u8, path, prefix) or
        !std.mem.endsWith(u8, path, suffix)) return null;
    const digits = path[prefix.len .. path.len - suffix.len];
    for (digits) |digit| if (!std.ascii.isDigit(digit)) return null;
    return std.fmt.parseUnsigned(u64, digits, 10) catch null;
}

const ArtifactCipher = @import("../lsm_backend/run_cipher.zig");
const DirectoryProtection = @import("../lsm_backend/wal_cipher.zig").Protection;
const PostingScope = @import("../protected_posting_segment.zig").Scope;

const AuditTree = @import("native_audit_tree.zig").Tree;

fn inspectArtifactRun(tree: AuditTree, artifact: Artifact, key: *const ArtifactCipher.Protection, id: u64) !ArtifactCipher.Suite {
    var source = try tree.open(artifact.path);
    defer source.close();
    if (source.len() != artifact.size_bytes) return error.BackupArtifactIntegrityMismatch;
    var reader = try ArtifactCipher.Reader.open(source, key, id);
    defer reader.deinit();
    return reader.suite;
}

fn verifyPostingAuthority(tree: AuditTree, artifact: Artifact, scope: PostingScope) !void {
    const posting = @import("../posting_segment_store.zig");
    const expected = posting.authorityReceipt(scope);
    var actual: [32]u8 = undefined;
    if (expected.length != actual.len or artifact.size_bytes != actual.len) return error.BackupArtifactIntegrityMismatch;
    var source = try tree.open(artifact.path);
    defer source.close();
    if (source.len() != actual.len) return error.BackupArtifactIntegrityMismatch;
    try source.readInto(0, &actual);
    if (!std.crypto.timing_safe.eql([32]u8, expected.data, actual)) return error.BackupArtifactIntegrityMismatch;
}

fn inspectVectorBlock(tree: AuditTree, artifact: Artifact, parent: *const DirectoryProtection, prefix: []const u8) !?ArtifactCipher.Suite {
    if (!std.mem.startsWith(u8, artifact.path, prefix)) return null;
    const name = artifact.path[prefix.len..];
    const separator = std.mem.indexOfScalar(u8, name, '-') orelse return null;
    const generation = numberedArtifact(name[0..separator], "", "") orelse return null;
    const shard_id = std.math.cast(u32, numberedArtifact(name[separator + 1 ..], "", ".afvb") orelse return null) orelse return null;
    var scope = @import("../protected_vector_block.zig").shardScope(parent, shard_id);
    defer scope.deinit();
    const key = if (scope.runs) |*protection| protection else return error.InvalidNativeBackupManifest;
    return try inspectArtifactRun(tree, artifact, key, generation);
}

const ArchivedWalAudit = struct {
    alloc: Allocator,
    tree: AuditTree,
    snapshot: *const Manifest,
    cancellation: CancellationToken,
    result: *ProjectionCiphers,

    fn readControl(self: ArchivedWalAudit, artifact: Artifact, max_plain_bytes: usize) ![]u8 {
        if (artifact.size_bytes > max_plain_bytes + WalFrames.manifest_overhead) return error.InvalidNativeBackupManifest;
        var source = try self.tree.open(artifact.path);
        defer source.close();
        if (source.len() != artifact.size_bytes) return error.BackupArtifactIntegrityMismatch;
        const bytes = try self.alloc.alloc(u8, @intCast(source.len()));
        errdefer self.alloc.free(bytes);
        try source.readInto(0, bytes);
        return bytes;
    }

    /// CURRENT selects exact files within one retained generation. The outer
    /// inventory authenticates listed files but cannot detect an omitted block.
    /// Resolve each reference in that same inventory before counting the cut.
    fn member(self: ArchivedWalAudit, current: Artifact, comptime name: []const u8, args: anytype) !?Artifact {
        try ensureActive(self.cancellation);
        const directory = std.fs.path.dirnamePosix(current.path) orelse return error.InvalidNativeBackupManifest;
        var buffer: [std.fs.max_path_bytes]u8 = undefined;
        const path = std.fmt.bufPrint(&buffer, "{s}/" ++ name, .{directory} ++ args) catch return error.InvalidNativeBackupManifest;
        const artifact = findArtifact(self.snapshot, path) orelse return null;
        if (artifact.role != current.role or !std.mem.eql(u8, artifact.projection_name, current.projection_name))
            return error.InvalidNativeBackupManifest;
        return artifact;
    }

    fn verifyExtent(self: ArchivedWalAudit, current: Artifact, scope: *const DirectoryProtection, generation: u64, bytes: u64, comptime suffix: []const u8, comptime magic: *const [4]u8) !void {
        const artifact = (try self.member(current, "wal-{d}" ++ suffix, .{generation})) orelse {
            if (bytes == 0) return;
            return error.BackupArtifactMissing;
        };
        var source = try self.tree.open(artifact.path);
        defer source.close();
        if (source.len() != artifact.size_bytes) return error.BackupArtifactIntegrityMismatch;
        const committed = std.math.cast(usize, bytes) orelse return error.BackupInputLimitExceeded;
        self.result.addWal(try WalFrames.inspectSourceCiphers(
            self.alloc,
            scope,
            source,
            generation,
            committed,
            magic,
            self.cancellation,
        ));
    }

    fn verifyVector(self: ArchivedWalAudit, artifact: Artifact, owner: *const DirectoryProtection) !void {
        const bytes = try self.readControl(artifact, WalFrames.max_vector_manifest_bytes);
        defer self.alloc.free(bytes);
        defer std.crypto.secureZero(u8, bytes);
        const control = try WalFrames.inspectManifest(owner, bytes);
        var decoded = try @import("antfly_vectorindex").vector_block_manifest.decodeAlloc(self.alloc, control.payload);
        defer decoded.deinit(self.alloc);
        const manifest = &decoded.manifest;
        for (manifest.segments) |segment| {
            const block = (try self.member(artifact, "block-{d}-{d}.afvb", .{ segment.generation, segment.shard_id })) orelse
                return error.BackupArtifactMissing;
            if (block.size_bytes != try ArtifactCipher.physicalSize(segment.bytes)) return error.BackupArtifactIntegrityMismatch;
        }
        var wal = WalFrames.vectorScope(owner);
        defer wal.deinit();
        for (manifest.sealed_wals.slice()) |extent| {
            try self.verifyExtent(artifact, &wal, extent.generation, extent.committed_bytes, ".afvw", WalFrames.frame_magic);
        }
        const active = manifest.wal_committed_bytes - try manifest.sealed_wals.bytes();
        try self.verifyExtent(artifact, &wal, manifest.wal_generation, active, ".afvw", WalFrames.frame_magic);
        self.result.addControl(control);
    }

    fn verifyPosting(self: ArchivedWalAudit, artifact: Artifact, wal: *const DirectoryProtection) !void {
        const Checkpoint = @import("antfly_vectorindex").posting_wal.Checkpoint;
        const bytes = try self.readControl(artifact, Checkpoint.encoded_len);
        defer self.alloc.free(bytes);
        defer std.crypto.secureZero(u8, bytes);
        var key = WalFrames.postingControlScope(wal);
        defer key.deinit();
        const control = try WalFrames.inspectControl(&key, bytes, WalFrames.posting_manifest_magic);
        const checkpoint = try Checkpoint.decode(control.payload);
        if (checkpoint.wal_generation == 0) return error.InvalidNativeBackupManifest;
        _ = (try self.member(artifact, "{s}", .{@import("../posting_segment_store.zig").authority_name})) orelse
            return error.BackupArtifactMissing;
        for (0..checkpoint.segmentCount()) |index| {
            _ = (try self.member(artifact, "segment-{d}.afps", .{checkpoint.segment(index).generation})) orelse
                return error.BackupArtifactMissing;
        }
        for (checkpoint.sealed_wals[0..checkpoint.sealed_wal_count]) |extent| {
            try self.verifyExtent(artifact, wal, extent.generation, extent.committed_bytes, ".afpw", WalFrames.posting_frame_magic);
        }
        const active = checkpoint.wal_committed_bytes - checkpoint.sealedWalBytes();
        try self.verifyExtent(artifact, wal, checkpoint.wal_generation, active, ".afpw", WalFrames.posting_frame_magic);
        self.result.addControl(control);
    }
};

/// The caller has verified the shard tree against the bundled table manifest.
/// Use enrolled, per-index scopes to identify the actual archived cipher;
/// unsupported formats stay outside the classified artifact count.
pub fn inspectMountedProjectionCiphers(alloc: Allocator, io: Io, root: []const u8, snapshot: *const Manifest, parent: *const DirectoryProtection, cancellation: CancellationToken) !ProjectionCiphers {
    const directory = try std.Io.Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
    defer directory.close(io);
    return inspectProjectionCiphers(.{ .allocator = alloc, .io = io, .root = .{ .directory = directory } }, snapshot, parent, cancellation);
}

pub fn inspectProjectionCiphers(tree: AuditTree, snapshot: *const Manifest, parent: *const DirectoryProtection, cancellation: CancellationToken) !ProjectionCiphers {
    const alloc = tree.allocator;
    const io = tree.io;
    // Repair can recover from a missing direction. Retirement evidence
    // must still establish the dependencies of the entire retained pair.
    if (parent.index_format == .primary) {
        for (snapshot.artifacts) |artifact| {
            try ensureActive(cancellation);
            if (artifact.role == .projection or artifact.role == .shared_acceleration or
                std.mem.startsWith(u8, artifact.path, "source-vectors/"))
                return error.LsmDirectoryIndexProtectionRequired;
        }
    }
    for (snapshot.projections) |projection| {
        try ensureActive(cancellation);
        if (projection.artifact_state == .complete and std.mem.eql(u8, projection.kind, "graph") and
            !hasGraphCheckpoints(snapshot, projection.name)) return error.InvalidNativeBackupManifest;
    }
    var result: ProjectionCiphers = .{};
    const wal_audit: ArchivedWalAudit = .{
        .alloc = alloc,
        .tree = tree,
        .snapshot = snapshot,
        .cancellation = cancellation,
        .result = &result,
    };
    for (snapshot.artifacts) |artifact| {
        try ensureActive(cancellation);
        if (std.mem.eql(u8, artifact.path, repair_checkpoint_file_name)) {
            if (artifact.role != .metadata or artifact.size_bytes > repair_checkpoint.max_sealed_bytes)
                return error.InvalidNativeBackupManifest;
            var source = try tree.open(artifact.path);
            defer source.close();
            if (source.len() != artifact.size_bytes) return error.BackupArtifactIntegrityMismatch;
            const raw = try alloc.alloc(u8, @intCast(artifact.size_bytes));
            defer alloc.free(raw);
            try source.readInto(0, raw);
            var state = try repair_checkpoint.decodeCheckpoint(alloc, parent, raw);
            defer state.deinit(alloc);
            if (state.entries.items.len != 0) return error.NativeBackupRepairStateNotQuiescent;
            continue;
        }
        if (artifact.role == .shared_acceleration and
            std.mem.eql(u8, artifact.path, "indexes/vector-blocks/CURRENT"))
        {
            try wal_audit.verifyVector(artifact, parent);
            continue;
        }
        if (artifact.role == .primary and std.mem.eql(u8, artifact.path, "source-vectors/CURRENT")) {
            {
                var scope = parent.deriveSourceVectors() orelse return error.LsmDirectoryIndexProtectionRequired;
                defer scope.deinit();
                try wal_audit.verifyVector(artifact, &scope);
            }
            continue;
        }
        if (artifact.role == .shared_acceleration) {
            if (try inspectVectorBlock(tree, artifact, parent, "indexes/vector-blocks/block-")) |suite| result.addRun(suite);
            continue;
        }
        if (artifact.role == .primary and std.mem.startsWith(u8, artifact.path, "source-vectors/block-")) {
            {
                var scope = parent.deriveSourceVectors() orelse return error.LsmDirectoryIndexProtectionRequired;
                defer scope.deinit();
                if (try inspectVectorBlock(tree, artifact, &scope, "source-vectors/block-")) |suite| result.addRun(suite);
            }
            continue;
        }
        const path = ProjectionArtifactPath.parse(artifact, snapshot.projections) orelse continue;
        if (path.checkpointScope()) |scope| {
            var key = try scope.deriveEnrolled(parent, path.projection.name);
            defer key.deinit();
            const relative = std.fs.path.dirnamePosix(artifact.path) orelse return error.InvalidNativeBackupManifest;
            try ensureActive(cancellation);
            const primary_transfer = @import("managed_primary_transfer.zig");
            const inventory = switch (tree.root) {
                .directory => |directory| blk: {
                    const child = try directory.openDir(io, relative, .{ .iterate = true, .follow_symlinks = false });
                    defer child.close(io);
                    break :blk try primary_transfer.inspectCiphersInDirectory(alloc, io, child, &key, cancellation);
                },
                .archive => |archive| blk: {
                    const path_root = try std.fs.path.join(alloc, &.{ archive.path, relative });
                    defer alloc.free(path_root);
                    var child = tree;
                    child.root.archive.path = path_root;
                    break :blk try primary_transfer.inspectArchivedCiphers(child, &key, cancellation);
                },
            };
            result.addCheckpoint(inventory);
            continue;
        }
        const index_name = path.projection.name;
        if (std.mem.eql(u8, path.projection.kind, "full_text")) {
            const id = numberedArtifact(path.rest, "segments/", ".seg") orelse continue;
            const text = @import("../protected_text_segment.zig");
            var scope = try text.directoryMainScope(parent, index_name);
            defer scope.deinit();
            var key = text.directorySegmentProtection(&scope);
            defer key.deinit();
            result.addRun(try inspectArtifactRun(tree, artifact, &key, id));
        } else if (std.mem.eql(u8, path.projection.kind, "dense_vector")) {
            if (std.mem.eql(u8, path.rest, "posting-segments/" ++ @import("../posting_segment_store.zig").authority_name)) {
                // AUTHORITY authenticates a fixed marker with a MAC.
                try verifyPostingAuthority(tree, artifact, try PostingScope.init(parent, index_name));
                result.cipher_free_controls += 1;
                continue;
            }
            if (std.mem.eql(u8, path.rest, "posting-segments/CURRENT")) {
                var scope = (try PostingScope.init(parent, index_name)).walOwner();
                defer scope.deinit();
                try wal_audit.verifyPosting(artifact, &scope);
                continue;
            }
            // Capture preserves the graph basename. It identifies the
            // writer even when a retained tree outlives a mode change.
            const replicated = std.mem.eql(u8, path.rest, @import("../leann_replicated.zig").file_name);
            if (replicated or std.mem.eql(u8, path.rest, @import("../leann_store.zig").file_name)) {
                var key = try @import("../leann_store.zig").directoryGraphProtection(parent, io, index_name);
                defer key.deinit();
                result.addRun(try inspectArtifactRun(tree, artifact, &key, @intFromBool(replicated)));
            } else {
                const id = numberedArtifact(path.rest, "posting-segments/segment-", ".afps") orelse continue;
                var key = (try PostingScope.init(parent, index_name)).derive();
                defer key.deinit();
                result.addRun(try inspectArtifactRun(tree, artifact, &key, id));
            }
        }
    }
    return result;
}

/// The caller has verified the archive's shard tree and byte count. Recognize
/// the optional coordinator metadata only when it accounts for the difference
/// between that count and the declared generation.
pub fn inspectExportReceipt(alloc: Allocator, io: Io, root: []const u8, manifest: *const Manifest, manifest_bytes: u64, tree_bytes: u64) !bool {
    const dir = try std.Io.Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
    defer dir.close(io);
    return inspectTreeExportReceipt(.{ .allocator = alloc, .io = io, .root = .{ .directory = dir } }, manifest, manifest_bytes, tree_bytes);
}

pub fn inspectTreeExportReceipt(tree: AuditTree, manifest: *const Manifest, manifest_bytes: u64, tree_bytes: u64) !bool {
    const seal = @import("native_backup_seal.zig");
    if (findArtifact(manifest, seal.export_receipt_name) != null) return false;
    var source = tree.open(seal.export_receipt_name) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    defer source.close();
    var buffer: [seal.max_export_receipt_bytes]u8 = undefined;
    if (source.len() > buffer.len) return false;
    const encoded = buffer[0..@intCast(source.len())];
    try source.readInto(0, encoded);
    const generation_bytes = try declaredGenerationBytes(manifest, manifest_bytes);
    seal.validateExportEnvelope(tree.allocator, encoded, generation_bytes, tree_bytes) catch |err| switch (err) {
        error.BackupArtifactIntegrityMismatch => return false,
        else => return err,
    };
    return true;
}

fn validateCompleteInventory(
    alloc: Allocator,
    io: Io,
    root: []const u8,
    manifest: *const Manifest,
    manifest_bytes: u64,
    cancellation: CancellationToken,
) !void {
    var dir = if (std.fs.path.isAbsolute(root))
        try std.Io.Dir.openDirAbsolute(io, root, .{ .iterate = true })
    else
        try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true });
    defer dir.close(io);
    var walker = try dir.walk(alloc);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        try ensureActive(cancellation);
        switch (entry.kind) {
            .directory => {},
            .file => {
                if (std.mem.eql(u8, entry.path, manifest_file_name)) continue;
                const seal = @import("native_backup_seal.zig");
                if (std.mem.eql(u8, entry.path, seal.export_receipt_name)) {
                    // This auxiliary envelope is emitted after the immutable
                    // generation inventory. It is not installed or accepted
                    // as cohort authority; all declared artifacts were hashed
                    // above and every other undeclared file remains rejected.
                    const receipt_path = try std.fs.path.join(alloc, &.{ root, entry.path });
                    defer alloc.free(receipt_path);
                    const receipt = try readFileAlloc(alloc, io, receipt_path, seal.max_export_receipt_bytes);
                    defer alloc.free(receipt);
                    const generation_bytes = try declaredGenerationBytes(manifest, manifest_bytes);
                    const tree_bytes = try std.math.add(u64, generation_bytes, receipt.len);
                    try seal.validateExportEnvelope(alloc, receipt, generation_bytes, tree_bytes);
                    continue;
                }
                if (!manifestContainsArtifact(manifest, entry.path))
                    return error.InvalidNativeBackupManifest;
            },
            else => return error.UnsupportedFileType,
        }
    }
}

fn manifestContainsArtifact(manifest: *const Manifest, path: []const u8) bool {
    return findArtifact(manifest, path) != null;
}

fn findArtifact(manifest: *const Manifest, path: []const u8) ?Artifact {
    var low: usize = 0;
    var high = manifest.artifacts.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        switch (std.mem.order(u8, manifest.artifacts[mid].path, path)) {
            .lt => low = mid + 1,
            .gt => high = mid,
            .eq => return manifest.artifacts[mid],
        }
    }
    return null;
}

fn validateRelativePath(path: []const u8) !void {
    if (path.len == 0 or path.len > 4096 or std.fs.path.isAbsolute(path) or
        std.mem.indexOfScalar(u8, path, '\\') != null or
        std.mem.indexOfScalar(u8, path, 0) != null)
    {
        return error.InvalidNativeBackupArtifactPath;
    }
    var components = std.mem.splitScalar(u8, path, '/');
    while (components.next()) |component| {
        if (component.len == 0 or std.mem.eql(u8, component, ".") or std.mem.eql(u8, component, ".."))
            return error.InvalidNativeBackupArtifactPath;
    }
}

fn ensureActive(cancellation: CancellationToken) !void {
    try cancellation.check();
}

pub fn copyFileDurableCancellableWithSink(
    io: Io,
    source_path: []const u8,
    destination_path: []const u8,
    cancellation: CancellationToken,
    sink: ?native_artifact_sink.Sink,
) !u64 {
    return copyArtifact(io, source_path, destination_path, cancellation, sink, null);
}

// A staged manifest is re-opened only when publishing the decoder. Check
// the bytes copied, even if the caller already parsed this path on admission.
pub fn copyVerifiedManifest(
    io: Io,
    source_path: []const u8,
    destination_path: []const u8,
    size: u64,
    sha256: []const u8,
    cancellation: CancellationToken,
) !void {
    if (size == 0 or size > max_manifest_bytes or sha256.len != Sha256.digest_length * 2)
        return error.NativeBackupArtifactIntegrityMismatch;
    _ = try copyArtifact(io, source_path, destination_path, cancellation, null, .{ .size_bytes = size, .sha256 = sha256 });
}

const ExpectedFile = struct {
    size_bytes: u64,
    sha256: []const u8,

    fn fromArtifact(artifact: Artifact) ExpectedFile {
        return .{ .size_bytes = artifact.size_bytes, .sha256 = artifact.sha256 };
    }
};

fn copyArtifact(
    io: Io,
    source_path: []const u8,
    destination_path: []const u8,
    cancellation: CancellationToken,
    sink: ?native_artifact_sink.Sink,
    expected: ?ExpectedFile,
) !u64 {
    if (std.fs.path.dirname(destination_path)) |parent| try fs_paths.createDirPathPortable(io, parent);
    var source = if (std.fs.path.isAbsolute(source_path))
        try std.Io.Dir.openFileAbsolute(io, source_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, source_path, .{});
    defer source.close(io);
    const initial = try source.stat(io);
    if (initial.kind != .file) return error.UnsupportedFileType;
    if (expected) |artifact| if (initial.size != artifact.size_bytes) return error.NativeBackupArtifactIntegrityMismatch;

    var destination = try snapshot_files.createFile(io, .cwd(), destination_path, .replace);
    errdefer if (expected != null) std.Io.Dir.cwd().deleteFile(io, destination_path) catch {};
    defer destination.close(io);
    var writer_buffer: [64 * 1024]u8 = undefined;
    var writer = destination.writer(io, &writer_buffer);
    var buffer: [256 * 1024]u8 = undefined;
    var hasher = Sha256.init(.{});
    var offset: u64 = 0;
    while (offset < initial.size) {
        try ensureActive(cancellation);
        const wanted: usize = @intCast(@min(initial.size - offset, buffer.len));
        const read = try source.readPositionalAll(io, buffer[0..wanted], offset);
        if (read != wanted) return error.SourceFileChanged;
        try writer.interface.writeAll(buffer[0..read]);
        if (sink != null or expected != null) hasher.update(buffer[0..read]);
        offset += read;
    }
    try writer.end();
    try ensureActive(cancellation);
    const final = try source.stat(io);
    if (final.size != initial.size or !std.meta.eql(final.mtime, initial.mtime))
        return error.SourceFileChanged;
    var digest: [Sha256.digest_length]u8 = undefined;
    if (sink != null or expected != null) {
        hasher.final(&digest);
        // The copy opens the source again after inventory preflight. Compare
        // the bytes actually written before accepting the staged artifact.
        if (expected) |artifact| if (!std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), artifact.sha256))
            return error.NativeBackupArtifactIntegrityMismatch;
    }
    try destination.sync(io);
    if (sink) |active| try active.record(destination_path, initial.size, digest);
    const parent = std.fs.path.dirname(destination_path) orelse if (std.fs.path.isAbsolute(destination_path)) "/" else ".";
    try fs_paths.syncDirPortable(io, parent);
    return initial.size;
}

fn copyPinnedFileDurable(
    io: Io,
    pinned: *const PinnedArtifactFile,
    destination_path: []const u8,
    cancellation: CancellationToken,
    sink: ?native_artifact_sink.Sink,
) !u64 {
    const file = switch (pinned.source) {
        .pinned_file => |value| value,
        .leased_prefix => unreachable,
    };
    const current = try statRegularFile(io, file.path);
    if (!NativeFileGeneration.fromStat(file.stat).matches(current)) {
        std.log.err("native backup pinned artifact changed before copy path={s}", .{pinned.relative_path});
        return error.SourceFileChanged;
    }
    return copyFileDurableCancellableWithSink(io, file.path, destination_path, cancellation, sink) catch |err| {
        if (err == error.SourceFileChanged)
            std.log.err("native backup pinned artifact changed during copy path={s}", .{pinned.relative_path});
        return err;
    };
}

/// Copies an exact committed append-only prefix from a descriptor acquired
/// while mutation admission was fenced. The descriptor remains valid if
/// CURRENT rotates and unlinks the pathname after admission resumes; appends
/// beyond `prefix_bytes` are deliberately invisible to this generation.
fn copyLeasedPrefixDurable(
    alloc: Allocator,
    io: Io,
    reader: *lsm_backend.storage_io.ColdSequentialReader,
    prefix_bytes: u64,
    destination_path: []const u8,
    cancellation: CancellationToken,
    sink: ?native_artifact_sink.Sink,
) !u64 {
    if (std.fs.path.dirname(destination_path)) |parent|
        try fs_paths.createDirPathPortable(io, parent);
    var destination = try snapshot_files.createFile(io, .cwd(), destination_path, .replace);
    defer destination.close(io);
    var writer_buffer: [64 * 1024]u8 = undefined;
    var writer = destination.writer(io, &writer_buffer);
    var hasher = Sha256.init(.{});
    var offset: u64 = 0;
    while (offset < prefix_bytes) {
        try ensureActive(cancellation);
        const wanted: usize = @intCast(@min(prefix_bytes - offset, 256 * 1024));
        const bytes = try reader.readRangeAlloc(alloc, offset, wanted);
        defer alloc.free(bytes);
        if (bytes.len != wanted) return error.SourceFileChanged;
        try writer.interface.writeAll(bytes);
        hasher.update(bytes);
        offset += bytes.len;
    }
    try writer.end();
    try ensureActive(cancellation);
    try destination.sync(io);
    if (sink) |active| {
        var digest: [Sha256.digest_length]u8 = undefined;
        hasher.final(&digest);
        try active.record(destination_path, prefix_bytes, digest);
    }
    const parent = std.fs.path.dirname(destination_path) orelse if (std.fs.path.isAbsolute(destination_path)) "/" else ".";
    try fs_paths.syncDirPortable(io, parent);
    return prefix_bytes;
}

fn pinArtifactFile(io: Io, source_path: []const u8, pinned_path: []const u8) !std.Io.File.Stat {
    if (std.fs.path.dirname(pinned_path)) |parent|
        try fs_paths.createDirPathPortable(io, parent);
    const initial = try std.Io.Dir.cwd().statFile(io, source_path, .{ .follow_symlinks = false });
    if (initial.kind != .file) return error.UnsupportedFileType;
    try std.Io.Dir.hardLink(.cwd(), source_path, .cwd(), pinned_path, io, .{});
    const pinned = try std.Io.Dir.cwd().statFile(io, pinned_path, .{ .follow_symlinks = false });
    if (!NativeFileGeneration.fromStat(initial).matches(pinned)) return error.SourceFileChanged;
    return pinned;
}

pub fn statRegularFile(io: Io, path: []const u8) !std.Io.File.Stat {
    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file) return error.UnsupportedFileType;
    return stat;
}

fn hashFile(
    io: Io,
    path: []const u8,
    initial: std.Io.File.Stat,
    digest: *[Sha256.digest_length]u8,
    cancellation: CancellationToken,
) !void {
    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var hasher = Sha256.init(.{});
    var buffer: [256 * 1024]u8 = undefined;
    var offset: u64 = 0;
    while (offset < initial.size) {
        try ensureActive(cancellation);
        const wanted: usize = @intCast(@min(initial.size - offset, buffer.len));
        const read = try file.readPositionalAll(io, buffer[0..wanted], offset);
        if (read != wanted) return error.SourceFileChanged;
        hasher.update(buffer[0..read]);
        offset += read;
    }
    try ensureActive(cancellation);
    var extra: [1]u8 = undefined;
    if (try file.readPositionalAll(io, &extra, offset) != 0) return error.SourceFileChanged;
    const final = try file.stat(io);
    if (final.size != initial.size or !std.meta.eql(final.mtime, initial.mtime))
        return error.SourceFileChanged;
    hasher.final(digest);
}

fn pathExists(io: Io, path: []const u8) !bool {
    _ = std.Io.Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

pub fn readFileAlloc(alloc: Allocator, io: Io, path: []const u8, max_bytes: usize) ![]u8 {
    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    var reader: std.Io.File.Reader = .initSize(file, io, &.{}, stat.size);
    return try reader.interface.allocRemaining(alloc, .limited(max_bytes));
}

/// A durable offset or verifier cursor already names this file. Never
/// create an empty replacement on reopen, including after a staging rename.
pub fn reopenStagingFile(io: Io, path: []const u8) !std.Io.File {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write, .follow_symlinks = false, .allow_directory = false });
    errdefer file.close(io);
    _ = try snapshot_files.stagingSize(io, file);
    return file;
}

pub fn writeFileDurable(io: Io, path: []const u8, body: []const u8) !u64 {
    var file = try snapshot_files.createFile(io, .cwd(), path, .replace);
    defer file.close(io);
    var buffer: [16 * 1024]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try writer.interface.writeAll(body);
    try writer.end();
    try file.sync(io);
    const parent = std.fs.path.dirname(path) orelse if (std.fs.path.isAbsolute(path)) "/" else ".";
    try fs_paths.syncDirPortable(io, parent);
    return body.len;
}

test "db republish managed primary mapped manifest matches canonical encoding in an exact allocation" {
    const a = std.testing.allocator;
    const inventory = @import("../lsm/manifest.zig");
    const Map = struct {
        path: [32]u8 = undefined,

        pub fn map(self: *@This(), run: inventory.BorrowedRunMeta) !inventory.RunMeta {
            var out = inventory.borrowedRunMeta(run);
            out.path = try std.fmt.bufPrint(&self.path, "runs/{d}.tbl", .{run.id});
            return out;
        }
    };
    var runs: [2]inventory.BorrowedRunMeta = @splat(.{
        .id = 19,
        .level = 2,
        .size_bytes = 8192,
        .path = "/source/19.tbl",
        .smallest_namespace_name = "docs",
        .smallest_key = "a",
        .largest_namespace_name = "meta",
        .largest_key = "last",
        .entry_count = 4,
        .visibility_id = 6,
        .tombstone_count = 1,
    });
    runs[1].id = 1;
    runs[1].smallest_namespace_name = null;
    runs[1].largest_namespace_name = null;
    runs[1].path = "/source/1.tbl";
    var canonical = [_]inventory.RunMeta{ inventory.borrowedRunMeta(runs[0]), inventory.borrowedRunMeta(runs[1]) };
    canonical[0].path = "runs/19.tbl";
    canonical[1].path = "runs/1.tbl";
    for (0..runs.len + 1) |count| {
        const expected = try inventory.encodeAlloc(a, .{ .next_run_id = 20, .runs = canonical[0..count] });
        defer a.free(expected);
        const budget = try a.alloc(u8, expected.len);
        defer a.free(budget);
        var bounded = std.heap.FixedBufferAllocator.init(budget);
        var mapper: Map = .{};
        try std.testing.expectError(error.FileTooBig, inventory.encodeMappedCheckpointAlloc(bounded.allocator(), 20, runs[0..count], &mapper, expected.len - 1));
        const mapped = try inventory.encodeMappedCheckpointAlloc(bounded.allocator(), 20, runs[0..count], &mapper, expected.len);
        try std.testing.expectEqualSlices(u8, expected, mapped);
    }
}

test "db republish managed primary enrolls a one-pass plaintext checkpoint in native wire order" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const table = @import("../lsm/table_file.zig");
    const inventory = @import("../lsm/manifest.zig");
    const Stream = struct {
        remaining: []const u8,
        peeked: bool = false,
        change_footer: bool = false,

        pub fn peek(self: *@This(), offset: u64, dest: []u8) !void {
            if (self.peeked or dest.len != @sizeOf(ArtifactCipher.Reader.Footer) or offset + dest.len != self.remaining.len)
                return error.EndOfStream;
            @memcpy(dest, self.remaining[@intCast(offset)..]);
            self.peeked = true;
        }

        pub fn read(self: *@This(), dest: []u8) !void {
            const limit: usize = if (self.peeked) ArtifactCipher.batch_bytes / ArtifactCipher.batch_blocks else ArtifactCipher.block_len;
            if (dest.len > limit or dest.len > self.remaining.len) return error.EndOfStream;
            @memcpy(dest, self.remaining[0..dest.len]);
            self.remaining = self.remaining[dest.len..];
            if (self.change_footer and self.remaining.len == 0) dest[0] ^= 1;
        }

        fn encode(allocator: Allocator, value: []const u8) ![]u8 {
            const entries = [_]table.Entry{.{ .key = "private-run-key", .value = value }};
            var filter = try table.buildFilterAlloc(allocator, &entries, table.default_filter_config);
            defer filter.deinit(allocator);
            return table.encodeWithFilterAllocOptions(allocator, &entries, filter, .{ .block_compression = .none });
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "enroll.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "enroll.json", a);
    defer a.free(path);
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = path };
    const key = directory_key.Managed{ .io = io, .provider = ring.provider(), .owner = "recipient" };
    const small = try Stream.encode(a, "private");
    defer a.free(small);
    // The SST footer straddles the page boundary after a full output batch.
    const length = (ArtifactCipher.batch_blocks + 1) * ArtifactCipher.block_len + table.header_len + 11 - (small.len - "private".len);
    const value = try a.alloc(u8, length);
    defer a.free(value);
    @memset(value, 'x');
    const large = try Stream.encode(a, value);
    defer a.free(large);
    try std.testing.expectEqual(@as(usize, 11), (large.len - table.header_len) % ArtifactCipher.block_len);
    const first = inventory.RunMeta{
        .id = 9,
        .size_bytes = small.len,
        .level = 0,
        .path = "/donor/runs/9.tbl",
        .smallest_namespace_name = null,
        .largest_namespace_name = null,
        .smallest_key = "private-run-key",
        .largest_key = "private-run-key",
        .entry_count = 1,
    };
    var second = first;
    second.id = 3;
    second.size_bytes = large.len;
    second.path = "/donor/runs/3.tbl";
    const cut = inventory.Manifest{ .next_run_id = 10, .runs = &.{ first, second } };
    var enrolled = try StreamingEnrollment.init(a, key, try inventory.encodeMainlineFixture(a, cut, 10), 2);
    defer enrolled.deinit();
    try std.testing.expect(std.mem.indexOf(u8, enrolled.manifest, "private-run-key") == null);
    var material = try directory_key.open(a, key, enrolled.recipient.encoded);
    defer material.deinit();
    var scope = DirectoryProtection.initForManaged(io, &material);
    defer scope.deinit();
    const plain = try wal_checkpoint.open(a, &scope, enrolled.manifest);
    defer a.free(plain);
    defer std.crypto.secureZero(u8, plain);
    var parsed = try inventory.decodeAlloc(a, plain);
    defer parsed.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), parsed.runs.len);
    try std.testing.expectEqualStrings("runs/9.tbl", parsed.runs[0].path);
    try std.testing.expectEqualStrings("runs/3.tbl", parsed.runs[1].path);

    // Feed the enrolled generation into a second voter. It may only borrow
    // the donor controls during initialization.
    const target = directory_key.Managed{ .io = io, .provider = ring.provider(), .owner = "replacement" };
    var replacement = blk: {
        const envelope = try a.dupe(u8, enrolled.recipient.encoded);
        defer a.free(envelope);
        const ciphertext = try a.dupe(u8, enrolled.manifest);
        var control: StreamingEnrollment.EncryptedControl = .{ .bytes = ciphertext, .owned = ciphertext };
        const prepared = try StreamingEnrollment.initManagedControl(a, key, envelope, &control, target, 2);
        try std.testing.expect(control.owned == null and control.bytes.len == 0);
        break :blk prepared;
    };
    defer replacement.deinit();
    var renewed = try directory_key.open(a, target, replacement.recipient.encoded);
    defer renewed.deinit();
    try std.testing.expect(enrolled.source == null);
    try std.testing.expect(enrolled.recipient.dependency.eql(material.registration.?.value));
    try std.testing.expect(replacement.source.?.registration.value.eql(enrolled.recipient.dependency));
    try std.testing.expect(replacement.recipient.dependency.eql(renewed.registration.?.value));
    try std.testing.expect(!replacement.recipient.dependency.eql(replacement.source.?.registration.value));

    // An exported primary can consume borrowed controls. Its receipt
    // must survive release of those bytes before the first run is read.
    {
        var portable = blk: {
            const envelope = try a.dupe(u8, enrolled.recipient.encoded);
            defer a.free(envelope);
            break :blk try PortablePrimary.init(a, key, envelope, enrolled.manifest, target);
        };
        defer portable.deinit();
        try std.testing.expect(portable.source_registration.value.eql(enrolled.recipient.dependency));
        try std.testing.expect(portable.recipient.dependency.eql(renewed.registration.?.value));
    }
    try std.testing.expect(!std.mem.eql(u8, &renewed.store_id, &material.store_id));
    try std.testing.expect(!std.crypto.timing_safe.eql([32]u8, renewed.key, material.key));
    var renewed_scope = DirectoryProtection.initForManaged(io, &renewed);
    defer renewed_scope.deinit();
    const renewed_plain = try wal_checkpoint.open(a, &renewed_scope, replacement.manifest);
    defer a.free(renewed_plain);
    defer std.crypto.secureZero(u8, renewed_plain);
    try std.testing.expectEqualSlices(u8, plain, renewed_plain);
    var donor_run: ?[]u8 = null;
    defer if (donor_run) |bytes| a.free(bytes);

    // Neither run may resolve a key. The second one must also reuse the
    // page writer allocated by the first run.
    ring.path = "";
    var empty = std.heap.FixedBufferAllocator.init(&.{});
    for ([_][]const u8{ large, small }, 0..) |bytes, index| {
        const run = parsed.runs[1 - index];
        var input = Stream{ .remaining = bytes };
        var out: std.Io.Writer.Allocating = .init(a);
        defer out.deinit();
        try enrolled.writeRun(if (index == 0) a else empty.allocator(), run.id, bytes.len, &input, &out.writer, .none);
        try std.testing.expectEqual(@as(usize, 0), input.remaining.len);
        try std.testing.expect(!input.peeked);
        try std.testing.expectEqual(run.size_bytes, out.written().len);
        try std.testing.expect(std.mem.indexOf(u8, out.written(), "private-run-key") == null);
        var reader = try ArtifactCipher.Reader.open(.{ .contiguous = out.written() }, &scope.runs.?, run.id);
        defer reader.deinit();
        try std.testing.expectEqual(.aes_256_gcm, reader.suite);
        const decoded = try a.alloc(u8, bytes.len);
        defer a.free(decoded);
        try reader.readInto(0, decoded);
        try std.testing.expectEqualSlices(u8, bytes, decoded);

        if (index == 0) donor_run = try a.dupe(u8, out.written());
        var wire = Stream{ .remaining = out.written() };
        var received: std.Io.Writer.Allocating = .init(a);
        defer received.deinit();
        try replacement.writeRun(if (index == 0) a else empty.allocator(), run.id, run.size_bytes, &wire, &received.writer, .none);
        try std.testing.expect(wire.peeked and wire.remaining.len == 0);
        try std.testing.expectEqual(run.size_bytes, received.written().len);
        try std.testing.expect(std.mem.indexOf(u8, received.written(), "private-run-key") == null);
        const transferred = @import("../../segment_source.zig").Source{ .contiguous = received.written() };
        try std.testing.expectError(error.AuthenticationFailed, ArtifactCipher.Reader.open(transferred, &scope.runs.?, run.id));
        var fresh = try ArtifactCipher.Reader.open(transferred, &renewed_scope.runs.?, run.id);
        defer fresh.deinit();
        @memset(decoded, 0);
        try fresh.readInto(0, decoded);
        try std.testing.expectEqualSlices(u8, bytes, decoded);
    }
    try enrolled.finish();
    try replacement.finish();
    ring.path = path;

    try std.testing.expectError(error.LsmSplitRequiresDistinctStore, StreamingEnrollment.initManaged(a, key, enrolled.recipient.encoded, enrolled.manifest, key, 2));
    try std.testing.expectError(error.InvalidNativeCheckpoint, StreamingEnrollment.initManaged(a, key, enrolled.recipient.encoded, plain, target, 2));
    try std.testing.expectError(error.InvalidNativeCheckpoint, StreamingEnrollment.initManaged(a, key, enrolled.recipient.encoded, enrolled.manifest, target, 1));
    const damaged = try a.dupe(u8, enrolled.manifest);
    damaged[damaged.len - 1] ^= 1;
    var invalid: StreamingEnrollment.EncryptedControl = .{ .bytes = damaged, .owned = damaged };
    try std.testing.expectError(error.AuthenticationFailed, StreamingEnrollment.initManagedControl(a, key, enrolled.recipient.encoded, &invalid, target, 2));
    try std.testing.expect(invalid.owned == null and invalid.bytes.len == 0);

    // A damaged page after a full output batch and a different footer on
    // the forward read both invalidate the entire unpublished generation.
    const WireFault = enum { late_page, footer_tag, changed_footer, short };
    for (std.enums.values(WireFault)) |fault| {
        var failed = try StreamingEnrollment.initManaged(a, key, enrolled.recipient.encoded, enrolled.manifest, target, 2);
        defer failed.deinit();
        const copy = try a.dupe(u8, donor_run.?);
        defer a.free(copy);
        if (fault == .late_page) copy[ArtifactCipher.batch_bytes] ^= 1;
        if (fault == .footer_tag) copy[copy.len - 1] ^= 1;
        var wire = Stream{ .remaining = if (fault == .short) copy[0 .. copy.len - 1] else copy, .change_footer = fault == .changed_footer };
        var out: std.Io.Writer.Allocating = .init(a);
        defer out.deinit();
        const expected: anyerror = switch (fault) {
            .late_page, .footer_tag => error.AuthenticationFailed,
            .changed_footer => error.InvalidTableFile,
            .short => error.EndOfStream,
        };
        try std.testing.expectError(expected, failed.writeRun(a, 3, copy.len, &wire, &out.writer, .none));
        try std.testing.expectError(error.InvalidNativeCheckpoint, failed.finish());
        try std.testing.expectEqual(@as(usize, if (fault == .late_page or fault == .changed_footer) ArtifactCipher.batch_bytes else 0), out.written().len);
    }

    const single = inventory.Manifest{ .next_run_id = 10, .runs = &.{first} };
    try std.testing.expectError(error.InvalidNativeCheckpoint, StreamingEnrollment.init(a, key, try inventory.encodeAlloc(a, single), 2));
    try std.testing.expectError(error.InvalidNativeCheckpoint, StreamingEnrollment.init(a, key, try inventory.encodeAlloc(a, .{ .next_run_id = 10, .runs = &.{ first, first } }), 2));
    var obsolete = single;
    obsolete.obsolete_paths = &.{.{ .path = "runs/8.tbl", .delete_after_ns = 1 }};
    try std.testing.expectError(error.InvalidNativeCheckpoint, StreamingEnrollment.init(a, key, try inventory.encodeAlloc(a, obsolete), 1));
    const Fault = enum { missing, id, size, header, footer, metadata, short, canceled };
    for (std.enums.values(Fault)) |fault| {
        var failing = try StreamingEnrollment.init(a, key, try inventory.encodeAlloc(a, single), 1);
        defer failing.deinit();
        if (fault != .missing) {
            const bytes = try a.dupe(u8, small);
            defer a.free(bytes);
            switch (fault) {
                .header => bytes[0] ^= 1,
                .footer => bytes[bytes.len - 1] ^= 1,
                .metadata => bytes[bytes.len - table.footer_len - 1] ^= 1,
                else => {},
            }
            var input = Stream{ .remaining = if (fault == .short) bytes[0 .. bytes.len - 1] else bytes };
            var out: std.Io.Writer.Allocating = .init(a);
            defer out.deinit();
            const canceled = std.atomic.Value(bool).init(fault == .canceled);
            const expected: anyerror = switch (fault) {
                .id => error.InvalidNativeCheckpoint,
                .short => error.EndOfStream,
                .canceled => error.Canceled,
                else => error.InvalidTableFile,
            };
            try std.testing.expectError(expected, failing.writeRun(a, if (fault == .id) 3 else 9, if (fault == .size) bytes.len - 1 else bytes.len, &input, &out.writer, .fromAtomic(&canceled)));
        }
        try std.testing.expectError(error.InvalidNativeCheckpoint, failing.finish());
    }
}

test "native backup private staging resumes only an existing unaliased file" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "source.verify.index" });
    defer a.free(path);
    const cursor = try std.fs.path.join(a, &.{ root, "source.verify.staging" });
    defer a.free(cursor);
    try std.testing.expectError(error.FileNotFound, reopenStagingFile(io, path));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "source.verify.index", .{}));
    const content = "verified extent";
    _ = try writeFileDurable(io, cursor, content);
    try std.testing.expect(snapshot_files.canLink(try statRegularFile(io, cursor)));
    _ = try copyFileDurableCancellableWithSink(io, cursor, path, .none, null);
    {
        const file = try tmp.dir.openFile(io, "source.verify.index", .{ .mode = .read_write });
        defer file.close(io);
        try std.testing.expect(snapshot_files.canLink(try file.stat(io)));
        if (@import("builtin").os.tag != .windows) try file.setPermissions(io, .fromMode(0o644));
    }
    {
        const resumed = try reopenStagingFile(io, path);
        defer resumed.close(io);
        try std.testing.expect(snapshot_files.canLink(try resumed.stat(io)));
        try std.testing.expectEqual(content.len, (try resumed.stat(io)).size);
    }
    if (@import("builtin").os.tag == .windows) return;
    std.Io.Dir.hardLink(tmp.dir, "source.verify.index", tmp.dir, "retained", io, .{}) catch |err| switch (err) {
        error.OperationUnsupported, error.PermissionDenied, error.AccessDenied => return,
        else => return err,
    };
    try std.testing.expectError(error.InvalidSnapshotStagingFile, reopenStagingFile(io, path));
    try std.testing.expectError(error.InvalidSnapshotStagingFile, writeFileDurable(io, path, "replacement"));
    try std.testing.expectError(error.InvalidSnapshotStagingFile, copyFileDurableCancellableWithSink(io, cursor, path, .none, null));
    var bytes: [content.len]u8 = undefined;
    try std.testing.expectEqualStrings(content, try tmp.dir.readFile(io, "retained", &bytes));
}

test "native backup inventory binds retained LEANN graph filenames to the authenticated writer" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const index_path = try std.fs.path.join(alloc, &.{ root, "indexes", "profiles" });
    defer alloc.free(index_path);
    var parent = DirectoryProtection.initForDirectory(io, &@splat(23), @splat(68));
    defer parent.deinit();
    parent.index_format = .graph;
    const projections = [_]Projection{.{
        .name = "profiles",
        .kind = "dense_vector",
        .config_hash = 7,
        .coverage_generation = 3,
        .checkpoint_generation = 1,
        .applied_sequence = 1,
        .target_sequence = 1,
        .artifact_format = "antfly-managed-index-tree",
        .artifact_version = 1,
        .backend_id = "hbc-lsm",
        .codec_version = 1,
        .artifact_state = .complete,
        .repair_reason = "",
    }};
    var snapshot = Manifest{
        .format_version = format_version,
        .capture_target_sequence = 1,
        .artifacts = &.{},
        .projections = &projections,
        .primary = .{ .artifact_format = "lsm", .artifact_version = 1, .source_backend = "lsm" },
    };
    // Switching modes on the same directory retains the previous file.
    // Inspect each captured generation independently of the current mode.
    const paths = [_][]const u8{ "indexes/profiles/leann.store", "indexes/profiles/leann.replica" };
    for (paths, 0..) |path, role| {
        const graph = try @import("../leann_store.zig").LeannStore.open(alloc, io, index_path, .{
            .directory_index = .{ .parent = &parent, .name = "profiles" },
            .dims = 8,
            .metric = .l2_squared,
            .replicated = role == 1,
        });
        defer graph.deinit();
        try graph.publishReplaySeal(.{ .root = 17, .namespace = @splat(1), .generation = 3, .config_hash = 7, .applied_sequence = 1 }, 0);
        const pin = (try graph.nativeBackupPin()).?;
        try std.testing.expectEqualStrings(std.fs.path.basename(path), std.fs.path.basename(pin.path));
    }
    for (paths, 0..) |path, role| {
        const bytes = try tmp.dir.readFileAlloc(io, path, alloc, .unlimited);
        defer alloc.free(bytes);
        var digest: [32]u8 = undefined;
        Sha256.hash(bytes, &digest, .{});
        const hex = std.fmt.bytesToHex(digest, .lower);
        var artifacts = [_]Artifact{.{
            .path = path,
            .install_path = path,
            .size_bytes = bytes.len,
            .sha256 = &hex,
            .role = .projection,
            .projection_name = "profiles",
        }};
        snapshot.artifacts = &artifacts;
        const inventory = try inspectMountedProjectionCiphers(alloc, io, root, &snapshot, &parent, .none);
        try std.testing.expectEqual(@as(u64, 1), inventory.aes256_gcm_artifacts);

        // A renamed copy has the right key, byte count and content hash.
        // Only the authenticated role distinguishes it from the required file.
        const other = paths[1 - role];
        try tmp.dir.rename(other, tmp.dir, "saved", io);
        try std.Io.Dir.hardLink(tmp.dir, path, tmp.dir, other, io, .{});
        artifacts[0].path = other;
        artifacts[0].install_path = other;
        try std.testing.expectError(error.AuthenticationFailed, inspectMountedProjectionCiphers(alloc, io, root, &snapshot, &parent, .none));
        try tmp.dir.deleteFile(io, other);
        try tmp.dir.rename("saved", tmp.dir, other, io);
    }
}

test "explicit native generation pin keeps immutable files and exact WAL prefix" {
    const alloc = std.testing.allocator;
    var native_storage = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer native_storage.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const segment = try std.fmt.allocPrint(alloc, "{s}/live/segment.afps", .{root});
    defer alloc.free(segment);
    const wal = try std.fmt.allocPrint(alloc, "{s}/live/wal.afpw", .{root});
    defer alloc.free(wal);
    const pin_root = try std.fmt.allocPrint(alloc, "{s}/pin", .{root});
    defer alloc.free(pin_root);
    const snapshot = try std.fmt.allocPrint(alloc, "{s}/snapshot", .{root});
    defer alloc.free(snapshot);
    try fs_paths.createDirPathPortable(std.testing.io, std.fs.path.dirname(segment).?);
    _ = try writeFileDurable(std.testing.io, segment, "immutable-generation");
    _ = try writeFileDurable(std.testing.io, wal, "committed-uncommitted-tail");

    var mapping = try native_storage.storage().mapFreshImmutableArtifact(alloc, segment, .preserve_cached);
    defer mapping.deinit();
    const generation = NativeFileGeneration.fromStat(try statRegularFile(std.testing.io, segment));
    const expected_inode = try lsm_backend.storage_io.mappedFileIdentity(mapping);
    var pinned = try pinExplicitArtifacts(alloc, std.testing.io, pin_root, &.{
        .{
            .relative_path = "indexes/dense/posting-segments/CURRENT",
            .source = .{ .bytes = "manifest" },
        },
        .{
            .relative_path = "indexes/dense/posting-segments/segment-1.afps",
            .source = .{ .immutable_file = segment },
            .expected_immutable_file = expected_inode,
            .selected_generation = generation,
        },
        .{
            .relative_path = "indexes/dense/posting-segments/wal-1.afpw",
            .source = .{ .committed_prefix = .{
                .storage = native_storage.storage(),
                .path = wal,
                .bytes = "committed".len,
            } },
        },
    }, .none);
    defer pinned.deinit();

    const sealed = try std.fmt.allocPrint(alloc, "{s}/sealed", .{root});
    defer alloc.free(sealed);
    try std.testing.expectError(error.BackupSealWalBudgetExceeded, pinned.seal(sealed, .none, 0));
    _ = try pinned.seal(sealed, .none, "committed".len);

    // Atomic generation replacement may unlink and recreate the live path;
    // both the hardlinked immutable pin and leased WAL descriptor must retain
    // the selected inode while corpus copying runs outside admission.
    try std.Io.Dir.cwd().deleteFile(std.testing.io, segment);
    _ = try writeFileDurable(std.testing.io, segment, "alternate-generation");
    const late_pin = try std.fmt.allocPrint(alloc, "{s}/late-pin", .{root});
    defer alloc.free(late_pin);
    try std.testing.expectError(error.SourceFileChanged, pinExplicitArtifacts(alloc, std.testing.io, late_pin, &.{.{
        .relative_path = "indexes/segment",
        .source = .{ .immutable_file = segment },
        .expected_immutable_file = expected_inode,
    }}, .none));
    try std.testing.expect(!try pathExists(std.testing.io, late_pin));
    // The current name can be a different, individually valid publication
    // by the time the graph link is acquired. Never seal that later file.
    try std.testing.expectError(error.SourceFileChanged, pinExplicitArtifacts(alloc, std.testing.io, late_pin, &.{.{
        .relative_path = "indexes/dense/leann.store",
        .source = .{ .immutable_file = segment },
        .selected_generation = generation,
    }}, .none));
    try std.testing.expect(!try pathExists(std.testing.io, late_pin));
    try std.Io.Dir.cwd().deleteFile(std.testing.io, wal);
    _ = try writeFileDurable(std.testing.io, wal, "replacement-wal");
    _ = try pinned.materialize(snapshot, .none);

    const restored_segment = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/posting-segments/segment-1.afps", .{snapshot});
    defer alloc.free(restored_segment);
    const restored_wal = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/posting-segments/wal-1.afpw", .{snapshot});
    defer alloc.free(restored_wal);
    const segment_bytes = try readFileAlloc(alloc, std.testing.io, restored_segment, 64);
    defer alloc.free(segment_bytes);
    const wal_bytes = try readFileAlloc(alloc, std.testing.io, restored_wal, 64);
    defer alloc.free(wal_bytes);
    try std.testing.expectEqualStrings("immutable-generation", segment_bytes);
    try std.testing.expectEqualStrings("committed", wal_bytes);
    const durable_wal = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/posting-segments/wal-1.afpw", .{sealed});
    defer alloc.free(durable_wal);
    const durable_wal_bytes = try readFileAlloc(alloc, std.testing.io, durable_wal, 64);
    defer alloc.free(durable_wal_bytes);
    try std.testing.expectEqualStrings("committed", durable_wal_bytes);
}

test "shared vector acceleration corruption preserves native posting authority" {
    const alloc = std.testing.allocator;
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var snapshot_tmp = std.testing.tmpDir(.{});
    defer snapshot_tmp.cleanup();
    var destination_tmp = std.testing.tmpDir(.{});
    defer destination_tmp.cleanup();
    var valid_destination_tmp = std.testing.tmpDir(.{});
    defer valid_destination_tmp.cleanup();
    const source = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{source_tmp.sub_path});
    defer alloc.free(source);
    const snapshot = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{snapshot_tmp.sub_path});
    defer alloc.free(snapshot);
    const destination = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{destination_tmp.sub_path});
    defer alloc.free(destination);
    const valid_destination = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{valid_destination_tmp.sub_path});
    defer alloc.free(valid_destination);
    const posting = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/posting-segments/CURRENT", .{source});
    defer alloc.free(posting);
    const vector_block = try std.fmt.allocPrint(alloc, "{s}/indexes/vector-blocks/block-1-0.afvb", .{source});
    defer alloc.free(vector_block);
    try fs_paths.createDirPathPortable(std.testing.io, std.fs.path.dirname(posting).?);
    try fs_paths.createDirPathPortable(std.testing.io, std.fs.path.dirname(vector_block).?);
    _ = try writeFileDurable(std.testing.io, posting, "posting-generation");
    _ = try writeFileDurable(std.testing.io, vector_block, "vector-acceleration");
    const store_file = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{snapshot});
    defer alloc.free(store_file);
    _ = try writeFileDurable(std.testing.io, store_file, "primary");
    _ = try capture(alloc, std.testing.io, source, snapshot, 9, &.{.{
        .name = "dense",
        .kind = "dense_vector",
        .config_hash = 1,
        .coverage_generation = 1,
        .checkpoint_generation = 1,
        .applied_sequence = 9,
        .target_sequence = 9,
        .artifact_format = "antfly-managed-index-tree",
        .artifact_version = 1,
        .backend_id = "hbc-native-v1",
        .codec_version = 1,
        .artifact_state = .complete,
        .repair_reason = "",
    }});
    var valid_loaded = (try validateAndMaterialize(alloc, std.testing.io, snapshot, valid_destination)).?;
    defer valid_loaded.deinit();
    const installed_vector = try std.fmt.allocPrint(alloc, "{s}/vector-blocks/block-1-0.afvb", .{valid_destination});
    defer alloc.free(installed_vector);
    try std.testing.expect(try pathExists(std.testing.io, installed_vector));
    const wrongly_nested_vector = try std.fmt.allocPrint(alloc, "{s}/indexes/vector-blocks/block-1-0.afvb", .{valid_destination});
    defer alloc.free(wrongly_nested_vector);
    try std.testing.expect(!try pathExists(std.testing.io, wrongly_nested_vector));
    const snapshot_vector = try std.fmt.allocPrint(alloc, "{s}/indexes/vector-blocks/block-1-0.afvb", .{snapshot});
    defer alloc.free(snapshot_vector);
    _ = try writeFileDurable(std.testing.io, snapshot_vector, "corrupt");

    var loaded = (try validateAndMaterialize(alloc, std.testing.io, snapshot, destination)).?;
    defer loaded.deinit();
    try std.testing.expect(loaded.shared_acceleration_invalid);
    try std.testing.expect(!loaded.projectionInvalid("dense"));
    const restored_posting = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/posting-segments/CURRENT", .{destination});
    defer alloc.free(restored_posting);
    const restored_vector = try std.fmt.allocPrint(alloc, "{s}/vector-blocks/block-1-0.afvb", .{destination});
    defer alloc.free(restored_vector);
    try std.testing.expect(try pathExists(std.testing.io, restored_posting));
    try std.testing.expect(!try pathExists(std.testing.io, restored_vector));
}

test "native v02 released generation manifest recovers only canonical install paths" {
    const alloc = std.testing.allocator;
    var loaded = try parseManifestBytes(alloc, @embedFile("../testdata/v02-server/native-generation.json"));
    defer loaded.deinit();
    try std.testing.expectEqual(@as(u32, 3), loaded.value().format_version);
    try std.testing.expect(loaded.projectionInvalid("dense"));
    try std.testing.expect(loaded.projectionInvalid("full_text_index_v0"));
    try std.testing.expect(!loaded.projectionInvalid("sparse"));
    try std.testing.expect(!loaded.projectionInvalid("links"));
    for (loaded.value().artifacts) |artifact| {
        try std.testing.expectEqualStrings(try artifactInstallPath(artifact.path, artifact.role), artifact.install_path);
    }
    // A modern manifest missing its authenticated install paths must fail.
    const modern = try alloc.dupe(u8, @embedFile("../testdata/v02-server/native-generation.json"));
    defer alloc.free(modern);
    const offset = std.mem.indexOf(u8, modern, "\"format_version\":3").?;
    inline for (.{ '5', '6' }) |version| {
        modern[offset + "\"format_version\":".len] = version;
        try std.testing.expectError(error.InvalidNativeBackupArtifactPath, parseManifestBytes(alloc, modern));
    }
}

test "native generation manifest captures validates and materializes generated artifacts" {
    const alloc = std.testing.allocator;
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var snapshot_tmp = std.testing.tmpDir(.{});
    defer snapshot_tmp.cleanup();
    var destination_tmp = std.testing.tmpDir(.{});
    defer destination_tmp.cleanup();

    const source = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{source_tmp.sub_path});
    defer alloc.free(source);
    const snapshot = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{snapshot_tmp.sub_path});
    defer alloc.free(snapshot);
    const destination = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{destination_tmp.sub_path});
    defer alloc.free(destination);
    const index_file = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/data.bin", .{source});
    defer alloc.free(index_file);
    try fs_paths.createDirPathPortable(std.testing.io, std.fs.path.dirname(index_file).?);
    _ = try writeFileDurable(std.testing.io, index_file, "dense-index");
    const store_file = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{snapshot});
    defer alloc.free(store_file);
    _ = try writeFileDurable(std.testing.io, store_file, "primary");

    _ = try capture(alloc, std.testing.io, source, snapshot, 12, &.{.{
        .name = "dense",
        .kind = "dense_vector",
        .config_hash = 7,
        .coverage_generation = 3,
        .checkpoint_generation = 3,
        .applied_sequence = 12,
        .target_sequence = 12,
        .artifact_format = "antfly-managed-index-tree",
        .artifact_version = 1,
        .backend_id = "lsm",
        .codec_version = 1,
        .artifact_state = .complete,
        .repair_reason = "",
    }});
    const manifest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot, manifest_file_name });
    defer alloc.free(manifest_path);
    const manifest_raw = try readFileAlloc(alloc, std.testing.io, manifest_path, max_manifest_bytes);
    defer alloc.free(manifest_raw);
    var parsed_current = try parseManifestBytes(alloc, manifest_raw);
    defer parsed_current.deinit();
    // Exercise the previous exact schema, with no new field at all, rather
    // than just serializing a V6 Primary with a null origin.
    const current = parsed_current.value();
    const previous = try std.json.Stringify.valueAlloc(alloc, .{
        .format_version = @as(u32, 5),
        .capture_target_sequence = current.capture_target_sequence,
        .artifacts = current.artifacts,
        .projections = current.projections,
        .primary = .{ .artifact_format = current.primary.artifact_format, .artifact_version = current.primary.artifact_version, .source_backend = current.primary.source_backend },
    }, .{});
    defer alloc.free(previous);
    var parsed_previous = try parseManifestBytes(alloc, previous);
    defer parsed_previous.deinit();
    try std.testing.expectEqual(@as(u32, 5), parsed_previous.value().format_version);
    try std.testing.expect(parsed_previous.value().primary.origin == null);
    parsed_current.parsed.value.format_version = 5;
    parsed_current.parsed.value.primary.origin = .{ .physical_root_incarnation = 7, .namespace = null, .authority = null, .applied = null, .schema_header = null, .transaction_directory = null, .schema_outcomes = null };
    const mislabeled = try std.json.Stringify.valueAlloc(alloc, parsed_current.parsed.value, .{});
    defer alloc.free(mislabeled);
    try std.testing.expectError(error.InvalidNativeBackupManifest, parseManifestBytes(alloc, mislabeled));
    const unreleased = try alloc.dupe(u8, manifest_raw);
    defer alloc.free(unreleased);
    const version_offset = std.mem.indexOf(u8, unreleased, "\"format_version\":6") orelse
        return error.TestUnexpectedResult;
    unreleased[version_offset + "\"format_version\":".len] = '4';
    try std.testing.expectError(error.InvalidNativeBackupManifest, parseManifestBytes(alloc, unreleased));
    var loaded = (try validateAndMaterialize(alloc, std.testing.io, snapshot, destination)).?;
    defer loaded.deinit();
    try std.testing.expectEqual(@as(u64, 12), loaded.value().capture_target_sequence);
    try std.testing.expectEqual(@as(usize, 1), loaded.value().projections.len);
    const restored = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/data.bin", .{destination});
    defer alloc.free(restored);
    const restored_body = try readFileAlloc(alloc, std.testing.io, restored, 64);
    defer alloc.free(restored_body);
    try std.testing.expectEqualStrings("dense-index", restored_body);

    const snapshot_index = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/data.bin", .{snapshot});
    defer alloc.free(snapshot_index);
    _ = try writeFileDurable(std.testing.io, snapshot_index, "corrupt");
    var corrupted = (try validateAndMaterialize(alloc, std.testing.io, snapshot, destination)).?;
    defer corrupted.deinit();
    try std.testing.expect(corrupted.projectionInvalid("dense"));
    try corrupted.discardInvalidProjectionArtifacts(std.testing.io, destination);
    try std.testing.expect(!try pathExists(std.testing.io, restored));
}

test "native materialization receipts construct the manifest in one corpus pass" {
    const alloc = std.testing.allocator;
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var snapshot_tmp = std.testing.tmpDir(.{});
    defer snapshot_tmp.cleanup();
    const source = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{source_tmp.sub_path});
    defer alloc.free(source);
    const snapshot = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{snapshot_tmp.sub_path});
    defer alloc.free(snapshot);
    const index_source = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/data.bin", .{source});
    defer alloc.free(index_source);
    try fs_paths.createDirPathPortable(std.testing.io, std.fs.path.dirname(index_source).?);
    _ = try writeFileDurable(std.testing.io, index_source, "dense-receipt");
    const primary_source = try std.fmt.allocPrint(alloc, "{s}/primary.bin", .{source});
    defer alloc.free(primary_source);
    _ = try writeFileDurable(std.testing.io, primary_source, "primary-receipt");
    const projection = Projection{
        .name = "dense",
        .kind = "dense_vector",
        .config_hash = 7,
        .coverage_generation = 3,
        .checkpoint_generation = 3,
        .applied_sequence = 12,
        .target_sequence = 12,
        .artifact_format = "antfly-managed-index-tree",
        .artifact_version = 1,
        .backend_id = "lsm",
        .codec_version = 1,
        .artifact_state = .complete,
        .repair_reason = "",
    };
    const projections = [_]Projection{projection};
    const pin_root = try std.fmt.allocPrint(alloc, "{s}/.pin", .{snapshot});
    defer alloc.free(pin_root);
    var pinned = try pinGeneratedArtifactsForProjections(
        alloc,
        std.testing.io,
        source,
        pin_root,
        &projections,
        .none,
    );
    defer pinned.deinit();
    var receipts = ArtifactReceiptCollector.init(alloc, snapshot, &projections);
    defer receipts.deinit();
    const sink_value = receipts.sink();
    _ = try pinned.materializeWithSink(snapshot, .none, sink_value);
    const primary_destination = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{snapshot});
    defer alloc.free(primary_destination);
    _ = try copyFileDurableCancellableWithSink(
        std.testing.io,
        primary_source,
        primary_destination,
        .none,
        sink_value,
    );
    _ = try finalizeCaptureGenerationFromReceiptsWithCancellation(
        alloc,
        std.testing.io,
        &receipts,
        12,
        .{
            .artifact_format = "antfly-kv-stream",
            .artifact_version = 2,
            .source_backend = "lmdb",
        },
        .none,
    );

    const manifest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot, manifest_file_name });
    defer alloc.free(manifest_path);
    const raw = try readFileAlloc(alloc, std.testing.io, manifest_path, max_manifest_bytes);
    defer alloc.free(raw);
    var loaded = try parseManifestBytes(alloc, raw);
    defer loaded.deinit();
    try std.testing.expectEqual(@as(usize, 2), loaded.value().artifacts.len);
    try std.testing.expectEqualStrings("indexes/dense/data.bin", loaded.value().artifacts[0].path);
    var expected_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash("dense-receipt", &expected_digest, .{});
    const expected_hex = std.fmt.bytesToHex(expected_digest, .lower);
    try std.testing.expectEqualStrings(&expected_hex, loaded.value().artifacts[0].sha256);
}

test "native restore verifies the artifact digest of the bytes copied into staging" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fs.path.join(a, &.{ root, "source" });
    defer a.free(source);
    const destination = try std.fs.path.join(a, &.{ root, "staged" });
    defer a.free(destination);
    const payload = "retained bytes";
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(payload, &digest, .{});
    const sha256 = std.fmt.bytesToHex(digest, .lower);
    const artifact = Artifact{ .path = "source", .size_bytes = payload.len, .sha256 = &sha256, .role = .primary, .projection_name = "" };
    try tmp.dir.writeFile(io, .{ .sub_path = "source", .data = payload });
    try std.testing.expectEqual(@as(u64, payload.len), try copyArtifact(io, source, destination, .none, null, ExpectedFile.fromArtifact(artifact)));
    try tmp.dir.writeFile(io, .{ .sub_path = "source", .data = "replaced bytes" });
    try std.testing.expectError(error.NativeBackupArtifactIntegrityMismatch, copyArtifact(io, source, destination, .none, null, ExpectedFile.fromArtifact(artifact)));
    try std.testing.expect(!try pathExists(io, destination));
}

test "native generation projection inventory is complete and revision exact" {
    const first = Projection{
        .name = "dense_a",
        .kind = "dense_vector",
        .config_hash = 7,
        .coverage_generation = 3,
        .checkpoint_generation = 3,
        .applied_sequence = 12,
        .target_sequence = 12,
        .artifact_format = "antfly-managed-index-tree",
        .artifact_version = 1,
        .backend_id = "lsm",
        .codec_version = 1,
        .artifact_state = .complete,
        .repair_reason = "",
    };
    const second = Projection{
        .name = "dense_b",
        .kind = "dense_vector",
        .config_hash = 9,
        .coverage_generation = 4,
        .checkpoint_generation = 4,
        .applied_sequence = 12,
        .target_sequence = 12,
        .artifact_format = "antfly-managed-index-tree",
        .artifact_version = 1,
        .backend_id = "lsm",
        .codec_version = 1,
        .artifact_state = .complete,
        .repair_reason = "",
    };
    try validateProjectionInventory(12, &.{ first, second });
    try std.testing.expectError(
        error.InvalidNativeBackupManifest,
        validateProjectionInventory(12, &.{ first, first }),
    );

    var stale = second;
    stale.applied_sequence = 11;
    stale.target_sequence = 11;
    try std.testing.expectError(
        error.InvalidNativeBackupManifest,
        validateProjectionInventory(12, &.{ first, stale }),
    );
}

test "native generation validator leaves legacy snapshot on repair path" {
    const alloc = std.testing.allocator;
    var snapshot_tmp = std.testing.tmpDir(.{});
    defer snapshot_tmp.cleanup();
    var destination_tmp = std.testing.tmpDir(.{});
    defer destination_tmp.cleanup();
    const snapshot = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{snapshot_tmp.sub_path});
    defer alloc.free(snapshot);
    const destination = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{destination_tmp.sub_path});
    defer alloc.free(destination);
    try std.testing.expect((try validateAndMaterialize(
        alloc,
        std.testing.io,
        snapshot,
        destination,
    )) == null);
}

test "native generation validation honors restore cancellation before materialization" {
    const alloc = std.testing.allocator;
    var snapshot_tmp = std.testing.tmpDir(.{});
    defer snapshot_tmp.cleanup();
    var destination_tmp = std.testing.tmpDir(.{});
    defer destination_tmp.cleanup();
    const snapshot = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{snapshot_tmp.sub_path});
    defer alloc.free(snapshot);
    const destination = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{destination_tmp.sub_path});
    defer alloc.free(destination);
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(
        error.Canceled,
        validateAndMaterializeWithCancellation(
            alloc,
            std.testing.io,
            snapshot,
            destination,
            CancellationToken.fromAtomic(&canceled),
        ),
    );
}

test "native generated pin rejects in-place artifact mutation" {
    @import("antfly_test_error_logs").expectErrorLogs(1);

    const alloc = std.testing.allocator;
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var snapshot_tmp = std.testing.tmpDir(.{});
    defer snapshot_tmp.cleanup();
    const source = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{source_tmp.sub_path});
    defer alloc.free(source);
    const snapshot = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{snapshot_tmp.sub_path});
    defer alloc.free(snapshot);
    const source_file = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/data.bin", .{source});
    defer alloc.free(source_file);
    try fs_paths.createDirPathPortable(std.testing.io, std.fs.path.dirname(source_file).?);
    _ = try writeFileDurable(std.testing.io, source_file, "stable");
    // A private staging writer must refuse a hardlinked file. Model a
    // producer that already held the live source open when capture pinned it.
    const producer = try source_tmp.dir.openFile(std.testing.io, "indexes/dense/data.bin", .{ .mode = .read_write });
    defer producer.close(std.testing.io);
    const pin_root = try std.fmt.allocPrint(alloc, "{s}/.generated-pin", .{snapshot});
    defer alloc.free(pin_root);
    var pinned = try pinGeneratedArtifacts(alloc, std.testing.io, source, pin_root, .none);
    defer pinned.deinit();

    try producer.writePositionalAll(std.testing.io, "mutated-in-place", 0);
    try producer.sync(std.testing.io);
    try std.testing.expectError(
        error.SourceFileChanged,
        pinned.materialize(snapshot, .none),
    );
}

test "native generated pin cleanup removes hardlinks despite pending cancellation" {
    const alloc = std.testing.allocator;
    var pool = std.Io.Threaded.init(alloc, .{ .concurrent_limit = .limited(2) });
    defer pool.deinit();
    const io = pool.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "source", .data = "immutable" });
    const source = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/source", .{tmp.sub_path});
    defer alloc.free(source);
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/pins", .{tmp.sub_path});
    defer alloc.free(root);
    var pins = try pinExplicitArtifacts(alloc, io, root, &.{.{ .relative_path = "artifact", .source = .{ .immutable_file = source } }}, .{});
    var active = true;
    defer if (active) pins.deinit();
    const State = struct {
        started: std.Io.Event = .unset,
        gate: std.Io.Event = .unset,
        cancellation_restored: bool = false,
        fn run(i: std.Io, self: *@This(), owned: *PinnedGeneratedArtifacts) void {
            self.started.set(i);
            self.gate.wait(i) catch i.recancel();
            owned.deinit();
            i.checkCancel() catch |err| {
                self.cancellation_restored = err == error.Canceled;
            };
        }
    };
    var state: State = .{};
    var task = try io.concurrent(State.run, .{ io, &state, &pins });
    active = false;
    state.started.waitUncancelable(io);
    task.cancel(io);
    try std.testing.expect(state.cancellation_restored);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "pins", .{}));
    const original = try readFileAlloc(alloc, io, source, 64);
    defer alloc.free(original);
    try std.testing.expectEqualStrings("immutable", original);
}

test "backup preflight authenticates the native repair checkpoint" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var parent = DirectoryProtection.initForDirectory(io, &@as([32]u8, @splat(8)), @splat(4));
    defer parent.deinit();
    const path = try repair_checkpoint.checkpointPathAlloc(a, root);
    defer a.free(path);
    const location = repair_checkpoint.Location.nativeWithIo(path, io, &parent);
    var initial = try repair_checkpoint.loadOrCreateAt(a, location, 1);
    defer initial.deinit(a);
    const bytes = try tmp.dir.readFileAlloc(io, repair_checkpoint_file_name, a, .limited(repair_checkpoint.max_sealed_bytes));
    defer a.free(bytes);
    const snapshot: Manifest = .{
        .format_version = format_version,
        .capture_target_sequence = 7,
        .artifacts = &.{.{ .path = repair_checkpoint_file_name, .install_path = repair_checkpoint_file_name, .role = .metadata, .projection_name = "", .size_bytes = bytes.len, .sha256 = &@as([64]u8, @splat('0')) }},
        .primary = .{ .source_backend = "lsm", .artifact_format = "antfly-lsm-checkpoint", .artifact_version = wal_checkpoint.managed_aes_version },
        .projections = &.{},
    };
    _ = try inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none);
    bytes[bytes.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = repair_checkpoint_file_name, .data = bytes });
    try std.testing.expectError(error.AuthenticationFailed, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
}

test "backup preflight binds both graph checkpoints to their index and direction" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const forward = "indexes/links/forward/manifest.bin";
    const reverse = "indexes/links/reverse/manifest.bin";
    try tmp.dir.createDirPath(io, "indexes/links/forward");
    try tmp.dir.createDirPath(io, "indexes/links/reverse");
    var parent = DirectoryProtection.initForDirectory(io, &@as([32]u8, @splat(8)), @splat(4));
    defer parent.deinit();
    parent.index_format = .graph;
    const raw = try @import("../lsm/manifest.zig").encodeAlloc(a, .{ .next_run_id = 1, .runs = &.{} });
    defer a.free(raw);
    var outgoing = try IndexLsmScope.graph_forward.deriveEnrolled(&parent, "links");
    defer outgoing.deinit();
    outgoing.setWriteSuite(.aes256_gcm);
    const first = try wal_checkpoint.seal(a, &outgoing, raw);
    defer a.free(first);
    var incoming = try IndexLsmScope.graph_reverse.deriveEnrolled(&parent, "links");
    defer incoming.deinit();
    incoming.setWriteSuite(.aes256_gcm);
    const second = try wal_checkpoint.seal(a, &incoming, raw);
    defer a.free(second);
    try tmp.dir.writeFile(io, .{ .sub_path = forward, .data = first });
    try tmp.dir.writeFile(io, .{ .sub_path = reverse, .data = second });

    const digest = &@as([64]u8, @splat('0'));
    const artifacts = [_]Artifact{
        .{ .path = forward, .install_path = forward, .role = .projection, .projection_name = "links", .size_bytes = first.len, .sha256 = digest },
        .{ .path = reverse, .install_path = reverse, .role = .projection, .projection_name = "links", .size_bytes = second.len, .sha256 = digest },
        .{ .path = "primary-lsm/directory.key", .install_path = "directory.key", .role = .primary, .projection_name = "", .size_bytes = 256, .sha256 = digest },
        .{ .path = "primary-lsm/manifest.bin", .install_path = "manifest.bin", .role = .primary, .projection_name = "", .size_bytes = 128, .sha256 = digest },
    };
    var snapshot: Manifest = .{
        .format_version = format_version,
        .capture_target_sequence = 7,
        .artifacts = &artifacts,
        .primary = .{ .source_backend = "lsm", .artifact_format = "antfly-lsm-checkpoint", .artifact_version = wal_checkpoint.managed_aes_version },
        .projections = &.{.{
            .name = "links",
            .kind = "graph",
            .config_hash = 1,
            .coverage_generation = 1,
            .checkpoint_generation = 1,
            .applied_sequence = 7,
            .target_sequence = 7,
            .artifact_format = "antfly-managed-index-tree",
            .artifact_version = 1,
            .backend_id = "lsm",
            .codec_version = 1,
            .artifact_state = .complete,
            .repair_reason = "",
        }},
    };
    parent.index_format = .primary;
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
    parent.index_format = .graph;
    const result = try inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none);
    try std.testing.expectEqual(@as(u64, 2), result.aes256_gcm_artifacts);
    // An intact checkpoint from the other direction or a sibling graph
    // must fail even when its manifest is valid under the same parent.
    try tmp.dir.writeFile(io, .{ .sub_path = reverse, .data = first });
    try std.testing.expectError(error.AuthenticationFailed, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
    var sibling = try IndexLsmScope.graph_reverse.deriveEnrolled(&parent, "friends");
    defer sibling.deinit();
    const unrelated = try wal_checkpoint.seal(a, &sibling, raw);
    defer a.free(unrelated);
    try tmp.dir.writeFile(io, .{ .sub_path = reverse, .data = unrelated });
    try std.testing.expectError(error.AuthenticationFailed, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));

    snapshot.artifacts = artifacts[1..];
    try std.testing.expectError(error.InvalidNativeBackupManifest, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
    const partial = try std.json.Stringify.valueAlloc(a, snapshot, .{});
    defer a.free(partial);
    var loaded = try parseManifestBytes(a, partial);
    defer loaded.deinit();
    try std.testing.expect(loaded.projectionInvalid("links"));
    try std.testing.expectEqual(InvalidProjectionReason.missing_artifact, loaded.invalid_projections.items[0].reason);
}

test "backup preflight authenticates archived vector and posting WAL commit boundaries" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const wal_cipher = @import("../lsm_backend/wal_cipher.zig");
    const vectorindex = @import("antfly_vectorindex");
    const Fixture = struct {
        fn write(dir: std.Io.Dir, path: []const u8, bytes: []const u8, role: ArtifactRole, projection: []const u8) !Artifact {
            try dir.writeFile(io, .{ .sub_path = path, .data = bytes });
            return .{ .path = path, .role = role, .size_bytes = bytes.len, .sha256 = "", .projection_name = projection };
        }

        const payload = "generation-specific immutable payload";

        fn segment(storage: lsm_backend.Storage, root: []const u8, path: []const u8, parent: *const DirectoryProtection, generation: u64) !Artifact {
            const file = try std.fs.path.join(a, &.{ root, path });
            defer a.free(file);
            var key = (try PostingScope.init(parent, "hbc")).derive();
            defer key.deinit();
            try @import("../protected_posting_segment.zig").publish(a, storage, file, &key, generation, payload, payload.len);
            return .{ .path = path, .role = .projection, .projection_name = "hbc", .size_bytes = try ArtifactCipher.physicalSize(payload.len), .sha256 = "" };
        }

        fn block(storage: lsm_backend.Storage, root: []const u8, path: []const u8, parent: *const DirectoryProtection, role: ArtifactRole) !Artifact {
            const file = try std.fs.path.join(a, &.{ root, path });
            defer a.free(file);
            var sink = try @import("../protected_vector_block.zig").Sink.init(a, storage, file, parent, 1, 0, .normal);
            defer sink.deinit();
            try sink.appendSlice(payload);
            try sink.finish();
            return .{ .path = path, .role = role, .projection_name = "", .size_bytes = try ArtifactCipher.physicalSize(payload.len), .sha256 = "" };
        }

        fn frame(scope: *const DirectoryProtection, generation: u64, offset: u64, comptime magic: *const [4]u8) ![wal_cipher.overhead + 3]u8 {
            var encoded: [wal_cipher.overhead + 3]u8 = @splat(0);
            encoded[wal_cipher.header_len..][0..3].* = "row".*;
            try wal_cipher.seal(scope, .{ .lane = .main, .segment = generation, .offset = offset }, std.mem.readInt(u32, magic, .little), offset, &encoded);
            return encoded;
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    for ([_][]const u8{ "indexes/hbc/posting-segments", "indexes/vector-blocks", "source-vectors" }) |dir| {
        try tmp.dir.createDirPath(io, dir);
    }
    var parent = DirectoryProtection.initForDirectory(io, &@as([32]u8, @splat(8)), @splat(4));
    defer parent.deinit();
    parent.index_format = .graph;
    parent.setWriteSuite(.aes256_gcm);
    var source = parent.deriveSourceVectors().?;
    defer source.deinit();
    var posting = (try PostingScope.init(&parent, "hbc")).walOwner();
    defer posting.deinit();
    var posting_control_key = WalFrames.postingControlScope(&posting);
    defer posting_control_key.deinit();

    var manifest: vectorindex.vector_block_manifest.Manifest = .{
        .base_generation = 1,
        .latest_generation = 1,
        .wal_generation = 2,
        .wal_committed_bytes = 6,
        .covered_source_sequence = 7,
        .shard_count = 1,
        .segments = &.{.{ .generation = 1, .shard_id = 0, .covered_source_sequence = 7, .bytes = Fixture.payload.len, .admission_checksum = 1 }},
        .score_precision = .authoritative_float32,
    };
    manifest.sealed_wals.count = 1;
    manifest.sealed_wals.items[0] = .{ .generation = 1, .committed_bytes = 3, .covered_source_sequence = 6, .last_batch = 1, .min_mutation_sequence = 1 };
    const vector_plain = try manifest.encodeAlloc(a);
    defer a.free(vector_plain);
    const vector_control = try WalFrames.sealManifest(a, &parent, vector_plain);
    defer a.free(vector_control);
    const source_control = try WalFrames.sealManifest(a, &source, vector_plain);
    defer a.free(source_control);
    var posting_checkpoint: vectorindex.posting_wal.Checkpoint = .{
        .segment_generation = 1,
        .segment_checksum = 0x12345678,
        .wal_generation = 2,
        .wal_committed_bytes = 6,
        .covered_source_sequence = 7,
    };
    posting_checkpoint.delta_segment_count = 1;
    posting_checkpoint.delta_segments[0] = .{ .generation = 2, .checksum = 0x43211000 };
    const posting_control = try WalFrames.sealControl(a, &posting_control_key, &posting_checkpoint.encode(), WalFrames.posting_manifest_magic);
    defer a.free(posting_control);

    var exact_wal = WalFrames.vectorScope(&parent);
    defer exact_wal.deinit();
    var source_wal = WalFrames.vectorScope(&source);
    defer source_wal.deinit();
    const sealed_exact = try Fixture.frame(&exact_wal, 1, 0, WalFrames.frame_magic);
    const sealed_source = try Fixture.frame(&source_wal, 1, 0, WalFrames.frame_magic);
    const active_source = try Fixture.frame(&source_wal, 2, 0, WalFrames.frame_magic);
    exact_wal.setWriteSuite(.aes256_gcm);
    const active_exact = try Fixture.frame(&exact_wal, 2, 0, WalFrames.frame_magic);
    const posting_first = try Fixture.frame(&posting, 2, 0, WalFrames.posting_frame_magic);
    posting.setWriteSuite(.aes256_gcm);
    const posting_last = try Fixture.frame(&posting, 2, 3, WalFrames.posting_frame_magic);
    const mixed_posting = posting_first ++ posting_last;

    const authority = @import("../posting_segment_store.zig").authorityReceipt(
        try PostingScope.init(&parent, "hbc"),
    );
    var files = try lsm_backend.NativeStorage.init(a, .threaded);
    defer files.deinit();
    var artifacts = [_]Artifact{
        try Fixture.write(tmp.dir, "indexes/hbc/posting-segments/AUTHORITY", authority.bytes(), .projection, "hbc"),
        try Fixture.write(tmp.dir, "indexes/hbc/posting-segments/CURRENT", posting_control, .projection, "hbc"),
        try Fixture.segment(files.storage(), root, "indexes/hbc/posting-segments/segment-1.afps", &parent, 1),
        try Fixture.segment(files.storage(), root, "indexes/hbc/posting-segments/segment-2.afps", &parent, 2),
        try Fixture.write(tmp.dir, "indexes/hbc/posting-segments/wal-2.afpw", &mixed_posting, .projection, "hbc"),
        try Fixture.write(tmp.dir, "indexes/hbc/posting-segments/wal-3.afpw", "unreferenced", .projection, "hbc"),
        try Fixture.write(tmp.dir, "indexes/vector-blocks/CURRENT", vector_control, .shared_acceleration, ""),
        try Fixture.block(files.storage(), root, "indexes/vector-blocks/block-1-0.afvb", &parent, .shared_acceleration),
        try Fixture.write(tmp.dir, "indexes/vector-blocks/wal-1.afvw", &sealed_exact, .shared_acceleration, ""),
        try Fixture.write(tmp.dir, "indexes/vector-blocks/wal-2.afvw", &active_exact, .shared_acceleration, ""),
        try Fixture.write(tmp.dir, "source-vectors/CURRENT", source_control, .primary, ""),
        try Fixture.block(files.storage(), root, "source-vectors/block-1-0.afvb", &source, .primary),
        try Fixture.write(tmp.dir, "source-vectors/wal-1.afvw", &sealed_source, .primary, ""),
        try Fixture.write(tmp.dir, "source-vectors/wal-2.afvw", &active_source, .primary, ""),
    };
    const snapshot: Manifest = .{
        .format_version = format_version,
        .capture_target_sequence = 7,
        .artifacts = &artifacts,
        .primary = .{ .source_backend = "lsm", .artifact_format = "antfly-lsm-checkpoint", .artifact_version = 6 },
        .projections = &.{.{
            .name = "hbc",
            .kind = "dense_vector",
            .config_hash = 1,
            .coverage_generation = 1,
            .checkpoint_generation = 1,
            .applied_sequence = 7,
            .target_sequence = 7,
            .artifact_format = "antfly-managed-index-tree",
            .artifact_version = 1,
            .backend_id = "hbc",
            .codec_version = 1,
            .artifact_state = .complete,
            .repair_reason = "",
        }},
    };
    const result = try inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none);
    try std.testing.expectEqual(@as(u64, 7), result.aes256_gcm_artifacts);
    try std.testing.expectEqual(@as(u64, 5), result.wal_extents);
    try std.testing.expectEqual(@as(u64, 6), result.wal_ciphers.aes256_gcm_records);
    try std.testing.expectEqual(@as(u64, 1), result.cipher_free_controls);
    try std.testing.expectEqual(@as(u64, 13), result.total());

    // Keep every file on disk. An omitted dependency must not be recovered
    // from another generation, classified as absent, or silently ignored.
    for ([_]usize{ 0, 2, 3, 7, 11 }) |omitted| {
        var subset: [artifacts.len - 1]Artifact = undefined;
        @memcpy(subset[0..omitted], artifacts[0..omitted]);
        @memcpy(subset[omitted..], artifacts[omitted + 1 ..]);
        var incomplete = snapshot;
        incomplete.artifacts = &subset;
        try std.testing.expectError(error.BackupArtifactMissing, inspectMountedProjectionCiphers(a, io, root, &incomplete, &parent, .none));
    }
    artifacts[3].projection_name = "foreign";
    try std.testing.expectError(error.InvalidNativeBackupManifest, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
    artifacts[3].projection_name = "hbc";

    // A validly sealed CURRENT can still describe a different block length.
    var wrong_segment = manifest.segments[0];
    wrong_segment.bytes += 1;
    var wrong_manifest = manifest;
    wrong_manifest.segments = &.{wrong_segment};
    const wrong_plain = try wrong_manifest.encodeAlloc(a);
    defer a.free(wrong_plain);
    const wrong_control = try WalFrames.sealManifest(a, &parent, wrong_plain);
    defer a.free(wrong_control);
    artifacts[6] = try Fixture.write(tmp.dir, artifacts[6].path, wrong_control, .shared_acceleration, "");
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
    artifacts[6] = try Fixture.write(tmp.dir, artifacts[6].path, vector_control, .shared_acceleration, "");

    var corrupted = authority.data;
    corrupted[0] ^= 1;
    _ = try Fixture.write(tmp.dir, artifacts[0].path, &corrupted, .projection, "hbc");
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
    _ = try Fixture.write(tmp.dir, artifacts[0].path, authority.bytes(), .projection, "hbc");

    // The archive can authenticate a larger file than its CURRENT authorizes.
    artifacts[4] = try Fixture.write(tmp.dir, artifacts[4].path, &(mixed_posting ++ posting_last), .projection, "hbc");
    try std.testing.expectError(error.InvalidVectorWalExtent, inspectMountedProjectionCiphers(a, io, root, &snapshot, &parent, .none));
}
