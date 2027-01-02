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

const std = @import("std");
const record_reader = @import("antfly-json").records;

const builtin = @import("builtin");

const Allocator = std.mem.Allocator;

const backup_codec = @import("../backup_codec.zig");
const backup_bundle = @import("../backup_bundle.zig");
const backup_bundle_io = @import("../backup_bundle_io.zig");
const backups_api = @import("../../api/backups.zig");
const native_backup = @import("../db/native_backup.zig");
const connection = @import("portable_restore.zig").connection;

const db_mod = @import("portable_restore.zig").db_mod;

const db_types = @import("../db/types.zig");
const group_ids = @import("../../common/group_ids.zig");
const internal_keys = @import("../internal_keys.zig");
const portable_backup = @import("../portable_backup.zig");
const query_api = @import("../../api/query.zig");
const tables_api = @import("../../api/tables.zig");
const table_writes = @import("../../api/table_writes.zig");
const fs_paths = @import("portable_restore.zig").fs_paths;

const full_text_index_defaults = @import("../../common/full_text_index_defaults.zig");

pub const max_afb_file_bytes: usize = 64 * 1024 * 1024 * 1024;

pub const PreparationOptions = struct {
    /// Borrowed through manifest publication only. A published receipt and
    /// a pending server job outlive the input staging operation.
    cancellation: backups_api.CancellationToken = .none,
    source_sha256: ?[32]u8 = null,
    /// Allow reconciliation of an exact local receipt after a lost reply.
    replay_manifest: bool = false,
    archive_keyring: ?[]const u8 = null,
    file_key_provider: ?lite_backend.native.FileKeyProvider = null,
    staging_dir: ?[]const u8 = null,
    max_input_bytes: u64 = max_afb_file_bytes,
    max_prepared_bytes: u64 = 128 * 1024 * 1024 * 1024,
};

const LiteDb = @import("portable_restore.zig").LiteDb;

const portable_generation_lease_magic = @import("portable_restore.zig").portable_generation_lease_magic;

pub const PrivateRestoreFile = @import("portable_restore.zig").PrivateRestoreFile;

pub const confirmPublishedFileDurability = @import("portable_restore.zig").confirmPublishedFileDurability;

pub const failNextPublishedFileDirectorySyncForTest = @import("portable_restore.zig").failNextPublishedFileDirectorySyncForTest;

pub const isImportTargetEmpty = @import("portable_restore.zig").isImportTargetEmpty;

pub const finalizeRestoredLiteDb = @import("portable_restore.zig").finalizeRestoredLiteDb;
pub const finalizeRestoredLiteDbControlled = @import("portable_restore.zig").finalizeRestoredLiteDbControlled;

pub const populateUnpublishedLiteDb = @import("portable_restore.zig").populateUnpublishedLiteDb;

pub const populateUnpublishedLiteDbFromPortableFile = @import("portable_restore.zig").populateUnpublishedLiteDbFromPortableFile;
pub const populateUnpublishedLiteDbFromPortableFileControlled = @import("portable_restore.zig").populateUnpublishedLiteDbFromPortableFileControlled;

pub const importPortableIntoLiteDb = @import("portable_restore.zig").importPortableIntoLiteDb;

pub const StagedRestore = struct {
    table_manifest_sha256: [32]u8,
    backup_id: []const u8,
    location: []const u8,
    snapshot_path: []const u8,
    table_name: []const u8,

    pub fn deinit(self: *StagedRestore, allocator: Allocator) void {
        allocator.free(self.backup_id);
        allocator.free(self.location);
        allocator.free(self.snapshot_path);
        allocator.free(self.table_name);
        self.* = undefined;
    }
};

const PortableManifestMetadata = struct {
    schema_json: []const u8,
    indexes_json: []const u8,

    pub fn deinit(self: *PortableManifestMetadata, allocator: Allocator) void {
        allocator.free(self.schema_json);
        allocator.free(self.indexes_json);
        self.* = undefined;
    }
};

pub const preflight = @import("backup_preflight.zig");
const lite_backend = @import("backend.zig");
const embedded_catalog = @import("embedded_catalog.zig");

/// The owner of a Lite catalog resolves logical tables. Shared storage never
/// guesses a server catalog's key format or treats an unknown owner as root.
pub const LiteInspector = *const fn (Allocator, std.Io, *lite_backend.Handle, *StoreInspection) anyerror!void;

/// Always returns a versioned report for source failures. Partial counts are
/// explicitly incomplete, and no failed scan can produce a compatible verdict.
pub fn inspectInputJsonAlloc(allocator: Allocator, input_path: []const u8, destination_json: ?[]const u8, options: preflight.Options) ![]u8 {
    return inspectInputJsonAllocWithLiteInspector(allocator, input_path, destination_json, options, inspectEmbeddedLite);
}

pub fn inspectInputJsonAllocWithLiteInspector(allocator: Allocator, input_path: []const u8, destination_json: ?[]const u8, options: preflight.Options, lite_inspector: LiteInspector) ![]u8 {
    var report: preflight.Report = .{ .allocator = allocator };
    defer report.deinit();
    inspectInput(allocator, input_path, options, &report, lite_inspector) catch |err| {
        if (err == error.OutOfMemory) return err;
        report.analysis_complete = false;
        report.failure_code = report.failure_code orelse switch (err) {
            error.Canceled => "cancelled",
            error.BackupInputLimitExceeded, error.BackupExpansionLimitExceeded, error.BackupManifestTooLarge, error.PreflightLimitExceeded => "limit_exceeded",
            error.SourceFileChanged => "source_changed",
            error.WriterLocked => "source_busy",
            error.BackupKeyRequired => "backup_key_required",
            error.InvalidEncryptedBackup => "encrypted_input_invalid",
            error.UnsupportedBackupEncryption => "unsupported_backup_encryption",
            error.UnexpectedFileKeyring => "unexpected_file_keyring",
            error.LiteFileKeyRequired => "file_key_required",
            error.Unavailable => if (options.file_keyring != null) "file_key_unavailable" else "input_uninspectable",
            error.AuthenticationFailed, error.CorruptInput, error.InvalidNativeKeyEnvelope, error.InvalidLiteFileKey, error.TruncatedNativeHeader => if (report.encrypted_lite) "encrypted_input_invalid" else "input_uninspectable",
            error.BackupBaseRequired => "base_required",
            error.BackupArtifactIntegrityMismatch => "artifact_integrity_mismatch",
            error.NativeCheckpointKeyRequired => "native_checkpoint_key_required",
            error.NativeCheckpointKeyUnavailable => "native_checkpoint_key_unavailable",
            error.NativeCheckpointKeyInvalid => "native_checkpoint_key_invalid",
            error.InvalidNativePrimaryOwners => "invalid_native_primary_owners",
            error.UnexpectedNativePrimaryKeys => "unexpected_native_primary_keys",
            error.UnsupportedLiteInspectionLayout, error.StandaloneLiteCatalogRequiresApi => "unsupported_lite_layout",
            error.UnsupportedReplicationInspection => "unsupported_replication_source",
            else => "input_uninspectable",
        };
    };
    return report.jsonAlloc(destination_json);
}

fn inspectInput(allocator: Allocator, input_path: []const u8, options: preflight.Options, report: *preflight.Report, lite_inspector: LiteInspector) !void {
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var stores = StoreInspection.init(allocator, io, options, report);
    try options.cancellation.check();
    var source = try openInputFile(io, input_path);
    defer source.close(io);
    // §8.7 row 4 (lite-single-commit-write-path.md's shared-lock-region
    // migration) does not reach this lock: it excludes a concurrent
    // *backup writer still streaming bytes* into `input_path`, proven by
    // the matching test ("...rejects same-size native source changes
    // since admission" and the "busy.afb" case below), not a Lite
    // writer's commit. At this point the format of `input_path` is not
    // even known yet (the magic-byte check is further down) -- it may be
    // a `.afb` bundle or a portable backup that was never a Lite database
    // at all, so there is no `shared_lock_region.zig` region for it to
    // join; the thing excluded against never opens one either (a backup
    // writer streams this file with a plain kernel lock of its own, not
    // through `inode_lock.zig`/`PathWriterLock`). Stays a kernel lock.
    if (!try source.tryLock(io, .shared)) return error.WriterLocked;
    defer source.unlock(io);
    try checkInputLimit(io, source, options.max_input_bytes);
    const initial = try source.stat(io);
    var magic: [8]u8 = undefined;
    const n = try source.readPositionalAll(io, &magic, 0);
    const encryption = @import("../encrypted_backup.zig");
    if (n == magic.len and std.mem.eql(u8, &magic, encryption.magic)) {
        const path = options.archive_keyring orelse return error.BackupKeyRequired;
        // Bind every inspected stream to the exact retained ciphertext in
        // the frame scan, including archives without native primary keys.
        var opened = @import("../../common/backup_files.zig").openIndexed(allocator, io, source, path, options.max_input_bytes, options.max_expanded_bytes, .{ .inspect_locked = .{ .path = input_path, .cancellation = options.cancellation } }) catch |err| {
            report.failure_code = switch (err) {
                error.Unavailable => "backup_key_unavailable",
                error.CorruptInput, error.EndOfStream => "encrypted_input_invalid",
                else => null,
            };
            return err;
        };
        defer opened.deinit();
        if (options.file_keyring != null) return error.UnexpectedFileKeyring;
        report.source_bytes = opened.size;
        const digest = std.fmt.bytesToHex(opened.sha256.?, .lower);
        stores.options.staging_dir = options.staging_dir orelse ".";
        try inspectAfb(allocator, input_path, backup_codec.FileReader.initEncrypted(&opened), digest, stores.options, &stores, report);
        try opened.checkUnchanged();
        const ciphertext = opened.ciphertext_identity orelse return error.InvalidEncryptedBackup;
        report.archive_protection = .{
            .ciphertext_sha256 = std.fmt.bytesToHex(ciphertext.sha256, .lower),
            .ciphertext_size_bytes = ciphertext.size_bytes,
            .dependency = try opened.dependency().dupe(allocator),
            .cipher = opened.payloadCipher().name(),
        };
        try finishInspection(io, input_path, initial, digest, report);
        return;
    }
    if (options.archive_keyring != null or std.mem.endsWith(u8, input_path, ".afe")) return error.InvalidEncryptedBackup;
    report.source_bytes = initial.size;
    if (n != magic.len) return error.InvalidMagic;
    const protected = lite_backend.native.isProtectedFile(&magic);
    var raw_header: [lite_backend.native.header_size]u8 = undefined;
    if (protected) {
        report.format = "lite";
        report.encrypted_lite = true;
        if (initial.size < raw_header.len or try source.readPositionalAll(io, &raw_header, 0) != raw_header.len) return error.TruncatedNativeHeader;
        if (options.file_keyring == null) {
            // Checks public framing before reporting the missing credential.
            _ = try lite_backend.native.decodeHeader(&raw_header);
            return error.SourceFileChanged;
        }
    }
    if (!protected and options.file_keyring != null) return error.UnexpectedFileKeyring;
    var protection: ?preflight.FileProtection = null;
    const digest = try preflightFileDigest(io, source, initial.size, options, if (protected) &raw_header else "");
    if (protected or std.mem.startsWith(u8, &magic, "AFLITE")) {
        if (options.native_primary_keys != null) return error.UnexpectedNativePrimaryKeys;
        report.format = "lite";
        const Keyring = @import("../../common/secret_keyring.zig").Keyring;
        // The same header bytes contribute to the digest and authenticate the
        // metadata. Opening the engine with the mounted key avoids a second unwrap.
        var mounted: ?lite_backend.native.FileKey = null;
        defer if (mounted) |*key| key.deinit();
        if (options.file_keyring) |path| {
            var keyring = Keyring{ .alloc = allocator, .io = io, .path = path };
            var dependency: lite_backend.native.FileKeyDependency = undefined;
            mounted = try lite_backend.native.authenticateInspectionHeader(allocator, &raw_header, keyring.provider(), &dependency);
            protection = .{
                .dependency = dependency,
                .cipher = mounted.?.suite.name(),
            };
        }
        var lite = try lite_backend.Handle.open(allocator, input_path, .{
            .read_only = true,
            .mounted_file_key = if (mounted) |*key| key else null,
        });
        defer lite.deinit();
        report.format_version = lite_backend.native.magic[6];
        // The reopened path must still identify the descriptor hashed above.
        var reopened = try openInputFile(io, input_path);
        defer reopened.close(io);
        if (!backups_api.localArtifactStatsEqual(initial, try reopened.stat(io))) return error.SourceFileChanged;
        try lite_inspector(allocator, io, &lite, &stores);
    } else if (backup_codec.isAfbFormat(&magic)) {
        try inspectAfb(allocator, input_path, backup_codec.FileReader.init(io, source, initial.size), digest, options, &stores, report);
    } else return error.InvalidMagic;
    if (!backups_api.localArtifactStatsEqual(initial, try source.stat(io))) return error.SourceFileChanged;
    const final_digest = try preflightFileDigest(io, source, initial.size, options, "");
    if (!std.mem.eql(u8, &digest, &final_digest)) return error.SourceFileChanged;
    try finishInspection(io, input_path, initial, digest, report);
    if (protection) |p| report.file_protection = .{
        .dependency = try p.dependency.dupe(allocator),
        .cipher = p.cipher,
    };
}

fn finishInspection(io: std.Io, input_path: []const u8, initial: std.Io.File.Stat, digest: preflight.Digest, report: *preflight.Report) !void {
    // Path replacement is distinct from in-place descriptor mutation.
    var final_source = try openInputFile(io, input_path);
    defer final_source.close(io);
    if (!backups_api.localArtifactStatsEqual(initial, try final_source.stat(io))) return error.SourceFileChanged;
    report.source_sha256 = digest;
    report.scan_complete = true;
    report.counts_complete = report.analysis_complete;
}

const NativePrimaryOwners = struct {
    const Wire = struct {
        version: u32,
        shards: []const struct { group_id: u64, owner: []const u8 },
    };
    const Map = std.AutoHashMap(u64, []const u8);

    parsed: std.json.Parsed(Wire),
    remaining: Map,

    fn init(a: Allocator, json: []const u8) !NativePrimaryOwners {
        var parsed = record_reader.parseFromSlice(Wire, a, json, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidNativePrimaryOwners,
        };
        errdefer parsed.deinit();
        if (parsed.value.version != 1 or parsed.value.shards.len == 0) return error.InvalidNativePrimaryOwners;
        var remaining = Map.init(a);
        errdefer remaining.deinit();
        for (parsed.value.shards) |shard| {
            if (shard.group_id == 0) return error.InvalidNativePrimaryOwners;
            @import("../../common/secret_contract.zig").validateName(shard.owner) catch return error.InvalidNativePrimaryOwners;
            const slot = try remaining.getOrPut(shard.group_id);
            if (slot.found_existing) return error.InvalidNativePrimaryOwners;
            slot.value_ptr.* = shard.owner;
        }
        return .{ .parsed = parsed, .remaining = remaining };
    }

    fn deinit(self: *NativePrimaryOwners) void {
        self.remaining.deinit();
        self.parsed.deinit();
    }
};

fn inspectAfb(allocator: Allocator, input_path: []const u8, archive: backup_codec.FileReader, digest: preflight.Digest, options: preflight.Options, stores: *StoreInspection, report: *preflight.Report) !void {
    var framing = archive;
    const header = try framing.readHeader();
    if (header.table_count != 1) return error.InvalidBackupRequest;
    report.format_version = header.format_version;
    var file_bundle = false;
    var native_owners: ?NativePrimaryOwners = null;
    defer if (native_owners) |*owners| owners.deinit();
    if (header.format_version == backup_codec.format_version) {
        const max_block_bytes = std.math.cast(usize, options.max_expanded_bytes) orelse std.math.maxInt(usize);
        var root = try backup_bundle_io.readManifestFromReaderLimited(allocator, archive, max_block_bytes);
        defer root.deinit();
        if (root.value.mode != .full) return error.BackupBaseRequired;
        try backup_bundle.validateReadablePayloadFeatures(root.value);
        file_bundle = root.value.representation != .portable;
        try backup_bundle.validatePreparationSizeLimit(root.value, options.max_expanded_bytes);
        if (options.native_primary_keys) |keys| {
            if (root.value.representation != .native) return error.UnexpectedNativePrimaryKeys;
            native_owners = try NativePrimaryOwners.init(allocator, keys.owners_json);
        }
        if (file_bundle) {
            report.format = if (root.value.representation == .native) "native" else "portable";
            var index = try backup_bundle_io.FileBundleIndex.init(allocator, archive, max_block_bytes, options.cancellation);
            defer index.deinit();
            var manifest = try readIndexedTableManifest(allocator, &index);
            defer manifest.deinit(allocator);
            try validateBundledTable(allocator, index.manifest.value, &manifest);
            if (root.value.representation == .native) {
                return inspectIndexedNativeBundle(allocator, &index, &manifest, stores, if (native_owners) |*owners| owners else null);
            }
            if (hasActiveMigration(&manifest)) report.restore_blocker = "unsupported_schema_migration";
            // The table manifest is executable metadata as well as the
            // per-shard catalogs. Inspect it independently before all shards.
            var inspector: preflight.Inspector = .{ .allocator = allocator, .report = report, .options = options };
            defer inspector.deinit();
            try inspector.indexCatalogJson(manifest.indexes_json);
            try inspector.replicationSourcesJson(manifest.replication_sources_json);
            for (manifest.shards) |shard| {
                try options.cancellation.check();
                if (manifest.content_policy == .schema_only) continue;
                // Backup IDs and immutable artifact generation IDs differ.
                try backups_api.validateArtifactRelativePath(shard.snapshot_path);
                var blob = try index.openBlob(shard.artifact_sha256, shard.artifact_size_bytes);
                defer blob.deinit();
                try stores.inspectArchive(blob.reader(), .{ .indexes_json = manifest.indexes_json });
            }
        }
    }
    if (!file_bundle) {
        if (options.native_primary_keys != null) return error.UnexpectedNativePrimaryKeys;
        report.format = "portable";
        var catalog_digest: ?preflight.Digest = null;
        var companion: ?backups_api.TableBackupManifest = if (archive.encrypted) |encrypted| block: {
            const bytes = encrypted.manifest.bytes;
            if (bytes.len == 0) break :block null;
            catalog_digest = preflight.hash(bytes);
            break :block try backups_api.parsePortableCompanion(allocator, bytes);
        } else try readPortableCompanion(allocator, input_path, &catalog_digest);
        defer if (companion) |*manifest| manifest.deinit(allocator);
        report.catalog_source = if (companion != null) "companion" else "archive";
        if (companion) |manifest| {
            try backups_api.verifyPortableCompanion(&manifest, archive.size, &digest);
            report.catalog_sha256 = catalog_digest;
            if (hasActiveMigration(&manifest))
                report.restore_blocker = "unsupported_schema_migration";
        }
        const catalogs: InspectionCatalogs = if (companion) |manifest|
            .{ .indexes_json = manifest.indexes_json, .replication_sources_json = manifest.replication_sources_json }
        else
            .{};
        _ = try inspectPortableCatalogs(allocator, archive, options, report, catalogs);
    }
}

fn inspectIndexedNativeBundle(a: Allocator, index: *const backup_bundle_io.FileBundleIndex, manifest: *const backups_api.TableBackupManifest, stores: *StoreInspection, owners: ?*NativePrimaryOwners) !void {
    const root = index.manifest.value;
    if (owners != null) stores.report.native_cipher_unclassified_artifacts = root.objects.len - 1;
    if (hasActiveMigration(manifest)) stores.report.restore_blocker = "unsupported_schema_migration";
    var inspector: preflight.Inspector = .{ .allocator = a, .report = stores.report, .options = stores.options };
    defer inspector.deinit();
    try inspector.indexCatalogJson(manifest.indexes_json);
    try inspector.replicationSourcesJson(manifest.replication_sources_json);
    if (manifest.content_policy == .complete) for (manifest.shards) |shard| {
        const objects = try nativeBundleTree(a, index, shard);
        try verifyIndexedNativeShard(a, index, shard);
        var view: @import("../native_bundle_storage.zig").View = .{ .index = index, .objects = objects };
        const storage = view.storage();
        const owner = if (owners) |bindings|
            if (bindings.remaining.fetchRemove(shard.group_id)) |pair| pair.value else null
        else
            null;
        var catalogs: InspectionCatalogs = .{
            .indexes_json = manifest.indexes_json,
            .native_primary_owner = owner,
            .native_group_id = shard.group_id,
            .native_verified_tree_bytes = shard.artifact_size_bytes,
        };
        const checkpoint_path = try std.fmt.allocPrint(a, "{s}/" ++ native_backup.manifest_file_name, .{shard.snapshot_path});
        defer a.free(checkpoint_path);
        const checkpoint_bytes = storage.readFileAlloc(a, checkpoint_path, native_backup.max_manifest_bytes) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        const manifest_size = if (checkpoint_bytes) |raw| raw.len else 0;
        var checkpoint: ?native_backup.LoadedManifest = if (checkpoint_bytes) |raw| try native_backup.parseOwnedManifestBytes(a, raw) else null;
        defer if (checkpoint) |*loaded| loaded.deinit();
        const logical_path = try std.fmt.allocPrint(a, "{s}/store.bin", .{shard.snapshot_path});
        defer a.free(logical_path);
        const logical_object = backup_bundle.findObject(objects, logical_path);
        if (checkpoint == null) stores.report.native_cipher_unclassified_artifacts = null;
        if (if (checkpoint) |*loaded| native_backup.isLogical(loaded.value()) else logical_object != null) {
            if (owner != null) return error.UnexpectedNativePrimaryKeys;
            const core = @import("../db/core.zig");
            const descriptor = try std.fmt.allocPrint(a, "{s}/" ++ core.logical_snapshot_manifest_file_name, .{shard.snapshot_path});
            defer a.free(descriptor);
            const definition = view.storage().readFileAlloc(a, descriptor, 4096) catch |err| switch (err) {
                error.FileNotFound => null,
                else => return err,
            };
            defer if (definition) |bytes| a.free(bytes);
            if (definition) |bytes| try core.validateLogicalSnapshotManifest(a, bytes);
            const object = logical_object orelse return error.InvalidNativeBackupManifest;
            var blob = try index.openBlob(object.sha256, object.size_bytes);
            defer blob.deinit();
            try stores.inspectLogicalReader(blob.reader(), catalogs);
        } else if (checkpoint) |*loaded| {
            const path = try std.fmt.allocPrint(a, "{s}/" ++ native_backup.primary_lsm_directory_name, .{shard.snapshot_path});
            defer a.free(path);
            catalogs.native_snapshot = .{ .root = shard.snapshot_path, .manifest = loaded.value(), .manifest_bytes = manifest_size };
            try stores.inspectNativePrimary(path, loaded.value().primary.artifact_version, catalogs, storage);
        } else {
            try stores.inspectNativePrimary(shard.snapshot_path, null, catalogs, storage);
        }
    };
    if (owners) |bindings| if (bindings.remaining.count() != 0) return error.UnexpectedNativePrimaryKeys;
}

fn preflightFileDigest(io: std.Io, source: std.Io.File, size: u64, options: preflight.Options, prefix: []const u8) !preflight.Digest {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var buffer: [64 * 1024]u8 = undefined;
    hasher.update(prefix);
    var offset: u64 = prefix.len;
    while (offset < size) {
        try options.cancellation.check();
        const want: usize = @intCast(@min(buffer.len, size - offset));
        if (try source.readPositionalAll(io, buffer[0..want], offset) != want) return error.SourceFileChanged;
        hasher.update(buffer[0..want]);
        offset += want;
    }
    var digest: [32]u8 = undefined;
    hasher.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

/// One budget for the entire source, including every table/shard. Each store
/// gets its own selector/model scope so names cannot leak between tables.
pub const InspectionCatalogs = struct {
    native_primary_owner: ?[]const u8 = null,
    native_group_id: ?u64 = null,
    native_verified_tree_bytes: ?u64 = null,
    native_snapshot: ?struct {
        root: []const u8,
        manifest: *const native_backup.Manifest,
        manifest_bytes: u64,
    } = null,
    indexes_json: []const u8 = "",
    replication_sources_json: []const u8 = "",
};

pub const StoreInspection = struct {
    allocator: Allocator,
    io: std.Io,
    options: preflight.Options,
    report: *preflight.Report,
    remaining_expanded_bytes: u64,
    remaining_logical_bytes: u64,

    pub fn init(allocator: Allocator, io: std.Io, options: preflight.Options, report: *preflight.Report) StoreInspection {
        return .{ .allocator = allocator, .io = io, .options = options, .report = report, .remaining_expanded_bytes = options.max_expanded_bytes, .remaining_logical_bytes = options.max_expanded_bytes };
    }

    pub fn reserveExpansion(self: *StoreInspection, bytes: u64) !void {
        if (bytes > self.remaining_expanded_bytes) return error.BackupExpansionLimitExceeded;
        self.remaining_expanded_bytes -= bytes;
    }

    pub fn inspectNamespace(self: *StoreInspection, backend: *lite_backend.Handle, namespace: []const u8, catalogs: InspectionCatalogs) !void {
        var store = try @import("../docstore.zig").DocStore.openRuntime(self.allocator, try backend.runtimeStoreForNamespace(namespace));
        defer store.close();
        try self.inspect(&store, catalogs);
    }

    pub fn inspect(self: *StoreInspection, store: *@import("../docstore.zig").DocStore, catalogs: InspectionCatalogs) !void {
        const scanned = try self.inspectMountedPrimary(store, catalogs, @min(self.remaining_expanded_bytes, self.remaining_logical_bytes));
        self.remaining_expanded_bytes -= scanned;
        self.remaining_logical_bytes -= scanned;
    }

    fn inspectNativeShard(self: *StoreInspection, root: [:0]const u8, catalogs: InspectionCatalogs) !void {
        const a = self.allocator;
        const io = self.io;
        const manifest_path = try std.fs.path.join(a, &.{ root, native_backup.manifest_file_name });
        defer a.free(manifest_path);
        const raw = native_backup.readFileAlloc(a, io, manifest_path, native_backup.max_manifest_bytes) catch |err| switch (err) {
            error.FileNotFound => {
                // Released snapshots may have the legacy logical image or a root LSM.
                self.report.native_cipher_unclassified_artifacts = null;
                if (try self.inspectLogicalShard(root, catalogs)) return;
                return self.inspectNativePrimary(root, null, catalogs, null);
            },
            else => return err,
        };
        const manifest_size = raw.len;
        var manifest = try native_backup.parseOwnedManifestBytes(a, raw);
        defer manifest.deinit();
        if (native_backup.isLogical(manifest.value())) {
            if (!try self.inspectLogicalShard(root, catalogs)) return error.InvalidNativeBackupManifest;
            return;
        }
        const primary = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, native_backup.primary_lsm_directory_name }, 0);
        defer a.free(primary);
        var native_catalogs = catalogs;
        native_catalogs.native_snapshot = .{ .root = root, .manifest = manifest.value(), .manifest_bytes = manifest_size };
        try self.inspectNativePrimary(primary, manifest.value().primary.artifact_version, native_catalogs, null);
    }

    fn inspectNativePrimary(self: *StoreInspection, path: []const u8, declared_version: ?u32, catalogs: InspectionCatalogs, storage: ?@import("../lsm_backend.zig").Storage) !void {
        const a = self.allocator;
        const io = self.io;
        const checkpoint = @import("../lsm_backend/wal_checkpoint.zig");
        const manifest_path = try std.fs.path.join(a, &.{ path, "manifest.bin" });
        defer a.free(manifest_path);
        var prefix: [checkpoint.magic.len]u8 = undefined;
        if (storage) |source| {
            try source.readFileRangeInto(a, manifest_path, 0, &prefix);
        } else {
            const file = try openInputFile(io, manifest_path);
            defer file.close(io);
            if (try file.readPositionalAll(io, &prefix, 0) != prefix.len) return error.InvalidNativeBackupManifest;
        }
        const version = checkpoint.version(&prefix);
        if (declared_version) |expected| {
            if (version != expected) return error.InvalidNativeBackupManifest;
        }
        const managed = checkpoint.isManagedVersion(version);
        if (version != 1 and !managed) return error.NativeCheckpointKeyRequired;
        if (!managed and catalogs.native_primary_owner != null) return error.UnexpectedNativePrimaryKeys;
        var ring: @import("../../common/secret_keyring.zig").Keyring = undefined;
        const directory_key: ?@import("../../common/directory_key.zig").Managed = if (managed) key: {
            const keys = self.options.native_primary_keys orelse return error.NativeCheckpointKeyRequired;
            const owner = catalogs.native_primary_owner orelse return error.NativeCheckpointKeyRequired;
            ring = .{ .alloc = a, .io = io, .path = keys.keyring };
            break :key .{ .io = io, .provider = ring.provider(), .owner = owner };
        } else null;
        const lsm = @import("../lsm_backend.zig");
        var backend = lsm.BackendHandle.open(a, path, .{
            .backend = .{ .read_only = true, .create_if_missing = false },
            .storage = storage,
            .wal_enabled = managed,
            .directory_key = directory_key,
        }) catch |err| {
            if (!managed) return err;
            return switch (err) {
                error.Unavailable => error.NativeCheckpointKeyUnavailable,
                error.AuthenticationFailed, error.CorruptInput, error.LsmDirectoryKeyMissing => error.NativeCheckpointKeyInvalid,
                else => err,
            };
        };
        defer backend.close();
        // A manifested server primary opens the DB owner's named document store.
        // Keep the historical bare-root reader for images without a manifest.
        var runtime_store = try backend.backend.runtimeStore(a, .{ .name = if (declared_version != null) "docs" else null });
        var store = @import("../docstore.zig").DocStore.openRuntime(a, runtime_store) catch |err| {
            runtime_store.deinit();
            return err;
        };
        defer store.close();
        self.remaining_logical_bytes -= try self.inspectMountedPrimary(&store, catalogs, self.remaining_logical_bytes);
        if (managed) {
            const group_id = catalogs.native_group_id orelse return error.InvalidNativePrimaryOwners;
            // The read mount has authenticated these exact envelope bytes.
            const envelope = backend.backend.directory_key_envelope orelse return error.NativeCheckpointKeyInvalid;
            const view = try @import("../../common/secret_record.zig").decode(envelope);
            const protection = backend.backend.options.wal_protection orelse return error.NativeCheckpointKeyInvalid;
            const transfer = @import("../db/managed_primary_transfer.zig");
            const AuditTree = @import("../db/native_audit_tree.zig").Tree;
            const cancellation = self.options.cancellation;
            const ciphers = if (storage) |source|
                try transfer.inspectArchivedCiphers(.{ .allocator = a, .io = io, .root = .{ .archive = .{ .storage = source, .path = path } } }, protection, cancellation)
            else
                try transfer.inspectMountedCiphers(a, io, path, protection, cancellation);
            var projection_ciphers: native_backup.ProjectionCiphers = .{};
            var export_receipt_verified = false;
            if (catalogs.native_snapshot) |snapshot| {
                if (storage) |source| {
                    const tree: AuditTree = .{ .allocator = a, .io = io, .root = .{ .archive = .{ .storage = source, .path = snapshot.root } } };
                    projection_ciphers = try native_backup.inspectProjectionCiphers(tree, snapshot.manifest, protection, cancellation);
                    if (catalogs.native_verified_tree_bytes) |tree_bytes|
                        export_receipt_verified = try native_backup.inspectTreeExportReceipt(tree, snapshot.manifest, snapshot.manifest_bytes, tree_bytes);
                } else {
                    projection_ciphers = try native_backup.inspectMountedProjectionCiphers(a, io, snapshot.root, snapshot.manifest, protection, cancellation);
                    if (catalogs.native_verified_tree_bytes) |tree_bytes|
                        export_receipt_verified = try native_backup.inspectExportReceipt(a, io, snapshot.root, snapshot.manifest, snapshot.manifest_bytes, tree_bytes);
                }
            }
            if (self.report.native_cipher_unclassified_artifacts) |*remaining| {
                // The native shard manifest, envelope, and sealed LSM manifest
                // accompany the run files just counted from the mounted cut.
                const classified = ciphers.aes256_gcm_runs + projection_ciphers.total() +
                    3 + @as(u64, @intFromBool(export_receipt_verified));
                remaining.* = std.math.sub(u64, remaining.*, classified) catch return error.InvalidNativeBackupManifest;
            }
            const dependency = try (@import("../../common/secret_record.zig").KeyDependency{
                .identity = view.identity,
                .key_id = view.key_id,
                .cipher = view.cipher,
            }).dupe(a);
            errdefer dependency.free(a);
            try self.report.native_primary_protection.append(a, .{
                .group_id = group_id,
                .dependency = dependency,
                .envelope_sha256 = preflight.hash(envelope),
                .checkpoint_ciphers = ciphers,
                .projection_ciphers = projection_ciphers,
                .export_receipt_verified = export_receipt_verified,
            });
        }
    }

    fn inspectLogicalShard(self: *StoreInspection, path: []const u8, catalogs: InspectionCatalogs) !bool {
        const a = self.allocator;
        const io = self.io;
        const file_path = try std.fs.path.join(a, &.{ path, "store.bin" });
        defer a.free(file_path);
        const file = openInputFile(io, file_path) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        defer file.close(io);
        if (catalogs.native_primary_owner != null) return error.UnexpectedNativePrimaryKeys;
        const size = (try file.stat(io)).size;
        try @import("../db/core.zig").validateLogicalSnapshotManifestIfPresent(a, io, path);
        try self.inspectLogicalReader(backup_codec.FileReader.init(io, file, size), catalogs);
        return true;
    }

    fn inspectLogicalReader(self: *StoreInspection, reader: backup_codec.FileReader, catalogs: InspectionCatalogs) !void {
        const a = self.allocator;
        const io = self.io;
        // Account for the decoded primary and its write journal before importing.
        const decoded_budget = std.math.mul(u64, reader.size, 2) catch return error.BackupExpansionLimitExceeded;
        try self.reserveExpansion(decoded_budget);
        const scratch = try temporaryPreparationPathIn(a, io, "antfly-inspect-native-", "", self.options.staging_dir);
        defer a.free(scratch);
        try std.Io.Dir.cwd().createDir(io, scratch, .fromMode(0o700));
        defer std.Io.Dir.cwd().deleteTree(io, scratch) catch {};
        var key: [32]u8 = undefined;
        defer std.crypto.secureZero(u8, &key);
        try io.randomSecure(&key);
        var scope: [16]u8 = undefined;
        try io.randomSecure(&scope);
        const lsm = @import("../lsm_backend.zig");
        var protection = lsm.WalProtection.initForDirectory(io, &key, scope);
        defer protection.deinit();
        var backend = try lsm.BackendHandle.open(a, scratch, .{ .wal_protection = &protection });
        defer backend.close();
        var runtime_store = try backend.backend.runtimeStore(a, .{});
        var store = @import("../docstore.zig").DocStore.openRuntime(a, runtime_store) catch |err| {
            runtime_store.deinit();
            return err;
        };
        defer store.close();
        _ = try @import("../db/core.zig").importStoreSnapshotFromReader(a, &store, &reader, self.options.cancellation);
        self.remaining_logical_bytes -= try self.inspectMountedPrimary(&store, catalogs, self.remaining_logical_bytes);
    }

    fn inspectMountedPrimary(self: *StoreInspection, store: *@import("../docstore.zig").DocStore, catalogs: InspectionCatalogs, limit: u64) !u64 {
        try self.options.cancellation.check();
        var read = try store.beginReadTxn();
        defer read.abort();
        var options = self.options;
        options.max_expanded_bytes = limit;
        var inspector: preflight.Inspector = .{ .allocator = self.allocator, .report = self.report, .options = options };
        defer inspector.deinit();
        inspector.decoder.useSnapshot(self.allocator, &read);
        if (catalogs.indexes_json.len != 0) try inspector.indexCatalogJson(catalogs.indexes_json);
        if (catalogs.replication_sources_json.len != 0) try inspector.replicationSourcesJson(catalogs.replication_sources_json);
        const scanned = try portable_backup.visitNativePrimaryForInspection(self.allocator, &read, .{
            .max_logical_bytes = options.max_expanded_bytes,
            .max_metadata_bytes = options.max_metadata_bytes,
            .max_document_bytes = options.max_document_bytes,
            .cancellation = options.cancellation,
        }, &inspector, preflight.Inspector.visit);
        if (inspector.decoder.requiresCoordinatedExport() and self.report.restore_blocker == null)
            self.report.restore_blocker = "coordinated_portable_export_required";
        return scanned;
    }

    fn inspectArchive(self: *StoreInspection, archive: backup_codec.FileReader, catalogs: InspectionCatalogs) !void {
        var normalized = self.options;
        normalized.max_input_bytes = archive.size;
        normalized.max_expanded_bytes = self.remaining_logical_bytes;
        const inspected = try inspectPortableCatalogs(self.allocator, archive, normalized, self.report, catalogs);
        self.remaining_logical_bytes -= inspected.logical_bytes;
    }
};

pub fn inspectEmbeddedLite(allocator: Allocator, io: std.Io, backend: *lite_backend.Handle, stores: *StoreInspection) !void {
    _ = io;
    try backend.requireEmbeddedCatalogOwnership();
    var root = try @import("../docstore.zig").DocStore.openRuntime(allocator, backend.native_runtime_store.?);
    defer root.close();
    var read = try root.beginReadTxn();
    defer read.abort();
    const raw = read.get(embedded_catalog.key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    // Parse the directory before exporting anything. It is small, bounded
    // executable metadata, not a request to open every index or provider.
    var catalog: ?std.json.Parsed(embedded_catalog.Catalog) = null;
    defer if (catalog) |*value| value.deinit();
    if (raw) |bytes| {
        if (bytes.len > stores.options.max_metadata_bytes) return error.PreflightLimitExceeded;
        catalog = try record_reader.parseFromSlice(embedded_catalog.Catalog, allocator, bytes, .{});
        if (catalog.?.value.tables.len >= stores.options.max_definitions) return error.PreflightLimitExceeded;
        try embedded_catalog.validate(allocator, catalog.?.value);
    }
    try stores.inspect(&root, .{});
    if (catalog) |value| for (value.value.tables) |table| {
        const namespace = try embedded_catalog.namespaceAlloc(allocator, table.id);
        defer allocator.free(namespace);
        try stores.inspectNamespace(backend, namespace, .{});
    };
}

fn inspectPortableCatalogs(allocator: Allocator, archive: backup_codec.FileReader, options: preflight.Options, report: *preflight.Report, catalogs: InspectionCatalogs) !portable_backup.FileInspection {
    var inspector: preflight.Inspector = .{ .allocator = allocator, .report = report, .options = options };
    defer inspector.deinit();
    if (catalogs.indexes_json.len != 0) try inspector.indexCatalogJson(catalogs.indexes_json);
    if (catalogs.replication_sources_json.len != 0) try inspector.replicationSourcesJson(catalogs.replication_sources_json);
    const limits: portable_backup.FileInspectionOptions = .{ .metadata_first = true, .max_input_bytes = options.max_input_bytes, .max_logical_bytes = options.max_expanded_bytes, .max_metadata_bytes = options.max_metadata_bytes, .max_document_bytes = options.max_document_bytes, .cancellation = options.cancellation };
    if (archive.view != null) {
        var view = archive;
        return portable_backup.inspectPortableReader(allocator, &view, limits, &inspector, preflight.Inspector.visit);
    }
    if (archive.encrypted) |src| return portable_backup.inspectEncryptedPortableBlocks(allocator, src, limits, &inspector, preflight.Inspector.visit);
    return portable_backup.inspectPortableFileBlocks(allocator, archive.io, archive.file, limits, &inspector, preflight.Inspector.visit);
}

pub fn defaultBackupIdAlloc(allocator: Allocator, path: []const u8) ![]u8 {
    const base = std.fs.path.basename(path);
    const stem = if (std.mem.endsWith(u8, base, ".aflite"))
        base[0 .. base.len - ".aflite".len]
    else if (std.mem.endsWith(u8, base, ".afb2"))
        base[0 .. base.len - ".afb2".len]
    else if (std.mem.endsWith(u8, base, ".afb"))
        base[0 .. base.len - ".afb".len]
    else
        base;
    return backupIdFromStem(allocator, stem);
}

fn backupIdFromStem(allocator: Allocator, stem: []const u8) ![]u8 {
    var out = try std.ArrayListUnmanaged(u8).initCapacity(allocator, "lite-".len + stem.len);
    errdefer out.deinit(allocator);
    try out.appendSlice(allocator, "lite-");
    for (stem) |byte| {
        try out.append(allocator, if (std.ascii.isAlphanumeric(byte) or byte == '-' or byte == '_') byte else '-');
    }
    return try out.toOwnedSlice(allocator);
}

pub fn stageInputRestoreBackup(
    allocator: Allocator,
    input_path: []const u8,
    table_name: []const u8,
    backup_id: []const u8,
    location_uri: []const u8,
) !StagedRestore {
    return stageInputRestoreBackupWithOptions(allocator, input_path, table_name, backup_id, location_uri, .{});
}

/// Prepares an isolated restore source; this is not destination/dependency
/// admission. Callers must keep the repository private until their preflight
/// and create-only target admission have completed.
pub fn stageInputRestoreBackupWithOptions(
    allocator: Allocator,
    input_path: []const u8,
    table_name: []const u8,
    backup_id: []const u8,
    location_uri: []const u8,
    options: PreparationOptions,
) !StagedRestore {
    if (options.replay_manifest and options.source_sha256 == null) return error.InvalidArguments;
    try options.cancellation.check();
    var owned_backup_id: ?[]u8 = null;
    defer if (owned_backup_id) |value| allocator.free(value);
    const resolved_backup_id = if (backup_id.len > 0)
        backup_id
    else blk: {
        const name = std.fs.path.basename(input_path);
        owned_backup_id = if (options.archive_keyring != null)
            try backupIdFromStem(allocator, if (std.mem.endsWith(u8, name, ".afe")) name[0 .. name.len - 4] else name)
        else
            try defaultBackupIdAlloc(allocator, input_path);
        break :blk owned_backup_id.?;
    };
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var source = try openInputFile(io, input_path);
    defer source.close(io);
    try checkInputLimit(io, source, options.max_input_bytes);
    var magic: [8]u8 = undefined;
    const count = try source.readPositionalAll(io, &magic, 0);
    try options.cancellation.check();
    if (count == magic.len and std.mem.eql(u8, &magic, @import("../encrypted_backup.zig").magic)) {
        if (options.archive_keyring == null) return error.BackupKeyRequired;
        return stageAfbRestoreBackupWithOptions(allocator, input_path, table_name, backup_id, resolved_backup_id, location_uri, options);
    }
    if (options.archive_keyring != null or std.mem.endsWith(u8, input_path, ".afe")) return error.InvalidEncryptedBackup;
    if (count != magic.len) return error.InvalidMagic;
    if (std.mem.startsWith(u8, &magic, "AFLITE") or lite_backend.native.isProtectedFile(&magic)) {
        if (options.source_sha256 != null) return error.InvalidArguments;
        return stageAfliteRestoreBackupWithOptions(allocator, input_path, table_name, resolved_backup_id, location_uri, options);
    }
    if (backup_codec.isAfbFormat(&magic))
        return stageAfbRestoreBackupWithOptions(allocator, input_path, table_name, backup_id, resolved_backup_id, location_uri, options);
    return error.InvalidMagic;
}

fn checkInputLimit(io: std.Io, source: std.Io.File, max_bytes: u64) !void {
    const stat = try source.stat(io);
    if (stat.kind != .file) return error.InvalidBackupRequest;
    if (stat.size > max_bytes) return error.BackupInputLimitExceeded;
}

fn openInputFile(io: std.Io, path: []const u8) !std.Io.File {
    return if (std.fs.path.isAbsolute(path))
        std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        std.Io.Dir.cwd().openFile(io, path, .{});
}

pub fn stageAfliteRestoreBackup(
    allocator: Allocator,
    path: []const u8,
    table_name: []const u8,
    backup_id: []const u8,
    location_uri: []const u8,
) !StagedRestore {
    return stageAfliteRestoreBackupWithOptions(allocator, path, table_name, backup_id, location_uri, .{});
}

pub fn stageAfliteRestoreBackupWithOptions(
    allocator: Allocator,
    path: []const u8,
    table_name: []const u8,
    backup_id: []const u8,
    location_uri: []const u8,
    options: PreparationOptions,
) !StagedRestore {
    // A live Lite source is selected by a storage snapshot. It cannot
    // authenticate an archive pin or replay a pinned archive receipt.
    if (options.source_sha256 != null or options.archive_keyring != null or options.replay_manifest)
        return error.InvalidArguments;
    try options.cancellation.check();
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var source = try openInputFile(io, path);
    defer source.close(io);
    try checkInputLimit(io, source, options.max_input_bytes);
    // A live writer's fold can reclaim overlay versions between this
    // read-only open and its first read; the read then reports
    // `error.ReadSnapshotReclaimed` rather than export a snapshot with
    // committed documents missing. Reopen at the current checkpoint and
    // export again.
    const max_attempts = 8;
    var attempt: usize = 1;
    while (true) : (attempt += 1) {
        try options.cancellation.check();
        var lite = try LiteDb.openWithOptions(allocator, path, .query_readonly, .{ .file_key_provider = options.file_key_provider });
        defer lite.close();
        try lite.backend.requireEmbeddedCatalogOwnership();

        const scratch_dir = options.staging_dir orelse if (options.file_key_provider != null) std.fs.path.dirname(path) orelse "." else null;
        var scratch = try backup_codec.ArchiveScratch.create(allocator, io, preparationDirectory(scratch_dir));
        defer scratch.deinit();
        const pinned = exportPromotion(allocator, &lite, &scratch, options.max_prepared_bytes, options.cancellation) catch |err| {
            if (err == error.ReadSnapshotReclaimed and attempt < max_attempts) continue;
            return err;
        };
        // Both the public definition and records come from this exact export.
        return stagePinnedPortable(allocator, io, pinned, null, table_name, backup_id, location_uri, .{
            .max_input_bytes = options.max_prepared_bytes,
            .max_prepared_bytes = options.max_prepared_bytes,
            .cancellation = options.cancellation,
        }, null);
    }
}

/// Publication only accepts authenticated generations. A path or a raw
/// descriptor cannot stand in for a validated, immutable portable image.
const PinnedPortable = union(enum) {
    encrypted: *@import("../encrypted_backup.zig").IndexedFile,
    scratch: struct { file: *backup_codec.ArchiveScratch, digest: [32]u8 },

    fn reader(self: PinnedPortable, io: std.Io) backup_codec.FileReader {
        return switch (self) {
            .encrypted => |source| backup_codec.FileReader.initEncrypted(source),
            .scratch => |source| backup_codec.FileReader.initScratch(io, source.file),
        };
    }

    fn digest(self: PinnedPortable) [32]u8 {
        return switch (self) {
            .encrypted => |source| source.sha256.?,
            .scratch => |source| source.digest,
        };
    }
};

fn exportPromotion(allocator: Allocator, lite: *LiteDb, scratch: *backup_codec.ArchiveScratch, limit: u64, cancellation: backups_api.CancellationToken) !PinnedPortable {
    try cancellation.check();
    var buffer: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var writer = scratch.writer(&buffer);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var hash_buffer: [8192]u8 = undefined;
    defer std.crypto.secureZero(u8, &hash_buffer);
    var hashing = writer.interface.hashed(&hash, &hash_buffer);
    var limited = LimitedWriter.init(&hashing.writer, backup_codec.ArchiveScratch.maxLogicalLength(limit));
    portable_backup.exportPortableToWriterWithOptions(allocator, lite.db.core.store, &limited.interface, .{
        .require_single_embedded_table = true,
        .cancellation = cancellation,
    }) catch |err| {
        if (limited.exceeded) return error.BackupExpansionLimitExceeded;
        return writer.failure orelse err;
    };
    try cancellation.check();
    hashing.writer.flush() catch |err| return writer.failure orelse err;
    try writer.end();
    return .{ .scratch = .{ .file = scratch, .digest = hash.finalResult() } };
}

fn preparationDirectory(directory: ?[]const u8) []const u8 {
    const env = @import("antfly_platform").env;
    return directory orelse env.getenv("TMPDIR") orelse env.getenv("TEMP") orelse "/tmp";
}

fn temporaryPortablePath(allocator: Allocator, io: std.Io) ![]u8 {
    return temporaryPreparationPath(allocator, io, "antfly-prepare-", ".afb");
}

fn temporaryPreparationPath(allocator: Allocator, io: std.Io, prefix: []const u8, suffix: []const u8) ![]u8 {
    return temporaryPreparationPathIn(allocator, io, prefix, suffix, null);
}

fn temporaryPreparationPathIn(allocator: Allocator, io: std.Io, prefix: []const u8, suffix: []const u8, scratch_dir: ?[]const u8) ![]u8 {
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const directory = preparationDirectory(scratch_dir);
    const name = try std.fmt.allocPrint(allocator, "{s}{s}{s}", .{ prefix, std.fmt.bytesToHex(nonce, .lower), suffix });
    defer allocator.free(name);
    return std.fs.path.join(allocator, &.{ directory, name });
}

/// No archive-sized buffer, and the cap is checked before forwarding bytes.
pub const LimitedWriter = struct {
    interface: std.Io.Writer,
    output: *std.Io.Writer,
    remaining: u64,
    exceeded: bool = false,

    pub fn init(output: *std.Io.Writer, limit: u64) LimitedWriter {
        return .{ .interface = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} }, .output = output, .remaining = limit };
    }

    fn drain(writer: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *LimitedWriter = @fieldParentPtr("interface", writer);
        var count: u64 = 0;
        for (data[0 .. data.len - 1]) |part| {
            count = std.math.add(u64, count, part.len) catch return self.limitExceeded();
        }
        const repeated = std.math.mul(u64, data[data.len - 1].len, splat) catch return self.limitExceeded();
        count = std.math.add(u64, count, repeated) catch return self.limitExceeded();
        if (count > self.remaining) return self.limitExceeded();
        const written = try self.output.writeSplat(data, splat);
        self.remaining -= written;
        return written;
    }

    fn limitExceeded(self: *LimitedWriter) std.Io.Writer.Error {
        self.exceeded = true;
        return error.WriteFailed;
    }
};

pub fn stageAfbRestoreBackup(
    allocator: Allocator,
    path: []const u8,
    table_name: []const u8,
    requested_backup_id: []const u8,
    portable_backup_id: []const u8,
    location_uri: []const u8,
) !StagedRestore {
    return stageAfbRestoreBackupWithOptions(allocator, path, table_name, requested_backup_id, portable_backup_id, location_uri, .{});
}

fn stageAfbRestoreBackupWithOptions(
    allocator: Allocator,
    path: []const u8,
    table_name: []const u8,
    requested_backup_id: []const u8,
    portable_backup_id: []const u8,
    location_uri: []const u8,
    options: PreparationOptions,
) !StagedRestore {
    try options.cancellation.check();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var source = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer source.close(io);
    // Pin the source before reading any admission metadata. Native extraction
    // rereads the manifest and must consume the inventory checked below.
    // Stays a kernel lock, not a region pin -- same reasoning as
    // `inspectInput`'s own identical lock above: `path` is a `.afb`
    // backup archive (not yet known whether native or portable), never a
    // live Lite database with a `shared_lock_region.zig` region of its
    // own, and what this excludes against (a backup writer mid-stream)
    // never opens one either.
    if (!try source.tryLock(io, .shared)) return error.WriterLocked;
    defer source.unlock(io);
    try checkInputLimit(io, source, options.max_input_bytes);
    const source_stat = try source.stat(io);
    const codec = @import("../encrypted_backup.zig");
    var encrypted: ?codec.IndexedFile = if (options.archive_keyring) |key_path|
        try @import("../../common/backup_files.zig").openIndexed(allocator, io, source, key_path, options.max_input_bytes, @min(options.max_input_bytes, options.max_prepared_bytes), .{ .restore_locked = .{
            .path = path,
            .expected = if (options.source_sha256) |pin| .{ .size_bytes = source_stat.size, .sha256 = pin } else null,
            .cancellation = options.cancellation,
        } })
    else
        null;
    defer if (encrypted) |*opened| opened.deinit();
    const archive = if (encrypted) |*opened| backup_codec.FileReader.initEncrypted(opened) else backup_codec.FileReader.init(io, source, source_stat.size);
    const admission: ArchiveAdmission = .{ .reader = archive, .stat = source_stat, .path = path, .options = options };
    try admission.check();
    var framing = archive;
    const header = try framing.readHeader();
    if (header.table_count != 1) return error.InvalidBackupRequest;
    if (header.format_version != backup_codec.legacy_format_version and
        header.format_version != backup_codec.format_version)
        return error.BackupArtifactFormatMismatch;
    if (header.format_version == backup_codec.legacy_format_version)
        return try stagePortableFile(allocator, io, &admission, table_name, portable_backup_id, location_uri);
    var root_manifest = try backup_bundle_io.readManifestFromReaderLimited(allocator, archive, backup_codec.max_block_payload_bytes);
    defer root_manifest.deinit();
    if (root_manifest.value.mode != .full) return error.BackupBaseRequired;
    try backup_bundle.validateReadablePayloadFeatures(root_manifest.value);
    try backup_bundle.validatePreparationSizeLimit(root_manifest.value, options.max_prepared_bytes);
    if (root_manifest.value.representation != .portable) {
        // Native and multi-shard bundles are read in place. Verify the
        // complete wire file before staging any individual object.
        if (encrypted == null) {
            if (options.source_sha256) |pin| {
                var hash = std.crypto.hash.sha2.Sha256.init(.{});
                try backups_api.hashFileContentsCancellable(io, source, source_stat, &hash, options.cancellation);
                if (!std.mem.eql(u8, &hash.finalResult(), &pin)) return error.BackupArtifactIntegrityMismatch;
            }
        }
        return try stageFileBundleRestore(
            allocator,
            io,
            &admission,
            table_name,
            requested_backup_id,
            location_uri,
            root_manifest.value,
        );
    }

    return try stagePortableFile(allocator, io, &admission, table_name, portable_backup_id, location_uri);
}

/// Keep the selected descriptor and path through the manifest commit, even
/// after the portable reader has switched to immutable authenticated scratch.
/// An AFE reader also rechecks its bound keyring generation.
const ArchiveAdmission = struct {
    reader: backup_codec.FileReader,
    stat: std.Io.File.Stat,
    path: []const u8,
    options: PreparationOptions,

    fn check(self: *const ArchiveAdmission) !void {
        try self.options.cancellation.check();
        try checkRestoreArchive(self.reader, self.stat);
        if (self.reader.encrypted == null)
            try @import("../../common/backup_generation.zig").verifySourcePath(self.reader.io, self.path, self.stat);
    }

    fn checkpoint(raw: *const anyopaque) !void {
        const self: *const ArchiveAdmission = @ptrCast(@alignCast(raw));
        try self.check();
    }

    fn publicationToken(self: *const ArchiveAdmission) backups_api.CancellationToken {
        return .{ .ptr = self, .check_fn = checkpoint };
    }
};

fn stagePortableFile(
    allocator: Allocator,
    io: std.Io,
    admission: *const ArchiveAdmission,
    table_name: []const u8,
    portable_backup_id: []const u8,
    location_uri: []const u8,
) !StagedRestore {
    try admission.check();
    const options = admission.options;
    const archive = admission.reader;
    const max_prepared_bytes = options.max_prepared_bytes;
    const source_sha256 = options.source_sha256;
    try backups_api.validateBackupId(portable_backup_id);
    const size = archive.size;
    if (size > max_prepared_bytes) return error.BackupExpansionLimitExceeded;
    var detached: ?backups_api.TableBackupManifest = if (archive.encrypted) |opened| block: {
        if (opened.manifest.bytes.len == 0) break :block null;
        break :block try backups_api.parsePortableCompanion(allocator, opened.manifest.bytes);
    } else try readPortableCompanion(allocator, admission.path, null);
    defer if (detached) |*manifest| manifest.deinit(allocator);
    const initial_stat = admission.stat;
    if (detached) |*manifest| {
        if (manifest.shards[0].artifact_size_bytes != size) return error.BackupArtifactIntegrityMismatch;
        if (hasActiveMigration(manifest)) {
            const digest = if (archive.encrypted) |src| std.fmt.bytesToHex(src.sha256.?, .lower) else value: {
                var hash = std.crypto.hash.sha2.Sha256.init(.{});
                try backups_api.hashFileContentsCancellable(io, archive.file, initial_stat, &hash, options.cancellation);
                break :value std.fmt.bytesToHex(hash.finalResult(), .lower);
            };
            try backups_api.verifyPortableCompanion(manifest, size, &digest);
            return error.UnsupportedBackupMigrationState;
        }
    }

    // AFE already pins authenticated frames. For clear input, preserve the
    // opened generation in encrypted scratch before validating and uploading.
    var pinned: ?backup_codec.ArchiveScratch = null;
    defer if (pinned) |*scratch| scratch.deinit();
    const generation: PinnedPortable = if (archive.encrypted) |encrypted| .{ .encrypted = encrypted } else blk: {
        if (size > backup_codec.ArchiveScratch.maxLogicalLength(max_prepared_bytes))
            return error.BackupExpansionLimitExceeded;
        pinned = try backup_codec.ArchiveScratch.create(allocator, io, preparationDirectory(options.staging_dir));
        break :blk try pinPortableInput(archive, initial_stat, &pinned.?, options.cancellation);
    };
    // The encrypted reader checked the outer ciphertext during its scan.
    // For AFB, compare the digest of the exact bytes in private scratch.
    if (archive.encrypted == null) {
        if (source_sha256) |pin| {
            if (!std.mem.eql(u8, &generation.digest(), &pin)) return error.BackupArtifactIntegrityMismatch;
        }
    }
    const companion = detached;
    detached = null;
    return stagePinnedPortable(allocator, io, generation, companion, table_name, portable_backup_id, location_uri, options, admission);
}

fn pinPortableInput(archive: backup_codec.FileReader, initial_stat: std.Io.File.Stat, scratch: *backup_codec.ArchiveScratch, cancellation: backups_api.CancellationToken) !PinnedPortable {
    var buffer: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var offset: u64 = 0;
    while (offset < archive.size) {
        try cancellation.check();
        const n: usize = @intCast(@min(archive.size - offset, buffer.len));
        if (try archive.readAt(buffer[0..n], offset) != n) return error.SourceFileChanged;
        hash.update(buffer[0..n]);
        try scratch.append(buffer[0..n]);
        offset += n;
    }
    try checkRestoreArchive(archive, initial_stat);
    return .{ .scratch = .{ .file = scratch, .digest = hash.finalResult() } };
}

fn stagePinnedPortable(
    allocator: Allocator,
    io: std.Io,
    generation: PinnedPortable,
    companion: ?backups_api.TableBackupManifest,
    table_name: []const u8,
    portable_backup_id: []const u8,
    location_uri: []const u8,
    options: PreparationOptions,
    admission: ?*const ArchiveAdmission,
) !StagedRestore {
    const max_input_bytes = options.max_input_bytes;
    const max_prepared_bytes = options.max_prepared_bytes;
    const archive = generation.reader(io);
    const digest = generation.digest();
    var detached = companion;
    defer if (detached) |*manifest| manifest.deinit(allocator);
    try options.cancellation.check();
    try backups_api.validateBackupId(portable_backup_id);
    const size = archive.size;
    const initial_stat = try archive.file.stat(io);
    const integrity: backups_api.ArtifactIntegrity = .{ .size_bytes = size, .sha256 = try allocator.dupe(u8, &std.fmt.bytesToHex(digest, .lower)) };
    var integrity_owned = true;
    defer if (integrity_owned) allocator.free(integrity.sha256);
    // Local publication is create-only. Remote uploads can replace an object,
    // so include its content digest to isolate concurrent restore attempts
    // before the create-only manifest determines the published generation.
    const snapshot_path = if (std.mem.startsWith(u8, location_uri, "file://"))
        try std.fmt.allocPrint(allocator, "{s}.afb", .{portable_backup_id})
    else
        try std.fmt.allocPrint(allocator, "{s}/{s}.afb", .{ portable_backup_id, integrity.sha256 });
    errdefer allocator.free(snapshot_path);
    if (detached) |*manifest| {
        try backups_api.verifyPortableCompanion(manifest, integrity.size_bytes, integrity.sha256);
        try rebasePortableCompanion(allocator, manifest, table_name, portable_backup_id, snapshot_path);
    }
    const inspection_options: portable_backup.FileInspectionOptions = .{
        .max_input_bytes = max_input_bytes,
        .max_logical_bytes = max_prepared_bytes,
        .cancellation = options.cancellation,
    };
    // Validate exactly the bytes that will be published. A companion only
    // supplies the public table definition and cannot relax archive limits.
    const manifest = if (detached) |original| blk: {
        var reader = archive;
        _ = try portable_backup.inspectPortableReader(allocator, &reader, inspection_options, {}, null);
        detached = null;
        break :blk original;
    } else blk: {
        const metadata = try portableFileMetadataAlloc(allocator, archive, inspection_options);
        errdefer allocator.free(metadata.schema_json);
        errdefer allocator.free(metadata.indexes_json);
        const synthesized = try manifestFromParts(allocator, table_name, portable_backup_id, snapshot_path, integrity, metadata.schema_json, metadata.indexes_json, "Restored from portable Antfly backup");
        integrity_owned = false;
        break :blk synthesized;
    };
    defer freeManifest(allocator, manifest);
    const owned_id = try allocator.dupe(u8, portable_backup_id);
    errdefer allocator.free(owned_id);
    const owned_location = try allocator.dupe(u8, location_uri);
    errdefer allocator.free(owned_location);
    const owned_table = try allocator.dupe(u8, table_name);
    errdefer allocator.free(owned_table);
    const publication = if (admission) |selected| selected.publicationToken() else options.cancellation;
    try publication.check();
    var location = try backups_api.openBackupLocation(allocator, location_uri);
    defer location.deinit(allocator);
    try publishDirectPortableShard(allocator, io, &location, snapshot_path, &archive, archive, initial_stat, &manifest.shards[0], options.cancellation);
    try checkRestoreArchive(archive, initial_stat);
    var pin: [32]u8 = undefined;
    try backups_api.writeTableManifest(allocator, io, &location, &manifest, publication, .{ .digest = &pin, .replay_local = options.replay_manifest and options.source_sha256 != null });
    return .{
        .table_manifest_sha256 = pin,
        .backup_id = owned_id,
        .location = owned_location,
        .snapshot_path = snapshot_path,
        .table_name = owned_table,
    };
}

fn checkRestoreArchive(archive: backup_codec.FileReader, initial_stat: std.Io.File.Stat) !void {
    if (archive.encrypted) |encrypted| return encrypted.checkUnchanged();
    if (!backups_api.localArtifactStatsEqual(try archive.file.stat(archive.io), initial_stat)) return error.SourceFileChanged;
}

const ArchiveUpload = struct {
    reader: *const backup_codec.FileReader,
    archive: backup_codec.FileReader,
    initial_stat: std.Io.File.Stat,
    cancellation: backups_api.CancellationToken,

    fn source(self: *ArchiveUpload) backups_api.UploadSource {
        return .{ .size = self.reader.size, .ptr = self, .read_at = read, .validate = validate };
    }

    fn read(ptr: *anyopaque, offset: u64, out: []u8) anyerror!usize {
        const self: *ArchiveUpload = @ptrCast(@alignCast(ptr));
        try self.cancellation.check();
        return self.reader.readAt(out, offset);
    }

    fn validate(ptr: *anyopaque) anyerror!void {
        const self: *ArchiveUpload = @ptrCast(@alignCast(ptr));
        try self.cancellation.check();
        try checkRestoreArchive(self.archive, self.initial_stat);
    }
};

fn publishDirectPortableShard(a: Allocator, io: std.Io, location: *backups_api.BackupLocation, snapshot_path: []const u8, src: *const backup_codec.FileReader, archive: backup_codec.FileReader, initial_stat: std.Io.File.Stat, shard: *const backups_api.ShardSnapshot, cancellation: backups_api.CancellationToken) !void {
    try cancellation.check();
    if (src.size != shard.artifact_size_bytes) return error.BackupArtifactIntegrityMismatch;
    var adapter: ArchiveUpload = .{ .reader = src, .archive = archive, .initial_stat = initial_stat, .cancellation = cancellation };
    try checkRestoreArchive(archive, initial_stat);
    switch (location.*) {
        .file => |root| {
            const dest = try std.fs.path.join(a, &.{ root, snapshot_path });
            defer a.free(dest);
            var output: @import("../../common/backup_files.zig").ArchiveOutput = undefined;
            const writer = try output.begin(a, io, dest, .plaintext, &.{}, .{
                .cancellation = cancellation,
                .digest = .{ .verify = .{
                    .bytes = shard.artifact_size_bytes,
                    .sha256 = if (archive.encrypted == null) shard.artifact_sha256 else null,
                } },
            });
            defer output.deinit();
            var buffer: [64 * 1024]u8 = undefined;
            defer std.crypto.secureZero(u8, &buffer);
            var offset: u64 = 0;
            while (offset < src.size) {
                try cancellation.check();
                const n = try src.readAt(&buffer, offset);
                if (n == 0) return error.SourceFileChanged;
                try writer.writeAll(buffer[0..n]);
                offset += n;
            }
            try checkRestoreArchive(archive, initial_stat);
            _ = output.commit() catch |err| switch (err) {
                error.PathAlreadyExists => return backups_api.verifyShardArtifactIntegrityWithCancellation(a, io, .portable, dest, shard, cancellation),
                else => return err,
            };
        },
        .remote => |*store| try store.uploadSource(a, snapshot_path, adapter.source(), "application/vnd.antfly.backup", cancellation),
    }
}

fn nativeBundleTree(a: Allocator, index: *const backup_bundle_io.FileBundleIndex, shard: backups_api.ShardSnapshot) ![]const backup_bundle.ObjectDescriptor {
    const prefix = try std.fmt.allocPrint(a, "{s}/", .{shard.snapshot_path});
    defer a.free(prefix);
    const objects = index.manifest.value.objects;
    const start = backup_bundle.objectLowerBound(objects, prefix);
    var low = start;
    while (low < objects.len and std.mem.startsWith(u8, objects[low].logical_path, prefix)) : (low += 1) {}
    if (low == start) return error.BackupArtifactMissing;
    return objects[start..low];
}

fn verifyIndexedNativeShard(a: Allocator, index: *const backup_bundle_io.FileBundleIndex, shard: backups_api.ShardSnapshot) !void {
    try index.cancellation.check();
    const objects = try nativeBundleTree(a, index, shard);
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-native-backup-tree-v1");
    backups_api.hashArtifactU64(&hasher, objects.len);
    var total: u64 = 0;
    var buffer: [64 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    for (objects) |object| {
        try index.cancellation.check();
        const relative = object.logical_path[shard.snapshot_path.len + 1 ..];
        try backups_api.validateArtifactRelativePath(relative);
        total = std.math.add(u64, total, object.size_bytes) catch return error.BackupArtifactTooLarge;
        backups_api.hashArtifactBytes(&hasher, relative);
        backups_api.hashArtifactU64(&hasher, object.size_bytes);
        var blob = try index.openBlob(object.sha256, object.size_bytes);
        defer blob.deinit();
        var reader = blob.reader();
        var offset: u64 = 0;
        while (offset < object.size_bytes) {
            try index.cancellation.check();
            const count: usize = @intCast(@min(buffer.len, object.size_bytes - offset));
            if (try reader.readAt(buffer[0..count], offset) != count) return error.SourceFileChanged;
            hasher.update(buffer[0..count]);
            offset += count;
        }
    }
    backups_api.hashArtifactU64(&hasher, total);
    if (total != shard.artifact_size_bytes or
        !std.mem.eql(u8, &std.fmt.bytesToHex(hasher.finalResult(), .lower), shard.artifact_sha256))
        return error.BackupArtifactIntegrityMismatch;
}

fn publishIndexedNativeShard(a: Allocator, io: std.Io, location: *backups_api.BackupLocation, index: *const backup_bundle_io.FileBundleIndex, initial_stat: std.Io.File.Stat, backup_id: []const u8, shard: *const backups_api.ShardSnapshot) ![]u8 {
    try index.cancellation.check();
    const objects = try nativeBundleTree(a, index, shard.*);
    switch (location.*) {
        .file => |root| {
            const relative = try backups_api.shardSnapshotRelPath(a, backup_id, shard.group_id);
            errdefer a.free(relative);
            const destination = try std.fs.path.join(a, &.{ root, relative });
            defer a.free(destination);
            const parent = std.fs.path.dirname(destination) orelse ".";
            try backups_api.ensureDirPathWithIo(io, parent);
            const stage = try temporaryPreparationPathIn(a, io, ".antfly-native-", "", parent);
            defer a.free(stage);
            try std.Io.Dir.cwd().createDir(io, stage, .fromMode(0o700));
            defer std.Io.Dir.cwd().deleteTree(io, stage) catch {};
            var buffer: [64 * 1024]u8 = undefined;
            defer std.crypto.secureZero(u8, &buffer);
            for (objects) |object| {
                try index.cancellation.check();
                const path = try std.fs.path.join(a, &.{ stage, object.logical_path[shard.snapshot_path.len + 1 ..] });
                defer a.free(path);
                try backups_api.ensureDirPathWithIo(io, std.fs.path.dirname(path).?);
                const file = try fs_paths.createFilePortable(io, path, .{ .exclusive = true, .permissions = .fromMode(0o600) });
                defer file.close(io);
                var blob = try index.openBlob(object.sha256, object.size_bytes);
                defer blob.deinit();
                var reader = blob.reader();
                var offset: u64 = 0;
                while (offset < object.size_bytes) {
                    try index.cancellation.check();
                    const count: usize = @intCast(@min(buffer.len, object.size_bytes - offset));
                    if (try reader.readAt(buffer[0..count], offset) != count) return error.SourceFileChanged;
                    try file.writePositionalAll(io, buffer[0..count], offset);
                    offset += count;
                }
                try file.sync(io);
            }
            try checkRestoreArchive(index.source, initial_stat);
            try publishLocalNativeShard(a, io, stage, destination, shard, index.cancellation);
            return relative;
        },
        .remote => |*store| {
            const relative = try std.fmt.allocPrint(a, "{s}/groups/{d}-{s}", .{ backup_id, shard.group_id, shard.artifact_sha256 });
            errdefer a.free(relative);
            for (objects) |object| {
                try index.cancellation.check();
                const path = try backups_api.joinPathAlloc(a, relative, object.logical_path[shard.snapshot_path.len + 1 ..]);
                defer a.free(path);
                var blob = try index.openBlob(object.sha256, object.size_bytes);
                defer blob.deinit();
                const reader = blob.reader();
                var adapter: ArchiveUpload = .{ .reader = &reader, .archive = index.source, .initial_stat = initial_stat, .cancellation = index.cancellation };
                try store.uploadSource(a, path, adapter.source(), "application/octet-stream", index.cancellation);
            }
            return relative;
        },
    }
}

// The source is a fully verified, private extraction. Keep a concurrent or
// previously published generation intact, including on a conflicting retry.
fn publishLocalNativeShard(a: Allocator, io: std.Io, source: []const u8, dest: []const u8, shard: *const backups_api.ShardSnapshot, cancellation: backups_api.CancellationToken) !void {
    try cancellation.check();
    const parent = std.fs.path.dirname(dest) orelse ".";
    try backups_api.ensureDirPathWithIo(io, parent);
    // Extraction synced every output file before closing it. Flush the
    // directory entries that linked those files into the final tree.
    try @import("../db/generation_lifecycle.zig").syncTreePortableWithCancellation(a, io, source, .directories, cancellation);
    renameNativeShard(a, io, source, dest, shard, cancellation) catch |err| switch (err) {
        error.CrossDevice => {
            // Explicit scratch may be on a different volume. Only the final
            // rename from this private sibling can make the copy visible.
            const copy = try temporaryPreparationPathIn(a, io, ".antfly-native-", "", parent);
            defer a.free(copy);
            try std.Io.Dir.cwd().createDir(io, copy, .fromMode(0o700));
            defer std.Io.Dir.cwd().deleteTree(io, copy) catch {};
            var actual = try backups_api.copyNativeDirectoryWithIntegrityUsingIo(a, io, source, copy, cancellation);
            defer actual.deinit(a);
            if (actual.size_bytes != shard.artifact_size_bytes or !std.mem.eql(u8, actual.sha256, shard.artifact_sha256)) return error.BackupArtifactIntegrityMismatch;
            try renameNativeShard(a, io, copy, dest, shard, cancellation);
        },
        else => return err,
    };
    try backups_api.syncPathAncestorsWithIo(io, parent);
}

fn renameNativeShard(a: Allocator, io: std.Io, source: []const u8, dest: []const u8, shard: *const backups_api.ShardSnapshot, cancellation: backups_api.CancellationToken) !void {
    try cancellation.check();
    std.Io.Dir.cwd().renamePreserve(source, .cwd(), dest, io) catch |err| switch (err) {
        error.PathAlreadyExists, error.DirNotEmpty => try backups_api.verifyShardArtifactIntegrityWithCancellation(a, io, .native, dest, shard, cancellation),
        error.AccessDenied => {
            if (builtin.os.tag != .windows or !fileExists(io, dest)) return err;
            try backups_api.verifyShardArtifactIntegrityWithCancellation(a, io, .native, dest, shard, cancellation);
        },
        else => return err,
    };
}

/// Read a companion once. The caller must verify its declared artifact
/// identity against the exact bytes inspected or staged.
fn readPortableCompanion(
    allocator: Allocator,
    path: []const u8,
    companion_digest: ?*?preflight.Digest,
) !?backups_api.TableBackupManifest {
    const manifest_path = try std.fmt.allocPrint(allocator, "{s}.manifest.json", .{path});
    defer allocator.free(manifest_path);
    const bytes = readFileAlloc(allocator, manifest_path, backups_api.max_backup_manifest_bytes) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer allocator.free(bytes);
    const manifest = try backups_api.parsePortableCompanion(allocator, bytes);
    if (companion_digest) |output| output.* = preflight.hash(bytes);
    return manifest;
}

/// Check the operator pin and any AFB migration companion in one bounded
/// pass over the same descriptor that populates the unpublished database.
/// The encrypted reader checks AFE pins during frame authentication.
pub fn validateLiteRestoreArchive(
    alloc: Allocator,
    io: std.Io,
    companion_source: []const u8,
    source: std.Io.File,
    stat: std.Io.File.Stat,
    expected: ?[32]u8,
    cancellation: backups_api.CancellationToken,
) !void {
    try cancellation.check();
    var companion = try readPortableCompanion(alloc, companion_source, null);
    defer if (companion) |*manifest| manifest.deinit(alloc);
    if (companion == null and expected == null) return;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    try backups_api.hashFileContentsCancellable(io, source, stat, &hash, cancellation);
    const digest = hash.finalResult();
    if (expected) |pin| if (!std.mem.eql(u8, &pin, &digest)) return error.SourceFileChanged;
    if (companion) |*manifest| {
        try backups_api.verifyPortableCompanion(manifest, stat.size, &std.fmt.bytesToHex(digest, .lower));
        if (hasActiveMigration(manifest)) return error.UnsupportedBackupMigrationState;
    }
}

fn hasActiveMigration(manifest: *const backups_api.TableBackupManifest) bool {
    return manifest.read_schema_json.len != 0;
}

fn rebasePortableCompanion(
    allocator: Allocator,
    manifest: *backups_api.TableBackupManifest,
    table_name: []const u8,
    backup_id: []const u8,
    snapshot_path: []const u8,
) !void {
    const shard = &@constCast(manifest.shards)[0];
    const owned_table = try allocator.dupe(u8, table_name);
    errdefer allocator.free(owned_table);
    const owned_id = try allocator.dupe(u8, backup_id);
    errdefer allocator.free(owned_id);
    const owned_path = try allocator.dupe(u8, snapshot_path);
    allocator.free(manifest.table_name);
    allocator.free(manifest.backup_id);
    allocator.free(shard.snapshot_path);
    manifest.table_name = owned_table;
    manifest.backup_id = owned_id;
    shard.snapshot_path = owned_path;
}

fn readIndexedTableManifest(a: Allocator, index: *const backup_bundle_io.FileBundleIndex) !backups_api.TableBackupManifest {
    const root = index.manifest.value;
    const path = try std.fmt.allocPrint(a, "{s}-metadata.json", .{root.backup_id});
    defer a.free(path);
    for (root.objects) |object| {
        if (!std.mem.eql(u8, object.logical_path, path)) continue;
        if (object.size_bytes > backups_api.max_backup_manifest_bytes) return error.BackupManifestTooLarge;
        var blob = try index.openBlob(object.sha256, object.size_bytes);
        defer blob.deinit();
        const bytes = try a.alloc(u8, @intCast(object.size_bytes));
        defer a.free(bytes);
        const reader = blob.reader();
        if (try reader.readAt(bytes, 0) != bytes.len) return error.IncompleteBackupInventory;
        if (index.source.encrypted == null and !std.mem.eql(u8, &preflight.hash(bytes), object.sha256)) return error.BackupArtifactIntegrityMismatch;
        return backups_api.parseTableBackupManifest(a, bytes, root.backup_id);
    }
    return error.BackupArtifactMissing;
}

// The outer inventory is immutable and sorted by path. Bind every declared
// shard to its object before inspection or destination writes.
fn validateBundledTable(alloc: std.mem.Allocator, root: backup_bundle.Manifest, table: *const backups_api.TableBackupManifest) !void {
    if (!std.mem.eql(u8, table.table_name, root.table_name)) return error.BackupArtifactFormatMismatch;
    if (root.representation == .native) {
        if (table.format != .native) return error.BackupArtifactFormatMismatch;
        if (table.content_policy == .schema_only) {
            const expected = try std.fmt.allocPrint(alloc, "{s}-metadata.json", .{root.backup_id});
            defer alloc.free(expected);
            if (root.objects.len != 1 or !std.mem.eql(u8, root.objects[0].logical_path, expected)) return error.InvalidBackupManifest;
        } else if (table.shards.len > 1) {
            // Publishing one physical shard must never move another shard's files.
            var paths: std.StringHashMapUnmanaged(void) = .empty;
            defer paths.deinit(alloc);
            for (table.shards) |shard| {
                if ((try paths.getOrPut(alloc, shard.snapshot_path)).found_existing) return error.InvalidBackupManifest;
            }
            for (table.shards) |shard| {
                var ancestor = std.fs.path.dirnamePosix(shard.snapshot_path);
                while (ancestor) |path| : (ancestor = std.fs.path.dirnamePosix(path)) {
                    if (paths.contains(path)) return error.InvalidBackupManifest;
                }
            }
        }
        return;
    }
    if (root.representation != .portable_shards or table.format != .portable or
        table.shards.len < 2 or root.objects.len != table.shards.len + 1)
        return error.BackupArtifactFormatMismatch;
    const metadata_path = try std.fmt.allocPrint(alloc, "{s}-metadata.json", .{root.backup_id});
    defer alloc.free(metadata_path);
    for (table.shards) |shard| {
        var low: usize = 0;
        var high = root.objects.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            if (std.mem.lessThan(u8, root.objects[mid].logical_path, shard.snapshot_path)) low = mid + 1 else high = mid;
        }
        if (low == root.objects.len) return error.BackupArtifactMissing;
        const obj = root.objects[low];
        if (!std.mem.eql(u8, obj.logical_path, shard.snapshot_path) or !std.mem.eql(u8, obj.role, "portable_shard") or
            obj.size_bytes != shard.artifact_size_bytes or !std.mem.eql(u8, obj.sha256, shard.artifact_sha256))
            return error.BackupArtifactIntegrityMismatch;
    }
    for (root.objects) |obj| if (std.mem.eql(u8, obj.logical_path, metadata_path) and std.mem.eql(u8, obj.role, "table_manifest")) return;
    return error.BackupArtifactMissing;
}

fn stageFileBundleRestore(
    allocator: Allocator,
    io: std.Io,
    admission: *const ArchiveAdmission,
    target_table_name: []const u8,
    requested_backup_id: []const u8,
    location_uri: []const u8,
    root_manifest: backup_bundle.Manifest,
) !StagedRestore {
    const archive = admission.reader;
    const initial_stat = admission.stat;
    const options = admission.options;
    const max_prepared_bytes = options.max_prepared_bytes;
    if (root_manifest.mode != .full or root_manifest.backup_id.len == 0 or root_manifest.table_name.len == 0)
        return error.BackupArtifactFormatMismatch;
    if (requested_backup_id.len > 0 and !std.mem.eql(u8, requested_backup_id, root_manifest.backup_id))
        return error.BackupIdentityMismatch;

    // The caller holds the shared lock and supplies the stat from before its
    // header/manifest reads. Also reject writers that ignore advisory locks.
    try admission.check();
    if (root_manifest.representation == .native) {
        const metadata_path = try std.fmt.allocPrint(allocator, "{s}-metadata.json", .{root_manifest.backup_id});
        defer allocator.free(metadata_path);
        const bytes = try backup_bundle_io.readNativeObjectFromReader(allocator, archive, root_manifest, metadata_path, backups_api.max_backup_manifest_bytes);
        defer allocator.free(bytes);
        var embedded = try backups_api.parseTableBackupManifest(allocator, bytes, root_manifest.backup_id);
        defer embedded.deinit(allocator);
        try validateBundledTable(allocator, root_manifest, &embedded);
        try admission.check();
        if (hasActiveMigration(&embedded)) return error.UnsupportedBackupMigrationState;
    }
    const max_block = std.math.cast(usize, max_prepared_bytes) orelse std.math.maxInt(usize);
    var mounted = try backup_bundle_io.FileBundleIndex.init(allocator, archive, max_block, options.cancellation);
    defer mounted.deinit();
    const index = &mounted;
    var source_manifest = try readIndexedTableManifest(allocator, index);
    defer source_manifest.deinit(allocator);
    try validateBundledTable(allocator, root_manifest, &source_manifest);

    try admission.check();
    if (hasActiveMigration(&source_manifest)) return error.UnsupportedBackupMigrationState;
    if (source_manifest.format == .portable) {
        var remaining = max_prepared_bytes;
        for (source_manifest.shards) |shard| {
            try options.cancellation.check();
            const limits: portable_backup.FileInspectionOptions = .{ .max_input_bytes = shard.artifact_size_bytes, .max_logical_bytes = remaining, .cancellation = options.cancellation };
            var blob = try index.openBlob(shard.artifact_sha256, shard.artifact_size_bytes);
            defer blob.deinit();
            var view = blob.reader();
            remaining -= (try portable_backup.inspectPortableReader(allocator, &view, limits, {}, null)).logical_bytes;
        }
    } else if (source_manifest.content_policy == .complete) {
        // Verify every tree before publishing the first shard.
        for (source_manifest.shards) |shard| try verifyIndexedNativeShard(allocator, index, shard);
    }
    try admission.check();
    var location = try backups_api.openBackupLocation(allocator, location_uri);
    defer location.deinit(allocator);
    // Server manifests name immutable artifact generations independently of
    // their public backup ID. The index validates every archive path. Validate
    // manifest references too, then rebase copies into this staging repository.
    var target_manifest = try backups_api.deriveRestoreManifestForTargetTable(
        allocator,
        source_manifest,
        target_table_name,
    );
    defer target_manifest.deinit(allocator);
    for (@constCast(target_manifest.shards)) |*shard| {
        try options.cancellation.check();
        if (target_manifest.content_policy == .schema_only) continue;
        const staged_path = path: {
            if (target_manifest.format == .native) {
                break :path try publishIndexedNativeShard(allocator, io, &location, index, initial_stat, target_manifest.backup_id, shard);
            }
            const relative = try std.fmt.allocPrint(allocator, "{s}/groups/{d}-{s}.afb", .{ target_manifest.backup_id, shard.group_id, shard.artifact_sha256 });
            errdefer allocator.free(relative);
            var blob = try index.openBlob(shard.artifact_sha256, shard.artifact_size_bytes);
            defer blob.deinit();
            var view = blob.reader();
            try publishDirectPortableShard(allocator, io, &location, relative, &view, archive, initial_stat, shard, options.cancellation);
            break :path relative;
        };
        allocator.free(@constCast(shard.snapshot_path));
        shard.snapshot_path = staged_path;
    }
    const owned_id = try allocator.dupe(u8, target_manifest.backup_id);
    errdefer allocator.free(owned_id);
    const owned_location = try allocator.dupe(u8, location_uri);
    errdefer allocator.free(owned_location);
    const owned_path = try allocator.dupe(u8, target_manifest.shards[0].snapshot_path);
    errdefer allocator.free(owned_path);
    const owned_table = try allocator.dupe(u8, target_table_name);
    errdefer allocator.free(owned_table);
    var pin: [32]u8 = undefined;
    try backups_api.writeTableManifest(allocator, io, &location, &target_manifest, admission.publicationToken(), .{ .digest = &pin, .replay_local = options.replay_manifest and options.source_sha256 != null });
    return .{ .table_manifest_sha256 = pin, .backup_id = owned_id, .location = owned_location, .snapshot_path = owned_path, .table_name = owned_table };
}

fn portableFileMetadataAlloc(allocator: Allocator, reader: backup_codec.FileReader, options: portable_backup.FileInspectionOptions) !PortableManifestMetadata {
    // A schema-less embedded owner is served with the public default contract.
    // Publish that exact contract so metadata readiness compares the same
    // definition that table creation installs.
    var schema_json = try allocator.dupe(u8, tables_api.default_schema_json);
    errdefer allocator.free(schema_json);
    var raw_indexes_json: ?[]u8 = null;
    defer if (raw_indexes_json) |value| allocator.free(value);
    var raw_enrichments_json: ?[]u8 = null;
    defer if (raw_enrichments_json) |value| allocator.free(value);

    const Visitor = struct {
        allocator: Allocator,
        schema_json: *[]u8,
        raw_indexes_json: *?[]u8,
        raw_enrichments_json: *?[]u8,
        has_runtime_schema: bool = false,
        has_public_schema: bool = false,

        fn visit(self: *@This(), block_type: backup_codec.BlockType, payload: []const u8) !void {
            if (block_type != .metadata_batch) return;
            const entries = try backup_codec.decodeKeyValueBatch(self.allocator, payload);
            defer freeKeyValueEntries(self.allocator, entries);
            for (entries) |entry| {
                if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:schema")) {
                    self.has_runtime_schema = true;
                } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:schema_json")) {
                    self.has_public_schema = true;
                    const replacement = try self.allocator.dupe(u8, entry.value);
                    self.allocator.free(self.schema_json.*);
                    self.schema_json.* = replacement;
                } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:indexes")) {
                    const replacement = try self.allocator.dupe(u8, entry.value);
                    if (self.raw_indexes_json.*) |value| self.allocator.free(value);
                    self.raw_indexes_json.* = replacement;
                } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:enrichments")) {
                    const replacement = try self.allocator.dupe(u8, entry.value);
                    if (self.raw_enrichments_json.*) |value| self.allocator.free(value);
                    self.raw_enrichments_json.* = replacement;
                }
            }
        }
    };
    var visitor: Visitor = .{
        .allocator = allocator,
        .schema_json = &schema_json,
        .raw_indexes_json = &raw_indexes_json,
        .raw_enrichments_json = &raw_enrichments_json,
    };
    var view = reader;
    _ = try portable_backup.inspectPortableReader(allocator, &view, options, &visitor, Visitor.visit);

    // A binary-only schema has no lossless public inverse. Do not replace it
    // with the schema-less default while publishing a server table definition.
    if (visitor.has_runtime_schema and !visitor.has_public_schema) return error.UnsupportedEmbeddedLiteSchema;

    const stored_indexes = try tableIndexesJsonFromPortableMetadata(allocator, raw_indexes_json, raw_enrichments_json);
    defer allocator.free(stored_indexes);
    const indexes_json = try @import("portable_metadata.zig").publicTableIndexesJsonAlloc(allocator, stored_indexes, .table_restore);
    errdefer allocator.free(indexes_json);

    return .{
        .schema_json = schema_json,
        .indexes_json = indexes_json,
    };
}

fn freeKeyValueEntries(allocator: Allocator, entries: []backup_codec.KeyValueEntry) void {
    for (entries) |entry| {
        allocator.free(entry.key);
        allocator.free(entry.value);
    }
    allocator.free(entries);
}

// Adoption must publish the embedded definitions before reconciliation opens
// the table. Defaults here would replace its schema and drop its producers.
pub fn embeddedTableDefinition(
    alloc: std.mem.Allocator,
    store: *@import("../backend_erased.zig").Store,
) !tables_api.CreateTableRequest {
    var txn = try store.beginRead();
    defer txn.abort();
    const embedded_tables = txn.get(embedded_catalog.key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (embedded_tables) |raw| {
        var catalog = try record_reader.parseFromSlice(embedded_catalog.Catalog, alloc, raw, .{ .ignore_unknown_fields = true });
        defer catalog.deinit();
        if (catalog.value.tables.len != 0) {
            std.log.err("embedded Lite adoption supports only the default root table; transfer additional embedded tables through a supported explicit restore", .{});
            return error.UnsupportedEmbeddedLiteTables;
        }
    }
    const raw_resolvers = txn.get("\x00\x00__metadata__:resolvers") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (raw_resolvers) |raw| {
        const resolver_catalog = @import("../db/catalog/resolver_catalog.zig");
        const resolvers = try resolver_catalog.deserializeCatalog(alloc, raw);
        defer {
            for (resolvers) |*resolver| resolver.deinit(alloc);
            alloc.free(resolvers);
        }
        if (resolvers.len != 0) {
            std.log.err("embedded Lite adoption cannot translate resolver catalogs; prepare a supported public catalog before transfer", .{});
            return error.UnsupportedEmbeddedLiteResolvers;
        }
    }
    var definition: tables_api.CreateTableRequest = .{};
    errdefer definition.deinit(alloc);
    const schema = txn.get("\x00\x00__metadata__:schema_json") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const runtime_schema = @import("../schema.zig");
    const encoded = txn.get(runtime_schema.schema_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    // A missing public contract is not an absent schema. Native setSchema()
    // deliberately stores only the lowered runtime representation; there is no
    // lossless inverse for its validation and indexing semantics. Refuse the
    // transfer while the embedded owner can still publish an explicit contract.
    if (encoded != null and schema == null) {
        std.log.err("embedded Lite adoption cannot transfer a binary-only schema; publish the intended public schema with setSchemaJson (or lite schema set) at a newer version before serving the file", .{});
        return error.UnsupportedEmbeddedLiteSchema;
    }
    if (schema) |value| {
        const bytes = encoded orelse return error.InvalidEmbeddedLiteSchema;
        const stored = try runtime_schema.deserializeSchema(alloc, bytes);
        defer runtime_schema.freeSchema(alloc, stored);
        var public = try tables_api.parseValidatedTableSchema(alloc, value);
        defer public.deinit(alloc);
        const derived = try tables_api.deriveRuntimeTableSchema(alloc, public);
        defer runtime_schema.freeSchema(alloc, derived);
        if (!try runtime_schema.schemasEqualForPublicBinding(alloc, stored, derived)) return error.InvalidEmbeddedLiteSchema;
        definition.schema_json = try alloc.dupe(u8, value);
    }
    const indexes = txn.get("\x00\x00__metadata__:indexes") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const enrichments = txn.get("\x00\x00__metadata__:enrichments") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (indexes != null or enrichments != null) {
        const stored = try tableIndexesJsonFromPortableMetadata(alloc, indexes, enrichments);
        defer alloc.free(stored);
        definition.indexes_json = try @import("portable_metadata.zig").publicTableIndexesJsonAlloc(alloc, stored, .embedded_adoption);
    }
    return definition;
}

pub const tableIndexesJsonFromPortableMetadata = @import("portable_metadata.zig").tableIndexesJsonFromPortableMetadata;

fn manifestFromParts(
    allocator: Allocator,
    table_name: []const u8,
    backup_id: []const u8,
    snapshot_path: []const u8,
    integrity: backups_api.ArtifactIntegrity,
    schema_json: []const u8,
    indexes_json: []const u8,
    description: []const u8,
) !backups_api.TableBackupManifest {
    const owned_backup_id = try allocator.dupe(u8, backup_id);
    errdefer allocator.free(owned_backup_id);
    const owned_table_name = try allocator.dupe(u8, table_name);
    errdefer allocator.free(owned_table_name);
    const owned_description = try allocator.dupe(u8, description);
    errdefer allocator.free(owned_description);
    const read_schema_json = try allocator.dupe(u8, "");
    errdefer allocator.free(read_schema_json);
    const replication_sources_json = try allocator.dupe(u8, "[]");
    errdefer allocator.free(replication_sources_json);
    const owned_snapshot_path = try allocator.dupe(u8, snapshot_path);
    errdefer allocator.free(owned_snapshot_path);
    const start_key = try allocator.dupe(u8, "");
    errdefer allocator.free(start_key);
    const shard = try allocator.alloc(backups_api.ShardSnapshot, 1);
    shard[0] = .{
        .group_id = group_ids.dataGroupIdFromHash(1),
        .start_key = start_key,
        .end_key = null,
        .snapshot_path = owned_snapshot_path,
        .artifact_size_bytes = integrity.size_bytes,
        .artifact_sha256 = integrity.sha256,
    };
    return .{
        .format = .portable,
        .backup_id = owned_backup_id,
        .table_name = owned_table_name,
        .description = owned_description,
        .schema_json = schema_json,
        .read_schema_json = read_schema_json,
        .indexes_json = indexes_json,
        .replication_sources_json = replication_sources_json,
        .shards = shard,
    };
}

fn freeManifest(allocator: Allocator, manifest: backups_api.TableBackupManifest) void {
    var owned = manifest;
    owned.deinit(allocator);
}

fn readFileAlloc(allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    if (!std.fs.path.isAbsolute(path)) {
        return try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(max_bytes));
    }
    var file = try std.Io.Dir.openFileAbsolute(io, path, .{});
    defer file.close(io);
    const size = (try file.stat(io)).size;
    if (size > max_bytes or size > std.math.maxInt(usize)) return error.FileTooBig;
    var buf: [8192]u8 = undefined;
    var reader = file.reader(io, &buf);
    return try reader.interface.readAlloc(allocator, @intCast(size));
}

fn searchJson(allocator: Allocator, db: *db_mod.DB, body: []const u8) ![]u8 {
    try query_api.validateStoragePublicQueryRequest(allocator, body);
    var owned = try query_api.parsePublicQueryRequest(
        allocator,
        null,
        "docs",
        body,
    );
    defer owned.deinit(allocator);

    var result = try db.search(allocator, owned.req);
    defer result.deinit();

    var response = try query_api.encodeQueryResponses(
        allocator,
        "docs",
        owned.req,
        .{},
        result,
    );
    defer response.deinit(allocator);
    return try allocator.dupe(u8, response.json);
}

fn fileExists(io: std.Io, path: []const u8) bool {
    if (std.fs.path.isAbsolute(path)) {
        std.Io.Dir.accessAbsolute(io, path, .{}) catch return false;
    } else {
        std.Io.Dir.cwd().access(io, path, .{}) catch return false;
    }
    return true;
}

const deleteFileIfExists = @import("portable_restore.zig").deleteFileIfExists;

const scavengePortableRestoreGenerations = @import("portable_restore.zig").scavengePortableRestoreGenerations;

fn freeBackupShards(allocator: Allocator, shards: []const backups_api.ShardSnapshot) void {
    for (shards) |shard| shard.deinit(allocator);
    allocator.free(@constCast(shards));
}

/// Finds an index by name in a `listIndexes` result, order-independent. Every
/// fresh Lite database now also carries the default full-text index (see
/// `full_text_index_defaults.zig`), so tests assert specific names are
/// present instead of relying on a fixed slice order.
fn indexNamed(indexes: []const db_types.IndexConfig, name: []const u8) ?db_types.IndexConfig {
    for (indexes) |index| {
        if (std.mem.eql(u8, index.name, name)) return index;
    }
    return null;
}

test "lite restore staging writer close syncs unsynced batch before readonly reopen" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/restore-staging-close-sync.aflite", .{tmp.sub_path});
    defer allocator.free(path);

    {
        var lite = try LiteDb.create(allocator, path, true);
        defer lite.close();

        try lite.db.batch(.{
            .writes = &.{.{
                .key = "doc:restore-staging-close-sync",
                .value = "{\"title\":\"restore staging close persists\"}",
            }},
            .sync_level = .propose,
        });
    }

    {
        var reopened = try LiteDb.open(allocator, path, .query_readonly);
        defer reopened.close();

        var result = (try reopened.db.lookup(allocator, "doc:restore-staging-close-sync", .{})) orelse return error.MissingRestoredLiteDocument;
        defer result.deinit(allocator);
        try std.testing.expect(std.mem.indexOf(u8, result.json, "\"restore staging close persists\"") != null);
    }
}

test "lite portable generation scavenging reaps stale data and lease-only crashes" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer allocator.free(parent);
    const target = try std.fmt.allocPrint(allocator, "{s}/target.aflite", .{parent});
    defer allocator.free(target);
    const stale_data = try std.fmt.allocPrint(allocator, "{s}.portable-restore-stale.aflite", .{target});
    defer allocator.free(stale_data);
    const stale_lock = try std.fmt.allocPrint(allocator, "{s}.lock", .{stale_data});
    defer allocator.free(stale_lock);
    const lease_only_data = try std.fmt.allocPrint(allocator, "{s}.portable-restore-lease-only.aflite", .{target});
    defer allocator.free(lease_only_data);
    const lease_only_lock = try std.fmt.allocPrint(allocator, "{s}.lock", .{lease_only_data});
    defer allocator.free(lease_only_lock);
    const active_data = try std.fmt.allocPrint(allocator, "{s}.portable-restore-active.aflite", .{target});
    defer allocator.free(active_data);
    const active_lock = try std.fmt.allocPrint(allocator, "{s}.lock", .{active_data});
    defer allocator.free(active_lock);

    const abandoned_resize = try @import("native.zig").portableResizePathAlloc(allocator, stale_data);
    defer allocator.free(abandoned_resize);
    const active_resize = try @import("native.zig").portableResizePathAlloc(allocator, active_data);
    defer allocator.free(active_resize);

    const io = std.testing.io;
    for ([_][]const u8{ abandoned_resize, active_resize }) |path| {
        const image = try std.Io.Dir.cwd().createFile(io, path, .{ .exclusive = true });
        image.close(io);
    }
    {
        var data = try std.Io.Dir.cwd().createFile(io, stale_data, .{ .truncate = true });
        data.close(io);
        var lease = try std.Io.Dir.cwd().createFile(io, stale_lock, .{ .read = true, .truncate = true });
        try lease.writePositionalAll(io, portable_generation_lease_magic, 0);
        lease.close(io);
    }
    {
        var lease = try std.Io.Dir.cwd().createFile(io, lease_only_lock, .{ .read = true, .truncate = true });
        try lease.writePositionalAll(io, portable_generation_lease_magic, 0);
        lease.close(io);
    }
    var active_lease = try std.Io.Dir.cwd().createFile(io, active_lock, .{
        .read = true,
        .truncate = true,
        .lock = .exclusive,
        .lock_nonblocking = true,
    });
    defer active_lease.close(io);
    try active_lease.writePositionalAll(io, portable_generation_lease_magic, 0);

    try scavengePortableRestoreGenerations(allocator, io, target);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, stale_data, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, stale_lock, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, lease_only_lock, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, abandoned_resize, .{}));
    try std.Io.Dir.cwd().access(io, active_lock, .{});
    try std.Io.Dir.cwd().access(io, active_resize, .{});
}

test "lite portable restore preserves quota and fault injection allocators" {
    const select = @import("portable_restore.zig").unpublishedRuntimeAllocator;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const wrapped = failing.allocator();
    const selected = select(wrapped);
    try std.testing.expect(selected.ptr == wrapped.ptr and selected.vtable == wrapped.vtable);
    try std.testing.expectError(error.OutOfMemory, selected.alloc(u8, 64 * 1024));
    const target = @import("builtin");
    if (comptime target.link_libc and !target.single_threaded and target.os.tag != .freestanding) {
        const expected = if (@import("antfly_platform").env.getenvBool("ANTFLY_LITE_RESTORE_LOW_MEMORY"))
            @import("restore_allocator.zig").allocator
        else
            std.heap.smp_allocator;
        try std.testing.expect(select(std.heap.c_allocator).vtable == expected.vtable);
    }
}

test "lite portable restore gives text merge ownership to the explicit drain" {
    for ([_]bool{ false, true }) |staged| {
        var opts = db_mod.OpenOptions{ .text_merge = .{ .enabled = true }, .start_index_workers = true, .start_optional_runtime_workers = true };
        @import("portable_restore.zig").configureUnpublishedIndexes(&opts, staged);
        try std.testing.expect(!opts.text_merge.enabled);
        try std.testing.expect(opts.start_optional_runtime_workers);
        try std.testing.expectEqual(!staged, opts.start_index_workers);
        try std.testing.expectEqual(staged, opts.defer_index_backfill_on_open);
        try std.testing.expectEqual(staged, opts.defer_derived_replay_on_open);
    }
}

test "lite portable restore shares destination budgets across rejection and retry" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const n = try tmp.dir.realPath(std.testing.io, &buf);
    const destination = try std.fs.path.join(a, &.{ buf[0..n], "budget.aflite" });
    defer a.free(destination);
    const io = std.testing.io;
    const keys = try std.fs.path.join(a, &.{ buf[0..n], "keyring" });
    defer a.free(keys);
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"source","keys":[{"id":"source","key":"abababababababababababababababababababababababababababababababab"}]}
    });
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = keys };
    var target = try LiteDb.createWithOptions(a, destination, true, .{ .file_key_provider = ring.provider() });
    defer target.close();

    const Probe = struct {
        manager: *@import("../resource_manager.zig").ResourceManager,
        fail_stage: bool = false,

        fn stage(self: @This(), _: Allocator, backend: *@import("backend.zig").Handle, _: []const u8, opts: db_mod.OpenOptions) !void {
            try std.testing.expect(!backend.native_docstore.?.file.syncsSkipped());
            const store = backend.native_docstore.?;
            try std.testing.expect(store.file.page_cipher != null);
            try std.testing.expect(store.file.header.protected_redo);
            if (self.fail_stage) {
                const before = store.file.test_sync_calls.load(.monotonic);
                for (0..4) |_| {
                    var txn = try store.beginWrite();
                    errdefer txn.abort();
                    try txn.put("private", "unpublished");
                    try txn.commit();
                }
                try std.testing.expect(store.file.test_sync_calls.load(.monotonic) > before);
                return error.InvalidBackupRequest;
            }
            try std.testing.expect(backend.owned_resource_manager == null);
            try std.testing.expect(backend.native_docstore.?.resource_manager == self.manager);
            try std.testing.expect(opts.resource_manager == self.manager);
            var child: db_mod.OpenOptions = .{};
            try backend.configureDbOpenOptionsForNamespace(&child, "child");
            try std.testing.expect(child.resource_manager == self.manager);
        }

        fn populate(self: @This(), _: Allocator, prepared: *LiteDb) !void {
            try std.testing.expect(!self.fail_stage);
            try std.testing.expect(!prepared.backend.native_docstore.?.file.skip_barriers);
            const manager = prepared.db.core.index_manager.resource_manager.?;
            try std.testing.expect(self.manager == manager);
            const limit = manager.sliceStats(.text_merge_buffers).hard_limit_bytes;
            try std.testing.expect(limit > 0);
            var merge = try manager.reserveImmediate(.text_merge_buffers, limit);
            defer merge.release();
        }

        fn restore(self: @This(), db: *LiteDb) !void {
            try @import("portable_restore.zig").importStagedIntoLiteDb(std.testing.allocator, &db.db, &db.backend, connection.embeddedRootIdentity(), self, stage, populate);
        }
    };
    const probe = Probe{ .manager = target.backend.native_docstore.?.resource_manager.? };
    const failing = Probe{ .manager = probe.manager, .fail_stage = true };
    try std.testing.expectError(error.InvalidBackupRequest, failing.restore(&target));
    try std.testing.expect(try target.db.isPortableImportTargetEmpty(a));
    try std.testing.expect(!target.backend.native_docstore.?.file.skip_barriers);
    {
        var live = try probe.manager.reserveImmediate(.text_merge_buffers, 1);
        defer live.release();
        try std.testing.expectError(error.ResourceBudgetExceeded, probe.restore(&target));
        try std.testing.expect(try target.db.isPortableImportTargetEmpty(a));
        try std.testing.expectEqual(@as(u64, 1), probe.manager.sliceStats(.text_merge_buffers).used_bytes);
    }
    try probe.restore(&target);
    try std.testing.expectEqual(@as(u64, 0), probe.manager.sliceStats(.text_merge_buffers).used_bytes);
}

test "lite portable restore stages and publishes beside a symlink target" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "destination", .default_dir);
    var root_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const root_len = try tmp.dir.realPath(io, &root_buffer);
    const root = root_buffer[0..root_len];
    var long_basename: [237]u8 = @splat('a');
    @memcpy(long_basename[230..], ".aflite");
    const destination = try std.fs.path.join(allocator, &.{ root, "destination", &long_basename });
    defer allocator.free(destination);
    const alias = try std.fs.path.join(allocator, &.{ root, "alias.aflite" });
    defer allocator.free(alias);
    {
        var target = try LiteDb.create(allocator, destination, true);
        target.close();
    }
    try std.Io.Dir.cwd().symLink(io, destination, alias, .{});
    var target = try LiteDb.open(allocator, alias, .writer);
    defer target.close();
    const Populate = struct {
        fn run(expected_parent: []const u8, _: Allocator, prepared: *LiteDb) !void {
            const path = prepared.backend.native_docstore.?.file.path;
            try std.testing.expectEqualStrings(expected_parent, std.fs.path.dirname(path).?);
        }
    };
    try @import("portable_restore.zig").importPreparedIntoLiteDb(
        allocator,
        &target.db,
        &target.backend,
        connection.embeddedRootIdentity(),
        std.fs.path.dirname(destination).?,
        Populate.run,
    );
    const resolved = try std.Io.Dir.realPathFileAbsoluteAlloc(io, alias, allocator);
    defer allocator.free(resolved);
    try std.testing.expectEqualStrings(destination, resolved);
    var directory = try tmp.dir.openDir(io, "destination", .{ .iterate = true });
    defer directory.close(io);
    var entries = directory.iterateAssumeFirstIteration();
    while (try entries.next(io)) |entry| {
        try std.testing.expect(std.mem.indexOf(u8, entry.name, ".portable-restore-") == null);
    }
}

test "lite encrypted portable restore protects unpublished and adopted database generations" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/source.aflite", .{tmp.sub_path});
    defer a.free(source_path);
    const target_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/target.aflite", .{tmp.sub_path});
    defer a.free(target_path);
    const key_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/keyring", .{tmp.sub_path});
    defer a.free(key_path);
    const marker = "private restoration marker";
    var portable = std.ArrayList(u8).empty;
    defer portable.deinit(a);
    {
        var source = try LiteDb.create(a, source_path, true);
        defer source.close();
        // Two values together cross the cooperative repair byte target.
        // The unpublished restore should publish them in one bounded page.
        const padding = try a.alloc(u8, 160 * 1024);
        defer a.free(padding);
        @memset(padding, ' ');
        const wide = try std.fmt.allocPrint(a, "{{\"padding\":\"{s}\"}}", .{padding});
        defer a.free(wide);
        try source.db.batch(.{ .writes = &.{
            .{ .key = "document", .value = "{\"title\":\"" ++ marker ++ "\"}" },
            .{ .key = "wide-a", .value = wide },
            .{ .key = "wide-b", .value = wide },
        } });
        try portable_backup.exportPortable(a, source.db.core.store, &portable);
    }
    const credentials = "{\"active\":\"target\",\"keys\":[{\"id\":\"target\",\"key\":\"abababababababababababababababababababababababababababababababab\"}]}";
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data = credentials });
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = key_path };
    const Populate = struct {
        fn run(bytes: []const u8, alloc: Allocator, staged: *LiteDb) !void {
            try populateUnpublishedLiteDb(alloc, &staged.db, bytes);
            const path = staged.backend.native_docstore.?.file.path;
            try std.testing.expectError(error.LiteFileKeyRequired, LiteDb.open(alloc, path, .query_readonly));
            const wire = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, alloc, .limited(32 << 20));
            defer alloc.free(wire);
            try std.testing.expect(std.mem.indexOf(u8, wire, marker) == null);
        }
    };
    {
        var target = try LiteDb.openOrCreateWithOptions(a, target_path, .{ .file_key_provider = ring.provider() });
        defer target.close();
        try tmp.dir.deleteFile(io, "keyring");
        const Manager = @TypeOf(target.db.core.index_manager.*);
        const previous = Manager.setTextBackfillAbortForTest(1);
        defer _ = Manager.setTextBackfillAbortForTest(previous);
        {
            try std.testing.expectError(error.RestoreIndexLoadIncomplete, importPortableIntoLiteDb(a, &target.db, &target.backend, portable.items));
            try std.testing.expect(try isImportTargetEmpty(a, &target.db));
        }
        _ = Manager.setTextBackfillAbortForTest(2);
        try @import("portable_restore.zig").importPreparedIntoLiteDb(a, &target.db, &target.backend, connection.embeddedRootIdentity(), portable.items, Populate.run);
        var doc = (try target.db.lookup(a, "document", .{})) orelse return error.NotFound;
        defer doc.deinit(a);
        try std.testing.expect(std.mem.indexOf(u8, doc.json, marker) != null);
    }
    try std.testing.expectError(error.LiteFileKeyRequired, LiteDb.open(a, target_path, .query_readonly));
    try std.testing.expectError(error.Unavailable, LiteDb.openWithOptions(a, target_path, .query_readonly, .{ .file_key_provider = ring.provider() }));
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data = credentials });
    var recovered = try LiteDb.openWithOptions(a, target_path, .query_readonly, .{ .file_key_provider = ring.provider() });
    defer recovered.close();
    for ([_][]const u8{ "wide-a", "wide-b" }) |key| {
        var wide = (try recovered.db.lookup(a, key, .{})) orelse return error.NotFound;
        defer wide.deinit(a);
        try std.testing.expect(wide.json.len > 160 * 1024);
    }
    var doc = (try recovered.db.lookup(a, "document", .{})) orelse return error.NotFound;
    defer doc.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, doc.json, marker) != null);
    var hits = try recovered.db.search(a, .{
        .index_name = full_text_index_defaults.default_full_text_index_name,
        .query = .{ .match = .{ .field = "title", .text = "restoration" } },
        .limit = 1,
    });
    defer hits.deinit();
    try std.testing.expectEqual(@as(u32, 1), hits.total_hits);
}

test "lite portable restore enforces staging budget and preserves target" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/budget-source.aflite", .{tmp.sub_path});
    defer a.free(source_path);
    const target_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/budget-target.aflite", .{tmp.sub_path});
    defer a.free(target_path);
    var portable = std.ArrayList(u8).empty;
    defer portable.deinit(a);
    {
        var source = try LiteDb.createWithOptions(a, source_path, true, .{ .fsync = false });
        defer source.close();
        const value = try a.alloc(u8, 1200 * 1024);
        defer a.free(value);
        @memset(value, 'x');
        @memcpy(value[0..9], "{\"text\":\"");
        @memcpy(value[value.len - 2 ..], "\"}");
        // Populate primary data directly: this is an admission test, so
        // constructing a full-text index for the large token adds no coverage.
        const key = try internal_keys.documentKeyAlloc(a, "large");
        defer a.free(key);
        try source.db.core.store.put(key, value);
        try portable_backup.exportPortable(a, source.db.core.store, &portable);
        try std.testing.expect(portable.items.len > 1024 * 1024);
    }
    var target = try LiteDb.createWithOptions(a, target_path, true, .{ .fsync = false, .reclamation = .{ .max_storage_bytes = 256 * 4096 } });
    defer target.close();
    const owner = target.backend.native_docstore.?;
    const before_handle = owner.file.file.handle;
    try std.testing.expectError(error.LiteStorageBudgetExceeded, importPortableIntoLiteDb(a, &target.db, &target.backend, portable.items));
    try std.testing.expect(try isImportTargetEmpty(a, &target.db));
    const status = try owner.reclamationStatus();
    // Idle retirement can publish concurrently; adoption must retain the
    // target inode and its empty logical contents on definite rejection.
    try std.testing.expectEqual(before_handle, owner.file.file.handle);
    try std.testing.expect(status.current_file_bytes <= 256 * 4096);
    try std.testing.expectEqual(@as(u64, 0), status.temporary_bytes);
    try std.testing.expect(!owner.generation_workspace_active);
    try std.testing.expect((try owner.checkWithCancel(null)).valid);
}

test "lite portable publication never reports a retryable failure after adoption" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/post-adopt-source.aflite", .{tmp.sub_path});
    defer allocator.free(source_path);
    const target_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/post-adopt-target.aflite", .{tmp.sub_path});
    defer allocator.free(target_path);
    var portable = std.ArrayList(u8).empty;
    defer portable.deinit(allocator);

    {
        var source = try LiteDb.create(allocator, source_path, true);
        defer source.close();
        var index = try std.json.parseFromSlice(
            db_types.IndexConfig,
            allocator,
            "{\"name\":\"published_ft\",\"kind\":\"full_text\",\"config_json\":\"{}\"}",
            .{ .ignore_unknown_fields = true },
        );
        defer index.deinit();
        try source.db.addIndex(index.value);
        try source.db.batch(.{ .writes = &.{.{
            .key = "doc:published",
            .value = "{\"title\":\"published\"}",
        }} });
        try portable_backup.exportPortable(allocator, source.db.core.store, &portable);
    }

    var target = try LiteDb.create(allocator, target_path, true);
    defer target.close();
    db_mod.failNextPortableIndexActivationForTest();
    try importPortableIntoLiteDb(allocator, &target.db, &target.backend, portable.items);

    const degraded = target.db.pendingWorkStats();
    try std.testing.expect(degraded.portable_runtime_activation_pending);
    try std.testing.expectEqual(@as(u64, 1), degraded.portable_runtime_activation_attempts);
    try std.testing.expectError(error.PortableRuntimeActivationPending, target.db.listIndexes(allocator));
    try std.testing.expectError(error.PortableRuntimeActivationPending, target.db.batch(.{ .writes = &.{.{
        .key = "doc:blocked-until-runtime-ready",
        .value = "{\"title\":\"blocked\"}",
    }} }));

    try target.db.runUntilIdle();
    const recovered_runtime = target.db.pendingWorkStats();
    try std.testing.expect(!recovered_runtime.portable_runtime_activation_pending);
    try std.testing.expectEqual(@as(u64, 2), recovered_runtime.portable_runtime_activation_attempts);
    const indexes = try target.db.listIndexes(allocator);
    defer db_types.freeIndexConfigs(allocator, indexes);
    // The import wholesale-replaces target's catalog with source's, which
    // carries both source's explicit index and the default full-text index
    // `LiteDb.create` provisions on every fresh Lite database.
    try std.testing.expectEqual(@as(usize, 2), indexes.len);
    try std.testing.expect(indexNamed(indexes, "published_ft") != null);
    try std.testing.expect(indexNamed(indexes, full_text_index_defaults.default_full_text_index_name) != null);

    var restored = (try target.db.lookup(allocator, "doc:published", .{})) orelse return error.MissingPublishedDocument;
    defer restored.deinit(allocator);
    try std.testing.expect(std.mem.indexOf(u8, restored.json, "published") != null);
    try std.testing.expect(!(try isImportTargetEmpty(allocator, &target.db)));
}

test "lite portable publication reports durability unknown after adopting runtime state" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/durability-source.aflite", .{tmp.sub_path});
    defer allocator.free(source_path);
    const target_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/durability-target.aflite", .{tmp.sub_path});
    defer allocator.free(target_path);
    var portable = std.ArrayList(u8).empty;
    defer portable.deinit(allocator);

    {
        var source = try LiteDb.create(allocator, source_path, true);
        defer source.close();
        var index = try std.json.parseFromSlice(
            db_types.IndexConfig,
            allocator,
            "{\"name\":\"durable_ft\",\"kind\":\"full_text\",\"config_json\":\"{}\"}",
            .{ .ignore_unknown_fields = true },
        );
        defer index.deinit();
        try source.db.addIndex(index.value);
        // Persist an incarnation well beyond the empty target's primed cut.
        try source.db.core.store.ensureReplayNextSequenceAtLeast(7);
        try source.db.batch(.{ .writes = &.{.{
            .key = "doc:published-unknown",
            .value = "{\"title\":\"published unknown\"}",
        }} });
        try portable_backup.exportPortable(allocator, source.db.core.store, &portable);
    }

    var target = try LiteDb.create(allocator, target_path, true);
    defer target.close();
    try std.testing.expectEqual(@as(u64, 1), target.db.core.nextDerivedAppendSequence());
    try std.testing.expectEqual(@as(u64, 0), target.db.core.nextDerivedSequence());
    target.backend.native_docstore.?.file.failNextGenerationDirectorySyncForTest();
    try std.testing.expectError(
        error.DurabilityOutcomeUnknown,
        importPortableIntoLiteDb(allocator, &target.db, &target.backend, portable.items),
    );

    // The error is explicitly non-retryable: the live storage and runtime
    // both adopted the committed generation before it was returned.
    const restored_cut = target.db.core.nextDerivedSequence();
    try std.testing.expect(restored_cut >= 7);
    try std.testing.expect(target.db.core.nextDerivedAppendSequence() > restored_cut);
    try std.testing.expectError(
        error.LiteImportTargetNotEmpty,
        importPortableIntoLiteDb(allocator, &target.db, &target.backend, portable.items),
    );
    var restored = (try target.db.lookup(allocator, "doc:published-unknown", .{})) orelse
        return error.MissingPublishedDocument;
    defer restored.deinit(allocator);
    const indexes = try target.db.listIndexes(allocator);
    defer db_types.freeIndexConfigs(allocator, indexes);
    // See the comment in the sibling test above: import replaces target's
    // catalog wholesale with source's, which includes source's own default
    // full-text index alongside its explicit one.
    try std.testing.expectEqual(@as(usize, 2), indexes.len);
    try std.testing.expect(indexNamed(indexes, "durable_ft") != null);
    try std.testing.expect(indexNamed(indexes, full_text_index_defaults.default_full_text_index_name) != null);
}

test "lite portable import emptiness rejects tombstones and durable transactions" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const tombstone_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/import-tombstone.aflite", .{tmp.sub_path});
    defer allocator.free(tombstone_path);
    var tombstone_db = try LiteDb.create(allocator, tombstone_path, true);
    defer tombstone_db.close();
    try tombstone_db.db.batch(.{ .writes = &.{.{
        .key = "doc:deleted",
        .value = "{\"title\":\"deleted\"}",
    }} });
    try tombstone_db.db.batch(.{ .deletes = &.{"doc:deleted"} });
    try std.testing.expectEqual(@as(u64, 0), try tombstone_db.db.primaryDocCount(allocator));
    try std.testing.expect(!(try isImportTargetEmpty(allocator, &tombstone_db.db)));

    const transaction_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/import-transaction.aflite", .{tmp.sub_path});
    defer allocator.free(transaction_path);
    var transaction_db = try LiteDb.create(allocator, transaction_path, true);
    defer transaction_db.close();
    const txn_id: db_types.TxnId = .{ 0x69, 0x6d, 0x70, 0x6f, 0x72, 0x74, 0x2d, 0x74, 0x61, 0x72, 0x67, 0x65, 0x74, 0, 0, 1 };
    _ = try transaction_db.db.beginTransactionWithId(txn_id, 8_000);
    try std.testing.expect(!(try isImportTargetEmpty(allocator, &transaction_db.db)));
}

test "lite restore staging stops before manifest publication and keeps committed receipts" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const lite_path = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(lite_path);
    const clear = try std.fs.path.join(a, &.{ root, "source.afb" });
    defer a.free(clear);
    {
        var lite = try LiteDb.create(a, lite_path, true);
        defer lite.close();
        try lite.db.batch(.{
            .writes = &.{.{ .key = "doc:budget", .value = "{\"title\":\"retained\"}" }},
            .sync_level = .full_index,
        });
        var bytes = std.ArrayList(u8).empty;
        defer bytes.deinit(a);
        try portable_backup.exportPortable(a, lite.db.core.store, &bytes);
        try tmp.dir.writeFile(io, .{ .sub_path = "source.afb", .data = bytes.items });
    }
    const encrypted = try encryptPreflightFixture(a, io, root, clear);
    defer a.free(encrypted.archive);
    defer a.free(encrypted.key);
    const repo = try std.fs.path.join(a, &.{ root, "repo" });
    defer a.free(repo);
    const location = try std.fmt.allocPrint(a, "file://{s}", .{repo});
    defer a.free(location);
    const Probe = struct {
        lock: []const u8,
        manifest: []const u8,
        keyring: ?[]const u8,
        action: enum { cancel, expire, change_key, finish },
        reached_lock: bool = false,
        after_commit: bool = false,

        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (fileExists(std.testing.io, self.manifest)) {
                self.after_commit = true;
                return error.DeadlineExceeded;
            }
            if (self.reached_lock or !fileExists(std.testing.io, self.lock)) return;
            self.reached_lock = true;
            switch (self.action) {
                .cancel => return error.Canceled,
                .expire => return error.DeadlineExceeded,
                .change_key => {
                    // Same key material, different keyring generation.
                    const key = try std.Io.Dir.cwd().openFile(std.testing.io, self.keyring.?, .{ .mode = .read_write });
                    defer key.close(std.testing.io);
                    try key.writePositionalAll(std.testing.io, "\n", (try key.stat(std.testing.io)).size);
                },
                .finish => {},
            }
        }
    };
    for ([_]struct { name: []const u8, path: []const u8, keys: ?[]const u8 = null, pin: bool = true }{
        .{ .name = "clear", .path = clear },
        .{ .name = "sealed", .path = encrypted.archive, .keys = encrypted.key },
        .{ .name = "lite", .path = lite_path, .pin = false },
    }) |fixture| {
        const manifest_path = try backups_api.metadataPath(a, repo, fixture.name);
        defer a.free(manifest_path);
        const lock_path = try std.fmt.allocPrint(a, "{s}.publish.lock", .{manifest_path});
        defer a.free(lock_path);
        var probe: Probe = .{ .lock = lock_path, .manifest = manifest_path, .keyring = fixture.keys, .action = if (fixture.keys != null) .expire else .cancel };
        var options: PreparationOptions = .{
            .archive_keyring = fixture.keys,
            .staging_dir = root,
            .cancellation = .{ .ptr = &probe, .check_fn = Probe.check },
        };
        if (fixture.pin) {
            const file = try openInputFile(io, fixture.path);
            defer file.close(io);
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            try backups_api.hashFileContents(io, file, try file.stat(io), &hash);
            options.source_sha256 = hash.finalResult();
            options.replay_manifest = true;
            var wrong = options;
            wrong.source_sha256.?[0] ^= 1;
            try std.testing.expectError(error.BackupArtifactIntegrityMismatch, stageInputRestoreBackupWithOptions(a, fixture.path, "docs", fixture.name, location, wrong));
        }
        try std.testing.expectError(if (fixture.keys != null) error.DeadlineExceeded else error.Canceled, stageInputRestoreBackupWithOptions(a, fixture.path, "docs", fixture.name, location, options));
        try std.testing.expect(probe.reached_lock);
        try std.testing.expect(!fileExists(io, manifest_path));
        const shard_path = try std.fmt.allocPrint(a, "{s}/{s}.afb", .{ repo, fixture.name });
        defer a.free(shard_path);
        const kept = try std.Io.Dir.cwd().statFile(io, shard_path, .{});
        if (fixture.keys != null) {
            // The lock file remains for coordination. Remove only the test's
            // unused lock so the next hook runs during manifest admission.
            try std.Io.Dir.cwd().deleteFile(io, lock_path);
            probe.action = .change_key;
            probe.reached_lock = false;
            try std.testing.expectError(error.SourceFileChanged, stageInputRestoreBackupWithOptions(a, fixture.path, "docs", fixture.name, location, options));
            try std.testing.expect(probe.reached_lock);
            try std.testing.expect(!fileExists(io, manifest_path));
        }
        probe.action = .finish;
        var staged = try stageInputRestoreBackupWithOptions(a, fixture.path, "docs", fixture.name, location, options);
        defer staged.deinit(a);
        try std.testing.expect(!probe.after_commit);
        try std.testing.expectError(error.DeadlineExceeded, options.cancellation.check());
        try std.testing.expect(probe.after_commit);
        try @import("../../common/backup_generation.zig").verifySourcePath(io, shard_path, kept);
        const published = try openInputFile(io, manifest_path);
        defer published.close(io);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        try backups_api.hashFileContents(io, published, try published.stat(io), &hash);
        try std.testing.expectEqual(hash.finalResult(), staged.table_manifest_sha256);
        if (fixture.pin) {
            options.cancellation = .none;
            var replay = try stageInputRestoreBackupWithOptions(a, fixture.path, "docs", fixture.name, location, options);
            defer replay.deinit(a);
            try std.testing.expectEqual(staged.table_manifest_sha256, replay.table_manifest_sha256);
        }
    }
}

test "lite restore staging preserves portable afb schema index and enrichment metadata" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/portable-metadata-src.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const afb_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/portable-metadata.afb", .{tmp.sub_path});
    defer allocator.free(afb_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/portable-metadata-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);

    const schema_json =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    const enrichment_json = "{\"name\":\"body_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":128,\"chunk_overlap\":16}";
    const index_json = "{\"name\":\"ft_body\",\"kind\":\"full_text\",\"config_json\":\"{\\\"chunk_name\\\":\\\"body_chunks_v1\\\"}\"}";

    var portable = std.ArrayList(u8).empty;
    defer portable.deinit(allocator);
    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        try source.db.setSchemaJson(allocator, schema_json);

        var enrichment = try std.json.parseFromSlice(db_types.EnrichmentConfig, allocator, enrichment_json, .{
            .ignore_unknown_fields = true,
        });
        defer enrichment.deinit();
        try source.db.addEnrichment(enrichment.value);

        var index = try std.json.parseFromSlice(db_types.IndexConfig, allocator, index_json, .{
            .ignore_unknown_fields = true,
        });
        defer index.deinit();
        try source.db.addIndex(index.value);

        try portable_backup.exportPortable(allocator, source.db.core.store, &portable);
    }

    {
        var file = try std.Io.Dir.cwd().createFile(io, afb_path, .{ .truncate = true });
        defer file.close(io);
        var buf: [8192]u8 = undefined;
        var writer = file.writer(io, &buf);
        try writer.interface.writeAll(portable.items);
        try writer.end();
        try file.sync(io);
    }

    var staged = try stageAfbRestoreBackup(allocator, afb_path, "docs", "portable-metadata-test", "portable-metadata-test", location);
    defer staged.deinit(allocator);

    var backup_location = try backups_api.openBackupLocation(allocator, location);
    defer backup_location.deinit(allocator);
    var manifest = try backups_api.readManifestFromLocation(allocator, &backup_location, "portable-metadata-test");
    defer manifest.deinit(allocator);

    try std.testing.expectEqualStrings(schema_json, manifest.schema_json);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"ft_body\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"enrichments\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"body_chunks_v1\"") != null);

    const root = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(root);
    const encrypted = try encryptPreflightFixture(allocator, io, root, afb_path);
    defer allocator.free(encrypted.archive);
    defer allocator.free(encrypted.key);
    // A regular file cannot hold scratch. Retry after an interrupted manifest
    // publication to exercise reuse of an already complete shard.
    const options: PreparationOptions = .{ .archive_keyring = encrypted.key, .staging_dir = encrypted.key };
    try std.testing.expectError(error.BackupKeyRequired, stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "docs", "recovered", location, .{}));
    for (0..2) |attempt| {
        var recovery = try stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "docs", "recovered", location, options);
        defer recovery.deinit(allocator);
        var restored = try backups_api.readManifestFromLocation(allocator, &backup_location, recovery.backup_id);
        defer restored.deinit(allocator);
        try std.testing.expectEqualStrings(manifest.schema_json, restored.schema_json);
        try std.testing.expectEqualStrings(manifest.indexes_json, restored.indexes_json);
        try std.testing.expectEqualStrings(manifest.shards[0].artifact_sha256, restored.shards[0].artifact_sha256);
        const path = try std.fs.path.join(allocator, &.{ backup_root, recovery.snapshot_path });
        defer allocator.free(path);
        try backups_api.verifyShardArtifactIntegrity(allocator, io, .portable, path, &restored.shards[0]);
        if (attempt == 0) {
            const manifest_path = try backups_api.metadataPath(allocator, backup_root, recovery.backup_id);
            defer allocator.free(manifest_path);
            try std.Io.Dir.cwd().deleteFile(io, manifest_path);
        }
    }

    try std.testing.expectError(error.BackupAlreadyExists, stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "docs", "recovered", location, options));

    // Lose the reply after committing the manifest. A staged retry must
    // authenticate the same archive, shards and exact bytes before returning
    // that receipt. Ordinary create-only publication still rejects duplicates.
    {
        var retry = options;
        retry.replay_manifest = true;
        try std.testing.expectError(error.InvalidArguments, stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "docs", "recovered", location, retry));
        const source = try std.Io.Dir.cwd().openFile(io, encrypted.archive, .{});
        defer source.close(io);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        try backups_api.hashFileContents(io, source, try source.stat(io), &hash);
        retry.source_sha256 = hash.finalResult();
        var observed: backups_api.TableManifestDigest = undefined;
        var current = try backups_api.readManifestFromLocationWithDigest(allocator, &backup_location, "recovered", "recovered", &observed);
        defer current.deinit(allocator);
        var replay = try stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "docs", "recovered", location, retry);
        defer replay.deinit(allocator);
        try std.testing.expectEqual(observed, replay.table_manifest_sha256);
        const path = try backups_api.metadataPath(allocator, backup_root, "recovered");
        defer allocator.free(path);
        const changed = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer changed.close(io);
        try changed.writePositionalAll(io, "[", 0);
        try std.testing.expectError(error.BackupAlreadyExists, stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "docs", "recovered", location, retry));
        try changed.writePositionalAll(io, "{", 0);
    }

    var parsed_indexes = try std.json.parseFromSlice(std.json.Value, allocator, manifest.indexes_json, .{});
    defer parsed_indexes.deinit();
    try std.testing.expect(parsed_indexes.value == .object);
    const ft_body = parsed_indexes.value.object.get("ft_body") orelse return error.TestExpectedEqual;
    try std.testing.expect(ft_body == .object);
    try std.testing.expect(ft_body.object.get("_index_incarnation") != null);
    const enrichments = parsed_indexes.value.object.get("enrichments") orelse return error.TestExpectedEqual;
    try std.testing.expect(enrichments == .array);
    try std.testing.expectEqual(@as(usize, 1), enrichments.array.items.len);
    const chunk = enrichments.array.items[0].object;
    try std.testing.expectEqualStrings("body", chunk.get("field").?.string);
    try std.testing.expect(chunk.get("source_field") == null);
}

test "lite restore staging preflights afb before publishing staged files" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const malformed_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/malformed.afb", .{tmp.sub_path});
    defer allocator.free(malformed_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/malformed-staging-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);
    const staged_afb_path = try std.fmt.allocPrint(allocator, "{s}/bad-input.afb", .{backup_root});
    defer allocator.free(staged_afb_path);
    const staged_manifest_path = try backups_api.metadataPath(allocator, backup_root, "bad-input");
    defer allocator.free(staged_manifest_path);

    var malformed = std.ArrayList(u8).empty;
    defer malformed.deinit(allocator);
    try backup_codec.writeHeader(&malformed, allocator, .{
        .format_version = backup_codec.format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @as([16]u8, @splat(0)),
        .table_count = 1,
        .shard_count = 1,
    });
    const malformed_doc_payload = [_]u8{ 1, 0, 0, 0 };
    try backup_codec.writeBlock(&malformed, allocator, .document_batch, &malformed_doc_payload);
    {
        var file = try std.Io.Dir.cwd().createFile(io, malformed_path, .{ .truncate = true });
        defer file.close(io);
        try file.writePositionalAll(io, malformed.items, 0);
        try file.sync(io);
    }

    try std.testing.expectError(
        error.InvalidBackupManifest,
        stageAfbRestoreBackup(allocator, malformed_path, "docs", "bad-input", "bad-input", location),
    );
    const root = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(root);
    const encrypted = try encryptPreflightFixture(allocator, io, root, malformed_path);
    defer allocator.free(encrypted.archive);
    defer allocator.free(encrypted.key);
    try std.testing.expectError(error.InvalidBackupManifest, stageInputRestoreBackupWithOptions(
        allocator,
        encrypted.archive,
        "docs",
        "bad-input",
        location,
        .{ .archive_keyring = encrypted.key, .staging_dir = encrypted.key },
    ));
    try std.testing.expect(!fileExists(io, staged_afb_path));
    try std.testing.expect(!fileExists(io, staged_manifest_path));
}

test "backup preflight counts released physical and logical native records" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);

    const released = "pkg/antfly-embedded/src/storage/testdata/v02-server/";
    const physical_root = try std.fmt.allocPrintSentinel(a, "{s}/physical", .{root}, 0);
    defer a.free(physical_root);
    try backups_api.copyDirectoryRecursiveUsingIo(a, io, released ++ "native", physical_root);
    var physical_report: preflight.Report = .{ .allocator = a };
    defer physical_report.deinit();
    var physical = StoreInspection.init(a, io, .{ .staging_dir = root }, &physical_report);
    try physical.inspectNativeShard(physical_root, .{
        .indexes_json = @embedFile("../testdata/v02-server/native-indexes.json"),
    });
    try std.testing.expectEqual(@as(u64, 1), physical_report.shards);
    try std.testing.expectEqual(@as(u64, 2), physical_report.documents);

    const logical_path = try backups_api.shardSnapshotRelPath(a, "logical", 9);
    defer a.free(logical_path);
    const logical_root = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, logical_path }, 0);
    defer a.free(logical_root);
    try fs_paths.createDirPathPortable(io, logical_root);
    const source_path = try std.fs.path.join(a, &.{ root, "source-db" });
    defer a.free(source_path);
    {
        var source = try db_mod.DB.open(a, source_path, .{
            .start_index_workers = false,
            .start_optional_runtimes = false,
        });
        defer source.close();
        try source.batch(.{ .writes = &.{.{ .key = "one", .value = "{\"title\":\"preserved\"}" }} });
        // A routed native checkpoint can be inspected without minting a
        // standalone portable backup that omits its coordination authority.
        try source.core.store.put(@import("../db/relational/integrity/topology.zig").fence_key, "present");
        var portable: std.ArrayList(u8) = .empty;
        defer portable.deinit(a);
        try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, portable_backup.exportPortable(a, source.core.store, &portable));
        var snapshot = try source.core.pinPortableSnapshot();
        defer snapshot.deinit();
        _ = try snapshot.materialize(a, io, logical_root, .none);
    }

    for (0..2) |variant| {
        if (variant == 1) _ = try native_backup.finalizeCapture(a, io, logical_root, 0, &.{});
        var logical_report: preflight.Report = .{ .allocator = a };
        defer logical_report.deinit();
        var logical = StoreInspection.init(a, io, .{ .staging_dir = root }, &logical_report);
        try logical.inspectNativeShard(logical_root, .{});
        try std.testing.expectEqual(@as(u64, 1), logical_report.shards);
        try std.testing.expectEqual(@as(u64, 1), logical_report.documents);

        var shard: backups_api.ShardSnapshot = .{ .group_id = 9, .start_key = "", .snapshot_path = logical_path };
        try backups_api.populateShardArtifactIntegrity(a, io, .native, logical_root, &shard);
        defer a.free(shard.artifact_sha256);
        try backups_api.writeManifest(a, root, &.{
            .format = .native,
            .backup_id = "logical",
            .table_name = "docs",
            .description = "",
            .schema_json = "{}",
            .read_schema_json = "",
            .indexes_json = "{}",
            .replication_sources_json = "[]",
            .shards = &.{shard},
        });
        defer tmp.dir.deleteFile(io, "logical-metadata.json") catch {};
        const archive_path = try std.fs.path.join(a, &.{ root, "logical.afb2" });
        defer a.free(archive_path);
        {
            const file = try tmp.dir.createFile(io, "logical.afb2", .{});
            defer file.close(io);
            var buffer: [4096]u8 = undefined;
            var writer = file.writer(io, &buffer);
            try backup_bundle_io.packNativePathsToWriter(a, io, root, &.{ "logical-metadata.json", logical_path }, &writer.interface, .{ .backup_id = "logical", .table_name = "docs" });
            try writer.end();
        }
        const encrypted = try encryptPreflightFixture(a, io, root, archive_path);
        defer a.free(encrypted.archive);
        defer a.free(encrypted.key);
        defer std.Io.Dir.cwd().deleteFile(io, encrypted.archive) catch {};
        const scratch = try std.fs.path.join(a, &.{ root, "inspection" });
        defer a.free(scratch);
        try fs_paths.createDirPathPortable(io, scratch);
        const json = try inspectInputJsonAlloc(a, encrypted.archive, null, .{ .archive_keyring = encrypted.key, .staging_dir = scratch });
        defer a.free(json);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("completeness").?.object.get("scan_complete").?.bool);
        try std.testing.expectEqual(@as(i64, 1), parsed.value.object.get("inventory").?.object.get("documents").?.integer);
        var staging = try std.Io.Dir.cwd().openDir(io, scratch, .{ .iterate = true });
        defer staging.close(io);
        var entries = staging.iterate();
        try std.testing.expect(try entries.next(io) == null);
    }
}

test "backup preflight requires the trusted owner and key for a managed native primary" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);

    const ring_path = try std.fs.path.join(a, &.{ root, "keyring.json" });
    defer a.free(ring_path);
    const key_json =
        \\{"active":"primary","keys":[{"id":"primary","key":"0101010101010101010101010101010101010101010101010101010101010101"}]}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring.json", .data = key_json });
    var ring: @import("../../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = ring_path };
    const owner = "fixture/shard-9/voter-1";
    const source_path = try std.fs.path.join(a, &.{ root, "source-db" });
    defer a.free(source_path);
    const snapshot = try std.fmt.allocPrintSentinel(a, "{s}.snapshots/managed", .{source_path}, 0);
    defer a.free(snapshot);
    {
        var primary = @import("../db/config.zig").primary_lsm_options_default;
        primary.directory_key = .{ .io = io, .provider = ring.provider(), .owner = owner, .index_format = .graph, .wal_cipher = .aes256_gcm };
        var db = try db_mod.DB.open(a, source_path, .{
            .primary_backend = .{ .lsm = primary },
            .start_index_workers = false,
            .start_optional_runtimes = false,
        });
        defer db.close();
        try db.addIndex(.{ .name = "fixture_text", .kind = .full_text, .config_json = "{\"field\":\"title\"}" });
        try db.batch(.{ .writes = &.{.{ .key = "one", .value = "{\"title\":\"protected\"}" }} });
        try db.runUntilIdle();
        _ = try db.snapshotNative("managed");
    }

    const owners_json =
        \\{"version":1,"shards":[{"group_id":9,"owner":"fixture/shard-9/voter-1"}]}
    ;
    var owners = try NativePrimaryOwners.init(a, owners_json);
    defer owners.deinit();
    const expected = owners.remaining.get(9).?;
    try std.testing.expectEqualStrings(owner, expected);

    var report: preflight.Report = .{ .allocator = a };
    defer report.deinit();
    var stores = StoreInspection.init(a, io, .{}, &report);
    try std.testing.expectError(error.NativeCheckpointKeyRequired, stores.inspectNativeShard(snapshot, .{}));
    stores.options.native_primary_keys = .{ .keyring = ring_path, .owners_json = owners_json };
    try std.testing.expectError(error.NativeCheckpointKeyRequired, stores.inspectNativeShard(snapshot, .{}));
    try std.testing.expectError(error.NativeCheckpointKeyInvalid, stores.inspectNativeShard(snapshot, .{ .native_primary_owner = "wrong-owner" }));
    try tmp.dir.deleteFile(io, "keyring.json");
    try std.testing.expectError(error.NativeCheckpointKeyUnavailable, stores.inspectNativeShard(snapshot, .{ .native_primary_owner = expected }));
    try std.testing.expectEqual(@as(u64, 0), report.documents);
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring.json", .data = key_json });
    try stores.inspectNativeShard(snapshot, .{ .native_primary_owner = expected, .native_group_id = 9 });
    try std.testing.expectEqual(@as(usize, 1), report.native_primary_protection.items.len);
    const receipt = report.native_primary_protection.items[0];
    try std.testing.expectEqual(@as(u64, 9), receipt.group_id);
    try std.testing.expectEqualStrings("primary", receipt.dependency.key_id);
    try std.testing.expectEqualStrings("aes256-gcm", receipt.dependency.cipher.name());
    const encoded = try std.json.Stringify.valueAlloc(a, receipt, .{});
    defer a.free(encoded);
    var decoded = try std.json.parseFromSlice(std.json.Value, a, encoded, .{});
    defer decoded.deinit();
    const descriptor = decoded.value.object.get("key_dependency").?.object;
    try std.testing.expectEqualStrings("directory", descriptor.get("role").?.string);
    try std.testing.expectEqualStrings(expected, descriptor.get("member").?.string);
    try std.testing.expectEqualStrings("primary", descriptor.get("key_reference").?.string);
    try std.testing.expectEqualStrings("aes256-gcm", receipt.checkpoint_ciphers.manifest_cipher);
    try std.testing.expect(receipt.checkpoint_ciphers.aes256_gcm_runs > 0);
    // Two sealed LSM manifests and at least one immutable text segment.
    try std.testing.expect(receipt.projection_ciphers.aes256_gcm_artifacts >= 3);
    try std.testing.expectEqual(receipt.projection_ciphers.total(), receipt.projection_ciphers.aes256_gcm_artifacts);
    try std.testing.expect(!receipt.export_receipt_verified);
    try std.testing.expectEqual(@as(u64, 1), report.shards);
    try std.testing.expectEqual(@as(u64, 1), report.documents);

    var bare = try backups_api.directoryArtifactIntegrityAllocCancellable(a, io, snapshot, .none);
    defer bare.deinit(a);
    const seal = @import("../db/native_backup_seal.zig");
    const handle: seal.Handle = .{
        .fence = .{
            .transition_id = 1,
            .attempt = 1,
            .peer_group_id = 9,
            .owner_group_id = 9,
            .role = .backup_snapshot,
            .namespace = .{ .table_id = 1, .shard_id = 9, .range_id = 1 },
            .catalog_digest = @splat(2),
        },
        .digest = @splat(3),
    };
    const classified = 3 + receipt.projection_ciphers.total() + receipt.checkpoint_ciphers.aes256_gcm_runs;
    for ([_]bool{ true, false }) |valid| {
        try seal.recordExport(a, io, snapshot, handle, bare.size_bytes + @intFromBool(!valid));
        var tree = try backups_api.directoryArtifactIntegrityAllocCancellable(a, io, snapshot, .none);
        defer tree.deinit(a);
        var export_report: preflight.Report = .{ .allocator = a, .native_cipher_unclassified_artifacts = classified + 1 };
        defer export_report.deinit();
        var export_stores = StoreInspection.init(a, io, stores.options, &export_report);
        try export_stores.inspectNativeShard(snapshot, .{
            .native_primary_owner = expected,
            .native_group_id = 9,
            .native_verified_tree_bytes = tree.size_bytes,
        });
        try std.testing.expectEqual(valid, export_report.native_primary_protection.items[0].export_receipt_verified);
        try std.testing.expectEqual(@as(u64, @intFromBool(!valid)), export_report.native_cipher_unclassified_artifacts.?);

        const relative = "source-db.snapshots/managed";
        try backups_api.writeManifest(a, root, &.{
            .format = .native,
            .backup_id = "managed",
            .table_name = "fixture",
            .description = "",
            .schema_json = "{}",
            .read_schema_json = "",
            .indexes_json = "{}",
            .replication_sources_json = "[]",
            .shards = &.{.{ .group_id = 9, .start_key = "", .snapshot_path = relative, .artifact_size_bytes = tree.size_bytes, .artifact_sha256 = tree.sha256 }},
        });
        defer tmp.dir.deleteFile(io, "managed-metadata.json") catch {};
        const bundle_path = try std.fs.path.join(a, &.{ root, "managed.afb2" });
        defer a.free(bundle_path);
        {
            const file = try tmp.dir.createFile(io, "managed.afb2", .{});
            defer file.close(io);
            var buffer: [8192]u8 = undefined;
            var writer = file.writer(io, &buffer);
            try backup_bundle_io.packNativePathsToWriter(a, io, root, &.{ "managed-metadata.json", relative }, &writer.interface, .{ .backup_id = "managed", .table_name = "fixture" });
            try writer.end();
        }
        const encrypted = try encryptPreflightFixture(a, io, root, bundle_path);
        defer a.free(encrypted.archive);
        defer a.free(encrypted.key);
        defer std.Io.Dir.cwd().deleteFile(io, encrypted.archive) catch {};
        var clear_report: preflight.Report = .{ .allocator = a };
        defer clear_report.deinit();
        var options = export_stores.options;
        options.staging_dir = bundle_path;
        try inspectInput(a, bundle_path, options, &clear_report, inspectEmbeddedLite);
        try std.testing.expect(clear_report.scan_complete);

        var archive_report: preflight.Report = .{ .allocator = a };
        defer archive_report.deinit();
        options.archive_keyring = encrypted.key;
        options.staging_dir = encrypted.archive;
        try inspectInput(a, encrypted.archive, options, &archive_report, inspectEmbeddedLite);
        try std.testing.expect(archive_report.scan_complete);
        try std.testing.expectEqual(clear_report.documents, archive_report.documents);
        try std.testing.expectEqual(clear_report.native_cipher_unclassified_artifacts, archive_report.native_cipher_unclassified_artifacts);
        try std.testing.expectEqualDeep(clear_report.native_primary_protection.items, archive_report.native_primary_protection.items);
    }
}

test "backup preflight rejects conflicting native primary owner bindings" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{"version":2,"shards":[{"group_id":9,"owner":"one"}]}
        ,
        \\{"version":1,"shards":[{"group_id":0,"owner":"one"}]}
        ,
        \\{"version":1,"shards":[{"group_id":9,"owner":""}]}
        ,
        \\{"version":1,"shards":[{"group_id":9,"owner":"one"},{"group_id":9,"owner":"two"}]}
        ,
    }) |json| try std.testing.expectError(error.InvalidNativePrimaryOwners, NativePrimaryOwners.init(a, json));
}

test "lite restore staging publishes a self-contained native AFB2 bundle without extraction" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const source_root = try std.fmt.allocPrint(allocator, "{s}/{s}/native-source", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(source_root);
    const target_root = try std.fmt.allocPrint(allocator, "{s}/{s}/native-target", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(target_root);
    const target_location = try std.fmt.allocPrint(allocator, "file://{s}", .{target_root});
    defer allocator.free(target_location);
    const bundle_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/native-table.afb2", .{tmp.sub_path});
    defer allocator.free(bundle_path);
    const backup_id = "native-bundle-test";
    const snapshot_path = try backups_api.shardSnapshotRelPath(allocator, "afbg-0123456789abcdef0123456789abcdef", 9);
    defer allocator.free(snapshot_path);
    const source_shard = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ source_root, snapshot_path });
    defer allocator.free(source_shard);
    try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(io, source_shard);
    const payload_path = try std.fmt.allocPrint(allocator, "{s}/primary.bin", .{source_shard});
    defer allocator.free(payload_path);
    {
        var payload = try std.Io.Dir.createFileAbsolute(io, payload_path, .{ .exclusive = true });
        defer payload.close(io);
        try payload.writePositionalAll(io, "native-generation-payload", 0);
        try payload.sync(io);
    }

    var shard = backups_api.ShardSnapshot{
        .group_id = 9,
        .start_key = "",
        .snapshot_path = snapshot_path,
    };
    try backups_api.populateShardArtifactIntegrity(allocator, io, .native, source_shard, &shard);
    defer allocator.free(@constCast(shard.artifact_sha256));
    const source_manifest = backups_api.TableBackupManifest{
        .format = .native,
        .backup_id = backup_id,
        .table_name = "source_docs",
        .description = "native bundle restore test",
        .schema_json = "{}",
        .read_schema_json = "",
        .indexes_json = "{}",
        .replication_sources_json = "[]",
        .shards = &.{shard},
    };
    try backups_api.writeManifest(allocator, source_root, &source_manifest);

    const metadata_path = try std.fmt.allocPrint(allocator, "{s}-metadata.json", .{backup_id});
    defer allocator.free(metadata_path);
    {
        var output = try std.Io.Dir.cwd().createFile(io, bundle_path, .{ .exclusive = true });
        defer output.close(io);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = output.writer(io, &buffer);
        try backup_bundle_io.packNativePathsToWriter(
            allocator,
            io,
            source_root,
            &.{ metadata_path, snapshot_path },
            &writer.interface,
            .{ .backup_id = backup_id, .table_name = "source_docs" },
        );
        try writer.end();
        try output.sync(io);
    }

    try std.testing.expectError(error.BackupExpansionLimitExceeded, stageInputRestoreBackupWithOptions(
        allocator,
        bundle_path,
        "restored_docs",
        "",
        target_location,
        .{ .max_prepared_bytes = 1 },
    ));
    try std.testing.expect(!fileExists(io, target_root));
    const canonical_path = try backups_api.shardSnapshotRelPath(allocator, backup_id, 9);
    defer allocator.free(canonical_path);
    const restored_payload = try std.fmt.allocPrint(allocator, "{s}/{s}/primary.bin", .{ target_root, canonical_path });
    defer allocator.free(restored_payload);
    const StopAfterShard = struct {
        path: []const u8,
        fn check(raw: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            if (fileExists(std.testing.io, self.path)) return error.DeadlineExceeded;
        }
    };
    const stop: StopAfterShard = .{ .path = restored_payload };
    try std.testing.expectError(error.DeadlineExceeded, stageInputRestoreBackupWithOptions(allocator, bundle_path, "restored_docs", "", target_location, .{
        .staging_dir = bundle_path,
        .cancellation = .{ .ptr = &stop, .check_fn = StopAfterShard.check },
    }));
    const pending_manifest = try backups_api.metadataPath(allocator, target_root, backup_id);
    defer allocator.free(pending_manifest);
    try std.testing.expect(!fileExists(io, pending_manifest));
    const retained = try std.Io.Dir.cwd().statFile(io, restored_payload, .{});
    var staged = try stageInputRestoreBackupWithOptions(allocator, bundle_path, "restored_docs", "", target_location, .{ .staging_dir = bundle_path });
    defer staged.deinit(allocator);
    try @import("../../common/backup_generation.zig").verifySourcePath(io, restored_payload, retained);
    try std.testing.expectEqualStrings(backup_id, staged.backup_id);
    try std.testing.expectEqualStrings("restored_docs", staged.table_name);

    var target = try backups_api.readManifest(allocator, target_root, backup_id);
    defer target.deinit(allocator);
    try std.testing.expectEqual(backups_api.BackupFormat.native, target.format);
    try std.testing.expectEqualStrings("restored_docs", target.table_name);
    const restore_table = try backups_api.deriveRestoreTableRecord(allocator, "restored_docs", target_location, &target);
    defer backups_api.metadata_table_manager.freeTable(allocator, restore_table);
    try std.testing.expectEqualStrings("restored_docs", restore_table.name);
    try std.testing.expectEqualStrings(canonical_path, target.shards[0].snapshot_path);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, restored_payload, allocator, .limited(128));
    defer allocator.free(bytes);
    try std.testing.expectEqualStrings("native-generation-payload", bytes);
    const fixture_root = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(fixture_root);
    const encrypted = try encryptPreflightFixture(allocator, io, fixture_root, bundle_path);
    defer allocator.free(encrypted.archive);
    defer allocator.free(encrypted.key);
    const encrypted_target = try std.fmt.allocPrint(allocator, "{s}-encrypted", .{target_location});
    defer allocator.free(encrypted_target);
    // Use a file as --staging-dir. Positional native restore must never open it.
    var direct = try stageInputRestoreBackupWithOptions(allocator, encrypted.archive, "restored_docs", "", encrypted_target, .{
        .archive_keyring = encrypted.key,
        .staging_dir = encrypted.key,
    });
    defer direct.deinit(allocator);
    try std.testing.expectEqualStrings(canonical_path, direct.snapshot_path);
    const direct_shard = try std.fs.path.join(allocator, &.{ encrypted_target["file://".len..], direct.snapshot_path });
    defer allocator.free(direct_shard);
    try backups_api.verifyShardArtifactIntegrity(allocator, io, .native, direct_shard, &target.shards[0]);
    // A retry of the same package can reuse the tree, and the manifest keeps
    // its original create-only contract. A different tree at that path must
    // survive a retry intact.
    try std.testing.expectError(error.BackupAlreadyExists, stageInputRestoreBackup(allocator, bundle_path, "restored_docs", "", target_location));
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = restored_payload, .data = "another generation" });
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, stageInputRestoreBackup(allocator, bundle_path, "restored_docs", "", target_location));
    const remaining = try std.Io.Dir.cwd().readFileAlloc(io, restored_payload, allocator, .limited(128));
    defer allocator.free(remaining);
    try std.testing.expectEqualStrings("another generation", remaining);
    // A self-consistent bundle can still contain bytes that disagree with its
    // table manifest. Authenticate the tree against the table before publishing.
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = payload_path, .data = "changed after the manifest" });
    {
        const output = try std.Io.Dir.cwd().createFile(io, bundle_path, .{ .truncate = true });
        defer output.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = output.writer(io, &buffer);
        try backup_bundle_io.packNativePathsToWriter(allocator, io, source_root, &.{ metadata_path, snapshot_path }, &writer.interface, .{ .backup_id = backup_id, .table_name = "source_docs" });
        try writer.end();
    }
    const fresh = try std.fmt.allocPrint(allocator, "{s}-unused", .{target_location});
    defer allocator.free(fresh);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, stageInputRestoreBackup(allocator, bundle_path, "restored_docs", "", fresh));
    try std.testing.expect(!fileExists(io, fresh["file://".len..]));

    const invalid_root = try std.fs.path.join(allocator, &.{ fixture_root, "invalid" });
    defer allocator.free(invalid_root);
    try fs_paths.createDirPathPortable(io, invalid_root);
    const invalid = try encryptPreflightFixture(allocator, io, invalid_root, bundle_path);
    defer allocator.free(invalid.archive);
    defer allocator.free(invalid.key);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, stageInputRestoreBackupWithOptions(
        allocator,
        invalid.archive,
        "restored_docs",
        "",
        fresh,
        .{ .archive_keyring = invalid.key, .staging_dir = invalid.key },
    ));
    try std.testing.expect(!fileExists(io, fresh["file://".len..]));
}

test "lite restore staging native shard publication moves a verified tree and safely copies across volumes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Probe = struct {
        var file_syncs: usize = 0;
        var checkpoints: usize = 0;
        fn cancel(_: *const anyopaque) !void {
            checkpoints += 1;
            if (checkpoints == 3) return error.Canceled;
        }

        fn sync(raw: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
            const stat = file.stat(std.testing.io) catch return error.InputOutput;
            if (stat.kind == .file) file_syncs += 1;
            return std.testing.io.vtable.fileSync(raw, file);
        }

        fn rename(raw: ?*anyopaque, old_dir: std.Io.Dir, old: []const u8, new_dir: std.Io.Dir, new: []const u8) std.Io.Dir.RenamePreserveError!void {
            if (std.mem.eql(u8, std.fs.path.basename(old), "source")) return error.CrossDevice;
            return std.testing.io.vtable.dirRenamePreserve(raw, old_dir, old, new_dir, new);
        }
    };
    var vtable = io.vtable.*;
    vtable.fileSync = Probe.sync;
    for ([_]bool{ false, true }) |cross| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.createDir(io, "source", .fromMode(0o700));
        try tmp.dir.writeFile(io, .{ .sub_path = "source/row", .data = "committed row" });
        const root = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(root);
        const source = try std.fs.path.join(a, &.{ root, "source" });
        defer a.free(source);
        const dest = try std.fs.path.join(a, &.{ root, "repo", "group" });
        defer a.free(dest);
        var shard: backups_api.ShardSnapshot = .{ .group_id = 9, .start_key = "", .snapshot_path = "repo/group" };
        try backups_api.populateShardArtifactIntegrity(a, io, .native, source, &shard);
        defer a.free(shard.artifact_sha256);
        const initial = try tmp.dir.statFile(io, "source/row", .{});
        {
            const input = try tmp.dir.openFile(io, "source/row", .{});
            defer input.close(io);
            try input.sync(io);
        }
        Probe.file_syncs = 0;
        vtable.dirRenamePreserve = if (cross) Probe.rename else io.vtable.dirRenamePreserve;
        const publication_io: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
        Probe.checkpoints = 0;
        try std.testing.expectError(error.Canceled, publishLocalNativeShard(a, publication_io, source, dest, &shard, .{ .ptr = &shard, .check_fn = Probe.cancel }));
        try std.testing.expect(!fileExists(io, dest));
        try std.testing.expect(fileExists(io, source));
        try publishLocalNativeShard(a, publication_io, source, dest, &shard, .none);
        try std.testing.expectEqual(@as(usize, @intFromBool(cross)), Probe.file_syncs);
        try backups_api.verifyShardArtifactIntegrity(a, io, .native, dest, &shard);
        const published = try tmp.dir.statFile(io, "repo/group/row", .{});
        try std.testing.expectEqual(!cross, initial.inode == published.inode);
        if (cross) {
            try tmp.dir.writeFile(io, .{ .sub_path = "repo/group/row", .data = "another generation" });
            try std.testing.expectError(error.BackupArtifactIntegrityMismatch, publishLocalNativeShard(a, publication_io, source, dest, &shard, .none));
            const kept = try tmp.dir.readFileAlloc(io, "repo/group/row", a, .limited(32));
            defer a.free(kept);
            try std.testing.expectEqualStrings("another generation", kept);
        }
    }
}

test "lite restore staging remote native shard attempts keep distinct generations readable" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var memory = backups_api.object_storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var location: backups_api.BackupLocation = .{ .remote = try backups_api.RemoteBackupStore.initWithClient(a, memory.client(), "test", "backups") };
    defer location.deinit(a);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(source);
    try tmp.dir.createDir(io, "source", .default_dir);
    const tree = try std.fs.path.join(a, &.{ source, "source" });
    defer a.free(tree);
    const values = [_][]const u8{ "first generation", "second generation" };
    var paths: [2][]u8 = undefined;
    var n: usize = 0;
    defer for (paths[0..n]) |path| a.free(path);
    for (values, 0..) |value, i| {
        try tmp.dir.writeFile(io, .{ .sub_path = "source/row", .data = value });
        var shard: backups_api.ShardSnapshot = .{ .group_id = 9, .start_key = "", .snapshot_path = "source" };
        try backups_api.populateShardArtifactIntegrity(a, io, .native, tree, &shard);
        defer a.free(shard.artifact_sha256);
        const file = try tmp.dir.createFile(io, "transfer.afb2", .{ .read = true });
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var writer = file.writer(io, &buf);
        try backup_bundle_io.packNativePathsToWriter(a, io, source, &.{"source"}, &writer.interface, .{});
        try writer.end();
        const stat = try file.stat(io);
        var index = try backup_bundle_io.FileBundleIndex.init(a, backup_codec.FileReader.init(io, file, stat.size), 16 << 20, .none);
        defer index.deinit();
        try verifyIndexedNativeShard(a, &index, shard);
        paths[i] = try publishIndexedNativeShard(a, io, &location, &index, stat, "shared", &shard);
        n += 1;
        const retry = try publishIndexedNativeShard(a, io, &location, &index, stat, "shared", &shard);
        defer a.free(retry);
        try std.testing.expectEqualStrings(paths[i], retry);
    }
    for (paths, values) |path, value| {
        const key = try std.fmt.allocPrint(a, "{s}/row", .{path});
        defer a.free(key);
        const bytes = try location.remote.readBytesAllocLimited(a, key, 64);
        defer a.free(bytes);
        try std.testing.expectEqualStrings(value, bytes);
    }
}

test "lite restore staging encrypted schema-only native bundle restores only the unlogged table definition" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const manifest: backups_api.TableBackupManifest = .{
        .format_version = 3,
        .format = .native,
        .content_policy = .schema_only,
        .persistence_kind = .unlogged,
        .backup_id = "schema",
        .table_name = "source",
        .table_id = 9,
        .description = "",
        .schema_json = "{}",
        .read_schema_json = "",
        .indexes_json = "{}",
        .replication_sources_json = "[]",
        .shards = &.{.{ .group_id = 9, .start_key = "", .snapshot_path = "" }},
    };
    try backups_api.writeManifest(a, root, &manifest);
    try tmp.dir.writeFile(io, .{ .sub_path = "unrelated", .data = "excluded from schema-only recovery" });
    for ([_]bool{ false, true }) |extra| {
        const name = if (extra) "extra.afb2" else "schema.afb2";
        const path = try std.fs.path.join(a, &.{ root, name });
        defer a.free(path);
        {
            const file = try tmp.dir.createFile(io, name, .{});
            defer file.close(io);
            var buf: [4096]u8 = undefined;
            var writer = file.writer(io, &buf);
            const selected: []const []const u8 = if (extra) &.{ "schema-metadata.json", "unrelated" } else &.{"schema-metadata.json"};
            try backup_bundle_io.packNativePathsToWriter(a, io, root, selected, &writer.interface, .{ .backup_id = "schema", .table_name = "source" });
            try writer.end();
        }
        const encrypted = try encryptPreflightFixture(a, io, root, path);
        defer a.free(encrypted.archive);
        defer std.Io.Dir.cwd().deleteFile(io, encrypted.archive) catch {};
        defer a.free(encrypted.key);
        const location = try std.fmt.allocPrint(a, "file://{s}/{s}-repository", .{ root, name });
        defer a.free(location);
        const opts: PreparationOptions = .{ .archive_keyring = encrypted.key, .staging_dir = root };
        if (extra) {
            try std.testing.expectError(error.InvalidBackupManifest, stageInputRestoreBackupWithOptions(a, encrypted.archive, "target", "", location, opts));
            try std.testing.expect(!fileExists(io, location["file://".len..]));
        } else {
            var staged = try stageInputRestoreBackupWithOptions(a, encrypted.archive, "target", "", location, opts);
            defer staged.deinit(a);
            var stored = try backups_api.readManifest(a, location["file://".len..], "schema");
            defer stored.deinit(a);
            try std.testing.expectEqualStrings("target", stored.table_name);
            try std.testing.expectEqual(.schema_only, stored.content_policy);
            try std.testing.expectEqualStrings("", staged.snapshot_path);
            const report = try inspectInputJsonAlloc(a, encrypted.archive, null, .{ .archive_keyring = encrypted.key, .staging_dir = root });
            defer a.free(report);
            try std.testing.expect(std.mem.indexOf(u8, report, "\"scan_complete\":true") != null);
        }
    }
}

test "lite restore staging rejects unreferenced native blob bytes before extraction" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const input = try std.fs.path.join(alloc, &.{ root, "unused-blob.afb2" });
    defer alloc.free(input);
    const location = try std.fmt.allocPrint(alloc, "file://{s}/never-created", .{root});
    defer alloc.free(location);
    const first = "0000000000000000000000000000000000000000000000000000000000000000";
    const second = "1111111111111111111111111111111111111111111111111111111111111111";
    const encoded = try backup_bundle.encodeManifestAlloc(alloc, .{
        .representation = .native,
        .backup_id = "test",
        .table_name = "docs",
        .objects = &.{.{ .logical_path = "test-metadata.json", .role = "manifest", .size_bytes = 16, .sha256 = first }},
        .blobs = &.{
            .{ .sha256 = first, .logical_size_bytes = 16, .stored_size_bytes = 16 },
            .{ .sha256 = second, .logical_size_bytes = 4 * 1024 * 1024, .stored_size_bytes = 4 * 1024 * 1024 },
        },
    });
    defer alloc.free(encoded);
    {
        var file = try tmp.dir.createFile(io, "unused-blob.afb2", .{});
        defer file.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try backup_codec.writeHeaderTo(&writer.interface, .{
            .format_version = backup_codec.format_version,
            .flags = 0,
            .created_at_ns = 0,
            .backup_id = @splat(0),
            .table_count = 1,
            .shard_count = 1,
        });
        try backup_codec.writeBlockTo(&writer.interface, .bundle_manifest, encoded);
        // No payload/footer: the declared byte budget must reject the source
        // before extraction attempts to read either or creates a repository.
        try writer.end();
    }
    try std.testing.expectError(error.BackupExpansionLimitExceeded, stageInputRestoreBackupWithOptions(
        alloc,
        input,
        "docs",
        "test",
        location,
        .{ .max_prepared_bytes = 1024 * 1024 },
    ));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "never-created", .{}));
}

test "lite restore staging authenticates promotion scratch before publishing the pinned export" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const path = try std.fs.path.join(a, &.{ dir, "source.aflite" });
    defer a.free(path);
    const keys = try std.fs.path.join(a, &.{ dir, "keyring" });
    defer a.free(keys);
    const location = try std.fmt.allocPrint(a, "file://{s}/repository", .{dir});
    defer a.free(location);
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"source","keys":[{"id":"source","key":"abababababababababababababababababababababababababababababababab"}]}
    });
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = keys };
    {
        var lite = try LiteDb.openOrCreateWithOptions(a, path, .{ .file_key_provider = ring.provider() });
        defer lite.close();
        // Keep multiple pages after compression.
        const data = try a.alloc(u8, 256 * 1024);
        defer a.free(data);
        io.random(data);
        for (data) |*b| b.* = 'a' + b.* % 26;
        const json = try std.fmt.allocPrint(a, "{{\"body\":\"{s}\"}}", .{data});
        defer a.free(json);
        try lite.db.batch(.{ .writes = &.{.{ .key = "private", .value = json }} });
    }
    const opts: PreparationOptions = .{ .file_key_provider = ring.provider(), .staging_dir = dir };
    var limited = opts;
    limited.max_prepared_bytes = 128;
    try std.testing.expectError(error.BackupExpansionLimitExceeded, stageAfliteRestoreBackupWithOptions(a, path, "docs", "small", location, limited));
    {
        var lite = try LiteDb.openWithOptions(a, path, .query_readonly, .{ .file_key_provider = ring.provider() });
        defer lite.close();
        var scratch = try backup_codec.ArchiveScratch.create(a, io, dir);
        defer scratch.deinit();
        const pinned = try exportPromotion(a, &lite, &scratch, opts.max_prepared_bytes, opts.cancellation);
        const raw = scratch.fileForTest();
        try std.testing.expect(scratch.length > 128 * 1024);
        try std.testing.expectEqual(backup_codec.ArchiveScratch.diskLength(scratch.length), try raw.length(io));
        var header: [64]u8 = undefined;
        try std.testing.expectEqual(header.len, try raw.readPositionalAll(io, &header, 0));
        try std.testing.expect(!backup_codec.isAfbFormat(&header));
        header[0] ^= 1;
        try raw.writePositionalAll(io, &header, 0);
        try std.testing.expectError(error.AuthenticationFailed, stagePinnedPortable(a, io, pinned, null, "docs", "damaged", location, opts, null));
    }
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "repository", .{}));
    var staged = try stageAfliteRestoreBackupWithOptions(a, path, "docs", "accepted", location, opts);
    defer staged.deinit(a);
    const published = try tmp.dir.openFile(io, "repository/accepted.afb", .{});
    defer published.close(io);
    try portable_backup.validatePortableFileWithLimits(a, io, published, .{});
}

test "lite restore staging accepts aflite input for normal restore" {
    // Keep leak/safety checks without capturing every allocation/free stack.
    // Opt into tracing when diagnosing a failure.
    var no_stack_allocator: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(no_stack_allocator.deinit() == 0);
    const allocator = if (@import("antfly_platform").env.getenvBool("ANTFLY_TEST_ALLOCATOR_TRACES")) std.testing.allocator else no_stack_allocator.allocator();
    var work_profile = RestoreWorkProfile.init();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/normal-restore-src.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/normal-restore-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);

    const default_backup_id = try defaultBackupIdAlloc(allocator, src_path);
    defer allocator.free(default_backup_id);
    try std.testing.expectEqualStrings("lite-normal-restore-src", default_backup_id);

    const schema_json =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    const enrichment_json = "{\"name\":\"restore_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":256,\"chunk_overlap\":32}";
    const index_jsons = [_][]const u8{
        "{\"name\":\"restore_ft_body\",\"kind\":\"full_text\",\"config_json\":\"{}\"}",
        "{\"name\":\"restore_dense\",\"kind\":\"dense_vector\",\"config_json\":\"{\\\"field\\\":\\\"embedding\\\",\\\"dims\\\":2,\\\"metric\\\":\\\"l2_squared\\\",\\\"external\\\":true}\"}",
        "{\"name\":\"restore_sparse\",\"kind\":\"sparse_vector\",\"config_json\":\"{\\\"field\\\":\\\"sparse_embedding\\\",\\\"external\\\":true}\"}",
        "{\"name\":\"restore_graph\",\"kind\":\"graph\",\"config_json\":\"{}\"}",
    };

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        try source.db.setSchemaJson(allocator, schema_json);

        var enrichment = try std.json.parseFromSlice(db_types.EnrichmentConfig, allocator, enrichment_json, .{
            .ignore_unknown_fields = true,
        });
        defer enrichment.deinit();
        try source.db.addEnrichment(enrichment.value);

        for (index_jsons) |index_json| {
            var index = try std.json.parseFromSlice(db_types.IndexConfig, allocator, index_json, .{
                .ignore_unknown_fields = true,
            });
            defer index.deinit();
            try source.db.addIndex(index.value);
        }

        work_profile.mark(&source.db, "source-index-initialization");
        try source.db.batch(.{
            .writes = &.{
                .{
                    .key = "doc:restore:a",
                    .value = "{\"title\":\"restore alpha\",\"body\":\"direct aflite restore hybrid alpha\",\"_embeddings\":{\"restore_dense\":[1,0],\"restore_sparse\":{\"indices\":[7,42],\"values\":[1.5,0.5]}},\"_edges\":{\"restore_graph\":{\"links\":[{\"target\":\"doc:restore:c\",\"weight\":1.0}]}}}",
                },
                .{
                    .key = "doc:restore:b",
                    .value = "{\"title\":\"restore beta\",\"body\":\"direct aflite restore hybrid beta\",\"_embeddings\":{\"restore_dense\":[0,1],\"restore_sparse\":{\"indices\":[99],\"values\":[2.0]}}}",
                },
                .{
                    .key = "doc:restore:c",
                    .value = "{\"title\":\"restore graph target\"}",
                },
            },
            .sync_level = .full_index,
        });
        work_profile.mark(&source.db, "source-batch");
        try source.db.runUntilIdle();
        work_profile.mark(&source.db, "source-idle");
        try expectIdleMaintenanceDoesNotPublish(&source.db);
    }

    work_profile.markTime("source-close");
    var staged = try stageInputRestoreBackup(allocator, src_path, "docs", default_backup_id, location);
    defer staged.deinit(allocator);
    work_profile.markTime("export");

    try std.testing.expectEqualStrings(default_backup_id, staged.backup_id);
    try std.testing.expectEqualStrings(location, staged.location);
    try std.testing.expectEqualStrings("docs", staged.table_name);
    try std.testing.expectEqualStrings("lite-normal-restore-src.afb", staged.snapshot_path);

    var backup_location = try backups_api.openBackupLocation(allocator, location);
    defer backup_location.deinit(allocator);
    var manifest = try backups_api.readManifestFromLocation(allocator, &backup_location, default_backup_id);
    defer manifest.deinit(allocator);

    try std.testing.expectEqualStrings(schema_json, manifest.schema_json);
    try std.testing.expectEqualStrings("docs", manifest.table_name);
    try std.testing.expectEqualStrings(default_backup_id, manifest.backup_id);
    try std.testing.expectEqualStrings(staged.snapshot_path, manifest.shards[0].snapshot_path);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"restore_ft_body\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"restore_dense\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"restore_sparse\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"restore_graph\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"enrichments\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest.indexes_json, "\"restore_chunks_v1\"") != null);

    const afb_path = try std.fmt.allocPrint(allocator, "{s}/{s}.afb", .{ backup_root, default_backup_id });
    defer allocator.free(afb_path);
    const portable = try readFileAlloc(allocator, afb_path, max_afb_file_bytes);
    defer allocator.free(portable);
    try std.testing.expect(portable.len > 0);

    const restored_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/normal-restore-roundtrip.aflite", .{tmp.sub_path});
    defer allocator.free(restored_path);
    {
        var restored = try LiteDb.create(allocator, restored_path, true);
        defer restored.close();
        try populateUnpublishedLiteDb(allocator, &restored.db, portable);
        try expectIdleMaintenanceDoesNotPublish(&restored.db);

        const dense = try searchJson(
            allocator,
            &restored.db,
            "{\"embeddings\":{\"restore_dense\":[1,0]},\"indexes\":[\"restore_dense\"],\"limit\":1}",
        );
        defer allocator.free(dense);
        try std.testing.expect(std.mem.indexOf(u8, dense, "\"doc:restore:a\"") != null);

        const sparse = try searchJson(
            allocator,
            &restored.db,
            "{\"embeddings\":{\"restore_sparse\":{\"indices\":[7,42],\"values\":[1.5,0.5]}},\"indexes\":[\"restore_sparse\"],\"limit\":1}",
        );
        defer allocator.free(sparse);
        try std.testing.expect(std.mem.indexOf(u8, sparse, "\"doc:restore:a\"") != null);

        const graph = try searchJson(
            allocator,
            &restored.db,
            "{\"graph_queries\":{\"neighbors\":{\"index\":\"restore_graph\",\"traverse\":{\"start\":{\"keys\":[\"doc:restore:a\"]},\"edge_types\":[\"links\"],\"max_depth\":1}}},\"limit\":10}",
        );
        defer allocator.free(graph);
        try std.testing.expect(std.mem.indexOf(u8, graph, "\"doc:restore:c\"") != null);

        const hybrid = try searchJson(
            allocator,
            &restored.db,
            "{\"full_text_search\":{\"match\":{\"field\":\"body\",\"text\":\"hybrid alpha\"}},\"embeddings\":{\"restore_dense\":[1,0]},\"indexes\":[\"restore_dense\"],\"merge_config\":{\"strategy\":\"rrf\"},\"limit\":3}",
        );
        defer allocator.free(hybrid);
        try std.testing.expect(std.mem.indexOf(u8, hybrid, "\"doc:restore:a\"") != null);
    }
    // A live cut cached by the importer must not be the only reason
    // search succeeds. Reopen without workers or the ability to repair.
    var cold = try LiteDb.open(allocator, restored_path, .query_readonly);
    defer cold.close();
    const hits = try searchJson(
        allocator,
        &cold.db,
        "{\"embeddings\":{\"restore_dense\":[1,0]},\"indexes\":[\"restore_dense\"],\"limit\":1}",
    );
    defer allocator.free(hits);
    try std.testing.expect(std.mem.indexOf(u8, hits, "\"doc:restore:a\"") != null);
}

test "lite restore staging exports stable aflite data while writer has open transaction" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/normal-restore-active-writer.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const restored_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/normal-restore-active-writer-restored.aflite", .{tmp.sub_path});
    defer allocator.free(restored_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/normal-restore-active-writer-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);

    var source = try LiteDb.create(allocator, src_path, true);
    defer source.close();

    try source.db.batch(.{
        .writes = &.{.{
            .key = "doc:restore-committed",
            .value = "{\"title\":\"normal restore committed\"}",
        }},
        .sync_level = .write,
    });

    const txn_id: db_types.TxnId = .{ 0x6c, 0x69, 0x74, 0x65, 0x2d, 0x72, 0x65, 0x73, 0x74, 0x6f, 0x72, 0x65, 0x2d, 0, 0, 1 };
    _ = try source.db.beginTransactionWithId(txn_id, 7_000);
    try source.db.writeTransaction(txn_id, .{
        .writes = &.{.{
            .key = "doc:restore-pending",
            .value = "{\"title\":\"normal restore pending\"}",
        }},
    });

    var staged = try stageInputRestoreBackup(allocator, src_path, "docs", "active-writer", location);
    defer staged.deinit(allocator);
    try source.db.abortTransaction(txn_id, 7_001);

    try std.testing.expectEqualStrings("active-writer.afb", staged.snapshot_path);

    const afb_path = try std.fmt.allocPrint(allocator, "{s}/active-writer.afb", .{backup_root});
    defer allocator.free(afb_path);
    const portable = try readFileAlloc(allocator, afb_path, max_afb_file_bytes);
    defer allocator.free(portable);
    try portable_backup.validatePortable(allocator, portable);

    var restored = try LiteDb.create(allocator, restored_path, true);
    defer restored.close();
    try populateUnpublishedLiteDb(allocator, &restored.db, portable);

    var committed = (try restored.db.lookup(allocator, "doc:restore-committed", .{})) orelse return error.MissingRestoredCommittedDoc;
    defer committed.deinit(allocator);
    try std.testing.expect(std.mem.indexOf(u8, committed.json, "\"normal restore committed\"") != null);

    try std.testing.expectEqual(@as(?db_types.LookupResult, null), try restored.db.lookup(allocator, "doc:restore-pending", .{}));
}

test "lite portable backup roundtrips through normal table backup APIs" {
    // Keep leak/safety checks without capturing every allocation/free stack.
    // Opt into tracing when diagnosing a failure.
    var no_stack_allocator: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(no_stack_allocator.deinit() == 0);
    const allocator = if (@import("antfly_platform").env.getenvBool("ANTFLY_TEST_ALLOCATOR_TRACES")) std.testing.allocator else no_stack_allocator.allocator();
    var work_profile = RestoreWorkProfile.init();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const src_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/lite-normal-lite-src.aflite", .{tmp.sub_path});
    defer allocator.free(src_path);
    const normal_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/normal-middle-db", .{tmp.sub_path});
    defer allocator.free(normal_path);
    const restored_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/lite-normal-lite-restored.aflite", .{tmp.sub_path});
    defer allocator.free(restored_path);
    const cwd_tmp = try std.Io.Dir.cwd().realPathFileAlloc(io, ".zig-cache/tmp", allocator);
    defer allocator.free(cwd_tmp);
    const backup_root = try std.fmt.allocPrint(allocator, "{s}/{s}/lite-normal-lite-backups", .{ cwd_tmp, tmp.sub_path });
    defer allocator.free(backup_root);
    const location = try std.fmt.allocPrint(allocator, "file://{s}", .{backup_root});
    defer allocator.free(location);

    const schema_json: []const u8 =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    const enrichment_json: []const u8 = "{\"name\":\"roundtrip_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":128,\"chunk_overlap\":16}";
    const index_jsons = [_][]const u8{
        "{\"name\":\"roundtrip_ft_body\",\"kind\":\"full_text\",\"config_json\":\"{}\"}",
        "{\"name\":\"roundtrip_dense\",\"kind\":\"dense_vector\",\"config_json\":\"{\\\"field\\\":\\\"embedding\\\",\\\"dims\\\":2,\\\"metric\\\":\\\"l2_squared\\\",\\\"external\\\":true}\"}",
        "{\"name\":\"roundtrip_sparse\",\"kind\":\"sparse_vector\",\"config_json\":\"{\\\"field\\\":\\\"sparse_embedding\\\",\\\"external\\\":true}\"}",
        "{\"name\":\"roundtrip_graph\",\"kind\":\"graph\",\"config_json\":\"{}\"}",
    };

    {
        var source = try LiteDb.create(allocator, src_path, true);
        defer source.close();

        try source.db.setSchemaJson(allocator, schema_json);

        var enrichment = try std.json.parseFromSlice(db_types.EnrichmentConfig, allocator, enrichment_json, .{
            .ignore_unknown_fields = true,
        });
        defer enrichment.deinit();
        try source.db.addEnrichment(enrichment.value);

        for (index_jsons) |index_json| {
            var index = try std.json.parseFromSlice(db_types.IndexConfig, allocator, index_json, .{
                .ignore_unknown_fields = true,
            });
            defer index.deinit();
            try source.db.addIndex(index.value);
        }

        work_profile.mark(&source.db, "source-index-initialization");
        try source.db.batch(.{
            .writes = &.{
                .{
                    .key = "doc:roundtrip:a",
                    .value = "{\"title\":\"normal hop alpha\",\"body\":\"lite normal lite hybrid alpha\",\"_embeddings\":{\"roundtrip_dense\":[1,0],\"roundtrip_sparse\":{\"indices\":[7,42],\"values\":[1.5,0.5]}},\"_edges\":{\"roundtrip_graph\":{\"links\":[{\"target\":\"doc:roundtrip:c\",\"weight\":1.0}]}}}",
                },
                .{
                    .key = "doc:roundtrip:b",
                    .value = "{\"title\":\"normal hop beta\",\"body\":\"lite normal lite hybrid beta\",\"_embeddings\":{\"roundtrip_dense\":[0,1],\"roundtrip_sparse\":{\"indices\":[99],\"values\":[2.0]}}}",
                },
                .{
                    .key = "doc:roundtrip:c",
                    .value = "{\"title\":\"normal hop graph target\"}",
                },
            },
            .sync_level = .full_index,
        });
        work_profile.mark(&source.db, "source-batch");
        try source.db.runUntilIdle();
        work_profile.mark(&source.db, "source-idle");
        try expectIdleMaintenanceDoesNotPublish(&source.db);
    }

    work_profile.markTime("source-close");
    var staged = try stageInputRestoreBackup(allocator, src_path, "docs", "lite-normal-lite-in", location);
    defer staged.deinit(allocator);
    work_profile.markTime("export");

    var backup_location = try backups_api.openBackupLocation(allocator, location);
    defer backup_location.deinit(allocator);
    var lite_manifest = try backups_api.readManifestFromLocation(allocator, &backup_location, "lite-normal-lite-in");
    defer lite_manifest.deinit(allocator);
    try std.testing.expectEqualStrings(schema_json, lite_manifest.schema_json);
    try std.testing.expect(std.mem.indexOf(u8, lite_manifest.indexes_json, "\"roundtrip_dense\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, lite_manifest.indexes_json, "\"roundtrip_chunks_v1\"") != null);

    var normal_db = try db_mod.DB.open(allocator, normal_path, .{});
    defer normal_db.close();
    var normal_source = table_writes.BoundTableWriteSource.init("docs", &normal_db);
    _ = try normal_source.source().restoreTable(allocator, "docs", .{
        .backup_root = backup_root,
        .manifest = &lite_manifest,
        .artifact_backup_id = lite_manifest.backup_id,
        .source_location = location,
    });
    try std.testing.expectEqual(@as(?u64, 2), try db_mod.DB.loadDenseArtifactTargetCounter(allocator, normal_db.core.store, "roundtrip_dense"));
    const active = normal_db.core.index_manager.denseIndex("roundtrip_dense") orelse return error.MissingRestoredIndex;
    try std.testing.expectEqual(2, active.index.stats().active_count);
    // A successful restore must be queryable before any manual repair.
    {
        const dense = try searchJson(
            allocator,
            &normal_db,
            "{\"embeddings\":{\"roundtrip_dense\":[1,0]},\"indexes\":[\"roundtrip_dense\"],\"limit\":1}",
        );
        defer allocator.free(dense);
        try std.testing.expect(std.mem.indexOf(u8, dense, "\"doc:roundtrip:a\"") != null);
    }

    _ = try normal_db.replayGeneratedEnrichmentsFromStoredDocs(allocator);
    try normal_db.runUntilIdle();
    const normal_shards = (try normal_source.source().backupTable(allocator, "docs", .{
        .backup_root = backup_root,
        .backup_id = "lite-normal-lite-out",
        .format = .portable,
    })).?;
    defer freeBackupShards(allocator, normal_shards);
    try std.testing.expectEqual(@as(usize, 1), normal_shards.len);
    try std.testing.expectEqualStrings("lite-normal-lite-out.afb", normal_shards[0].snapshot_path);

    const table_schema_json = try allocator.dupe(u8, schema_json);
    defer allocator.free(table_schema_json);
    const table_indexes_json = try allocator.dupe(u8, lite_manifest.indexes_json);
    defer allocator.free(table_indexes_json);
    const table = tables_api.deriveTableRecord("docs", .{
        .schema_json = table_schema_json,
        .indexes_json = table_indexes_json,
    });
    var normal_manifest = try backups_api.createManifest(allocator, "lite-normal-lite-out", .portable, &table, normal_shards);
    defer normal_manifest.deinit(allocator);
    try std.testing.expectEqualStrings(schema_json, normal_manifest.schema_json);
    try std.testing.expect(std.mem.indexOf(u8, normal_manifest.indexes_json, "\"roundtrip_graph\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, normal_manifest.indexes_json, "\"roundtrip_chunks_v1\"") != null);

    const normal_afb_path = try std.fmt.allocPrint(allocator, "{s}/lite-normal-lite-out.afb", .{backup_root});
    defer allocator.free(normal_afb_path);
    const normal_portable = try readFileAlloc(allocator, normal_afb_path, max_afb_file_bytes);
    defer allocator.free(normal_portable);
    try portable_backup.validatePortable(allocator, normal_portable);

    {
        var restored = try LiteDb.create(allocator, restored_path, true);
        defer restored.close();

        try populateUnpublishedLiteDb(allocator, &restored.db, normal_portable);
        try std.testing.expectEqual(@as(?u64, 2), try db_mod.DB.loadDenseArtifactTargetCounter(allocator, restored.db.core.store, "roundtrip_dense"));

        const schema = (try restored.db.getSchemaJson(allocator)) orelse return error.MissingLiteSchemaJson;
        defer allocator.free(schema);
        try std.testing.expectEqualStrings(schema_json, schema);

        const indexes = try restored.db.listIndexes(allocator);
        defer db_types.freeIndexConfigs(allocator, indexes);
        // `restored` starts with the default full-text index from
        // `LiteDb.create`, and `populateUnpublishedLiteDb` additively layers
        // the portable backup's 4 indexes on top of it.
        try std.testing.expectEqual(@as(usize, 5), indexes.len);
        try std.testing.expect(indexNamed(indexes, full_text_index_defaults.default_full_text_index_name) != null);

        const enrichments = try restored.db.listEnrichments(allocator);
        defer db_types.freeEnrichmentConfigs(allocator, enrichments);
        try std.testing.expectEqual(@as(usize, 1), enrichments.len);
        try std.testing.expectEqualStrings("roundtrip_chunks_v1", enrichments[0].name);

        const dense = try searchJson(
            allocator,
            &restored.db,
            "{\"embeddings\":{\"roundtrip_dense\":[1,0]},\"indexes\":[\"roundtrip_dense\"],\"limit\":1}",
        );
        defer allocator.free(dense);
        try std.testing.expect(std.mem.indexOf(u8, dense, "\"doc:roundtrip:a\"") != null);

        const sparse = try searchJson(
            allocator,
            &restored.db,
            "{\"embeddings\":{\"roundtrip_sparse\":{\"indices\":[7,42],\"values\":[1.5,0.5]}},\"indexes\":[\"roundtrip_sparse\"],\"limit\":1}",
        );
        defer allocator.free(sparse);
        try std.testing.expect(std.mem.indexOf(u8, sparse, "\"doc:roundtrip:a\"") != null);

        const graph = try searchJson(
            allocator,
            &restored.db,
            "{\"graph_queries\":{\"neighbors\":{\"index\":\"roundtrip_graph\",\"traverse\":{\"start\":{\"keys\":[\"doc:roundtrip:a\"]},\"edge_types\":[\"links\"],\"max_depth\":1}}},\"limit\":10}",
        );
        defer allocator.free(graph);
        try std.testing.expect(std.mem.indexOf(u8, graph, "\"doc:roundtrip:c\"") != null);

        const hybrid = try searchJson(
            allocator,
            &restored.db,
            "{\"full_text_search\":{\"match\":{\"field\":\"body\",\"text\":\"hybrid alpha\"}},\"embeddings\":{\"roundtrip_dense\":[1,0]},\"indexes\":[\"roundtrip_dense\"],\"merge_config\":{\"strategy\":\"rrf\"},\"limit\":3}",
        );
        defer allocator.free(hybrid);
        try std.testing.expect(std.mem.indexOf(u8, hybrid, "\"doc:roundtrip:a\"") != null);
    }
}

// Optional test diagnostics; the production build has no profiling work.
const RestoreWorkProfile = @import("portable_restore.zig").RestoreWorkProfile;

fn expectIdleMaintenanceDoesNotPublish(db: *db_mod.DB) !void {
    const before = db.core.index_manager.snapshotLsmWriteStats();
    // One probe must report quiescence; do not hide extra work in another drain.
    try std.testing.expect(!try db.runLsmMaintenanceStep());
    const after = db.core.index_manager.snapshotLsmWriteStats();
    try std.testing.expectEqual(before.manifest_writes, after.manifest_writes);
    try std.testing.expectEqual(before.manifest_bytes, after.manifest_bytes);
}

const InspectionCounter = struct {
    blocks: usize = 0,
    documents: u64 = 0,

    fn visit(self: *@This(), kind: backup_codec.BlockType, payload: []const u8) !void {
        self.blocks += 1;
        if (kind == .document_batch) self.documents += try backup_codec.documentBatchEntryCount(payload);
    }
};

test "lite restore staging inspector validates AFB1 and enforces both budgets before callbacks" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const fixture = @embedFile("../testdata/cross_backend_v1.afb");
    var file = try tmp.dir.createFile(io, "input.afb2", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, fixture, 0);
    var counter: InspectionCounter = .{};
    const report = try portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_input_bytes = fixture.len }, &counter, InspectionCounter.visit);
    try std.testing.expectEqual(@as(u32, 1), report.format_version);
    try std.testing.expectEqual(@as(u64, fixture.len), report.size_bytes);
    try std.testing.expectEqual(@as(u64, 5), counter.documents);
    counter = .{};
    try std.testing.expectError(error.BackupInputLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_input_bytes = fixture.len - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = report.logical_bytes - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    const exact = try portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = report.logical_bytes }, &counter, InspectionCounter.visit);
    try std.testing.expectEqualSlices(u8, &report.fingerprint, &exact.fingerprint);
    counter = .{};
    try file.writePositionalAll(io, &.{fixture[fixture.len - 1] ^ 1}, fixture.len - 1);
    try std.testing.expectError(error.BlockCrcMismatch, portable_backup.inspectPortableFileBlocks(a, io, file, .{}, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
}

test "lite restore staging detects bytes and accepts afb2 without changing source" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const fixture = @embedFile("../testdata/cross_backend_v1.afb");
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    for ([_][]const u8{ "snapshot.afb2", "renamed.aflite", "untrusted-name.data" }) |name| {
        const location = try std.fmt.allocPrint(a, "file://{s}/prepared/{s}", .{ root, name });
        defer a.free(location);
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = fixture });
        const path = try std.fs.path.join(a, &.{ root, name });
        defer a.free(path);
        var staged = try stageInputRestoreBackup(a, path, "docs", "portable-test", location);
        defer staged.deinit(a);
        try std.testing.expectEqualStrings("portable-test.afb", staged.snapshot_path);
        const original = try tmp.dir.readFileAlloc(io, name, a, .limited(fixture.len + 1));
        defer a.free(original);
        try std.testing.expectEqualSlices(u8, fixture, original);
        const prepared_path = try std.fmt.allocPrint(a, "prepared/{s}/portable-test.afb", .{name});
        defer a.free(prepared_path);
        const prepared = try tmp.dir.readFileAlloc(io, prepared_path, a, .limited(fixture.len + 1));
        defer a.free(prepared);
        try std.testing.expectEqualSlices(u8, fixture, prepared);
    }
    const id = try defaultBackupIdAlloc(a, "snapshot.afb2");
    defer a.free(id);
    try std.testing.expectEqualStrings("lite-snapshot", id);
}

test "lite restore staging rejects limits before creating a repository" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "input.afb" });
    defer a.free(path);
    const location = try std.fmt.allocPrint(a, "file://{s}/never-created", .{root});
    defer a.free(location);
    const fixture = @embedFile("../testdata/cross_backend_v1.afb");
    try tmp.dir.writeFile(io, .{ .sub_path = "input.afb", .data = fixture });
    try std.testing.expectError(error.InvalidBackupId, stageInputRestoreBackupWithOptions(a, path, "docs", "../escape", location, .{}));
    try std.testing.expectError(error.BackupInputLimitExceeded, stageInputRestoreBackupWithOptions(a, path, "docs", "test", location, .{ .max_input_bytes = fixture.len - 1 }));
    try std.testing.expectError(error.BackupExpansionLimitExceeded, stageInputRestoreBackupWithOptions(a, path, "docs", "test", location, .{ .max_prepared_bytes = 1 }));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "never-created", .{}));
    const lite_path = try std.fs.path.join(a, &.{ root, "input.aflite" });
    defer a.free(lite_path);
    {
        var db = try LiteDb.create(a, lite_path, true);
        defer db.close();
        try db.db.batch(.{ .writes = &.{.{ .key = "one", .value = "{\"text\":\"preserved\"}" }} });
    }
    try std.testing.expectError(error.BackupExpansionLimitExceeded, stageInputRestoreBackupWithOptions(a, lite_path, "docs", "test", location, .{ .max_prepared_bytes = 1 }));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "never-created", .{}));
    var reopened = try LiteDb.open(a, lite_path, .query_readonly);
    defer reopened.close();
    var doc = (try reopened.db.lookup(a, "one", .{})) orelse return error.MissingDocument;
    defer doc.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, doc.json, "preserved") != null);
}

test "lite restore staging inspector bounds memory independently of archive length" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "large.afb", .{ .read = true });
    defer file.close(io);
    const text = try a.alloc(u8, 256 * 1024);
    defer a.free(text);
    @memset(text, 'a');
    text[0] = '"';
    text[text.len - 1] = '"';
    const payload = try backup_codec.encodeDocumentBatch(a, &.{.{ .key = "doc", .value = text, .value_flags = 0, .timestamp_ns = 0 }});
    defer a.free(payload);
    var buffer: [64 * 1024]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try backup_codec.writeHeaderTo(&writer.interface, .{
        .format_version = backup_codec.legacy_format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @splat(0),
        .table_count = 1,
        .shard_count = 1,
    });
    for (0..128) |_| try backup_codec.writeBlockTo(&writer.interface, .document_batch, payload);
    try writer.end();
    // Streaming inspection releases blocks and aligned parse metadata in
    // independent lifetimes. FixedBufferAllocator cannot reclaim alignment
    // gaps on free; cap live heap bytes rather than cumulative bump offsets.
    var bounded: @import("test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 2 * 1024 * 1024 };
    var counter: InspectionCounter = .{};
    const report = try portable_backup.inspectPortableFileBlocks(bounded.allocator(), io, file, .{}, &counter, InspectionCounter.visit);
    try std.testing.expect(report.size_bytes > 32 * 1024 * 1024);
    try std.testing.expectEqual(@as(u64, 128), counter.documents);
    try std.testing.expect(bounded.peak <= bounded.limit);
    try std.testing.expectEqual(@as(usize, 0), bounded.live);
}

test "lite restore staging inspector rejects a source changed by its visitor" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "input.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, @embedFile("../testdata/cross_backend_v1.afb"), 0);
    const Mutator = struct {
        file: std.Io.File,
        io: std.Io,
        fn visit(self: *@This(), _: backup_codec.BlockType, _: []const u8) !void {
            // Mutate bytes already consumed, without changing the file length.
            try self.file.writePositionalAll(self.io, "changed!", 16);
        }
    };
    var mutator: Mutator = .{ .file = file, .io = io };
    try std.testing.expectError(error.SourceFileChanged, portable_backup.inspectPortableFileBlocks(a, io, file, .{}, &mutator, Mutator.visit));
}

test "lite restore staging checks large u64 input sizes without allocating them" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "large.afb", .{ .read = true });
    defer file.close(io);
    const large_size: u64 = 26 * 1024 * 1024 * 1024;
    // Sparse length exercises >16 GiB arithmetic; this is not a qualified
    // large-database restore fixture and contains no valid backup payload.
    try file.setLength(io, large_size);
    try checkInputLimit(io, file, max_afb_file_bytes);
    try std.testing.expectError(error.BackupInputLimitExceeded, checkInputLimit(io, file, large_size - 1));
    var counter: InspectionCounter = .{};
    try std.testing.expectError(error.InvalidMagic, portable_backup.inspectPortableFileBlocks(a, io, file, .{}, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
}

test "lite restore staging locks archives before parsing their header" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const input = try std.fs.path.join(alloc, &.{ root, "busy.afb" });
    defer alloc.free(input);
    const location = try std.fmt.allocPrint(alloc, "file://{s}/never-created", .{root});
    defer alloc.free(location);
    var writer = try tmp.dir.createFile(io, "busy.afb", .{ .read = true, .lock = .exclusive });
    defer writer.close(io);
    const fixture = @embedFile("../testdata/cross_backend_v1.afb");
    try writer.writePositionalAll(io, fixture, 0);
    // Model a writer halfway through replacing the header. No header parsing
    // or budget admission may happen while that writer owns the archive.
    try writer.writePositionalAll(io, &.{fixture[16] ^ 1}, 16);
    try std.testing.expectError(error.WriterLocked, stageInputRestoreBackup(alloc, input, "docs", "test", location));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "never-created", .{}));
}

test "lite restore staging rejects same-size native source changes since admission" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var source = try tmp.dir.createFile(io, "changed.afb2", .{ .read = true });
    defer source.close(io);
    try source.writePositionalAll(io, "old archive", 0);
    // Make the generation change deterministic on coarse-timestamp filesystems.
    try source.setTimestamps(io, .{ .modify_timestamp = .{ .new = .fromNanoseconds(0) } });
    if (!try source.tryLock(io, .shared)) return error.WriterLocked;
    defer source.unlock(io);
    const admitted_stat = try source.stat(io);
    // Advisory locks cannot stop a noncooperating writer. Preserve the size
    // while replacing the generation the caller used for its admission.
    try source.writePositionalAll(io, "new archive", 0);
    const changed_stat = try source.stat(io);
    try std.testing.expectEqual(admitted_stat.size, changed_stat.size);
    try std.testing.expect(!backups_api.localArtifactStatsEqual(admitted_stat, changed_stat));
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const location = try std.fmt.allocPrint(alloc, "file://{s}/never-created", .{root});
    defer alloc.free(location);
    // Stale admission must be rejected before any payload decoding or output.
    const source_path = try tmp.dir.realPathFileAlloc(io, "changed.afb2", alloc);
    defer alloc.free(source_path);
    try std.testing.expectError(error.SourceFileChanged, stageFileBundleRestore(
        alloc,
        io,
        &.{
            .reader = backup_codec.FileReader.init(io, source, admitted_stat.size),
            .stat = admitted_stat,
            .path = source_path,
            .options = .{ .max_prepared_bytes = std.math.maxInt(u64) },
        },
        "docs",
        "test",
        location,
        .{ .representation = .native, .backup_id = "test", .table_name = "docs" },
    ));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "never-created", .{}));
}

test "lite restore staging scratch honors TMPDIR and TEMP" {
    if (comptime !builtin.link_libc or builtin.os.tag == .windows) return error.SkipZigTest;
    const Environment = struct {
        extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
        extern fn unsetenv(name: [*:0]const u8) c_int;
    };
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const env = @import("antfly_platform").env;
    const saved_tmpdir = if (env.getenv("TMPDIR")) |value| try alloc.dupeSentinel(u8, value, 0) else null;
    defer if (saved_tmpdir) |value| alloc.free(value);
    const saved_temp = if (env.getenv("TEMP")) |value| try alloc.dupeSentinel(u8, value, 0) else null;
    defer if (saved_temp) |value| alloc.free(value);
    defer {
        if (saved_tmpdir) |value| {
            _ = Environment.setenv("TMPDIR", value, 1);
        } else {
            _ = Environment.unsetenv("TMPDIR");
        }
        if (saved_temp) |value| {
            _ = Environment.setenv("TEMP", value, 1);
        } else {
            _ = Environment.unsetenv("TEMP");
        }
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(directory);
    const directory_z = try alloc.dupeSentinel(u8, directory, 0);
    defer alloc.free(directory_z);
    try std.testing.expectEqual(@as(c_int, 0), Environment.setenv("TMPDIR", directory_z, 1));
    try std.testing.expectEqual(@as(c_int, 0), Environment.setenv("TEMP", "/nonexistent-antfly-temp", 1));
    const portable = try temporaryPortablePath(alloc, io);
    defer alloc.free(portable);
    try std.testing.expectEqualStrings(directory, std.fs.path.dirname(portable).?);
    var file = try fs_paths.createFilePortable(io, portable, .{ .exclusive = true, .permissions = .fromMode(0o600) });
    file.close(io);
    try std.Io.Dir.cwd().deleteFile(io, portable);
    try std.testing.expectEqual(@as(c_int, 0), Environment.unsetenv("TMPDIR"));
    try std.testing.expectEqual(@as(c_int, 0), Environment.setenv("TEMP", directory_z, 1));
    const native = try temporaryPreparationPath(alloc, io, "antfly-afb2-", "");
    defer alloc.free(native);
    try std.testing.expectEqualStrings(directory, std.fs.path.dirname(native).?);
    try fs_paths.createDirPathPortable(io, native);
    try std.Io.Dir.cwd().deleteTree(io, native);
}

test "lite restore staging inspector refuses an active archive writer" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var writer = try tmp.dir.createFile(io, "busy.afb", .{ .read = true, .lock = .exclusive });
    defer writer.close(io);
    try writer.writePositionalAll(io, @embedFile("../testdata/cross_backend_v1.afb"), 0);
    var reader = try tmp.dir.openFile(io, "busy.afb", .{});
    defer reader.close(io);
    var counter: InspectionCounter = .{};
    try std.testing.expectError(error.WriterLocked, portable_backup.inspectPortableFileBlocks(a, io, reader, .{}, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
}

test "backup preflight Lite reports the authenticated envelope independently of the file cipher" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "protected.aflite" });
    defer a.free(path);
    const keys = try std.fs.path.join(a, &.{ root, "keys" });
    defer a.free(keys);
    const credentials =
        \\{"active":"current","keys":[{"id":"current","cipher":"aes256-gcm","key":"abababababababababababababababababababababababababababababababab"}]}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data = credentials });
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = keys };
    {
        var lite = try LiteDb.openOrCreateWithOptions(a, path, .{ .file_key_provider = ring.provider() });
        defer lite.close();
        try lite.db.batch(.{ .writes = &.{.{ .key = "row", .value = "{}" }} });
    }
    const json = try inspectInputJsonAlloc(a, path, null, .{ .file_keyring = keys, .staging_dir = root });
    defer a.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("completeness").?.object.get("scan_complete").?.bool);
    const evidence = parsed.value.object.get("source").?.object.get("file_protection").?.object;
    try std.testing.expectEqualStrings("current", evidence.get("wrapping_key_id").?.string);
    try std.testing.expectEqualStrings("aes256-gcm", evidence.get("envelope_cipher").?.string);
    try std.testing.expectEqualStrings("aes256-gcm", evidence.get("cipher").?.string);
    const descriptor = evidence.get("key_dependency").?.object;
    try std.testing.expectEqualStrings("file", descriptor.get("role").?.string);
    try std.testing.expectEqualStrings("antfly/lite-file-key/aes256-gcm/v1", descriptor.get("scope").?.string);
    try std.testing.expectEqualStrings(evidence.get("file_id").?.string, descriptor.get("member").?.string);
    try std.testing.expectEqualStrings("current", descriptor.get("key_reference").?.string);
    try std.testing.expectEqualStrings("aes256-gcm", descriptor.get("cipher").?.string);
    try std.testing.expect(descriptor.get("key_version").? == .null);
}

test "backup preflight Lite and portable inspect all records without changing source" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const lite_path = try std.fs.path.join(a, &.{ root, "source.aflite" });
    defer a.free(lite_path);
    const portable_path = try std.fs.path.join(a, &.{ root, "source.bin" });
    defer a.free(portable_path);
    {
        var lite = try LiteDb.createWithOptions(a, lite_path, true, .{ .fsync = false });
        defer lite.close();
        const key = try internal_keys.documentKeyAlloc(a, "last-document");
        defer a.free(key);
        try lite.db.core.store.put(key, "{\"body\":\"/private/incidental\"}");
        var file = try tmp.dir.createFile(io, "source.bin", .{});
        defer file.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try portable_backup.exportPortableToWriter(a, lite.db.core.store, &writer.interface);
        try writer.end();
    }
    for ([_][]const u8{ lite_path, portable_path }) |path| {
        var file = try openInputFile(io, path);
        defer file.close(io);
        const before = try file.stat(io);
        const digest = try preflightFileDigest(io, file, before.size, .{}, "");
        const json = try inspectInputJsonAlloc(a, path, null, .{});
        defer a.free(json);
        var p = try std.json.parseFromSlice(std.json.Value, a, json, .{});
        defer p.deinit();
        try std.testing.expect(p.value.object.get("completeness").?.object.get("scan_complete").?.bool);
        try std.testing.expectEqual(@as(i64, 1), p.value.object.get("inventory").?.object.get("documents").?.integer);
        try std.testing.expectEqualStrings(&digest, p.value.object.get("source").?.object.get("sha256").?.string);
        try std.testing.expect(backups_api.localArtifactStatsEqual(before, try file.stat(io)));
        try std.testing.expectEqualStrings(&digest, &try preflightFileDigest(io, file, before.size, .{}, ""));
        const limited = try inspectInputJsonAlloc(a, path, null, .{ .max_input_bytes = 1 });
        defer a.free(limited);
        try std.testing.expect(std.mem.indexOf(u8, limited, "limit_exceeded") != null);
        try std.testing.expect(std.mem.indexOf(u8, limited, "\"scan_complete\":false") != null);
    }
}

test "backup preflight Lite enumerates named embedded tables with isolated selectors and one expansion budget" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "multi.aflite" });
    defer a.free(path);
    {
        var backend = try lite_backend.Handle.openOrCreate(a, path, .{ .no_sync = true });
        defer backend.deinit();
        var write = try backend.native_runtime_store.?.beginWrite();
        errdefer write.abort();
        try write.put(embedded_catalog.key, "{\"next_id\":3,\"tables\":[{\"name\":\"later\",\"id\":2}]}");
        const key = try internal_keys.documentKeyAlloc(a, "root-row");
        defer a.free(key);
        try write.put(key, "{\"media\":\"file:///private/inert-root.pdf\"}");
        try write.commit();
        const namespace = try embedded_catalog.namespaceAlloc(a, 2);
        defer a.free(namespace);
        const table = try backend.runtimeStoreForNamespace(namespace);
        var named = try table.beginWrite();
        errdefer named.abort();
        const named_key = try internal_keys.documentKeyAlloc(a, "named-row");
        defer a.free(named_key);
        try named.put(named_key, "{\"media\":\"file:///private/active-named.pdf\"}");
        const enrichment_json = try @import("../db/catalog/enrichment_catalog.zig").serializeCatalog(a, &.{.{ .name = "reader", .kind = .asset, .source_field = "media", .producer_json = "{\"type\":\"reader\"}" }});
        defer a.free(enrichment_json);
        try named.put("\x00\x00__metadata__:enrichments", enrichment_json);
        try named.commit();
    }
    const destination = "{\"version\":1,\"configuration_id\":\"test\",\"requirements\":[]}";
    const json = try inspectInputJsonAlloc(a, path, destination, .{ .staging_dir = path });
    defer a.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    const report = parsed.value;
    if (!report.object.get("completeness").?.object.get("scan_complete").?.bool) std.debug.print("inspection report: {s}\n", .{json});
    try std.testing.expect(report.object.get("completeness").?.object.get("scan_complete").?.bool);
    try std.testing.expectEqual(@as(i64, 2), report.object.get("inventory").?.object.get("documents").?.integer);
    try std.testing.expectEqual(@as(i64, 2), report.object.get("inventory").?.object.get("shards").?.integer);
    try std.testing.expectEqualStrings("blocked", report.object.get("compatibility").?.object.get("verdict").?.string);
    try std.testing.expect(std.mem.indexOf(u8, json, "named-row") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "root-row") == null);
    // Measure each mounted table scan, then admit each individually while
    // refusing their aggregate. This catches resetting the budget per table.
    var backend = try lite_backend.Handle.open(a, path, .{ .read_only = true });
    defer backend.deinit();
    var report_scratch: preflight.Report = .{ .allocator = a };
    defer report_scratch.deinit();
    var stores = StoreInspection.init(a, io, .{}, &report_scratch);
    var root_store = try @import("../docstore.zig").DocStore.openRuntime(a, backend.native_runtime_store.?);
    defer root_store.close();
    const before = stores.remaining_expanded_bytes;
    try stores.inspect(&root_store, .{});
    const root_size = before - stores.remaining_expanded_bytes;
    const mid = stores.remaining_expanded_bytes;
    try stores.inspectNamespace(&backend, "embedded/tables/2", .{});
    const named_size = mid - stores.remaining_expanded_bytes;
    const limited = try inspectInputJsonAlloc(a, path, destination, .{ .max_expanded_bytes = @max(root_size, named_size) });
    defer a.free(limited);
    try std.testing.expect(std.mem.indexOf(u8, limited, "limit_exceeded") != null);
    const catalog_limited = try inspectInputJsonAlloc(a, path, destination, .{ .max_definitions = 1 });
    defer a.free(catalog_limited);
    try std.testing.expect(std.mem.indexOf(u8, catalog_limited, "limit_exceeded") != null);
}

fn encryptPreflightFixture(a: Allocator, io: std.Io, root: []const u8, input: []const u8) !struct { key: []u8, archive: []u8 } {
    const key = try std.fs.path.join(a, &.{ root, "preflight.key" });
    errdefer a.free(key);
    const archive = try std.fs.path.join(a, &.{ root, "inventory.afe" });
    errdefer a.free(archive);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = key, .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try @import("../../common/backup_files.zig").encrypt(a, io, input, archive, key);
    return .{ .key = key, .archive = archive };
}

/// Wrapping an archive changes only its transport evidence. A failed
/// inspection must expose no evidence, even for a well-formed envelope.
fn expectSamePreflightInventory(a: Allocator, plain: []const u8, encrypted: []const u8) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, encrypted, .{});
    defer parsed.deinit();
    const protection = parsed.value.object.getPtr("source").?.object.getPtr("archive_protection").?;
    if (parsed.value.object.get("completeness").?.object.get("scan_complete").?.bool) {
        const archive = protection.object;
        const descriptor = archive.get("key_dependency").?.object;
        try std.testing.expectEqualStrings("backup_stream", descriptor.get("role").?.string);
        try std.testing.expectEqualStrings("antfly/backup-stream-key/v1", descriptor.get("scope").?.string);
        try std.testing.expectEqualStrings("a", descriptor.get("key_reference").?.string);
        try std.testing.expectEqualStrings(archive.get("stream_id").?.string, descriptor.get("member").?.string);
        try std.testing.expectEqualStrings(archive.get("envelope_cipher").?.string, descriptor.get("cipher").?.string);
        protection.* = .null;
    } else try std.testing.expect(protection.* == .null);
    const normalized = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(normalized);
    try std.testing.expectEqualStrings(plain, normalized);
}

test "backup preflight encrypted positional inventory uses the embedded companion and no archive scratch" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const fixture = @embedFile("../testdata/v02-server/portable.afb");
    try tmp.dir.writeFile(io, .{ .sub_path = "source.afb", .data = fixture });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const plain = try tmp.dir.realPathFileAlloc(io, "source.afb", a);
    defer a.free(plain);
    const digest = preflight.hash(fixture);
    const companion_data: backups_api.TableBackupManifest = .{
        .format = .portable,
        .backup_id = "released",
        .table_name = "docs",
        .description = "",
        .schema_json = "{}",
        .read_schema_json = "{}",
        .indexes_json = "{}",
        .replication_sources_json = "[]",
        .shards = &.{.{ .group_id = group_ids.dataGroupIdFromHash(1), .start_key = "", .snapshot_path = "released.afb", .artifact_size_bytes = fixture.len, .artifact_sha256 = &digest }},
    };
    const companion = try std.json.Stringify.valueAlloc(a, companion_data, .{});
    defer a.free(companion);
    try tmp.dir.writeFile(io, .{ .sub_path = "source.afb.manifest.json", .data = companion });
    const baseline = try inspectInputJsonAlloc(a, plain, null, .{});
    defer a.free(baseline);
    try std.testing.expect(std.mem.indexOf(u8, baseline, "\"scan_complete\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, baseline, "unsupported_schema_migration") != null);
    const files = try encryptPreflightFixture(a, io, root, plain);
    defer a.free(files.archive);
    defer a.free(files.key);
    // The regular file makes any attempt to stage plaintext fail. A sidecar
    // beside the ciphertext must never override the authenticated manifest.
    try tmp.dir.writeFile(io, .{ .sub_path = "inventory.afe.manifest.json", .data = "invalid" });
    const opts: preflight.Options = .{ .archive_keyring = files.key, .staging_dir = files.key };
    const encrypted = try inspectInputJsonAlloc(a, files.archive, null, opts);
    defer a.free(encrypted);
    try expectSamePreflightInventory(a, baseline, encrypted);
    const file = try tmp.dir.openFile(io, "inventory.afe", .{ .mode = .read_write });
    defer file.close(io);
    const stat = try file.stat(io);
    try file.writePositionalAll(io, "x", stat.size);
    const corrupt = try inspectInputJsonAlloc(a, files.archive, null, opts);
    defer a.free(corrupt);
    try std.testing.expect(std.mem.indexOf(u8, corrupt, "encrypted_input_invalid") != null);
    try std.testing.expect(std.mem.indexOf(u8, corrupt, "\"scan_complete\":false") != null);
}

test "backup preflight plain and encrypted portable shards validate and publish without scratch" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const fixture = @embedFile("../testdata/v02-server/portable.afb");
    for ([_]bool{ false, true }) |damaged_later_shard| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(root);
        const source = try std.fs.path.join(a, &.{ root, "bundle.afb2" });
        defer a.free(source);
        const repo = try std.fs.path.join(a, &.{ root, "repository" });
        defer a.free(repo);
        const location = try std.fmt.allocPrint(a, "file://{s}", .{repo});
        defer a.free(location);
        var shards: [2]backups_api.ShardSnapshot = undefined;
        var files: [2]backup_bundle_io.PortableShardFile = undefined;
        var digests: [2]preflight.Digest = undefined;
        for (&shards, &files, &digests, [_][]const u8{ "a.afb", "z.afb" }, 0..) |*shard, *file, *digest, path, idx| {
            const data = if (damaged_later_shard and idx == 1) fixture[0 .. fixture.len - 1] else fixture;
            try tmp.dir.writeFile(io, .{ .sub_path = path, .data = data });
            digest.* = preflight.hash(data);
            file.* = .{ .path = path, .size = data.len, .digest = digest };
            shard.* = .{ .group_id = group_ids.dataGroupIdFromHash(idx + 1), .start_key = if (idx == 0) "" else "m", .end_key = if (idx == 0) "m" else null, .snapshot_path = path, .artifact_size_bytes = data.len, .artifact_sha256 = digest };
        }
        const table: backups_api.TableBackupManifest = .{ .format = .portable, .backup_id = "test", .table_name = "docs", .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &shards };
        const json = try std.json.Stringify.valueAlloc(a, table, .{});
        defer a.free(json);
        try tmp.dir.writeFile(io, .{ .sub_path = "test-metadata.json", .data = json });
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(json, &hash, .{});
        {
            const file = try tmp.dir.createFile(io, "bundle.afb2", .{});
            defer file.close(io);
            var buffer: [4096]u8 = undefined;
            var writer = file.writer(io, &buffer);
            try backup_bundle_io.packFilePathsToWriter(a, io, root, &.{}, &writer.interface, .{ .backup_id = "test", .table_name = "docs", .portable_shards = &files, .verified_manifest = .{ .path = "test-metadata.json", .sha256 = hash } });
            try writer.end();
        }
        const encrypted = try encryptPreflightFixture(a, io, root, source);
        defer a.free(encrypted.key);
        defer a.free(encrypted.archive);
        const clear = try inspectInputJsonAlloc(a, source, null, .{ .staging_dir = encrypted.key });
        defer a.free(clear);
        const observed = try inspectInputJsonAlloc(a, encrypted.archive, null, .{ .archive_keyring = encrypted.key, .staging_dir = encrypted.key });
        defer a.free(observed);
        try expectSamePreflightInventory(a, clear, observed);
        const opts: PreparationOptions = .{ .archive_keyring = encrypted.key, .staging_dir = encrypted.key };
        if (damaged_later_shard) {
            try std.testing.expect(std.mem.indexOf(u8, observed, "\"scan_complete\":false") != null);
            const expected = if (stageInputRestoreBackupWithOptions(a, source, "recovered", "test", location, .{ .staging_dir = encrypted.key })) |value| {
                var unexpected = value;
                unexpected.deinit(a);
                return error.TestUnexpectedResult;
            } else |err| err;
            try std.testing.expectError(expected, stageInputRestoreBackupWithOptions(a, encrypted.archive, "recovered", "test", location, opts));
            try std.testing.expect(!fileExists(io, repo));
        } else {
            try std.testing.expect(std.mem.indexOf(u8, observed, "\"scan_complete\":true") != null);
            var plain = try stageInputRestoreBackupWithOptions(a, source, "recovered", "test", location, .{ .staging_dir = encrypted.key });
            plain.deinit(a);
            try std.Io.Dir.cwd().deleteTree(io, repo);
            var recovered = try stageInputRestoreBackupWithOptions(a, encrypted.archive, "recovered", "test", location, opts);
            defer recovered.deinit(a);
            var manifest = try backups_api.readManifest(a, repo, "test");
            defer manifest.deinit(a);
            try std.testing.expectEqual(@as(usize, 2), manifest.shards.len);
            for (manifest.shards) |shard| {
                const path = try std.fs.path.join(a, &.{ repo, shard.snapshot_path });
                defer a.free(path);
                try backups_api.verifyShardArtifactIntegrity(a, io, .portable, path, &shard);
            }
        }
    }
}

test "backup preflight direct plaintext shard refuses changed or mismatched bytes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, "old", 0);
    try file.setTimestamps(io, .{ .modify_timestamp = .{ .new = .fromNanoseconds(0) } });
    const initial = try file.stat(io);
    var source = backup_codec.FileReader.init(io, file, initial.size);
    const shard: backups_api.ShardSnapshot = .{
        .group_id = group_ids.dataGroupIdFromHash(1),
        .start_key = "",
        .end_key = null,
        .snapshot_path = "shard.afb",
        .artifact_size_bytes = initial.size,
        .artifact_sha256 = &preflight.hash("old"),
    };
    var location: backups_api.BackupLocation = .{ .file = root };
    try file.writePositionalAll(io, "new", 0);
    try std.testing.expectError(error.SourceFileChanged, publishDirectPortableShard(a, io, &location, shard.snapshot_path, &source, source, initial, &shard, .none));
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, publishDirectPortableShard(a, io, &location, shard.snapshot_path, &source, source, try file.stat(io), &shard, .none));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, shard.snapshot_path, .{}));
}

test "backup preflight encrypted portable blob seeks across chunk boundaries and deduplicated paths" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "bundle.afb2" });
    defer a.free(path);
    const data = try a.alloc(u8, backup_bundle.native_chunk_target_bytes + 19);
    defer a.free(data);
    for (data, 0..) |*byte, n| byte.* = @truncate(n *% 37);
    const digest = preflight.hash(data);
    var empty_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash("", &empty_hash, .{});
    try tmp.dir.writeFile(io, .{ .sub_path = "test-metadata.json", .data = "" });
    var shards: [2]backup_bundle_io.PortableShardFile = undefined;
    for (&shards, [_][]const u8{ "first.afb", "last.afb" }) |*shard, name| {
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = data });
        shard.* = .{ .path = name, .size = data.len, .digest = &digest };
    }
    {
        const file = try tmp.dir.createFile(io, "bundle.afb2", .{});
        defer file.close(io);
        var buffer: [8192]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try backup_bundle_io.packFilePathsToWriter(a, io, root, &.{}, &writer.interface, .{ .backup_id = "test", .table_name = "docs", .portable_shards = &shards, .verified_manifest = .{ .path = "test-metadata.json", .sha256 = empty_hash } });
        try writer.end();
    }
    const files = try encryptPreflightFixture(a, io, root, path);
    defer a.free(files.key);
    defer a.free(files.archive);
    const fd = try openInputFile(io, files.archive);
    defer fd.close(io);
    var keys: @import("../../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = files.key };
    var mounted = try @import("../encrypted_backup.zig").IndexedFile.init(a, io, fd, keys.provider(), 16 << 20, 16 << 20);
    defer mounted.deinit();
    var index = try backup_bundle_io.FileBundleIndex.init(a, backup_codec.FileReader.initEncrypted(&mounted), 16 << 20, .none);
    defer index.deinit();
    try std.testing.expectEqual(@as(usize, 2), index.manifest.value.blobs.len);
    try std.testing.expectEqual(@as(usize, 2), index.anchors.items.len);
    var blob = try index.openBlob(&digest, data.len);
    defer blob.deinit();
    const reader = blob.reader();
    var dest: [91]u8 = undefined;
    for ([_]usize{ data.len - 1, 0, backup_bundle.native_chunk_target_bytes - 20, 5, data.len, data.len + 1 }) |off| {
        const count = try reader.readAt(&dest, off);
        try std.testing.expectEqual(@min(dest.len, data.len -| off), count);
        if (count > 0) try std.testing.expectEqualSlices(u8, data[off..][0..count], dest[0..count]);
        try std.testing.expect(blob.block == null);
    }
    // Replay using only a frame boundary, as for a compressed anchor or a
    // non-indexed short chunk. An unaligned read must cross both frames.
    var sparse_anchor = blob.anchors[0];
    sparse_anchor.plain_bytes = 0;
    blob.anchors = (&sparse_anchor)[0..1];
    const crossing = backup_bundle.native_chunk_target_bytes - 7;
    const n = try reader.readAt(&dest, crossing);
    try std.testing.expectEqualSlices(u8, data[crossing..], dest[0..n]);
    try std.testing.expect(blob.block != null);
    _ = try reader.readAt(&dest, 0);
    try std.testing.expectEqualSlices(u8, data[0..dest.len], &dest);
}

test "backup preflight native multishard scans later shards and table producers" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const bundle_path = try std.fs.path.join(a, &.{ root, "native.afb2" });
    defer a.free(bundle_path);
    var shards: [2]backups_api.ShardSnapshot = undefined;
    var initialized: usize = 0;
    defer for (shards[0..initialized]) |shard| {
        a.free(shard.snapshot_path);
        a.free(shard.artifact_sha256);
    };
    for (&shards, 0..) |*shard, i| {
        const path = try backups_api.shardSnapshotRelPath(a, "test", @intCast(i + 1));
        const absolute = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, path }, 0);
        defer a.free(absolute);
        {
            var store = try @import("../docstore.zig").DocStore.open(a, absolute, .{});
            defer store.close();
            const key = try internal_keys.documentKeyAlloc(a, if (i == 0) "a" else "z");
            defer a.free(key);
            try store.put(key, if (i == 0) "{\"media\":\"https://example.org/a.pdf\"}" else "{\"media\":\"file:///private/z.pdf\"}");
        }
        shard.* = .{ .group_id = @intCast(i + 1), .start_key = if (i == 0) "" else "m", .end_key = if (i == 0) "m" else null, .snapshot_path = path };
        try backups_api.populateShardArtifactIntegrity(a, io, .native, absolute, shard);
        initialized += 1;
    }
    const manifest: backups_api.TableBackupManifest = .{
        .format = .native,
        .backup_id = "test",
        .table_name = "docs",
        .description = "",
        .schema_json = "{}",
        .read_schema_json = "{}",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"${secret:replication.pg}\",\"postgres_table\":\"public.documents\"}]",
        .indexes_json = "{\"default\":{\"type\":\"embeddings\",\"field\":\"media\",\"dimension\":3,\"embedder\":{\"model\":\"mock\"}},\"enrichments\":[{\"name\":\"pdf\",\"kind\":\"asset\",\"field\":\"media\",\"producer\":{\"type\":\"reader\"}}]}",
        .shards = &shards,
    };
    try backups_api.writeManifest(a, root, &manifest);
    {
        var file = try tmp.dir.createFile(io, "native.afb2", .{});
        defer file.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try backup_bundle_io.packNativePathsToWriter(a, io, root, &.{ "test-metadata.json", shards[0].snapshot_path, shards[1].snapshot_path }, &writer.interface, .{ .backup_id = "test", .table_name = "docs" });
        try writer.end();
    }
    const json = try inspectInputJsonAlloc(a, bundle_path, null, .{ .staging_dir = bundle_path });
    defer a.free(json);
    const encrypted = try encryptPreflightFixture(a, io, root, bundle_path);
    defer a.free(encrypted.archive);
    defer a.free(encrypted.key);
    const encrypted_json = try inspectInputJsonAlloc(a, encrypted.archive, null, .{ .archive_keyring = encrypted.key, .staging_dir = bundle_path });
    defer a.free(encrypted_json);
    try expectSamePreflightInventory(a, json, encrypted_json);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("completeness").?.object.get("scan_complete").?.bool);
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("inventory").?.object.get("documents").?.integer);
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("inventory").?.object.get("shards").?.integer);
    try std.testing.expect(std.mem.indexOf(u8, json, "source_local") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"kind\":\"model\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"kind\":\"replication_source\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "replication.pg") == null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"document_id\":\"z\"") != null);

    const compatibility = parsed.value.object.get("compatibility").?.object;
    try std.testing.expectEqualStrings("blocked", compatibility.get("verdict").?.string);
    try std.testing.expectEqualStrings("unsupported_schema_migration", compatibility.get("restore_blocker").?.string);
    const target = try std.fs.path.join(a, &.{ root, "migration-blocked" });
    defer a.free(target);
    const location = try std.fmt.allocPrint(a, "file://{s}", .{target});
    defer a.free(location);
    if (comptime builtin.link_libc and builtin.os.tag != .windows) {
        const Environment = struct {
            extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
            extern fn unsetenv(name: [*:0]const u8) c_int;
        };
        const env = @import("antfly_platform").env;
        const saved = if (env.getenv("TMPDIR")) |value| try a.dupeSentinel(u8, value, 0) else null;
        defer if (saved) |value| a.free(value);
        defer {
            if (saved) |value| {
                _ = Environment.setenv("TMPDIR", value, 1);
            } else {
                _ = Environment.unsetenv("TMPDIR");
            }
        }
        // The archive is a regular file, so it cannot hold scratch output.
        const unavailable = try a.dupeSentinel(u8, bundle_path, 0);
        defer a.free(unavailable);
        try std.testing.expectEqual(@as(c_int, 0), Environment.setenv("TMPDIR", unavailable, 1));
        try std.testing.expectError(error.UnsupportedBackupMigrationState, stageInputRestoreBackup(a, bundle_path, "restored", "", location));
    }
    try std.testing.expectError(error.UnsupportedBackupMigrationState, stageInputRestoreBackup(a, bundle_path, "restored", "", location));
    try std.testing.expectError(error.UnsupportedBackupMigrationState, stageInputRestoreBackupWithOptions(a, encrypted.archive, "restored", "", location, .{
        .archive_keyring = encrypted.key,
        .staging_dir = bundle_path,
    }));
    try std.testing.expect(!fileExists(io, target));
}

test "backup preflight AFB1 corruption cancellation and missing capabilities cannot certify" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "fixture.data" });
    defer a.free(path);
    const bytes = @embedFile("../testdata/cross_backend_v1.afb");
    var file = try tmp.dir.createFile(io, "fixture.data", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, bytes, 0);
    const json = try inspectInputJsonAlloc(a, path, null, .{});
    defer a.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("completeness").?.object.get("scan_complete").?.bool);
    try std.testing.expectEqual(@as(i64, 5), parsed.value.object.get("inventory").?.object.get("documents").?.integer);
    try std.testing.expectEqualStrings("unknown", parsed.value.object.get("compatibility").?.object.get("verdict").?.string);
    var cancelled = std.atomic.Value(bool).init(true);
    const stopped = try inspectInputJsonAlloc(a, path, null, .{ .cancellation = .fromAtomic(&cancelled) });
    defer a.free(stopped);
    try std.testing.expect(std.mem.indexOf(u8, stopped, "cancelled") != null);
    try file.writePositionalAll(io, &.{bytes[bytes.len - 1] ^ 1}, bytes.len - 1);
    const corrupt = try inspectInputJsonAlloc(a, path, "{\"version\":1,\"configuration_id\":\"test\"}", .{});
    defer a.free(corrupt);
    try std.testing.expect(std.mem.indexOf(u8, corrupt, "\"scan_complete\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, corrupt, "\"verdict\":\"compatible\"") == null);
}

test "backup preflight relational rows use archived schema for active media fields" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/lsm", .{root}, 0);
    defer a.free(source);
    const path = try std.fs.path.join(a, &.{ root, "relational.afb2" });
    defer a.free(path);
    const schema_json = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"media\":{\"type\":\"keyword\"}},\"required\":[\"media\"],\"additionalProperties\":false}}}}";
    var schema = try @import("../../schema/mod.zig").parseValidatedTableSchema(a, schema_json);
    defer schema.deinit(a);
    const runtime = try @import("../../schema/mod.zig").deriveRuntimeTableSchema(a, schema);
    defer @import("../schema.zig").freeSchema(a, runtime);
    const encoded = try @import("../schema.zig").serializeSchema(a, runtime);
    defer a.free(encoded);
    const row = try @import("../db/relational/rows/store.zig").encodeValueForSchemaAlloc(a, "{\"media\":\"http://[0:0:0:0:0:0:0:1]:8888/source\"}", runtime);
    defer a.free(row);
    const key = try internal_keys.relationalRowKeyAlloc(a, "row:late");
    defer a.free(key);
    {
        var store = try @import("../docstore.zig").DocStore.open(a, source, .{});
        defer store.close();
        try store.putBatch(&.{
            .{ .key = key, .value = row },
            .{ .key = "\x00\x00__metadata__:schema", .value = encoded },
            .{ .key = "\x00\x00__metadata__:schema_v1", .value = encoded },
            .{ .key = "\x00\x00__metadata__:schema_json", .value = schema_json },
            .{ .key = "\x00\x00__metadata__:enrichments", .value = "[{\"name\":\"pdf\",\"kind\":\"asset\",\"source_field\":\"media\",\"producer_json\":\"{\\\"type\\\":\\\"reader\\\"}\"}]" },
        }, &.{});
        var file = try tmp.dir.createFile(io, "relational.afb2", .{});
        defer file.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try portable_backup.exportPortableToWriter(a, &store, &writer.interface);
        try writer.end();
    }
    const json = try inspectInputJsonAlloc(a, path, null, .{});
    defer a.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"scan_complete\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "source_local") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "row:late") != null);
    const limited = try inspectInputJsonAlloc(a, path, null, .{ .max_document_bytes = 1 });
    defer a.free(limited);
    try std.testing.expect(std.mem.indexOf(u8, limited, "\"failure_code\":\"limit_exceeded\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, limited, "\"scan_complete\":false") != null);
}

test "backup preflight document decompression respects expanded byte limit" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const compressed = "\x28\xb5\x2f\xfd\x04\x58\x94\x00\x00\x50\x7b\x22\x62\x6f\x64\x79\x22\x3a\x22\x61\x01\x00\xf3\xff\x39\x40\x02\x02\x00\x10\x61\x59\x00\x00\x61\x61\x61\x61\x61\x61\x61\x61\x61\x22\x7d\x14\x68\xf4\x0a";
    const decoded = try backup_codec.decompressZstd(a, compressed);
    defer a.free(decoded);
    try std.testing.expectEqual(@as(usize, 262155), decoded.len);
    var archive: std.ArrayListUnmanaged(u8) = .empty;
    defer archive.deinit(a);
    try backup_codec.writeHeader(&archive, a, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
    const payload = try backup_codec.encodeDocumentBatch(a, &.{.{ .key = "doc", .value_flags = backup_codec.doc_value_flag_compressed, .value = compressed, .timestamp_ns = 0 }});
    defer a.free(payload);
    try backup_codec.writeBlock(&archive, a, .document_batch, payload);
    // This proves the input itself is accepted by the shared restore reader.
    try portable_backup.validatePortable(a, archive.items);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "compressed.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, archive.items, 0);
    const path = try tmp.dir.realPathFileAlloc(io, "compressed.afb", a);
    defer a.free(path);
    const json = try inspectInputJsonAlloc(a, path, "{\"version\":1,\"configuration_id\":\"empty\"}", .{ .max_expanded_bytes = 4096 });
    defer a.free(json);

    try std.testing.expect(std.mem.indexOf(u8, json, "limit_exceeded") != null);
    var counter: InspectionCounter = .{};
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = 4096 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    const inspected = try portable_backup.inspectPortableFileBlocks(a, io, file, .{}, &counter, InspectionCounter.visit);
    try std.testing.expect(inspected.logical_bytes >= decoded.len);
    counter = .{};
    _ = try portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = inspected.logical_bytes }, &counter, InspectionCounter.visit);
    try std.testing.expectEqual(@as(u64, 1), counter.documents);
    counter = .{};
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = inspected.logical_bytes - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    const document_limited = try inspectInputJsonAlloc(a, path, null, .{ .max_document_bytes = 4096 });
    defer a.free(document_limited);
    try std.testing.expect(std.mem.indexOf(u8, document_limited, "\"failure_code\":\"limit_exceeded\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, document_limited, "\"scan_complete\":false") != null);

    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const encrypted = try encryptPreflightFixture(a, io, root, path);
    defer a.free(encrypted.key);
    defer a.free(encrypted.archive);
    const sealed = try openInputFile(io, encrypted.archive);
    defer sealed.close(io);
    const Keyring = @import("../../common/secret_keyring.zig").Keyring;
    var keys: Keyring = .{ .alloc = a, .io = io, .path = encrypted.key };
    var pinned = try @import("../encrypted_backup.zig").IndexedFile.init(a, io, sealed, keys.provider(), 1 << 20, 1 << 20);
    defer pinned.deinit();

    counter = .{};
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectEncryptedPortableBlocks(a, &pinned, .{ .max_logical_bytes = inspected.logical_bytes - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectEncryptedPortableBlocks(a, &pinned, .{ .max_document_bytes = decoded.len - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    const sealed_inspection = try portable_backup.inspectEncryptedPortableBlocks(a, &pinned, .{ .max_logical_bytes = inspected.logical_bytes }, &counter, InspectionCounter.visit);
    try std.testing.expectEqual(inspected.logical_bytes, sealed_inspection.logical_bytes);
    try std.testing.expectEqual(inspected.fingerprint, sealed_inspection.fingerprint);
    try std.testing.expectEqual(@as(u64, 1), counter.documents);

    // The visitor runs after expansion admission. A writer that ignores the
    // shared lock still must prevent a successful inspection of this source.
    const Mutator = struct {
        file: std.Io.File,
        io: std.Io,

        fn visit(self: *@This(), kind: backup_codec.BlockType, _: []const u8) !void {
            if (kind != .document_batch) return;
            const size = (try self.file.stat(self.io)).size;
            var last: [1]u8 = undefined;
            try std.testing.expectEqual(@as(usize, 1), try self.file.readPositionalAll(self.io, &last, size - 1));
            last[0] ^= 1;
            try self.file.writePositionalAll(self.io, &last, size - 1);
        }
    };
    const writable = try std.Io.Dir.openFileAbsolute(io, encrypted.archive, .{ .mode = .read_write });
    defer writable.close(io);
    var mutator: Mutator = .{ .file = writable, .io = io };
    try std.testing.expectError(error.SourceFileChanged, portable_backup.inspectEncryptedPortableBlocks(a, &pinned, .{ .max_logical_bytes = inspected.logical_bytes }, &mutator, Mutator.visit));
}

test "backup preflight bounds outer expansion before allocation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    // Stream-compressed DocumentBatch: one doc with {"body":"<32 MiB of a>"}.
    // The Zstd frame has no declared content size, so admission must bound
    // decoder output rather than relying on a frame-header size check.
    const compressed = "\x28\xb5\x2f\xfd\x04\x58\x14\x01\x00\xd0\x01\x00\x00\x00\x03\x00\x00\x00\x64\x6f\x63\x00\x0b\x00\x00\x02\x7b\x22\x62\x6f\x64\x79\x22\x3a\x22\x61\x01\x00\x8e\xff\xe7\x60\x0c\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x44\x00\x00\x00\x01\x00\xfd\xff\xcd\x0b\x10\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x44\x00\x00\x00\x01\x00\xfd\xff\xcd\x0b\x10\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x44\x00\x00\x00\x01\x00\xfd\xff\xcd\x0b\x10\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x02\x00\x10\x61\x85\x00\x00\x50\x22\x7d\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x5d\x0a\x10\xef\xb6\x4c\xc8";
    const decoded_size = 33554467;
    var archive: std.ArrayListUnmanaged(u8) = .empty;
    defer archive.deinit(a);
    try backup_codec.writeHeader(&archive, a, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
    var envelope: [6]u8 = undefined;
    envelope[0] = @backingInt(backup_codec.BlockType.document_batch);
    envelope[1] = backup_codec.block_flag_compressed;
    std.mem.writeInt(u32, envelope[2..6], compressed.len, .little);
    const Crc = @import("antfly_hash").Crc32;
    var crc = Crc.init();
    crc.update(&envelope);
    crc.update(compressed);
    try archive.appendSlice(a, &envelope);
    try archive.appendSlice(a, compressed);
    var checksum: [4]u8 = undefined;
    std.mem.writeInt(u32, &checksum, crc.final(), .little);
    try archive.appendSlice(a, &checksum);
    try portable_backup.validatePortable(a, archive.items);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "outer.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, archive.items, 0);
    const memory = try a.alloc(u8, 16 * 1024 * 1024);
    defer a.free(memory);
    var bounded = std.heap.FixedBufferAllocator.init(memory);
    var counter: InspectionCounter = .{};
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(bounded.allocator(), io, file, .{ .max_logical_bytes = 4096 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    _ = try portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = decoded_size }, &counter, InspectionCounter.visit);
    try std.testing.expectEqual(@as(u64, 1), counter.documents);
    counter = .{};
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_logical_bytes = decoded_size - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    var slice = backup_codec.SliceReader.init(archive.items);
    _ = try slice.readHeader();
    try std.testing.expectError(error.BackupExpansionLimitExceeded, slice.readBlockLimited(a, 4096));
}

test "backup preflight metadata admission precedes validation and permits bounded aggregate batches" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const value = try a.alloc(u8, 64 * 1024);
    defer a.free(value);
    @memset(value, ' ');
    value[0] = '[';
    value[value.len - 1] = ']';
    const payload = try backup_codec.encodeKeyValueBatch(a, &.{
        .{ .key = "\x00\x00__metadata__:enrichments", .value = value },
        .{ .key = "\x00\x00__metadata__:resolvers", .value = value },
    });
    defer a.free(payload);
    var archive: std.ArrayListUnmanaged(u8) = .empty;
    defer archive.deinit(a);
    try backup_codec.writeHeader(&archive, a, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
    try backup_codec.writeBlock(&archive, a, .metadata_batch, payload);
    try portable_backup.validatePortable(a, archive.items);
    var file = try tmp.dir.createFile(io, "metadata.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, archive.items, 0);
    var counter: InspectionCounter = .{};
    try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_metadata_bytes = value.len - 1 }, &counter, InspectionCounter.visit));
    try std.testing.expectEqual(@as(usize, 0), counter.blocks);
    _ = try portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_metadata_bytes = value.len }, &counter, InspectionCounter.visit);
    try std.testing.expectEqual(@as(usize, 1), counter.blocks);
    const path = try tmp.dir.realPathFileAlloc(io, "metadata.afb", a);
    defer a.free(path);
    const limited = try inspectInputJsonAlloc(a, path, null, .{ .max_metadata_bytes = value.len - 1 });
    defer a.free(limited);
    try std.testing.expect(std.mem.indexOf(u8, limited, "\"failure_code\":\"limit_exceeded\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, limited, "\"scan_complete\":false") != null);
    const admitted = try inspectInputJsonAlloc(a, path, "{\"version\":1,\"configuration_id\":\"empty\"}", .{ .max_metadata_bytes = value.len });
    defer a.free(admitted);
    try std.testing.expect(std.mem.indexOf(u8, admitted, "\"scan_complete\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, admitted, "\"compatibility\":{\"verdict\":\"compatible\"") != null);
}

test "backup preflight artifact document admission precedes validation with exact record limits" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const doc = try a.dupe(u8, "doc");
    defer a.free(doc);
    const doc2 = try a.dupe(u8, "doc2");
    defer a.free(doc2);
    const name = try a.dupe(u8, "retained");
    defer a.free(name);
    const value = try a.alloc(u8, 8192);
    defer a.free(value);
    @memset(value, 'a');
    const prefix = "{\"text\":\"";
    @memcpy(value[0..prefix.len], prefix);
    @memcpy(value[value.len - 2 ..], "\"}");
    for ([_]db_types.ArtifactKind{ .asset, .chunk }) |kind| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const key = try @import("../db/artifact_ids.zig").artifactPublicIdAlloc(a, .{ .document_id = doc, .name = name, .kind = kind, .chunk_id = if (kind == .chunk) 1 else null });
        defer a.free(key);
        const key2 = try @import("../db/artifact_ids.zig").artifactPublicIdAlloc(a, .{ .document_id = doc2, .name = name, .kind = kind, .chunk_id = if (kind == .chunk) 1 else null });
        defer a.free(key2);
        const payload = try backup_codec.encodeKeyValueBatch(a, &.{ .{ .key = key, .value = value }, .{ .key = key2, .value = value } });
        defer a.free(payload);
        var archive: std.ArrayListUnmanaged(u8) = .empty;
        defer archive.deinit(a);
        try backup_codec.writeHeader(&archive, a, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
        try backup_codec.writeBlock(&archive, a, if (kind == .chunk) .chunk_batch else .artifact_batch, payload);
        try portable_backup.validatePortable(a, archive.items);
        var file = try tmp.dir.createFile(io, "artifacts.afb", .{ .read = true });
        defer file.close(io);
        try file.writePositionalAll(io, archive.items, 0);
        var counter: InspectionCounter = .{};
        try std.testing.expectError(error.BackupExpansionLimitExceeded, portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_document_bytes = value.len - 1 }, &counter, InspectionCounter.visit));
        try std.testing.expectEqual(@as(usize, 0), counter.blocks);
        _ = try portable_backup.inspectPortableFileBlocks(a, io, file, .{ .max_document_bytes = value.len }, &counter, InspectionCounter.visit);
        try std.testing.expectEqual(@as(usize, 1), counter.blocks);
        const path = try tmp.dir.realPathFileAlloc(io, "artifacts.afb", a);
        defer a.free(path);
        const limited = try inspectInputJsonAlloc(a, path, null, .{ .max_document_bytes = value.len - 1 });
        defer a.free(limited);
        try std.testing.expect(std.mem.indexOf(u8, limited, "\"failure_code\":\"limit_exceeded\"") != null);
        const admitted = try inspectInputJsonAlloc(a, path, "{\"version\":1,\"configuration_id\":\"empty\"}", .{ .max_document_bytes = value.len });
        defer a.free(admitted);
        try std.testing.expect(std.mem.indexOf(u8, admitted, "\"scan_complete\":true") != null);
        try std.testing.expect(std.mem.indexOf(u8, admitted, "\"compatibility\":{\"verdict\":\"compatible\"") != null);
    }
}

test "backup preflight document limit preserves authored vector artifact validation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const doc = try a.dupe(u8, "doc");
    defer a.free(doc);
    const name = try a.dupe(u8, "vectors");
    defer a.free(name);
    const key = try @import("../db/artifact_ids.zig").artifactPublicIdAlloc(a, .{ .document_id = doc, .name = name, .kind = .embedding });
    defer a.free(key);
    const value = try @import("../db/enrichment/artifact_codec.zig").encodeAuthoredDenseEmbeddingAlloc(a, &.{ 1, 2 });
    defer a.free(value);
    const payload = try backup_codec.encodeKeyValueBatch(a, &.{.{ .key = key, .value = value }});
    defer a.free(payload);
    var archive: std.ArrayListUnmanaged(u8) = .empty;
    defer archive.deinit(a);
    try backup_codec.writeHeader(&archive, a, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
    try backup_codec.writeBlock(&archive, a, .artifact_batch, payload);
    try portable_backup.validatePortable(a, archive.items);
    var file = try tmp.dir.createFile(io, "vector.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, archive.items, 0);
    const path = try tmp.dir.realPathFileAlloc(io, "vector.afb", a);
    defer a.free(path);
    const json = try inspectInputJsonAlloc(a, path, null, .{ .max_document_bytes = 1 });
    defer a.free(json);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"scan_complete\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "\"kind\":\"model\"") != null);
}

test "lite restore staging refuses binary-only or mismatched schemas before ownership transfer" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/typed-schema.aflite", .{tmp.sub_path});
    defer a.free(path);
    var lite = try LiteDb.create(a, path, true);
    defer lite.close();
    try lite.db.setSchema(.{ .version = 1, .ttl_duration_ns = 1_000_000_000 });
    try std.testing.expectError(error.UnsupportedEmbeddedLiteSchema, embeddedTableDefinition(a, lite.backend.native_runtime_store.?));
    try lite.backend.requireEmbeddedCatalogOwnership();
    try std.testing.expect(!lite.backend.hasStandaloneRootAdoption());
    try std.testing.expect(!try lite.backend.isStandaloneArtifact());

    // Refusal leaves the supported repair path available to the embedded owner.
    const public = "{\"version\":2,\"default_type\":\"doc\",\"ttl_duration\":\"1s\"}";
    try lite.db.setSchemaJson(a, public);
    var definition = try embeddedTableDefinition(a, lite.backend.native_runtime_store.?);
    defer definition.deinit(a);
    try std.testing.expectEqualStrings(public, definition.schema_json.?);
    {
        var write = try lite.backend.native_runtime_store.?.beginWrite();
        errdefer write.abort();
        try write.put("\x00\x00__metadata__:schema_json", "{\"version\":3}");
        try write.commit();
    }
    try std.testing.expectError(error.InvalidEmbeddedLiteSchema, embeddedTableDefinition(a, lite.backend.native_runtime_store.?));
    try lite.backend.requireEmbeddedCatalogOwnership();
    try std.testing.expect(!lite.backend.hasStandaloneRootAdoption());
}

test "lite restore staging standalone adoption preserves full text incarnation and rejects unsupported catalogs" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog-contract.aflite", .{tmp.sub_path});
    defer a.free(path);
    var lite = try LiteDb.create(a, path, true);
    defer lite.close();
    try lite.db.setSchemaJson(a, tables_api.default_schema_json);
    const full_text = "{\"body\":{\"kind\":\"full_text\",\"config_json\":\"{\\\"field\\\":\\\"body\\\"}\",\"coverage_generation\":42}}";
    {
        var txn = try lite.backend.native_runtime_store.?.beginWrite();
        errdefer txn.abort();
        try txn.put("\x00\x00__metadata__:indexes", full_text);
        try txn.commit();
    }
    {
        var definition = try embeddedTableDefinition(a, lite.backend.native_runtime_store.?);
        defer definition.deinit(a);
        try std.testing.expectEqualStrings(tables_api.default_schema_json, definition.schema_json.?);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, definition.indexes_json.?, .{});
        defer parsed.deinit();
        const index = parsed.value.object.get("body").?.object;
        try std.testing.expectEqualStrings("full_text", index.get("type").?.string);
        try std.testing.expectEqualStrings("body", index.get("field").?.string);
        try std.testing.expectEqual(@as(i64, 42), index.get("_index_incarnation").?.integer);
    }
    for ([_][]const u8{ "dense_vector", "sparse_vector", "graph", "algebraic" }) |kind| {
        const raw = try std.fmt.allocPrint(a, "{{\"other\":{{\"kind\":\"{s}\",\"config_json\":\"{{}}\"}}}}", .{kind});
        defer a.free(raw);
        {
            var txn = try lite.backend.native_runtime_store.?.beginWrite();
            errdefer txn.abort();
            try txn.put("\x00\x00__metadata__:indexes", raw);
            try txn.commit();
        }
        try std.testing.expectError(error.UnsupportedEmbeddedLiteIndex, embeddedTableDefinition(a, lite.backend.native_runtime_store.?));
        try lite.backend.requireEmbeddedCatalogOwnership();
        try std.testing.expect(!lite.backend.hasStandaloneRootAdoption());
    }
    {
        var txn = try lite.backend.native_runtime_store.?.beginWrite();
        errdefer txn.abort();
        try txn.put("\x00\x00__metadata__:indexes", full_text);
        try txn.put("\x00antfly/embedded/tables/v1", "{\"next_id\":3,\"tables\":[{\"name\":\"other\",\"id\":2}]}");
        try txn.commit();
    }
    try std.testing.expectError(error.UnsupportedEmbeddedLiteTables, embeddedTableDefinition(a, lite.backend.native_runtime_store.?));
    try lite.backend.requireEmbeddedCatalogOwnership();
}

test "backup preflight Lite and portable preserve resolver and model media dependencies" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const lite_path = try std.fs.path.join(a, &.{ root, "dependencies.aflite" });
    defer a.free(lite_path);
    const portable_path = try std.fs.path.join(a, &.{ root, "dependencies.afb2" });
    defer a.free(portable_path);
    const policy =
        \\{"decider":{"provider":"antfly","model":"fixture","api_key":"private-key"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Are these the same entity?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}
    ;
    const resolvers = @import("../db/catalog/resolver_catalog.zig");
    const cfg: resolvers.ResolverConfig = .{ .name = "concepts", .table = "entities", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{_entity.text}}", .scorer_json = "{\"comparisons\":[]}", .adjudicate_json = policy };
    try cfg.validate();
    const resolver_json = try resolvers.serializeCatalog(a, &.{cfg});
    defer a.free(resolver_json);
    const producers = @import("../db/catalog/enrichment_catalog.zig");
    const enrichment_json = try producers.serializeCatalog(a, &.{.{ .name = "chunks", .kind = .chunk, .source_field = "body", .chunker_json = "{\"provider\":\"antfly\",\"embedding\":{\"model\":\"media-model\",\"dimensions\":3}}" }});
    defer a.free(enrichment_json);
    {
        var lite = try LiteDb.createWithOptions(a, lite_path, true, .{ .fsync = false });
        defer lite.close();
        try lite.db.core.store.put("\x00\x00__metadata__:resolvers", resolver_json);
        try lite.db.core.store.put("\x00\x00__metadata__:enrichments", enrichment_json);
        const key = try internal_keys.documentKeyAlloc(a, "clip");
        defer a.free(key);
        try lite.db.core.store.put(key, "{\"body\":{\"type\":\"source\",\"uri\":\"s3://bucket/clip.mp4\",\"mime_type\":\"video/mp4\",\"version\":\"immutable-v1\",\"version_kind\":\"s3_version_id\",\"length\":419430400}}");
        var file = try tmp.dir.createFile(io, "dependencies.afb2", .{});
        defer file.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try portable_backup.exportPortableToWriter(a, lite.db.core.store, &writer.interface);
        try writer.end();
    }
    for ([_][]const u8{ lite_path, portable_path }) |path| {
        const json = try inspectInputJsonAlloc(a, path, "{\"version\":1,\"configuration_id\":\"empty-destination\"}", .{});
        defer a.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"scan_complete\":true") != null);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"kind\":\"producer_model\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"kind\":\"model\"") != null);
        // The connection inventory contains both the frozen model credential
        // and the source bucket; neither raw value may escape into the report.
        try std.testing.expect(std.mem.indexOf(u8, json, "\"field\":\"body\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"verdict\":\"unknown\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, json, "private-key") == null);
        try std.testing.expect(std.mem.indexOf(u8, json, "s3://bucket") == null);
    }
}

test "backup preflight Lite and portable reject unpinned sources despite complete capabilities" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const lite_path = try std.fs.path.join(a, &.{ root, "unpinned.aflite" });
    defer a.free(lite_path);
    const portable_path = try std.fs.path.join(a, &.{ root, "unpinned.afb2" });
    defer a.free(portable_path);
    const catalog = try @import("../db/catalog/enrichment_catalog.zig").serializeCatalog(a, &.{.{ .name = "chunks", .kind = .chunk, .source_field = "body", .chunker_json = "{\"provider\":\"antfly\",\"embedding\":{\"model\":\"media-model\",\"dimensions\":3}}" }});
    defer a.free(catalog);
    {
        var lite = try LiteDb.createWithOptions(a, lite_path, true, .{ .fsync = false });
        defer lite.close();
        try lite.db.core.store.put("\x00\x00__metadata__:enrichments", catalog);
        const key = try internal_keys.documentKeyAlloc(a, "clip");
        defer a.free(key);
        try lite.db.core.store.put(key, "{\"body\":{\"type\":\"source\",\"uri\":\"https://example.org/clip.mp4\",\"mime_type\":\"video/mp4\",\"version\":\"\",\"length\":1024}}");
        var file = try tmp.dir.createFile(io, "unpinned.afb2", .{});
        defer file.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try portable_backup.exportPortableToWriter(a, lite.db.core.store, &writer.interface);
        try writer.end();
    }
    for ([_][]const u8{ lite_path, portable_path }) |path| {
        const inventory = try inspectInputJsonAlloc(a, path, null, .{});
        defer a.free(inventory);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, inventory, .{});
        defer parsed.deinit();
        const requirements = parsed.value.object.get("inventory").?.object.get("requirements").?.array.items;
        const caps = try a.alloc(preflight.Capability, requirements.len);
        defer a.free(caps);
        for (requirements, caps) |requirement, *cap| cap.* = .{
            .requirement_sha256 = requirement.object.get("sha256").?.string,
            .supported = true,
            .query_embedding = true,
            .future_ingestion = true,
            .model_revision_verified = true,
            .preprocessing_verified = true,
            .vector_space_verified = true,
            .dimensions = @intCast(requirement.object.get("dimensions").?.integer),
        };
        const evidence = try std.json.Stringify.valueAlloc(a, preflight.Destination{ .version = 1, .configuration_id = "all-evidence", .requirements = caps }, .{});
        defer a.free(evidence);
        const json = try inspectInputJsonAlloc(a, path, evidence, .{});
        defer a.free(json);
        var result = try std.json.parseFromSlice(std.json.Value, a, json, .{});
        defer result.deinit();
        const completeness = result.value.object.get("completeness").?;
        try std.testing.expect(completeness.object.get("scan_complete").?.bool);
        try std.testing.expect(!completeness.object.get("dependency_analysis_complete").?.bool);
        try std.testing.expectEqualStrings("blocked", result.value.object.get("compatibility").?.object.get("verdict").?.string);
        try std.testing.expect(result.value.object.get("source").?.object.get("sha256").? == .string);
    }
}
