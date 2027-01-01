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

//! Portable HA seed topology schema and validation.
//!
//! This module intentionally contains no physical database implementation.
//! Seed capture belongs to the distributed runtime, while materialization into
//! a live storage tree belongs to the compiled storage owner.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const topology_records = @import("antfly_local_sources").common_topology_records;
const extensions = @import("../../extensions/mod.zig");
const validation = @import("validation.zig");

const replication_effects = @import("antfly_local_sources").storage_db_replication_effects;

// The replicated log can start after every statement publication in the
// snapshot. Require a capable receiver even when the entire tail is empty.
pub const topology_format_version: u16 = 5;
pub const minimum_artifact_journal_reader = replication_effects.statement_audience_page_reader;
pub const topology_name = "TOPOLOGY.json";
pub const private_provisioning_name = "restore-provisioning.json";
pub const standalone_metadata_name = "standalone-metadata.bin";
pub const protected_metadata_name = "standalone-metadata.afe";
pub const metadata_owner = "antfly/standalone/metadata/v1";
pub const logical_snapshot_manifest_name = @import("antfly_local_sources").storage_backup_codec.logical_snapshot_manifest_file_name;
pub const max_topology_bytes: usize = 64 * 1024 * 1024;
pub const max_files: usize = 1_000_000;
pub const max_file_bytes: u64 = 64 * 1024 * 1024 * 1024;
const auth_seed = @import("../../usermgr/portable_seed_contract.zig");
pub const portable_auth_seed_format_version = auth_seed.format_version;
pub const auth_users_namespace = auth_seed.users_namespace;
pub const auth_casbin_namespace = auth_seed.casbin_namespace;
pub const PortableAuthSeedEntry = auth_seed.PortableAuthSeedEntry;
pub const PortableAuthSeed = auth_seed.PortableAuthSeed;

pub const LogicalCatalog = struct {
    epoch: u64,
    native_checkpoint: ?@import("../../system_catalog/projection.zig").Export.NativeCheckpoint = null,
    // Optional only for reading v3 seeds. V4 and later carry the catalog.
    system_catalog: ?@import("antfly_local_sources").system_catalog_domain.State = null,
    policy_install_snapshots: []const @import("antfly_local_sources").system_catalog_policies.InstallSnapshot = &.{},
    tables: []const topology_records.TableRecord,
    ranges: []const topology_records.RangeRecord,
    extension_packages: []const extensions.PackageManifest = &.{},
    sql_extension_controls: []const extensions.sql_package.PackageControl = &.{},
    installed_extensions: []const extensions.InstalledExtension = &.{},
    extension_members: []const extensions.ExtensionMember = &.{},
    extension_dependencies: []const extensions.ExtensionDependency = &.{},

    /// Borrow the complete already-pinned export until topology encoding.
    /// Active policy programs are independent of mutable catalog drafts and
    /// must travel with their publication, not default to an empty manifest.
    pub fn fromExport(source: @import("../../system_catalog/projection.zig").Export) LogicalCatalog {
        return .{
            .epoch = source.epoch,
            .native_checkpoint = source.native_checkpoint,
            .system_catalog = source.system_catalog,
            .policy_install_snapshots = source.policy_install_snapshots,
            .tables = source.tables,
            .ranges = source.ranges,
            .extension_packages = source.extension_packages,
            .sql_extension_controls = source.sql_extension_controls,
            .installed_extensions = source.installed_extensions,
            .extension_members = source.extension_members,
            .extension_dependencies = source.extension_dependencies,
        };
    }
};

pub const ReplicaSnapshot = struct {
    group_id: u64,
    table_id: u64,
    table_name: []const u8,
    snapshot_path: []const u8,
    logical_sha256: []const u8,
    /// Present for the versioned logical snapshot layout. Absence preserves
    /// the released v0.2.0 store.bin/change-journal.bin seed contract.
    snapshot_manifest_sha256: ?[]const u8 = null,
    identity_table_id: u64,
    identity_shard_id: u64,
    identity_range_id: u64,
};

pub const ExtensionArtifact = struct {
    package_name: []const u8,
    package_version: []const u8,
    path: []const u8,
    size_bytes: u64,
    sha256: []const u8,
};

const auth_archive = @import("antfly_local_sources").storage_encrypted_backup;
const Keyring = @import("antfly_local_sources").common_secret_keyring.Keyring;
const backup_files = @import("antfly_local_sources").common_backup_files;
const metadata_checkpoint = @import("metadata_checkpoint.zig");
const AuthReceipt = @import("../retained_receipt.zig").Seed(backup_files.auth_seed_scope);
const plain_auth_path = "auth/auth-seed.json";
const encrypted_auth_path = "auth/auth-seed.afe";

pub fn metadataKeyring() !?[]const u8 {
    return @import("../wal_runtime.zig").keyringPath("ANTFLY_STANDALONE_METADATA_KEYRING");
}

pub fn metadataPath(keyring: ?[]const u8) []const u8 {
    return if (keyring != null) protected_metadata_name else standalone_metadata_name;
}

fn requireArtifactReader(topology: Topology, supported: u32) !void {
    switch (topology.format_version) {
        3, 4 => if (topology.minimum_artifact_journal_reader != null) return error.InvalidSeedTopology,
        topology_format_version => {
            if (topology.minimum_artifact_journal_reader != minimum_artifact_journal_reader) return error.InvalidSeedTopology;
            if (supported < minimum_artifact_journal_reader) return error.ArtifactJournalFormatUpgradeRequired;
        },
        else => return error.InvalidSeedTopology,
    }
}

/// The local policy selects the decoder. Never let an incoming manifest
/// choose plaintext, or omit the encrypted authority and rebuild it from JSON.
pub fn requireMetadataCheckpoint(topology: Topology, keyring: ?[]const u8) !void {
    try requireArtifactReader(topology, replication_effects.artifact_journal_format);
    if (keyring != null and (topology.format_version < 4 or
        topology.catalog.native_checkpoint == null)) return error.InvalidStandaloneMetadataCheckpoint;
    if (topology.standalone_metadata) |artifact| {
        if (!std.mem.eql(u8, artifact.path, metadataPath(keyring)) or artifact.size_bytes < 8 or
            artifact.size_bytes > max_file_bytes or !isCanonicalSha256(artifact.sha256)) return error.InvalidStandaloneMetadataCheckpoint;
    }
    try validateCatalogCheckpoint(topology);
}

pub fn authKeyring() ?[]const u8 {
    return @import("antfly_platform").env.getenvSlice("ANTFLY_AUTH_SEED_KEYRING") orelse
        @import("../auth_directory.zig").Protection.keyringPath(null);
}

pub fn authPath(keyring: ?[]const u8) []const u8 {
    return if (keyring != null) encrypted_auth_path else plain_auth_path;
}

pub fn writeAuthFile(alloc: Allocator, io: std.Io, path: []const u8, keyring: ?[]const u8, generation: []const u8, body: []const u8) !void {
    var file = try @import("seed_files.zig").atomic(io, path, .create);
    defer file.deinit(io);
    var buffer: [8192]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    var writer = file.file.writer(io, &buffer);
    try writeAuthArtifact(alloc, io, &writer.interface, keyring, generation, body);
    try writer.end();
    try file.file.sync(io);
    try file.link(io);
}

/// Write directly to the capture. Never stage credential JSON on disk
/// when a wrapping provider is configured.
pub fn writeAuthArtifact(alloc: Allocator, io: std.Io, output: *std.Io.Writer, keyring: ?[]const u8, generation: []const u8, body: []const u8) !void {
    const path = keyring orelse return output.writeAll(body);
    var keys = Keyring{ .alloc = alloc, .io = io, .path = path };
    const binding = backup_files.authSeedMember(generation);
    var size: [8]u8 = undefined;
    std.mem.writeInt(u64, &size, body.len, .little);
    var sealer = try auth_archive.Sealer.initScoped(alloc, io, keys.provider(), AuthReceipt.identity(&binding), &size, output);
    defer sealer.deinit(alloc);
    try sealer.interface.writeAll(body);
    try sealer.finish();
}

const OpenedAuth = struct { clear: []u8, receipt: AuthReceipt };

fn openAuthArtifact(alloc: Allocator, keyring: []const u8, generation: []const u8, body: []u8, digest: [32]u8) !OpenedAuth {
    var executor = std.Io.Threaded.init(alloc, .{});
    defer executor.deinit();
    var keys = Keyring{ .alloc = alloc, .io = executor.io(), .path = keyring };
    const binding = backup_files.authSeedMember(generation);
    var input = std.Io.Reader.fixed(body);
    var opener = try auth_archive.Opener.initScoped(alloc, keys.provider(), &input, AuthReceipt.identity(&binding), body.len);
    defer opener.deinit(alloc);
    if (opener.manifest.bytes.len != 8) return error.InvalidAuthSeedArtifact;
    const length = std.mem.readInt(u64, opener.manifest.bytes[0..8], .little);
    if (length == 0 or length > body.len) return error.InvalidAuthSeedArtifact;
    // Opener authenticates into its own frame buffer. Compact cleartext
    // only over consumed ciphertext, never into the unread suffix.
    const clear = body[0..@intCast(length)];
    var pos: usize = 0;
    errdefer std.crypto.secureZero(u8, clear[0..pos]);
    while (try opener.nextFrame()) |frame| {
        if (frame.len > clear.len - pos or pos + frame.len > input.seek) return error.InvalidAuthSeedArtifact;
        @memcpy(clear[pos..][0..frame.len], frame);
        pos += frame.len;
    }
    if (pos != clear.len) return error.InvalidAuthSeedArtifact;
    const archive = try opener.completedVerification(alloc);
    defer archive.deinit(alloc);
    return .{ .clear = clear, .receipt = try AuthReceipt.verified(&binding, digest, archive) };
}

pub const AuthArtifact = struct {
    path: []const u8,
    size_bytes: u64,
    sha256: []const u8,
};

pub const Topology = struct {
    format_version: u16,
    // Absent on the historical wire. A distinct field also makes a v5 seed
    // fail strict decoding on older plaintext startup paths.
    minimum_artifact_journal_reader: ?u32 = null,
    generation: []const u8,
    catalog: LogicalCatalog,
    replicas: []const ReplicaSnapshot,
    extension_artifacts: []const ExtensionArtifact = &.{},
    auth_enabled: bool = false,
    auth_artifact: ?AuthArtifact = null,
    private_provisioning: ?@import("../../metadata/restore_provisioning_contract.zig").ProvisioningProjection = null,
    native_restore_tables: []const @import("restore_owner_contract.zig").OwnerTable = &.{},
    native_restore_owners: []const @import("restore_owner_contract.zig").OwnerRef = &.{},
    restore_terminals: ?AuthArtifact = null,
    standalone_metadata: ?AuthArtifact = null,
};

pub fn validate(
    alloc: Allocator,
    io: std.Io,
    raw_root: []const u8,
    expected_generation: []const u8,
    topology: Topology,
) !void {
    return validateWithMetadataKeyring(alloc, io, raw_root, expected_generation, topology, try metadataKeyring());
}

pub fn validateWithMetadataKeyring(
    alloc: Allocator,
    io: std.Io,
    raw_root: []const u8,
    expected_generation: []const u8,
    topology: Topology,
    metadata_keys: ?[]const u8,
) !void {
    _ = try validateRetained(alloc, io, raw_root, expected_generation, topology, metadata_keys);
}

pub fn validateRetained(
    alloc: Allocator,
    io: std.Io,
    raw_root: []const u8,
    expected_generation: []const u8,
    topology: Topology,
    metadata_keys: ?[]const u8,
) !RetainedSeeds {
    try requireMetadataCheckpoint(topology, metadata_keys);
    var proof_arena = std.heap.ArenaAllocator.init(alloc);
    defer proof_arena.deinit();
    const proof_alloc = proof_arena.allocator();
    const private = topology.private_provisioning;
    const placed_tables = if (private) |projection| try std.mem.concat(proof_alloc, topology_records.TableRecord, &.{ topology.catalog.tables, projection.tables }) else topology.catalog.tables;
    const placed_ranges = if (private) |projection| try std.mem.concat(proof_alloc, topology_records.RangeRecord, &.{ topology.catalog.ranges, projection.ranges }) else topology.catalog.ranges;
    const native_owners = try @import("restore_owner_contract.zig").expand(proof_alloc, topology.native_restore_tables, topology.native_restore_owners);
    const native_projection = try @import("restore_owner_contract.zig").project(proof_alloc, native_owners, topology.catalog.tables, placed_tables, placed_ranges);
    if (native_projection.owners.len != topology.native_restore_owners.len) return error.NonCanonicalSeedTopology;
    for (topology.native_restore_owners, 0..) |owner, index| if (index != 0 and topology.native_restore_owners[index - 1].scope.target_namespace.shard_id >= owner.scope.target_namespace.shard_id) return error.NonCanonicalSeedTopology;
    const all_tables = try std.mem.concat(proof_alloc, topology_records.TableRecord, &.{ placed_tables, native_projection.tables });
    const all_ranges = try std.mem.concat(proof_alloc, topology_records.RangeRecord, &.{ placed_ranges, native_projection.ranges });
    if (topology.restore_terminals) |artifact| {
        if (!std.mem.eql(u8, artifact.path, @import("restore_owner_contract.zig").terminal_artifact_name) or artifact.size_bytes < 8 or artifact.size_bytes > max_file_bytes or !isCanonicalSha256(artifact.sha256)) return error.InvalidRestoreTerminal;
        const path = try std.fs.path.join(proof_alloc, &.{ raw_root, artifact.path });
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size != artifact.size_bytes) return error.InvalidRestoreTerminal;
        try expectFileSha256(io, alloc, path, artifact.sha256);
    }
    // Released v3 seeds may contain a truly empty public catalog without a
    // full metadata artifact. Hidden owners still require the independently
    // authenticated private/registry proofs validated above.
    if (!std.mem.eql(u8, topology.generation, expected_generation) or
        topology.catalog.epoch == 0 or
        (topology.catalog.tables.len == 0) != (topology.catalog.ranges.len == 0) or
        topology.replicas.len != all_ranges.len) return error.InvalidSeedTopology;

    try validateLogicalCatalog(alloc, topology.format_version, topology.catalog);
    for (topology.catalog.tables, 0..) |table, index| {
        if (table.table_id == 0) return error.InvalidSeedTopology;
        try validateTableIdentityName(table.name);
        if (index > 0 and topology.catalog.tables[index - 1].table_id >= table.table_id) return error.NonCanonicalSeedTopology;
        try validateJson(table.schema_json, true);
        try validateJson(table.read_schema_json, true);
        try validateJson(table.indexes_json, false);
        try validateJson(table.replication_sources_json, false);
    }
    for (topology.catalog.ranges, 0..) |range, index| {
        if (range.group_id == 0 or range.table_id == 0) return error.InvalidSeedTopology;
        if (index > 0 and topology.catalog.ranges[index - 1].group_id >= range.group_id) return error.NonCanonicalSeedTopology;
        _ = findTable(topology.catalog.tables, range.table_id) orelse return error.SeedRangeTableMissing;
    }
    var extension_catalog = extensions.ExtensionCatalog.init(alloc);
    defer extension_catalog.deinit();
    try extension_catalog.loadProjectedRows(
        topology.catalog.extension_packages,
        topology.catalog.installed_extensions,
        topology.catalog.extension_members,
        topology.catalog.extension_dependencies,
    );
    try extension_catalog.loadSqlControls(topology.catalog.sql_extension_controls);
    for (topology.catalog.sql_extension_controls, 0..) |control, index| {
        if (index > 0 and !std.mem.lessThan(u8, topology.catalog.sql_extension_controls[index - 1].name, control.name))
            return error.NonCanonicalSeedTopology;
    }
    for (topology.catalog.extension_packages, 0..) |package, index| {
        package.validate() catch return error.InvalidExtensionSeedCatalog;
        if (index > 0) {
            const prior = topology.catalog.extension_packages[index - 1];
            const name_order = std.mem.order(u8, prior.name, package.name);
            if (name_order == .gt or
                (name_order == .eq and std.mem.order(u8, prior.version, package.version) != .lt))
                return error.NonCanonicalSeedTopology;
        }
        var artifact_count: usize = 0;
        var has_manifest = false;
        for (topology.extension_artifacts) |artifact| {
            if (!std.mem.eql(u8, artifact.package_name, package.name) or
                !std.mem.eql(u8, artifact.package_version, package.version)) continue;
            artifact_count += 1;
            if (std.mem.eql(u8, std.fs.path.basename(artifact.path), extensions.package_manifest_filename))
                has_manifest = true;
        }
        if (artifact_count == 0 or !has_manifest) return error.ExtensionSeedCatalogMismatch;
    }

    for (topology.replicas, 0..) |replica, index| {
        if (index > 0 and topology.replicas[index - 1].group_id >= replica.group_id) return error.NonCanonicalSeedTopology;
        const range = findRange(all_ranges, replica.group_id) orelse return error.SeedReplicaRangeMissing;
        const table = findTable(all_tables, replica.table_id) orelse return error.SeedReplicaTableMissing;
        const expected_path = try std.fmt.allocPrint(alloc, "replicas/group-{d}", .{replica.group_id});
        defer alloc.free(expected_path);
        if (replica.group_id != range.group_id or replica.table_id != range.table_id or
            !std.mem.eql(u8, replica.table_name, table.name) or
            !std.mem.eql(u8, replica.snapshot_path, expected_path) or
            replica.identity_table_id != table.table_id or
            replica.identity_shard_id != range.doc_identity_shard_id or
            replica.identity_range_id != range.doc_identity_range_id or
            !isCanonicalSha256(replica.logical_sha256)) return error.SeedReplicaIdentityMismatch;
        const store_path = try std.fs.path.join(alloc, &.{ raw_root, replica.snapshot_path, "store.bin" });
        defer alloc.free(store_path);
        try expectFileSha256(io, alloc, store_path, replica.logical_sha256);
        if (replica.snapshot_manifest_sha256) |expected_sha256| {
            if (!isCanonicalSha256(expected_sha256)) return error.SeedReplicaIdentityMismatch;
            const manifest_path = try std.fs.path.join(alloc, &.{
                raw_root,
                replica.snapshot_path,
                logical_snapshot_manifest_name,
            });
            defer alloc.free(manifest_path);
            try expectFileSha256(io, alloc, manifest_path, expected_sha256);
        }
    }

    for (topology.extension_artifacts, 0..) |artifact, index| {
        if (!validation.isIdentifier(artifact.package_name) or artifact.package_version.len == 0 or
            !std.mem.startsWith(u8, artifact.path, "extensions/") or
            !isSafeRelativePath(artifact.path) or
            artifact.size_bytes > max_file_bytes or !isCanonicalSha256(artifact.sha256))
            return error.InvalidExtensionSeedArtifact;
        if (index > 0 and std.mem.order(u8, topology.extension_artifacts[index - 1].path, artifact.path) != .lt)
            return error.NonCanonicalSeedTopology;
        const package = findPackage(topology.catalog.extension_packages, artifact.package_name, artifact.package_version) orelse
            return error.ExtensionSeedCatalogMismatch;
        _ = package;
        const path = try std.fs.path.join(alloc, &.{ raw_root, artifact.path });
        defer alloc.free(path);
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size != artifact.size_bytes) return error.ExtensionSeedArtifactMismatch;
        try expectFileSha256(io, alloc, path, artifact.sha256);
    }

    return openRetainedSeeds(alloc, io, raw_root, expected_generation, topology, metadata_keys);
}

/// Local generation ownership only. Reconstruct on restart from the same
/// authenticated streams, never from JSON claiming a particular key ID.
pub const RetainedSeeds = struct {
    metadata: ?metadata_checkpoint.Receipt = null,
    auth: ?AuthReceipt = null,
};

pub fn openRetainedSeeds(alloc: Allocator, io: std.Io, raw_root: []const u8, expected_generation: []const u8, topology: Topology, metadata_keys: ?[]const u8) !RetainedSeeds {
    try requireMetadataCheckpoint(topology, metadata_keys);
    if (!std.mem.eql(u8, topology.generation, expected_generation)) return error.InvalidSeedGeneration;
    var retained: RetainedSeeds = .{};
    if (topology.standalone_metadata) |artifact| {
        const path = try std.fs.path.join(alloc, &.{ raw_root, artifact.path });
        defer alloc.free(path);
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size != artifact.size_bytes) return error.InvalidStandaloneMetadataCheckpoint;
        if (metadata_keys) |ring| {
            retained.metadata = try metadata_checkpoint.openRetained(alloc, io, path, expected_generation, ring, artifact.size_bytes, artifact.sha256);
        } else try expectFileSha256(io, alloc, path, artifact.sha256);
    }
    if (topology.auth_enabled != (topology.auth_artifact != null)) return error.AuthSeedTopologyMismatch;
    if (topology.auth_artifact) |artifact| {
        if (!std.mem.eql(u8, artifact.path, authPath(authKeyring())) or
            artifact.size_bytes == 0 or artifact.size_bytes > max_file_bytes or
            !isCanonicalSha256(artifact.sha256)) return error.InvalidAuthSeedArtifact;
        const path = try std.fs.path.join(alloc, &.{ raw_root, artifact.path });
        defer alloc.free(path);
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size != artifact.size_bytes) return error.AuthSeedArtifactMismatch;
        const body = try readAuthFile(alloc, io, path, artifact.size_bytes);
        defer {
            std.crypto.secureZero(u8, body);
            alloc.free(body);
        }
        const seed = try parseAuthArtifact(alloc, expected_generation, artifact, body);
        defer seed.deinit();
        retained.auth = seed.receipt;
    }
    return retained;
}

/// A credential import owns the authenticated wrapper until its last use.
/// The portable credential format and the replicated topology stay unchanged.
pub const ValidatedAuth = struct {
    validated: auth_seed.Validated,
    receipt: ?AuthReceipt,

    pub fn deinit(self: *const ValidatedAuth) void {
        self.validated.deinit();
    }

    pub fn install(self: *const ValidatedAuth, alloc: Allocator, comptime Backend: type, target: []const u8) !void {
        try self.validated.install(alloc, Backend, target);
    }

    pub fn installWithKeyring(self: *const ValidatedAuth, alloc: Allocator, comptime Backend: type, target: []const u8, fallback: ?[]const u8) !void {
        try self.validated.installWithKeyring(alloc, Backend, target, fallback);
    }
};

/// Consumes the mutable file contents in place. Keep the allocation alive
/// and unchanged until seed.deinit(). Each read, including installation,
/// must match the descriptor before any encrypted frames are opened.
pub fn parseAuthArtifact(alloc: Allocator, generation: []const u8, artifact: AuthArtifact, body: []u8) !ValidatedAuth {
    return parseAuthWithKeyring(alloc, generation, artifact, body, authKeyring());
}

pub fn parseAuthWithKeyring(alloc: Allocator, generation: []const u8, artifact: AuthArtifact, body: []u8, keyring: ?[]const u8) !ValidatedAuth {
    if (!std.mem.eql(u8, artifact.path, authPath(keyring)) or body.len != artifact.size_bytes) return error.AuthSeedArtifactMismatch;
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(body, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    if (!std.mem.eql(u8, &hex, artifact.sha256)) return error.SeedLogicalDigestMismatch;
    const opened = if (keyring) |path| try openAuthArtifact(alloc, path, generation, body, digest) else null;
    const clear = if (opened) |value| value.clear else null;
    errdefer if (clear) |bytes| std.crypto.secureZero(u8, bytes);
    var result = auth_seed.parse(alloc, generation, clear orelse body) catch |err| switch (err) {
        error.AuthSeedGenerationMismatch => return err,
        else => return error.InvalidAuthSeedArtifact,
    };
    result.decrypted = clear;
    return .{ .validated = result, .receipt = if (opened) |value| value.receipt else null };
}

pub fn validatePortableAuthSeedBody(alloc: Allocator, expected_generation: []const u8, artifact_json: []const u8) !void {
    const seed = try auth_seed.parse(alloc, expected_generation, artifact_json);
    seed.deinit();
}

fn validateJson(raw: []const u8, allow_empty: bool) !void {
    if (raw.len == 0 and allow_empty) return;
    var parsed = std.json.parseFromSlice(std.json.Value, std.heap.page_allocator, raw, .{}) catch return error.InvalidSeedTopology;
    parsed.deinit();
}

fn findTable(tables: []const topology_records.TableRecord, table_id: u64) ?topology_records.TableRecord {
    for (tables) |table| if (table.table_id == table_id) return table;
    return null;
}

fn findRange(ranges: []const topology_records.RangeRecord, group_id: u64) ?topology_records.RangeRecord {
    for (ranges) |range| if (range.group_id == group_id) return range;
    return null;
}

fn findPackage(packages: []const extensions.PackageManifest, name: []const u8, version: []const u8) ?extensions.PackageManifest {
    for (packages) |package| if (std.mem.eql(u8, package.name, name) and std.mem.eql(u8, package.version, version)) return package;
    return null;
}

fn expectFileSha256(io: std.Io, alloc: Allocator, path: []const u8, expected: []const u8) !void {
    const digest = try fileSha256HexAlloc(alloc, io, path);
    defer alloc.free(digest);
    if (!std.mem.eql(u8, digest, expected)) return error.SeedLogicalDigestMismatch;
}

fn fileSha256HexAlloc(alloc: Allocator, io: std.Io, path: []const u8) ![]u8 {
    var file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var reader = file.reader(io, &.{});
    var hasher = Sha256.init(.{});
    var buffer: [64 * 1024]u8 = undefined;
    while (true) {
        const n = try reader.interface.readSliceShort(&buffer);
        if (n == 0) break;
        hasher.update(buffer[0..n]);
    }
    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    const encoded = try alloc.alloc(u8, Sha256.digest_length * 2);
    encodeHex(encoded, &digest);
    return encoded;
}

fn isCanonicalSha256(value: []const u8) bool {
    if (value.len != Sha256.digest_length * 2) return false;
    for (value) |byte| if ((byte < '0' or byte > '9') and (byte < 'a' or byte > 'f')) return false;
    return true;
}

fn isSafeRelativePath(path: []const u8) bool {
    return !std.fs.path.isAbsolute(path) and validation.isNormalizedPath(path);
}

fn encodeHex(out: []u8, bytes: []const u8) void {
    for (bytes, 0..) |byte, index| {
        out[index * 2] = std.fmt.digitToChar(byte >> 4, .lower);
        out[index * 2 + 1] = std.fmt.digitToChar(byte & 0x0f, .lower);
    }
}

/// The descriptor supplies an exact length. Dir.readFileAlloc treats its
/// limit as exclusive. Read once into the buffer we can wipe, and verify
/// EOF on the same handle before the digest and frame checks.
pub fn readAuthFile(alloc: Allocator, io: std.Io, path: []const u8, size_bytes: u64) ![]u8 {
    if (size_bytes == 0 or size_bytes > max_file_bytes) return error.InvalidAuthSeedArtifact;
    const size = std.math.cast(usize, size_bytes) orelse return error.InvalidAuthSeedArtifact;
    const file = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false });
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size != size_bytes) return error.AuthSeedArtifactMismatch;
    const bytes = try alloc.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, bytes);
        alloc.free(bytes);
    }
    var reader = file.reader(io, &.{});
    if (try reader.interface.readSliceShort(bytes) != size) return error.AuthSeedArtifactMismatch;
    var extra: [1]u8 = undefined;
    defer std.crypto.secureZero(u8, &extra);
    if (try reader.interface.readSliceShort(&extra) != 0) return error.AuthSeedArtifactMismatch;
    return bytes;
}

/// The logical projection cannot stand in for its allocator/history artifact,
/// even when there are no live sequences left to reveal the dependency.
pub fn validateCatalogCheckpoint(topology: Topology) !void {
    const reference = topology.catalog.native_checkpoint orelse return;
    const artifact = topology.standalone_metadata orelse return error.InvalidStandaloneMetadataCheckpoint;
    const hex = std.fmt.bytesToHex(reference.sha256, .lower);
    if (topology.catalog.system_catalog == null or reference.size_bytes < 8 or
        reference.size_bytes != artifact.size_bytes or !std.mem.eql(u8, &hex, artifact.sha256)) return error.InvalidStandaloneMetadataCheckpoint;
}

pub fn validateLogicalCatalog(alloc: Allocator, version: u16, catalog: LogicalCatalog) !void {
    if (version >= 4 and catalog.system_catalog == null) return error.InvalidSeedTopology;
    if (catalog.system_catalog) |state| {
        @import("../../system_catalog/portable_policy_contract.zig").validatePolicyPrograms(alloc, state.policy_publications, catalog.policy_install_snapshots) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidSeedTopology,
        };
        if (state.next_id < 3) return error.InvalidSeedTopology;
        const domain = @import("antfly_local_sources").system_catalog_domain;
        var index = try domain.StateIndex.init(alloc, state);
        defer index.deinit(alloc);
        for (state.resources) |resource| {
            if (resource.kind == .sequence and catalog.native_checkpoint == null) return error.InvalidSeedTopology;
            try domain.validateResourceName(resource.kind, resource.name);
            if (resource.id == 0 or (resource.kind != .table and resource.id >= state.next_id)) return error.InvalidSeedTopology;
            switch (resource.kind) {
                .table => {
                    const table = findTable(catalog.tables, resource.id) orelse return error.InvalidSeedTopology;
                    if (!std.mem.eql(u8, table.name, resource.storage_name) or index.byId(.namespace, resource.parent_id) == null) return error.InvalidSeedTopology;
                },
                .namespace => if (index.byId(.database, resource.parent_id) == null) return error.InvalidSeedTopology,
                else => {},
            }
            if (resource.tablespace_id != 0 and index.byId(.tablespace, resource.tablespace_id) == null) return error.InvalidSeedTopology;
        }
    } else if (catalog.policy_install_snapshots.len != 0) return error.InvalidSeedTopology;
}

pub fn validateTableIdentityName(name: []const u8) !void {
    const domain = @import("antfly_local_sources").system_catalog_domain;
    if (name.len <= 255) {
        domain.validateTableName(name) catch return error.InvalidSeedTopology;
    } else domain.validateStorageName(name) catch return error.InvalidSeedTopology;
}

test "storage.hot_standby late seed requires the statement page reader with an empty log tail" {
    const t = std.testing;
    try t.expectEqual(@as(u16, 5), topology_format_version);
    try t.expectEqual(@as(u32, 65), minimum_artifact_journal_reader);
    const previous = replication_effects.context_statement_audience_intent_version;
    const current = Topology{
        .format_version = topology_format_version,
        .minimum_artifact_journal_reader = minimum_artifact_journal_reader,
        .generation = "already-published",
        .catalog = .{ .epoch = 1, .tables = &.{}, .ranges = &.{}, .system_catalog = .{} },
        .replicas = &.{},
    };
    try validateWithMetadataKeyring(t.allocator, t.io, ".", current.generation, current, null);
    try t.expectError(error.ArtifactJournalFormatUpgradeRequired, requireArtifactReader(current, previous));
    var malformed = current;
    for ([_]?u32{ null, previous, minimum_artifact_journal_reader + 1 }) |reader| {
        malformed.minimum_artifact_journal_reader = reader;
        try t.expectError(error.InvalidSeedTopology, requireMetadataCheckpoint(malformed, null));
    }
    malformed = current;
    malformed.format_version += 1;
    try t.expectError(error.InvalidSeedTopology, requireMetadataCheckpoint(malformed, null));
    for ([_]u16{ 3, 4 }) |version| {
        var historical = current;
        historical.format_version = version;
        try t.expectError(error.InvalidSeedTopology, requireMetadataCheckpoint(historical, null));
        historical.minimum_artifact_journal_reader = null;
        if (version == 3) historical.catalog.system_catalog = null;
        const raw = try std.json.Stringify.valueAlloc(t.allocator, historical, .{ .emit_null_optional_fields = false });
        defer t.allocator.free(raw);
        try t.expect(std.mem.indexOf(u8, raw, "minimum_artifact_journal_reader") == null);
        var old = try std.json.parseFromSlice(Topology, t.allocator, raw, .{});
        defer old.deinit();
        try requireArtifactReader(old.value, previous);
        try validateWithMetadataKeyring(t.allocator, t.io, ".", current.generation, old.value, null);
    }
}

test "empty standalone seed retains epoch and rejects incomplete topology" {
    const alloc = std.testing.allocator;
    const io = std.Options.debug_io;
    const empty = Topology{
        .format_version = topology_format_version,
        .minimum_artifact_journal_reader = minimum_artifact_journal_reader,
        .generation = "empty-1",
        .catalog = .{ .epoch = 1, .tables = &.{}, .ranges = &.{}, .system_catalog = .{} },
        .replicas = &.{},
    };
    try validate(alloc, io, ".", "empty-1", empty);

    var invalid = empty;
    invalid.catalog.epoch = 0;
    try std.testing.expectError(error.InvalidSeedTopology, validate(alloc, io, ".", "empty-1", invalid));
    try std.testing.expectError(error.InvalidSeedTopology, validate(alloc, io, ".", "other-generation", empty));

    invalid = empty;
    invalid.catalog.tables = &.{undefined};
    try std.testing.expectError(error.InvalidSeedTopology, validate(alloc, io, ".", "empty-1", invalid));
    invalid = empty;
    invalid.catalog.ranges = &.{undefined};
    try std.testing.expectError(error.InvalidSeedTopology, validate(alloc, io, ".", "empty-1", invalid));
    invalid = empty;
    invalid.replicas = &.{undefined};
    try std.testing.expectError(error.InvalidSeedTopology, validate(alloc, io, ".", "empty-1", invalid));

    invalid = empty;
    invalid.auth_enabled = true;
    try std.testing.expectError(error.AuthSeedTopologyMismatch, validate(alloc, io, ".", "empty-1", invalid));
}
