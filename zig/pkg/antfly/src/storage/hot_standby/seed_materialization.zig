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

//! Offline materialization of a portable HA logical seed into a bootable data
//! directory. Raw transport bytes remain immutable; the returned live tree is
//! a separate generation that the runtime may mutate after ACTIVE publication.

const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const data_format = @import("../../common/data_format.zig");
const seed_files = @import("seed_files.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const raft_catalog = @import("../../raft/storage/catalog.zig");
const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
const generation_lifecycle = @import("antfly_local_sources").storage_db_generation_lifecycle;
const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;
const validation = @import("validation.zig");
const topology_records = @import("antfly_local_sources").common_topology_records;
const seed_topology = @import("seed_topology.zig");
const seed_artifact = @import("seed_artifact.zig");

pub const topology_format_version = seed_topology.topology_format_version;
pub const topology_name = seed_topology.topology_name;
pub const private_provisioning_name = seed_topology.private_provisioning_name;
pub const standalone_metadata_name = seed_topology.standalone_metadata_name;
pub const materialized_receipt_name = ".antfly-ha-materialized.json";
pub const max_topology_bytes = seed_topology.max_topology_bytes;
pub const max_materialized_receipt_bytes: usize = 64 * 1024 * 1024;
pub const max_files = seed_topology.max_files;
pub const max_file_bytes = seed_topology.max_file_bytes;

pub const PortableAuthSeedEntry = seed_topology.PortableAuthSeedEntry;
pub const PortableAuthSeed = seed_topology.PortableAuthSeed;
pub const LogicalCatalog = seed_topology.LogicalCatalog;
pub const ReplicaSnapshot = seed_topology.ReplicaSnapshot;
pub const ExtensionArtifact = seed_topology.ExtensionArtifact;
pub const AuthArtifact = seed_topology.AuthArtifact;
pub const Topology = seed_topology.Topology;

pub const MaterializeRequest = struct {
    io: std.Io = std.Options.debug_io,
    raw_generation_root: []const u8,
    live_installing_root: []const u8,
    generation: []const u8,
    target_local_node_id: u64,
    target_replica_id: u64 = 1,
    seed_receipt_sha256: []const u8,
    capture_receipt_sha256: []const u8,
    raw_manifest_sha256: []const u8,
    raw_aggregate_sha256: []const u8,
};

pub const MaterializedFile = struct {
    path: []const u8,
    size_bytes: u64,
    sha256: []const u8,
};

/// The wrapping key may rotate, and replay may advance the catalog revision.
/// Both the newly enrolled directory and the imported cluster identity must
/// remain the ones selected by the durable activation receipt.
pub const MetadataAuthority = struct {
    scope_id: [32]u8,
    incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,

    fn capture(store: *@import("../../metadata/storage/apply_store.zig").ApplyStore) !MetadataAuthority {
        const backend = store.backend orelse return error.SeedMetadataTopologyMismatch;
        const scope = backend.backend.options.wal_protection orelse return error.SeedMetadataTopologyMismatch;
        if (!scope.managed or scope.runs == null) return error.SeedMetadataTopologyMismatch;
        const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
        const incarnation = try store.getMetadataIncarnation(group) orelse return error.SeedMetadataTopologyMismatch;
        if (!@import("antfly_local_sources").metadata_incarnation.isValid(incarnation)) return error.SeedMetadataTopologyMismatch;
        return .{ .scope_id = std.fmt.bytesToHex(scope.scope_id, .lower), .incarnation = incarnation };
    }

    fn check(self: MetadataAuthority, store: *@import("../../metadata/storage/apply_store.zig").ApplyStore) !void {
        if (!std.meta.eql(self, try capture(store))) return error.SeedMetadataTopologyMismatch;
    }
};

pub const MaterializedReceipt = struct {
    format_version: u16 = 1,
    generation: []const u8,
    seed_receipt_sha256: []const u8,
    capture_receipt_sha256: []const u8,
    raw_manifest_sha256: []const u8,
    raw_aggregate_sha256: []const u8,
    target_local_node_id: u64,
    target_replica_id: u64,
    topology_sha256: []const u8,
    // A crash can leave a live tree ready to activate without materializing
    // it again. Older receivers strictly decode this receipt on that path.
    minimum_artifact_journal_reader: ?u32 = null,
    metadata_authority: ?MetadataAuthority = null,
    aggregate_sha256: []const u8,
    file_count: usize,
    total_bytes: u64,
    files: []const MaterializedFile,
};

pub const MaterializeResult = struct {
    receipt_json: []u8,
    receipt_sha256: [Sha256.digest_length * 2]u8,
    aggregate_sha256: [Sha256.digest_length * 2]u8,
    retained: seed_topology.RetainedSeeds,

    pub fn deinit(self: *MaterializeResult, alloc: Allocator) void {
        alloc.free(self.receipt_json);
        self.* = undefined;
    }
};

pub const PublishedEvidence = MaterializeResult;

/// A live tree may already exist when activation resumes. Its original target
/// and source must match the selected seed before it can authorize ACTIVE.
pub const Installation = struct {
    generation: []const u8,
    target_local_node_id: u64,
    target_replica_id: u64,
    source: seed_artifact.StagedAuthority,

    fn require(self: Installation, receipt: MaterializedReceipt) !void {
        if (receipt.format_version != 1 or receipt.file_count != receipt.files.len or
            !isCanonicalSha256(receipt.aggregate_sha256)) return error.InvalidMaterializedReceipt;
        if (self.target_local_node_id != receipt.target_local_node_id or
            self.target_replica_id != receipt.target_replica_id or
            !std.mem.eql(u8, self.generation, receipt.generation) or
            !std.mem.eql(u8, self.source.seed_receipt_sha256, receipt.seed_receipt_sha256) or
            !std.mem.eql(u8, self.source.capture_receipt_sha256, receipt.capture_receipt_sha256) or
            !std.mem.eql(u8, self.source.manifest_sha256, receipt.raw_manifest_sha256) or
            !std.mem.eql(u8, self.source.aggregate_sha256, receipt.raw_aggregate_sha256)) return error.MaterializedAuthorityMismatch;
    }
};

pub fn materialize(alloc: Allocator, request: MaterializeRequest) !MaterializeResult {
    try validateMaterializeRequest(request);
    const io = request.io;

    if (try pathExists(io, request.live_installing_root)) return error.LiveInstallingRootExists;
    try fs_paths.createDirPathPortable(io, request.live_installing_root);
    errdefer std.Io.Dir.cwd().deleteTree(io, request.live_installing_root) catch {};

    const topology_json = try readTopologyJson(alloc, io, request.raw_generation_root);
    defer alloc.free(topology_json);
    var parsed = record_reader.parseFromSlice(Topology, alloc, topology_json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = false,
    }) catch return error.InvalidSeedTopology;
    defer parsed.deinit();
    const metadata_keys = try seed_topology.metadataKeyring();
    const retained = try validateForMaterialization(alloc, io, request.raw_generation_root, request.generation, parsed.value, metadata_keys);

    try data_format.ensureCompatible(alloc, io, request.live_installing_root);
    const data_root = try std.fs.path.join(alloc, &.{ request.live_installing_root, "data" });
    defer alloc.free(data_root);
    const replicas_root = try std.fs.path.join(alloc, &.{ data_root, "replicas" });
    defer alloc.free(replicas_root);
    const metadata_root = try std.fs.path.join(alloc, &.{ request.live_installing_root, "metadata" });
    defer alloc.free(metadata_root);
    const extension_root = try std.fs.path.join(alloc, &.{ request.live_installing_root, "extensions" });
    defer alloc.free(extension_root);
    try fs_paths.createDirPathPortable(io, replicas_root);
    try fs_paths.createDirPathPortable(io, metadata_root);

    if (parsed.value.auth_artifact) |artifact| {
        const source = try std.fs.path.join(alloc, &.{ request.raw_generation_root, artifact.path });
        defer alloc.free(source);
        const artifact_json = try seed_topology.readAuthFile(alloc, io, source, artifact.size_bytes);
        defer {
            std.crypto.secureZero(u8, artifact_json);
            alloc.free(artifact_json);
        }
        const auth_root = try std.fs.path.join(alloc, &.{ metadata_root, "auth" });
        defer alloc.free(auth_root);
        const seed = try seed_topology.parseAuthArtifact(alloc, request.generation, artifact, artifact_json);
        defer seed.deinit();
        if (!std.meta.eql(seed.receipt, retained.auth)) return error.AuthSeedArtifactMismatch;
        try seed.install(alloc, lsm_backend.BackendHandle, auth_root);
    }

    const local_catalog_path = try std.fs.path.join(alloc, &.{ metadata_root, "local-metadata.json" });
    defer alloc.free(local_catalog_path);
    const local_catalog_json = try std.json.Stringify.valueAlloc(alloc, parsed.value.catalog, .{ .emit_null_optional_fields = false });
    defer alloc.free(local_catalog_json);
    try writeNewFileDurably(io, local_catalog_path, local_catalog_json);
    var metadata_authority: ?MetadataAuthority = null;
    if (parsed.value.standalone_metadata) |artifact| {
        const source_path = try std.fs.path.join(alloc, &.{ request.raw_generation_root, artifact.path });
        defer alloc.free(source_path);
        const metadata_store_root = try std.fs.path.join(alloc, &.{ metadata_root, "local-state" });
        defer alloc.free(metadata_store_root);
        var metadata_store = try openStandaloneMetadata(alloc, metadata_store_root, metadata_keys, false);
        defer metadata_store.deinit();
        if (metadata_keys) |keyring| {
            var digest: [Sha256.digest_length]u8 = undefined;
            _ = try std.fmt.hexToBytes(&digest, artifact.sha256);
            try metadata_store.importProtectedHotStandbyCheckpoint(io, source_path, request.generation, keyring, .{
                .size_bytes = artifact.size_bytes,
                .sha256 = digest,
            });
            metadata_authority = try MetadataAuthority.capture(&metadata_store);
        } else {
            try metadata_store.importHotStandbyCheckpoint(io, source_path, artifact.size_bytes);
        }
        try verifyStandaloneMetadataTopology(alloc, &metadata_store, parsed.value);
    }
    if (parsed.value.private_provisioning) |projection| {
        const private_path = try std.fs.path.join(alloc, &.{ metadata_root, private_provisioning_name });
        defer alloc.free(private_path);
        const private_json = try std.json.Stringify.valueAlloc(alloc, projection, .{});
        defer alloc.free(private_json);
        try writeNewFileDurably(io, private_path, private_json);
    }
    const native_owners = try @import("restore_owner_registry.zig").expand(alloc, parsed.value.native_restore_tables, parsed.value.native_restore_owners);
    defer alloc.free(native_owners);
    var initial_arena = std.heap.ArenaAllocator.init(alloc);
    defer initial_arena.deinit();
    const initial_owners = if (parsed.value.private_provisioning) |projection|
        try @import("../../data/private_provisioning.zig").validateInitial(initial_arena.allocator(), parsed.value.catalog.tables, parsed.value.catalog.ranges, projection)
    else
        &.{};
    for (native_owners) |owner| try @import("restore_owner_registry.zig").record(alloc, io, metadata_root, owner);
    if (parsed.value.restore_terminals) |artifact| {
        const terminal_path = try std.fs.path.join(alloc, &.{ request.raw_generation_root, artifact.path });
        defer alloc.free(terminal_path);
        var ledger = try @import("restore_terminal_ledger.zig").Ledger.open(alloc, io, metadata_root);
        defer ledger.deinit();
        try ledger.importFile(io, terminal_path, artifact.size_bytes);
        var terminals = try ledger.snapshot();
        defer terminals.deinit();
        for (native_owners) |owner| if (try terminals.get(owner.scope.target_namespace.shard_id) != null) return error.NonCanonicalSeedTopology;
        for (parsed.value.catalog.ranges) |range| if (try terminals.get(range.group_id) != null) return error.NonCanonicalSeedTopology;
        if (parsed.value.private_provisioning) |projection| for (projection.ranges) |range| {
            if (try terminals.get(range.group_id) != null) return error.NonCanonicalSeedTopology;
        };
    }

    const replica_catalog_path = try std.fs.path.join(alloc, &.{ data_root, "catalog.txt" });
    defer alloc.free(replica_catalog_path);
    var catalog = try raft_catalog.FileReplicaCatalog.init(alloc, replica_catalog_path);
    defer catalog.deinit();

    for (parsed.value.replicas) |replica| {
        const snapshot_root = try std.fs.path.join(alloc, &.{ request.raw_generation_root, replica.snapshot_path });
        defer alloc.free(snapshot_root);
        const relative_db_path = try std.fmt.allocPrint(alloc, "group-{d}/table-db", .{replica.group_id});
        defer alloc.free(relative_db_path);
        const db_path = try std.fs.path.join(alloc, &.{ replicas_root, relative_db_path });
        defer alloc.free(db_path);

        var transition = try generation_lifecycle.beginProcessExclusiveWithIo(db_path, io);
        defer transition.deinit();
        var staged = try transition.beginStaging();
        defer staged.deinit();
        try @import("../server_db_adapter.zig").restoreAuthenticatedReplicaToStagedGeneration(&staged, alloc, snapshot_root, staged.path(), .{
            .identity_namespace = .{
                .table_id = replica.identity_table_id,
                .shard_id = replica.identity_shard_id,
                .range_id = replica.identity_range_id,
            },
            .start_index_workers = false,
            .start_optional_runtimes = false,
        }, .{
            .table_id = replica.identity_table_id,
            .shard_id = replica.identity_shard_id,
            .range_id = replica.identity_range_id,
        });
        try verifyReplicaRowPolicy(alloc, staged.path(), replica, parsed.value.catalog.policy_install_snapshots);
        for (initial_owners) |owner| {
            if (owner.range.group_id != replica.group_id) continue;
            const hidden = @import("antfly_local_sources").storage_db_relational_initial_child_publication;
            const descriptor = owner.descriptor;
            const expected: hidden.Bootstrap = .{
                .plan_id = descriptor.plan_id,
                .plan_digest = descriptor.plan_digest,
                .namespace = descriptor.namespace,
                .schema_version = descriptor.schema_version,
                .schema_digest = descriptor.schema_digest,
                .public_schema_json_digest = descriptor.public_schema_json_digest,
                .catalog_digest = descriptor.catalog_digest,
            };
            var verified = try db_mod.DB.open(alloc, staged.path(), .{
                .open_mode = .query_readonly,
                .primary_only_readonly = true,
                .identity_namespace = descriptor.namespace,
                .initial_child_bootstrap = expected,
                .start_index_workers = false,
                .start_optional_runtimes = false,
            });
            defer verified.close();
            try verified.verifyColdInitialChildSeed(expected);
        }
        var native_hot_standby_owner = false;
        for (native_owners) |owner| {
            if (owner.scope.target_namespace.shard_id != replica.group_id) continue;
            native_hot_standby_owner = true;
            var verified = try db_mod.DB.open(alloc, staged.path(), .{ .open_mode = .query_readonly, .primary_only_readonly = true, .identity_namespace = owner.scope.target_namespace, .start_index_workers = false, .start_optional_runtimes = false });
            defer verified.close();
            var bootstrap = (try verified.readRestoreStagingBootstrap(alloc)) orelse return error.SeedReplicaIdentityMismatch;
            defer bootstrap.deinit();
            const actual = try bootstrap.value.encode(alloc);
            defer alloc.free(actual);
            const expected = try owner.encode(alloc);
            defer alloc.free(expected);
            if (!std.mem.eql(u8, actual, expected)) return error.SeedReplicaIdentityMismatch;
            var progress = (try verified.restoreStagingStatus(alloc)) orelse return error.SeedReplicaIdentityMismatch;
            defer progress.deinit();
            if (!std.mem.eql(u8, &progress.value.scope.digest(), &owner.scope.digest())) return error.SeedReplicaIdentityMismatch;
        }
        if (try staged.publish() != .durable) return error.LiveDBPublicationConflict;
        // Stream authority reconstructs an owner, not Raft membership. The
        // independent registry keeps it discoverable for replay and reseeding.
        if (native_hot_standby_owner) continue;
        try catalog.catalog().upsertReplica(.{
            .group_id = replica.group_id,
            .replica_id = request.target_replica_id,
            .local_node_id = request.target_local_node_id,
            .bootstrap_mode = .persisted,
            .metadata_version = parsed.value.catalog.epoch,
        });
    }

    for (parsed.value.extension_artifacts) |artifact| {
        const source = try std.fs.path.join(alloc, &.{ request.raw_generation_root, artifact.path });
        defer alloc.free(source);
        const relative = artifact.path["extensions/".len..];
        const destination = try std.fs.path.join(alloc, &.{ extension_root, relative });
        defer alloc.free(destination);
        try seed_files.copy(io, source, destination);
    }

    try fs_paths.syncDirPortable(io, request.live_installing_root);
    const files = try collectMaterializedFiles(alloc, io, request.live_installing_root);
    defer freeMaterializedFiles(alloc, files);
    var total_bytes: u64 = 0;
    for (files) |file| total_bytes = std.math.add(u64, total_bytes, file.size_bytes) catch return error.MaterializedSeedTooLarge;
    const aggregate_sha256 = aggregateFiles(files);
    var topology_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(topology_json, &topology_digest, .{});
    var topology_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&topology_sha256, &topology_digest);

    const receipt_json = try std.json.Stringify.valueAlloc(alloc, MaterializedReceipt{
        .generation = request.generation,
        .seed_receipt_sha256 = request.seed_receipt_sha256,
        .capture_receipt_sha256 = request.capture_receipt_sha256,
        .raw_manifest_sha256 = request.raw_manifest_sha256,
        .raw_aggregate_sha256 = request.raw_aggregate_sha256,
        .target_local_node_id = request.target_local_node_id,
        .target_replica_id = request.target_replica_id,
        .topology_sha256 = &topology_sha256,
        .minimum_artifact_journal_reader = parsed.value.minimum_artifact_journal_reader,
        .metadata_authority = metadata_authority,
        .aggregate_sha256 = &aggregate_sha256,
        .file_count = files.len,
        .total_bytes = total_bytes,
        .files = files,
    }, .{ .emit_null_optional_fields = false });
    errdefer alloc.free(receipt_json);
    const receipt_path = try std.fs.path.join(alloc, &.{ request.live_installing_root, materialized_receipt_name });
    defer alloc.free(receipt_path);
    try writeNewFileDurably(io, receipt_path, receipt_json);
    try fs_paths.syncDirPortable(io, request.live_installing_root);

    var receipt_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(receipt_json, &receipt_digest, .{});
    var receipt_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&receipt_sha256, &receipt_digest);
    return .{
        .receipt_json = receipt_json,
        .receipt_sha256 = receipt_sha256,
        .aggregate_sha256 = aggregate_sha256,
        .retained = retained,
    };
}

pub fn validatePublishedBeforeRuntime(
    alloc: Allocator,
    live_root: []const u8,
    installation: Installation,
    expected_receipt_sha256: []const u8,
) !void {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const receipt_path = try std.fs.path.join(alloc, &.{ live_root, materialized_receipt_name });
    defer alloc.free(receipt_path);
    const receipt_json = try readFileAlloc(io_impl.io(), alloc, receipt_path, max_materialized_receipt_bytes);
    defer alloc.free(receipt_json);
    try expectSha256(receipt_json, expected_receipt_sha256, error.MaterializedReceiptDigestMismatch);
    var parsed = record_reader.parseFromSlice(MaterializedReceipt, alloc, receipt_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidMaterializedReceipt;
    defer parsed.deinit();
    try installation.require(parsed.value);
    try validateMaterializedFiles(alloc, io_impl.io(), live_root, parsed.value);
    // A retry may have recovered a previously published live directory.
    // Reopen its encrypted authority before making the active pointer durable.
    const keys = try seed_topology.metadataKeyring();
    if (keys != null or parsed.value.metadata_authority != null) {
        var store = try openPublishedMetadata(alloc, live_root, keys, parsed.value.metadata_authority);
        defer store.deinit();
    }
}

fn readTopologyJson(alloc: Allocator, io: std.Io, raw_generation_root: []const u8) ![]u8 {
    const topology_path = try std.fs.path.join(alloc, &.{ raw_generation_root, topology_name });
    defer alloc.free(topology_path);
    return readFileAlloc(io, alloc, topology_path, max_topology_bytes);
}

fn parseBoundTopology(
    alloc: Allocator,
    topology_json: []const u8,
    receipt: MaterializedReceipt,
    metadata_keys: ?[]const u8,
) !std.json.Parsed(Topology) {
    try expectSha256(topology_json, receipt.topology_sha256, error.MaterializedTopologyMismatch);
    var topology = record_reader.parseFromSlice(Topology, alloc, topology_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidSeedTopology;
    errdefer topology.deinit();
    try seed_topology.requireMetadataCheckpoint(topology.value, metadata_keys);
    if (!std.mem.eql(u8, topology.value.generation, receipt.generation) or
        topology.value.minimum_artifact_journal_reader != receipt.minimum_artifact_journal_reader)
        return error.MaterializedTopologyMismatch;
    if ((metadata_keys != null) != (receipt.metadata_authority != null)) return error.InvalidMaterializedReceipt;
    return topology;
}

pub fn loadPublishedEvidence(alloc: Allocator, raw_generation_root: []const u8, live_root: []const u8, installation: Installation) !PublishedEvidence {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const receipt_path = try std.fs.path.join(alloc, &.{ live_root, materialized_receipt_name });
    defer alloc.free(receipt_path);
    const receipt_json = try readFileAlloc(io_impl.io(), alloc, receipt_path, max_materialized_receipt_bytes);
    errdefer alloc.free(receipt_json);
    var parsed = record_reader.parseFromSlice(MaterializedReceipt, alloc, receipt_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidMaterializedReceipt;
    defer parsed.deinit();
    try installation.require(parsed.value);
    const topology_json = try readTopologyJson(alloc, io_impl.io(), raw_generation_root);
    defer alloc.free(topology_json);
    const metadata_keys = try seed_topology.metadataKeyring();
    var topology = try parseBoundTopology(alloc, topology_json, parsed.value, metadata_keys);
    defer topology.deinit();
    const retained = try seed_topology.openRetainedSeeds(alloc, io_impl.io(), raw_generation_root, installation.generation, topology.value, metadata_keys);
    var receipt_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(receipt_json, &receipt_digest, .{});
    var receipt_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&receipt_sha256, &receipt_digest);
    var aggregate_sha256: [Sha256.digest_length * 2]u8 = undefined;
    @memcpy(&aggregate_sha256, parsed.value.aggregate_sha256);
    return .{
        .receipt_json = receipt_json,
        .receipt_sha256 = receipt_sha256,
        .aggregate_sha256 = aggregate_sha256,
        .retained = retained,
    };
}

/// Restart only needs the current live keys. Activation and permission to
/// discard older recovery sources also require the immutable archives to
/// decrypt, even if the live wrapping keys have since changed.
pub const RecoveryUse = enum { restart, verify_archives };

/// Startup validation intentionally does not hash mutable runtime files. It
/// checks the immutable materialization marker and opens every declared DB with
/// its exact logical identity; normal storage recovery validates file framing.
pub fn validateRuntimeIdentity(
    alloc: Allocator,
    raw_generation_root: []const u8,
    live_root: []const u8,
    installation: Installation,
    expected_receipt_sha256: []const u8,
    expected_aggregate_sha256: []const u8,
    use: RecoveryUse,
) !?seed_topology.RetainedSeeds {
    return validateRuntimeIdentityWithMetadataKeyring(alloc, raw_generation_root, live_root, installation, expected_receipt_sha256, expected_aggregate_sha256, use, try seed_topology.metadataKeyring());
}

fn validateRuntimeIdentityWithMetadataKeyring(
    alloc: Allocator,
    raw_generation_root: []const u8,
    live_root: []const u8,
    installation: Installation,
    expected_receipt_sha256: []const u8,
    expected_aggregate_sha256: []const u8,
    use: RecoveryUse,
    metadata_keys: ?[]const u8,
) !?seed_topology.RetainedSeeds {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const receipt_path = try std.fs.path.join(alloc, &.{ live_root, materialized_receipt_name });
    defer alloc.free(receipt_path);
    const receipt_json = try readFileAlloc(io_impl.io(), alloc, receipt_path, max_materialized_receipt_bytes);
    defer alloc.free(receipt_json);
    try expectSha256(receipt_json, expected_receipt_sha256, error.MaterializedReceiptDigestMismatch);
    var receipt = record_reader.parseFromSlice(MaterializedReceipt, alloc, receipt_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidMaterializedReceipt;
    defer receipt.deinit();
    try installation.require(receipt.value);
    const aggregate = aggregateFiles(receipt.value.files);
    if (!std.mem.eql(u8, &aggregate, expected_aggregate_sha256) or
        !std.mem.eql(u8, &aggregate, receipt.value.aggregate_sha256)) return error.MaterializedAggregateMismatch;

    const topology_json = try readTopologyJson(alloc, io_impl.io(), raw_generation_root);
    defer alloc.free(topology_json);
    var topology = try parseBoundTopology(alloc, topology_json, receipt.value, metadata_keys);
    defer topology.deinit();
    const retained = switch (use) {
        .restart => null,
        .verify_archives => try seed_topology.openRetainedSeeds(alloc, io_impl.io(), raw_generation_root, installation.generation, topology.value, metadata_keys),
    };
    if (topology.value.auth_enabled) {
        const auth_root = try std.fs.path.join(alloc, &.{ live_root, "metadata/auth" });
        defer alloc.free(auth_root);
        var auth_dir = std.Io.Dir.cwd().openDir(io_impl.io(), auth_root, .{}) catch
            return error.LiveAuthStoreMissing;
        auth_dir.close(io_impl.io());
    }

    const data_catalog_path = try std.fs.path.join(alloc, &.{ live_root, "data/catalog.txt" });
    defer alloc.free(data_catalog_path);
    var catalog = try raft_catalog.FileReplicaCatalog.init(alloc, data_catalog_path);
    defer catalog.deinit();
    const records = try catalog.catalog().listReplicas(alloc);
    defer raft_catalog.freeReplicaRecords(alloc, records);
    // Replay can create and retire tables after installation. Use the live
    // durable catalog to decide whether a seeded shard is still expected.
    const Provisioning = @import("../../metadata/restore_staging.zig").ProvisioningProjection;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var policy_snapshots = topology.value.catalog.policy_install_snapshots;
    var live_projection: ?Provisioning = null;
    defer if (live_projection) |*projection| projection.deinit(alloc);
    if (topology.value.standalone_metadata != null) {
        var metadata_store = try openPublishedMetadata(alloc, live_root, metadata_keys, receipt.value.metadata_authority);
        defer metadata_store.deinit();
        const revision = try metadata_store.standaloneRevision();
        if (revision < topology.value.catalog.epoch) return error.SeedMetadataTopologyMismatch;
        if (revision > topology.value.catalog.epoch) {
            const group_id = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
            live_projection = try metadata_store.captureProvisioningCatalog(alloc, group_id);
            policy_snapshots = try metadata_store.captureServingPolicyInstallSnapshots(arena.allocator(), group_id);
        }
    }
    if (live_projection == null and records.len != topology.value.replicas.len) return error.LiveReplicaCatalogMismatch;

    for (records) |record| {
        if (record.local_node_id != receipt.value.target_local_node_id or
            record.replica_id != receipt.value.target_replica_id) return error.LiveReplicaCatalogMismatch;
    }
    for (topology.value.replicas) |replica| {
        if (live_projection) |projection| {
            var still_owned = false;
            for (projection.ranges) |range| {
                if (range.group_id != replica.group_id) continue;
                if (range.table_id != replica.identity_table_id or
                    range.doc_identity_shard_id != replica.identity_shard_id or
                    range.doc_identity_range_id != replica.identity_range_id) return error.SeedReplicaIdentityMismatch;
                still_owned = true;
                break;
            }
            if (!still_owned) continue;
        }
        for (records) |record| {
            if (record.group_id == replica.group_id and record.bootstrap_mode == .persisted) break;
        } else return error.LiveReplicaCatalogMismatch;
        const db_path = try std.fmt.allocPrint(alloc, "{s}/data/replicas/group-{d}/table-db", .{ live_root, replica.group_id });
        defer alloc.free(db_path);
        var db = try db_mod.DB.open(alloc, db_path, .{
            .identity_namespace = .{
                .table_id = replica.identity_table_id,
                .shard_id = replica.identity_shard_id,
                .range_id = replica.identity_range_id,
            },
            .start_index_workers = false,
            .start_optional_runtimes = false,
        });
        defer db.close();
        try verifyOpenedReplicaRowPolicy(alloc, &db, replica.identity_table_id, policy_snapshots);
    }
    return retained;
}

/// A metadata seed is not sufficient if the physical owner carries a stale
/// policy generation. Validate the exact immutable installed program before
/// publishing a staged generation and again before promotion/reopen.
fn verifyReplicaRowPolicy(
    alloc: Allocator,
    db_path: []const u8,
    replica: ReplicaSnapshot,
    programs: []const @import("antfly_local_sources").system_catalog_policies.InstallSnapshot,
) !void {
    var db = try db_mod.DB.open(alloc, db_path, .{
        .open_mode = .query_readonly,
        .primary_only_readonly = true,
        .identity_namespace = .{
            .table_id = replica.identity_table_id,
            .shard_id = replica.identity_shard_id,
            .range_id = replica.identity_range_id,
        },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try verifyOpenedReplicaRowPolicy(alloc, &db, replica.identity_table_id, programs);
}

fn verifyOpenedReplicaRowPolicy(
    alloc: Allocator,
    db: *db_mod.DB,
    table_id: u64,
    programs: []const @import("antfly_local_sources").system_catalog_policies.InstallSnapshot,
) !void {
    var expected: ?*const @import("antfly_local_sources").system_catalog_policies.InstallSnapshot = null;
    for (programs) |*program| if (program.table_id == table_id) {
        if (expected != null) return error.SeedMetadataTopologyMismatch;
        expected = program;
    };
    if (expected) |program| {
        if (db.core.table_catalog.row_policy_phase != .active) return error.SeedReplicaPolicyMismatch;
        const installed = if (db.local_execution.row_policy_bundle) |*bundle| bundle else return error.SeedReplicaPolicyMismatch;
        if (!(try policyInstallSnapshotsEqual(alloc, installed.parsed.value, program.*))) return error.SeedReplicaPolicyMismatch;
    } else if (db.core.table_catalog.row_policy_phase != .disabled) {
        return error.SeedReplicaPolicyMismatch;
    }
}

fn policyInstallSnapshotsEqual(
    alloc: Allocator,
    actual: @import("antfly_local_sources").system_catalog_policies.InstallSnapshot,
    expected: @import("antfly_local_sources").system_catalog_policies.InstallSnapshot,
) !bool {
    // Metadata promotes `.serving_install` to `.active` after every owner has
    // ACKed; no extra owner Raft entry rewrites the immutable installed bytes.
    // Normalize only that publication phase, never the program or epoch.
    var normalized = actual;
    if (normalized.phase == .serving_install and expected.phase == .active)
        normalized.phase = .active;
    const actual_json = try std.json.Stringify.valueAlloc(alloc, normalized, .{});
    defer alloc.free(actual_json);
    const expected_json = try std.json.Stringify.valueAlloc(alloc, expected, .{});
    defer alloc.free(expected_json);
    return std.mem.eql(u8, actual_json, expected_json);
}

fn openPublishedMetadata(alloc: Allocator, live_root: []const u8, keyring: ?[]const u8, expected: ?MetadataAuthority) !@import("../../metadata/storage/apply_store.zig").ApplyStore {
    // Released plaintext receipts omit the binding. An encrypted generation
    // can never be reopened through that compatibility path.
    if ((keyring != null) != (expected != null)) return error.InvalidMaterializedReceipt;
    const root = try std.fs.path.join(alloc, &.{ live_root, "metadata/local-state" });
    defer alloc.free(root);
    var store = try openStandaloneMetadata(alloc, root, keyring, true);
    errdefer store.deinit();
    if (expected) |authority| try authority.check(&store);
    return store;
}

fn openStandaloneMetadata(alloc: Allocator, root: []const u8, keyring: ?[]const u8, read_only: bool) !@import("../../metadata/storage/apply_store.zig").ApplyStore {
    return @import("../../metadata/storage/apply_store.zig").ApplyStore.init(alloc, .{
        .root_dir = root,
        .read_only = read_only,
        .directory_keyring = if (keyring) |path| .{
            .owner = seed_topology.metadata_owner,
            .keyring_path = path,
            .create_if_missing = !read_only,
        } else null,
    });
}

fn verifyStandaloneMetadataTopology(alloc: Allocator, store: *@import("../../metadata/storage/apply_store.zig").ApplyStore, topology: Topology) !void {
    const manager = @import("../../metadata/table_manager.zig");
    const group_id = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    if (try store.standaloneRevision() != topology.catalog.epoch) return error.SeedMetadataTopologyMismatch;
    var projection = try store.captureProvisioningCatalog(alloc, group_id);
    defer projection.deinit(alloc);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    var actual_catalog = try store.systemCatalogSnapshot(alloc, group_id);
    defer actual_catalog.deinit();
    const expected_catalog = topology.catalog.system_catalog orelse catalog.State{};
    if (actual_catalog.value.revision != expected_catalog.revision or actual_catalog.value.next_id != expected_catalog.next_id) return error.SeedMetadataTopologyMismatch;
    // The active program may differ from mutable policy drafts. Verify its
    // immutable metadata snapshot survived materialization before any owner
    // can be made routable by the promoted seed.
    const exported_bytes = (if (topology.catalog.native_checkpoint) |checkpoint|
        store.projectHotStandbyCheckpointCatalog(scratch, group_id, checkpoint)
    else
        store.exportSystemCatalog(scratch, group_id)) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.SeedMetadataTopologyMismatch,
    };
    const exported = try record_reader.parseFromSliceLeaky(@import("../../system_catalog/projection.zig").Export, scratch, exported_bytes, .{ .allocate = .alloc_always });
    const expected_programs = topology.catalog.policy_install_snapshots;
    if (exported.policy_install_snapshots.len != expected_programs.len) return error.SeedMetadataTopologyMismatch;
    for (exported.policy_install_snapshots, expected_programs) |actual_program, expected_program| {
        const actual_json = try std.json.Stringify.valueAlloc(scratch, actual_program, .{});
        const expected_json = try std.json.Stringify.valueAlloc(scratch, expected_program, .{});
        if (!std.mem.eql(u8, actual_json, expected_json)) return error.SeedMetadataTopologyMismatch;
    }
    var expected_state = try catalog.MutableState.clone(scratch, expected_catalog);
    defer expected_state.deinit();
    var actual_state = try catalog.MutableState.clone(scratch, actual_catalog.value);
    defer actual_state.deinit();
    if (actual_state.value.resources.len != expected_state.value.resources.len) return error.SeedMetadataTopologyMismatch;
    for (actual_state.value.resources) |resource| {
        const expected = expected_state.index.byId(resource.kind, resource.id) orelse return error.SeedMetadataTopologyMismatch;
        const left = try std.json.Stringify.valueAlloc(scratch, resource, .{});
        const right = try std.json.Stringify.valueAlloc(scratch, expected, .{});
        if (!std.mem.eql(u8, left, right)) return error.SeedMetadataTopologyMismatch;
    }
    const expected_tables = if (topology.private_provisioning) |private| try std.mem.concat(scratch, topology_records.TableRecord, &.{ topology.catalog.tables, private.tables }) else topology.catalog.tables;
    const expected_ranges = if (topology.private_provisioning) |private| try std.mem.concat(scratch, topology_records.RangeRecord, &.{ topology.catalog.ranges, private.ranges }) else topology.catalog.ranges;
    if (projection.tables.len != expected_tables.len or projection.ranges.len != expected_ranges.len) return error.SeedMetadataTopologyMismatch;
    var table_indices: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    var range_indices: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    for (expected_tables, 0..) |table, index| {
        const entry = try table_indices.getOrPut(scratch, table.table_id);
        if (entry.found_existing) return error.SeedMetadataTopologyMismatch;
        entry.value_ptr.* = index;
    }
    for (projection.tables) |table| {
        const index = table_indices.get(table.table_id) orelse return error.SeedMetadataTopologyMismatch;
        if (!manager.tableDefinitionsEqual(table, expected_tables[index])) return error.SeedMetadataTopologyMismatch;
    }
    for (expected_ranges, 0..) |range, index| {
        const entry = try range_indices.getOrPut(scratch, range.group_id);
        if (entry.found_existing) return error.SeedMetadataTopologyMismatch;
        entry.value_ptr.* = index;
    }
    for (projection.ranges) |range| {
        const index = range_indices.get(range.group_id) orelse return error.SeedMetadataTopologyMismatch;
        var actual = range;
        var expected = expected_ranges[index];
        // Seed descriptors make the released implicit identity explicit.
        actual.doc_identity_shard_id = manager.rangeDocIdentityShardId(actual);
        actual.doc_identity_range_id = manager.rangeDocIdentityRangeId(actual);
        expected.doc_identity_shard_id = manager.rangeDocIdentityShardId(expected);
        expected.doc_identity_range_id = manager.rangeDocIdentityRangeId(expected);
        if (!manager.rangeRecordsEqual(actual, expected)) return error.SeedMetadataTopologyMismatch;
    }
    const expected_jobs = if (topology.private_provisioning) |private| private.jobs_json else &.{};
    if (projection.jobs_json.len != expected_jobs.len) return error.SeedMetadataTopologyMismatch;
    var jobs: std.StringHashMapUnmanaged(void) = .empty;
    for (expected_jobs) |job| try jobs.put(scratch, job, {});
    for (projection.jobs_json) |job| if (!jobs.remove(job)) return error.SeedMetadataTopologyMismatch;
}

const validateTableIdentityName = seed_topology.validateTableIdentityName;

const validateLogicalCatalog = seed_topology.validateLogicalCatalog;

pub fn validateTopology(
    alloc: Allocator,
    io: std.Io,
    raw_root: []const u8,
    expected_generation: []const u8,
    topology: Topology,
) !void {
    _ = try validateForMaterialization(alloc, io, raw_root, expected_generation, topology, try seed_topology.metadataKeyring());
}

fn validateForMaterialization(
    alloc: Allocator,
    io: std.Io,
    raw_root: []const u8,
    expected_generation: []const u8,
    topology: Topology,
    metadata_keys: ?[]const u8,
) !seed_topology.RetainedSeeds {
    var proof_arena = std.heap.ArenaAllocator.init(alloc);
    defer proof_arena.deinit();
    const proof_alloc = proof_arena.allocator();
    const private = topology.private_provisioning;
    if (private) |projection| _ = try @import("../../data/private_provisioning.zig").validate(proof_alloc, topology.catalog.tables, topology.catalog.ranges, projection);
    return seed_topology.validateRetained(alloc, io, raw_root, expected_generation, topology, metadata_keys);
}

fn validateMaterializeRequest(request: MaterializeRequest) !void {
    if (!validation.isAbsoluteNormalizedPath(request.raw_generation_root) or
        !validation.isAbsoluteNormalizedPath(request.live_installing_root) or
        !validation.isIdentifier(request.generation) or request.target_local_node_id == 0 or
        request.target_replica_id == 0 or
        !isCanonicalSha256(request.seed_receipt_sha256) or
        !isCanonicalSha256(request.capture_receipt_sha256) or
        !isCanonicalSha256(request.raw_manifest_sha256) or
        !isCanonicalSha256(request.raw_aggregate_sha256)) return error.InvalidMaterializeRequest;
}

fn collectMaterializedFiles(alloc: Allocator, io: std.Io, root: []const u8) ![]MaterializedFile {
    var dir = try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true });
    defer dir.close(io);
    var walker = try dir.walk(alloc);
    defer walker.deinit();
    var files = std.ArrayListUnmanaged(MaterializedFile).empty;
    errdefer freeMaterializedFiles(alloc, files.items);
    while (try walker.next(io)) |entry| {
        if (entry.kind == .directory) continue;
        if (entry.kind != .file or !isSafeRelativePath(entry.path)) return error.UnsafeMaterializedSeedEntry;
        if (std.mem.eql(u8, entry.path, materialized_receipt_name)) continue;
        if (files.items.len >= max_files) return error.MaterializedSeedTooManyFiles;
        const path = try std.fs.path.join(alloc, &.{ root, entry.path });
        defer alloc.free(path);
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size > max_file_bytes) return error.MaterializedSeedFileTooLarge;
        const digest = try fileSha256HexAlloc(alloc, io, path);
        errdefer alloc.free(digest);
        const owned_path = try alloc.dupe(u8, entry.path);
        errdefer alloc.free(owned_path);
        try files.append(alloc, .{ .path = owned_path, .size_bytes = stat.size, .sha256 = digest });
    }
    stable_sort.sort(MaterializedFile, files.items, {}, struct {
        fn lessThan(_: void, left: MaterializedFile, right: MaterializedFile) bool {
            return std.mem.order(u8, left.path, right.path) == .lt;
        }
    }.lessThan);
    return try files.toOwnedSlice(alloc);
}

fn validateMaterializedFiles(alloc: Allocator, io: std.Io, root: []const u8, receipt: MaterializedReceipt) !void {
    var total: u64 = 0;
    for (receipt.files, 0..) |file, index| {
        if (!isSafeRelativePath(file.path) or !isCanonicalSha256(file.sha256)) return error.InvalidMaterializedReceipt;
        if (index > 0 and std.mem.order(u8, receipt.files[index - 1].path, file.path) != .lt) return error.InvalidMaterializedReceipt;
        const path = try std.fs.path.join(alloc, &.{ root, file.path });
        defer alloc.free(path);
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size != file.size_bytes) return error.MaterializedFileMismatch;
        try expectFileSha256(io, alloc, path, file.sha256);
        total = std.math.add(u64, total, file.size_bytes) catch return error.MaterializedSeedTooLarge;
    }
    if (total != receipt.total_bytes) return error.InvalidMaterializedReceipt;
    const aggregate = aggregateFiles(receipt.files);
    if (!std.mem.eql(u8, &aggregate, receipt.aggregate_sha256)) return error.MaterializedAggregateMismatch;
}

fn aggregateFiles(files: []const MaterializedFile) [Sha256.digest_length * 2]u8 {
    var hasher = Sha256.init(.{});
    hasher.update("antfly-ha-materialized-v1\x00");
    for (files) |file| {
        var len_buf: [8]u8 = undefined;
        std.mem.writeInt(u64, &len_buf, file.path.len, .big);
        hasher.update(&len_buf);
        hasher.update(file.path);
        std.mem.writeInt(u64, &len_buf, file.size_bytes, .big);
        hasher.update(&len_buf);
        hasher.update(file.sha256);
    }
    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    var encoded: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&encoded, &digest);
    return encoded;
}

fn freeMaterializedFiles(alloc: Allocator, files: []MaterializedFile) void {
    for (files) |file| {
        alloc.free(file.path);
        alloc.free(file.sha256);
    }
    if (files.len > 0) alloc.free(files);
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

fn writeNewFileDurably(io: std.Io, path: []const u8, body: []const u8) !void {
    const parent = std.fs.path.dirname(path) orelse return error.InvalidMaterializedPath;
    try fs_paths.createDirPathPortable(io, parent);
    var file = try std.Io.Dir.cwd().createFile(io, path, .{ .exclusive = true, .permissions = seed_files.permissions });
    defer file.close(io);
    try file.writeStreamingAll(io, body);
    try file.sync(io);
    try fs_paths.syncDirPortable(io, parent);
}

fn expectSha256(body: []const u8, expected: []const u8, mismatch: anyerror) !void {
    if (!isCanonicalSha256(expected)) return mismatch;
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(body, &digest, .{});
    var encoded: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&encoded, &digest);
    if (!std.mem.eql(u8, &encoded, expected)) return mismatch;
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

fn readFileAlloc(io: std.Io, alloc: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    return try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(max_bytes));
}

fn pathExists(io: std.Io, path: []const u8) !bool {
    std.Io.Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

test "storage.ha physical owner policy snapshot must equal metadata seed program" {
    const policies = @import("antfly_local_sources").system_catalog_policies;
    const base: policies.InstallSnapshot = .{
        .table_id = 7,
        .schema_version = 1,
        .schema_digest = @splat(3),
        .policy_generation = 4,
        .catalog_epoch = 9,
        .phase = .active,
        .records = &.{},
        .settings = &.{},
    };
    try std.testing.expect(try policyInstallSnapshotsEqual(std.testing.allocator, base, base));
    var serving = base;
    serving.phase = .serving_install;
    try std.testing.expect(try policyInstallSnapshotsEqual(std.testing.allocator, serving, base));
    var stale = base;
    stale.catalog_epoch = 8;
    try std.testing.expect(!(try policyInstallSnapshotsEqual(std.testing.allocator, stale, base)));
    stale = base;
    stale.phase = .pending_install;
    try std.testing.expect(!(try policyInstallSnapshotsEqual(std.testing.allocator, stale, base)));
}

test "storage.ha staged owner rejects metadata policy missing from its physical catalog" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io_impl.io(), ".", alloc);
    defer alloc.free(root);
    const db_path = try std.fs.path.join(alloc, &.{ root, "table-db" });
    defer alloc.free(db_path);
    var db = try db_mod.DB.open(alloc, db_path, .{
        .identity_namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try verifyOpenedReplicaRowPolicy(alloc, &db, 7, &.{});
    const program: @import("antfly_local_sources").system_catalog_policies.InstallSnapshot = .{
        .table_id = 7,
        .schema_version = 1,
        .schema_digest = @splat(3),
        .policy_generation = 1,
        .catalog_epoch = 2,
        .phase = .active,
        .records = &.{},
        .settings = &.{},
    };
    try std.testing.expectError(error.SeedReplicaPolicyMismatch, verifyOpenedReplicaRowPolicy(alloc, &db, 7, &.{program}));
}

test "storage.ha protected owner seed accepts serving program and rejects stale promotion program" {
    const alloc = std.testing.allocator;
    const policies = @import("antfly_local_sources").system_catalog_policies;
    const schema_mod = @import("antfly_local_sources").storage_schema;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io_impl.io(), ".", alloc);
    defer alloc.free(root);
    const db_path = try std.fs.path.join(alloc, &.{ root, "table-db" });
    defer alloc.free(db_path);
    const namespace: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 };
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","enforce_types":true,"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"required":["id"],"additionalProperties":false}}}}
    ;
    var active_program: policies.InstallSnapshot = undefined;
    var records: [1]policies.Record = undefined;
    {
        var db = try db_mod.DB.open(alloc, db_path, .{ .identity_namespace = namespace, .start_index_workers = false, .start_optional_runtimes = false });
        defer db.close();
        try db.setSchemaJson(alloc, schema_json);
        const schema_bytes = try schema_mod.serializeSchema(alloc, db.core.schema.?);
        defer alloc.free(schema_bytes);
        var schema_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(schema_bytes, &schema_digest, .{});
        records[0] = .{
            .id = 1,
            .generation = 1,
            .table_id = 7,
            .schema_version = 1,
            .schema_digest = schema_digest,
            .name = "visible",
            .commands = .{ .select = true },
            .roles = &.{"PUBLIC"},
            .using = .{ .instructions = &.{.{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = true } } }}, .root = 0 },
        };
        const pending: policies.InstallSnapshot = .{
            .table_id = 7,
            .schema_version = 1,
            .schema_digest = schema_digest,
            .policy_generation = 1,
            .catalog_epoch = 2,
            .phase = .pending_install,
            .records = &records,
            .settings = &.{},
        };
        const pending_bytes = try std.json.Stringify.valueAlloc(alloc, pending, .{});
        defer alloc.free(pending_bytes);
        const range = db.core.byteRange();
        var request: policies.InstallRequest = .{
            .table_id = 7,
            .expected_generation = 1,
            .expected_catalog_epoch = 2,
            .expected_phase = .pending_install,
            .owner_group_id = 17,
            .expected_descriptor_digest = try (policies.OwnerDescriptor{
                .table_id = 7,
                .group_id = 17,
                .shard_id = 8,
                .range_id = 9,
                .schema_version = 1,
                .schema_digest = schema_digest,
                .range_start = range.start,
                .range_end = range.end,
            }).digest(),
        };
        try std.testing.expect((try db.applyReplicatedRowPolicyPublication(pending_bytes, request, .{ .term = 3, .index = 11 })) == null);
        _ = try db.loadRowPolicyReceipt(1, .pending_install);
        var serving = pending;
        serving.phase = .serving_install;
        const serving_bytes = try std.json.Stringify.valueAlloc(alloc, serving, .{});
        defer alloc.free(serving_bytes);
        request.expected_phase = .serving_install;
        try std.testing.expect((try db.applyReplicatedRowPolicyPublication(serving_bytes, request, .{ .term = 3, .index = 12 })) == null);
        _ = try db.loadRowPolicyReceipt(1, .serving_install);
        active_program = pending;
        active_program.phase = .active;
        try verifyOpenedReplicaRowPolicy(alloc, &db, 7, &.{active_program});
        var stale = active_program;
        stale.catalog_epoch = 3;
        try std.testing.expectError(error.SeedReplicaPolicyMismatch, verifyOpenedReplicaRowPolicy(alloc, &db, 7, &.{stale}));
    }
    const replica: ReplicaSnapshot = .{ .group_id = 8, .table_id = 7, .table_name = "policy", .snapshot_path = "unused", .logical_sha256 = "unused", .identity_table_id = 7, .identity_shard_id = 8, .identity_range_id = 9 };
    try verifyReplicaRowPolicy(alloc, db_path, replica, &.{active_program});
    var stale = active_program;
    stale.policy_generation = 2;
    try std.testing.expectError(error.SeedReplicaPolicyMismatch, verifyReplicaRowPolicy(alloc, db_path, replica, &.{stale}));
}

test "storage.ha system catalog seed encoding retains immutable active policy programs" {
    const alloc = std.testing.allocator;
    const policies = @import("antfly_local_sources").system_catalog_policies;
    const owner: policies.Publication.OwnerIdentity = .{ .group_id = 77, .descriptor_digest = @splat(4) };
    const pending: policies.Publication.OwnerAck = .{ .owner = owner, .catalog_epoch = 2, .phase = .pending_install, .applied_term = 1, .applied_index = 2, .bundle_digest = @splat(5) };
    var serving = pending;
    serving.phase = .serving_install;
    serving.applied_index = 3;
    const publication: policies.Publication = .{
        .table_id = 7,
        .schema_version = 1,
        .schema_digest = @splat(3),
        .generation = 1,
        .catalog_epoch = 2,
        .phase = .active,
        .required_owners = &.{owner},
        .acknowledged_owners = &.{pending},
        .serving_acknowledged_owners = &.{serving},
    };
    // No policy records is a real enabled/default-deny program, not disabled.
    const program: policies.InstallSnapshot = .{
        .table_id = 7,
        .schema_version = 1,
        .schema_digest = @splat(3),
        .policy_generation = 1,
        .catalog_epoch = 2,
        .phase = .active,
        .records = &.{},
        .settings = &.{},
    };
    var tables = [_]topology_records.TableRecord{.{ .table_id = 7, .name = "table:7" }};
    const exported: @import("../../system_catalog/projection.zig").Export = .{
        .epoch = 7,
        .tables = &tables,
        .ranges = &.{},
        .system_catalog = .{ .revision = 2, .next_id = 8, .resources = &.{.{ .kind = .table, .id = 7, .parent_id = 2, .name = "events", .storage_name = "table:7" }}, .policy_publications = &.{publication} },
        .policy_install_snapshots = &.{program},
    };
    const borrowed = LogicalCatalog.fromExport(exported);
    try std.testing.expect(borrowed.policy_install_snapshots.ptr == exported.policy_install_snapshots.ptr);
    try validateLogicalCatalog(alloc, 4, borrowed);
    const bytes = try std.json.Stringify.valueAlloc(alloc, borrowed, .{});
    defer alloc.free(bytes);
    var decoded = try std.json.parseFromSlice(LogicalCatalog, alloc, bytes, .{});
    defer decoded.deinit();
    try validateLogicalCatalog(alloc, 4, decoded.value);
    try std.testing.expectEqualDeep(program, decoded.value.policy_install_snapshots[0]);
    try std.testing.expectEqualDeep(publication, decoded.value.system_catalog.?.policy_publications[0]);
    decoded.value.policy_install_snapshots = &.{};
    try std.testing.expectError(error.InvalidSeedTopology, validateLogicalCatalog(alloc, 4, decoded.value));
}

test "storage.hot_standby metadata protection binds the restarted pointer to the installed directory and incarnation" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const raw = try tmp.dir.realPathFileAlloc(io, ".", scratch);
    const live = try std.fs.path.join(scratch, &.{ raw, "live" });
    const root = try std.fs.path.join(scratch, &.{ live, "metadata/local-state" });
    try fs_paths.createDirPathPortable(io, try std.fs.path.join(scratch, &.{ live, "data" }));
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"meta","keys":[{"id":"meta","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const ring = try tmp.dir.realPathFileAlloc(io, "ring", scratch);
    const generation = "fresh-1";
    const seed = try std.fs.path.join(scratch, &.{ raw, seed_topology.protected_metadata_name });
    var authority: MetadataAuthority = undefined;
    const captured = capture: {
        var store = try openStandaloneMetadata(a, root, ring, false);
        defer store.deinit();
        try t.expectError(error.SeedMetadataTopologyMismatch, MetadataAuthority.capture(&store));
        try store.replaceStandaloneCatalog(group, 0, &.{}, &.{}, "{}");
        // Initialization is a durable command that advances the revision.
        // Bootstrap the catalog before selecting that incarnation.
        try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = @splat('1') });
        authority = try MetadataAuthority.capture(&store);
        break :capture try store.captureProtectedHotStandbyCatalogCheckpoint(a, io, group, seed, generation, ring);
    };
    defer captured.deinit(a);
    const logical = try std.json.parseFromSliceLeaky(@import("../../system_catalog/projection.zig").Export, scratch, captured.catalog_json, .{});
    const digest = std.fmt.bytesToHex(captured.checkpoint.sha256, .lower);
    const topology_json = try std.json.Stringify.valueAlloc(scratch, Topology{
        .format_version = topology_format_version,
        .minimum_artifact_journal_reader = seed_topology.minimum_artifact_journal_reader,
        .generation = generation,
        .catalog = LogicalCatalog.fromExport(logical),
        .replicas = &.{},
        .standalone_metadata = .{ .path = seed_topology.protected_metadata_name, .size_bytes = captured.checkpoint.size_bytes, .sha256 = &digest },
    }, .{});
    try tmp.dir.writeFile(io, .{ .sub_path = topology_name, .data = topology_json });
    {
        // The original archive and parse buffers have been released when
        // activation resumes a generation. Re-enroll from the exact seed.
        const topology = try std.json.parseFromSliceLeaky(Topology, scratch, topology_json, .{});
        const retained = try seed_topology.openRetainedSeeds(a, io, raw, generation, topology, ring);
        try t.expect(retained.auth == null);
        const dependency = retained.metadata.?.envelope.descriptor();
        try t.expectEqualStrings("meta", dependency.key_reference);
        try t.expectEqualStrings("antfly/standby/metadata-seed/v1", dependency.scope);
        try t.expectEqual(.backup_stream, dependency.role);
        try t.expectEqualDeep(captured.checkpoint.sha256, retained.metadata.?.sha256);
        try t.expectError(error.InvalidSeedGeneration, seed_topology.openRetainedSeeds(a, io, raw, "other", topology, ring));
        try t.expectError(error.SeedLogicalDigestMismatch, retained.metadata.?.require(generation, "invalid"));
    }
    var hash: [32]u8 = undefined;
    Sha256.hash(topology_json, &hash, .{});
    const topology_hash = std.fmt.bytesToHex(hash, .lower);
    const files = try collectMaterializedFiles(a, io, live);
    defer freeMaterializedFiles(a, files);
    const aggregate = aggregateFiles(files);
    var total: u64 = 0;
    for (files) |file| total += file.size_bytes;
    var receipt = MaterializedReceipt{
        .generation = generation,
        .seed_receipt_sha256 = &digest,
        .capture_receipt_sha256 = &digest,
        .raw_manifest_sha256 = &digest,
        .raw_aggregate_sha256 = &digest,
        .target_local_node_id = 1,
        .target_replica_id = 1,
        .topology_sha256 = &topology_hash,
        .aggregate_sha256 = &aggregate,
        .file_count = files.len,
        .total_bytes = total,
        .files = files,
    };
    const historical = try std.json.Stringify.valueAlloc(scratch, receipt, .{ .emit_null_optional_fields = false });
    try t.expect(std.mem.indexOf(u8, historical, "metadata_authority") == null);
    try t.expect(std.mem.indexOf(u8, historical, "minimum_artifact_journal_reader") == null);
    try t.expect((try std.json.parseFromSliceLeaky(MaterializedReceipt, scratch, historical, .{})).metadata_authority == null);
    receipt.metadata_authority = authority;
    try t.expectError(error.MaterializedTopologyMismatch, parseBoundTopology(a, topology_json, receipt, ring));
    receipt.minimum_artifact_journal_reader = seed_topology.minimum_artifact_journal_reader;
    const encoded = try std.json.Stringify.valueAlloc(scratch, receipt, .{});
    try tmp.dir.writeFile(io, .{ .sub_path = "live/" ++ materialized_receipt_name, .data = encoded });
    Sha256.hash(encoded, &hash, .{});
    const pointer = std.fmt.bytesToHex(hash, .lower);
    const installation = Installation{
        .generation = generation,
        .target_local_node_id = 1,
        .target_replica_id = 1,
        .source = .{
            .seed_receipt_sha256 = &digest,
            .capture_receipt_sha256 = &digest,
            .manifest_sha256 = &digest,
            .aggregate_sha256 = &digest,
            .manifest_id = "seed",
            .backup_lsn = 1,
            .checkpoint_lsn = 2,
        },
    };
    const reopened = (try validateRuntimeIdentityWithMetadataKeyring(a, raw, live, installation, &pointer, &aggregate, .verify_archives, ring)).?;
    try t.expectEqualStrings("meta", reopened.metadata.?.envelope.descriptor().key_reference);
    try t.expectError(error.MaterializedReceiptDigestMismatch, validateRuntimeIdentityWithMetadataKeyring(a, raw, live, installation, &digest, &aggregate, .restart, ring));
    try t.expectError(error.MaterializedAggregateMismatch, validateRuntimeIdentityWithMetadataKeyring(a, raw, live, installation, &pointer, &digest, .restart, ring));
    try t.expectError(error.InvalidMaterializedReceipt, openPublishedMetadata(a, live, ring, null));
    try t.expectError(error.InvalidMaterializedReceipt, openPublishedMetadata(a, live, null, authority));
    var wrong = authority;
    wrong.incarnation = @splat('2');
    try t.expectError(error.SeedMetadataTopologyMismatch, openPublishedMetadata(a, live, ring, wrong));

    // Restoring the same authenticated seed twice produces the same catalog
    // incarnation and revision, but these are two different physical stores.
    const second = try std.fs.path.join(scratch, &.{ raw, "second" });
    {
        var other = try openStandaloneMetadata(a, try std.fs.path.join(scratch, &.{ second, "metadata/local-state" }), ring, false);
        defer other.deinit();
        try other.importProtectedHotStandbyCheckpoint(io, seed, generation, ring, captured.checkpoint);
        const fresh = try MetadataAuthority.capture(&other);
        try t.expectEqualDeep(authority.incarnation, fresh.incarnation);
        try t.expect(!std.mem.eql(u8, &authority.scope_id, &fresh.scope_id));
    }
    try t.expectError(error.SeedMetadataTopologyMismatch, openPublishedMetadata(a, second, ring, authority));
    {
        var store = try openStandaloneMetadata(a, root, ring, false);
        defer store.deinit();
        const prior = try store.standaloneRevision();
        try t.expect(prior >= logical.epoch);
        try store.updateStandaloneCatalog(group, prior, .{ .auxiliary_json = "{}" });
        try t.expect(try store.standaloneRevision() > prior);
    }
    const advanced = (try validateRuntimeIdentityWithMetadataKeyring(a, raw, live, installation, &pointer, &aggregate, .verify_archives, ring)).?;
    try t.expectEqualDeep(reopened, advanced);
    // The live metadata store still opens. Its successful recovery alone
    // cannot authorize cleanup if the retained recovery archive is lost.
    try tmp.dir.writeFile(io, .{ .sub_path = seed_topology.protected_metadata_name, .data = "" });
    try t.expectError(error.InvalidStandaloneMetadataCheckpoint, validateRuntimeIdentityWithMetadataKeyring(a, raw, live, installation, &pointer, &aggregate, .verify_archives, ring));
    // A live-only identity check does not claim the separate recovery keys.
    // The caller still checks the staged raw generation's file digests.
    try t.expect(try validateRuntimeIdentityWithMetadataKeyring(a, raw, live, installation, &pointer, &aggregate, .restart, ring) == null);
}

test "storage.hot_standby metadata protection fixes the seed format and requires its catalog digest" {
    const missing = error.InvalidStandaloneMetadataCheckpoint;
    const checkpoint: @import("../../system_catalog/projection.zig").Export.NativeCheckpoint = .{ .size_bytes = 1234, .sha256 = @splat(7) };
    const hex = std.fmt.bytesToHex(checkpoint.sha256, .lower);
    var topology: Topology = .{
        .format_version = 4,
        .generation = "keyed-cut",
        .catalog = .{ .epoch = 1, .tables = &.{}, .ranges = &.{}, .system_catalog = .{} },
        .replicas = &.{},
    };
    try seed_topology.requireMetadataCheckpoint(topology, null);
    try std.testing.expectError(missing, seed_topology.requireMetadataCheckpoint(topology, "keys"));
    topology.standalone_metadata = .{ .path = seed_topology.protected_metadata_name, .size_bytes = checkpoint.size_bytes, .sha256 = &hex };
    try std.testing.expectError(missing, seed_topology.requireMetadataCheckpoint(topology, "keys"));
    topology.catalog.native_checkpoint = checkpoint;
    try seed_topology.requireMetadataCheckpoint(topology, "keys");
    topology.format_version = 3;
    try std.testing.expectError(missing, seed_topology.requireMetadataCheckpoint(topology, "keys"));
    topology.format_version = seed_topology.topology_format_version;
    try std.testing.expectError(error.InvalidSeedTopology, seed_topology.requireMetadataCheckpoint(topology, "keys"));
    topology.minimum_artifact_journal_reader = seed_topology.minimum_artifact_journal_reader;
    try seed_topology.requireMetadataCheckpoint(topology, "keys");
    try std.testing.expectError(missing, seed_topology.requireMetadataCheckpoint(topology, null));
    topology.standalone_metadata.?.path = standalone_metadata_name;
    try seed_topology.requireMetadataCheckpoint(topology, null);
    try std.testing.expectError(missing, seed_topology.requireMetadataCheckpoint(topology, "keys"));
    topology.standalone_metadata = null;
    try std.testing.expectError(missing, seed_topology.requireMetadataCheckpoint(topology, "keys"));
}

test "sequence catalog seed projection requires the exact native artifact even without live sequences" {
    const a = std.testing.allocator;
    const checkpoint: @import("../../system_catalog/projection.zig").Export.NativeCheckpoint = .{ .size_bytes = 1234, .sha256 = @splat(7) };
    const hex = std.fmt.bytesToHex(checkpoint.sha256, .lower);
    var topology: Topology = .{ .format_version = 4, .generation = "sequence-cut", .catalog = .{ .epoch = 1, .tables = &.{}, .ranges = &.{}, .system_catalog = .{}, .native_checkpoint = checkpoint }, .replicas = &.{} };
    try std.testing.expectError(error.InvalidStandaloneMetadataCheckpoint, seed_topology.validateCatalogCheckpoint(topology));
    topology.standalone_metadata = .{ .path = standalone_metadata_name, .size_bytes = checkpoint.size_bytes, .sha256 = &hex };
    try seed_topology.validateCatalogCheckpoint(topology);
    try validateLogicalCatalog(a, 4, topology.catalog);
    const bytes = try std.json.Stringify.valueAlloc(a, topology, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Topology, a, bytes, .{});
    defer decoded.deinit();
    try seed_topology.validateCatalogCheckpoint(decoded.value);
    try std.testing.expectEqualDeep(checkpoint, decoded.value.catalog.native_checkpoint.?);
    topology.standalone_metadata.?.size_bytes += 1;
    try std.testing.expectError(error.InvalidStandaloneMetadataCheckpoint, seed_topology.validateCatalogCheckpoint(topology));
    topology.standalone_metadata.?.size_bytes = checkpoint.size_bytes;
    topology.standalone_metadata.?.sha256 = "0000000000000000000000000000000000000000000000000000000000000000";
    try std.testing.expectError(error.InvalidStandaloneMetadataCheckpoint, seed_topology.validateCatalogCheckpoint(topology));
}

test "storage.ha system catalog seed versions require complete logical identities" {
    const alloc = std.testing.allocator;
    const legacy: LogicalCatalog = .{ .epoch = 1, .tables = &.{}, .ranges = &.{} };
    try validateLogicalCatalog(alloc, 3, legacy);
    try std.testing.expectError(error.InvalidSeedTopology, validateLogicalCatalog(alloc, 4, legacy));
    var current = legacy;
    current.system_catalog = .{};
    try validateLogicalCatalog(alloc, 4, current);
    current.system_catalog = .{ .revision = 1, .next_id = 5, .resources = &.{
        .{ .kind = .database, .id = 3, .name = "analytics" },
        .{ .kind = .namespace, .id = 4, .parent_id = 3, .name = "serving" },
        .{ .kind = .table, .id = 99, .parent_id = 4, .name = "events", .storage_name = "table:99" },
    } };
    try std.testing.expectError(error.InvalidSeedTopology, validateLogicalCatalog(alloc, 4, current));
    current.tables = &.{.{ .table_id = 99, .name = "table:99" }};
    try validateLogicalCatalog(alloc, 4, current);
    current.tables = &.{.{ .table_id = 99, .name = "replacement" }};
    try std.testing.expectError(error.InvalidSeedTopology, validateLogicalCatalog(alloc, 4, current));
}

test "storage.ha system catalog portable table names preserve literal and restore identities" {
    const domain = @import("antfly_local_sources").system_catalog_domain;
    for ([_][]const u8{ "docs", "sales/archive", "..", "docs table", "*" }) |name| try validateTableIdentityName(name);
    try std.testing.expectError(error.InvalidSeedTopology, validateTableIdentityName("bad\nname"));
    const component: [domain.max_name_bytes]u8 = @splat('a');
    const restore = try domain.restoreStorageNameAlloc(std.testing.allocator, "table:00000000000000000000000000000000", .{ .database = &component, .namespace = &component, .table = &component });
    defer std.testing.allocator.free(restore);
    try validateTableIdentityName(restore);
}
