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

//! Crash-resumable, offline activation of a verified HA seed generation.
//!
//! Activation is deliberately a one-way publication protocol:
//!
//! 1. Verify the staged artifact and its manifest before touching the target.
//! 2. Copy it into an owned `.installing-*` directory on the target volume.
//! 3. Verify and fsync the copy, then atomically rename it to an immutable
//!    `generations/<generation>` directory.
//! 4. Materialize portable logical state into a separate mutable
//!    `live-generations/<generation>` runtime tree and publish that tree.
//! 5. Publish `ACTIVE.json` with an atomic no-replace operation.
//!
//! Until step 5 completes there is no active generation. A retry may rebuild
//! only an install directory carrying the exact expected activation receipt;
//! it never overwrites an already-published generation. The caller must keep
//! the Antfly runtime offline until activation succeeds and then open the
//! returned generation path as its data root.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const seed_files = @import("seed_files.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const db_core = @import("antfly_local_sources").storage_db_core;
const backup_manifest = @import("backup_manifest.zig");
const lifecycle_receipt_ledger = @import("lifecycle_receipt_ledger.zig");
const local_generation_gc = @import("local_generation_gc.zig");
const object_storage = @import("antfly_local_sources").storage_object_storage;
const seed_artifact = @import("seed_artifact.zig");
const seed_capture = @import("seed_capture.zig");
const contract = @import("seed_activation_contract.zig");
const seed_materialization = @import("seed_materialization.zig");
const RetainedSeeds = @import("seed_topology.zig").RetainedSeeds;
const standby_mod = @import("../../replication/hot_standby/standby.zig");
const validation = @import("validation.zig");

pub const legacy_format_version: u16 = 1;
pub const format_version: u16 = 2;
pub const generations_dir_name = "generations";
pub const live_generations_dir_name = contract.live_generations_dir_name;
pub const active_receipt_name = "ACTIVE.json";
pub const generation_receipt_name = @import("activation_pin.zig").generation_receipt_name;

pub const ActivateRequest = contract.ActivateRequest;
pub const MaterializationTarget = contract.MaterializationTarget;
pub const ActivationBinding = contract.ActivationBinding;
pub const StartupExpectation = contract.StartupExpectation;

pub const ActivationResult = struct {
    /// Absolute path of the mutable, identity-validated generation that the
    /// runtime may open. The raw transport generation remains immutable.
    generation_path: []u8,
    active_receipt_json: []u8,
    already_active: bool,
    /// Process-local receipts only. The activation response never serializes
    /// key dependencies or treats the supplied JSON as key inventory.
    retained: RetainedSeeds = .{},

    pub fn deinit(self: *ActivationResult, alloc: Allocator) void {
        alloc.free(self.generation_path);
        alloc.free(self.active_receipt_json);
        self.* = undefined;
    }
};

pub const ActivatedGenerationGCRequest = contract.ActivatedGenerationGCRequest;

pub const ActivationReceipt = struct {
    format_version: u16 = format_version,
    generation: []const u8,
    slot_name: []const u8,
    cluster_id: u64,
    shard_id: u64,
    table_id: u64,
    timeline_id: u64,
    epoch: u64,
    manifest_id: []const u8,
    backup_lsn: u64,
    checkpoint_lsn: u64,
    seed_receipt_sha256: []const u8,
    /// Digest of the exact runtime-owned capture COMPLETE bytes that
    /// authorized publication of the portable seed artifact.
    capture_receipt_sha256: []const u8 = "",
    manifest_sha256: []const u8,
    aggregate_sha256: []const u8,
    generation_path: []const u8,
    raw_generation_path: []const u8 = "",
    materialized_receipt_sha256: []const u8 = "",
    materialized_aggregate_sha256: []const u8 = "",
    target_local_node_id: u64 = 0,
    target_replica_id: u64 = 0,
    topology_id: []const u8 = "",
    topology_generation: u64 = 0,
    node_id: []const u8 = "",
    target_pvc_name: []const u8 = "",
    target_pvc_uid: []const u8 = "",

    fn installation(self: ActivationReceipt) seed_materialization.Installation {
        return .{
            .generation = self.generation,
            .target_local_node_id = self.target_local_node_id,
            .target_replica_id = self.target_replica_id,
            .source = seed_artifact.StagedAuthority.from(self, self.seed_receipt_sha256),
        };
    }

    pub fn identity(self: ActivationReceipt) standby_mod.Identity {
        return .{
            .cluster_id = self.cluster_id,
            .shard_id = self.shard_id,
            .table_id = self.table_id,
            .timeline_id = self.timeline_id,
            .epoch = self.epoch,
        };
    }
};

test "storage.hot_standby activation schema preserves capture and seed receipt digest chain" {
    try std.testing.expectEqual(@as(u16, 2), format_version);
    try std.testing.expect(@hasField(ActivationReceipt, "capture_receipt_sha256"));
    try std.testing.expect(@hasField(StartupExpectation, "capture_receipt_sha256"));
    try std.testing.expect(@hasField(SeededSlotActivationCheckpoint, "capture_receipt_sha256"));
}

const FailureBoundary = enum {
    generation_copied,
    generation_published,
    live_generation_materialized,
    live_generation_published,
    active_published,
};

const ActivateOptions = struct {
    fail_after: ?FailureBoundary = null,
};

pub fn activate(alloc: Allocator, request: ActivateRequest) !ActivationResult {
    return activateWithOptions(alloc, request, .{});
}

const SeededSlotActivationAction = struct {
    action_id: []const u8,
    action_kind: []const u8,
    target: []const u8,
    state: []const u8,
    node_id: []const u8,
};

const SeededSlotActivationCheckpoint = struct {
    schema_version: i64,
    action: SeededSlotActivationAction,
    slot_name: []const u8,
    generation: []const u8,
    manifest_id: []const u8,
    timeline_id: i64,
    checkpoint_lsn: i64,
    seed_receipt_sha256: []const u8,
    capture_receipt_sha256: []const u8,
    manifest_sha256: []const u8,
    aggregate_sha256: []const u8,
};

const RawGenerationReceipt = struct {
    format_version: u16 = 1,
    generation: []const u8,
    slot_name: []const u8,
    seed_receipt_sha256: []const u8,
    capture_receipt_sha256: []const u8,
    manifest_sha256: []const u8,
    aggregate_sha256: []const u8,
    topology_id: []const u8,
    topology_generation: u64,
    node_id: []const u8,
    target_pvc_name: []const u8,
    target_pvc_uid: []const u8,
};

/// Grants target-volume deletion authority only after the runtime's immutable
/// ACTIVE evidence and the primary's durable seeded-slot activation response
/// are both present and agree field-for-field.
pub fn pruneActivatedGenerations(
    alloc: Allocator,
    request: ActivatedGenerationGCRequest,
) !local_generation_gc.PruneResult {
    if (!validAbsoluteRoot(request.target_root)) return error.InvalidActivationTarget;
    if (!validation.isAbsoluteNormalizedPath(request.slot_activation_receipt_path))
        return error.InvalidSeedActivationCheckpointPath;

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    // Kubernetes projected ConfigMap volumes expose keys through a symlink to
    // the current immutable generation. Follow that operator-owned, read-only
    // projection when validating the checkpoint; rejecting the link itself
    // makes every production gc-target Job fail before JSON validation.
    const checkpoint_stat = std.Io.Dir.cwd().statFile(io, request.slot_activation_receipt_path, .{}) catch |err| switch (err) {
        error.FileNotFound => return error.SeedActivationCheckpointMissing,
        else => return err,
    };
    if (checkpoint_stat.kind != .file or checkpoint_stat.size > request.limits.max_receipt_bytes)
        return error.InvalidSeedActivationCheckpoint;
    const checkpoint_json = readFileAlloc(io, alloc, request.slot_activation_receipt_path, request.limits.max_receipt_bytes) catch
        return error.InvalidSeedActivationCheckpoint;
    defer alloc.free(checkpoint_json);
    var checkpoint = record_reader.parseFromSlice(SeededSlotActivationCheckpoint, alloc, checkpoint_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidSeedActivationCheckpoint;
    defer checkpoint.deinit();

    const active_path = try std.fs.path.join(alloc, &.{ request.target_root, active_receipt_name });
    defer alloc.free(active_path);
    const active_json = readFileAlloc(io, alloc, active_path, request.limits.max_receipt_bytes) catch |err| switch (err) {
        error.FileNotFound => return error.ActiveReceiptMissing,
        else => return err,
    };
    defer alloc.free(active_json);
    var active = record_reader.parseFromSlice(ActivationReceipt, alloc, active_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidActiveReceipt;
    defer active.deinit();
    try validateActiveForGC(alloc, active.value);
    try validateActivationCheckpoint(alloc, checkpoint.value, active.value);

    const active_binding = ActivationBinding{
        .topology_id = active.value.topology_id,
        .topology_generation = active.value.topology_generation,
        .node_id = active.value.node_id,
        .target_pvc_name = active.value.target_pvc_name,
        .target_pvc_uid = active.value.target_pvc_uid,
    };
    const active_request = ActivateRequest{
        .staging_root = "/unused",
        .target_root = request.target_root,
        .expected = .{
            .generation = active.value.generation,
            .slot_name = active.value.slot_name,
            .identity = active.value.identity(),
            .minimum_checkpoint_lsn = active.value.checkpoint_lsn,
            .binding = active_binding,
            .capture_receipt_sha256 = active.value.capture_receipt_sha256,
        },
        .binding = active_binding,
        .materialization = if (active.value.format_version == format_version) .{
            .target_local_node_id = active.value.target_local_node_id,
            .target_replica_id = active.value.target_replica_id,
        } else null,
        .limits = request.limits,
    };
    if (active.value.format_version == format_version) {
        const raw_root = try std.fs.path.join(alloc, &.{ request.target_root, active.value.raw_generation_path });
        defer alloc.free(raw_root);
        const live_root = try std.fs.path.join(alloc, &.{ request.target_root, active.value.generation_path });
        defer alloc.free(live_root);
        _ = try openActiveMaterialization(alloc, raw_root, live_root, active_request, active.value, .verify_archives);
    } else {
        const generation_path = try std.fs.path.join(alloc, &.{ request.target_root, active.value.generation_path });
        defer alloc.free(generation_path);
        try validatePublishedGeneration(alloc, generation_path, active_request, active_json);
    }

    try local_generation_gc.markEligible(alloc, .{
        .root = request.target_root,
        .scope = .target_activation,
        .generation = active.value.generation,
        .slot_name = active.value.slot_name,
        .checkpoint_lsn = active.value.checkpoint_lsn,
        .checkpoint_bytes = checkpoint_json,
        .max_checkpoint_bytes = request.limits.max_receipt_bytes,
    });
    return try local_generation_gc.prune(alloc, .{
        .root = request.target_root,
        .scope = .target_activation,
        .slot_name = active.value.slot_name,
        .current_generation = active.value.generation,
        .protected_generations = request.protected_generations,
        .retain_generations = request.retain_generations,
        .max_entries = request.max_local_generations,
        .paired_generations_dir_name = if (active.value.format_version == format_version) live_generations_dir_name else null,
    });
}

fn validateActiveForGC(alloc: Allocator, receipt: ActivationReceipt) !void {
    if ((receipt.format_version != legacy_format_version and receipt.format_version != format_version) or
        !validation.isIdentifier(receipt.generation) or
        !validation.isIdentifier(receipt.slot_name) or
        receipt.manifest_id.len == 0 or
        receipt.backup_lsn == 0 or
        receipt.checkpoint_lsn < receipt.backup_lsn or
        !isCanonicalSha256(receipt.seed_receipt_sha256) or
        !isCanonicalSha256(receipt.capture_receipt_sha256) or
        !isCanonicalSha256(receipt.manifest_sha256) or
        !isCanonicalSha256(receipt.aggregate_sha256))
        return error.InvalidActiveReceipt;
    try standby_mod.validateIdentity(receipt.identity());
    const raw_expected_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ generations_dir_name, receipt.generation });
    defer alloc.free(raw_expected_path);
    if (receipt.format_version == format_version) {
        const live_expected_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ live_generations_dir_name, receipt.generation });
        defer alloc.free(live_expected_path);
        if (!std.mem.eql(u8, receipt.raw_generation_path, raw_expected_path) or
            !std.mem.eql(u8, receipt.generation_path, live_expected_path) or
            !isCanonicalSha256(receipt.materialized_receipt_sha256) or
            !isCanonicalSha256(receipt.materialized_aggregate_sha256) or
            receipt.target_local_node_id == 0 or receipt.target_replica_id == 0)
            return error.InvalidActiveReceipt;
        try validateBinding(.{
            .topology_id = receipt.topology_id,
            .topology_generation = receipt.topology_generation,
            .node_id = receipt.node_id,
            .target_pvc_name = receipt.target_pvc_name,
            .target_pvc_uid = receipt.target_pvc_uid,
        });
    } else if (!std.mem.eql(u8, receipt.generation_path, raw_expected_path)) {
        return error.InvalidActiveReceipt;
    }
}

fn validateActivationCheckpoint(
    alloc: Allocator,
    checkpoint: SeededSlotActivationCheckpoint,
    active: ActivationReceipt,
) !void {
    const expected_action_id = try std.fmt.allocPrint(alloc, "seeded_slot_activate:{s}", .{active.generation});
    defer alloc.free(expected_action_id);
    const state_valid = std.mem.eql(u8, checkpoint.action.state, "applied") or
        std.mem.eql(u8, checkpoint.action.state, "already_applied");
    if (checkpoint.schema_version != 1 or
        !std.mem.eql(u8, checkpoint.action.action_id, expected_action_id) or
        !std.mem.eql(u8, checkpoint.action.action_kind, "seeded_slot_activate") or
        !std.mem.eql(u8, checkpoint.action.target, active.generation) or
        !validation.isIdentifier(checkpoint.action.node_id) or
        !state_valid or
        !std.mem.eql(u8, checkpoint.slot_name, active.slot_name) or
        !std.mem.eql(u8, checkpoint.generation, active.generation) or
        !std.mem.eql(u8, checkpoint.manifest_id, active.manifest_id) or
        checkpoint.timeline_id <= 0 or @as(u64, @intCast(checkpoint.timeline_id)) != active.timeline_id or
        checkpoint.checkpoint_lsn <= 0 or @as(u64, @intCast(checkpoint.checkpoint_lsn)) != active.checkpoint_lsn or
        !std.mem.eql(u8, checkpoint.seed_receipt_sha256, active.seed_receipt_sha256) or
        !std.mem.eql(u8, checkpoint.capture_receipt_sha256, active.capture_receipt_sha256) or
        !std.mem.eql(u8, checkpoint.manifest_sha256, active.manifest_sha256) or
        !std.mem.eql(u8, checkpoint.aggregate_sha256, active.aggregate_sha256))
        return error.SeedActivationCheckpointMismatch;
}

fn activateMaterializedWithOptions(alloc: Allocator, request: ActivateRequest, options: ActivateOptions) !ActivationResult {
    try validateRequest(request);
    const target = request.materialization orelse return error.MaterializationTargetMissing;
    const binding = request.binding orelse return error.ActivationBindingMissing;
    if (target.target_local_node_id == 0 or target.target_replica_id == 0) return error.InvalidMaterializationTarget;

    // Raw transport validation is always complete before either raw or live
    // generation roots are created on the target PVC.
    try seed_artifact.verifyStaged(alloc, request.staging_root, request.expected, request.limits);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const staged_receipt_path = try std.fs.path.join(alloc, &.{ request.staging_root, seed_artifact.receipt_name });
    defer alloc.free(staged_receipt_path);
    const staged_receipt_json = try readFileAlloc(io, alloc, staged_receipt_path, request.limits.max_receipt_bytes);
    defer alloc.free(staged_receipt_json);
    var staged_receipt = record_reader.parseFromSlice(seed_artifact.Receipt, alloc, staged_receipt_json, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidArtifactReceipt;
    defer staged_receipt.deinit();
    try @import("../../replication/hot_standby/replay_floor.zig").requireSeed(alloc, io, request.target_root, request.expected.identity, staged_receipt.value.checkpoint_lsn);
    if (staged_receipt.value.format_version != seed_artifact.format_version or
        !isCanonicalSha256(staged_receipt.value.capture_receipt_sha256)) return error.CaptureReceiptAuthorityMissing;

    const staged_manifest_path = try std.fs.path.join(alloc, &.{ request.staging_root, seed_artifact.staged_manifest_name });
    defer alloc.free(staged_manifest_path);
    const staged_manifest = try readFileAlloc(io, alloc, staged_manifest_path, request.limits.max_manifest_bytes);
    defer alloc.free(staged_manifest);
    try expectSha256(staged_manifest, staged_receipt.value.manifest_sha256, error.ManifestDigestMismatch);

    var seed_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(staged_receipt_json, &seed_digest, .{});
    var seed_receipt_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&seed_receipt_sha256, &seed_digest);
    const capture_receipt_sha256 = staged_receipt.value.capture_receipt_sha256;
    const expected_capture = request.expected.capture_receipt_sha256 orelse return error.CaptureReceiptAuthorityMissing;
    if (!std.mem.eql(u8, capture_receipt_sha256, expected_capture)) return error.WrongCaptureReceiptDigest;

    const raw_relative_path = try std.fs.path.join(alloc, &.{ generations_dir_name, request.expected.generation });
    defer alloc.free(raw_relative_path);
    const live_relative_path = try std.fs.path.join(alloc, &.{ live_generations_dir_name, request.expected.generation });
    defer alloc.free(live_relative_path);
    const raw_root = try std.fs.path.join(alloc, &.{ request.target_root, raw_relative_path });
    defer alloc.free(raw_root);
    const live_root = try std.fs.path.join(alloc, &.{ request.target_root, live_relative_path });
    defer alloc.free(live_root);
    const active_path = try std.fs.path.join(alloc, &.{ request.target_root, active_receipt_name });
    defer alloc.free(active_path);

    var replace_active = false;
    if (readOptionalFileAlloc(io, alloc, active_path, request.limits.max_receipt_bytes)) |existing_active| {
        defer alloc.free(existing_active);
        if (activeReceiptGenerationMatches(alloc, existing_active, request.expected.generation)) {
            const retained = try validateMaterializedActive(
                alloc,
                existing_active,
                request,
                &seed_receipt_sha256,
                capture_receipt_sha256,
                raw_relative_path,
                live_relative_path,
                raw_root,
                live_root,
            );
            try recordLifecycleReceipt(alloc, request, existing_active);
            return .{
                .generation_path = try alloc.dupe(u8, live_root),
                .active_receipt_json = try alloc.dupe(u8, existing_active),
                .already_active = true,
                .retained = retained,
            };
        }
        try validateMaterializedHandoffAuthority(alloc, existing_active, request);
        replace_active = true;
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }

    try inspectTargetRoot(io, request.target_root);
    const raw_generations_root = try std.fs.path.join(alloc, &.{ request.target_root, generations_dir_name });
    defer alloc.free(raw_generations_root);
    const live_generations_root = try std.fs.path.join(alloc, &.{ request.target_root, live_generations_dir_name });
    defer alloc.free(live_generations_root);
    try fs_paths.createDirPathPortable(io, request.target_root);
    try fs_paths.createDirPathPortable(io, raw_generations_root);
    try fs_paths.createDirPathPortable(io, live_generations_root);
    try fs_paths.syncDirPortable(io, request.target_root);

    const raw_installing_name = try std.fmt.allocPrint(alloc, ".installing-{s}", .{request.expected.generation});
    defer alloc.free(raw_installing_name);
    const raw_installing_root = try std.fs.path.join(alloc, &.{ raw_generations_root, raw_installing_name });
    defer alloc.free(raw_installing_root);
    try inspectGenerationsRoot(io, raw_generations_root, raw_installing_name);

    const raw_marker_json = try std.json.Stringify.valueAlloc(alloc, RawGenerationReceipt{
        .generation = request.expected.generation,
        .slot_name = request.expected.slot_name,
        .seed_receipt_sha256 = &seed_receipt_sha256,
        .capture_receipt_sha256 = capture_receipt_sha256,
        .manifest_sha256 = staged_receipt.value.manifest_sha256,
        .aggregate_sha256 = staged_receipt.value.aggregate_sha256,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .node_id = binding.node_id,
        .target_pvc_name = binding.target_pvc_name,
        .target_pvc_uid = binding.target_pvc_uid,
    }, .{});
    defer alloc.free(raw_marker_json);

    const installation = seed_materialization.Installation{
        .generation = request.expected.generation,
        .target_local_node_id = target.target_local_node_id,
        .target_replica_id = target.target_replica_id,
        .source = seed_artifact.StagedAuthority.from(staged_receipt.value, &seed_receipt_sha256),
    };
    if (try directoryExists(io, raw_root)) {
        try validatePublishedRawGeneration(alloc, raw_root, request, raw_marker_json, installation.source);
    } else {
        try recoverInstallingDirectory(alloc, io, raw_installing_root, raw_marker_json, request.limits.max_receipt_bytes);
        try fs_paths.createDirPathPortable(io, raw_installing_root);
        const raw_marker_path = try std.fs.path.join(alloc, &.{ raw_installing_root, generation_receipt_name });
        defer alloc.free(raw_marker_path);
        _ = try writeImmutableFile(io, alloc, raw_marker_path, raw_marker_json, error.SeedGenerationConflict);
        for (staged_receipt.value.files) |file| {
            const source = try std.fs.path.join(alloc, &.{ request.staging_root, file.path });
            defer alloc.free(source);
            const destination = try std.fs.path.join(alloc, &.{ raw_installing_root, file.path });
            defer alloc.free(destination);
            try copyFileDurably(io, source, destination, raw_installing_root);
        }
        const installed_receipt_path = try std.fs.path.join(alloc, &.{ raw_installing_root, seed_artifact.receipt_name });
        defer alloc.free(installed_receipt_path);
        try copyFileDurably(io, staged_receipt_path, installed_receipt_path, raw_installing_root);
        const installed_manifest_path = try std.fs.path.join(alloc, &.{ raw_installing_root, seed_artifact.staged_manifest_name });
        defer alloc.free(installed_manifest_path);
        try copyFileDurably(io, staged_manifest_path, installed_manifest_path, raw_installing_root);
        try validatePublishedRawGeneration(alloc, raw_installing_root, request, raw_marker_json, installation.source);
        try failAt(options, .generation_copied);
        try renameDirectoryNoReplace(io, raw_installing_root, raw_root, error.SeedTargetGenerationConflict);
        try fs_paths.syncDirPortable(io, raw_generations_root);
    }
    try failAt(options, .generation_published);

    const live_installing_name = try std.fmt.allocPrint(alloc, ".installing-{s}", .{request.expected.generation});
    defer alloc.free(live_installing_name);
    const live_installing_root = try std.fs.path.join(alloc, &.{ live_generations_root, live_installing_name });
    defer alloc.free(live_installing_root);
    try inspectGenerationsRoot(io, live_generations_root, live_installing_name);

    var evidence: seed_materialization.PublishedEvidence = undefined;
    var evidence_owned = false;
    defer if (evidence_owned) evidence.deinit(alloc);
    if (try directoryExists(io, live_root)) {
        evidence = try seed_materialization.loadPublishedEvidence(alloc, raw_root, live_root, installation);
        evidence_owned = true;
        try seed_materialization.validatePublishedBeforeRuntime(alloc, live_root, installation, &evidence.receipt_sha256);
    } else {
        if (try directoryExists(io, live_installing_root)) std.Io.Dir.cwd().deleteTree(io, live_installing_root) catch |err| return err;
        evidence = try seed_materialization.materialize(alloc, .{
            .io = io,
            .raw_generation_root = raw_root,
            .live_installing_root = live_installing_root,
            .generation = request.expected.generation,
            .target_local_node_id = target.target_local_node_id,
            .target_replica_id = target.target_replica_id,
            .seed_receipt_sha256 = &seed_receipt_sha256,
            .capture_receipt_sha256 = capture_receipt_sha256,
            .raw_manifest_sha256 = staged_receipt.value.manifest_sha256,
            .raw_aggregate_sha256 = staged_receipt.value.aggregate_sha256,
        });
        evidence_owned = true;
        try seed_materialization.validatePublishedBeforeRuntime(alloc, live_installing_root, installation, &evidence.receipt_sha256);
        try failAt(options, .live_generation_materialized);
        try renameDirectoryNoReplace(io, live_installing_root, live_root, error.LiveGenerationConflict);
        try fs_paths.syncDirPortable(io, live_generations_root);
    }
    try failAt(options, .live_generation_published);

    const activation_json = try std.json.Stringify.valueAlloc(alloc, ActivationReceipt{
        .generation = request.expected.generation,
        .slot_name = request.expected.slot_name,
        .cluster_id = staged_receipt.value.cluster_id,
        .shard_id = staged_receipt.value.shard_id,
        .table_id = staged_receipt.value.table_id,
        .timeline_id = staged_receipt.value.timeline_id,
        .epoch = staged_receipt.value.epoch,
        .manifest_id = staged_receipt.value.manifest_id,
        .backup_lsn = staged_receipt.value.backup_lsn,
        .checkpoint_lsn = staged_receipt.value.checkpoint_lsn,
        .seed_receipt_sha256 = &seed_receipt_sha256,
        .capture_receipt_sha256 = capture_receipt_sha256,
        .manifest_sha256 = staged_receipt.value.manifest_sha256,
        .aggregate_sha256 = staged_receipt.value.aggregate_sha256,
        .generation_path = live_relative_path,
        .raw_generation_path = raw_relative_path,
        .materialized_receipt_sha256 = &evidence.receipt_sha256,
        .materialized_aggregate_sha256 = &evidence.aggregate_sha256,
        .target_local_node_id = target.target_local_node_id,
        .target_replica_id = target.target_replica_id,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .node_id = binding.node_id,
        .target_pvc_name = binding.target_pvc_name,
        .target_pvc_uid = binding.target_pvc_uid,
    }, .{});
    errdefer alloc.free(activation_json);
    if (staged_receipt.value.checkpoint_lsn != 0) try @import("../../replication/hot_standby/replay_floor.zig").advance(alloc, io, request.target_root, .{ .cluster_id = request.expected.identity.cluster_id, .timeline_id = request.expected.identity.timeline_id, .epoch = request.expected.identity.epoch, .lsn = staged_receipt.value.checkpoint_lsn });
    const active_created = if (replace_active)
        try replaceActiveFile(io, alloc, active_path, activation_json, request)
    else
        try writeImmutableFile(io, alloc, active_path, activation_json, error.ActiveGenerationConflict);
    try failAt(options, .active_published);
    try recordLifecycleReceipt(alloc, request, activation_json);
    return .{
        .generation_path = try alloc.dupe(u8, live_root),
        .active_receipt_json = activation_json,
        .already_active = !active_created,
        .retained = evidence.retained,
    };
}

fn validatePublishedRawGeneration(alloc: Allocator, raw_root: []const u8, request: ActivateRequest, raw_marker_json: []const u8, authority: seed_artifact.StagedAuthority) !void {
    seed_artifact.verifyStagedWithAuthority(alloc, raw_root, request.expected, request.limits, authority) catch return error.SeedGenerationConflict;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const marker_path = try std.fs.path.join(alloc, &.{ raw_root, generation_receipt_name });
    defer alloc.free(marker_path);
    try verifyGenerationReceipt(io_impl.io(), alloc, marker_path, raw_marker_json, request.limits.max_receipt_bytes);
}

/// Cold startup, idempotent activation and permission to garbage collect
/// predecessors must all establish the same full chain of authority.
fn openActiveMaterialization(
    alloc: Allocator,
    raw_root: []const u8,
    live_root: []const u8,
    request: ActivateRequest,
    receipt: ActivationReceipt,
    use: seed_materialization.RecoveryUse,
) !?RetainedSeeds {
    const raw_marker = try rawMarkerForActiveAlloc(alloc, receipt);
    defer alloc.free(raw_marker);
    const installation = receipt.installation();
    try validatePublishedRawGeneration(alloc, raw_root, request, raw_marker, installation.source);
    return seed_materialization.validateRuntimeIdentity(
        alloc,
        raw_root,
        live_root,
        installation,
        receipt.materialized_receipt_sha256,
        receipt.materialized_aggregate_sha256,
        use,
    );
}

fn validateMaterializedActive(
    alloc: Allocator,
    raw: []const u8,
    request: ActivateRequest,
    seed_receipt_sha256: []const u8,
    capture_receipt_sha256: []const u8,
    raw_relative_path: []const u8,
    live_relative_path: []const u8,
    raw_root: []const u8,
    live_root: []const u8,
) !RetainedSeeds {
    var parsed = record_reader.parseFromSlice(ActivationReceipt, alloc, raw, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidActiveReceipt;
    defer parsed.deinit();
    const receipt = parsed.value;
    const binding = request.binding orelse return error.ActivationBindingMissing;
    const target = request.materialization orelse return error.MaterializationTargetMissing;
    if (receipt.format_version != format_version or
        !std.mem.eql(u8, receipt.generation, request.expected.generation) or
        !std.mem.eql(u8, receipt.slot_name, request.expected.slot_name) or
        !std.mem.eql(u8, receipt.seed_receipt_sha256, seed_receipt_sha256) or
        !std.mem.eql(u8, receipt.capture_receipt_sha256, capture_receipt_sha256) or
        !std.mem.eql(u8, receipt.raw_generation_path, raw_relative_path) or
        !std.mem.eql(u8, receipt.generation_path, live_relative_path) or
        receipt.target_local_node_id != target.target_local_node_id or
        receipt.target_replica_id != target.target_replica_id or
        !isCanonicalSha256(receipt.materialized_receipt_sha256) or
        !isCanonicalSha256(receipt.materialized_aggregate_sha256)) return error.ActiveGenerationConflict;
    try expectIdentity(request.expected.identity, receipt.identity(), error.ActiveGenerationConflict);
    try expectBinding(binding, receipt, error.ActiveGenerationConflict);
    return (try openActiveMaterialization(alloc, raw_root, live_root, request, receipt, .verify_archives)).?;
}

fn activeReceiptGenerationMatches(alloc: Allocator, raw: []const u8, generation: []const u8) bool {
    var parsed = record_reader.parseFromSlice(ActivationReceipt, alloc, raw, .{ .ignore_unknown_fields = false }) catch return false;
    defer parsed.deinit();
    return std.mem.eql(u8, parsed.value.generation, generation);
}

fn validateMaterializedHandoffAuthority(alloc: Allocator, raw: []const u8, request: ActivateRequest) !void {
    var parsed = record_reader.parseFromSlice(ActivationReceipt, alloc, raw, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidActiveReceipt;
    defer parsed.deinit();
    const current = parsed.value;
    const binding = request.binding orelse return error.ActivationBindingMissing;
    const target = request.materialization orelse return error.MaterializationTargetMissing;
    if (current.format_version != format_version or
        !std.mem.eql(u8, current.slot_name, request.expected.slot_name) or
        current.cluster_id != request.expected.identity.cluster_id or
        current.shard_id != request.expected.identity.shard_id or
        current.table_id != request.expected.identity.table_id or
        current.timeline_id != request.expected.identity.timeline_id or
        current.epoch != request.expected.identity.epoch or
        !std.mem.eql(u8, current.topology_id, binding.topology_id) or
        current.topology_generation >= binding.topology_generation or
        !std.mem.eql(u8, current.node_id, binding.node_id) or
        !std.mem.eql(u8, current.target_pvc_name, binding.target_pvc_name) or
        !std.mem.eql(u8, current.target_pvc_uid, binding.target_pvc_uid) or
        current.target_local_node_id != target.target_local_node_id or
        current.target_replica_id != target.target_replica_id)
        return error.ActiveGenerationConflict;
}

fn rawMarkerForActiveAlloc(alloc: Allocator, receipt: ActivationReceipt) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, RawGenerationReceipt{
        .generation = receipt.generation,
        .slot_name = receipt.slot_name,
        .seed_receipt_sha256 = receipt.seed_receipt_sha256,
        .capture_receipt_sha256 = receipt.capture_receipt_sha256,
        .manifest_sha256 = receipt.manifest_sha256,
        .aggregate_sha256 = receipt.aggregate_sha256,
        .topology_id = receipt.topology_id,
        .topology_generation = receipt.topology_generation,
        .node_id = receipt.node_id,
        .target_pvc_name = receipt.target_pvc_name,
        .target_pvc_uid = receipt.target_pvc_uid,
    }, .{});
}

fn renameDirectoryNoReplace(io: std.Io, source: []const u8, destination: []const u8, conflict: anyerror) !void {
    std.Io.Dir.rename(std.Io.Dir.cwd(), source, std.Io.Dir.cwd(), destination, io) catch |err| {
        if (try directoryExists(io, destination)) return conflict;
        return err;
    };
}

/// A raw-only ACTIVE pointer cannot attest the reader required by a newer
/// logical seed. Historical raw exports may predate TOPOLOGY.json entirely.
fn requireLegacyRawTopology(alloc: Allocator, io: std.Io, root: []const u8) !void {
    const path = try std.fs.path.join(alloc, &.{ root, seed_materialization.topology_name });
    defer alloc.free(path);
    const bytes = readFileAlloc(io, alloc, path, seed_materialization.max_topology_bytes) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer alloc.free(bytes);
    // Check the format header without requiring a historical catalog to
    // decode as the current logical schema.
    const Header = struct {
        format_version: u16,
        minimum_artifact_journal_reader: ?u32 = null,
    };
    var header = record_reader.parseFromSlice(Header, alloc, bytes, .{ .ignore_unknown_fields = true }) catch return error.InvalidSeedTopology;
    defer header.deinit();
    if (header.value.format_version == 0) return error.InvalidSeedTopology;
    if (header.value.format_version > 4 or header.value.minimum_artifact_journal_reader != null)
        return error.MaterializationTargetMissing;
}

fn activateWithOptions(alloc: Allocator, request: ActivateRequest, options: ActivateOptions) !ActivationResult {
    if (request.materialization != null) return activateMaterializedWithOptions(alloc, request, options);
    // A legacy pointer has no materialized receipt to pin the encrypted
    // authority. Do not create one under a protected metadata policy.
    if (try @import("seed_topology.zig").metadataKeyring() != null) return error.ManagedApplySnapshotProtectionRequired;
    try validateRequest(request);

    // This must precede every target-volume mutation. Besides validating all
    // content digests, it binds generation, slot, identity and LSN boundary.
    try seed_artifact.verifyStaged(alloc, request.staging_root, request.expected, request.limits);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try requireLegacyRawTopology(alloc, io, request.staging_root);

    const staged_receipt_path = try std.fs.path.join(alloc, &.{ request.staging_root, seed_artifact.receipt_name });
    defer alloc.free(staged_receipt_path);
    const staged_receipt_json = try readFileAlloc(io, alloc, staged_receipt_path, request.limits.max_receipt_bytes);
    defer alloc.free(staged_receipt_json);
    var staged_receipt = record_reader.parseFromSlice(seed_artifact.Receipt, alloc, staged_receipt_json, .{}) catch return error.InvalidArtifactReceipt;
    defer staged_receipt.deinit();
    try @import("../../replication/hot_standby/replay_floor.zig").requireSeed(alloc, io, request.target_root, request.expected.identity, staged_receipt.value.checkpoint_lsn);

    const staged_manifest_path = try std.fs.path.join(alloc, &.{ request.staging_root, seed_artifact.staged_manifest_name });
    defer alloc.free(staged_manifest_path);
    const staged_manifest = try readFileAlloc(io, alloc, staged_manifest_path, request.limits.max_manifest_bytes);
    defer alloc.free(staged_manifest);
    try expectSha256(staged_manifest, staged_receipt.value.manifest_sha256, error.ManifestDigestMismatch);

    var seed_receipt_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(staged_receipt_json, &seed_receipt_digest, .{});
    var seed_receipt_hex: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&seed_receipt_hex, &seed_receipt_digest);

    const capture_receipt_sha256 = staged_receipt.value.capture_receipt_sha256;
    if (request.binding != null) {
        if (staged_receipt.value.format_version != seed_artifact.format_version or
            !isCanonicalSha256(capture_receipt_sha256)) return error.CaptureReceiptAuthorityMissing;
        const expected_capture = request.expected.capture_receipt_sha256 orelse
            return error.CaptureReceiptAuthorityMissing;
        if (!isCanonicalSha256(expected_capture) or
            !std.mem.eql(u8, expected_capture, capture_receipt_sha256))
            return error.WrongCaptureReceiptDigest;
    } else if (capture_receipt_sha256.len != 0) {
        return error.UnexpectedCaptureReceiptAuthority;
    }

    const generation_relative_path = try std.fs.path.join(alloc, &.{ generations_dir_name, request.expected.generation });
    defer alloc.free(generation_relative_path);
    const binding = request.binding orelse ActivationBinding{};
    const activation_json = try std.json.Stringify.valueAlloc(alloc, ActivationReceipt{
        .format_version = legacy_format_version,
        .generation = request.expected.generation,
        .slot_name = request.expected.slot_name,
        .cluster_id = staged_receipt.value.cluster_id,
        .shard_id = staged_receipt.value.shard_id,
        .table_id = staged_receipt.value.table_id,
        .timeline_id = staged_receipt.value.timeline_id,
        .epoch = staged_receipt.value.epoch,
        .manifest_id = staged_receipt.value.manifest_id,
        .backup_lsn = staged_receipt.value.backup_lsn,
        .checkpoint_lsn = staged_receipt.value.checkpoint_lsn,
        .seed_receipt_sha256 = &seed_receipt_hex,
        .capture_receipt_sha256 = capture_receipt_sha256,
        .manifest_sha256 = staged_receipt.value.manifest_sha256,
        .aggregate_sha256 = staged_receipt.value.aggregate_sha256,
        .generation_path = generation_relative_path,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .node_id = binding.node_id,
        .target_pvc_name = binding.target_pvc_name,
        .target_pvc_uid = binding.target_pvc_uid,
    }, .{});
    errdefer alloc.free(activation_json);

    const generations_root = try std.fs.path.join(alloc, &.{ request.target_root, generations_dir_name });
    defer alloc.free(generations_root);
    const generation_path = try std.fs.path.join(alloc, &.{ generations_root, request.expected.generation });
    errdefer alloc.free(generation_path);
    const installing_name = try std.fmt.allocPrint(alloc, ".installing-{s}", .{request.expected.generation});
    defer alloc.free(installing_name);
    const installing_path = try std.fs.path.join(alloc, &.{ generations_root, installing_name });
    defer alloc.free(installing_path);
    const active_path = try std.fs.path.join(alloc, &.{ request.target_root, active_receipt_name });
    defer alloc.free(active_path);

    try inspectTargetRoot(io, request.target_root);
    if (readOptionalFileAlloc(io, alloc, active_path, request.limits.max_receipt_bytes)) |existing_active| {
        defer alloc.free(existing_active);
        try validateActiveReceipt(
            alloc,
            existing_active,
            request.expected,
            request.binding,
            &seed_receipt_hex,
            capture_receipt_sha256,
            generation_relative_path,
        );
        try inspectGenerationsRoot(io, generations_root, installing_name);
        try validatePublishedGeneration(alloc, generation_path, request, activation_json);
        try recordLifecycleReceipt(alloc, request, existing_active);
        const active_receipt_copy = try alloc.dupe(u8, existing_active);
        alloc.free(activation_json);
        return .{
            .generation_path = generation_path,
            .active_receipt_json = active_receipt_copy,
            .already_active = true,
        };
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }

    try fs_paths.createDirPathPortable(io, request.target_root);
    try fs_paths.createDirPathPortable(io, generations_root);
    try fs_paths.syncDirPortable(io, request.target_root);
    try inspectGenerationsRoot(io, generations_root, installing_name);

    if (try directoryExists(io, generation_path)) {
        try validatePublishedGeneration(alloc, generation_path, request, activation_json);
    } else {
        try recoverInstallingDirectory(alloc, io, installing_path, activation_json, request.limits.max_receipt_bytes);
        try fs_paths.createDirPathPortable(io, installing_path);

        const generation_receipt_path = try std.fs.path.join(alloc, &.{ installing_path, generation_receipt_name });
        defer alloc.free(generation_receipt_path);
        _ = try writeImmutableFile(io, alloc, generation_receipt_path, activation_json, error.SeedGenerationConflict);

        for (staged_receipt.value.files) |file| {
            const source_path = try std.fs.path.join(alloc, &.{ request.staging_root, file.path });
            defer alloc.free(source_path);
            const destination_path = try std.fs.path.join(alloc, &.{ installing_path, file.path });
            defer alloc.free(destination_path);
            try copyFileDurably(io, source_path, destination_path, installing_path);
        }
        const installed_receipt_path = try std.fs.path.join(alloc, &.{ installing_path, seed_artifact.receipt_name });
        defer alloc.free(installed_receipt_path);
        try copyFileDurably(io, staged_receipt_path, installed_receipt_path, installing_path);
        const installed_manifest_path = try std.fs.path.join(alloc, &.{ installing_path, seed_artifact.staged_manifest_name });
        defer alloc.free(installed_manifest_path);
        try copyFileDurably(io, staged_manifest_path, installed_manifest_path, installing_path);

        try seed_artifact.verifyStaged(alloc, installing_path, request.expected, request.limits);
        try requireLegacyRawTopology(alloc, io, installing_path);
        try verifyGenerationReceipt(io, alloc, generation_receipt_path, activation_json, request.limits.max_receipt_bytes);
        try fs_paths.syncDirPortable(io, installing_path);
        try failAt(options, .generation_copied);

        std.Io.Dir.rename(std.Io.Dir.cwd(), installing_path, std.Io.Dir.cwd(), generation_path, io) catch |err| {
            if (directoryExists(io, generation_path) catch false) {
                try validatePublishedGeneration(alloc, generation_path, request, activation_json);
                std.Io.Dir.cwd().deleteTree(io, installing_path) catch {};
            } else return err;
        };
        try fs_paths.syncDirPortable(io, generations_root);
    }

    try failAt(options, .generation_published);
    if (staged_receipt.value.checkpoint_lsn != 0) try @import("../../replication/hot_standby/replay_floor.zig").advance(alloc, io, request.target_root, .{ .cluster_id = request.expected.identity.cluster_id, .timeline_id = request.expected.identity.timeline_id, .epoch = request.expected.identity.epoch, .lsn = staged_receipt.value.checkpoint_lsn });
    const active_created = try writeImmutableFile(io, alloc, active_path, activation_json, error.ActiveGenerationConflict);
    try failAt(options, .active_published);
    try recordLifecycleReceipt(alloc, request, activation_json);

    return .{
        .generation_path = generation_path,
        .active_receipt_json = activation_json,
        .already_active = !active_created,
    };
}

fn validateRequest(request: ActivateRequest) !void {
    if (!validation.isIdentifier(request.expected.generation)) return error.InvalidSeedGeneration;
    if (!validation.isIdentifier(request.expected.slot_name)) return error.InvalidSlotName;
    if (!validAbsoluteRoot(request.staging_root)) return error.InvalidStagingRoot;
    if (!validAbsoluteRoot(request.target_root)) return error.InvalidActivationTarget;
    if (pathsOverlap(request.staging_root, request.target_root)) return error.OverlappingActivationPaths;
    if (request.binding) |binding| {
        try validateBinding(binding);
        const expected_binding = request.expected.binding orelse return error.ArtifactBindingRequired;
        try expectArtifactBinding(binding, expected_binding, error.ActivationBindingMismatch);
        const capture_digest = request.expected.capture_receipt_sha256 orelse
            return error.CaptureReceiptAuthorityMissing;
        if (!isCanonicalSha256(capture_digest)) return error.InvalidCaptureReceiptDigest;
    } else if (request.expected.binding != null or request.expected.capture_receipt_sha256 != null) {
        return error.UnexpectedActivationBinding;
    }
    if (request.materialization) |target| {
        if (request.binding == null) return error.MaterializationRequiresBinding;
        if (target.target_local_node_id == 0 or target.target_replica_id == 0) return error.InvalidMaterializationTarget;
    }
    if (request.pod_uid) |pod_uid| if (!validation.isIdentifier(pod_uid)) return error.InvalidActivationPodUID;
}

fn validateBinding(binding: ActivationBinding) !void {
    if (!validation.isIdentifier(binding.topology_id)) return error.InvalidTopologyId;
    if (binding.topology_generation == 0) return error.InvalidTopologyGeneration;
    if (!validation.isIdentifier(binding.node_id)) return error.InvalidNodeId;
    if (!validation.isIdentifier(binding.target_pvc_name)) return error.InvalidTargetPVCName;
    if (!validation.isIdentifier(binding.target_pvc_uid)) return error.InvalidTargetPVCUID;
}

fn recordLifecycleReceipt(alloc: Allocator, request: ActivateRequest, receipt_json: []const u8) !void {
    // Legacy unbound activation remains readable for compatibility but cannot
    // be advertised as topology authority.
    if (request.binding == null) return;
    var ledger = try lifecycle_receipt_ledger.Ledger.open(alloc, request.target_root, .{});
    defer ledger.close();
    _ = try ledger.recordActivation(receipt_json, .{ .pod_uid = request.pod_uid });
}

fn validAbsoluteRoot(path: []const u8) bool {
    return path.len > 1 and
        validation.isAbsoluteNormalizedPath(path) and
        path[path.len - 1] != std.fs.path.sep;
}

fn pathsOverlap(a: []const u8, b: []const u8) bool {
    return pathContains(a, b) or pathContains(b, a);
}

fn pathContains(parent: []const u8, child: []const u8) bool {
    if (std.mem.eql(u8, parent, child)) return true;
    return std.mem.startsWith(u8, child, parent) and child.len > parent.len and child[parent.len] == std.fs.path.sep;
}

fn inspectTargetRoot(io: std.Io, target_root: []const u8) !void {
    var dir = std.Io.Dir.cwd().openDir(io, target_root, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        error.NotDir => return error.UnsafeActivationTarget,
        else => return err,
    };
    defer dir.close(io);
    var iterator = dir.iterateAssumeFirstIteration();
    while (try iterator.next(io)) |entry| {
        if (std.mem.eql(u8, entry.name, generations_dir_name) and entry.kind == .directory) continue;
        if (std.mem.eql(u8, entry.name, live_generations_dir_name) and entry.kind == .directory) continue;
        if (std.mem.eql(u8, entry.name, active_receipt_name) and entry.kind == .file) continue;
        if ((std.mem.eql(u8, entry.name, @import("../../replication/hot_standby/replay_floor.zig").anchor_name) or std.mem.eql(u8, entry.name, @import("../../replication/hot_standby/replay_floor.zig").anchor_name ++ ".tmp")) and entry.kind == .file) continue;
        if (std.mem.eql(u8, entry.name, lifecycle_receipt_ledger.ledger_dir_name) and entry.kind == .directory) continue;
        return error.UnsafeActivationTarget;
    }
}

fn inspectGenerationsRoot(io: std.Io, generations_root: []const u8, installing_name: []const u8) !void {
    var dir = std.Io.Dir.cwd().openDir(io, generations_root, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        error.NotDir => return error.UnsafeActivationTarget,
        else => return err,
    };
    defer dir.close(io);
    var iterator = dir.iterateAssumeFirstIteration();
    while (try iterator.next(io)) |entry| {
        if (entry.kind != .directory) return error.UnsafeActivationTarget;
        if (std.mem.eql(u8, entry.name, installing_name) or validation.isIdentifier(entry.name)) continue;
        return error.UnsafeActivationTarget;
    }
}

fn validateActiveReceipt(
    alloc: Allocator,
    raw: []const u8,
    expected: seed_artifact.ExpectedArtifact,
    expected_binding: ?ActivationBinding,
    seed_receipt_sha256: []const u8,
    capture_receipt_sha256: []const u8,
    generation_path: []const u8,
) !void {
    var parsed = record_reader.parseFromSlice(ActivationReceipt, alloc, raw, .{}) catch return error.InvalidActiveReceipt;
    defer parsed.deinit();
    const receipt = parsed.value;
    if (receipt.format_version != legacy_format_version) return error.UnsupportedActivationVersion;
    if (!std.mem.eql(u8, receipt.generation, expected.generation) or
        !std.mem.eql(u8, receipt.slot_name, expected.slot_name) or
        !std.mem.eql(u8, receipt.seed_receipt_sha256, seed_receipt_sha256) or
        !std.mem.eql(u8, receipt.capture_receipt_sha256, capture_receipt_sha256) or
        !std.mem.eql(u8, receipt.generation_path, generation_path)) return error.ActiveGenerationConflict;
    try expectIdentity(expected.identity, receipt.identity(), error.ActiveGenerationConflict);
    if (receipt.checkpoint_lsn < expected.minimum_checkpoint_lsn) return error.ActiveGenerationConflict;
    if (expected_binding) |binding| try expectBinding(binding, receipt, error.ActiveGenerationConflict);
}

fn validatePublishedGeneration(alloc: Allocator, generation_path: []const u8, request: ActivateRequest, activation_json: []const u8) !void {
    // Shared by v1 startup, retries and active-generation garbage collection.
    if (try @import("seed_topology.zig").metadataKeyring() != null) return error.ManagedApplySnapshotProtectionRequired;
    var active = record_reader.parseFromSlice(ActivationReceipt, alloc, activation_json, .{}) catch return error.SeedGenerationConflict;
    defer active.deinit();
    if (!std.mem.eql(u8, active.value.generation, request.expected.generation) or
        !std.mem.eql(u8, active.value.slot_name, request.expected.slot_name)) return error.SeedGenerationConflict;
    try expectIdentity(request.expected.identity, active.value.identity(), error.SeedGenerationConflict);
    const authority = seed_artifact.StagedAuthority.from(active.value, active.value.seed_receipt_sha256);
    seed_artifact.verifyStagedWithAuthority(alloc, generation_path, request.expected, request.limits, authority) catch return error.SeedGenerationConflict;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try requireLegacyRawTopology(alloc, io_impl.io(), generation_path);
    const marker_path = try std.fs.path.join(alloc, &.{ generation_path, generation_receipt_name });
    defer alloc.free(marker_path);
    try verifyGenerationReceipt(io_impl.io(), alloc, marker_path, activation_json, request.limits.max_receipt_bytes);
}

/// Revalidates all boot-critical evidence from the mounted target volume. This
/// performs no writes and must succeed before the runtime opens the generation.
pub fn validateActivatedGeneration(alloc: Allocator, expectation: StartupExpectation) !u64 {
    if (!validAbsoluteRoot(expectation.target_root)) return error.InvalidActivationTarget;
    if (!validation.isIdentifier(expectation.expected.generation)) return error.InvalidSeedGeneration;
    if (!validation.isIdentifier(expectation.expected.slot_name)) return error.InvalidSlotName;
    try validateBinding(expectation.binding);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const active_path = try std.fs.path.join(alloc, &.{ expectation.target_root, active_receipt_name });
    defer alloc.free(active_path);
    const active_json = readFileAlloc(io, alloc, active_path, expectation.limits.max_receipt_bytes) catch |err| switch (err) {
        error.FileNotFound => return error.ActiveReceiptMissing,
        else => return err,
    };
    defer alloc.free(active_json);
    var active = record_reader.parseFromSlice(ActivationReceipt, alloc, active_json, .{}) catch return error.InvalidActiveReceipt;
    defer active.deinit();
    const receipt = active.value;
    try expectIdentity(expectation.expected.identity, receipt.identity(), error.ActiveGenerationConflict);
    try expectBinding(expectation.binding, receipt, error.ActiveGenerationConflict);
    try expectOptionalDigest(expectation.manifest_sha256, receipt.manifest_sha256);
    try expectOptionalDigest(expectation.aggregate_sha256, receipt.aggregate_sha256);
    try expectOptionalDigest(expectation.seed_receipt_sha256, receipt.seed_receipt_sha256);
    try expectOptionalDigest(expectation.capture_receipt_sha256, receipt.capture_receipt_sha256);

    if (receipt.format_version == format_version) {
        const raw_relative_path = try std.fs.path.join(alloc, &.{ generations_dir_name, expectation.expected.generation });
        defer alloc.free(raw_relative_path);
        const live_relative_path = try std.fs.path.join(alloc, &.{ live_generations_dir_name, expectation.expected.generation });
        defer alloc.free(live_relative_path);
        if (!std.mem.eql(u8, receipt.generation, expectation.expected.generation) or
            !std.mem.eql(u8, receipt.slot_name, expectation.expected.slot_name) or
            !std.mem.eql(u8, receipt.raw_generation_path, raw_relative_path) or
            !std.mem.eql(u8, receipt.generation_path, live_relative_path) or
            receipt.checkpoint_lsn < expectation.expected.minimum_checkpoint_lsn or
            !isCanonicalSha256(receipt.materialized_receipt_sha256) or
            !isCanonicalSha256(receipt.materialized_aggregate_sha256) or
            receipt.target_local_node_id == 0 or receipt.target_replica_id == 0) return error.ActiveGenerationConflict;
        try expectOptionalDigest(expectation.materialized_receipt_sha256, receipt.materialized_receipt_sha256);
        try expectOptionalDigest(expectation.materialized_aggregate_sha256, receipt.materialized_aggregate_sha256);
        if (expectation.target_local_node_id) |node_id| if (node_id != receipt.target_local_node_id) return error.ActiveGenerationConflict;
        if (expectation.target_replica_id) |replica_id| if (replica_id != receipt.target_replica_id) return error.ActiveGenerationConflict;

        const raw_root = try std.fs.path.join(alloc, &.{ expectation.target_root, raw_relative_path });
        defer alloc.free(raw_root);
        const live_root = try std.fs.path.join(alloc, &.{ expectation.target_root, live_relative_path });
        defer alloc.free(live_root);
        _ = try openActiveMaterialization(alloc, raw_root, live_root, .{
            .staging_root = "/unused",
            .target_root = expectation.target_root,
            .expected = expectation.expected,
            .binding = expectation.binding,
            .materialization = .{
                .target_local_node_id = receipt.target_local_node_id,
                .target_replica_id = receipt.target_replica_id,
            },
            .limits = expectation.limits,
        }, receipt, .restart);
        return receipt.checkpoint_lsn;
    }

    if (expectation.materialized_receipt_sha256 != null or expectation.materialized_aggregate_sha256 != null)
        return error.ActiveGenerationConflict;
    const generation_relative_path = try std.fs.path.join(alloc, &.{ generations_dir_name, expectation.expected.generation });
    defer alloc.free(generation_relative_path);
    if (receipt.format_version != legacy_format_version or
        !std.mem.eql(u8, receipt.generation, expectation.expected.generation) or
        !std.mem.eql(u8, receipt.slot_name, expectation.expected.slot_name) or
        !std.mem.eql(u8, receipt.generation_path, generation_relative_path) or
        receipt.checkpoint_lsn < expectation.expected.minimum_checkpoint_lsn) return error.ActiveGenerationConflict;
    const generation_path = try std.fs.path.join(alloc, &.{ expectation.target_root, generation_relative_path });
    defer alloc.free(generation_path);
    try validatePublishedGeneration(alloc, generation_path, .{
        .staging_root = "/unused",
        .target_root = expectation.target_root,
        .expected = expectation.expected,
        .binding = expectation.binding,
        .limits = expectation.limits,
    }, active_json);
    return receipt.checkpoint_lsn;
}

fn expectBinding(expected: ActivationBinding, actual: ActivationReceipt, mismatch: anyerror) !void {
    if (!std.mem.eql(u8, expected.topology_id, actual.topology_id) or
        expected.topology_generation != actual.topology_generation or
        !std.mem.eql(u8, expected.node_id, actual.node_id) or
        !std.mem.eql(u8, expected.target_pvc_name, actual.target_pvc_name) or
        !std.mem.eql(u8, expected.target_pvc_uid, actual.target_pvc_uid)) return mismatch;
}

fn expectArtifactBinding(expected: ActivationBinding, actual: seed_artifact.LifecycleBinding, mismatch: anyerror) !void {
    if (!std.mem.eql(u8, expected.topology_id, actual.topology_id) or
        expected.topology_generation != actual.topology_generation or
        !std.mem.eql(u8, expected.node_id, actual.node_id) or
        !std.mem.eql(u8, expected.target_pvc_name, actual.target_pvc_name) or
        !std.mem.eql(u8, expected.target_pvc_uid, actual.target_pvc_uid)) return mismatch;
}

fn expectOptionalDigest(expected: ?[]const u8, actual: []const u8) !void {
    if (expected) |digest| {
        if (!isCanonicalSha256(digest) or !std.mem.eql(u8, digest, actual)) return error.ActiveGenerationConflict;
    }
}

fn isCanonicalSha256(value: []const u8) bool {
    if (value.len != Sha256.digest_length * 2) return false;
    for (value) |byte| {
        if ((byte < '0' or byte > '9') and (byte < 'a' or byte > 'f')) return false;
    }
    return true;
}

fn verifyGenerationReceipt(io: std.Io, alloc: Allocator, marker_path: []const u8, expected: []const u8, max_bytes: usize) !void {
    const raw = readFileAlloc(io, alloc, marker_path, max_bytes) catch return error.SeedGenerationConflict;
    defer alloc.free(raw);
    if (!std.mem.eql(u8, raw, expected)) return error.SeedGenerationConflict;
}

fn recoverInstallingDirectory(alloc: Allocator, io: std.Io, installing_path: []const u8, activation_json: []const u8, max_bytes: usize) !void {
    const empty = blk: {
        var dir = std.Io.Dir.cwd().openDir(io, installing_path, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return,
            error.NotDir => return error.UnsafeActivationTarget,
            else => return err,
        };
        defer dir.close(io);
        var iterator = dir.iterateAssumeFirstIteration();
        break :blk try iterator.next(io) == null;
    };
    if (empty) {
        std.Io.Dir.cwd().deleteTree(io, installing_path) catch |err| return err;
        return;
    }

    const marker_path = try std.fs.path.join(alloc, &.{ installing_path, generation_receipt_name });
    defer alloc.free(marker_path);
    const marker = readFileAlloc(io, alloc, marker_path, max_bytes) catch return error.UnsafeActivationTarget;
    defer alloc.free(marker);
    if (!std.mem.eql(u8, marker, activation_json)) return error.SeedTargetGenerationConflict;
    std.Io.Dir.cwd().deleteTree(io, installing_path) catch |err| return err;
}

fn directoryExists(io: std.Io, path: []const u8) !bool {
    var dir = std.Io.Dir.cwd().openDir(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        error.NotDir => return error.UnsafeActivationTarget,
        else => return err,
    };
    defer dir.close(io);
    return true;
}

fn copyFileDurably(io: std.Io, source_path: []const u8, destination_path: []const u8, sync_root: []const u8) !void {
    try seed_files.copy(io, source_path, destination_path);
    var parent = std.fs.path.dirname(destination_path) orelse return error.InvalidActivationPath;
    while (!std.mem.eql(u8, parent, sync_root)) {
        if (!pathContains(sync_root, parent)) return error.InvalidActivationPath;
        try fs_paths.syncDirPortable(io, parent);
        parent = std.fs.path.dirname(parent) orelse return error.InvalidActivationPath;
    }
    try fs_paths.syncDirPortable(io, sync_root);
}

/// Returns true only when this call published the path. Concurrent publication
/// of identical bytes is treated as an idempotent success; different bytes are
/// always a conflict.
fn writeImmutableFile(io: std.Io, alloc: Allocator, path: []const u8, body: []const u8, conflict: anyerror) !bool {
    var atomic_file = try seed_files.atomic(io, path, .create);
    defer atomic_file.deinit(io);
    try atomic_file.file.writeStreamingAll(io, body);
    try atomic_file.file.sync(io);
    atomic_file.link(io) catch |err| switch (err) {
        error.PathAlreadyExists => {
            const existing = try readFileAlloc(io, alloc, path, body.len);
            defer alloc.free(existing);
            if (!std.mem.eql(u8, existing, body)) return conflict;
            return false;
        },
        else => return err,
    };
    const parent = std.fs.path.dirname(path) orelse return error.InvalidActivationPath;
    try fs_paths.syncDirPortable(io, parent);
    return true;
}

fn replaceActiveFile(io: std.Io, alloc: Allocator, path: []const u8, body: []const u8, request: ActivateRequest) !bool {
    const current = try readFileAlloc(io, alloc, path, request.limits.max_receipt_bytes);
    defer alloc.free(current);
    if (std.mem.eql(u8, current, body)) return false;
    try validateMaterializedHandoffAuthority(alloc, current, request);

    var atomic_file = try seed_files.atomic(io, path, .replace);
    defer atomic_file.deinit(io);
    try atomic_file.file.writeStreamingAll(io, body);
    try atomic_file.file.sync(io);
    try atomic_file.replace(io);
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse return error.InvalidActivationPath);
    return true;
}

fn readFileAlloc(io: std.Io, alloc: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    return try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(max_bytes));
}

fn readOptionalFileAlloc(io: std.Io, alloc: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    return readFileAlloc(io, alloc, path, max_bytes) catch |err| switch (err) {
        error.FileNotFound => error.FileNotFound,
        else => err,
    };
}

fn expectIdentity(expected: standby_mod.Identity, actual: standby_mod.Identity, mismatch: anyerror) !void {
    if (actual.cluster_id != expected.cluster_id or
        actual.shard_id != expected.shard_id or
        actual.table_id != expected.table_id or
        actual.timeline_id != expected.timeline_id or
        actual.epoch != expected.epoch) return mismatch;
}

fn expectSha256(body: []const u8, expected_hex: []const u8, mismatch: anyerror) !void {
    if (expected_hex.len != Sha256.digest_length * 2) return mismatch;
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(body, &digest, .{});
    var encoded: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&encoded, &digest);
    if (!std.mem.eql(u8, &encoded, expected_hex)) return mismatch;
}

fn encodeHex(out: []u8, bytes: []const u8) void {
    std.debug.assert(out.len == bytes.len * 2);
    for (bytes, 0..) |byte, index| {
        out[index * 2] = std.fmt.digitToChar(byte >> 4, .lower);
        out[index * 2 + 1] = std.fmt.digitToChar(byte & 0x0f, .lower);
    }
}

fn failAt(options: ActivateOptions, boundary: FailureBoundary) !void {
    if (options.fail_after == boundary) return error.InjectedActivationFailure;
}

fn testIdentity() standby_mod.Identity {
    return .{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 2, .epoch = 4 };
}

const PreparedTestStaging = struct {
    root: []u8,
    capture_receipt_sha256: [Sha256.digest_length * 2]u8,
    bound: bool,
};

fn prepareTestStagingWithBinding(
    alloc: Allocator,
    root: []const u8,
    generation: []const u8,
    identity: standby_mod.Identity,
    body: []const u8,
    binding: ?ActivationBinding,
) !PreparedTestStaging {
    const source_root = try std.fs.path.join(alloc, &.{ root, "source", generation });
    defer alloc.free(source_root);
    const source_path = try std.fs.path.join(alloc, &.{ source_root, "data/catalog.txt" });
    defer alloc.free(source_path);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try fs_paths.createDirPathPortable(io_impl.io(), std.fs.path.dirname(source_path).?);
    {
        var file = try std.Io.Dir.cwd().createFile(io_impl.io(), source_path, .{ .truncate = true });
        defer file.close(io_impl.io());
        try file.writeStreamingAll(io_impl.io(), body);
    }

    const files = [_]backup_manifest.FileEntry{.{
        .path = "data/catalog.txt",
        .kind = .manifest,
        .size_bytes = body.len,
        .crc32 = backup_manifest.crc32(body),
    }};
    const manifest = try backup_manifest.encodeAlloc(alloc, .{
        .identity = identity,
        .manifest_id = generation,
        .backup_lsn = 8,
        .checkpoint_lsn = 11,
        .files = &files,
    });
    defer alloc.free(manifest);

    var capture_receipt_sha256: [Sha256.digest_length * 2]u8 = @as([(Sha256.digest_length * 2)]u8, @splat(0));
    var capture_receipt_json: ?[]u8 = null;
    defer if (capture_receipt_json) |json| alloc.free(json);
    if (binding) |authority| {
        var manifest_digest: [Sha256.digest_length]u8 = undefined;
        Sha256.hash(manifest, &manifest_digest, .{});
        var manifest_sha256: [Sha256.digest_length * 2]u8 = undefined;
        encodeHex(&manifest_sha256, &manifest_digest);
        capture_receipt_json = try std.json.Stringify.valueAlloc(alloc, seed_capture.CaptureReceipt{
            .format_version = seed_capture.format_version,
            .generation = generation,
            .slot_name = "standby-a",
            .cluster_id = identity.cluster_id,
            .shard_id = identity.shard_id,
            .table_id = identity.table_id,
            .timeline_id = identity.timeline_id,
            .epoch = identity.epoch,
            .source_plan_sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            .manifest_id = generation,
            .backup_lsn = 8,
            .checkpoint_lsn = 11,
            .end_record_lsn = 12,
            .manifest_sha256 = &manifest_sha256,
            .file_count = files.len,
            .total_bytes = body.len,
            .topology_id = authority.topology_id,
            .topology_generation = authority.topology_generation,
            .node_id = authority.node_id,
            .target_pvc_name = authority.target_pvc_name,
            .target_pvc_uid = authority.target_pvc_uid,
        }, .{});
        var capture_digest: [Sha256.digest_length]u8 = undefined;
        Sha256.hash(capture_receipt_json.?, &capture_digest, .{});
        encodeHex(&capture_receipt_sha256, &capture_digest);
    }

    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("ha-seeds");
    const store = seed_artifact.Store{ .client = &client, .bucket = "ha-seeds" };
    var published = try seed_artifact.publish(alloc, store, .{
        .generation = generation,
        .slot_name = "standby-a",
        .manifest_bytes = manifest,
        .content_root = source_root,
        .capture_receipt_json = capture_receipt_json,
        .capture_receipt_sha256 = if (binding != null) &capture_receipt_sha256 else null,
        .binding = binding,
    });
    defer published.deinit(alloc);

    const staging_root = try std.fs.path.join(alloc, &.{ root, "staging", generation });
    errdefer alloc.free(staging_root);
    var restored = try seed_artifact.restoreToStaging(alloc, store, .{
        .expected = .{
            .generation = generation,
            .slot_name = "standby-a",
            .identity = identity,
            .minimum_checkpoint_lsn = 11,
            .binding = binding,
            .capture_receipt_sha256 = if (binding != null) &capture_receipt_sha256 else null,
        },
        .staging_root = staging_root,
    });
    restored.deinit(alloc);
    return .{
        .root = staging_root,
        .capture_receipt_sha256 = capture_receipt_sha256,
        .bound = binding != null,
    };
}

fn prepareTestStaging(alloc: Allocator, root: []const u8, generation: []const u8, identity: standby_mod.Identity, body: []const u8) ![]u8 {
    const prepared = try prepareTestStagingWithBinding(alloc, root, generation, identity, body, null);
    std.debug.assert(!prepared.bound);
    return prepared.root;
}

fn prepareMaterializedTestStaging(
    alloc: Allocator,
    root: []const u8,
    generation: []const u8,
    identity: standby_mod.Identity,
    binding: ActivationBinding,
) !PreparedTestStaging {
    const source_root = try std.fs.path.join(alloc, &.{ root, "materialized-source", generation });
    defer alloc.free(source_root);
    const source_snapshot_root = try std.fs.path.join(alloc, &.{ source_root, "replicas/group-1" });
    defer alloc.free(source_snapshot_root);
    const live_db_path = try std.fs.path.join(alloc, &.{ root, "materialized-primary", generation, "table-db" });
    defer alloc.free(live_db_path);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try fs_paths.createDirPathPortable(io, source_snapshot_root);

    {
        var db = try @import("antfly_source_root").antfly_sources.physical_db.DB.open(alloc, live_db_path, .{
            .identity_namespace = .{
                .table_id = identity.table_id,
                .shard_id = identity.shard_id,
                .range_id = 1,
            },
            .start_index_workers = false,
            .start_optional_runtimes = false,
        });
        defer db.close();
        try db.batch(.{ .writes = &.{.{ .key = "doc:seed", .value = "\"materialized-value\"" }} });
        _ = try db.snapshot("portable-seed");
    }
    const captured_snapshot_root = try std.fmt.allocPrint(alloc, "{s}.snapshots/portable-seed", .{live_db_path});
    defer alloc.free(captured_snapshot_root);
    const store_source = try std.fs.path.join(alloc, &.{ captured_snapshot_root, "store.bin" });
    defer alloc.free(store_source);
    const store_target = try std.fs.path.join(alloc, &.{ source_snapshot_root, "store.bin" });
    defer alloc.free(store_target);
    try copyFileDurably(io, store_source, store_target, source_snapshot_root);
    const snapshot_manifest_source = try std.fs.path.join(alloc, &.{ captured_snapshot_root, db_core.logical_snapshot_manifest_file_name });
    defer alloc.free(snapshot_manifest_source);
    const snapshot_manifest_target = try std.fs.path.join(alloc, &.{ source_snapshot_root, db_core.logical_snapshot_manifest_file_name });
    defer alloc.free(snapshot_manifest_target);
    try copyFileDurably(io, snapshot_manifest_source, snapshot_manifest_target, source_snapshot_root);

    const store_bytes = try readFileAlloc(io, alloc, store_target, 16 * 1024 * 1024);
    defer alloc.free(store_bytes);
    const snapshot_manifest_bytes = try readFileAlloc(io, alloc, snapshot_manifest_target, 4096);
    defer alloc.free(snapshot_manifest_bytes);
    var store_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(store_bytes, &store_digest, .{});
    var store_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&store_sha256, &store_digest);
    var snapshot_manifest_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(snapshot_manifest_bytes, &snapshot_manifest_digest, .{});
    var snapshot_manifest_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&snapshot_manifest_sha256, &snapshot_manifest_digest);
    const topology_json = try std.json.Stringify.valueAlloc(alloc, seed_materialization.Topology{
        .format_version = seed_materialization.topology_format_version,
        .minimum_artifact_journal_reader = @import("seed_topology.zig").minimum_artifact_journal_reader,
        .generation = generation,
        .catalog = .{
            .system_catalog = .{ .revision = 7, .next_id = 6, .resources = &.{
                .{ .kind = .database, .id = 3, .name = "analytics", .tablespace_id = 5 },
                .{ .kind = .namespace, .id = 4, .parent_id = 3, .name = "serving" },
                .{ .kind = .tablespace, .id = 5, .name = "hot" },
                .{ .kind = .table, .id = identity.table_id, .parent_id = 4, .name = "events", .storage_name = "docs" },
            } },
            .epoch = 1,
            .tables = &.{.{
                .table_id = identity.table_id,
                .name = "docs",
                .desired_replica_count = 1,
            }},
            .ranges = &.{.{
                .group_id = 1,
                .range_id = 1,
                .table_id = identity.table_id,
                .start_key = "",
                .doc_identity_shard_id = identity.shard_id,
                .doc_identity_range_id = 1,
            }},
        },
        .replicas = &.{.{
            .group_id = 1,
            .table_id = identity.table_id,
            .table_name = "docs",
            .snapshot_path = "replicas/group-1",
            .logical_sha256 = &store_sha256,
            .snapshot_manifest_sha256 = &snapshot_manifest_sha256,
            .identity_table_id = identity.table_id,
            .identity_shard_id = identity.shard_id,
            .identity_range_id = 1,
        }},
    }, .{});
    defer alloc.free(topology_json);
    const topology_path = try std.fs.path.join(alloc, &.{ source_root, seed_materialization.topology_name });
    defer alloc.free(topology_path);
    {
        var file = try std.Io.Dir.cwd().createFile(io, topology_path, .{ .truncate = true });
        defer file.close(io);
        try file.writeStreamingAll(io, topology_json);
        try file.sync(io);
    }
    try fs_paths.syncDirPortable(io, source_root);

    const files = [_]backup_manifest.FileEntry{
        .{ .path = seed_materialization.topology_name, .kind = .manifest, .size_bytes = topology_json.len, .crc32 = backup_manifest.crc32(topology_json) },
        .{ .path = "replicas/group-1/store.bin", .kind = .artifact, .size_bytes = store_bytes.len, .crc32 = backup_manifest.crc32(store_bytes) },
        .{ .path = "replicas/group-1/SNAPSHOT.json", .kind = .manifest, .size_bytes = snapshot_manifest_bytes.len, .crc32 = backup_manifest.crc32(snapshot_manifest_bytes) },
    };
    const manifest = try backup_manifest.encodeAlloc(alloc, .{
        .identity = identity,
        .manifest_id = generation,
        .backup_lsn = 8,
        .checkpoint_lsn = 11,
        .files = &files,
    });
    defer alloc.free(manifest);
    var manifest_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(manifest, &manifest_digest, .{});
    var manifest_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&manifest_sha256, &manifest_digest);
    const capture_receipt_json = try std.json.Stringify.valueAlloc(alloc, seed_capture.CaptureReceipt{
        .format_version = seed_capture.format_version,
        .generation = generation,
        .slot_name = "standby-a",
        .cluster_id = identity.cluster_id,
        .shard_id = identity.shard_id,
        .table_id = identity.table_id,
        .timeline_id = identity.timeline_id,
        .epoch = identity.epoch,
        .source_plan_sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        .manifest_id = generation,
        .backup_lsn = 8,
        .checkpoint_lsn = 11,
        .end_record_lsn = 12,
        .manifest_sha256 = &manifest_sha256,
        .file_count = files.len,
        .total_bytes = topology_json.len + store_bytes.len + snapshot_manifest_bytes.len,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .node_id = binding.node_id,
        .target_pvc_name = binding.target_pvc_name,
        .target_pvc_uid = binding.target_pvc_uid,
    }, .{});
    defer alloc.free(capture_receipt_json);
    var capture_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(capture_receipt_json, &capture_digest, .{});
    var capture_receipt_sha256: [Sha256.digest_length * 2]u8 = undefined;
    encodeHex(&capture_receipt_sha256, &capture_digest);

    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("ha-seeds");
    const store = seed_artifact.Store{ .client = &client, .bucket = "ha-seeds" };
    var published = try seed_artifact.publish(alloc, store, .{
        .generation = generation,
        .slot_name = "standby-a",
        .manifest_bytes = manifest,
        .content_root = source_root,
        .capture_receipt_json = capture_receipt_json,
        .capture_receipt_sha256 = &capture_receipt_sha256,
        .binding = binding,
    });
    defer published.deinit(alloc);
    const staging_root = try std.fs.path.join(alloc, &.{ root, "materialized-staging", generation });
    errdefer alloc.free(staging_root);
    var restored = try seed_artifact.restoreToStaging(alloc, store, .{
        .expected = .{
            .generation = generation,
            .slot_name = "standby-a",
            .identity = identity,
            .minimum_checkpoint_lsn = 11,
            .binding = binding,
            .capture_receipt_sha256 = &capture_receipt_sha256,
        },
        .staging_root = staging_root,
    });
    restored.deinit(alloc);
    return .{ .root = staging_root, .capture_receipt_sha256 = capture_receipt_sha256, .bound = true };
}

fn expectPathMissing(io: std.Io, path: []const u8) !void {
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, path, .{}));
}

test "storage.hot_standby seed activation publishes a verified immutable generation idempotently" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const staging_root = try prepareTestStaging(alloc, root, "gen-0001", testIdentity(), "catalog-v1");
    defer alloc.free(staging_root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target" });
    defer alloc.free(target_root);
    const request = ActivateRequest{
        .staging_root = staging_root,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-0001",
            .slot_name = "standby-a",
            .identity = testIdentity(),
            .minimum_checkpoint_lsn = 11,
        },
    };

    var activated = try activate(alloc, request);
    defer activated.deinit(alloc);
    try std.testing.expect(!activated.already_active);
    const installed_file = try std.fs.path.join(alloc, &.{ activated.generation_path, "data/catalog.txt" });
    defer alloc.free(installed_file);
    const installed = try readFileAlloc(std.testing.io, alloc, installed_file, 128);
    defer alloc.free(installed);
    try std.testing.expectEqualStrings("catalog-v1", installed);

    var retried = try activate(alloc, request);
    defer retried.deinit(alloc);
    try std.testing.expect(retried.already_active);
    try std.testing.expectEqualStrings(activated.generation_path, retried.generation_path);
    try std.testing.expectEqualStrings(activated.active_receipt_json, retried.active_receipt_json);
}

test "storage.hot_standby seed activation rejects checkpoint below durable replay floor before publication" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const target = try std.fs.path.join(alloc, &.{ root, "floor-target" });
    defer alloc.free(target);
    const binding: ActivationBinding = .{ .topology_id = "topology-a", .topology_generation = 3, .node_id = "standby-a", .target_pvc_name = "standby-a-data", .target_pvc_uid = "pvc-uid-1" };
    const prepared = try prepareMaterializedTestStaging(alloc, root, "old-seed", testIdentity(), binding);
    defer alloc.free(prepared.root);
    const identity = testIdentity();
    try @import("../../replication/hot_standby/replay_floor.zig").advance(alloc, std.testing.io, target, .{ .cluster_id = identity.cluster_id, .timeline_id = identity.timeline_id, .epoch = identity.epoch, .lsn = 100 });
    try std.testing.expectError(error.SeedBelowHAReplayFloor, activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target,
        .expected = .{ .generation = "old-seed", .slot_name = "standby-a", .identity = identity, .minimum_checkpoint_lsn = 11, .binding = binding, .capture_receipt_sha256 = &prepared.capture_receipt_sha256 },
        .binding = binding,
        .materialization = .{ .target_local_node_id = 7 },
    }));
    const active = try std.fs.path.join(alloc, &.{ target, active_receipt_name });
    defer alloc.free(active);
    try expectPathMissing(std.testing.io, active);
    const generations = try std.fs.path.join(alloc, &.{ target, generations_dir_name });
    defer alloc.free(generations);
    try expectPathMissing(std.testing.io, generations);
}

test "storage.hot_standby seed activation gc requires the durable seeded-slot activation checkpoint" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const binding = ActivationBinding{
        .topology_id = "topology-a",
        .topology_generation = 3,
        .node_id = "standby-a",
        .target_pvc_name = "standby-a-data",
        .target_pvc_uid = "pvc-uid-1",
    };
    const prepared = try prepareTestStagingWithBinding(alloc, root, "gen-gc", testIdentity(), "catalog-gc", binding);
    defer alloc.free(prepared.root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target-gc" });
    defer alloc.free(target_root);
    var activated = try activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-gc",
            .slot_name = "standby-a",
            .identity = testIdentity(),
            .minimum_checkpoint_lsn = 11,
            .binding = binding,
            .capture_receipt_sha256 = &prepared.capture_receipt_sha256,
        },
        .binding = binding,
    });
    defer activated.deinit(alloc);
    var active = try std.json.parseFromSlice(ActivationReceipt, alloc, activated.active_receipt_json, .{});
    defer active.deinit();
    const checkpoint_path = try std.fs.path.join(alloc, &.{ root, "seeded-slot-activation.json" });
    defer alloc.free(checkpoint_path);
    try std.testing.expectError(error.SeedActivationCheckpointMissing, pruneActivatedGenerations(alloc, .{
        .target_root = target_root,
        .slot_activation_receipt_path = checkpoint_path,
        .retain_generations = 1,
    }));
    const marker_path = try std.fs.path.join(alloc, &.{ activated.generation_path, local_generation_gc.marker_name });
    defer alloc.free(marker_path);
    try expectPathMissing(std.testing.io, marker_path);

    const checkpoint_json = try std.json.Stringify.valueAlloc(alloc, .{
        .schema_version = @as(i64, 1),
        .action = .{
            .action_id = "seeded_slot_activate:gen-gc",
            .action_kind = "seeded_slot_activate",
            .target = "gen-gc",
            .state = "applied",
            .node_id = "primary-a",
        },
        .slot_name = "standby-a",
        .generation = "gen-gc",
        .manifest_id = active.value.manifest_id,
        .timeline_id = @as(i64, @intCast(active.value.timeline_id)),
        .checkpoint_lsn = @as(i64, @intCast(active.value.checkpoint_lsn)),
        .seed_receipt_sha256 = active.value.seed_receipt_sha256,
        .capture_receipt_sha256 = active.value.capture_receipt_sha256,
        .manifest_sha256 = active.value.manifest_sha256,
        .aggregate_sha256 = active.value.aggregate_sha256,
    }, .{});
    defer alloc.free(checkpoint_json);
    {
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, checkpoint_path, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, checkpoint_json);
        try file.sync(std.testing.io);
    }
    try fs_paths.syncDirPortable(std.testing.io, root);

    var pruned = try pruneActivatedGenerations(alloc, .{
        .target_root = target_root,
        .slot_activation_receipt_path = checkpoint_path,
        .retain_generations = 1,
    });
    defer pruned.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), pruned.deleted_generations);
    try std.Io.Dir.cwd().access(std.testing.io, marker_path, .{});

    // Match Kubernetes' projected ConfigMap layout: the mounted key points at
    // ..data, which points at one immutable generation directory.
    if (builtin.os.tag != .windows and builtin.os.tag != .wasi and builtin.os.tag != .freestanding) {
        const projected_dir = try std.fs.path.join(alloc, &.{ root, "..2026_01" });
        defer alloc.free(projected_dir);
        try fs_paths.createDirPathPortable(std.testing.io, projected_dir);
        const projected_checkpoint_path = try std.fs.path.join(alloc, &.{ projected_dir, "seeded-slot-activation.json" });
        defer alloc.free(projected_checkpoint_path);
        try std.Io.Dir.rename(std.Io.Dir.cwd(), checkpoint_path, std.Io.Dir.cwd(), projected_checkpoint_path, std.testing.io);
        const data_link = try std.fs.path.join(alloc, &.{ root, "..data" });
        defer alloc.free(data_link);
        try std.Io.Dir.cwd().symLink(std.testing.io, "..2026_01", data_link, .{ .is_directory = true });
        try std.Io.Dir.cwd().symLink(std.testing.io, "..data/seeded-slot-activation.json", checkpoint_path, .{});
        const projected_stat = try std.Io.Dir.cwd().statFile(std.testing.io, checkpoint_path, .{ .follow_symlinks = false });
        try std.testing.expectEqual(std.Io.File.Kind.sym_link, projected_stat.kind);

        var projected_pruned = try pruneActivatedGenerations(alloc, .{
            .target_root = target_root,
            .slot_activation_receipt_path = checkpoint_path,
            .retain_generations = 1,
        });
        defer projected_pruned.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 0), projected_pruned.deleted_generations);
    }
}

test "storage.hot_standby materialized activation gc deletes raw and live generations as one lifecycle pair" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const binding = ActivationBinding{
        .topology_id = "topology-a",
        .topology_generation = 3,
        .node_id = "standby-a",
        .target_pvc_name = "standby-a-data",
        .target_pvc_uid = "pvc-uid-1",
    };
    const prepared = try prepareMaterializedTestStaging(alloc, root, "gen-z-current", testIdentity(), binding);
    defer alloc.free(prepared.root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target-paired-gc" });
    defer alloc.free(target_root);
    var activated = try activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-z-current",
            .slot_name = "standby-a",
            .identity = testIdentity(),
            .minimum_checkpoint_lsn = 11,
            .binding = binding,
            .capture_receipt_sha256 = &prepared.capture_receipt_sha256,
        },
        .binding = binding,
        .materialization = .{ .target_local_node_id = 7, .target_replica_id = 1 },
    });
    defer activated.deinit(alloc);
    var active = try std.json.parseFromSlice(ActivationReceipt, alloc, activated.active_receipt_json, .{});
    defer active.deinit();

    const checkpoint_path = try std.fs.path.join(alloc, &.{ root, "paired-gc-seeded-slot-activation.json" });
    defer alloc.free(checkpoint_path);
    const checkpoint_json = try std.json.Stringify.valueAlloc(alloc, .{
        .schema_version = @as(i64, 1),
        .action = .{
            .action_id = "seeded_slot_activate:gen-z-current",
            .action_kind = "seeded_slot_activate",
            .target = "gen-z-current",
            .state = "applied",
            .node_id = "primary-a",
        },
        .slot_name = "standby-a",
        .generation = "gen-z-current",
        .manifest_id = active.value.manifest_id,
        .timeline_id = @as(i64, @intCast(active.value.timeline_id)),
        .checkpoint_lsn = @as(i64, @intCast(active.value.checkpoint_lsn)),
        .seed_receipt_sha256 = active.value.seed_receipt_sha256,
        .capture_receipt_sha256 = active.value.capture_receipt_sha256,
        .manifest_sha256 = active.value.manifest_sha256,
        .aggregate_sha256 = active.value.aggregate_sha256,
    }, .{});
    defer alloc.free(checkpoint_json);
    {
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, checkpoint_path, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, checkpoint_json);
        try file.sync(std.testing.io);
    }

    const old_raw = try std.fs.path.join(alloc, &.{ target_root, generations_dir_name, "gen-a-old" });
    defer alloc.free(old_raw);
    const old_live = try std.fs.path.join(alloc, &.{ target_root, live_generations_dir_name, "gen-a-old" });
    defer alloc.free(old_live);
    try fs_paths.createDirPathPortable(std.testing.io, old_raw);
    try fs_paths.createDirPathPortable(std.testing.io, old_live);
    const old_raw_file = try std.fs.path.join(alloc, &.{ old_raw, "raw" });
    defer alloc.free(old_raw_file);
    const old_receipt = try std.fs.path.join(alloc, &.{ old_raw, generation_receipt_name });
    defer alloc.free(old_receipt);
    const old_live_file = try std.fs.path.join(alloc, &.{ old_live, "live" });
    defer alloc.free(old_live_file);
    for ([_]struct { path: []const u8, body: []const u8 }{
        .{ .path = old_raw_file, .body = "immutable-transport" },
        .{ .path = old_receipt, .body = "old-activation" },
        .{ .path = old_live_file, .body = "mutable-runtime" },
    }) |entry| {
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, entry.path, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, entry.body);
        try file.sync(std.testing.io);
    }
    try local_generation_gc.markEligible(alloc, .{
        .root = target_root,
        .scope = .target_activation,
        .generation = "gen-a-old",
        .slot_name = "standby-a",
        .checkpoint_lsn = 1,
        .checkpoint_bytes = "old-durable-seeded-slot-activation",
    });

    {
        const pin = try @import("activation_pin.zig").retain(alloc, std.testing.io, target_root, "gen-a-old");
        defer pin.close(std.testing.io);
        var held = try pruneActivatedGenerations(alloc, .{
            .target_root = target_root,
            .slot_activation_receipt_path = checkpoint_path,
            .retain_generations = 1,
        });
        defer held.deinit(alloc);
        try std.testing.expectEqual(0, held.deleted_generations);
        try std.testing.expectEqual(2, held.retained_generations);
        try std.Io.Dir.cwd().access(std.testing.io, old_raw_file, .{});
        try std.Io.Dir.cwd().access(std.testing.io, old_live_file, .{});
    }

    var pruned = try pruneActivatedGenerations(alloc, .{
        .target_root = target_root,
        .slot_activation_receipt_path = checkpoint_path,
        .retain_generations = 1,
    });
    defer pruned.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), pruned.deleted_generations);
    try expectPathMissing(std.testing.io, old_raw);
    try expectPathMissing(std.testing.io, old_live);
    const current_raw = try std.fs.path.join(alloc, &.{ target_root, generations_dir_name, "gen-z-current" });
    defer alloc.free(current_raw);
    const current_live = try std.fs.path.join(alloc, &.{ target_root, live_generations_dir_name, "gen-z-current" });
    defer alloc.free(current_live);
    try std.Io.Dir.cwd().access(std.testing.io, current_raw, .{});
    try std.Io.Dir.cwd().access(std.testing.io, current_live, .{});
}

test "storage.hot_standby seed activation binds startup evidence and revalidates installed bytes on restart" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const binding = ActivationBinding{
        .topology_id = "topology-a",
        .topology_generation = 3,
        .node_id = "standby-a",
        .target_pvc_name = "standby-a-data",
        .target_pvc_uid = "pvc-uid-1",
    };
    const prepared = try prepareTestStagingWithBinding(alloc, root, "gen-bound", testIdentity(), "catalog-bound", binding);
    defer alloc.free(prepared.root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target-bound" });
    defer alloc.free(target_root);
    const expected = seed_artifact.ExpectedArtifact{
        .generation = "gen-bound",
        .slot_name = "standby-a",
        .identity = testIdentity(),
        .minimum_checkpoint_lsn = 11,
        .binding = binding,
        .capture_receipt_sha256 = &prepared.capture_receipt_sha256,
    };

    var wrong_expected = expected;
    wrong_expected.capture_receipt_sha256 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    try std.testing.expectError(error.WrongCaptureReceiptDigest, activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = wrong_expected,
        .binding = binding,
        .pod_uid = "pod-activation-wrong-capture",
    }));
    try expectPathMissing(std.testing.io, target_root);

    var activated = try activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = expected,
        .binding = binding,
        .pod_uid = "pod-activation-1",
    });
    defer activated.deinit(alloc);
    var receipt = try std.json.parseFromSlice(ActivationReceipt, alloc, activated.active_receipt_json, .{});
    defer receipt.deinit();
    try std.testing.expectEqualStrings("topology-a", receipt.value.topology_id);
    try std.testing.expectEqual(@as(u64, 3), receipt.value.topology_generation);
    try std.testing.expectEqualStrings("pvc-uid-1", receipt.value.target_pvc_uid);
    try std.testing.expectEqualStrings(&prepared.capture_receipt_sha256, receipt.value.capture_receipt_sha256);

    var ledger = try lifecycle_receipt_ledger.Ledger.open(alloc, target_root, .{});
    var page = try ledger.readPage(alloc, .activation, .{ .limit = 10 }, .{ .authoritative_root = target_root });
    try std.testing.expectEqual(@as(usize, 1), page.entries.len);
    try std.testing.expectEqualStrings(activated.active_receipt_json, page.entries[0].receipt_json);
    try std.testing.expectEqualStrings("pod-activation-1", page.entries[0].pod_uid.?);
    page.deinit(alloc);
    ledger.close();

    var repeated = try activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = expected,
        .binding = binding,
        .pod_uid = "pod-activation-retry",
    });
    defer repeated.deinit(alloc);
    try std.testing.expect(repeated.already_active);
    ledger = try lifecycle_receipt_ledger.Ledger.open(alloc, target_root, .{});
    defer ledger.close();
    var after_retry = try ledger.readPage(alloc, .activation, .{ .limit = 10 }, .{ .authoritative_root = target_root });
    defer after_retry.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), after_retry.entries.len);

    const expectation = StartupExpectation{
        .target_root = target_root,
        .expected = expected,
        .binding = binding,
        .manifest_sha256 = receipt.value.manifest_sha256,
        .aggregate_sha256 = receipt.value.aggregate_sha256,
        .seed_receipt_sha256 = receipt.value.seed_receipt_sha256,
        .capture_receipt_sha256 = receipt.value.capture_receipt_sha256,
    };
    try std.testing.expectEqual(@as(u64, 11), try validateActivatedGeneration(alloc, expectation));
    try std.testing.expectEqual(@as(u64, 11), try validateActivatedGeneration(alloc, expectation));

    var stale = expectation;
    stale.binding.topology_generation = 2;
    try std.testing.expectError(error.ActiveGenerationConflict, validateActivatedGeneration(alloc, stale));

    var wrong_capture = expectation;
    wrong_capture.capture_receipt_sha256 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    try std.testing.expectError(error.ActiveGenerationConflict, validateActivatedGeneration(alloc, wrong_capture));

    const installed_file = try std.fs.path.join(alloc, &.{ activated.generation_path, "data/catalog.txt" });
    defer alloc.free(installed_file);
    {
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, installed_file, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, "tampered");
    }
    try std.testing.expectError(error.SeedGenerationConflict, validateActivatedGeneration(alloc, expectation));
}

test "storage.hot_standby raw activation preserves historical exports without a reader requirement" {
    const t = std.testing;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(t.io, ".", t.allocator);
    defer t.allocator.free(root);
    try requireLegacyRawTopology(t.allocator, t.io, root);
    const path = seed_materialization.topology_name;
    for ([_][]const u8{
        "{\"format_version\":3,\"catalog\":{\"epoch\":1}}",
        "{\"format_version\":4,\"catalog\":{\"epoch\":2}}",
    }) |raw| {
        try tmp.dir.writeFile(t.io, .{ .sub_path = path, .data = raw });
        try requireLegacyRawTopology(t.allocator, t.io, root);
    }
    for ([_][]const u8{
        "{\"format_version\":4,\"minimum_artifact_journal_reader\":65}",
        "{\"format_version\":5}",
    }) |raw| {
        try tmp.dir.writeFile(t.io, .{ .sub_path = path, .data = raw });
        try t.expectError(error.MaterializationTargetMissing, requireLegacyRawTopology(t.allocator, t.io, root));
    }
}

test "storage.hot_standby bound activation keeps immutable transport separate from mutable live runtime" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const binding = ActivationBinding{
        .topology_id = "topology-a",
        .topology_generation = 3,
        .node_id = "standby-a",
        .target_pvc_name = "standby-a-data",
        .target_pvc_uid = "pvc-uid-1",
    };
    const prepared = try prepareMaterializedTestStaging(
        alloc,
        root,
        "gen-materialized",
        testIdentity(),
        binding,
    );
    defer alloc.free(prepared.root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target-materialized" });
    defer alloc.free(target_root);
    const expected = seed_artifact.ExpectedArtifact{
        .generation = "gen-materialized",
        .slot_name = "standby-a",
        .identity = testIdentity(),
        .minimum_checkpoint_lsn = 11,
        .binding = binding,
        .capture_receipt_sha256 = &prepared.capture_receipt_sha256,
    };

    // The owner API can omit materialization even when its artifact and
    // capture bindings are otherwise valid. Refuse before touching the target.
    try std.testing.expectError(error.MaterializationTargetMissing, activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = expected,
        .binding = binding,
        .pod_uid = "pod-materialize",
    }));
    try expectPathMissing(std.testing.io, target_root);

    var activated = try activate(alloc, .{
        .staging_root = prepared.root,
        .target_root = target_root,
        .expected = expected,
        .binding = binding,
        .materialization = .{ .target_local_node_id = 7, .target_replica_id = 1 },
        .pod_uid = "pod-materialize",
    });
    defer activated.deinit(alloc);

    const raw_generation_path = try std.fs.path.join(alloc, &.{ target_root, generations_dir_name, "gen-materialized" });
    defer alloc.free(raw_generation_path);
    const expected_live_path = try std.fs.path.join(alloc, &.{ target_root, "live-generations", "gen-materialized" });
    defer alloc.free(expected_live_path);
    try std.testing.expectEqualStrings(expected_live_path, activated.generation_path);

    const logical_catalog_path = try std.fs.path.join(alloc, &.{ activated.generation_path, "metadata/local-metadata.json" });
    defer alloc.free(logical_catalog_path);
    const logical_json = try readFileAlloc(std.testing.io, alloc, logical_catalog_path, 64 * 1024);
    defer alloc.free(logical_json);
    var logical = try std.json.parseFromSlice(seed_materialization.LogicalCatalog, alloc, logical_json, .{});
    defer logical.deinit();
    const state = logical.value.system_catalog.?;
    try std.testing.expectEqual(@as(u64, 7), state.revision);
    try std.testing.expectEqual(@as(u64, 6), state.next_id);
    try std.testing.expectEqual(@as(u64, 5), state.find(.database, 0, "analytics").?.tablespace_id);
    const binding_row = state.find(.table, 4, "events").?;
    try std.testing.expectEqual(testIdentity().table_id, binding_row.id);
    try std.testing.expectEqualStrings("docs", binding_row.storage_name);
    const raw_catalog_path = try std.fs.path.join(alloc, &.{ raw_generation_path, seed_materialization.topology_name });
    defer alloc.free(raw_catalog_path);
    // The checksummed catalog envelope can exceed the legacy 1 KiB fixture
    // bound even for this single materialized generation.
    const raw_before = try readFileAlloc(std.testing.io, alloc, raw_catalog_path, 64 * 1024);
    defer alloc.free(raw_before);
    try std.testing.expect(std.mem.indexOf(u8, raw_before, "\"generation\":\"gen-materialized\"") != null);

    // Runtime-owned files must be allowed to evolve after ACTIVE publication.
    // Restart validates the immutable receipt chain and installed identity,
    // never by treating the mutable live tree as the raw transport artifact.
    const live_db_path = try std.fs.path.join(alloc, &.{ expected_live_path, "data/replicas/group-1/table-db" });
    defer alloc.free(live_db_path);
    {
        var db = try @import("antfly_source_root").antfly_sources.physical_db.DB.open(alloc, live_db_path, .{
            .identity_namespace = .{ .table_id = testIdentity().table_id, .shard_id = testIdentity().shard_id, .range_id = 1 },
            .start_index_workers = false,
            .start_optional_runtimes = false,
        });
        defer db.close();
        try db.batch(.{ .writes = &.{.{ .key = "doc:after-activation", .value = "\"runtime-write\"" }} });
    }
    try std.testing.expectEqual(@as(u64, 11), try validateActivatedGeneration(alloc, .{
        .target_root = target_root,
        .expected = expected,
        .binding = binding,
    }));
    const raw_after = try readFileAlloc(std.testing.io, alloc, raw_catalog_path, 64 * 1024);
    defer alloc.free(raw_after);
    try std.testing.expectEqualSlices(u8, raw_before, raw_after);

    // Even without optional external pins, ACTIVE may neither skip replay
    // nor redirect this generation to another target after a cold restart.
    const active_path = try std.fs.path.join(alloc, &.{ target_root, active_receipt_name });
    defer alloc.free(active_path);
    const startup = StartupExpectation{ .target_root = target_root, .expected = expected, .binding = binding };
    try std.testing.expect(activated.retained.metadata == null and activated.retained.auth == null);
    var original = try std.json.parseFromSlice(ActivationReceipt, alloc, activated.active_receipt_json, .{});
    defer original.deinit();
    const wrong_digest: [64]u8 = @splat('a');
    var cases: [5]ActivationReceipt = @splat(original.value);
    cases[0].checkpoint_lsn += 1;
    cases[1].manifest_id = "another-manifest";
    cases[2].target_local_node_id += 1;
    cases[3].target_replica_id += 1;
    cases[4].materialized_aggregate_sha256 = &wrong_digest;
    const errors = [_]anyerror{
        error.SeedGenerationConflict,
        error.SeedGenerationConflict,
        error.MaterializedAuthorityMismatch,
        error.MaterializedAuthorityMismatch,
        error.MaterializedAggregateMismatch,
    };
    for (cases, errors) |changed, failure| {
        const altered = try std.json.Stringify.valueAlloc(alloc, changed, .{});
        defer alloc.free(altered);
        try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = active_path, .data = altered });
        try std.testing.expectError(failure, validateActivatedGeneration(alloc, startup));
    }
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = active_path, .data = activated.active_receipt_json });
}

test "storage.hot_standby materialized activation recovers every raw live and ACTIVE publication crash" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const binding = ActivationBinding{
        .topology_id = "topology-a",
        .topology_generation = 3,
        .node_id = "standby-a",
        .target_pvc_name = "standby-a-data",
        .target_pvc_uid = "pvc-uid-1",
    };
    const prepared = try prepareMaterializedTestStaging(
        alloc,
        root,
        "gen-materialized-crash",
        testIdentity(),
        binding,
    );
    defer alloc.free(prepared.root);
    const expected = seed_artifact.ExpectedArtifact{
        .generation = "gen-materialized-crash",
        .slot_name = "standby-a",
        .identity = testIdentity(),
        .minimum_checkpoint_lsn = 11,
        .binding = binding,
        .capture_receipt_sha256 = &prepared.capture_receipt_sha256,
    };

    inline for (.{
        FailureBoundary.generation_copied,
        FailureBoundary.generation_published,
        FailureBoundary.live_generation_materialized,
        FailureBoundary.live_generation_published,
        FailureBoundary.active_published,
    }, 0..) |boundary, index| {
        const target_root = try std.fmt.allocPrint(alloc, "{s}/target-materialized-crash-{d}", .{ root, index });
        defer alloc.free(target_root);
        const request = ActivateRequest{
            .staging_root = prepared.root,
            .target_root = target_root,
            .expected = expected,
            .binding = binding,
            .materialization = .{ .target_local_node_id = 7, .target_replica_id = 1 },
            .pod_uid = "pod-materialized-crash",
        };
        try std.testing.expectError(
            error.InjectedActivationFailure,
            activateWithOptions(alloc, request, .{ .fail_after = boundary }),
        );

        const active_path = try std.fs.path.join(alloc, &.{ target_root, active_receipt_name });
        defer alloc.free(active_path);
        if (boundary == .active_published) {
            try std.Io.Dir.cwd().access(std.testing.io, active_path, .{});
        } else {
            try expectPathMissing(std.testing.io, active_path);
        }

        if (boundary == .live_generation_published) {
            var redirected = request;
            redirected.materialization = .{ .target_local_node_id = 8, .target_replica_id = 1 };
            try std.testing.expectError(error.MaterializedAuthorityMismatch, activate(alloc, redirected));
            try expectPathMissing(std.testing.io, active_path);
            redirected.materialization = .{ .target_local_node_id = 7, .target_replica_id = 2 };
            try std.testing.expectError(error.MaterializedAuthorityMismatch, activate(alloc, redirected));
            try expectPathMissing(std.testing.io, active_path);
            // An interrupted install cannot publish ACTIVE after losing the
            // seed's reader requirement, even with a valid file inventory.
            const path = try std.fs.path.join(alloc, &.{ target_root, live_generations_dir_name, expected.generation, seed_materialization.materialized_receipt_name });
            defer alloc.free(path);
            const bytes = try readFileAlloc(std.testing.io, alloc, path, seed_materialization.max_materialized_receipt_bytes);
            defer alloc.free(bytes);
            var parsed = try std.json.parseFromSlice(seed_materialization.MaterializedReceipt, alloc, bytes, .{});
            defer parsed.deinit();
            const wrong_digest: [64]u8 = @splat('b');
            inline for (.{ "seed_receipt_sha256", "capture_receipt_sha256", "raw_manifest_sha256", "raw_aggregate_sha256" }) |field| {
                var unrelated = parsed.value;
                @field(unrelated, field) = &wrong_digest;
                const substituted = try std.json.Stringify.valueAlloc(alloc, unrelated, .{});
                defer alloc.free(substituted);
                try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = substituted });
                try std.testing.expectError(error.MaterializedAuthorityMismatch, activate(alloc, request));
                try expectPathMissing(std.testing.io, active_path);
            }
            try std.testing.expectEqual(@import("seed_topology.zig").minimum_artifact_journal_reader, parsed.value.minimum_artifact_journal_reader.?);
            parsed.value.minimum_artifact_journal_reader = null;
            const missing = try std.json.Stringify.valueAlloc(alloc, parsed.value, .{ .emit_null_optional_fields = false });
            defer alloc.free(missing);
            try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = missing });
            try std.testing.expectError(error.MaterializedTopologyMismatch, activate(alloc, request));
            try expectPathMissing(std.testing.io, active_path);
            try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = bytes });
        }

        var recovered = try activate(alloc, request);
        defer recovered.deinit(alloc);
        try std.testing.expectEqual(boundary == .active_published, recovered.already_active);
        try std.testing.expectEqual(@as(u64, 11), try validateActivatedGeneration(alloc, .{
            .target_root = target_root,
            .expected = expected,
            .binding = binding,
            .target_local_node_id = 7,
            .target_replica_id = 1,
        }));
    }
}

test "storage.hot_standby seed activation rejects unrelated nonempty targets without mutation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const staging_root = try prepareTestStaging(alloc, root, "gen-safe", testIdentity(), "seed-data");
    defer alloc.free(staging_root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "occupied" });
    defer alloc.free(target_root);
    const unrelated = try std.fs.path.join(alloc, &.{ target_root, "primary.db" });
    defer alloc.free(unrelated);
    try fs_paths.createDirPathPortable(std.testing.io, target_root);
    {
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, unrelated, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, "do-not-overwrite");
    }

    try std.testing.expectError(error.UnsafeActivationTarget, activate(alloc, .{
        .staging_root = staging_root,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-safe",
            .slot_name = "standby-a",
            .identity = testIdentity(),
        },
    }));
    const preserved = try readFileAlloc(std.testing.io, alloc, unrelated, 128);
    defer alloc.free(preserved);
    try std.testing.expectEqualStrings("do-not-overwrite", preserved);
}

test "storage.hot_standby seed activation rejects cross-identity and conflicting generations" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const staging_a = try prepareTestStaging(alloc, root, "gen-a", testIdentity(), "generation-a");
    defer alloc.free(staging_a);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target" });
    defer alloc.free(target_root);

    var wrong_identity = testIdentity();
    wrong_identity.cluster_id += 1;
    try std.testing.expectError(error.WrongCluster, activate(alloc, .{
        .staging_root = staging_a,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-a",
            .slot_name = "standby-a",
            .identity = wrong_identity,
        },
    }));
    try expectPathMissing(std.testing.io, target_root);

    var first = try activate(alloc, .{
        .staging_root = staging_a,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-a",
            .slot_name = "standby-a",
            .identity = testIdentity(),
        },
    });
    defer first.deinit(alloc);

    const staging_b = try prepareTestStaging(alloc, root, "gen-b", testIdentity(), "generation-b");
    defer alloc.free(staging_b);
    try std.testing.expectError(error.ActiveGenerationConflict, activate(alloc, .{
        .staging_root = staging_b,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-b",
            .slot_name = "standby-a",
            .identity = testIdentity(),
        },
    }));
}

test "storage.hot_standby materialized activation advances the same target authority monotonically" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const target_root = try std.fs.path.join(alloc, &.{ root, "target-handoff" });
    defer alloc.free(target_root);
    const binding_a = ActivationBinding{
        .topology_id = "topology-a",
        .topology_generation = 3,
        .node_id = "standby-a",
        .target_pvc_name = "standby-a-data",
        .target_pvc_uid = "pvc-uid-1",
    };
    var binding_b = binding_a;
    binding_b.topology_generation = 4;
    const prepared_a = try prepareMaterializedTestStaging(alloc, root, "gen-a", testIdentity(), binding_a);
    defer alloc.free(prepared_a.root);
    const prepared_b = try prepareMaterializedTestStaging(alloc, root, "gen-b", testIdentity(), binding_b);
    defer alloc.free(prepared_b.root);

    const request_a = ActivateRequest{
        .staging_root = prepared_a.root,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-a",
            .slot_name = "standby-a",
            .identity = testIdentity(),
            .minimum_checkpoint_lsn = 11,
            .binding = binding_a,
            .capture_receipt_sha256 = &prepared_a.capture_receipt_sha256,
        },
        .binding = binding_a,
        .materialization = .{ .target_local_node_id = 7, .target_replica_id = 1 },
    };
    var first = try activate(alloc, request_a);
    defer first.deinit(alloc);

    const request_b = ActivateRequest{
        .staging_root = prepared_b.root,
        .target_root = target_root,
        .expected = .{
            .generation = "gen-b",
            .slot_name = "standby-a",
            .identity = testIdentity(),
            .minimum_checkpoint_lsn = 11,
            .binding = binding_b,
            .capture_receipt_sha256 = &prepared_b.capture_receipt_sha256,
        },
        .binding = binding_b,
        .materialization = .{ .target_local_node_id = 7, .target_replica_id = 1 },
    };
    var second = try activate(alloc, request_b);
    defer second.deinit(alloc);
    try std.testing.expect(!second.already_active);
    var active = try std.json.parseFromSlice(ActivationReceipt, alloc, second.active_receipt_json, .{});
    defer active.deinit();
    try std.testing.expectEqualStrings("gen-b", active.value.generation);
    try std.testing.expectEqual(@as(u64, 4), active.value.topology_generation);

    var ledger = try lifecycle_receipt_ledger.Ledger.open(alloc, target_root, .{});
    defer ledger.close();
    var page = try ledger.readPage(alloc, .activation, .{ .limit = 10 }, .{ .authoritative_root = target_root });
    defer page.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), page.entries.len);
    try std.testing.expectEqual(lifecycle_receipt_ledger.AuthoritativeState.missing, page.entries[0].authoritative_state);
    try std.testing.expectEqual(lifecycle_receipt_ledger.AuthoritativeState.retained, page.entries[1].authoritative_state);

    try std.testing.expectError(error.ActiveGenerationConflict, activate(alloc, request_a));
}

test "storage.hot_standby seed activation recovers each publication crash boundary" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const staging_root = try prepareTestStaging(alloc, root, "gen-crash", testIdentity(), "crash-safe");
    defer alloc.free(staging_root);

    inline for (.{
        FailureBoundary.generation_copied,
        FailureBoundary.generation_published,
        FailureBoundary.active_published,
    }, 0..) |boundary, index| {
        const target_name = try std.fmt.allocPrint(alloc, "target-{d}", .{index});
        defer alloc.free(target_name);
        const target_root = try std.fs.path.join(alloc, &.{ root, target_name });
        defer alloc.free(target_root);
        const request = ActivateRequest{
            .staging_root = staging_root,
            .target_root = target_root,
            .expected = .{
                .generation = "gen-crash",
                .slot_name = "standby-a",
                .identity = testIdentity(),
            },
        };
        try std.testing.expectError(error.InjectedActivationFailure, activateWithOptions(alloc, request, .{ .fail_after = boundary }));

        const active_path = try std.fs.path.join(alloc, &.{ target_root, active_receipt_name });
        defer alloc.free(active_path);
        if (boundary == .active_published) {
            try std.Io.Dir.cwd().access(std.testing.io, active_path, .{});
        } else {
            try expectPathMissing(std.testing.io, active_path);
        }

        var recovered = try activate(alloc, request);
        defer recovered.deinit(alloc);
        try std.testing.expect(boundary != .active_published or recovered.already_active);
        try seed_artifact.verifyStaged(alloc, recovered.generation_path, request.expected, .{});
    }
}
