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

//! Prepare the independently verified native primary of a follower snapshot.
//! The receiver owns both stages and all wrapping authority.
const std = @import("std");
const local = @import("antfly_local_sources");
const db = local.storage_db_mod;
const lifecycle = local.storage_db_generation_lifecycle;
const wire = @import("native_snapshot.zig");
const adapter = @import("../../storage/server_db_adapter.zig");
const Cancellation = local.storage_db_types.CancellationToken;
const NativeMount = local.storage_db_apply_receipts.visibility.NativeMount;
const Dir = std.Io.Dir;

pub const Managed = struct {
    /// Set to null only for a plaintext native image inside an authenticated
    /// transfer. The recipient still requires a managed destination.
    source: ?wire.ManagedCutKeys,
    destination: wire.ManagedCutKeys,
    /// Durable capability confirmed for this group by the receiving host.
    activated_protocol: u16,
};

/// Hold the ordinary preparation lease while checking the live primary. A
/// legacy logical or native snapshot must never replace a managed directory
/// through the public receiver without its local policy.
pub fn beginPreparation(alloc: std.mem.Allocator, io: std.Io, path: []const u8, managed: ?Managed) !lifecycle.PreparationTransition {
    var transition = try lifecycle.beginProcessPreparationWithRuntime(path, null);
    errdefer transition.deinit();
    if (managed == null) {
        const envelope = try std.fs.path.join(alloc, &.{ path, local.storage_lsm_backend.checkpoint_format.managed_key_file });
        defer alloc.free(envelope);
        if (Dir.cwd().statFile(io, envelope, .{ .follow_symlinks = false })) |_| {
            return error.LsmDirectoryKeyRequired;
        } else |err| if (err != error.FileNotFound) return err;
    }
    return transition;
}

pub const Receipt = struct {
    group_id: u64,
    namespace: [24]u8,
    applied_index: u64,
    range_start: []const u8,
    range_end: []const u8,
    root_generation: u64,
    replicated_leann: bool = false,
    statement: ?NativeMount.Cut = null,
};

/// Both donor forms have already been encrypted under the local policy.
/// Move only the sealed controls, runs and optional frozen directory
/// after authenticating the outer stream. Both trees are private siblings
/// of the same transition. A partial move cannot touch the live generation.
fn adoptEnrollment(alloc: std.mem.Allocator, io: std.Io, root: []const u8, current: []const u8, target: []const u8, identity: wire.Identity) !void {
    const source = try Dir.cwd().openDir(io, current, .{ .follow_symlinks = false });
    defer source.close(io);
    const destination = try Dir.cwd().openDir(io, target, .{ .follow_symlinks = false, .iterate = true });
    defer destination.close(io);
    var entries = destination.iterate();
    if (try entries.next(io) != null) return error.InvalidNativeCheckpointDestination;
    if (identity.frozen_base) |binding| {
        const archive = try local.storage_db_relational_frozen_contract.installedPathAlloc(alloc, root, binding.scope);
        defer alloc.free(archive);
        try Dir.renamePreserve(.cwd(), archive, destination, std.fs.path.basename(archive), io);
    }
    for ([_][]const u8{ "runs", local.storage_lsm_backend.checkpoint_format.managed_key_file, "manifest.bin" }) |name|
        try Dir.renamePreserve(source, name, destination, name, io);
}

fn materialize(alloc: std.mem.Allocator, io: std.Io, input: anytype, identity: wire.Identity, preparation: *lifecycle.PreparationTransition, stage: *const lifecycle.StagedGeneration, managed: Managed, cancellation: Cancellation) ![32]u8 {
    if ((managed.destination.frozen != null) != (identity.frozen_base != null)) return error.InvalidSnapshot;
    if (managed.activated_protocol < @import("../../common/data_raft_protocol.zig").native_managed_snapshot_protocol_version) return error.UnsupportedSnapshotFormat;
    var received = try preparation.beginStaging();
    defer received.deinit();
    const mode: wire.Extraction = if (managed.source) |keys|
        .{ .managed = .{ .activated_protocol = managed.activated_protocol, .keys = keys, .destination = managed.destination } }
    else
        .{ .enrollment = managed.destination };
    const digest = try wire.extractStream(alloc, io, input, received.path(), mode, cancellation);
    try cancellation.check();
    const current = try std.fs.path.join(alloc, &.{ received.path(), local.storage_db_core.primary_lsm_checkpoint_directory_name });
    defer alloc.free(current);
    try adoptEnrollment(alloc, io, received.path(), current, stage.path(), identity);
    return digest;
}

fn verify(candidate: *db.DB, expected: wire.Identity, receipt: Receipt) !void {
    try adapter.verifySnapshot(candidate, expected);
    const range = candidate.getRange();
    if (!std.mem.eql(u8, range.start, receipt.range_start) or !std.mem.eql(u8, range.end, receipt.range_end))
        return error.InvalidSnapshot;
}

/// Returns a read-only owner for the caller's logical projection install.
/// On error the caller must discard the unpublished candidate. No source key
/// is needed to reopen the destination or to read its retained frozen image.
pub fn prepare(alloc: std.mem.Allocator, io: std.Io, native: []const u8, receipt: Receipt, preparation: *lifecycle.PreparationTransition, stage: *const lifecycle.StagedGeneration, managed: ?Managed, cancellation: Cancellation) !db.DB {
    try cancellation.check();
    var input = wire.SliceInput.init(native, try wire.identity(native));
    return prepareStream(alloc, io, &input, receipt, preparation, stage, managed, cancellation);
}

/// Recheck the previewed identity while consuming a forward-only native
/// stream. The enclosing transport must accept the verified native digest
/// and physical EOF before adoption, DB open or repair.
pub fn prepareStream(alloc: std.mem.Allocator, io: std.Io, input: anytype, receipt: Receipt, preparation: *lifecycle.PreparationTransition, stage: *const lifecycle.StagedGeneration, managed: ?Managed, cancellation: Cancellation) !db.DB {
    try cancellation.check();
    const expected = input.expected;
    if (receipt.group_id != expected.group_id or receipt.applied_index == 0 or receipt.applied_index != expected.through_index or
        !std.mem.eql(u8, &receipt.namespace, &expected.namespace)) return error.InvalidSnapshot;
    try stage.validatePath(stage.path());
    if (!preparation.active or stage.sealed or stage.published or stage.manager != preparation.manager or
        stage.transition_id != preparation.id or !std.mem.eql(u8, stage.livePath(), preparation.path)) return error.InvalidGenerationTransition;
    var opts = db.OpenOptions.inspectTransportedPrimary();
    const digest = if (managed) |keys| block: {
        const verified_digest = try materialize(alloc, io, input, expected, preparation, stage, keys, cancellation);
        opts.primary_backend.lsm.directory_key = keys.destination.primary;
        opts.frozen_directory_key = keys.destination.frozen;
        break :block verified_digest;
    } else try wire.extractStream(alloc, io, input, stage.path(), .direct, cancellation);
    try cancellation.check();
    {
        var candidate = try db.DB.open(alloc, stage.path(), opts);
        defer candidate.close();
        try verify(&candidate, expected, receipt);
    }
    try cancellation.check();
    const applied: ?local.storage_db_types.OrderedApplyReceipt = if (expected.native_index == 0) null else .{ .term = expected.native_term, .index = expected.native_index };
    // Require an independently verified donor identity for the exact raw
    // statement cut. An originless legacy snapshot cannot transfer a timeline.
    const mount: ?NativeMount = if (receipt.statement) |cut| block: {
        const origin = expected.origin orelse return error.InvalidTimelineOwner;
        if (!std.meta.eql(cut.position, origin.applied orelse return error.InvalidTimelinePosition) or
            !std.meta.eql(cut.position, applied orelse return error.InvalidTimelinePosition)) return error.InvalidTimelinePosition;
        break :block .{
            .source = .{
                .root = origin.physical_root_incarnation,
                .namespace = origin.namespace orelse return error.InvalidTimelineOwner,
            },
            .cut = cut,
            .cancellation = cancellation,
        };
    } else null;
    try db.DB.repairVerifiedPrimarySnapshotWithKeys(alloc, stage, expected.namespace, applied, receipt.root_generation, if (managed) |keys| keys.destination else null, receipt.replicated_leann, expected.origin, mount);
    // The first read only verifies the primary. Repair creates the new
    // journal, so the second open can require its authenticated envelope.
    opts.change_journal_backend = null;
    opts.index_backends.leann_replication = receipt.replicated_leann;
    if (managed) |keys| opts.change_journal_directory_key = keys.destination.change_journal;
    try cancellation.check();
    var candidate = try db.DB.open(alloc, stage.path(), opts);
    errdefer candidate.close();
    try verify(&candidate, expected, receipt);
    try wire.persistInstalledOriginForRecipient(alloc, io, stage.path(), expected, digest, candidate.root_incarnation, receipt.replicated_leann);
    return candidate;
}
