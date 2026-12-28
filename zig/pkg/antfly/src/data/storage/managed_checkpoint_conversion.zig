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

//! Donor-side checkpoint conversion for a single admitted voter replacement.
//! A post-exit projection must actually be pinned at the stable position.
//! Only an identical logical projection can carry the predecessor's receipts
//! forward. The new transfer cannot itself authorize a membership change.
const std = @import("std");
const snapshot_files = @import("../../storage/snapshot_files.zig");
const local = @import("antfly_local_sources");
const wire = @import("managed_apply_snapshot.zig");
const successor = @import("../../metadata/managed_checkpoint_successor.zig");
const managed = @import("../managed_replica.zig");
const selection = @import("../cohort_selection.zig");
const wal = @import("../../raft/storage/wal_replica_state.zig").WalReplicaState;
const raft = @import("raft_engine").core;
const codec = local.storage_encrypted_backup;
const protected = local.storage_lite_protected_documents;
const payload_limit = @import("../../raft/storage/snapshot_payload_store.zig").max_payload_bytes;
const Context = local.api_operation.RequestContext;
const Sha = std.crypto.hash.sha2.Sha256;
const A = std.mem.Allocator;

pub const Source = struct {
    sealed_manifest: []const u8,
    projection_path: []const u8,
    primary_path: []const u8,
};

/// Temporary authenticated transfer files. Keep both private until the
/// recipient verifies its own enrolled generation and the owner commits
/// the binding to this exact successor selection.
pub const Converted = struct {
    selection: selection.CohortSelection,
    manifest: wire.CohortManifest,
    sealed_manifest: []const u8,
    projection_path: []const u8,
    primary_path: []const u8,

    /// Reopen immutable staging against an independently approved selection.
    /// A recipient may have its own rotation proof. It must still import and
    /// cold-open its enrolled primary and validate historical decoder rows.
    pub fn reopen(self: *const Converted, a: A, io: std.Io, authority: wire.Authority, expected: selection.CohortSelection) !wire.VerifiedCohortFiles {
        try selection.validateSelection(self.manifest.cut.group, self.manifest.cut.cohort, expected);
        if (!self.selection.matchesCheckpoint(expected) or
            !std.meta.eql(expected.manifest_sha256, digest(self.sealed_manifest)))
            return error.CheckpointActivationChanged;
        var files = try authority.openCohortFiles(a, io, expected.cut, self.sealed_manifest, self.projection_path, self.primary_path);
        errdefer files.deinit(io);
        if (!std.meta.eql(files.manifest, self.manifest)) return error.CheckpointActivationChanged;
        return files;
    }

    pub fn deinit(self: *Converted, a: A, io: std.Io) void {
        snapshot_files.discardFile(io, .cwd(), self.projection_path);
        snapshot_files.discardFile(io, .cwd(), self.primary_path);
        a.free(self.projection_path);
        a.free(self.primary_path);
        a.free(self.sealed_manifest);
        self.* = undefined;
    }
};

/// Hold the donor owner lock during capture. Keep the donor mounted until
/// Capture.deinit. No projection or primary streaming occurs under the lock.
pub fn capture(a: A, donor: *managed.Replica, current: successor.Current, status: raft.Status, owner: wal.PlacementOwner) !Capture {
    const pinned = try donor.pinReplacementCheckpoint(a, current, status, owner);
    var checkpoint = pinned.checkpoint;
    errdefer checkpoint.deinit();
    var next = checkpoint.cut;
    next.cohort = pinned.successor;
    const scope = current.previous.scope;
    return .{
        .checkpoint = checkpoint,
        .binding = .{
            .scope = try scope.range.scope(.{ .bytes = scope.primary_policy }),
            .policy_digest = scope.definition_digest,
            .source = current.sealed,
            .next = next,
            .primary_receipt = checkpoint.primary_receipt,
            .decoder = checkpoint.decoder,
        },
    };
}

pub const Capture = struct {
    checkpoint: managed.Replica.CohortCheckpoint,
    binding: Binding,

    /// Wake the projection producer when canceling the transfer context.
    /// Both the linked and the in-process apply stores observe this flag.
    pub fn cancelProjection(self: *Capture) void {
        self.checkpoint.projection.cancel();
    }

    pub fn deinit(self: *Capture) void {
        self.checkpoint.deinit();
        self.* = undefined;
    }

    /// destination_primary is an unused path inside private staging. The
    /// projection owner supplies its own encrypted spool. An interrupted
    /// conversion removes both owned paths without touching source files.
    pub fn convert(self: *Capture, a: A, io: std.Io, authority: wire.Authority, input: Source, destination_primary: []const u8, context: Context) !Converted {
        try context.ensureActive();
        const previous = try self.binding.authenticate(a, authority, input.sealed_manifest);
        const projected = try self.checkpoint.projection.materializeFile(a);
        defer a.free(projected.application_manifest);
        errdefer {
            snapshot_files.discardFile(io, .cwd(), projected.path);
            a.free(projected.path);
        }
        if (projected.application_manifest.len != 0) return error.InvalidManagedApplyIdentity;
        return try convertPinned(a, io, authority, self.binding, previous, input, projected.path, projected.size, destination_primary, context);
    }
};

const Binding = struct {
    scope: [16]u8,
    policy_digest: [32]u8,
    source: successor.Seal,
    next: wire.CohortCut,
    primary_receipt: ?wire.CohortPrimaryEvidence,
    decoder: wire.CohortDecoderState,

    fn authenticate(self: Binding, a: A, authority: wire.Authority, sealed: []const u8) !wire.CohortManifest {
        const previous = self.source.cut;
        if (!std.meta.eql(self.scope, authority.scope) or self.next.group != previous.group or
            self.next.index <= previous.index or self.next.term < previous.term or self.next.donor == 0 or
            std.meta.eql(self.next.cohort, previous.cohort) or std.mem.allEqual(u8, &self.next.cohort, 0))
            return error.CheckpointActivationChanged;
        const opened = try authority.openCohortManifest(a, previous, sealed);
        if (!std.meta.eql(self.source.manifest_sha256, digest(sealed)) or
            !std.meta.eql(self.primary_receipt, opened.primary_receipt) or !std.meta.eql(self.decoder, opened.decoder))
            return error.CheckpointActivationChanged;
        return opened;
    }

    fn primaryManifest(self: Binding) [90]u8 {
        const receipt: ?protected.ColumnTable.AppliedReceipt = if (self.primary_receipt) |item| .{
            .position = item.position,
            .proof = if (item.conditional_outcome) |outcome| .{
                .digest = item.command_digest,
                .outcome = switch (outcome) {
                    inline else => |variant| @field(protected.ColumnTable.CommittedOutcome, @tagName(variant)),
                },
            } else null,
        } else null;
        return protected.Table.replicaCheckpointManifest(self.policy_digest, receipt);
    }
};

fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    Sha.hash(bytes, &result, .{});
    return result;
}

fn openInput(io: std.Io, path: []const u8, bytes: u64) !std.Io.File {
    if (bytes == 0 or bytes > payload_limit) return error.InvalidSnapshot;
    const file = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
    errdefer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size != bytes) return error.InvalidSnapshot;
    return file;
}

const Projection = struct { logical: [32]u8, encrypted: wire.CohortFile };

/// The 16-byte materialization ID differs between exports. Hash the authenticated
/// state stream itself, including every retained decoder row, independently
/// of frame boundaries. No plaintext is written to disk.
fn projection(a: A, io: std.Io, authority: wire.Authority, cut: wire.CohortCut, path: []const u8, bytes: u64, context: Context) !Projection {
    const file = try openInput(io, path, bytes);
    defer file.close(io);
    var buffer: [32 * 1024]u8 = undefined;
    var reader = file.reader(io, &buffer);
    var scratch: [4096]u8 = undefined;
    var hashed = reader.interface.hashed(Sha.init(.{}), &scratch);
    var key: [96]u8 = undefined;
    var opener = try codec.Opener.initScoped(a, authority.provider, &hashed.reader, try authority.cohortProjectionIdentity(cut, &key), payload_limit);
    defer opener.deinit(a);
    if (opener.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
    var logical = Sha.init(.{});
    while (try opener.nextFrame()) |frame| {
        try context.ensureActive();
        logical.update(frame);
    }
    if (try file.length(io) != bytes) return error.SourceFileChanged;
    return .{ .logical = logical.finalResult(), .encrypted = .{ .bytes = bytes, .sha256 = hashed.hasher.finalResult() } };
}

/// Keep the complete Lite application manifest and row stream. Only the
/// transport encryption changes here. Recipients import into their own fresh
/// native file and field envelopes before approving this selection.
fn convertPrimary(a: A, io: std.Io, authority: wire.Authority, binding: Binding, expected: wire.CohortFile, input: []const u8, destination: []const u8, context: Context) !wire.CohortFile {
    const source = try openInput(io, input, expected.bytes);
    defer source.close(io);
    var input_buffer: [32 * 1024]u8 = undefined;
    var reader = source.reader(io, &input_buffer);
    var read_hash_buffer: [4096]u8 = undefined;
    var ciphertext = reader.interface.hashed(Sha.init(.{}), &read_hash_buffer);
    var prior_key: [224]u8 = undefined;
    const old = try authority.cohortPrimaryIdentity(binding.source.cut, &prior_key);
    var opener = try codec.Opener.initScoped(a, authority.provider, &ciphertext.reader, old, payload_limit);
    defer opener.deinit(a);
    if (!std.mem.eql(u8, opener.manifest.bytes, &binding.primaryManifest())) return error.InvalidManagedApplyIdentity;

    const output = try std.Io.Dir.cwd().createFile(io, destination, .{ .exclusive = true, .permissions = .fromMode(0o600) });
    errdefer snapshot_files.discardFile(io, .cwd(), destination);
    defer output.close(io);
    var output_buffer: [32 * 1024]u8 = undefined;
    var writer = output.writer(io, &output_buffer);
    var write_hash_buffer: [4096]u8 = undefined;
    var hashed = writer.interface.hashed(Sha.init(.{}), &write_hash_buffer);
    var bounded = wire.BoundedWriter.init(&hashed.writer);
    var next_key: [224]u8 = undefined;
    const next = try authority.cohortPrimaryIdentity(binding.next, &next_key);
    var sealer = try codec.Sealer.initScoped(a, io, authority.provider, next, opener.manifest.bytes, &bounded.writer);
    defer sealer.deinit(a);
    while (try opener.nextFrame()) |frame| {
        try context.ensureActive();
        try sealer.interface.writeAll(frame);
    }
    if (try source.length(io) != expected.bytes or !std.meta.eql(ciphertext.hasher.finalResult(), expected.sha256))
        return error.SnapshotPayloadChecksumMismatch;
    try context.ensureActive();
    try sealer.finish();
    try hashed.writer.flush();
    try writer.end();
    if (try output.length(io) != bounded.written) return error.SnapshotArtifactSizeMismatch;
    try output.sync(io);
    return .{ .bytes = bounded.written, .sha256 = hashed.hasher.finalResult() };
}

fn convertPinned(a: A, io: std.Io, authority: wire.Authority, binding: Binding, previous: wire.CohortManifest, input: Source, projected_path: []u8, projected_size: u64, destination: []const u8, context: Context) !Converted {
    try context.ensureActive();
    const before = try projection(a, io, authority, previous.cut, input.projection_path, previous.projection.bytes, context);
    if (!std.meta.eql(before.encrypted, previous.projection)) return error.SnapshotPayloadChecksumMismatch;
    const after = try projection(a, io, authority, binding.next, projected_path, projected_size, context);
    if (!std.meta.eql(before.logical, after.logical)) return error.CheckpointActivationChanged;

    const path = try a.dupe(u8, destination);
    errdefer a.free(path);
    const primary = try convertPrimary(a, io, authority, binding, previous.primary, input.primary_path, path, context);
    errdefer snapshot_files.discardFile(io, .cwd(), path);
    const sealed = try authority.sealCohortManifest(a, io, .{
        .cut = binding.next,
        .primary_receipt = previous.primary_receipt,
        .decoder = previous.decoder,
        .projection = after.encrypted,
        .primary = primary,
    });
    errdefer a.free(sealed);
    const manifest = try authority.openCohortManifest(a, binding.next, sealed);
    const selected: selection.CohortSelection = .{ .cut = binding.next, .manifest_sha256 = digest(sealed) };
    try selection.validateSelection(binding.next.group, binding.next.cohort, selected);
    try context.ensureActive();
    return .{ .selection = selected, .manifest = manifest, .sealed_manifest = sealed, .projection_path = projected_path, .primary_path = path };
}

test "managed checkpoint activation converts a verified post-exit projection and keeps prior receipts" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", scratch);
    const dir = std.fs.path.dirname(key_path).?;
    const prior_projection = try std.fs.path.join(scratch, &.{ dir, "old.projection" });
    const prior_primary = try std.fs.path.join(scratch, &.{ dir, "old.primary" });
    const projected = try std.fs.path.join(scratch, &.{ dir, "new.projection" });
    const changed = try std.fs.path.join(scratch, &.{ dir, "changed.projection" });
    const destination = try std.fs.path.join(scratch, &.{ dir, "new.primary" });
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const authority: wire.Authority = .{ .scope = @splat(42), .provider = ring.provider() };
    const prior: wire.CohortCut = .{ .group = 37, .term = 8, .index = 17, .donor = 1, .cohort = @splat(14) };
    const next: wire.CohortCut = .{ .group = 37, .term = 9, .index = 24, .donor = 2, .cohort = @splat(15) };
    var binding: Binding = .{
        .scope = authority.scope,
        .policy_digest = @splat(3),
        .source = .{ .cut = prior, .manifest_sha256 = undefined },
        .next = next,
        .primary_receipt = .{ .position = .{ .term = 7, .index = 14 }, .command_digest = @splat(6), .conditional_outcome = .version_conflict },
        .decoder = .{
            .initial = .{ .index = 2, .term = 3, .protocol = .protected_wal, .proof_sha256 = @splat(11) },
            .operation = .{ .index = 5, .term = 4, .protocol = .operation_wal, .proof_sha256 = @splat(12) },
            .no_match = .{ .index = 7, .term = 5, .protocol = .no_match_wal, .proof_sha256 = @splat(13) },
        },
    };

    const Fixture = struct {
        fn stream(allocator: A, test_io: std.Io, provider: local.common_secret_record.KeyProvider, identity: local.common_secret_record.Identity, manifest: []const u8, body: []const u8, path: []const u8) !wire.CohortFile {
            const out = try std.Io.Dir.cwd().createFile(test_io, path, .{ .exclusive = true, .permissions = .fromMode(0o600) });
            defer out.close(test_io);
            var buffer: [4096]u8 = undefined;
            var writer = out.writer(test_io, &buffer);
            var sealed = try codec.Sealer.initScoped(allocator, test_io, provider, identity, manifest, &writer.interface);
            defer sealed.deinit(allocator);
            try sealed.interface.writeAll(body);
            try sealed.finish();
            try writer.end();
            try out.sync(test_io);
            return wire.CohortFile.measure(test_io, path);
        }
    };
    var key: [224]u8 = undefined;
    const body = try @import("shard_state_store.zig").encodeGroupStateSnapshot(scratch, .{ .start = "a", .end = "z" }, &.{.{ .key = "k", .value = "retained-activation" }}, &.{});
    const old_id: [16]u8 = @splat(7);
    const new_id: [16]u8 = @splat(8);
    const before = try Fixture.stream(a, io, authority.provider, try authority.cohortProjectionIdentity(prior, &key), &old_id, body, prior_projection);
    const after = try Fixture.stream(a, io, authority.provider, try authority.cohortProjectionIdentity(next, &key), &new_id, body, projected);
    const other = try Fixture.stream(a, io, authority.provider, try authority.cohortProjectionIdentity(next, &key), &new_id, "another activation", changed);

    // Exercise byte-for-byte transport of an opaque, multi-frame primary.
    // Only the target Lite import can validate individual rows and markers.
    const payload = try scratch.alloc(u8, 600 * 1024);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i);
    const primary = try Fixture.stream(a, io, authority.provider, try authority.cohortPrimaryIdentity(prior, &key), &binding.primaryManifest(), payload, prior_primary);
    const sealed = try authority.sealCohortManifest(a, io, .{
        .cut = prior,
        .decoder = binding.decoder,
        .primary_receipt = binding.primary_receipt,
        .projection = before,
        .primary = primary,
    });
    defer a.free(sealed);
    binding.source.manifest_sha256 = digest(sealed);
    const source: Source = .{ .sealed_manifest = sealed, .projection_path = prior_projection, .primary_path = prior_primary };
    const previous = try binding.authenticate(a, authority, sealed);
    var stale = binding;
    stale.source.manifest_sha256[0] ^= 1;
    try t.expectError(error.CheckpointActivationChanged, stale.authenticate(a, authority, sealed));
    stale = binding;
    stale.next.index = prior.index;
    try t.expectError(error.CheckpointActivationChanged, stale.authenticate(a, authority, sealed));
    stale = binding;
    stale.decoder.no_match.?.index += 1;
    try t.expectError(error.CheckpointActivationChanged, stale.authenticate(a, authority, sealed));
    stale = binding;
    stale.decoder.no_match.?.proof_sha256[0] ^= 1;
    try t.expectError(error.CheckpointActivationChanged, stale.authenticate(a, authority, sealed));
    stale = binding;
    stale.primary_receipt.?.position.index += 1;
    try t.expectError(error.CheckpointActivationChanged, stale.authenticate(a, authority, sealed));
    stale = binding;
    stale.policy_digest[0] ^= 1;
    try t.expectError(error.InvalidManagedApplyIdentity, convertPrimary(a, io, authority, stale, primary, prior_primary, destination, .{}));
    try t.expectError(error.CorruptInput, projection(a, io, authority, next, prior_projection, before.bytes, .{}));
    try t.expectError(error.CheckpointActivationChanged, convertPinned(a, io, authority, binding, previous, source, changed, other.bytes, destination, .{}));
    var damaged = primary;
    damaged.sha256[0] ^= 1;
    try t.expectError(error.SnapshotPayloadChecksumMismatch, convertPrimary(a, io, authority, binding, damaged, prior_primary, destination, .{}));
    try t.expectError(error.DeadlineExceeded, convertPrimary(a, io, authority, binding, primary, prior_primary, destination, .{ .deadline_ns = 0 }));

    const owned_path = try a.dupe(u8, projected);
    var converted = convertPinned(a, io, authority, binding, previous, source, owned_path, after.bytes, destination, .{}) catch |err| {
        a.free(owned_path);
        return err;
    };
    defer converted.deinit(a, io);
    try t.expectEqual(next, converted.selection.cut);
    try t.expectEqual(digest(converted.sealed_manifest), converted.selection.manifest_sha256);
    try t.expectEqual(binding.decoder, converted.manifest.decoder);
    try t.expectEqual(binding.primary_receipt, converted.manifest.primary_receipt);
    try t.expectEqual(after, converted.manifest.projection);
    try t.expect(!std.meta.eql(primary.sha256, converted.manifest.primary.sha256));
    try t.expectError(error.PathAlreadyExists, convertPrimary(a, io, authority, binding, primary, prior_primary, destination, .{}));

    var expected = converted.selection;
    expected.manifest_sha256[0] ^= 1;
    try t.expectError(error.CheckpointActivationChanged, converted.reopen(a, io, authority, expected));
    expected = converted.selection;
    expected.rotation = .{ .sequence = 3, .wrapping_sha256 = @splat(9) };
    var reopened = try converted.reopen(a, io, authority, expected);
    defer reopened.deinit(io);
    var buffer: [4096]u8 = undefined;
    var reader = reopened.primary.reader(io, &buffer);
    var opener = try codec.Opener.initScoped(a, authority.provider, &reader.interface, try authority.cohortPrimaryIdentity(next, &key), payload_limit);
    defer opener.deinit(a);
    try t.expectEqualSlices(u8, &binding.primaryManifest(), opener.manifest.bytes);
    var offset: usize = 0;
    var frames: usize = 0;
    while (try opener.nextFrame()) |frame| {
        try t.expect(frame.len <= payload.len - offset);
        try t.expectEqualSlices(u8, payload[offset..][0..frame.len], frame);
        offset += frame.len;
        frames += 1;
    }
    try t.expect(frames > 1);
    try t.expectEqual(payload.len, offset);
}
