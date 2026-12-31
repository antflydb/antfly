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

//! Derive a Raft bootstrap image from the independently signed shard image.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const handoff = @import("../replication/handoff.zig");
const Image = @import("../replication/return_image.zig").Image;
const state_store = @import("storage/shard_state_store.zig");
const receipts = @import("storage/raft_return_receipts.zig");
const wire = @import("antfly_local_sources").storage_db_native_raft_snapshot_contract;
const Sha256 = std.crypto.hash.sha2.Sha256;

const return_source = @import("../replication/return_source_control.zig");
const successor = @import("../metadata/quepaxa_successor_plan.zig");
const placement = @import("../metadata/initial_placement.zig");
const admin = @import("../metadata/admin.zig");
const manager = @import("../metadata/table_manager.zig");
const AdminSnapshot = @import("../metadata/api.zig").AdminSnapshot;

/// Resolve the original assignment and the active commit from a catalog
/// read at this incarnation. The activation, the routing snapshot and
/// the caller's approved roster must describe the same physical voters.
pub fn sourceMembership(
    a: std.mem.Allocator,
    remote: anytype,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    snapshot: *const AdminSnapshot,
    table: *const manager.TableRecord,
    group: u64,
    voters: []const u64,
    targets: []const u64,
    approval: ?handoff.ReturnPlan,
) !return_source.Membership {
    const incarnation = snapshot.status.metadata_incarnation orelse return error.WrongReplicaPlacement;
    const application = try @import("../replication/quepaxa_table_identity.zig").routed(snapshot.status.metadata_group_id, incarnation, table.table_id, table.name);
    if (voters.len == 0 or voters.len > 255) return error.WrongReplicaPlacement;
    const first = for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id == group and intent.record.local_node_id == voters[0]) break intent;
    } else return error.WrongReplicaPlacement;
    const catalog = @import("../metadata/api.zig").CatalogIdentity{
        .metadata_group_id = snapshot.status.metadata_group_id,
        .metadata_incarnation = incarnation,
    };
    // The first placement selects a catalog row, not a live donor. The
    // sealed sources can all be offline by the time a destination restarts.
    const bytes = try remote.readSystemCatalogAtIdentity(a, context, .{ .quepaxa_replica_admission = .{
        .group_id = group,
        .node_id = voters[0],
        .store_id = first.store_id,
        .native_return_source = true,
    } }, catalog);
    defer a.free(bytes);
    if (bytes.len > placement.Admission.max_wire_bytes) return error.WrongReplicaPlacement;
    var parsed = std.json.parseFromSlice(?placement.NativeReturnSource, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.WrongReplicaPlacement,
    };
    defer parsed.deinit();
    const assignment = parsed.value orelse return error.WrongReplicaPlacement;
    if (!std.meta.eql(assignment.placement.record, first.record) or assignment.placement.store_id != first.store_id or
        assignment.original.restore_reservation != null or assignment.original.split_reservation != null)
        return error.WrongReplicaPlacement;
    const epoch: u64 = if (assignment.successor != null) 2 else 1;
    const boundary: ?successor.ReadyCut.Cut = if (approval) |plan| blk: {
        if (plan.source_epoch != epoch or plan.source_application != application or
            plan.source_group != group or plan.target_group != group or plan.cut == 0 or
            !std.mem.eql(u8, &plan.source_incarnation, &incarnation) or
            !std.mem.eql(u64, plan.source_voters, voters) or !std.mem.eql(u64, plan.target_voters, targets))
            return error.WrongReplicaPlacement;
        break :blk .{ .index = plan.cut - 1, .hash = plan.prefix_hash };
    } else null;
    const source: @import("../metadata/native_return_cutover.zig").Source = .{
        .metadata_group = catalog.metadata_group_id,
        .metadata_incarnation = incarnation,
        .table_id = table.table_id,
        .group = group,
        .epoch = epoch,
        .application = application,
        .voters = voters,
        // The mounted checkpoint owner must independently require protection
        // for a replacement, including when a draft has no plan yet.
        .protected_native = if (approval) |plan| plan.protected_native else epoch > 1,
    };
    const serving = source.assignment(assignment.original, assignment.successor, targets, boundary) catch return error.WrongReplicaPlacement;
    if (assignment.successor != null) {
        if (!serving.matchesSuccessorPlacement(assignment.placement)) return error.WrongReplicaPlacement;
    } else if (!serving.matchesPlacement(assignment.placement)) return error.WrongReplicaPlacement;
    var seen: [255]bool = @splat(false);
    var count: usize = 0;
    for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id != group) continue;
        const slot = std.mem.indexOfScalar(u64, voters, intent.record.local_node_id) orelse return error.WrongReplicaPlacement;
        const store = admin.findStore(snapshot, intent.store_id) orelse return error.WrongReplicaPlacement;
        const matches = if (assignment.successor != null) serving.matchesSuccessorPlacement(intent) else serving.matchesPlacement(intent);
        if (seen[slot] or intent.record.native_return_plan != null or !matches or
            !serving.members[slot].matchesStore(store.*)) return error.WrongReplicaPlacement;
        seen[slot] = true;
        count += 1;
    }
    if (count != voters.len) return error.WrongReplicaPlacement;
    return .{
        .group = group,
        .epoch = epoch,
        .application = application,
        .incarnation = incarnation,
        .voters = voters,
        .parent = if (assignment.successor) |active| .{ .index = active.ready.cut.index, .hash = active.ready.cut.hash } else null,
    };
}

/// Caller has already verified the sealed image and read metadata at quorum.
pub fn prepublicationStore(
    a: std.mem.Allocator,
    remote: anytype,
    snapshot: *const AdminSnapshot,
    table: *const manager.TableRecord,
    plan: handoff.ReturnPlan,
    node_id: u64,
    store_id: u64,
) !*const manager.StoreRecord {
    _ = try sourceMembership(a, remote, .{}, snapshot, table, plan.source_group, plan.source_voters, plan.target_voters, plan);
    const store = admin.findStore(snapshot, store_id) orelse return error.WrongReplicaPlacement;
    if (store.node_id != node_id or store.drain_requested or
        !manager.placementRoleCompatible(table.placement_role, store.role))
        return error.WrongReplicaPlacement;
    for (snapshot.nodes) |node| {
        if (node.node_id == node_id and manager.nodeLifecycleActive(node.lifecycle)) return store;
    }
    return error.WrongReplicaPlacement;
}

/// Shared by the stopped inventory and the staging command. Open controls
/// first, then resolve authorization before opening any snapshot bytes.
/// Keep the descriptors until both the content and the publication names
/// have been checked. Only the staging command materializes the payload.
pub const BundleSource = struct {
    const Published = @import("../storage/snapshot_files.zig").Published;
    const Dir = std.Io.Dir;

    directory: []const u8,
    root: Dir,
    controls: Published,

    pub fn open(io: std.Io, directory: []const u8, max_metadata: u64) !BundleSource {
        const root = try Dir.cwd().openDir(io, directory, .{ .iterate = true, .follow_symlinks = false });
        errdefer root.close(io);
        const controls = try Published.openFile(io, root, "return.json", max_metadata, error.InvalidHandoff);
        return .{ .directory = directory, .root = root, .controls = controls };
    }

    pub fn close(self: BundleSource, io: std.Io) void {
        self.controls.file.close(io);
        self.root.close(io);
    }

    pub const Members = struct {
        payload: Published,
        manifest: ?Published,
        protected: bool,

        pub fn close(self: Members, io: std.Io) void {
            if (self.manifest) |m| m.file.close(io);
            self.payload.file.close(io);
        }
    };

    pub fn openMembers(self: BundleSource, io: std.Io, protected: bool) !Members {
        const limits = @import("../replication/return_image.zig");
        if (protected) {
            if (self.controls.before.size > TransferRequest.max_metadata) return error.HandoffSnapshotTooLarge;
            try requireMembers(io, self.root);
        }
        const maximum = if (protected) @as(u64, limits.max_source_snapshot_bytes) else @import("../raft/storage/snapshot_payload_store.zig").max_payload_bytes;
        const payload = try Published.openFile(io, self.root, "snapshot.bin", maximum, error.InvalidHandoff);
        errdefer payload.file.close(io);
        if (payload.before.size == 0) return error.HandoffSnapshotUnavailable;
        const manifest: ?Published = Published.openFile(io, self.root, "snapshot-manifest.bin", limits.max_manifest_bytes, error.InvalidHandoff) catch |err| switch (err) {
            error.FileNotFound => if (protected) return error.IncompleteHandoff else null,
            else => return err,
        };
        return .{ .payload = payload, .manifest = manifest, .protected = protected };
    }

    pub fn requireCurrent(self: BundleSource, io: std.Io, members: Members) !void {
        const current = try Dir.cwd().openDir(io, self.directory, .{ .iterate = true, .follow_symlinks = false });
        defer current.close(io);
        if (members.protected) try requireMembers(io, current);
        try self.controls.requireCurrent(io, current);
        try members.payload.requireCurrent(io, current);
        if (members.manifest) |manifest| {
            try manifest.requireCurrent(io, current);
        } else if (current.statFile(io, "snapshot-manifest.bin", .{ .follow_symlinks = false })) |_| {
            return error.SourceFileChanged;
        } else |err| if (err != error.FileNotFound) return err;
    }

    fn requireMembers(io: std.Io, dir: std.Io.Dir) !void {
        var members = dir.iterate();
        var seen: u8 = 0;
        while (try members.next(io)) |entry| {
            if (entry.kind != .file) return error.InvalidHandoff;
            const bit: u8 = if (std.mem.eql(u8, entry.name, "snapshot.bin"))
                1
            else if (std.mem.eql(u8, entry.name, "snapshot-manifest.bin"))
                2
            else if (std.mem.eql(u8, entry.name, "return.json"))
                4
            else
                return error.InvalidHandoff;
            if (seen & bit != 0) return error.InvalidHandoff;
            seen |= bit;
        }
        if (seen != 7) return error.IncompleteHandoff;
    }

    pub fn read(a: std.mem.Allocator, io: std.Io, member: Published) ![]u8 {
        if (member.before.size == 0) return error.IncompleteHandoff;
        const bytes = try a.alloc(u8, @intCast(member.before.size));
        errdefer a.free(bytes);
        if (try member.file.readPositionalAll(io, bytes, 0) != bytes.len) return error.SourceFileChanged;
        return bytes;
    }
};

/// The approved plan and verification key are supplied separately.
pub const Bundle = struct {
    arena: std.heap.ArenaAllocator,
    metadata: Metadata,
    image: Image,

    pub const Metadata = struct {
        target_group: u64,
        seals: []const handoff.Receipt,
        receipts: []const handoff.ReplayReceipt,
    };

    pub fn open(allocator: std.mem.Allocator, io: std.Io, directory: []const u8, approved: []const @import("../raft/return_admission.zig").NativeAuthorization) !Bundle {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const alloc = arena.allocator();
        const source = try BundleSource.open(io, directory, 64 * 1024 * 1024);
        defer source.close(io);
        const encoded = try BundleSource.read(allocator, io, source.controls);
        defer allocator.free(encoded);
        const metadata = try record_reader.parseFromSliceLeaky(Metadata, alloc, encoded, .{ .allocate = .alloc_always });
        if (metadata.target_group == 0) return error.InvalidHandoffPlan;
        const protected = for (approved) |entry| {
            if (entry.plan.target_group != metadata.target_group) continue;
            try entry.validate();
            break entry.plan.protected_native;
        } else return error.RaftReturnAuthorizationRequired;
        const members = try source.openMembers(io, protected);
        defer members.close(io);
        const bytes = try BundleSource.read(alloc, io, members.payload);
        const manifest = if (members.manifest) |m| try BundleSource.read(alloc, io, m) else "";
        try source.requireCurrent(io, members);
        return .{ .arena = arena, .metadata = metadata, .image = .{ .bytes = bytes, .manifest = manifest } };
    }

    pub fn deinit(self: *Bundle) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// The public proof and replay descriptors are small compared with the
/// native stream. The ABI passes both ciphertext slices by reference.
pub const TransferRequest = struct {
    plan: handoff.ReturnPlan,
    approved: [32]u8,
    rows: []const handoff.ReplayReceipt,

    pub const max_metadata = 4 * 1024 * 1024;
};

pub const Prepared = struct {
    image: Image,
    term: u64,

    pub fn deinit(self: Prepared, alloc: std.mem.Allocator) void {
        alloc.free(self.image.bytes);
        if (self.image.manifest.len != 0) alloc.free(self.image.manifest);
    }
};

/// The Raft staging path verifies the source image and receipts first.
pub fn derive(
    alloc: std.mem.Allocator,
    plan: handoff.ReturnPlan,
    plan_digest: [32]u8,
    source: Image,
    rows: []const handoff.ReplayReceipt,
) !Prepared {
    if (plan.protected_native) return error.ManagedApplySnapshotProtectionRequired;
    if (plan.cut == 0) return error.InvalidHandoffPlan;
    // Native files are addressed by the shard's numeric identity.
    if (plan.source_group != plan.target_group) return error.WrongHandoffGroup;
    const snapshot = try state_store.GroupStateSnapshotStream.init(source.bytes);
    const native = snapshot.native_primary orelse return error.NativeSnapshotRequired;
    try state_store.validateGroupStateSnapshotStream(alloc, plan.target_group, snapshot);
    const original = try wire.decodeIdentity(native);
    const has_origin = original.origin != null;
    if (has_origin != (source.manifest.len != 0)) return error.InvalidSnapshot;
    if (original.group_id != plan.target_group or original.through_index != plan.cut - 1) return error.ConflictingHandoff;
    const term = @max(plan.source_epoch, original.native_term);
    if (term == std.math.maxInt(u64)) return error.InvalidSnapshot;
    const footer_offset = native.len - Sha256.digest_length;
    var original_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(native[0..footer_offset], &original_digest, .{});
    if (!std.mem.eql(u8, &original_digest, native[footer_offset..])) return error.InvalidSnapshot;

    var controls = snapshot.controls();
    while (try controls.next()) |control| {
        if (std.mem.eql(u8, control.key, receipts.manifest_key) or std.mem.startsWith(u8, control.key, receipts.receipt_prefix))
            return error.ConflictingHandoff;
    }
    var encoded = std.Io.Writer.Allocating.init(alloc);
    defer encoded.deinit();
    try encoded.writer.writeAll(source.bytes[0 .. controls.pos - 1]);
    const slots = try alloc.alloc(u32, rows.len);
    defer alloc.free(slots);
    const ordered = try handoff.OrderedReceipts.init(rows, plan.cut, slots);
    try appendReceiptControls(&encoded.writer, plan_digest, .{
        .namespace = original.namespace,
        .index = original.native_index,
        .term = original.native_term,
    }, ordered);
    try encoded.writer.writeByte(0);
    try encoded.writer.writeAll(source.bytes[controls.pos..]);
    const result = try encoded.toOwnedSlice();
    errdefer alloc.free(result);

    // Sealing consumes the next consensus slot without changing shard data.
    // Keep the native checkpoint and its origin at their actual applied cut.
    const native_offset = result.len - native.len;
    const returned = result[native_offset..];
    std.mem.writeInt(u64, returned[wire.through_index_offset..][0..8], plan.cut, .little);
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(returned[0..footer_offset], &digest, .{});
    @memcpy(returned[footer_offset..], &digest);
    try verifyProjection(alloc, plan.target_group, plan.cut, plan_digest, result);
    const manifest = if (has_origin) try advanceWitness(
        alloc,
        source,
        original,
        original_digest,
        plan.cut,
        term,
        native.len,
        native_offset,
        digest,
    ) else "";
    return .{ .image = .{ .bytes = result, .manifest = manifest }, .term = term };
}

/// Check the receipt controls in the projection independently of WAL state.
pub fn verifyProjection(alloc: std.mem.Allocator, group: u64, cut: u64, digest: [32]u8, bytes: []const u8) !void {
    const state = try state_store.GroupStateSnapshotStream.init(bytes);
    try state_store.validateGroupStateSnapshotStream(alloc, group, state);
    var controls = state.controls();
    while (try controls.next()) |control| {
        if (!std.mem.eql(u8, control.key, receipts.manifest_key)) continue;
        const manifest = try receipts.Manifest.decode(control.value);
        if (manifest.cut != cut or !std.mem.eql(u8, &manifest.plan, &digest)) return error.ConflictingHandoff;
        return;
    }
    return error.MissingHandoffOrigin;
}

fn advanceWitness(
    alloc: std.mem.Allocator,
    source: Image,
    original: wire.Identity,
    original_digest: [32]u8,
    cut: u64,
    term: u64,
    native_size: usize,
    native_offset: usize,
    digest: [32]u8,
) ![]const u8 {
    const parsed = try record_reader.parseFromSlice(wire.MaterializationWitness, alloc, source.manifest, .{});
    defer parsed.deinit();
    var witness = parsed.value;
    try witness.requireFor(original.group_id, original.through_index, term, source.bytes.len);
    if (witness.native_size != native_size or witness.native_offset != source.bytes.len - native_size or
        !std.meta.eql(witness.stream.identity, original) or
        !std.mem.eql(u8, &witness.stream.footer_digest, &original_digest)) return error.InvalidSnapshot;
    witness.native_offset = native_offset;
    witness.stream.identity.through_index = cut;
    witness.stream.footer_digest = digest;
    try witness.requireFor(original.group_id, cut, term, native_offset + native_size);
    return std.json.Stringify.valueAlloc(alloc, witness, .{});
}

pub fn appendReceiptControls(
    writer: *std.Io.Writer,
    plan: [32]u8,
    native_floor: receipts.NativeFloor,
    ordered: handoff.OrderedReceipts,
) !void {
    const manifest: receipts.Manifest = .{
        .plan = plan,
        .cut = ordered.cut,
        .count = ordered.rows.len,
        .digest = ordered.digest,
        .identified = ordered.identified,
        .native_floor = native_floor,
    };
    var buffer: [receipts.Manifest.max_encoded_len]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    try writeControl(writer, receipts.manifest_key, manifest.encode(&buffer));
    try ordered.write(writer, writeControl);
}

fn writeControl(writer: *std.Io.Writer, key: []const u8, value: []const u8) !void {
    try writer.writeByte(1);
    for ([_][]const u8{ key, value }) |bytes| {
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(bytes.len), .little);
        try writer.writeAll(&length);
        try writer.writeAll(bytes);
    }
}
