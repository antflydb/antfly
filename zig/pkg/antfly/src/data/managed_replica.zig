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

//! Storage-only bootstrap for a single local voting data replica. The caller
//! supplies an authenticated full catalog cut and pins its metadata authority.
//! No peer transport, native table writer, or retained snapshot is admitted.
const std = @import("std");
const snapshot_files = @import("../storage/snapshot_files.zig");
const local = @import("antfly_local_sources");
const metadata = @import("../metadata/api.zig");
const storage = @import("../raft/storage/mod.zig");
const protection = @import("../storage/replica_protection.zig");
const wal_mod = @import("../storage/wal_runtime.zig");
const linked = @import("storage_source_options").control_only;
const apply = if (linked) @import("../storage/data_raft_apply_client.zig") else @import("storage/apply_store.zig");
const native_readiness = @import("../metadata/native_primary_readiness.zig");
const kernel_abi = @import("kernel_owner_abi");
const kernel_errors = @import("kernel_error_identity");
const native_birth = @import("../metadata/native_primary_birth.zig");
const policy = local.common_config.primary_key_policy;
const raft = @import("raft_engine").core;
const application = @import("../replication/application.zig");
const raft_entries = @import("../raft/state_machine/entries.zig");
const managed_file = @import("../metadata/managed_table_file.zig");
const row_log = @import("managed_row_log.zig");
const membership = @import("managed_membership_admission.zig");
const replacement_proof = @import("../metadata/managed_checkpoint_successor.zig");
const replacement_files = @import("../metadata/managed_successor_files.zig");
const replacement_history = @import("../metadata/managed_checkpoint_history.zig");
const checkpoint_conversion = @import("storage/managed_checkpoint_conversion.zig");
const checkpoint_activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const ByteRange = local.storage_byte_range.ByteRange;
const OrderedApplyReceipt = local.storage_db_types.OrderedApplyReceipt;
const checkpoint_wire = @import("storage/managed_apply_snapshot.zig");
const decoder_lineage = @import("storage/managed_decoder_lineage.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
pub const ReplicaCheckpointWrappingIds = local.storage_lite_protected_documents.ReplicaCheckpointWrappingIds;
pub const ReplicaCheckpointWrapping = local.storage_lite_protected_documents.Table.ReplicaCheckpointWrapping;

const placement_mod = @import("../metadata/managed_primary_placement.zig");
pub const StoragePlacement = placement_mod.StoragePlacement;
pub const Authority = placement_mod.Authority;

const cohort_selection = @import("cohort_selection.zig");
pub const CohortSelection = cohort_selection.CohortSelection;
const CohortSelectionRecord = cohort_selection.CohortSelectionRecord;

fn requireRotationTicket(a: std.mem.Allocator, encoded: []const u8, plan: managed_file.Plan, reporter: u64, sequence: u64, selection: CohortSelection, wrapping: ReplicaCheckpointWrappingIds) ![32]u8 {
    const parsed = try std.json.parseFromSlice(managed_file.Ticket, a, encoded, .{ .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    const ticket = parsed.value;
    try ticket.validate(a);
    if (ticket.reporter != reporter or !std.meta.eql(ticket.entry.plan, plan)) return error.StoreRootEnrollmentChanged;
    const rotation = try ticket.entry.pendingRotation(a, sequence);
    if (rotation.previous_selected_sequence == null and rotation.wrapping_key_refs == null and ticket.entry.installed.?.root.reporter_incarnation != reporter)
        return error.StoreRootEnrollmentChanged;
    try rotation.requireWrappingKeys(wrapping.file, wrapping.field);
    if (selection.cut.term != rotation.cut_term or selection.cut.index != rotation.cut_index or
        !std.crypto.timing_safe.eql([32]u8, selection.manifest_sha256, rotation.manifest_sha256)) return error.InvalidManagedApplyIdentity;
    return rotation.wrapping_sha256;
}

/// Metadata supplies the newly authorized file reservation separately from
/// the predecessor seal. The reservation is never relabeled with the old
/// digest. A learner import never confers a vote. A converted import can
/// also target a surviving voter, using its newly enrolled file identity.
pub const IncomingAuthorization = struct {
    replacement: replacement_proof.Replacement,
    offer: managed_file.ReservationOffer,
    /// Resolved from the local destination policy, never from the donor.
    wrapping_sha256: [32]u8,
    wrapping_key_refs: managed_file.RotationWrappingKeyRefs,
    /// Storage-kernel import only. A post-exit file has a different AAD
    /// and private namespace from the learner's predecessor checkpoint.
    converted: ?replacement_proof.Seal = null,

    const cohort = @import("../metadata/managed_replica_cohort.zig");
    pub const max_bytes = 2 * cohort.max_bytes + managed_file.max_offer_bytes +
        cohort.max_replicas * (4 * @sizeOf(local.storage_db_root_signing_identity.PqPublicKey) + 2048) + 8192;

    fn prepare(self: *const IncomingAuthorization, a: std.mem.Allocator, ticket: managed_file.Ticket) !replacement_proof.Prepared {
        if (self.converted != null) return error.CheckpointActivationChanged;
        return self.requireReservation(a, ticket);
    }

    /// Two bounded canonical JSON values in one borrowed kernel request.
    /// Raw NUL cannot appear in either value. An ordinary file ticket never
    /// carries a reservation and cannot open a private rotated generation.
    pub const max_reopen_bytes = managed_file.max_ticket_bytes + 1 + max_bytes;

    pub fn encodeReopen(self: *const IncomingAuthorization, a: std.mem.Allocator, ticket: managed_file.Ticket) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(a);
        errdefer out.deinit();
        try std.json.Stringify.value(ticket, .{}, &out.writer);
        const end = out.written().len;
        if (end > managed_file.max_ticket_bytes) return error.CatalogCommandTooLarge;
        try out.writer.writeByte(0);
        try std.json.Stringify.value(self.*, .{}, &out.writer);
        if (out.written().len - end - 1 > max_bytes) return error.CatalogCommandTooLarge;
        return out.toOwnedSlice();
    }

    /// Limit a reservation to the exact private directory used by import.
    /// An ordinary checkpoint or a published serving path is never eligible.
    fn requirePrivateRoot(self: *const IncomingAuthorization, a: std.mem.Allocator, io: std.Io, node: Node, plan: managed_file.Plan, root: []const u8, mode: enum { stage, reopen }) !void {
        const expected = if (self.converted) |seal|
            try Replica.successorPath(a, node, seal, plan)
        else
            try Replica.incomingPath(a, node, plan.group.group_id);
        defer a.free(expected);
        const parent = std.fs.path.dirname(expected) orelse return error.InvalidReplicaState;
        if (!std.fs.path.isAbsolute(root) or !std.mem.eql(u8, std.fs.path.dirname(root) orelse return error.InvalidReplicaState, parent) or
            !std.mem.startsWith(u8, root, expected)) return error.InvalidReplicaState;
        const suffix = root[expected.len..];
        if (suffix.len != 0) {
            if (!std.mem.startsWith(u8, suffix, ".restore-stage-")) return error.InvalidReplicaState;
        } else if (mode != .reopen) return error.InvalidReplicaState;
        if ((try std.Io.Dir.cwd().statFile(io, parent, .{ .follow_symlinks = false })).kind != .directory or
            (try std.Io.Dir.cwd().statFile(io, root, .{ .follow_symlinks = false })).kind != .directory)
            return error.InvalidReplicaState;
    }

    fn resolveWrapping(self: *const IncomingAuthorization, a: std.mem.Allocator, io: std.Io, primary_path: []const u8, field_path: []const u8) !ReplicaCheckpointWrappingIds {
        var primary: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = primary_path };
        var fields: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = field_path };
        const pins: @import("managed_successor_reservation.zig").Pins = .{ .digest = self.wrapping_sha256, .refs = self.wrapping_key_refs };
        return pins.resolve(a, &primary, &fields);
    }

    pub fn requireReservation(self: *const IncomingAuthorization, a: std.mem.Allocator, ticket: managed_file.Ticket) !replacement_proof.Prepared {
        try ticket.validate(a);
        const plan = ticket.entry.plan;
        if (ticket.entry.installed != null or ticket.entry.rotation != null or ticket.entry.previous_selection != null or
            ticket.rotation_pq_key_id != null or !std.meta.eql(plan, self.offer.plan) or
            std.mem.allEqual(u8, &self.wrapping_sha256, 0)) return error.StoreRootEnrollmentChanged;
        const prepared = try self.replacement.prepare(a);
        const next = self.replacement.successor;
        try next.requireAuthority(a, ticket.authority);
        if (plan.replica_id == 0 or plan.replica_id > prepared.count) return error.StoreRootEnrollmentChanged;
        const slot: usize = @intCast(plan.replica_id - 1);
        const member = &next.replicas[slot];
        if (self.converted) |seal| {
            const cut = seal.cut;
            try cohort_selection.validateSelection(prepared.cut.group, prepared.successor, .{ .cut = cut, .manifest_sha256 = seal.manifest_sha256 });
            if (cut.index <= prepared.cut.index or cut.term < prepared.cut.term or
                std.mem.indexOfScalar(u64, prepared.before[0..prepared.count], cut.donor) == null or
                std.mem.indexOfScalar(u64, prepared.after[0..prepared.count], cut.donor) == null)
                return error.CheckpointActivationChanged;
        } else if (prepared.before[slot] == prepared.after[slot]) return error.StoreRootEnrollmentChanged;
        if (ticket.reporter != prepared.voters[slot].reporter or
            !std.meta.eql(ticket.installation_pq_key_id, @as(?[32]u8, member.activation_key_id)))
            return error.StoreRootEnrollmentChanged;
        try self.offer.verify(a, .{
            .scope = next.scope,
            .cohort_digest = prepared.successor,
            .slot = .{ .identity = member.identity, .replica_id = plan.replica_id },
            .pq_key_id = member.activation_key_id,
        }, &prepared.keys[slot]);
        return prepared;
    }
};

const incoming_parent = "managed-incoming";
const successor_parent = "managed-successors";

fn successorName(buf: []u8, seal: replacement_proof.Seal, plan: managed_file.Plan) ![]const u8 {
    return std.fmt.bufPrint(buf, "group-{d}-{x}-{x}", .{ seal.cut.group, &seal.manifest_sha256, &plan.expected.file_id });
}

pub const Node = struct {
    node_id: u64,
    store_id: u64,
    replica_root_dir: []const u8,
    registry: policy.Registry,
    snapshot_registry: policy.SnapshotRegistry = .{},
    storage_context: ?*anyopaque = null,

    const cohort_selection_name = "cohort-selection.afse";
    const SelectionKeyId = struct {
        bytes: [local.common_secret_contract.max_identity_bytes]u8 = undefined,
        len: usize = 0,

        fn slice(self: *const SelectionKeyId) ?[]const u8 {
            return if (self.len == 0) null else self.bytes[0..self.len];
        }
    };

    pub fn cohortGenerationPath(self: Node, a: std.mem.Allocator, selection: CohortSelection) ![]u8 {
        const cut = selection.cut;
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, cut.group, self.node_id);
        defer layout.deinit(a);
        return std.fmt.allocPrint(a, "{s}/cohort-recovery/cut-{d}-{d}-{d}-{x}", .{ layout.root_dir, cut.index, cut.term, cut.donor, &selection.manifest_sha256 });
    }

    pub fn cohortRotationPath(self: Node, a: std.mem.Allocator, selection: CohortSelection, sequence: u64) ![]u8 {
        const cut = selection.cut;
        if (sequence == 0) return error.InvalidManagedApplyIdentity;
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, cut.group, self.node_id);
        defer layout.deinit(a);
        return std.fmt.allocPrint(a, "{s}/cohort-rotation/rotation-{d}-{d}-{d}-{d}-{x}", .{ layout.root_dir, sequence, cut.index, cut.term, cut.donor, &selection.manifest_sha256 });
    }

    fn rotationCapturePath(self: Node, a: std.mem.Allocator, plan: managed_file.Plan, sequence: u64) ![]u8 {
        if (sequence == 0) return error.InvalidManagedApplyIdentity;
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
        defer layout.deinit(a);
        return std.fmt.allocPrint(a, "{s}/cohort-rotation-input/capture-{d}", .{ layout.root_dir, sequence });
    }

    fn selectedCohortPath(self: Node, a: std.mem.Allocator, selection: CohortSelection) ![]u8 {
        if (selection.rotation) |rotation| return self.cohortRotationPath(a, selection, rotation.sequence);
        return self.cohortGenerationPath(a, selection);
    }

    fn cohortSelectionBinding(self: Node, plan: managed_file.Plan) !cohort_selection.Binding {
        if (plan.identity.node_id != self.node_id or plan.identity.store_id != self.store_id)
            return error.InvalidManagedApplyIdentity;
        return .{
            .group = plan.group.group_id,
            .enrollment = try plan.identity.digest(),
            .cohort = plan.cohort_digest orelse return error.InvalidManagedApplyIdentity,
            .file_id = plan.expected.file_id,
        };
    }

    pub fn readCohortSelection(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan) !?CohortSelection {
        const record = (try self.readCohortSelectionRecord(a, io, plan, null)) orelse return null;
        if (record.rotation_fence != null) return error.ReadUnavailable;
        return record.selection();
    }

    fn readCohortSelectionRecord(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, key_id: ?*SelectionKeyId) !?CohortSelectionRecord {
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
        defer layout.deinit(a);
        const dir = std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer dir.close(io);
        const file = dir.openFile(io, cohort_selection_name, .{ .follow_symlinks = false, .allow_directory = false }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer file.close(io);
        var buffer: [cohort_selection.max_bytes]u8 = undefined;
        const size = try file.length(io);
        if (size == 0 or size > buffer.len) return error.InvalidManagedApplyIdentity;
        const encoded = buffer[0..size];
        if (try file.readPositionalAll(io, encoded, 0) != encoded.len) return error.InvalidManagedApplyIdentity;
        const key_path = try self.registry.keyringPath(a, io, .{ .bytes = plan.primary_policy });
        defer a.free(key_path);
        var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
        const binding = try self.cohortSelectionBinding(plan);
        const result = try binding.open(a, keyring.provider(), encoded);
        if (key_id) |out| {
            const id = (try local.common_secret_record.decode(encoded)).key_id;
            @memcpy(out.bytes[0..id.len], id);
            out.len = id.len;
        }
        return result;
    }

    fn validateSelection(plan: managed_file.Plan, selection: CohortSelection) !void {
        try cohort_selection.validateSelection(plan.group.group_id, plan.cohort_digest, selection);
    }

    pub fn writeCohortSelection(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, selection: CohortSelection) !void {
        try validateSelection(plan, selection);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
        defer layout.deinit(a);
        const dir = try std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false });
        defer dir.close(io);
        const lock = try lockCohortSelection(a, io, layout.root_dir);
        defer lock.close(io);
        var key_id: SelectionKeyId = .{};
        if (try self.readCohortSelectionRecord(a, io, plan, &key_id)) |record| {
            if (record.rotation_fence != null) return error.ReadUnavailable;
            const previous = record.selection();
            if (std.meta.eql(previous, selection)) return fs_paths.syncDirPortable(io, layout.root_dir);
            try cohort_selection.requireSelectionAdvance(previous, selection);
        }
        try self.publishCohortSelectionRecord(a, io, plan, dir, layout.root_dir, .init(selection, null), if (selection.rotation != null) key_id.slice() else null);
    }

    fn lockCohortSelection(a: std.mem.Allocator, io: std.Io, root: []const u8) !std.Io.File {
        const path = try std.fs.path.join(a, &.{ root, ".cohort-selection.lock" });
        defer a.free(path);
        return fs_paths.createFilePortable(io, path, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true, .permissions = .fromMode(0o600) });
    }

    /// The caller has stopped all progress on the retiring owner at this
    /// exact committed cut before durably recording a possible cutover.
    pub fn fenceCohortRotation(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, selection: CohortSelection, recipient_state: raft.HardState) !void {
        try validateSelection(plan, selection);
        try cohort_selection.validateRotationFence(selection, recipient_state);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
        defer layout.deinit(a);
        const dir = try std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false });
        defer dir.close(io);
        const lock = try lockCohortSelection(a, io, layout.root_dir);
        defer lock.close(io);
        var previous: ?CohortSelection = null;
        var key_id: SelectionKeyId = .{};
        if (try self.readCohortSelectionRecord(a, io, plan, &key_id)) |record| {
            if (record.rotation_fence) |fence| {
                if (!std.meta.eql(record.selection(), selection) or !std.meta.eql(fence.recipient_state, recipient_state))
                    return error.ReadUnavailable;
                return fs_paths.syncDirPortable(io, layout.root_dir);
            }
            previous = record.selection();
            try cohort_selection.requireSelectionAdvance(previous.?, selection);
        }
        try self.publishCohortSelectionRecord(a, io, plan, dir, layout.root_dir, .init(selection, .{
            .previous = previous,
            .recipient_state = recipient_state,
        }), key_id.slice());
    }

    fn publishCohortSelectionRecord(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, dir: std.Io.Dir, root: []const u8, record: CohortSelectionRecord, wrapping_key_id: ?[]const u8) !void {
        const key_path = try self.registry.keyringPath(a, io, .{ .bytes = plan.primary_policy });
        defer a.free(key_path);
        var key_bytes: [224]u8 = undefined;
        var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path, .wrapping_key_id = wrapping_key_id };
        const clear = try std.json.Stringify.valueAlloc(a, record, .{ .emit_null_optional_fields = false });
        defer a.free(clear);
        const encoded = try local.common_secret_record.seal(a, io, keyring.provider(), try (try self.cohortSelectionBinding(plan)).identity(&key_bytes), clear);
        defer a.free(encoded);
        try writeSelectorBytes(a, io, dir, cohort_selection_name, encoded, false);
        fs_paths.syncDirPortable(io, root) catch return error.GenerationDurabilityUncertain;
    }

    fn writeSelectorBytes(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8, encoded: []const u8, preserve: bool) !void {
        var nonce: [16]u8 = undefined;
        try io.randomSecure(&nonce);
        const temporary = try std.fmt.allocPrint(a, ".cohort-selection-{x}.tmp", .{&nonce});
        defer a.free(temporary);
        {
            const pending = try dir.createFile(io, temporary, .{ .exclusive = true, .permissions = .fromMode(0o600) });
            errdefer dir.deleteFile(io, temporary) catch {};
            defer pending.close(io);
            try pending.writePositionalAll(io, encoded, 0);
            try pending.sync(io);
        }
        errdefer dir.deleteFile(io, temporary) catch {};
        if (preserve) try dir.renamePreserve(temporary, dir, name, io) else try dir.rename(temporary, dir, name, io);
    }

    fn finishCohortRotationFence(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, expected: CohortSelectionRecord, decision: union(enum) { commit: ?[]const u8, cancel }) !void {
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
        defer layout.deinit(a);
        const dir = try std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false });
        defer dir.close(io);
        const lock = try lockCohortSelection(a, io, layout.root_dir);
        defer lock.close(io);
        var key_id: SelectionKeyId = .{};
        const current = try self.readCohortSelectionRecord(a, io, plan, &key_id);
        const selection: ?CohortSelection = switch (decision) {
            .commit => expected.selection(),
            .cancel => expected.rotation_fence.?.previous,
        };
        if (current == null or current.?.rotation_fence == null) {
            const selected = if (current) |record| record.selection() else null;
            if (!std.meta.eql(selected, selection)) return error.InvalidManagedApplyIdentity;
            return fs_paths.syncDirPortable(io, layout.root_dir);
        }
        if (!std.meta.eql(current.?, expected)) return error.InvalidManagedApplyIdentity;
        if (selection) |selected| {
            const wrapper = switch (decision) {
                .commit => |id| id,
                .cancel => key_id.slice(),
            };
            return self.publishCohortSelectionRecord(a, io, plan, dir, layout.root_dir, .init(selected, null), wrapper);
        }
        try dir.deleteFile(io, cohort_selection_name);
        fs_paths.syncDirPortable(io, layout.root_dir) catch return error.GenerationDurabilityUncertain;
    }

    fn rotationFileKeyId(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, field_keyring: []const u8, rotation: managed_file.Rotation) !?[]u8 {
        const refs = rotation.wrapping_key_refs orelse return null;
        const keyring_path = try self.registry.keyringPath(a, io, .{ .bytes = plan.primary_policy });
        defer a.free(keyring_path);
        var file_keys: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
        var field_keys: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = field_keyring };
        const file_id = try file_keys.idByFingerprintAlloc(a, refs.file);
        errdefer a.free(file_id);
        const field_id = try field_keys.idByFingerprintAlloc(a, refs.field);
        defer a.free(field_id);
        try rotation.requireWrappingKeys(file_id, field_id);
        return file_id;
    }

    fn syncSelectedRotation(self: Node, a: std.mem.Allocator, io: std.Io, plan: managed_file.Plan, expected: CohortSelection) !void {
        if (expected.rotation == null) return;
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
        defer layout.deinit(a);
        const lock = try lockCohortSelection(a, io, layout.root_dir);
        defer lock.close(io);
        const selected = (try self.readCohortSelection(a, io, plan)) orelse return error.InvalidManagedApplyIdentity;
        if (!std.meta.eql(selected, expected)) return error.InvalidManagedApplyIdentity;
        try fs_paths.syncDirPortable(io, layout.root_dir);
    }

    pub fn managedFileTicketRequest(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, group: u64, reporter: u64) !managed_file.TicketRequest {
        return self.ticketRequest(a, io, authority, group, reporter, .provision, null);
    }

    pub fn managedFileRotationRequest(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, group: u64, reporter: u64, sequence: u64) !managed_file.TicketRequest {
        return self.ticketRequest(a, io, authority, group, reporter, .provision, .{ .sequence = sequence });
    }

    pub const RotationStage = struct {
        sequence: u64,
        cut: checkpoint_wire.CohortCut,
        sealed_manifest: []const u8,
        primary_path: []const u8,
        destination: []const u8,
        transfer_keys: policy.SnapshotKeyring,
        file_key_id: []const u8,
        field_key_id: []const u8,

        pub fn kernelRequest(self: RotationStage, operator_secret: []const u8, ticket_bytes: []const u8) @import("kernel_owner_abi").ManagedFileStageRotationRequest {
            return .{
                .checkpoint = .{
                    .archive = .{ .destination = .fromSlice(self.destination), .operator_secret = .fromSlice(operator_secret) },
                    .group_id = self.cut.group,
                    .cut_term = self.cut.term,
                    .cut_index = self.cut.index,
                    .donor = self.cut.donor,
                    .cohort = self.cut.cohort,
                    .snapshot_scope = self.transfer_keys.scope,
                    .snapshot_keyring = .fromSlice(self.transfer_keys.keyring_path),
                },
                .sequence = self.sequence,
                .ticket = .fromSlice(ticket_bytes),
                .sealed_manifest = .fromSlice(self.sealed_manifest),
                .primary_path = .fromSlice(self.primary_path),
                .file_key_id = .fromSlice(self.file_key_id),
                .field_key_id = .fromSlice(self.field_key_id),
            };
        }
    };

    /// Resolve the current authorization before asking the storage owner
    /// to stage an encrypted candidate under its local successor wrappers.
    pub fn stageManagedFileRotation(self: Node, a: std.mem.Allocator, io: std.Io, owner: ManagedFileOwnerRef, mounted_ticket: managed_file.Ticket, operator_secret: []const u8, catalog: ManagedFileCatalog, context: RequestContext, input: RotationStage) !void {
        const encoded = try self.fetchManagedFileRotation(a, io, mounted_ticket, catalog, context, .{ .sequence = input.sequence });
        defer a.free(encoded);
        const parsed = try std.json.parseFromSlice(managed_file.Ticket, a, encoded, .{});
        defer parsed.deinit();
        if (parsed.value.entry.previous_selection) |previous| {
            try Replica.requireRotationFloor(previous.request, try self.readCohortSelection(a, io, mounted_ticket.entry.plan));
            try owner.requireWrappingDigest(operator_secret, previous.request.wrapping_sha256);
        }
        try owner.stageRotation(operator_secret, encoded, input);
    }

    fn fetchManagedFileRotation(self: Node, a: std.mem.Allocator, io: std.Io, mounted_ticket: managed_file.Ticket, catalog: ManagedFileCatalog, context: RequestContext, lookup: RotationTicketLookup) ![]u8 {
        try context.ensureActive();
        const plan = mounted_ticket.entry.plan;
        const group = plan.group;
        const request = try self.ticketRequest(a, io, .{
            .metadata_group_id = group.metadata_group_id,
            .metadata_incarnation = group.metadata_incarnation,
        }, group.group_id, mounted_ticket.reporter, .provision, lookup);
        if (!std.meta.eql(request.identity, plan.identity)) return error.StoreRootEnrollmentChanged;
        const encoded = try catalog.call(catalog.ptr, a, context, .{ .managed_file_provision_ticket = request });
        errdefer a.free(encoded);
        if (encoded.len > managed_file.max_ticket_bytes) return error.CatalogCommandTooLarge;
        try context.ensureActive();
        return encoded;
    }

    fn fencedRotationTicket(self: Node, a: std.mem.Allocator, io: std.Io, ticket: managed_file.Ticket, catalog: ManagedFileCatalog, context: RequestContext, sequence: u64) !std.json.Parsed(managed_file.Ticket) {
        const encoded = try self.fetchManagedFileRotation(a, io, ticket, catalog, context, .{ .sequence = sequence, .recovery = true });
        defer a.free(encoded);
        const parsed = try std.json.parseFromSlice(managed_file.Ticket, a, encoded, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
        errdefer parsed.deinit();
        try parsed.value.validate(a);
        if (parsed.value.reporter != ticket.reporter or !std.meta.eql(parsed.value.entry.plan, ticket.entry.plan))
            return error.StoreRootEnrollmentChanged;
        return parsed;
    }

    fn submitRotationProof(self: Node, comptime phase: enum { cutover, selected, cancellation }, a: std.mem.Allocator, io: std.Io, authorized: managed_file.Ticket, rotation: managed_file.Rotation, catalog: ManagedFileCatalog, context: RequestContext) !void {
        try context.ensureActive();
        var root = try self.matchingRoot(a, io, authorized);
        defer std.crypto.secureZero(u8, &root.seed);
        const intent: managed_file.RotationCommand = .{ .plan = authorized.entry.plan, .rotation = rotation };
        const Proof = switch (phase) {
            .cutover => managed_file.RotationCutover,
            .selected => managed_file.RotationSelection,
            .cancellation => managed_file.RotationCancellation,
        };
        var pq = try self.enrolledSigner(a, io, root.root_incarnation, authorized.rotation_pq_key_id);
        defer std.crypto.secureZero(u8, &pq.seed);
        const installed = authorized.entry.installed orelse return error.StoreRootEnrollmentChanged;
        const proof = try Proof.signHybrid(a, intent, authorized.reporter, installed.root.root_generation, root, &pq);
        try context.ensureActive();
        const command: managed_file.Command = switch (phase) {
            .cutover => .{ .commit_rotation = .{ .intent = intent, .proof = proof } },
            .selected => .{ .confirm_rotation_selection = .{ .intent = intent, .proof = proof } },
            .cancellation => .{ .confirm_rotation_cancel_recovery = .{ .intent = intent, .proof = proof } },
        };
        const response = try catalog.call(catalog.ptr, a, context, .{ .managed_table_file = command });
        a.free(response);
    }

    pub fn managedRaftBootstrapRequest(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, group: u64, reporter: u64) !managed_file.TicketRequest {
        return self.ticketRequest(a, io, authority, group, reporter, .bootstrap, null);
    }

    fn enrolledSigner(self: Node, a: std.mem.Allocator, io: std.Io, incarnation: u128, expected: ?[32]u8) !local.storage_db_root_signing_identity.PqIdentity {
        const id = expected orelse return error.StoreRootEnrollmentChanged;
        var pq = (try local.storage_db_root_signing_identity.loadPqIdentity(a, io, self.replica_root_dir, incarnation)) orelse return error.StoreRootEnrollmentChanged;
        errdefer std.crypto.secureZero(u8, &pq.seed);
        if (!std.crypto.timing_safe.eql([32]u8, pq.key_id, id)) return error.StoreRootEnrollmentChanged;
        return pq;
    }

    pub fn attestManagedCohort(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, reporter: u64, expected: @import("../metadata/managed_replica_cohort.zig").Scope, catalog: ManagedFileCatalog, context: RequestContext) !@import("../metadata/managed_replica_cohort.zig").Replica {
        const cohort = @import("../metadata/managed_replica_cohort.zig");
        try context.ensureActive();
        if (expected.range.metadata_group_id != authority.metadata_group_id or
            !std.mem.eql(u8, &expected.range.metadata_incarnation, &authority.metadata_incarnation)) return error.StoreRootEnrollmentChanged;
        const request = try self.ticketRequest(a, io, authority, expected.range.group_id, reporter, .attest_cohort, null);
        const bytes = try catalog.call(catalog.ptr, a, context, .{ .managed_cohort_attestation_scope = request });
        defer a.free(bytes);
        if (bytes.len > cohort.max_attestation_bytes) return error.CatalogCommandTooLarge;
        const parsed = try std.json.parseFromSlice(cohort.Scope, a, bytes, .{});
        defer parsed.deinit();
        var scope = parsed.value;
        const key_id = scope.attestation_pq_key_id;
        scope.attestation_pq_key_id = null;
        if (!std.meta.eql(expected, scope)) return error.StoreRootEnrollmentChanged;
        try context.ensureActive();
        var pq = try self.enrolledSigner(a, io, request.identity.root_incarnation, key_id);
        defer std.crypto.secureZero(u8, &pq.seed);
        return cohort.Replica.attest(a, io, self.registry, self.replica_root_dir, scope, request.identity, reporter, &pq);
    }

    pub fn offerManagedFile(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, reporter: u64, expected: managed_file.OfferRequest, secret: []const u8, catalog: ManagedFileCatalog, context: RequestContext) !managed_file.ReservationOffer {
        try context.ensureActive();
        const range = expected.scope.range;
        if (range.metadata_group_id != authority.metadata_group_id or
            !std.mem.eql(u8, &range.metadata_incarnation, &authority.metadata_incarnation)) return error.StoreRootEnrollmentChanged;
        const request = try self.ticketRequest(a, io, authority, range.group_id, reporter, .offer_file, null);
        const bytes = try catalog.call(catalog.ptr, a, context, .{ .managed_file_offer_assignment = request });
        defer a.free(bytes);
        if (bytes.len > managed_file.max_offer_bytes) return error.CatalogCommandTooLarge;
        const parsed = try std.json.parseFromSlice(managed_file.OfferRequest, a, bytes, .{});
        defer parsed.deinit();
        if (!std.meta.eql(parsed.value, expected) or !std.meta.eql(parsed.value.slot.identity, request.identity)) return error.StoreRootEnrollmentChanged;
        const path = try self.registry.keyringPath(a, io, .{ .bytes = expected.scope.primary_policy });
        defer a.free(path);
        try context.ensureActive();
        var root = try local.storage_db_root_signing_identity.load(a, io, self.replica_root_dir);
        defer std.crypto.secureZero(u8, &root.seed);
        var pq = try self.enrolledSigner(a, io, root.root_incarnation, parsed.value.pq_key_id);
        defer std.crypto.secureZero(u8, &pq.seed);
        return parsed.value.offer(a, secret, root, &pq);
    }

    const RotationTicketLookup = struct { sequence: u64, recovery: bool = false };

    fn ticketRequest(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, group: u64, reporter: u64, purpose: managed_file.TicketPurpose, lookup: ?RotationTicketLookup) !managed_file.TicketRequest {
        var root = try local.storage_db_root_signing_identity.load(a, io, self.replica_root_dir);
        defer std.crypto.secureZero(u8, &root.seed);
        const request: managed_file.TicketRequest = .{
            .identity = self.managedFileIdentity(authority, root),
            .metadata_group = authority.metadata_group_id,
            .range_group = group,
            .reporter = reporter,
            .rotation_sequence = if (lookup) |rotation| rotation.sequence else null,
            .rotation_recovery = if (lookup) |rotation| rotation.recovery else false,
        };
        return request.sign(root, purpose);
    }

    pub fn managedFileWorkRequest(self: Node, a: std.mem.Allocator, io: std.Io, authority: Authority, reporter: u64, after: ?u64, limit: u16) !managed_file.WorkRequest {
        var root = try local.storage_db_root_signing_identity.load(a, io, self.replica_root_dir);
        defer std.crypto.secureZero(u8, &root.seed);
        const request: managed_file.WorkRequest = .{
            .identity = self.managedFileIdentity(authority, root),
            .metadata_group = authority.metadata_group_id,
            .reporter = reporter,
            .after_group = after,
            .limit = limit,
        };
        return request.sign(root);
    }

    fn managedFileIdentity(self: Node, authority: Authority, root: local.storage_db_root_signing_identity.State) @import("../metadata/store_root_enrollment.zig").Identity {
        return .{
            .metadata_incarnation = authority.metadata_incarnation,
            .node_id = self.node_id,
            .store_id = self.store_id,
            .root_incarnation = root.root_incarnation,
            .public_key = root.public_key,
        };
    }

    /// Provision or reopen the exact child authorized by metadata and prove
    /// both key envelopes. Callers supply the generation of the local owner
    /// they will report to metadata, and their configured field provider.
    pub fn provisionManagedFile(self: Node, a: std.mem.Allocator, io: std.Io, ticket: managed_file.Ticket, config: ManagedFileConfig) !managed_file.Acknowledgment {
        if (ticket.reporter != config.reporter) return error.StoreRootEnrollmentChanged;
        try ticket.validate(a);
        _ = try local.storage_db_root_signing_identity.attestedRootGeneration(config.root_selection_generation);
        const opened = try self.openManagedFile(a, io, ticket, config.keys(), true, true, null);
        defer opened.deinit();
        return self.signManagedFile(a, io, ticket, config.operator_secret, opened.owner, config.root_selection_generation);
    }

    fn matchingRoot(self: Node, a: std.mem.Allocator, io: std.Io, ticket: managed_file.Ticket) !local.storage_db_root_signing_identity.State {
        const identity = ticket.entry.plan.identity;
        var root = try local.storage_db_root_signing_identity.load(a, io, self.replica_root_dir);
        errdefer std.crypto.secureZero(u8, &root.seed);
        if (identity.node_id != self.node_id or identity.store_id != self.store_id or identity.root_incarnation != root.root_incarnation or
            !std.mem.eql(u8, &identity.public_key, &root.public_key) or ticket.reporter == 0) return error.StoreRootEnrollmentChanged;
        return root;
    }

    fn openManagedFile(self: Node, a: std.mem.Allocator, io: std.Io, ticket: managed_file.Ticket, config: ManagedFileKeys, create_if_missing: bool, read_only_existing: bool, checkpoint_path: ?[]const u8) !*OpenedManagedFile {
        const plan = ticket.entry.plan;
        const identity = plan.identity;
        if (checkpoint_path == null and try Replica.hasIncomingGeneration(io, self, plan.group.group_id))
            return error.StorageOwnerAdmissionPending;
        var root = try self.matchingRoot(a, io, ticket);
        std.crypto.secureZero(u8, &root.seed);
        const definition = ticket.authority.pending.definition;
        const replica: policy.ManagedTableReplica = .{ .group = plan.group, .store_enrollment = try identity.digest() };
        const binding = try replica.bindFile(plan.group.namespace.table_id, plan.policy_id, plan.policy_digest);
        const file_id = plan.expected.file_id;
        const expectation = try policy.ManagedFileExpectation.init(config.operator_secret, binding, file_id);
        if (!std.crypto.timing_safe.eql([32]u8, expectation.installed_digest, plan.expected.installed_digest)) return error.Forbidden;

        const opened = try a.create(OpenedManagedFile);
        errdefer a.destroy(opened);
        const initial_keys: ?ReplicaCheckpointWrappingIds = if (ticket.entry.installed != null)
            null
        else if (config.successor_keys) |ids|
            ids
        else if (definition.policy.initial_wrapping_keys) |pins|
            .{ .file = pins.file, .field = pins.field }
        else
            null;
        opened.keyring = .{ .alloc = a, .io = io, .path = try self.registry.keyringPath(a, io, .{ .bytes = plan.primary_policy }) };
        errdefer a.free(opened.keyring.path);
        if (initial_keys) |pins| opened.keyring.wrapping_key_id = try a.dupe(u8, pins.file);
        errdefer if (opened.keyring.wrapping_key_id) |id| a.free(id);
        const parent = try std.fs.path.join(a, &.{ self.replica_root_dir, "managed-tables" });
        defer a.free(parent);
        const directory = try std.fmt.allocPrint(a, "{s}/group-{d}", .{ parent, plan.group.group_id });
        defer a.free(directory);
        opened.path = if (checkpoint_path) |path| try a.dupe(u8, path) else try std.fs.path.join(a, &.{ directory, "primary.aflite" });
        errdefer a.free(opened.path);

        const protected = local.storage_lite_protected_documents;
        var open: protected.Config = .{
            .policy = definition.policy,
            .issuer = definition.issuer,
            .signing_secret = config.operator_secret,
            .grant_secret = config.grant_secret,
            .auth_revision = config.auth_revision,
            .sql_catalog_epoch = config.sql_catalog_epoch,
            .file_keys = opened.keyring.provider(),
            .field_keys = config.field_keys,
            .replica = replica,
            .file_cipher = if (definition.policy.file_cipher) |cipher| cipher.suite() else null,
            .file_wrapping_key_id = if (initial_keys) |keys| keys.file else null,
            .provision_field_wrapping_key_id = if (initial_keys) |keys| keys.field else null,
            .enrollment = .{ .reserved = .{
                .file_id = file_id,
                .tag = policy.ManagedFileProof.tagFor(.reservation, config.operator_secret, binding, file_id),
                .installed_digest = expectation.installed_digest,
            } },
        };
        if (ticket.entry.installed) |installed| {
            // An acknowledged file may be moved or lost. Reusing its ID for
            // a fresh empty generation would destroy the admission guarantee.
            open.enrolled_file_id = file_id;
            open.enrollment = .{ .confirmed = installed.file.tag };
        } else if (!create_if_missing) {
            open.enrolled_file_id = file_id;
            open.enrollment = .{ .confirmed = policy.ManagedFileProof.tagFor(.installed, config.operator_secret, binding, file_id) };
        } else {
            // Check the assigned signer before creating any local state.
            var pq = try self.enrolledSigner(a, io, identity.root_incarnation, ticket.installation_pq_key_id);
            std.crypto.secureZero(u8, &pq.seed);
            if (checkpoint_path != null) {
                // Only importIncomingPrimary can create a checkpoint-path
                // owner. Create exclusively, even for a matching file ID.
                opened.owner = if (definition.relational_schema) |schema|
                    .{ .relational = try protected.ColumnTable.create(a, io, opened.path, open, schema) }
                else
                    .{ .document = try protected.Table.create(a, io, opened.path, open) };
                return opened;
            }
            // Provisioning a primary can precede creation of the canonical
            // WAL. Exclude the incoming handoff during this interval too.
            var live = try storage.ReplicaPathLayout.initForLocalNode(a, self.replica_root_dir, plan.group.group_id, self.node_id);
            defer live.deinit(a);
            const lock = try Replica.lockLocalPublication(a, io, self, live);
            defer lock.close(io);
            if (try Replica.hasIncomingGeneration(io, self, plan.group.group_id)) return error.StorageOwnerAdmissionPending;
            try fs_paths.createDirPathPortable(io, directory);
            try fs_paths.syncDirPortable(io, parent);
            try fs_paths.syncDirPortable(io, self.replica_root_dir);
        }
        opened.owner = if (definition.relational_schema) |schema| .{ .relational = if (open.enrolled_file_id != null)
            try protected.ColumnTable.open(a, io, opened.path, open, schema, read_only_existing)
        else
            try protected.ColumnTable.provision(a, io, opened.path, open, schema) } else .{ .document = if (open.enrolled_file_id != null)
            try protected.Table.open(a, io, opened.path, open, read_only_existing)
        else
            try protected.Table.provision(a, io, opened.path, open) };
        return opened;
    }

    fn stageIncomingPrimary(self: Node, a: std.mem.Allocator, io: std.Io, input: Replica.IncomingInput, root: []const u8) !void {
        if (!linked) return self.importIncomingPrimary(a, io, input.ticket, input.operator_secret, input.field_keyring_path, input.authorization, root, input.sealed_manifest, input.primary_path);
        const ticket = try std.json.Stringify.valueAlloc(a, input.ticket, .{});
        defer a.free(ticket);
        const authorization = try std.json.Stringify.valueAlloc(a, input.authorization.*, .{});
        defer a.free(authorization);
        try kernel_errors.statusToError(kernel_abi.antfly_managed_file_import_learner(&.{
            .context = self.storage_context,
            .node_id = self.node_id,
            .store_id = self.store_id,
            .replica_root = .fromSlice(self.replica_root_dir),
            .primary_keyring_registry = .fromSlice(self.registry.directory orelse return error.ManagedPrimaryKeyPolicyUnavailable),
            .field_keyring = .fromSlice(input.field_keyring_path),
            .operator_secret = .fromSlice(input.operator_secret),
            .ticket = .fromSlice(ticket),
        }, &.{
            .authorization = .fromSlice(authorization),
            .snapshot_registry = .fromSlice(self.snapshot_registry.directory orelse return error.ManagedPrimaryKeyPolicyUnavailable),
            .root = .fromSlice(root),
            .primary_path = .fromSlice(input.primary_path),
            .sealed_manifest = .fromSlice(input.sealed_manifest),
        }));
    }

    /// Storage kernel entry point. Import only into an exclusive private
    /// learner or converted generation. Ordinary enrollment and checkpoint open
    /// paths cannot create a missing installed file.
    pub fn importIncomingPrimary(
        self: Node,
        a: std.mem.Allocator,
        io: std.Io,
        ticket: managed_file.Ticket,
        secret: []const u8,
        fields: []const u8,
        approval: *const IncomingAuthorization,
        root: []const u8,
        sealed_manifest: []const u8,
        primary_path: []const u8,
    ) !void {
        const plan = ticket.entry.plan;
        const prepared = try approval.requireReservation(a, ticket);
        const seal = approval.converted orelse approval.replacement.sealed;
        if (approval.converted == null and try Replica.hasIncomingGeneration(io, self, prepared.cut.group)) return error.InvalidReplicaState;
        try approval.requirePrivateRoot(a, io, self, plan, root, .stage);
        if (!std.fs.path.isAbsolute(fields) or fields.len >= std.fs.max_path_bytes or std.mem.indexOfScalar(u8, fields, 0) != null)
            return error.InvalidReplicaState;
        const private = try std.Io.Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
        defer private.close(io);
        const output = try std.fs.path.join(a, &.{ root, "primary.aflite" });
        defer a.free(output);
        var transfer = try self.snapshot_registry.resolve(a, io, .{ .bytes = plan.primary_policy }, plan.group);
        defer transfer.deinit(a);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(sealed_manifest, &digest, .{});
        if (!std.meta.eql(digest, seal.manifest_sha256)) return error.CheckpointActivationChanged;
        const manifest = try authority.openCohortManifest(a, seal.cut, sealed_manifest);
        const input = try std.Io.Dir.cwd().openFile(io, primary_path, .{ .follow_symlinks = false, .allow_directory = false });
        defer input.close(io);
        try manifest.primary.requireFile(io, input);
        const primary_keyring = try self.registry.keyringPath(a, io, .{ .bytes = plan.primary_policy });
        defer a.free(primary_keyring);
        const ids = try approval.resolveWrapping(a, io, primary_keyring, fields);
        defer a.free(ids.file);
        defer a.free(ids.field);
        var field_keys: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = fields, .wrapping_key_id = ids.field };
        const revision = std.atomic.Value(u64).init(1);
        const opened = try self.openManagedFile(a, io, ticket, .{
            .operator_secret = secret,
            .auth_revision = &revision,
            .field_keys = field_keys.provider(),
            .successor_keys = ids,
        }, true, false, output);
        defer opened.deinit();
        try opened.confirm(secret, plan.expected.file_id);
        var identity: [224]u8 = undefined;
        const transfer_id = try authority.cohortPrimaryIdentity(seal.cut, &identity);
        const expected = if (manifest.primary_receipt) |item| item.position else null;
        var buffer: [32 * 1024]u8 = undefined;
        var reader = input.reader(io, &buffer);
        switch (opened.owner) {
            inline else => |table| {
                try table.requireReplicaWrappingDigest(secret, approval.wrapping_sha256);
                _ = try table.importReplicaRows(secret, expected, authority.provider, transfer_id, &reader.interface, storage.snapshot_payload_store.max_payload_bytes);
            },
        }
    }

    fn signManagedFile(self: Node, a: std.mem.Allocator, io: std.Io, ticket: managed_file.Ticket, secret: []const u8, owner: managed_file.Owner, selection_generation: u64) !managed_file.Acknowledgment {
        const plan = ticket.entry.plan;
        const identity = plan.identity;
        const generation = try local.storage_db_root_signing_identity.attestedRootGeneration(selection_generation);
        var root = try self.matchingRoot(a, io, ticket);
        defer std.crypto.secureZero(u8, &root.seed);
        const registration = try std.json.Stringify.valueAlloc(a, identity, .{});
        defer a.free(registration);
        const current: managed_file.Placement = .{
            .identity = identity,
            .group = plan.group,
            .replica_id = plan.replica_id,
            .reporter_incarnation = ticket.reporter,
            .root_generation = generation,
        };
        var pq = try self.enrolledSigner(a, io, root.root_incarnation, ticket.installation_pq_key_id);
        defer std.crypto.secureZero(u8, &pq.seed);
        return managed_file.Acknowledgment.fromOwner(a, owner, secret, current, registration, plan.policy_id, plan.policy_digest, plan.expected, root, &pq);
    }
};

const OpenedManagedFile = struct {
    keyring: local.common_secret_keyring.Keyring,
    path: []const u8,
    owner: managed_file.Owner,

    fn confirm(self: *const OpenedManagedFile, secret: []const u8, expected_file: [16]u8) !void {
        const file_id = switch (self.owner) {
            inline else => |table| try table.confirmEnrollment(secret),
        };
        if (!std.crypto.timing_safe.eql([16]u8, file_id, expected_file)) return error.StoreRootEnrollmentChanged;
    }

    fn deinit(self: *OpenedManagedFile) void {
        const a = self.keyring.alloc;
        switch (self.owner) {
            inline else => |table| table.close(),
        }
        a.free(self.path);
        a.free(self.keyring.path);
        if (self.keyring.wrapping_key_id) |id| a.free(id);
        a.destroy(self);
    }
};

const ManagedFileKeys = struct {
    operator_secret: []const u8,
    successor_keys: ?ReplicaCheckpointWrappingIds = null,
    grant_secret: ?[]const u8 = null,
    auth_revision: *const std.atomic.Value(u64),
    sql_catalog_epoch: ?*const std.atomic.Value(u64) = null,
    field_keys: local.common_secret_record.KeyProvider,
};

pub const ManagedFileConfig = struct {
    operator_secret: []const u8,
    auth_revision: *const std.atomic.Value(u64),
    sql_catalog_epoch: ?*const std.atomic.Value(u64) = null,
    field_keys: local.common_secret_record.KeyProvider,
    reporter: u64,
    root_selection_generation: u64,

    fn keys(self: @This()) ManagedFileKeys {
        return .{
            .operator_secret = self.operator_secret,
            .auth_revision = self.auth_revision,
            .sql_catalog_epoch = self.sql_catalog_epoch,
            .field_keys = self.field_keys,
        };
    }
};

pub const ManagedFilePreparation = union(enum) {
    /// The maintenance worker opens the exact file for one operation.
    prepare: ?u64,
    /// The runtime already holds the owner. A receipt can be supplied from
    /// that owner once its selected generation has been observed.
    retained: ?managed_file.Acknowledgment,
};

/// Borrowed local authority. Only the exact mounted runtime owner may supply
/// a generation. Metadata independently matches its committed store report.
pub const ManagedFileProvisioning = struct {
    operator_secret: []const u8,
    field_keyring_path: []const u8,
    ptr: *anyopaque,
    generation_fn: *const fn (*anyopaque, managed_file.BootstrapTicket, managed_file.TicketRequest, []const u64, RequestContext) anyerror!ManagedFilePreparation,
    needs_recovery_fn: ?*const fn (*anyopaque, u64, u64) bool = null,
    fence_replacement_fn: ?*const fn (*anyopaque, managed_file.Plan) void = null,
};

const CatalogCall = @import("../system_catalog/server_call.zig").Call;
const RequestContext = local.api_operation.RequestContext;

/// Sign every managed read before contacting the catalog, including the first.
pub fn authenticatedManagedRead(a: std.mem.Allocator, io: ?std.Io, root_dir: []const u8, source: anytype, context: RequestContext, input: CatalogCall) ![]u8 {
    const root = switch (input) {
        .managed_file_work_page => |work| work.identity.root_incarnation,
        inline .managed_file_provision_ticket, .managed_raft_bootstrap_ticket, .managed_cohort_attestation_scope, .managed_file_offer_assignment => |ticket| ticket.identity.root_incarnation,
        .managed_checkpoint_authority => |query| query.ticket.identity.root_incarnation,
        else => return source.systemCatalog(a, context, input),
    };
    try context.ensureActive();
    var pq = (try local.storage_db_root_signing_identity.loadPqIdentity(a, io orelse return error.BackendRuntimeUnavailable, root_dir, root)) orelse return error.Forbidden;
    defer std.crypto.secureZero(u8, &pq.seed);
    var signed = input;
    switch (signed) {
        .managed_file_work_page => |*work| try work.countersign(&pq),
        .managed_file_provision_ticket => |*ticket| try ticket.countersign(.provision, &pq),
        .managed_raft_bootstrap_ticket => |*ticket| try ticket.countersign(.bootstrap, &pq),
        .managed_cohort_attestation_scope => |*ticket| try ticket.countersign(.attest_cohort, &pq),
        .managed_file_offer_assignment => |*ticket| try ticket.countersign(.offer_file, &pq),
        .managed_checkpoint_authority => |*query| try query.ticket.countersign(.bootstrap, &pq),
        else => unreachable,
    }
    return source.systemCatalog(a, context, signed);
}

test "managed table file authenticated reads always countersign and bind purpose and page" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const signing = local.storage_db_root_signing_identity;
    var root = try signing.loadOrCreate(a, io, path);
    defer std.crypto.secureZero(u8, &root.seed);
    var pq = try signing.preparePqIdentity(a, io, path);
    defer std.crypto.secureZero(u8, &pq.seed);
    const public = (try signing.MLDSA87.KeyPair.generateDeterministic(pq.seed)).public_key.toBytes();
    const identity: @import("../metadata/store_root_enrollment.zig").Identity = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 7,
        .store_id = 8,
        .root_incarnation = root.root_incarnation,
        .public_key = root.public_key,
    };
    const Fixture = struct {
        public_key: ?*const signing.PqPublicKey = null,
        calls: usize = 0,

        pub fn systemCatalog(self: *@This(), alloc: std.mem.Allocator, _: RequestContext, input: CatalogCall) ![]u8 {
            self.calls += 1;
            switch (input) {
                .managed_file_work_page => |page| {
                    try page.verify();
                    try page.verifyPq(self.public_key orelse return error.Forbidden);
                },
                .managed_raft_bootstrap_ticket => |ticket| {
                    try ticket.verify(.bootstrap);
                    try ticket.verifyPq(.bootstrap, self.public_key orelse return error.Forbidden);
                },
                else => return error.Forbidden,
            }
            return alloc.dupe(u8, "ok");
        }
    };
    var source: Fixture = .{};
    const page = try (managed_file.WorkRequest{ .metadata_group = 21, .identity = identity, .reporter = 13 }).sign(root);
    try std.testing.expectError(error.Forbidden, page.verifyPq(&public));
    const request: CatalogCall = .{ .managed_file_work_page = page };
    try std.testing.expectError(error.BackendRuntimeUnavailable, authenticatedManagedRead(a, null, path, &source, .{}, request));
    try std.testing.expectEqual(0, source.calls);
    try std.testing.expectError(error.Forbidden, authenticatedManagedRead(a, io, path, &source, .{}, request));
    try std.testing.expectEqual(1, source.calls);
    source.public_key = &public;
    a.free(try authenticatedManagedRead(a, io, path, &source, .{}, request));
    try std.testing.expectEqual(2, source.calls);
    var ticket = try (managed_file.TicketRequest{ .metadata_group = 21, .identity = identity, .range_group = 401, .reporter = 13 }).sign(root, .bootstrap);
    a.free(try authenticatedManagedRead(a, io, path, &source, .{}, .{ .managed_raft_bootstrap_ticket = ticket }));
    try std.testing.expectEqual(3, source.calls);
    source.public_key = null;
    try std.testing.expectError(error.Forbidden, authenticatedManagedRead(a, io, path, &source, .{}, request));
    try std.testing.expectEqual(4, source.calls);
    var signed_page = page;
    try signed_page.countersign(&pq);
    const other = (try signing.MLDSA87.KeyPair.generateDeterministic(@splat(81))).public_key.toBytes();
    try std.testing.expectError(error.Forbidden, signed_page.verifyPq(&other));
    signed_page.limit -= 1;
    try std.testing.expectError(error.Forbidden, signed_page.verifyPq(&public));
    try std.testing.expectError(error.Forbidden, ticket.verifyPq(.bootstrap, &public));
    try ticket.countersign(.bootstrap, &pq);
    try std.testing.expectError(error.Forbidden, ticket.verifyPq(.bootstrap, &other));
    try std.testing.expectError(error.Forbidden, ticket.verifyPq(.provision, &public));
    const wire = try std.json.Stringify.valueAlloc(a, ticket, .{});
    defer a.free(wire);
    const parsed = try std.json.parseFromSlice(managed_file.TicketRequest, a, wire, .{});
    defer parsed.deinit();
    try parsed.value.verifyPq(.bootstrap, &public);
}

pub const ManagedFileCatalog = struct {
    ptr: *anyopaque,
    call: *const fn (*anyopaque, std.mem.Allocator, RequestContext, CatalogCall) anyerror![]u8,
};

pub const ManagedFileSweep = struct {
    after: ?u64 = null,
    const page_size = 4;

    pub const Round = struct {
        context: RequestContext = .{},
        discovery_deadline_ns: ?u64 = null,

        fn discovery(self: Round) RequestContext {
            var request = self.context;
            if (self.discovery_deadline_ns) |limit|
                request.deadline_ns = @min(request.deadline_ns orelse limit, limit);
            return request;
        }

        fn work(self: Round, item: managed_file.WorkItem, recovering: bool) RequestContext {
            // Capture verification can involve a durable local rewrite. Only
            // an active rotation or its fenced recovery gets the rest of the
            // round. The readiness proof has its own shorter lifetime.
            return if (item.rotation_work != null or recovering) self.context else self.discovery();
        }
    };

    /// Consume one page. Visit failing reservations again on the next sweep
    /// so one unavailable key or replica cannot starve the following groups.
    pub fn run(self: *@This(), a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, reporter: u64, provisioning: ManagedFileProvisioning, catalog: ManagedFileCatalog, round: Round) !void {
        const context = round.discovery();
        try context.ensureActive();
        const request = try node.managedFileWorkRequest(a, io, authority, reporter, self.after, page_size);
        const bytes = try catalog.call(catalog.ptr, a, context, .{ .managed_file_work_page = request });
        defer a.free(bytes);
        if (bytes.len > page_size * 512) return error.InvalidManagedFileWorkPage;
        const page = try std.json.parseFromSlice(managed_file.WorkPage, a, bytes, .{});
        defer page.deinit();
        try page.value.validate(request);

        for (page.value.items) |item| {
            try round.context.ensureActive();
            const needs_recovery = if (provisioning.needs_recovery_fn) |needed| needed(provisioning.ptr, item.range_group, reporter) else false;
            if (item.replacement_pending or item.installed_reporter != reporter or item.rotation_work != null or needs_recovery) {
                process(a, io, node, authority, reporter, item, provisioning, catalog, round.work(item, needs_recovery)) catch |err| switch (err) {
                    error.Canceled, error.Cancelled => return err,
                    error.DeadlineExceeded => {
                        self.after = item.range_group;
                        return err;
                    },
                    else => std.log.warn("managed file provisioning deferred group={d} err={s}", .{ item.range_group, @errorName(err) }),
                };
            }
            self.after = item.range_group;
        }
        self.after = page.value.next_after;
    }

    fn process(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, reporter: u64, item: managed_file.WorkItem, provisioning: ManagedFileProvisioning, catalog: ManagedFileCatalog, context: RequestContext) !void {
        try context.ensureActive();
        const request = try node.managedRaftBootstrapRequest(a, io, authority, item.range_group, reporter);
        const bytes = try catalog.call(catalog.ptr, a, context, .{ .managed_raft_bootstrap_ticket = request });
        defer a.free(bytes);
        if (bytes.len > managed_file.max_bootstrap_ticket_bytes) return error.CatalogCommandTooLarge;
        const ticket = try std.json.parseFromSlice(managed_file.BootstrapTicket, a, bytes, .{});
        defer ticket.deinit();
        const plan = ticket.value.file.entry.plan;
        if (plan.group.namespace.table_id != item.table_id or !std.mem.eql(u8, &plan.expected.file_id, &item.file_id))
            return error.StoreRootEnrollmentChanged;
        const voters = try ticket.value.voterIds(a, request);
        defer a.free(voters);
        if (ticket.value.replacement_pending) {
            // Even an installed owner with unchanged reporter can be fenced.
            // Never call the ordinary file preparer for this observation.
            if (provisioning.fence_replacement_fn) |fence| fence(provisioning.ptr, plan);
            return;
        }
        const needs_recovery = if (provisioning.needs_recovery_fn) |needed| needed(provisioning.ptr, item.range_group, reporter) else false;
        const entry = ticket.value.file.entry;
        const skip_installation = if (entry.installed) |ack| ack.root.reporter_incarnation == reporter or entry.hasRotationCutover() or entry.hasLiveRotation() else false;
        if (skip_installation and entry.liveRotationWork() == null and !needs_recovery) return;
        try context.ensureActive();
        const preparation = try provisioning.generation_fn(provisioning.ptr, ticket.value, request, voters, context);
        if (skip_installation) return;
        const ack = (switch (preparation) {
            .prepare => |generation| try prepareReservedFile(a, io, node, ticket.value.file, provisioning, generation),
            .retained => |receipt| receipt,
        }) orelse return;
        try context.ensureActive();
        const result = try catalog.call(catalog.ptr, a, context, .{ .managed_table_file = .{ .acknowledge = .{ .plan = plan, .installed = ack } } });
        defer a.free(result);
        const status = try std.json.parseFromSlice(managed_file.Status, a, result, .{});
        defer status.deinit();
        if (status.value.phase != .installed or !std.mem.eql(u8, &status.value.file_id, &item.file_id)) return error.MetadataMutationOutcomeUnknown;
    }
};

test "managed table file authenticated reads reserve time for rotation without renewing the round" {
    var stopped = std.atomic.Value(bool).init(false);
    var round: ManagedFileSweep.Round = .{
        .context = .{ .deadline_ns = std.math.maxInt(u64), .cancellation = .fromAtomic(&stopped) },
        .discovery_deadline_ns = 0,
    };
    var item: managed_file.WorkItem = .{ .range_group = 1, .table_id = 2, .file_id = @splat(3), .installed_reporter = null };
    try std.testing.expectError(error.DeadlineExceeded, round.discovery().ensureActive());
    try std.testing.expectError(error.DeadlineExceeded, round.work(item, false).ensureActive());
    try round.work(item, true).ensureActive();
    item.rotation_work = 1;
    try round.work(item, false).ensureActive();
    const executing = round.work(item, false);
    stopped.store(true, .release);
    try std.testing.expectError(error.Canceled, executing.ensureActive());
    stopped.store(false, .release);
    round.discovery_deadline_ns = std.math.maxInt(u64);
    round.context.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, round.discovery().ensureActive());
    try std.testing.expectError(error.DeadlineExceeded, round.work(item, false).ensureActive());
}

fn prepareReservedFile(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, provisioning: ManagedFileProvisioning, generation: ?u64) !?managed_file.Acknowledgment {
    if (!linked) return prepareManagedFileWithKeyring(a, io, node, ticket, provisioning.operator_secret, provisioning.field_keyring_path, generation);
    const abi = @import("kernel_owner_abi");
    const ticket_bytes = try std.json.Stringify.valueAlloc(a, ticket, .{});
    defer a.free(ticket_bytes);
    var output: abi.OwnedBytes = .{};
    try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_prepare(&.{
        .context = node.storage_context,
        .node_id = node.node_id,
        .store_id = node.store_id,
        .replica_root = .fromSlice(node.replica_root_dir),
        .primary_keyring_registry = .fromSlice(node.registry.directory orelse return error.ManagedPrimaryKeyPolicyUnavailable),
        .field_keyring = .fromSlice(provisioning.field_keyring_path),
        .operator_secret = .fromSlice(provisioning.operator_secret),
        .ticket = .fromSlice(ticket_bytes),
        .has_selection_generation = @intFromBool(generation != null),
        .selection_generation = generation orelse 0,
    }, &output));
    defer abi.antfly_storage_owner_buffer_destroy(&output);
    const parsed = try std.json.parseFromSlice(?managed_file.Acknowledgment, a, output.slice(), .{});
    defer parsed.deinit();
    return parsed.value;
}

const ManagedColumnTable = local.storage_lite_protected_documents.ColumnTable;

pub const ManagedReadRow = struct {
    const Secret = local.common_secret_record.SecretBytes;

    json: Secret,
    private_value: ?Secret = null,
    version: ?u64 = null,

    pub fn deinit(self: *ManagedReadRow, a: std.mem.Allocator) void {
        self.json.deinit(a);
        if (self.private_value) |*value| value.deinit(a);
        self.* = undefined;
    }
};

pub const AppliedReceipt = struct {
    term: u64,
    index: u64,
    proof: ?struct { digest: [32]u8, outcome: row_log.Outcome } = null,
};

/// Physical owner for the exact file selected by an authenticated ticket.
/// The protecting engine copies policy, schema and secret bytes. The owner
/// keeps both key-provider paths and its authorization counters alive.
pub const ManagedFileOwner = struct {
    fields: local.common_secret_keyring.Keyring,
    auth_revision: std.atomic.Value(u64),
    sql_catalog_epoch: std.atomic.Value(u64),
    selected: *OpenedManagedFile,
    plan: managed_file.Plan,
    reporter: u64,
    row_kind: row_log.Kind,
    bounds: ByteRange,

    pub const Options = struct {
        create_if_missing: bool = true,
        read_only_existing: bool = false,
        grant_secret: ?[]const u8 = null,
        checkpoint_path: ?[]const u8 = null,
        incoming: ?*const IncomingAuthorization = null,
    };

    pub fn open(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, operator_secret: []const u8, field_keyring_path: []const u8, options: Options) !*ManagedFileOwner {
        try ticket.validate(a);
        if (options.checkpoint_path) |path| {
            if (options.create_if_missing or !std.fs.path.isAbsolute(path) or path.len >= std.fs.max_path_bytes or
                std.mem.indexOfScalar(u8, path, 0) != null)
                return error.InvalidManagedApplyIdentity;
        }
        if (!std.fs.path.isAbsolute(field_keyring_path) or field_keyring_path.len >= std.fs.max_path_bytes or
            std.mem.indexOfScalar(u8, field_keyring_path, 0) != null) return error.InvalidConfig;
        var private_grant: [32]u8 = undefined;
        defer std.crypto.secureZero(u8, &private_grant);
        const successor_keys: ?ReplicaCheckpointWrappingIds = if (options.incoming) |approval| ids: {
            const path = options.checkpoint_path orelse return error.InvalidReplicaState;
            if (options.grant_secret != null or options.read_only_existing or !std.mem.eql(u8, std.fs.path.basename(path), "primary.aflite"))
                return error.InvalidReplicaState;
            _ = try approval.requireReservation(a, ticket);
            const root = std.fs.path.dirname(path) orelse return error.InvalidReplicaState;
            try approval.requirePrivateRoot(a, io, node, ticket.entry.plan, root, .reopen);
            if ((try std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })).kind != .file) return error.InvalidReplicaState;
            const keyring = try node.registry.keyringPath(a, io, .{ .bytes = ticket.entry.plan.primary_policy });
            defer a.free(keyring);
            // The caller cannot supply or recover the private grant key.
            try io.randomSecure(&private_grant);
            break :ids try approval.resolveWrapping(a, io, keyring, field_keyring_path);
        } else null;
        defer if (successor_keys) |ids| {
            a.free(ids.file);
            a.free(ids.field);
        };
        const mounted = try a.create(ManagedFileOwner);
        errdefer a.destroy(mounted);
        mounted.fields = .{ .alloc = a, .io = io, .path = try a.dupe(u8, field_keyring_path) };
        errdefer a.free(mounted.fields.path);
        if (successor_keys) |ids| {
            mounted.fields.wrapping_key_id = try a.dupe(u8, ids.field);
        } else if (ticket.entry.installed == null) {
            if (ticket.authority.pending.definition.policy.initial_wrapping_keys) |pins|
                mounted.fields.wrapping_key_id = try a.dupe(u8, pins.field);
        }
        errdefer if (mounted.fields.wrapping_key_id) |id| a.free(id);
        mounted.auth_revision = .init(1);
        mounted.sql_catalog_epoch = .init(ticket.authority.pending.definition.policy.catalog_epoch);
        mounted.plan = ticket.entry.plan;
        mounted.reporter = ticket.reporter;
        mounted.row_kind = row_log.Kind.fromDefinition(ticket.authority.pending.definition);
        const range = ticket.authority.range;
        const start = try a.dupe(u8, range.start_key);
        errdefer a.free(start);
        const end = try a.dupe(u8, range.end_key orelse "");
        errdefer a.free(end);
        mounted.bounds = .{ .start = start, .end = end };
        mounted.selected = try node.openManagedFile(a, io, ticket, .{
            .operator_secret = operator_secret,
            .grant_secret = if (successor_keys != null) &private_grant else options.grant_secret,
            .successor_keys = successor_keys,
            .auth_revision = &mounted.auth_revision,
            .sql_catalog_epoch = &mounted.sql_catalog_epoch,
            .field_keys = mounted.fields.provider(),
        }, options.create_if_missing, options.read_only_existing, options.checkpoint_path);
        errdefer mounted.selected.deinit();
        try mounted.selected.confirm(operator_secret, mounted.plan.expected.file_id);
        if (options.incoming) |approval| try mounted.requireWrappingDigest(operator_secret, approval.wrapping_sha256);
        return mounted;
    }

    pub fn advanceGrantRevision(self: *ManagedFileOwner, revision: u64) !void {
        if (revision == 0 or self.auth_revision.fetchMax(revision, .acq_rel) > revision)
            return error.RowPolicyCatalogChanged;
    }

    const RowOperation = union(enum) {
        authorize: []const u8,
        apply: local.storage_lite_protected_documents.CommittedPosition,
        apply_versioned: local.storage_lite_protected_documents.CommittedPosition,
    };

    pub fn readRow(self: *ManagedFileOwner, a: std.mem.Allocator, token: []const u8, key: []const u8, decrypt: bool, versioned: bool, context: *const RequestContext) !?ManagedReadRow {
        try context.ensureActive();
        return switch (self.selected.owner) {
            .document => |owner| blk: {
                if (!versioned) break :blk .{ .json = (try owner.getControlled(a, token, key, decrypt, context)) orelse return null };
                var version: u64 = undefined;
                const json = (try owner.getProjectedVersionedControlled(a, token, key, decrypt, &version, context)) orelse return null;
                break :blk .{ .json = json, .version = version };
            },
            .relational => |owner| blk: {
                var version: u64 = undefined;
                const row = (try owner.getControlled(a, token, key, decrypt, if (versioned) &version else null, context)) orelse return null;
                break :blk .{
                    .json = .{ .bytes = row.public_json },
                    .private_value = row.private_value,
                    .version = if (versioned) version else null,
                };
            },
        };
    }

    pub fn openRange(self: *ManagedFileOwner, token: []const u8, options: ManagedColumnTable.RangeOptions) !*ManagedColumnTable.RangeCursor {
        const table = switch (self.selected.owner) {
            .relational => |table| table,
            .document => return error.Forbidden,
        };
        for ([_]@FieldType(ManagedColumnTable.RangeOptions, "lower"){ options.lower, options.upper }) |maybe| {
            if (maybe) |bound| if (bound.key.len == 0 or bound.key.len > 1024) return error.InvalidArgument;
        }
        var bounded = options;
        if (self.bounds.start.len != 0 and
            (options.lower == null or std.mem.order(u8, options.lower.?.key, self.bounds.start) == .lt))
            bounded.lower = .{ .key = self.bounds.start };
        if (self.bounds.end.len != 0 and
            (options.upper == null or std.mem.order(u8, options.upper.?.key, self.bounds.end) != .lt))
            bounded.upper = .{ .key = self.bounds.end, .inclusive = false };
        return table.openRange(token, bounded);
    }

    pub fn authorizeRows(self: *ManagedFileOwner, token: []const u8, bytes: []const u8) !void {
        const command = try row_log.decode(bytes);
        if (!command.conditional) return self.dispatchRows(command, .{ .authorize = token });
        const mutations = try self.conditionalRows(command);
        defer self.fields.alloc.free(mutations);
        if (command.operation) |operation|
            try self.selected.owner.relational.authorizeTrackedConditional(token, mutations, operation)
        else
            try self.selected.owner.relational.authorizeCommittedConditional(token, mutations);
    }

    pub fn readOperation(self: *ManagedFileOwner, token: []const u8, operation: row_log.Operation, applied_index: u64) !local.storage_managed_operation.Observation {
        if (self.selected.owner != .relational) return error.Forbidden;
        return self.selected.owner.relational.readTrackedOperation(token, operation, applied_index);
    }

    pub fn appliedReceipt(self: *ManagedFileOwner) !?AppliedReceipt {
        switch (self.selected.owner) {
            .document => |owner| {
                const position = (try owner.orderedApplyReceipt()) orelse return null;
                return .{ .term = position.term, .index = position.index };
            },
            .relational => |owner| return convertNativeReceipt(try owner.appliedReceipt()),
        }
    }

    fn convertNativeReceipt(value: ?local.storage_lite_protected_documents.ColumnTable.AppliedReceipt) ?AppliedReceipt {
        const receipt = value orelse return null;
        return .{
            .term = receipt.position.term,
            .index = receipt.position.index,
            .proof = if (receipt.proof) |proof| .{
                .digest = proof.digest,
                .outcome = switch (proof.outcome) {
                    inline else => |outcome| @field(row_log.Outcome, @tagName(outcome)),
                },
            } else null,
        };
    }

    pub fn verifyCheckpoint(self: *ManagedFileOwner, operator_secret: []const u8, path: []const u8, wrapping: ReplicaCheckpointWrapping) !?AppliedReceipt {
        return switch (self.selected.owner) {
            inline else => |owner| convertNativeReceipt(try owner.verifyReplicaCheckpoint(operator_secret, path, wrapping)),
        };
    }

    pub fn requireWrappingDigest(self: *ManagedFileOwner, operator_secret: []const u8, digest: [32]u8) !void {
        switch (self.selected.owner) {
            inline else => |owner| try owner.requireReplicaWrappingDigest(operator_secret, digest),
        }
    }

    pub fn copyArchive(self: *ManagedFileOwner, operator_secret: []const u8, destination: []const u8, expected: ?OrderedApplyReceipt) !void {
        switch (self.selected.owner) {
            inline else => |owner| try owner.copyReplicaArchiveSnapshot(operator_secret, destination, expected),
        }
    }

    fn checkpointKeyring(self: *ManagedFileOwner, expected: ?OrderedApplyReceipt, cut: checkpoint_wire.CohortCut, keys: policy.SnapshotKeyring) !local.common_secret_keyring.Keyring {
        if (cut.group != self.plan.group.group_id or cut.donor == 0 or cut.term == 0 or cut.index == 0 or
            !std.meta.eql(self.plan.cohort_digest, @as(?[32]u8, cut.cohort))) return error.InvalidManagedApplyIdentity;
        if (expected) |position| {
            if (position.term == 0 or position.index == 0 or position.term > cut.term or position.index > cut.index or
                (position.index == cut.index and position.term != cut.term)) return error.InvalidManagedApplyIdentity;
        }
        const scope = try self.plan.group.scope(.{ .bytes = self.plan.primary_policy });
        if (!std.mem.eql(u8, &scope, &keys.scope)) return error.InvalidManagedApplyIdentity;
        return .{ .alloc = self.fields.alloc, .io = self.fields.io, .path = keys.keyring_path };
    }

    pub fn exportCheckpoint(self: *ManagedFileOwner, operator_secret: []const u8, destination: []const u8, expected: ?OrderedApplyReceipt, cut: checkpoint_wire.CohortCut, keys: policy.SnapshotKeyring) !void {
        if (cut.donor != self.plan.identity.node_id) return error.InvalidManagedApplyIdentity;
        var keyring = try self.checkpointKeyring(expected, cut, keys);
        const authority: checkpoint_wire.Authority = .{ .scope = keys.scope, .provider = keyring.provider() };
        var identity: [224]u8 = undefined;
        switch (self.selected.owner) {
            inline else => |owner| try owner.exportReplicaCheckpoint(operator_secret, expected, authority.provider, try authority.cohortPrimaryIdentity(cut, &identity), destination),
        }
    }

    pub fn stageCheckpoint(self: *ManagedFileOwner, operator_secret: []const u8, destination: []const u8, primary_path: []const u8, primary: checkpoint_wire.CohortFile, receipt: ?checkpoint_wire.CohortPrimaryEvidence, cut: checkpoint_wire.CohortCut, keys: policy.SnapshotKeyring, inherited_digest: ?[32]u8) !void {
        const expected = inherited_digest orelse return self.stageCheckpointWithKeys(operator_secret, destination, primary_path, primary, receipt, cut, keys, null);
        const a = self.fields.alloc;
        const dependencies = switch (self.selected.owner) {
            inline else => |owner| try owner.generationKeyDependencies(a, operator_secret),
        };
        defer a.free(dependencies.file_wrapping_key_id);
        defer a.free(dependencies.field_wrapping_key_id);
        const actual = try policy.managedReplicaWrappingDigest(dependencies.file_wrapping_key_id, dependencies.field_wrapping_key_id);
        if (!std.crypto.timing_safe.eql([32]u8, actual, expected)) return error.Forbidden;
        try self.stageCheckpointUsingIds(operator_secret, destination, primary_path, primary, receipt, cut, keys, .{
            .file = dependencies.file_wrapping_key_id,
            .field = dependencies.field_wrapping_key_id,
        });
    }

    pub fn stageAuthorizedRotation(self: *ManagedFileOwner, operator_secret: []const u8, ticket_bytes: []const u8, input: Node.RotationStage) !void {
        const a = self.fields.alloc;
        if (ticket_bytes.len == 0 or ticket_bytes.len > managed_file.max_ticket_bytes or
            input.sealed_manifest.len == 0 or input.sealed_manifest.len > @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes)
            return error.InvalidManagedApplyIdentity;
        var manifest_digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(input.sealed_manifest, &manifest_digest, .{});
        _ = try requireRotationTicket(a, ticket_bytes, self.plan, self.reporter, input.sequence, .{
            .cut = input.cut,
            .manifest_sha256 = manifest_digest,
        }, .{ .file = input.file_key_id, .field = input.field_key_id });

        var transfer = try self.checkpointKeyring(null, input.cut, input.transfer_keys);
        const authority: checkpoint_wire.Authority = .{ .scope = input.transfer_keys.scope, .provider = transfer.provider() };
        const manifest = try authority.openCohortManifest(a, input.cut, input.sealed_manifest);
        try self.stageCheckpointUsingIds(operator_secret, input.destination, input.primary_path, manifest.primary, manifest.primary_receipt, manifest.cut, input.transfer_keys, .{
            .file = input.file_key_id,
            .field = input.field_key_id,
        });
    }

    fn stageCheckpointUsingIds(self: *ManagedFileOwner, operator_secret: []const u8, destination: []const u8, primary_path: []const u8, primary: checkpoint_wire.CohortFile, receipt: ?checkpoint_wire.CohortPrimaryEvidence, cut: checkpoint_wire.CohortCut, keys: policy.SnapshotKeyring, wrapping: ReplicaCheckpointWrappingIds) !void {
        var file_keys = self.selected.keyring;
        file_keys.wrapping_key_id = wrapping.file;
        var field_keys = self.fields;
        field_keys.wrapping_key_id = wrapping.field;
        try self.stageCheckpointWithKeys(operator_secret, destination, primary_path, primary, receipt, cut, keys, .{
            .file = file_keys.provider(),
            .field = field_keys.provider(),
            .file_key_id = wrapping.file,
            .field_key_id = wrapping.field,
        });
    }

    fn stageCheckpointWithKeys(self: *ManagedFileOwner, operator_secret: []const u8, destination: []const u8, primary_path: []const u8, primary: checkpoint_wire.CohortFile, receipt: ?checkpoint_wire.CohortPrimaryEvidence, cut: checkpoint_wire.CohortCut, keys: policy.SnapshotKeyring, wrapping: ?local.storage_lite_protected_documents.ReplicaCheckpointKeys) !void {
        const expected = if (receipt) |item| item.position else null;
        var keyring = try self.checkpointKeyring(expected, cut, keys);
        const authority: checkpoint_wire.Authority = .{ .scope = keys.scope, .provider = keyring.provider() };
        var identity: [224]u8 = undefined;
        const file = try std.Io.Dir.cwd().openFile(keyring.io, primary_path, .{ .follow_symlinks = false, .allow_directory = false });
        defer file.close(keyring.io);
        try primary.requireFile(keyring.io, file);
        var buffer: [32 * 1024]u8 = undefined;
        var reader = file.reader(keyring.io, &buffer);
        const protected = local.storage_lite_protected_documents;
        const proof: ?protected.ColumnTable.AppliedReceipt = if (receipt) |item| .{
            .position = item.position,
            .proof = if (item.conditional_outcome) |outcome| .{
                .digest = item.command_digest,
                .outcome = switch (outcome) {
                    inline else => |variant| @field(protected.ColumnTable.CommittedOutcome, @tagName(variant)),
                },
            } else null,
        } else null;
        const transfer_id = try authority.cohortPrimaryIdentity(cut, &identity);
        switch (self.selected.owner) {
            inline else => |owner| {
                if (wrapping) |pins| {
                    try owner.stageReplicaCheckpointWithKeys(operator_secret, proof, authority.provider, transfer_id, &reader.interface, storage.snapshot_payload_store.max_payload_bytes, destination, pins);
                } else {
                    try owner.stageReplicaCheckpoint(operator_secret, proof, authority.provider, transfer_id, &reader.interface, storage.snapshot_payload_store.max_payload_bytes, destination);
                }
            },
        }
    }

    pub fn applyRows(self: *ManagedFileOwner, term: u64, index: u64, bytes: []const u8) !void {
        const command = try row_log.decode(bytes);
        try self.dispatchRows(command, .{ .apply = .{ .term = term, .index = index, .committed_at_ns = command.committed_at_ns } });
    }

    pub fn applyVersionedRows(self: *ManagedFileOwner, term: u64, index: u64, bytes: []const u8, durable_applied: u64) !row_log.Projection {
        const command = try row_log.decode(bytes);
        const position: local.storage_lite_protected_documents.CommittedPosition = .{
            .term = term,
            .index = index,
            .committed_at_ns = command.committed_at_ns,
        };
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(bytes, &digest, .{});
        if (!command.conditional) {
            try self.dispatchRows(command, .{ .apply_versioned = position });
            return .{ .digest = digest };
        }
        const mutations = try self.conditionalRows(command);
        defer self.fields.alloc.free(mutations);
        const outcome = if (command.operation) |operation|
            try self.selected.owner.relational.applyTrackedConditional(position, digest, mutations, durable_applied, operation)
        else
            try self.selected.owner.relational.applyCommittedConditional(position, digest, mutations, durable_applied);
        return .{ .digest = digest, .outcome = outcome };
    }

    fn conditionalRows(self: *ManagedFileOwner, command: row_log.Command) ![]local.storage_lite_protected_documents.ColumnTable.ConditionalMutation {
        if (!command.conditional or self.selected.owner != .relational) return error.InvalidManagedRowCommand;
        try command.requireOwner(self.plan.cohort_digest orelse return error.InvalidManagedApplyIdentity, self.row_kind);
        const a = self.fields.alloc;
        const mutations = try a.alloc(local.storage_lite_protected_documents.ColumnTable.ConditionalMutation, command.count);
        errdefer a.free(mutations);
        var rows = command.iterator();
        for (mutations) |*mutation| {
            const row = (try rows.next()).?;
            mutation.* = .{
                .key = row.key,
                .public_json = row.json,
                .private_value = row.private,
                .condition = switch (row.condition.?) {
                    .absent => .absent,
                    .version => |version| .{ .version = version },
                    .preserve_private => |version| .{ .preserve_private = version },
                    .replace_private_columns => |version| .{ .replace_private_columns = version },
                    .no_match_update, .no_match_delete => .missing,
                },
            };
        }
        return mutations;
    }

    fn dispatchRows(self: *ManagedFileOwner, command: row_log.Command, op: RowOperation) !void {
        // The legacy apply entry point cannot return a terminal outcome.
        if (command.conditional) return error.TableTopologyProtocolUpgradeRequired;
        const protected = local.storage_lite_protected_documents;
        var rows = command.iterator();
        const a = self.fields.alloc;
        const expected = self.plan.cohort_digest orelse return error.InvalidManagedApplyIdentity;
        switch (self.selected.owner) {
            .document => |owner| {
                try command.requireOwner(expected, .document);
                const mutations = try a.alloc(protected.Table.Mutation, command.count);
                defer a.free(mutations);
                for (mutations) |*mutation| {
                    const row = (try rows.next()).?;
                    mutation.* = .{ .key = row.key, .document = row.json };
                }
                switch (op) {
                    .authorize => |token| try owner.authorizeCommitted(token, mutations),
                    .apply => |position| try owner.applyCommitted(position, mutations),
                    .apply_versioned => return error.InvalidManagedApplyIdentity,
                }
            },
            .relational => |owner| {
                try command.requireOwner(expected, self.row_kind);
                const mutations = try a.alloc(protected.ColumnTable.Mutation, command.count);
                defer a.free(mutations);
                for (mutations) |*mutation| {
                    const row = (try rows.next()).?;
                    mutation.* = .{ .key = row.key, .row = if (row.json) |json| .{ .public_json = json, .private_value = row.private } else null };
                }
                switch (op) {
                    .authorize => |token| try owner.authorizeCommitted(token, mutations),
                    .apply => |position| try owner.applyCommitted(position, mutations),
                    .apply_versioned => |position| try owner.applyCommittedVersioned(position, mutations),
                }
            },
        }
    }

    pub fn acknowledgment(self: *ManagedFileOwner, node: Node, ticket: managed_file.Ticket, operator_secret: []const u8, generation: u64) !managed_file.Acknowledgment {
        if (!std.meta.eql(ticket.entry.plan, self.plan) or ticket.reporter != self.reporter) return error.StoreRootEnrollmentChanged;
        // A predecessor checkpoint imported for learner replay cannot
        // attest to installation of the converted successor generation.
        const directory = std.fs.path.dirname(self.selected.path) orelse return error.InvalidReplicaState;
        if (std.fs.path.dirname(directory)) |parent| {
            if (std.mem.eql(u8, std.fs.path.basename(parent), incoming_parent)) return error.PlacementNotReady;
        }
        return node.signManagedFile(self.fields.alloc, self.fields.io, ticket, operator_secret, self.selected.owner, generation);
    }

    pub fn deinit(self: *ManagedFileOwner) void {
        const a = self.fields.alloc;
        self.selected.deinit();
        self.bounds.deinit(a);
        a.free(self.fields.path);
        if (self.fields.wrapping_key_id) |id| a.free(id);
        a.destroy(self);
    }
};

/// The combined runtime owns the native file directly. The split runtime
/// borrows an opaque handle until the same Raft mount shuts down.
pub const ManagedFileOwnerRef = struct {
    /// The leased writer is opened at the current primary path. The root
    /// selection protocol reserves zero for that path and uses nonzero
    /// selections only for explicitly published successors.
    pub const root_selection: u64 = 0;
    pub const report_source = managed_file.report_source;

    native: if (linked) *anyopaque else *ManagedFileOwner,

    pub fn open(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8) !ManagedFileOwnerRef {
        return openAt(a, io, node, ticket, secret, fields, grant_secret, null, null);
    }

    fn openAt(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, checkpoint_path: ?[]const u8, incoming: ?*const IncomingAuthorization) !ManagedFileOwnerRef {
        if (!linked) return .{ .native = try ManagedFileOwner.open(a, io, node, ticket, secret, fields, .{
            .grant_secret = grant_secret,
            .create_if_missing = checkpoint_path == null,
            .checkpoint_path = checkpoint_path,
            .incoming = incoming,
        }) };
        const abi = @import("kernel_owner_abi");
        const bytes = if (incoming) |approval| try approval.encodeReopen(a, ticket) else try std.json.Stringify.valueAlloc(a, ticket, .{});
        defer a.free(bytes);
        var handle: ?*anyopaque = null;
        const request: abi.ManagedFilePrepareRequest = .{
            .context = node.storage_context,
            .node_id = node.node_id,
            .store_id = node.store_id,
            .replica_root = .fromSlice(node.replica_root_dir),
            .primary_keyring_registry = .fromSlice(node.registry.directory orelse return error.ManagedPrimaryKeyPolicyUnavailable),
            .field_keyring = .fromSlice(fields),
            .operator_secret = .fromSlice(secret),
            .ticket = .fromSlice(bytes),
        };
        const status = if (checkpoint_path) |path|
            abi.antfly_managed_file_open_checkpoint(&request, .fromSlice(path), if (grant_secret) |grant| .fromSlice(grant) else .{}, &handle)
        else if (grant_secret) |grant|
            abi.antfly_managed_file_open_with_grant(&request, .fromSlice(grant), &handle)
        else
            abi.antfly_managed_file_open(&request, &handle);
        try @import("kernel_error_identity").statusToError(status);
        return .{ .native = handle orelse return error.BackendRuntimeUnavailable };
    }

    pub fn advanceGrantRevision(self: ManagedFileOwnerRef, revision: u64) !void {
        if (!linked) return self.native.advanceGrantRevision(revision);
        return @import("kernel_error_identity").statusToError(@import("kernel_owner_abi").antfly_managed_file_advance_grant(self.native, revision));
    }

    pub fn readRow(self: ManagedFileOwnerRef, a: std.mem.Allocator, token: []const u8, key: []const u8, decrypt: bool, versioned: bool) !?ManagedReadRow {
        return self.readRowControlled(a, token, key, decrypt, versioned, &.{});
    }

    pub fn readRowControlled(self: ManagedFileOwnerRef, a: std.mem.Allocator, token: []const u8, key: []const u8, decrypt: bool, versioned: bool, controls: *const RequestContext) !?ManagedReadRow {
        const context = try controls.platformDeadline();
        var result = if (linked)
            try self.readLinkedRow(a, token, key, decrypt, versioned, &context)
        else
            try self.native.readRow(a, token, key, decrypt, versioned, &context);
        errdefer if (result) |*row| row.deinit(a);
        // A miss and the final copy out of a linked owner are observable too.
        try context.ensureActive();
        return result;
    }

    fn readLinkedRow(self: ManagedFileOwnerRef, a: std.mem.Allocator, token: []const u8, key: []const u8, decrypt: bool, versioned: bool, context: *const RequestContext) !?ManagedReadRow {
        const abi = @import("kernel_owner_abi");
        const Cancellation = struct {
            fn probe(ptr: ?*anyopaque) callconv(.c) u8 {
                const value: *const RequestContext = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(value.cancellation.isCancelled());
            }

            fn checkpoint(ptr: ?*anyopaque) callconv(.c) abi.Status {
                const value: *const RequestContext = @ptrCast(@alignCast(ptr.?));
                value.cancellation.check() catch |err| return @import("kernel_error_identity").statusFromError(err);
                return .ok;
            }
        };
        const active = context.cancellation.ptr != null;
        var row: abi.ManagedFileReadResult = .{};
        defer abi.antfly_managed_file_read_result_destroy(&row);
        const request: abi.ManagedFileReadRequest = .{
            .decrypt = @intFromBool(decrypt),
            .token = .fromSlice(token),
            .key = .fromSlice(key),
            .has_execution_deadline = @intFromBool(context.deadline_ns != null),
            .execution_deadline_ns = context.deadline_ns orelse 0,
            .cancellation_ctx = if (active) @ptrCast(@constCast(context)) else null,
            .cancellation_fn = if (active) Cancellation.probe else null,
            .checkpoint_fn = if (active and context.cancellation.check_fn != null) Cancellation.checkpoint else null,
        };
        var version: abi.ManagedFileReadVersion = .{};
        const status = if (versioned)
            abi.antfly_managed_file_read_versioned(self.native, &request, &row, &version)
        else
            abi.antfly_managed_file_read(self.native, &request, &row);
        try @import("kernel_error_identity").statusToError(status);
        if (row.found == 0) return null;
        var result: ManagedReadRow = .{
            .json = .{ .bytes = try a.dupe(u8, row.json.slice()) },
            .version = if (version.present != 0) version.value else null,
        };
        errdefer result.deinit(a);
        if (row.has_private_value != 0) result.private_value = .{ .bytes = try a.dupe(u8, row.private_value.slice()) };
        return result;
    }

    pub const RangeOptions = ManagedColumnTable.RangeOptions;

    pub fn openRange(self: ManagedFileOwnerRef, a: std.mem.Allocator, token: []const u8, options: RangeOptions) !RangeCursor {
        if (!linked) return .{ .native = try self.native.openRange(token, options) };
        const abi = @import("kernel_owner_abi");
        if (options.private_columns.len > local.storage_lite_protected_documents.definition.max_protected_fields or
            options.conditions.len > 256 or !RangeOptions.validPublicKeys(options.public_primary_keys)) return error.InvalidArgument;
        if (options.lower) |bound| if (bound.key.len == 0) return error.InvalidArgument;
        if (options.upper) |bound| if (bound.key.len == 0) return error.InvalidArgument;
        const names = try a.alloc(abi.BorrowedBytes, options.private_columns.len);
        defer a.free(names);
        for (options.private_columns, names) |name, *out| out.* = .fromSlice(name);
        const projected = options.public_columns orelse &.{};
        if (projected.len > RangeOptions.max_public_columns) return error.InvalidArgument;
        var public_names: [RangeOptions.max_public_columns]abi.BorrowedBytes = undefined;
        for (projected, 0..) |name, i| public_names[i] = .fromSlice(name);
        const public_keys = try a.alloc(abi.BorrowedBytes, options.public_primary_keys.len);
        defer a.free(public_keys);
        for (options.public_primary_keys, public_keys) |key, *out| out.* = .fromSlice(key);
        const conditions = try a.alloc(abi.ManagedFileRangeCondition, options.conditions.len);
        defer a.free(conditions);
        for (options.conditions, conditions) |condition, *out| {
            out.* = .{
                .column = .fromSlice(condition.column),
                .collation = .fromSlice(condition.collation orelse ""),
                .comparison = @backingInt(condition.op),
                .value = switch (condition.value) {
                    .null => .null,
                    .string => .text,
                    .integer => .integer,
                    .boolean => .boolean,
                    else => return error.InvalidArgument,
                },
                .text = .fromSlice(if (condition.value == .string) condition.value.string else ""),
                .integer = switch (condition.value) {
                    .integer => |number| number,
                    .boolean => |flag| @intFromBool(flag),
                    else => 0,
                },
            };
        }
        var cursor: ?*anyopaque = null;
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_open_range(self.native, &.{
            .token = .fromSlice(token),
            .lower = .fromSlice(if (options.lower) |bound| bound.key else ""),
            .upper = .fromSlice(if (options.upper) |bound| bound.key else ""),
            .lower_inclusive = @intFromBool(if (options.lower) |bound| bound.inclusive else true),
            .upper_inclusive = @intFromBool(if (options.upper) |bound| bound.inclusive else true),
            .private_columns = if (names.len != 0) names.ptr else null,
            .private_count = @intCast(names.len),
            .project_public = @intFromBool(options.public_columns != null),
            .public_columns = if (projected.len != 0) &public_names else null,
            .public_count = @intCast(projected.len),
            .conditions = if (conditions.len != 0) conditions.ptr else null,
            .condition_count = @intCast(conditions.len),
            .public_primary_keys = if (public_keys.len != 0) public_keys.ptr else null,
            .public_primary_key_count = @intCast(public_keys.len),
            .candidate_column = .fromSlice(if (options.public_candidates) |order| order.column else ""),
            .candidate_count = if (options.public_candidates) |order| order.count else 0,
            .candidate_descending = if (options.public_candidates) |order| @intFromBool(order.descending) else 0,
        }, &cursor));
        return .{ .native = cursor orelse return error.BackendRuntimeUnavailable };
    }

    pub const RangeCursor = struct {
        native: if (linked) *anyopaque else *ManagedColumnTable.RangeCursor,

        pub const Page = ManagedColumnTable.RangeCursor.Page;
        pub const Budget = ManagedColumnTable.RangeCursor.Budget;
        const abi = @import("kernel_owner_abi");

        pub fn orderedApplyReceipt(self: RangeCursor) !?local.storage_db_types.OrderedApplyReceipt {
            if (!linked) return self.native.orderedApplyReceipt();
            var position: abi.ManagedFileRangePosition = .{};
            try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_range_position(self.native, &position));
            if (position.term == 0 and position.index == 0) return null;
            if (position.term == 0 or position.index == 0) return error.InvalidManagedApplyIdentity;
            return .{ .term = position.term, .index = position.index };
        }

        pub fn close(self: RangeCursor) void {
            if (linked) abi.antfly_managed_file_range_close(self.native) else self.native.close();
        }

        pub fn next(self: RangeCursor, a: std.mem.Allocator, token: []const u8, budget: Budget) !Page {
            if (!linked) return self.native.next(a, token, budget);
            try budget.validate();
            if (budget.native_cells) return error.InvalidArgument;
            var output: PageReceiver = .{ .alloc = a, .budget = budget };
            errdefer if (output.page) |*page| page.deinit(a);
            try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_range_next(self.native, &.{
                .token = .fromSlice(token),
                .rows = @intCast(budget.rows),
                .records = @intCast(budget.records),
                .output_bytes = @intCast(budget.output_bytes),
                .target_bytes = @intCast(budget.target_bytes),
                .time_ns = budget.time_ns,
            }, &output, PageReceiver.consume));
            return output.page orelse error.BackendRuntimeUnavailable;
        }

        const PageReceiver = struct {
            alloc: std.mem.Allocator,
            budget: Budget,
            page: ?Page = null,

            fn consume(raw: ?*anyopaque, records: ?[*]const abi.ManagedFileRangeRow, count: u32, more: u8, native: *const abi.ManagedFileRangeWork) callconv(.c) abi.Status {
                const self: *PageReceiver = @ptrCast(@alignCast(raw orelse return .invalid_argument));
                const work: ManagedColumnTable.RangeCursor.Work = .{
                    .records_examined = native.records_examined,
                    .primary_lookups = native.primary_lookups,
                    .public_scores = native.public_scores,
                    .projected_bytes = native.projected_bytes,
                };
                if (self.page != null or more > 1 or count > self.budget.rows or (count != 0 and records == null) or
                    !work.valid(self.budget.records, self.budget.output_bytes, count)) return .invalid_argument;
                const input = if (records) |rows| rows[0..count] else &.{};
                self.page = self.copy(input, more != 0) catch |err| return @import("kernel_error_identity").statusFromError(err);
                self.page.?.work = work;
                return .ok;
            }

            fn copy(self: *PageReceiver, input: []const abi.ManagedFileRangeRow, more: bool) !Page {
                const a = self.alloc;
                const rows = try a.alloc(ManagedColumnTable.RangeCursor.Entry, input.len);
                errdefer a.free(rows);
                var copied: usize = 0;
                errdefer for (rows[0..copied]) |*row| row.deinit(a);
                for (input, rows) |source, *row| {
                    if (source.key.ptr == null or source.key.len == 0 or source.key.len > 1024 or
                        source.version == 0 or source.public_json.ptr == null or source.public_json.len == 0 or source.has_private_value > 1 or
                        (source.private_value.len != 0 and (source.has_private_value == 0 or source.private_value.ptr == null)))
                        return error.InvalidArgument;
                    const key = try a.dupe(u8, source.key.slice());
                    errdefer a.free(key);
                    var value: ManagedColumnTable.Row = .{ .public_json = try a.dupe(u8, source.public_json.slice()), .private_value = null };
                    errdefer value.deinit(a);
                    if (source.has_private_value == 1) value.private_value = .{ .bytes = try a.dupe(u8, source.private_value.slice()) };
                    row.* = .{ .key = key, .version = source.version, .row = value };
                    copied += 1;
                }
                return .{ .rows = rows, .more = more };
            }
        };
    };

    pub fn authorizeRows(self: ManagedFileOwnerRef, token: []const u8, bytes: []const u8) !void {
        if (!linked) return self.native.authorizeRows(token, bytes);
        const abi = @import("kernel_owner_abi");
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_authorize_rows(self.native, &.{
            .command = .fromSlice(bytes),
            .token = .fromSlice(token),
        }));
    }

    pub fn readOperation(self: ManagedFileOwnerRef, token: []const u8, operation: row_log.Operation, applied_index: u64) !local.storage_managed_operation.Observation {
        if (!linked) return self.native.readOperation(token, operation, applied_index);
        const abi = @import("kernel_owner_abi");
        var request: abi.ManagedFileOperationReadRequest = .{
            .token = .fromSlice(token),
            .applied_index = applied_index,
            .operation = undefined,
        };
        operation.encode(&request.operation);
        var result: abi.ManagedFileOperationReadResult = undefined;
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_read_operation(self.native, &request, &result));
        return local.storage_managed_operation.Observation.decode(&result.bytes);
    }

    pub fn applyRows(self: ManagedFileOwnerRef, term: u64, index: u64, bytes: []const u8) !void {
        if (!linked) return self.native.applyRows(term, index, bytes);
        const abi = @import("kernel_owner_abi");
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_apply_rows(self.native, &.{
            .term = term,
            .index = index,
            .command = .fromSlice(bytes),
        }));
    }

    pub fn applyVersionedRows(self: ManagedFileOwnerRef, term: u64, index: u64, bytes: []const u8, durable_applied: u64) !row_log.Projection {
        if (!linked) return self.native.applyVersionedRows(term, index, bytes, durable_applied);
        const abi = @import("kernel_owner_abi");
        var result: abi.ManagedFileApplyResult = .{};
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_apply_versioned_rows(self.native, &.{
            .term = term,
            .index = index,
            .command = .fromSlice(bytes),
        }, durable_applied, &result));
        if ((result.outcome != 0) != row_log.hasConditions(bytes)) return error.InvalidManagedApplyIdentity;
        return .{
            .digest = result.digest,
            .outcome = if (result.outcome == 0) null else std.enums.fromInt(row_log.Outcome, result.outcome) orelse return error.InvalidManagedApplyIdentity,
        };
    }

    pub fn appliedReceipt(self: ManagedFileOwnerRef) !?AppliedReceipt {
        if (!linked) return self.native.appliedReceipt();
        const abi = @import("kernel_owner_abi");
        var result: abi.ManagedFileAppliedReceipt = .{};
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_applied_receipt(self.native, &result));
        return decodeCheckpointReceipt(result);
    }

    fn decodeCheckpointReceipt(result: @import("kernel_owner_abi").ManagedFileAppliedReceipt) !?AppliedReceipt {
        if (result.index == 0 and result.term == 0) return null;
        if (result.index == 0 or result.term == 0) return error.InvalidManagedApplyIdentity;
        return .{
            .term = result.term,
            .index = result.index,
            .proof = if (result.proof.outcome == 0) null else .{
                .digest = result.proof.digest,
                .outcome = std.enums.fromInt(row_log.Outcome, result.proof.outcome) orelse return error.InvalidManagedApplyIdentity,
            },
        };
    }

    pub fn verifyCheckpoint(self: ManagedFileOwnerRef, operator_secret: []const u8, path: []const u8, wrapping: ReplicaCheckpointWrapping) !?AppliedReceipt {
        if (!linked) return self.native.verifyCheckpoint(operator_secret, path, wrapping);
        const abi = @import("kernel_owner_abi");
        var result: abi.ManagedFileAppliedReceipt = .{};
        const request: abi.ManagedFileVerifyCheckpointRequest = .{
            .path = .fromSlice(path),
            .operator_secret = .fromSlice(operator_secret),
        };
        const status = switch (wrapping) {
            .none => abi.antfly_managed_file_verify_checkpoint(self.native, &request, &result),
            .require_ids => |ids| abi.antfly_managed_file_verify_rotation(self.native, &.{
                .checkpoint = request,
                .file_key_id = .fromSlice(ids.file),
                .field_key_id = .fromSlice(ids.field),
            }, &result),
            .require_digest => |digest| abi.antfly_managed_file_verify_inherited_checkpoint(self.native, &request, &digest, &result),
        };
        try kernel_errors.statusToError(status);
        return decodeCheckpointReceipt(result);
    }

    fn requireWrappingDigest(self: ManagedFileOwnerRef, operator_secret: []const u8, digest: [32]u8) !void {
        if (!linked) return self.native.requireWrappingDigest(operator_secret, digest);
        try kernel_errors.statusToError(kernel_abi.antfly_managed_file_require_wrapping_digest(self.native, &.{
            .operator_secret = .fromSlice(operator_secret),
            .digest = digest,
        }));
    }

    pub fn copyArchive(self: ManagedFileOwnerRef, operator_secret: []const u8, destination: []const u8, expected: ?OrderedApplyReceipt) !void {
        if (expected) |position| {
            if (position.term == 0 or position.index == 0) return error.InvalidManagedApplyIdentity;
        }
        if (!linked) return self.native.copyArchive(operator_secret, destination, expected);
        const abi = @import("kernel_owner_abi");
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_copy_archive(self.native, &.{
            .destination = .fromSlice(destination),
            .operator_secret = .fromSlice(operator_secret),
            .term = if (expected) |position| position.term else 0,
            .index = if (expected) |position| position.index else 0,
        }));
    }

    pub fn exportCheckpoint(self: ManagedFileOwnerRef, operator_secret: []const u8, destination: []const u8, expected: ?OrderedApplyReceipt, cut: checkpoint_wire.CohortCut, keys: policy.SnapshotKeyring) !void {
        if (!linked) return self.native.exportCheckpoint(operator_secret, destination, expected, cut, keys);
        const abi = @import("kernel_owner_abi");
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_export_checkpoint(self.native, &.{
            .archive = .{
                .destination = .fromSlice(destination),
                .operator_secret = .fromSlice(operator_secret),
                .term = if (expected) |position| position.term else 0,
                .index = if (expected) |position| position.index else 0,
            },
            .group_id = cut.group,
            .cut_term = cut.term,
            .cut_index = cut.index,
            .donor = cut.donor,
            .cohort = cut.cohort,
            .snapshot_scope = keys.scope,
            .snapshot_keyring = .fromSlice(keys.keyring_path),
        }));
    }

    pub fn stageCheckpoint(self: ManagedFileOwnerRef, operator_secret: []const u8, destination: []const u8, primary_path: []const u8, manifest: checkpoint_wire.CohortManifest, keys: policy.SnapshotKeyring) !void {
        try self.stageCheckpointWithPolicy(operator_secret, destination, primary_path, manifest, keys, null);
    }

    fn stageCheckpointWithPolicy(self: ManagedFileOwnerRef, operator_secret: []const u8, destination: []const u8, primary_path: []const u8, manifest: checkpoint_wire.CohortManifest, keys: policy.SnapshotKeyring, inherited_digest: ?[32]u8) !void {
        const receipt = manifest.primary_receipt;
        if (!linked) return self.native.stageCheckpoint(operator_secret, destination, primary_path, manifest.primary, receipt, manifest.cut, keys, inherited_digest);
        const abi = @import("kernel_owner_abi");
        const request: abi.ManagedFileStageCheckpointRequest = .{
            .checkpoint = .{
                .archive = .{
                    .destination = .fromSlice(destination),
                    .operator_secret = .fromSlice(operator_secret),
                    .term = if (receipt) |item| item.position.term else 0,
                    .index = if (receipt) |item| item.position.index else 0,
                },
                .group_id = manifest.cut.group,
                .cut_term = manifest.cut.term,
                .cut_index = manifest.cut.index,
                .donor = manifest.cut.donor,
                .cohort = manifest.cut.cohort,
                .snapshot_scope = keys.scope,
                .snapshot_keyring = .fromSlice(keys.keyring_path),
            },
            .primary_path = .fromSlice(primary_path),
            .primary_bytes = manifest.primary.bytes,
            .primary_sha256 = manifest.primary.sha256,
            .receipt_proof = if (receipt) |item| .{
                .digest = item.command_digest,
                .outcome = if (item.conditional_outcome) |outcome| @backingInt(outcome) else 0,
            } else .{},
        };
        const status = if (inherited_digest) |digest|
            abi.antfly_managed_file_stage_inherited_checkpoint(self.native, &request, &digest)
        else
            abi.antfly_managed_file_stage_checkpoint(self.native, &request);
        try kernel_errors.statusToError(status);
    }

    pub fn stageRotation(self: ManagedFileOwnerRef, operator_secret: []const u8, ticket_bytes: []const u8, input: Node.RotationStage) !void {
        if (!linked) return self.native.stageAuthorizedRotation(operator_secret, ticket_bytes, input);
        const request = input.kernelRequest(operator_secret, ticket_bytes);
        const status = @import("kernel_owner_abi").antfly_managed_file_stage_rotation(self.native, &request);
        try @import("kernel_error_identity").statusToError(status);
    }

    pub fn selectedAcknowledgment(self: ManagedFileOwnerRef, a: std.mem.Allocator, node: Node, ticket: managed_file.Ticket, secret: []const u8) !managed_file.Acknowledgment {
        if (!linked) return self.native.acknowledgment(node, ticket, secret, root_selection);
        const abi = @import("kernel_owner_abi");
        const bytes = try std.json.Stringify.valueAlloc(a, ticket, .{});
        defer a.free(bytes);
        var output: abi.OwnedBytes = .{};
        try @import("kernel_error_identity").statusToError(abi.antfly_managed_file_acknowledge(self.native, &.{
            .selection_generation = root_selection,
            .ticket = .fromSlice(bytes),
            .operator_secret = .fromSlice(secret),
        }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
        const parsed = try std.json.parseFromSlice(managed_file.Acknowledgment, a, output.slice(), .{});
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn deinit(self: ManagedFileOwnerRef) void {
        if (linked) @import("kernel_owner_abi").antfly_managed_file_close(self.native) else self.native.deinit();
    }
};

/// Compatibility entry point for preparation without keeping the owner
/// mounted. A missing path cannot be recreated while acknowledging it.
pub fn prepareManagedFileWithKeyring(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, operator_secret: []const u8, field_keyring_path: []const u8, generation: ?u64) !?managed_file.Acknowledgment {
    if (generation) |value| _ = try local.storage_db_root_signing_identity.attestedRootGeneration(value);
    const mounted = try ManagedFileOwner.open(a, io, node, ticket, operator_secret, field_keyring_path, .{
        .create_if_missing = generation == null,
        .read_only_existing = true,
    });
    defer mounted.deinit();
    if (generation) |value| return try mounted.acknowledgment(node, ticket, operator_secret, value);
    return null;
}

/// Storage-only proposals can update the legacy key/value projection. Native
/// document, relational, and topology commands need separate durable owners.
pub fn requireProjectionEntry(entry: raft.Entry) !void {
    return requireProjectionCommand(raft_entries.project(entry));
}

fn requireProjectionCommand(entry: application.DecodedCommittedEntry) !void {
    if (entry.entry_type == .normal) {
        if (entry.data.len == 0) return;
        if (std.mem.startsWith(u8, entry.data, "del:") and entry.data.len > 4 and
            !Replica.reservedActivationKey(entry.data[4..])) return;
        if (std.mem.startsWith(u8, entry.data, "put:")) {
            if (std.mem.indexOfScalar(u8, entry.data[4..], '=')) |key_len| {
                const key = entry.data[4..][0..key_len];
                if (key.len != 0 and !Replica.reservedActivationKey(key)) return;
            }
        }
    }
    return error.ManagedPrimaryKeyPolicyUnavailable;
}

pub const Replica = struct {
    const CohortReplica = @import("../metadata/managed_replica_cohort.zig").Replica;
    const CohortRoster = struct { alloc: std.mem.Allocator, members: []CohortReplica, voters: []u64 };
    const RowScope = struct { cohort_digest: [32]u8, kind: row_log.Kind, bounds: ?ByteRange };
    const BootstrapAdmission = struct {
        placement: StoragePlacement,
        cohort: CohortRoster,
        scope: RowScope,

        fn deinit(self: BootstrapAdmission) void {
            const a = self.cohort.alloc;
            a.free(self.cohort.voters);
            a.free(self.cohort.members);
            if (self.scope.bounds) |bounds| {
                a.free(bounds.start);
                a.free(bounds.end);
            }
        }
    };
    const NativeWriter = struct {
        alloc: std.mem.Allocator,
        handle: *anyopaque,
        table: []u8,
        plan: native_readiness.Plan,
        voters: []u64,

        bounds: ByteRange,
        schema: local.api_local_tables.ParsedTableSchema,
        retirement: ?NativeRetirement = null,
        document_position: ?OrderedApplyReceipt = null,

        const frame = "AFNW1";
        const frame_bytes = frame.len + @sizeOf(native_readiness.Digest);
        const max_payload = 8 * 1024 * 1024;
        const digest_frame = "AFNR1";
        const fenced_frame = "AFNX1";
        const retirement_frame = "AFNT1";
        const retirement_key = "\x00managed/native-primary-retirement";
        const retirement_put_prefix = "put:" ++ retirement_key ++ "=";
        const retirement_value_bytes = 16 + @sizeOf(NativeRetirement.Intent);
        const max_projection_bytes = retirement_put_prefix.len + retirement_value_bytes;

        const Command = union(enum) {
            rows: []const u8,
            retirement: NativeRetirement.Intent,
        };

        fn decodeCommand(data: []const u8, plan: native_readiness.Digest) !Command {
            if (!std.mem.startsWith(u8, data, retirement_frame))
                return .{ .rows = try batchPayload(data, plan) };
            if (data.len != frame_bytes + @sizeOf(NativeRetirement.Intent) or
                !std.crypto.timing_safe.eql(native_readiness.Digest, data[retirement_frame.len..][0..@sizeOf(native_readiness.Digest)].*, plan))
                return error.InvalidNativePrimaryReadiness;
            const intent = data[frame_bytes..][0..@sizeOf(NativeRetirement.Intent)].*;
            if (std.mem.allEqual(u8, &intent, 0)) return error.InvalidNativePrimaryReadiness;
            return .{ .retirement = intent };
        }

        fn payload(self: *const NativeWriter, data: []const u8) ![]const u8 {
            return batchPayload(data, self.plan.digest);
        }

        fn batchPayload(data: []const u8, plan: native_readiness.Digest) ![]const u8 {
            if (data.len <= frame_bytes or data.len - frame_bytes > max_payload or
                !std.mem.startsWith(u8, data, frame) or
                !std.crypto.timing_safe.eql(native_readiness.Digest, data[frame.len..][0..@sizeOf(native_readiness.Digest)].*, plan))
                return error.InvalidNativePrimaryReadiness;
            return data[frame_bytes..];
        }

        fn apply(self: *NativeWriter, body: []const u8, term: u64, index: u64) !void {
            var response: kernel_abi.OwnedBytes = .{};
            defer destroyBuffer(&response);
            try kernel_errors.statusToError(kernel_abi.antfly_storage_owner_replicated_batch_at_raft_entry_json(self.handle, &.{
                .table_name = .fromSlice(self.table),
                .request_json = .fromSlice(body),
                .raft_term = term,
                .raft_index = index,
            }, &response));
        }

        fn sync(self: *NativeWriter) !void {
            try kernel_errors.statusToError(kernel_abi.antfly_storage_owner_wait_for_sync(self.handle, &.{ .table_name = .fromSlice(self.table) }));
        }

        fn destroyBuffer(buffer: *kernel_abi.OwnedBytes) void {
            kernel_abi.antfly_storage_owner_buffer_destroy(buffer);
        }

        fn deinit(self: *NativeWriter) void {
            kernel_abi.antfly_storage_owner_close(self.handle);
            self.plan.deinit(self.alloc);
            self.alloc.free(self.table);
            self.alloc.free(self.voters);
            self.bounds.deinit(self.alloc);
            self.schema.deinit(self.alloc);
        }
    };

    /// The first retirement committed in the range wins. The intent binds
    /// the receipt to the metadata retirement that authorized the proposal.
    pub const NativeRetirement = struct {
        term: u64,
        index: u64,
        intent: Intent,

        pub const Intent = [32]u8;

        fn encodeProjection(self: NativeRetirement, out: *[NativeWriter.max_projection_bytes]u8) []u8 {
            const prefix = NativeWriter.retirement_put_prefix;
            @memcpy(out[0..prefix.len], prefix);
            const value = out[prefix.len..];
            std.mem.writeInt(u64, value[0..8], self.term, .big);
            std.mem.writeInt(u64, value[8..16], self.index, .big);
            value[16..].* = self.intent;
            return out;
        }
    };

    const activation_key = "\x00managed/conditional-decoder";
    const activation_put_prefix = "put:" ++ activation_key ++ "=";
    const operation_activation_key = "\x00managed/operation-receipts";
    const operation_activation_put_prefix = "put:" ++ operation_activation_key ++ "=";
    const no_match_activation_key = "\x00managed/zero-row-receipts";
    const no_match_activation_put_prefix = "put:" ++ no_match_activation_key ++ "=";
    pub const PeerIdentity = @import("../metadata/store_root_enrollment.zig").Identity;
    pub const MembershipApproval = membership.Approval;

    placement: StoragePlacement,
    wal: storage.WalReplicaState,
    projection: apply.RaftApplyStore,
    cohort: ?CohortRoster = null,
    membership_slot: ?*membership.Admission = null,
    row_scope: ?RowScope = null,
    row_owner: ?ManagedFileOwnerRef = null,
    native_writer: ?NativeWriter = null,
    admitted_native_digest: ?[32]u8 = null,
    admitted_row_digest: ?[32]u8 = null,
    admitted_activation_term: ?u64 = null,
    row_activation: ?ProjectedActivation = null,
    row_operation_activation: ?u64 = null,
    row_no_match_activation: ?u64 = null,
    cohort_base: ?checkpoint_wire.CohortManifest = null,
    decoder_history: ?decoder_lineage.Verified = null,
    recovered_owner: ?struct {
        lease: local.storage_db_generation_lifecycle.ReadLease,
        primary: ManagedFileOwnerRef,
        incoming_lock: ?struct { file: std.Io.File, io: std.Io } = null,
    } = null,

    fn reservedActivationKey(key: []const u8) bool {
        return std.mem.eql(u8, key, NativeWriter.retirement_key) or
            std.mem.eql(u8, key, activation_key) or
            std.mem.eql(u8, key, operation_activation_key) or
            std.mem.eql(u8, key, no_match_activation_key);
    }

    pub fn conditionalActivationIndex(self: *const Replica) ?u64 {
        const activation = self.row_activation orelse return null;
        return activation.index;
    }

    pub fn voterIds(self: *const Replica) ?[]const u64 {
        if (self.native_writer) |writer| return writer.voters;
        return if (self.cohort) |cohort| cohort.voters else null;
    }

    /// Install only on an exclusively held, verified owner before starting
    /// Raft or its transport. The old roster remains the checkpoint authority.
    pub fn attachMembership(self: *Replica, approval: MembershipApproval) !void {
        if (self.membership_slot != null or self.native_writer != null) return error.CheckpointActivationChanged;
        const cohort = self.cohort orelse return error.InvalidManagedApplyIdentity;
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        const slot = try membership.Admission.create(cohort.alloc, approval, self.placement, cohort.voters, scope.cohort_digest);
        errdefer slot.destroy();
        try self.mountMembership(slot);
    }

    /// Authenticate the same manifest that selected the replacement. Resolve
    /// the snapshot key outside the progress lock, before retiring any host.
    pub fn openReplacementSeal(a: std.mem.Allocator, io: std.Io, node: Node, plan: managed_file.Plan, sealed: replacement_proof.Seal, source: []const u8) !checkpoint_wire.CohortManifest {
        if (plan.group.group_id != sealed.cut.group or !std.meta.eql(plan.cohort_digest, @as(?[32]u8, sealed.cut.cohort)))
            return error.CheckpointActivationChanged;
        var transfer = try node.snapshot_registry.resolve(a, io, .{ .bytes = plan.primary_policy }, plan.group);
        defer transfer.deinit(a);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const manifest = try authority.openCohortManifest(a, sealed.cut, source);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(source, &digest, .{});
        if (!std.meta.eql(digest, sealed.manifest_sha256)) return error.CheckpointActivationChanged;
        return manifest;
    }

    /// The WAL may contain later election no-ops or an authorized membership
    /// prefix on resume. Neither can change a sealed primary or decoder.
    pub fn requireReplacementSeal(self: *Replica, a: std.mem.Allocator, manifest: checkpoint_wire.CohortManifest) !void {
        const cut = manifest.cut;
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        const owner = self.row_owner orelse return error.InvalidManagedApplyIdentity;
        if (self.placement.record.group_id != cut.group or !std.meta.eql(scope.cohort_digest, cut.cohort) or
            self.wal.durableCompletedAppliedIndex() < cut.index or !try self.wal.confirmsCommit(cut.index, cut.term))
            return error.MembershipEntryUnavailable;
        const receipt = try owner.appliedReceipt();
        try requireCohortPrimaryReceipt(manifest.primary_receipt, receipt);
        if (!std.meta.eql(manifest.primary_receipt, try self.verifyPrimaryProjection(a, cut.index, receipt)))
            return error.InvalidManagedApplyIdentity;
        try self.requireCheckpointDecoderStateFrom(&self.projection, a, manifest.decoder, manifest);
    }

    fn mountMembership(self: *Replica, slot: *membership.Admission) !void {
        try slot.requireStartup(&self.wal);
        self.wal.bindPlacement(slot.owner);
        self.membership_slot = slot;
    }

    /// Only the owner thread may read the live log. The network callback
    /// authenticates identity and immutable framing at enqueue.
    pub fn requireMembershipInbound(self: *const Replica, engine: *const raft.raft.Raft, msg: raft.Message) !void {
        const slot = self.membership_slot orelse return;
        try slot.requireMounted(&self.wal, self.placement);
        try slot.requireInbound(&self.wal, engine, msg);
    }

    pub fn validateMembershipStartup(ptr: *anyopaque, wal: *storage.WalReplicaState, voters: []const u64, peers: []const u64) !void {
        const self: *Replica = @ptrCast(@alignCast(ptr));
        const slot = self.membership_slot orelse return error.MembershipEntryUnavailable;
        const cohort = self.cohort orelse return error.InvalidManagedApplyIdentity;
        if (&self.wal != wal or self.native_writer != null or self.row_scope == null or self.row_owner == null or
            !std.mem.eql(u64, voters, cohort.voters) or !std.mem.eql(u64, peers, slot.peerIds()))
            return error.InvalidPrimaryKeyPolicyBinding;
        try slot.requireMounted(wal, self.placement);
        try slot.requireStartup(wal);
    }

    /// The ordinary storage-only bootstrap rejects local snapshot state. A
    /// recovered cohort can admit only the exact WAL anchor already verified
    /// against the selected pair while opening its owned generation.
    pub fn recoveredCheckpointReceipt(self: *Replica) !?storage.snapshot_payload_store.PayloadReceipt {
        const base = self.cohort_base orelse {
            if (self.recovered_owner != null) return error.InvalidManagedApplyIdentity;
            return null;
        };
        return try self.wal.publishedSnapshotReceipt(.{ .index = base.cut.index, .term = base.cut.term });
    }

    pub fn requireCohortMessage(self: *const Replica, group: u64, peer: PeerIdentity, msg: raft.Message) !void {
        const record = self.placement.record;
        if (group != record.group_id or msg.from != peer.node_id or msg.to != record.local_node_id or
            msg.from == msg.to or msg.snapshot != null or msg.responses.len != 0) return error.Forbidden;
        if (self.native_writer) |writer| {
            const member = for (writer.plan.members) |member| {
                if (member.node_id == peer.node_id) break member;
            } else return error.Forbidden;
            if (!std.mem.eql(u8, &peer.metadata_incarnation, &writer.plan.authority.metadata_incarnation) or
                peer.store_id != member.store_id or peer.root_incarnation != member.root_incarnation or
                !std.crypto.timing_safe.eql([32]u8, peer.public_key, member.public_key))
                return error.Forbidden;
        } else if (self.membership_slot != null and msg.from == self.membership_slot.?.incoming.node_id) {
            if (!std.meta.eql(peer, self.membership_slot.?.incoming)) return error.Forbidden;
        } else {
            const cohort = self.cohort orelse return error.ManagedPrimaryKeyPolicyUnavailable;
            const index = std.sort.binarySearch(u64, cohort.voters, msg.from, struct {
                fn compare(target: u64, voter: u64) std.math.Order {
                    return std.math.order(target, voter);
                }
            }.compare) orelse return error.Forbidden;
            if (!std.meta.eql(peer, cohort.members[index].identity)) return error.Forbidden;
        }
        switch (msg.msg_type) {
            .append_entries => if (self.membership_slot) |slot| {
                try slot.requireEnvelope(msg);
            } else for (msg.entries) |entry| try self.requireEntry(entry),
            .pre_vote, .pre_vote_response, .request_vote, .request_vote_response, .append_entries_response, .heartbeat, .heartbeat_response => if (msg.entries.len != 0) return error.Forbidden,
            else => return error.ManagedPrimaryKeyPolicyUnavailable,
        }
    }

    pub fn open(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64) !Replica {
        const placement = try StoragePlacement.fromCatalog(authority, catalog, group, node.node_id, node.store_id);
        return openPlacement(a, io, node, placement);
    }

    const NativePrimary = struct {
        const leaf = "native-primary";
        range: ByteRange,
        schema_json: []const u8,
        require_existing: bool = false,
    };

    /// Prepare a native primary together with the encrypted consensus and
    /// apply stores under one unpublished replica directory. The placement
    /// must remain pre-serving throughout this storage-only admission.
    pub fn openNativePlacement(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64) !Replica {
        const placement = try @import("../metadata/managed_primary_placement.zig").NativePlacement.fromCatalog(authority, catalog, group, node.node_id, node.store_id);
        return openBoundPlacement(a, io, node, placement.storage, null, .{
            .range = placement.range,
            .schema_json = placement.schema_json,
        });
    }

    /// A committed metadata cut can mount only an already prepared directory.
    /// Keep its exact roster and entry scope for the lifetime of the host.
    pub fn openAdmittedNativePlacement(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, cut: *native_birth.PreparationCut) !Replica {
        const group = cut.range.group_id;
        var plan = try cut.admittedPlan(a, authority, group);
        errdefer plan.deinit(a);
        const snapshot = cut.snapshot();
        const mapped = try placement_mod.NativePlacement.fromCatalog(authority, &snapshot, group, node.node_id, node.store_id);
        const native: NativePrimary = .{ .range = mapped.range, .schema_json = mapped.schema_json, .require_existing = true };
        var replica = try openBoundPlacement(a, io, node, mapped.storage, null, native);
        errdefer replica.deinit();
        if (replica.wal.store.compactedIndex() != 0 or replica.wal.durable_snapshot.index != 0)
            return error.InvalidReplicaState;

        const table = try a.dupe(u8, cut.table.name);
        errdefer a.free(table);
        const start = if (mapped.range.start.len == 0) "" else try a.dupe(u8, mapped.range.start);
        errdefer if (start.len != 0) a.free(start);
        const end = if (mapped.range.end.len == 0) "" else try a.dupe(u8, mapped.range.end);
        errdefer if (end.len != 0) a.free(end);
        var schema = try local.api_local_tables.parseValidatedTableSchema(a, mapped.schema_json);
        errdefer schema.deinit(a);
        const voters = try a.alloc(u64, plan.members.len);
        errdefer a.free(voters);
        for (voters, plan.members) |*voter, member| voter.* = member.node_id;
        const binding: policy.Binding = .{
            .metadata_incarnation = authority.metadata_incarnation,
            .replica_root_incarnation = mapped.storage.root_incarnation,
            .group_id = group,
            .role = .{ .table_primary = mapped.storage.namespace },
        };
        var keys = try node.registry.resolve(a, io, mapped.storage.policy_id, binding);
        defer keys.deinit(a);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, group, node.node_id);
        defer layout.deinit(a);
        const path = try std.fs.path.join(a, &.{ layout.root_dir, NativePrimary.leaf });
        defer a.free(path);
        var handle: ?*anyopaque = null;
        const request: kernel_abi.NativePrimaryOpenRequest = .{
            .primary = nativePrimaryRequest(node, mapped.storage, path, keys.keyring_path, native, false),
            .table_name = .fromSlice(table),
            .lsm_root_generation = mapped.storage.record.metadata_version,
        };
        const status = if (cut.restore_plan_digest) |restore_plan|
            kernel_abi.antfly_native_primary_resume(&.{ .writer = request, .restore_plan_digest = restore_plan }, &handle)
        else
            kernel_abi.antfly_native_primary_open(&request, &handle);
        try kernel_errors.statusToError(status);
        const owner = handle orelse return error.StorageKernelFailure;
        errdefer kernel_abi.antfly_storage_owner_close(owner);
        if (replica.wal.store.conf_state.voters.len == 0 and
            (try replica.wal.store.storage().lastIndex() != 0 or replica.wal.store.hard_state.current_term != 0 or
                try replica.projection.latestBatch(group) != null)) return error.InvalidReplicaState;
        try replica.wal.seedConfStateIfEmpty(voters);
        const conf = replica.wal.store.conf_state;
        if (!std.mem.eql(u64, conf.voters, voters) or conf.learners.len != 0 or conf.learners_next.len != 0 or
            conf.voters_outgoing.len != 0 or conf.auto_leave) return error.InvalidNativePrimaryReadiness;
        const retirement = try replica.recoverNativeRetirement(a, group, plan.digest);
        const document_position = if (retirement == null) try replica.recoverNativeDocumentPosition(a, group, plan.digest) else null;
        replica.native_writer = .{
            .alloc = a,
            .handle = owner,
            .table = table,
            .plan = plan,
            .voters = voters,
            .bounds = .{ .start = start, .end = end },
            .schema = schema,
            .retirement = retirement,
            .document_position = document_position,
        };
        return replica;
    }

    fn recoverNativeRetirement(self: *Replica, a: std.mem.Allocator, group: u64, plan: native_readiness.Digest) !?NativeRetirement {
        const projected = try self.projection.latestBatch(group);
        const index = if (projected) |batch| batch.commit_index else 0;
        const storage_iface = self.wal.store.storage();
        if (index < self.wal.durableCompletedAppliedIndex() or index > try storage_iface.lastIndex())
            return error.InvalidManagedApplyIdentity;
        if (projected) |batch| {
            if (batch.last_entry_index != index or batch.last_entry_term != try storage_iface.term(index))
                return error.InvalidManagedApplyIdentity;
        }

        const key = NativeWriter.retirement_key;
        var page = try self.projection.groupStatePageInRange(a, group, .{
            .start = key,
            .end = key ++ "\x00",
        }, null, 1, NativeWriter.max_projection_bytes + 128);
        defer page.deinit(a);
        if (page.entries.len == 0) return null;
        const record = page.entries[0];
        if (!std.mem.eql(u8, record.key, key) or record.value.len != NativeWriter.retirement_value_bytes)
            return error.InvalidManagedApplyIdentity;
        const receipt: NativeRetirement = .{
            .term = std.mem.readInt(u64, record.value[0..8], .big),
            .index = std.mem.readInt(u64, record.value[8..16], .big),
            .intent = record.value[16..][0..@sizeOf(NativeRetirement.Intent)].*,
        };
        if (receipt.index > index) return error.InvalidManagedApplyIdentity;
        try self.verifyNativeRetirementEntry(plan, receipt);
        var projected_entry: [NativeWriter.max_projection_bytes]u8 = undefined;
        try self.verifyNativeProjection(a, group, .{ .term = receipt.term, .index = receipt.index, .data = receipt.encodeProjection(&projected_entry) });
        return receipt;
    }

    fn verifyNativeRetirementEntry(self: *const Replica, plan: native_readiness.Digest, receipt: NativeRetirement) !void {
        const entries = self.wal.store.entries_state.items;
        if (receipt.term == 0 or receipt.index == 0 or receipt.index > entries.len)
            return error.InvalidManagedApplyIdentity;
        const raw = entries[@intCast(receipt.index - 1)];
        if (raw.term != receipt.term or raw.index != receipt.index or raw.entry_type != .normal)
            return error.InvalidManagedApplyIdentity;
        const command = try NativeWriter.decodeCommand(raw.data, plan);
        if (command != .retirement or !std.meta.eql(command.retirement, receipt.intent)) return error.InvalidManagedApplyIdentity;
    }

    /// Recover the last effective document position from the published apply
    /// prefix. Only the trailing no-ops need to be walked on an active owner.
    fn recoverNativeDocumentPosition(self: *Replica, a: std.mem.Allocator, group: u64, plan: native_readiness.Digest) !?OrderedApplyReceipt {
        const projected = (try self.projection.latestBatch(group)) orelse return null;
        const entries = self.wal.store.entries_state.items;
        if (projected.commit_index > entries.len) return error.InvalidManagedApplyIdentity;
        var index = projected.commit_index;
        while (index != 0) : (index -= 1) {
            const entry = entries[@intCast(index - 1)];
            if (entry.index != index or entry.term == 0 or entry.entry_type != .normal)
                return error.InvalidManagedApplyIdentity;
            if (entry.data.len == 0) continue;
            _ = try NativeWriter.batchPayload(entry.data, plan);
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(entry.data, &digest, .{});
            var marker = NativeWriter.digest_frame[0..NativeWriter.digest_frame.len].* ++ digest;
            try self.verifyNativeProjection(a, group, .{ .term = entry.term, .index = index, .data = &marker });
            return .{ .term = entry.term, .index = index };
        }
        return null;
    }

    /// Call while the owning Raft worker is serialized. A caller returning a
    /// retirement receipt must also observe the exact durable apply position.
    pub fn nativeRetirement(self: *const Replica) ?NativeRetirement {
        const writer = self.native_writer orelse return null;
        return writer.retirement;
    }

    pub fn verifyCommittedNativeRetirement(self: *Replica, a: std.mem.Allocator, receipt: NativeRetirement) !void {
        const current = self.nativeRetirement() orelse return error.ReadUnavailable;
        if (!std.meta.eql(current, receipt)) return error.CatalogGenerationChanged;
        if (self.wal.durableCompletedAppliedIndex() < receipt.index) return error.ReadUnavailable;
        const plan = self.nativePlanDigest() orelse return error.InvalidNativePrimaryReadiness;
        try self.verifyNativeRetirementEntry(plan, receipt);
        var projected_entry: [NativeWriter.max_projection_bytes]u8 = undefined;
        try self.verifyNativeProjection(a, self.placement.record.group_id, .{ .term = receipt.term, .index = receipt.index, .data = receipt.encodeProjection(&projected_entry) });
    }

    pub fn nativePlanDigest(self: *const Replica) ?native_readiness.Digest {
        return if (self.native_writer) |*writer| writer.plan.digest else null;
    }

    pub const NativeDocument = @import("../api/native_point_operations.zig").Row;

    pub fn requireNativeDocumentRange(self: *const Replica, route: native_birth.PointRoute, table: []const u8) !void {
        try self.requireNativeDocumentPlacement(route.authority, route.publication.table_id, route.group_id, route.range_id, route.plan, table);
    }

    pub fn requireNativeRestoreRange(self: *const Replica, route: native_birth.RestoreRoute) !void {
        try self.requireNativeDocumentPlacement(route.authority, route.request.table_id, route.range.group_id, route.range.range_id, route.range.plan, route.table);
        const bounds = self.native_writer.?.bounds;
        if (!std.mem.eql(u8, bounds.start, route.range.start_key) or !std.mem.eql(u8, bounds.end, route.range.end_key orelse ""))
            return error.CatalogGenerationChanged;
    }

    /// Call with a current Raft read barrier or under leader serialization
    /// after applying through the position used to prepare the next page.
    pub fn readNativeRestoreProgress(self: *const Replica, a: std.mem.Allocator, route: native_birth.RestoreRoute, scope: [32]u8) !?[]u8 {
        try self.requireNativeRestoreRange(route);
        const writer = &self.native_writer.?;
        var progress: kernel_abi.OwnedBytes = .{};
        defer NativeWriter.destroyBuffer(&progress);
        try kernel_errors.statusToError(kernel_abi.antfly_storage_owner_hidden_restore_json(writer.handle, &.{
            .operation = .read_native_progress,
            .table_name = .fromSlice(writer.table),
            .table_id = route.request.table_id,
            .scope = scope,
        }, &progress));
        if (progress.len == 0) return null;
        return try a.dupe(u8, progress.slice());
    }

    pub fn nativeRestoreSchemaDigest(self: *const Replica, a: std.mem.Allocator) ![32]u8 {
        const writer = if (self.native_writer) |*value| value else return error.StorageOwnerAdmissionPending;
        return native_birth.restoreSchemaDigest(a, writer.schema);
    }

    fn requireNativeDocumentPlacement(self: *const Replica, authority: Authority, table_id: u64, group_id: u64, range_id: u64, plan: native_readiness.Digest, table: []const u8) !void {
        const writer = if (self.native_writer) |*value| value else return error.StorageOwnerAdmissionPending;
        const placement = self.placement;
        if (!std.meta.eql(placement.authority, authority) or placement.namespace.table_id != table_id or
            placement.record.group_id != group_id or placement.namespace.range_id != range_id or
            !std.mem.eql(u8, writer.table, table) or !std.crypto.timing_safe.eql(native_readiness.Digest, writer.plan.digest, plan))
            return error.CatalogGenerationChanged;
        if (writer.schema.storage_mode != .document) return error.UnsupportedOperation;
    }

    pub fn requireNativeDocumentPoint(self: *const Replica, route: native_birth.PointRoute, table: []const u8, key: []const u8) !void {
        try self.requireNativeDocumentRange(route, table);
        const writer = &self.native_writer.?;
        if (!writer.bounds.contains(key) or !std.unicode.utf8ValidateSlice(key)) return error.InvalidCatalogMutation;
    }

    /// The Raft host calls under its progress lock after certifying the cut.
    pub fn nativeBackupDocumentPosition(self: *const Replica, applied_index: u64) !?OrderedApplyReceipt {
        const writer = if (self.native_writer) |*value| value else return error.StorageOwnerAdmissionPending;
        if (writer.retirement != null) return error.NativePrimaryRetired;
        if (writer.document_position) |position| {
            if (position.index > applied_index) return error.InvalidManagedApplyIdentity;
        }
        return writer.document_position;
    }

    pub const NativeBackupPin = struct {
        handle: *anyopaque,

        pub fn write(self: NativeBackupPin, args: *const kernel_abi.NativePrimaryBackupWriteRequest) !kernel_abi.NativePrimaryBackupArtifact {
            var artifact: kernel_abi.NativePrimaryBackupArtifact = .{};
            try kernel_errors.statusToError(kernel_abi.antfly_native_primary_backup_write_afe(self.handle, args, &artifact));
            return artifact;
        }

        pub fn writeWithCipher(self: NativeBackupPin, args: *const kernel_abi.NativePrimaryBackupWriteRequest, cipher: @import("antfly_local_sources").storage_encrypted_backup.Cipher) !kernel_abi.NativePrimaryBackupArtifact {
            var artifact: kernel_abi.NativePrimaryBackupArtifact = .{};
            try kernel_errors.statusToError(kernel_abi.antfly_native_primary_backup_write_afe_with_cipher(self.handle, args, @backingInt(cipher), &artifact));
            return artifact;
        }

        pub fn deinit(self: NativeBackupPin) void {
            kernel_abi.antfly_native_primary_backup_release(self.handle);
        }
    };

    /// Pin while the Raft host is serialized. Keep the mount borrowed until
    /// the pin is released, including throughout file publication.
    pub fn pinNativeArchive(self: *const Replica, table: []const u8, position: ?OrderedApplyReceipt) !NativeBackupPin {
        const writer = if (self.native_writer) |*value| value else return error.StorageOwnerAdmissionPending;
        var handle: ?*anyopaque = null;
        try kernel_errors.statusToError(kernel_abi.antfly_native_primary_backup_pin(writer.handle, &.{
            .table_name = .fromSlice(table),
            .document_term = if (position) |receipt| receipt.term else 0,
            .document_index = if (position) |receipt| receipt.index else 0,
        }, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub fn validateNativeDocumentBatch(self: *const Replica, a: std.mem.Allocator, route: native_birth.PointRoute, table: []const u8, request: local.storage_db_types.BatchRequest) !void {
        try self.requireNativeDocumentRange(route, table);
        try validateNativeDocumentKeys(&self.native_writer.?, a, request);
    }

    pub fn validateNativeRestoreBatch(self: *const Replica, a: std.mem.Allocator, route: native_birth.RestoreRoute, request: local.storage_db_types.BatchRequest) !void {
        try self.requireNativeRestoreRange(route);
        try validateNativeDocumentKeys(&self.native_writer.?, a, request);
    }

    fn validateNativeDocumentKeys(writer: *const NativeWriter, a: std.mem.Allocator, request: local.storage_db_types.BatchRequest) !void {
        for (request.writes) |write| {
            if (!writer.bounds.contains(write.key) or !std.unicode.utf8ValidateSlice(write.key)) return error.InvalidCatalogMutation;
            try validateNativeWriteKey(write.key);
            // Raw derived values have their own admission and publication
            // controls. Unconditional row writes cannot populate them.
            const value = std.json.parseFromSlice(std.json.Value, a, write.value, .{ .parse_numbers = false }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBatchRequest,
            };
            defer value.deinit();
            if (value.value != .object) return error.InvalidBatchRequest;
            for ([_][]const u8{ "_artifacts", "_chunks", "_embeddings", "_seed_conflict" }) |reserved| {
                if (value.value.object.contains(reserved)) return error.InvalidBatchRequest;
            }
        }
        for (request.deletes) |key| {
            if (!writer.bounds.contains(key) or !std.unicode.utf8ValidateSlice(key)) return error.InvalidCatalogMutation;
            try validateNativeWriteKey(key);
        }
        local.api_local_tables.validateWritesAgainstTableSchema(a, writer.schema, request.writes) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
    }

    fn validateNativeWriteKey(key: []const u8) !void {
        if (key.len == 0 or key.len > native_birth.PointRouteRequest.max_key_bytes or key[0] == 0)
            return error.InvalidBatchRequest;
    }

    pub fn verifyCommittedNativeBatch(self: *Replica, a: std.mem.Allocator, term: u64, index: u64, digest: [32]u8) !void {
        if (self.native_writer == null) return error.StorageOwnerAdmissionPending;
        var marker = NativeWriter.digest_frame[0..NativeWriter.digest_frame.len].* ++ digest;
        try self.verifyNativeProjection(a, self.placement.record.group_id, .{ .term = term, .index = index, .data = &marker });
    }

    pub fn lookupNativeDocument(self: *const Replica, a: std.mem.Allocator, key: []const u8) !?NativeDocument {
        const writer = if (self.native_writer) |*value| value else return error.StorageOwnerAdmissionPending;
        const request = try std.json.Stringify.valueAlloc(a, .{ .key = key }, .{});
        defer {
            std.crypto.secureZero(u8, request);
            a.free(request);
        }
        var response: kernel_abi.VersionedOwnedBytes = .{};
        defer {
            std.crypto.secureZero(u8, @constCast(response.buffer.slice()));
            NativeWriter.destroyBuffer(&response.buffer);
        }
        const status = kernel_abi.antfly_storage_owner_lookup_json(writer.handle, &.{
            .table_name = .fromSlice(writer.table),
            .request_json = .fromSlice(request),
        }, &response);
        if (status == .not_found) return null;
        try kernel_errors.statusToError(status);
        return .{ .json = try a.dupe(u8, response.buffer.slice()), .version = response.version };
    }

    /// Only a fully published local replica is a discovery hint. The writer
    /// still validates all envelopes and the current catalog assignment.
    pub fn discoverPreparedNativeGroups(a: std.mem.Allocator, io: std.Io, node: Node) !std.ArrayListUnmanaged(u64) {
        var groups: std.ArrayListUnmanaged(u64) = .empty;
        errdefer groups.deinit(a);
        var root = std.Io.Dir.cwd().openDir(io, node.replica_root_dir, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return groups,
            else => return err,
        };
        defer root.close(io);
        var leaf_buf: [96]u8 = undefined;
        const node_leaf = try std.fmt.bufPrint(&leaf_buf, "node-{d}", .{node.node_id});
        var retired_buf: [96]u8 = undefined;
        const retired_prefix = try std.fmt.bufPrint(&retired_buf, ".{s}.native-retired-", .{node_leaf});
        var iter = root.iterateAssumeFirstIteration();
        while (try iter.next(io)) |entry| {
            if (entry.kind != .directory) continue;
            const group = protection.TablePath.groupId(entry.name) orelse continue;
            if (!local.common_group_ids.isDataGroupId(group)) continue;
            var group_dir = root.openDir(io, entry.name, .{ .follow_symlinks = false, .iterate = true }) catch |err| switch (err) {
                error.FileNotFound, error.NotDir, error.SymLinkLoop => continue,
                else => return err,
            };
            defer group_dir.close(io);
            const local_dir = group_dir.openDir(io, node_leaf, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound, error.NotDir, error.SymLinkLoop => null,
                else => return err,
            };
            if (local_dir) |dir| {
                defer dir.close(io);
                const primary = dir.statFile(io, NativePrimary.leaf, .{ .follow_symlinks = false }) catch |err| switch (err) {
                    error.FileNotFound => continue,
                    else => return err,
                };
                if (primary.kind == .directory) try groups.append(a, group);
                continue;
            }
            var siblings = group_dir.iterate();
            const staged = while (try siblings.next(io)) |sibling| {
                if (sibling.kind == .directory and std.mem.startsWith(u8, sibling.name, retired_prefix) and
                    sibling.name.len == retired_prefix.len + 64) break true;
            } else false;
            if (staged) try groups.append(a, group);
        }
        return groups;
    }

    /// Close all owners before moving the exact node directory out of the
    /// mount path. A partially deleted sibling is discoverable after restart.
    pub fn reclaimReleasedNative(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, cut: native_birth.Retirement.ReclaimCut) !void {
        const root = try local.storage_db_root_identity.load(a, io, node.replica_root_dir);
        const group = cut.request.data_group;
        try cut.validate(authority, .{
            .data_group = group,
            .target = .{ .node_id = node.node_id, .store_id = node.store_id, .root_incarnation = root.incarnation },
        });
        try reclaimNativeDirectory(a, io, node, group, cut.record.fence.intent, .{ .released = cut });
    }

    pub fn reclaimCanceledNative(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, cut: native_birth.CanceledRestoreRange.ReclaimCut) !void {
        const root = try local.storage_db_root_identity.load(a, io, node.replica_root_dir);
        const group = cut.request.data_group;
        try cut.validate(authority, .{
            .data_group = group,
            .target = .{ .node_id = node.node_id, .store_id = node.store_id, .root_incarnation = root.incarnation },
        });
        try reclaimNativeDirectory(a, io, node, group, cut.intent, .{ .canceled = cut });
    }

    fn reclaimNativeDirectory(a: std.mem.Allocator, io: std.Io, node: Node, group: u64, intent: [32]u8, cut: union(enum) {
        released: native_birth.Retirement.ReclaimCut,
        canceled: native_birth.CanceledRestoreRange.ReclaimCut,
    }) !void {
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, group, node.node_id);
        defer layout.deinit(a);
        const parent = std.fs.path.dirname(layout.root_dir).?;
        const live = std.fs.path.basename(layout.root_dir);
        var retired_buf: [160]u8 = undefined;
        const retired = try std.fmt.bufPrint(&retired_buf, ".{s}.native-retired-{s}", .{ live, &std.fmt.bytesToHex(intent, .lower) });

        var dir = std.Io.Dir.cwd().openDir(io, parent, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(io);
        const staged = try hasPath(io, parent, retired, .directory);
        if (try hasPath(io, parent, live, .directory)) {
            if (staged or !try hasPath(io, layout.root_dir, NativePrimary.leaf, .directory))
                return error.InvalidReplicaState;
            switch (cut) {
                .released => |released| try verifyReclaimableNative(a, io, node, layout, released),
                .canceled => |canceled| try verifyReclaimableCanceledNative(a, io, node, canceled),
            }
            try dir.renamePreserve(live, dir, retired, io);
        }
        try fs_paths.syncDirPortable(io, parent);
        try dir.deleteTree(io, retired);
        try fs_paths.syncDirPortable(io, parent);
    }

    fn verifyReclaimableNative(a: std.mem.Allocator, io: std.Io, node: Node, layout: storage.ReplicaPathLayout, cut: native_birth.Retirement.ReclaimCut) !void {
        const group = cut.request.data_group;
        const version = cut.publication.transition_generation + 1;
        const placement: StoragePlacement = .{
            .authority = cut.authority,
            .metadata_epoch = version,
            .store_id = node.store_id,
            .root_incarnation = cut.request.target.root_incarnation,
            .record = .{ .group_id = group, .replica_id = cut.replica_id, .local_node_id = node.node_id, .metadata_version = version, .bootstrap_mode = .empty },
            .serving_state = .retiring,
            .namespace = .{ .table_id = cut.publication.table_id, .shard_id = group, .range_id = cut.range_id },
            .policy_id = .{ .bytes = cut.policy_id },
        };
        var keys = try ReplicaKeys.resolve(a, io, node, placement);
        defer keys.deinit(a);
        const apply_root = try std.fs.path.join(a, &.{ layout.root_dir, "managed-apply" });
        defer a.free(apply_root);
        var opened = try openOwners(a, io, node, placement, layout, apply_root, &keys, null, .{ .managed_row_log = false });
        defer opened.deinit();
        const receipt = (try opened.recoverNativeRetirement(a, group, cut.record.plan)) orelse return error.StorageOwnerAdmissionPending;
        if (!std.meta.eql(receipt, NativeRetirement{ .term = cut.record.fence.term, .index = cut.record.fence.index, .intent = cut.record.fence.intent }) or
            opened.wal.durableCompletedAppliedIndex() < receipt.index)
            return error.CatalogGenerationChanged;
    }

    fn verifyReclaimableCanceledNative(a: std.mem.Allocator, io: std.Io, node: Node, cut: native_birth.CanceledRestoreRange.ReclaimCut) !void {
        const group = cut.request.data_group;
        const version = cut.cancellation.transition_generation + 1;
        const placement: StoragePlacement = .{
            .authority = cut.cancellation.authority,
            .metadata_epoch = version,
            .store_id = node.store_id,
            .root_incarnation = cut.request.target.root_incarnation,
            .record = .{ .group_id = group, .replica_id = cut.replica_id, .local_node_id = node.node_id, .metadata_version = version, .bootstrap_mode = .empty },
            .serving_state = .retiring,
            .namespace = .{ .table_id = cut.cancellation.table_id, .shard_id = group, .range_id = cut.range_id },
            .policy_id = .{ .bytes = cut.cancellation.destination_policy_id },
        };
        var opened = try openBoundPlacement(a, io, node, placement, null, .{
            .range = .{ .start = cut.start_key, .end = cut.end_key orelse "" },
            .schema_json = cut.schema_json,
            .require_existing = true,
        });
        defer opened.deinit();
        if (cut.fence) |fence| {
            const receipt = (try opened.recoverNativeRetirement(a, group, fence.plan)) orelse return error.StorageOwnerAdmissionPending;
            if (!std.meta.eql(receipt, NativeRetirement{ .term = fence.fence.term, .index = fence.fence.index, .intent = fence.fence.intent }) or
                opened.wal.durableCompletedAppliedIndex() < receipt.index)
                return error.CatalogGenerationChanged;
            return;
        }
        const store = &opened.wal.store;
        const conf = store.conf_state;
        if (try store.storage().lastIndex() != 0 or store.compactedIndex() != 0 or !store.hard_state.eql(.{}) or
            conf.voters.len != 0 or conf.learners.len != 0 or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0 or conf.auto_leave or
            opened.wal.durable_snapshot.index != 0 or opened.wal.durableCompletedAppliedIndex() != 0 or
            try opened.projection.latestBatch(group) != null)
            return error.InvalidReplicaState;
    }

    pub fn encodeNativeRetirementProposal(self: *const Replica, a: std.mem.Allocator, intent: NativeRetirement.Intent) ![]u8 {
        const writer = self.native_writer orelse return error.StorageOwnerAdmissionPending;
        if (writer.retirement != null) return error.NativePrimaryRetired;
        if (std.mem.allEqual(u8, &intent, 0)) return error.InvalidNativePrimaryReadiness;
        return std.mem.concat(a, u8, &.{ NativeWriter.retirement_frame, &writer.plan.digest, &intent });
    }

    pub fn encodeNativeProposal(self: *const Replica, a: std.mem.Allocator, request: local.storage_db_types.BatchRequest) ![]u8 {
        const writer = self.native_writer orelse return error.StorageOwnerAdmissionPending;
        if (writer.retirement != null) return error.NativePrimaryRetired;
        const body = try local.api_internal_batch.encodeBatchRequest(a, request);
        defer {
            std.crypto.secureZero(u8, body);
            a.free(body);
        }
        if (body.len == 0 or body.len > NativeWriter.max_payload) return error.InvalidBatchRequest;
        return std.mem.concat(a, u8, &.{ NativeWriter.frame, &writer.plan.digest, body });
    }

    pub fn prepareNativeReadiness(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64, expected_plan: ?native_readiness.Digest) !native_readiness.Receipt {
        var plan = try native_readiness.Plan.fromCatalog(a, authority, catalog, group);
        defer plan.deinit(a);
        if (expected_plan) |expected| {
            if (!std.crypto.timing_safe.eql(native_readiness.Digest, expected, plan.digest))
                return error.InvalidNativePrimaryReadiness;
        }
        var signer = try NativeReadinessSigner.load(a, io, node);
        defer signer.deinit();
        var replica = try openNativePlacement(a, io, node, authority, catalog, group);
        defer replica.deinit();
        return plan.signPrepared(node.node_id, node.store_id, signer.root, &signer.pq);
    }

    pub fn signPreparedNativePlan(a: std.mem.Allocator, io: std.Io, node: Node, plan: *const native_readiness.Plan) !native_readiness.Receipt {
        var signer = try NativeReadinessSigner.load(a, io, node);
        defer signer.deinit();
        return plan.signPrepared(node.node_id, node.store_id, signer.root, &signer.pq);
    }

    fn nativeProofPlan(self: *const Replica, node: Node, selected: native_readiness.PrepareRequest) !*const native_readiness.Plan {
        const writer = if (self.native_writer) |*value| value else return error.StorageOwnerAdmissionPending;
        if (selected.data_group != self.placement.record.group_id or selected.node_id != node.node_id or
            selected.store_id != node.store_id or !std.crypto.timing_safe.eql(native_readiness.Digest, selected.plan, writer.plan.digest))
            return error.InvalidNativePrimaryReadiness;
        return &writer.plan;
    }

    pub fn signNativeRetirementSupport(self: *const Replica, a: std.mem.Allocator, io: std.Io, node: Node, request: native_readiness.RetirementSupportRequest, position: native_readiness.MountPosition) !native_readiness.MountReceipt {
        const plan = try self.nativeProofPlan(node, request.placement);
        var signer = try NativeReadinessSigner.load(a, io, node);
        defer signer.deinit();
        return .{
            .position = position,
            .proof = try plan.signRetirementSupport(node.node_id, node.store_id, signer.root, &signer.pq, .{
                .intent = request.intent,
                .mount = .{ .nonce = request.nonce, .position = position },
            }),
        };
    }

    pub fn signNativeRetirementApplied(self: *const Replica, a: std.mem.Allocator, io: std.Io, node: Node, request: native_readiness.RetirementAppliedRequest) !native_readiness.Receipt {
        const plan = try self.nativeProofPlan(node, request.placement);
        var signer = try NativeReadinessSigner.load(a, io, node);
        defer signer.deinit();
        return plan.signRetirementApplied(node.node_id, node.store_id, signer.root, &signer.pq, request.binding);
    }

    pub fn signNativeMount(self: *const Replica, a: std.mem.Allocator, io: std.Io, node: Node, request: native_readiness.MountRequest, position: native_readiness.MountPosition) !native_readiness.MountReceipt {
        const plan = try self.nativeProofPlan(node, request.placement);
        var signer = try NativeReadinessSigner.load(a, io, node);
        defer signer.deinit();
        return .{
            .position = position,
            .proof = try plan.signMounted(node.node_id, node.store_id, signer.root, &signer.pq, .{ .nonce = request.nonce, .position = position }),
        };
    }

    /// The caller holds the native Raft serialization lock.
    pub fn nativeRestoreCompletionBinding(self: *Replica, a: std.mem.Allocator, route: native_birth.RestoreRoute, archive: @import("../api/native_restore_replay.zig").ArchivePage) !native_readiness.RestoreCompletionBinding {
        try self.requireNativeRestoreRange(route);
        const scope = archive.scope(route.binding(), try self.nativeRestoreSchemaDigest(a));
        const scope_digest = scope.digest();
        const bytes = (try self.readNativeRestoreProgress(a, route, scope_digest)) orelse return error.ReadUnavailable;
        defer a.free(bytes);
        var progress = try local.storage_db_restore_staging_contract.Progress.decode(a, bytes);
        defer progress.deinit();
        if (progress.value.phase != .imported) return error.ReadUnavailable;
        if (progress.value.rows != archive.row_count or !std.crypto.timing_safe.eql([32]u8, progress.value.logical_digest, archive.logical_digest))
            return error.CatalogGenerationChanged;
        const position = try @import("../api/native_restore_replay.zig").completionCursorReceipt(progress.value.cursor, archive.next);
        if (try self.wal.store.storage().term(position.index) != position.term) return error.ReadUnavailable;
        // A follower can apply the final page through a commit-only Ready.
        // Flush its local applied watermark before signing the completion.
        if (!try self.wal.ensureDurablyAppliedThrough(self.wal.durable_hard_state.current_term, position.index))
            return error.ReadUnavailable;
        return .{
            .reservation = route.reservation,
            .manifest_sha256 = route.request.source.manifest_sha256,
            .shard_sha256 = archive.ciphertext_sha256,
            .scope = scope_digest,
            .logical_digest = progress.value.logical_digest,
            .rows = progress.value.rows,
            .version_floor = archive.version_floor,
            .term = position.term,
            .index = position.index,
        };
    }

    pub fn signNativeRestoreCompletion(self: *const Replica, a: std.mem.Allocator, io: std.Io, node: Node, route: native_birth.RestoreRoute, binding: native_readiness.RestoreCompletionBinding) !native_readiness.RestoreCompletionReceipt {
        try self.requireNativeRestoreRange(route);
        const writer = &self.native_writer.?;
        var signer = try NativeReadinessSigner.load(a, io, node);
        defer signer.deinit();
        return .{
            .binding = binding,
            .proof = try writer.plan.signRestoreCompletion(node.node_id, node.store_id, signer.root, &signer.pq, binding),
        };
    }

    const NativeReadinessSigner = struct {
        const signing = local.storage_db_root_signing_identity;
        root: signing.State,
        pq: signing.PqIdentity,

        fn load(a: std.mem.Allocator, io: std.Io, node: Node) !NativeReadinessSigner {
            var root = try signing.load(a, io, node.replica_root_dir);
            defer std.crypto.secureZero(u8, &root.seed);
            var pq = (try signing.loadPqIdentity(a, io, node.replica_root_dir, root.root_incarnation)) orelse
                return error.StoreRootEnrollmentChanged;
            defer std.crypto.secureZero(u8, &pq.seed);
            return .{ .root = root, .pq = pq };
        }

        fn deinit(self: *NativeReadinessSigner) void {
            std.crypto.secureZero(u8, &self.root.seed);
            std.crypto.secureZero(u8, &self.pq.seed);
        }
    };

    pub fn openPlacement(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement) !Replica {
        return openBoundPlacement(a, io, node, placement, null, null);
    }

    pub fn openBootstrapTicket(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest) !Replica {
        try ticket.requireOrdinary();
        return openBootstrapWithMembership(a, io, node, ticket, request, null);
    }

    pub fn openMembershipBootstrapTicket(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, approval: MembershipApproval) !Replica {
        return openBootstrapWithMembership(a, io, node, ticket, request, approval);
    }

    fn openBootstrapWithMembership(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, approval: ?MembershipApproval) !Replica {
        // A published membership always boots through its checked selector.
        if (ticket.handoff != null) return error.IncompleteCheckpointActivation;
        try requireCommittedRotation(ticket.file.entry, null);
        var opening: []const u8 = "cohort";
        errdefer if (comptime @import("builtin").mode == .debug) std.log.debug("managed checkpoint opening {s}", .{opening});
        const admission = try admitBootstrapTicket(a, io, node, ticket, request);
        errdefer admission.deinit();
        opening = "admission";
        var replica = opened: {
            const slot = if (approval) |approved|
                try membership.Admission.create(a, approved, admission.placement, admission.cohort.voters, admission.scope.cohort_digest)
            else
                null;
            errdefer if (slot) |owned| owned.destroy();
            opening = "placement";
            break :opened try openPhysicalPlacement(a, io, node, admission.placement, admission.cohort.voters, null, slot);
        };
        errdefer replica.deinit();
        if (replica.wal.store.compactedIndex() != 0 or replica.wal.durable_snapshot.index != 0) {
            var transfer = try node.snapshot_registry.resolve(a, io, admission.placement.policy_id, ticket.file.entry.plan.group);
            defer transfer.deinit(a);
            var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
            const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = keyring.provider() };
            replica.cohort_base = try replica.readLocalCohortBase(a, io, authority, admission.scope, admission.cohort.voters);
        }
        replica.cohort = admission.cohort;
        replica.row_scope = admission.scope;
        return replica;
    }

    /// A storage-only identity shared by ordinary tickets and private
    /// replacement imports. The latter always resume a persisted Raft cut.
    pub fn bootstrapPlacement(plan: managed_file.Plan, generation: u64, persisted: bool) StoragePlacement {
        const identity = plan.identity;
        return .{
            .authority = .{ .metadata_group_id = plan.group.metadata_group_id, .metadata_incarnation = plan.group.metadata_incarnation },
            // A bootstrap ticket pins range authority independently of the catalog revision.
            .metadata_epoch = 0,
            .store_id = identity.store_id,
            .root_incarnation = identity.root_incarnation,
            .record = .{
                .group_id = plan.group.group_id,
                .local_node_id = identity.node_id,
                .replica_id = plan.replica_id,
                .bootstrap_mode = if (persisted) .persisted else .empty,
                .metadata_version = generation,
            },
            .serving_state = .bootstrapping,
            .namespace = plan.group.namespace,
            .policy_id = .{ .bytes = plan.primary_policy },
        };
    }

    fn admitBootstrapTicket(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest) !BootstrapAdmission {
        const root = try local.storage_db_root_signing_identity.loadPublic(a, io, node.replica_root_dir);
        const identity = request.identity;
        if (node.node_id != identity.node_id or node.store_id != identity.store_id or
            root.root_incarnation != identity.root_incarnation or !std.mem.eql(u8, &root.public_key, &identity.public_key))
            return error.StoreRootEnrollmentChanged;
        const verified = try ticket.verifiedCohort(a, request);
        defer verified.deinit();
        const voters = try verified.value.voterIds(a);
        errdefer a.free(voters);
        const members = try a.dupe(CohortReplica, verified.value.replicas);
        errdefer a.free(members);
        const plan = ticket.file.entry.plan;
        const placement = bootstrapPlacement(plan, verified.value.scope.transition_generation, ticket.file.entry.installed != null);
        const range = ticket.file.authority.range;
        // A legacy single range has a distinct group ID and covers all keys.
        // A legacy multi-range cohort signed no shard count.
        const bounds: ?ByteRange = if (verified.value.scope.range_count != null or ticket.file.authority.pending.placement.?.ranges == 1) bounds: {
            const start = try a.dupe(u8, range.start_key);
            errdefer a.free(start);
            break :bounds .{ .start = start, .end = try a.dupe(u8, range.end_key orelse "") };
        } else null;
        errdefer if (bounds) |owned| {
            a.free(owned.start);
            a.free(owned.end);
        };

        return .{
            .placement = placement,
            .cohort = .{ .alloc = a, .members = members, .voters = voters },
            .scope = .{ .cohort_digest = plan.cohort_digest.?, .bounds = bounds, .kind = row_log.Kind.fromDefinition(ticket.file.authority.pending.definition) },
        };
    }

    /// Resolve the physical journal owner and apply scope as a pair. Provision,
    /// checkpoint installation, reopen and retirement all use the same mapping.
    /// Checkpoint staging reuses the registry lookup when seeding its WAL.
    const ReplicaKeys = struct {
        wal: policy.Resolved,
        apply_scope: [16]u8,

        fn resolve(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement) !ReplicaKeys {
            var binding: policy.Binding = .{
                .metadata_incarnation = placement.authority.metadata_incarnation,
                .replica_root_incarnation = placement.root_incarnation,
                .group_id = placement.record.group_id,
                .role = .{ .consensus_wal = .{ .raft_node_id = node.node_id, .namespace = placement.namespace } },
            };
            var wal = try node.registry.resolve(a, io, placement.policy_id, binding);
            errdefer wal.deinit(a);
            binding.role = .{ .data_apply = .{ .raft_node_id = node.node_id, .namespace = placement.namespace } };
            const owner = try binding.owner(placement.policy_id);
            var scope: [16]u8 = undefined;
            _ = try std.fmt.hexToBytes(&scope, owner[0..32]);
            return .{ .wal = wal, .apply_scope = scope };
        }

        fn deinit(self: *ReplicaKeys, a: std.mem.Allocator) void {
            self.wal.deinit(a);
        }

        fn walOptions(self: *const ReplicaKeys, access: protection.Access, wrapping_key_id: ?[]const u8) !wal_mod.WalOptions {
            var options: wal_mod.WalOptions = .{ .backend = .lsm };
            try protection.Journal.bindPolicy(&options, &self.wal.owner, self.wal.keyring_path, access, wrapping_key_id);
            return options;
        }
    };

    fn openBoundPlacement(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement, voters: ?[]const u64, native: ?NativePrimary) !Replica {
        return openPhysicalPlacement(a, io, node, placement, voters, native, null);
    }

    fn openPhysicalPlacement(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement, voters: ?[]const u64, native: ?NativePrimary, slot: ?*membership.Admission) !Replica {
        const policy_id = placement.policy_id;
        const record = placement.record;
        const group = record.group_id;
        if (record.local_node_id != node.node_id or placement.store_id != node.store_id) return error.InvalidPrimaryKeyPolicyBinding;
        if (try hasIncomingGeneration(io, node, group)) return error.StorageOwnerAdmissionPending;
        const root = try local.storage_db_root_identity.load(a, io, node.replica_root_dir);
        if (root.incarnation != placement.root_incarnation) return error.InvalidPrimaryKeyPolicyBinding;
        var keys = try ReplicaKeys.resolve(a, io, node, placement);
        defer keys.deinit(a);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, group, node.node_id);
        defer layout.deinit(a);
        const group_dir = try std.fmt.allocPrint(a, "data-apply-groups/group-{d}", .{group});
        defer a.free(group_dir);
        // The node-wide projection belongs to ordinary groups. Never adopt
        // that layout or start a second owner for the same group.
        if (try hasPath(io, node.replica_root_dir, group_dir, .directory)) return error.InvalidReplicaState;
        const apply_root = try std.fs.path.join(a, &.{ layout.root_dir, "managed-apply" });
        defer a.free(apply_root);
        const scoped = try hasPath(io, layout.root_dir, "managed-apply", .directory);
        if (native != null) {
            const ordinary_path = try @import("../raft/storage/backup_restore.zig").groupDbPathFromReplicaRoot(a, node.replica_root_dir, group);
            defer a.free(ordinary_path);
            if (try hasPath(io, std.fs.path.dirname(ordinary_path).?, std.fs.path.basename(ordinary_path), .directory))
                return error.InvalidReplicaState;
        }

        // A previous installation must retain all three envelopes.
        const sentinel = try hasEnvelope(a, io, apply_root, "data-apply-store");
        const projection_exists = try hasEnvelope(a, io, apply_root, group_dir);
        const wal_exists = try hasEnvelope(a, io, layout.log_dir, "state-wal");
        if (sentinel != projection_exists or sentinel != wal_exists or
            (!sentinel and (scoped or record.bootstrap_mode != .empty or
                try hasPath(io, std.fs.path.dirname(layout.root_dir).?, std.fs.path.basename(layout.root_dir), .directory))))
            return error.InvalidReplicaState;

        const native_dir = try hasPath(io, layout.root_dir, NativePrimary.leaf, .directory);
        if (native_dir != (native != null and sentinel) or
            (native_dir and !try hasEnvelope(a, io, layout.root_dir, NativePrimary.leaf)))
            return error.InvalidReplicaState;

        var transfer = if (node.snapshot_registry.directory != null)
            try node.snapshot_registry.resolve(a, io, policy_id, .{ .metadata_incarnation = placement.authority.metadata_incarnation, .metadata_group_id = placement.authority.metadata_group_id, .group_id = group, .namespace = placement.namespace })
        else
            null;
        defer if (transfer) |*keyring| keyring.deinit(a);
        const snapshot_keys: ?policy.SnapshotKeyring = if (transfer) |keyring|
            .{ .scope = keyring.scope, .keyring_path = keyring.keyring_path }
        else
            null;

        // A replacement reopens an authenticated log. An absent WAL cannot
        // be repaired by seeding either roster from the approval.
        if (slot != null and (!sentinel or voters == null or native != null)) return error.InvalidReplicaState;
        if (!sentinel) {
            if (native != null and native.?.require_existing) return error.InvalidReplicaState;
            try publishFreshReplica(a, io, node, placement, layout, &keys, snapshot_keys, voters, native);
        } else if (native) |primary| {
            try prepareNativePrimary(a, io, node, layout.root_dir, placement, keys.wal.keyring_path, primary, false);
        }
        // Retry the directory barrier on reopen if the previous initializer
        // published the name but could not confirm its durability.
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(layout.root_dir).?);
        var replica = try openOwners(a, io, node, placement, layout, apply_root, &keys, snapshot_keys, .{ .managed_row_log = voters != null });
        errdefer replica.deinit();
        if (slot) |transition| {
            try replica.mountMembership(transition);
        } else if (voters) |expected| {
            const conf = replica.wal.store.conf_state;
            if (!std.mem.eql(u64, conf.voters, expected) or conf.learners.len != 0 or conf.learners_next.len != 0 or
                conf.voters_outgoing.len != 0 or conf.auto_leave)
                return error.InvalidPrimaryKeyPolicyBinding;
        }
        return replica;
    }

    fn openOwners(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement, layout: storage.ReplicaPathLayout, apply_root: []const u8, keys: *const ReplicaKeys, snapshot_keys: ?policy.SnapshotKeyring, options: struct { create: bool = false, managed_row_log: bool, wrapping_key_id: ?[]const u8 = null }) !Replica {
        const group = placement.record.group_id;
        const wal_options = try keys.walOptions(if (options.create) .provision else .recover, options.wrapping_key_id);
        const cfg: apply.RaftApplyStoreConfig = if (linked)
            .{ .root_dir = apply_root, .create_if_missing = options.create, .context = node.storage_context, .wrapping_key_id = options.wrapping_key_id }
        else
            .{ .root_dir = apply_root, .create_if_missing = options.create, .io = io, .wrapping_key_id = options.wrapping_key_id };
        var projection = if (snapshot_keys) |transfer|
            try apply.RaftApplyStore.initManagedKeyringWithSnapshot(a, cfg, group, keys.apply_scope, keys.wal.keyring_path, transfer)
        else
            try apply.RaftApplyStore.initManagedKeyring(a, cfg, group, keys.apply_scope, keys.wal.keyring_path);
        errdefer projection.deinit();
        const wal = try storage.WalReplicaState.init(a, layout, .{
            .wal = wal_options,
            .managed_row_log = options.managed_row_log,
        });
        return .{ .placement = placement, .wal = wal, .projection = projection };
    }

    fn nativePrimaryRequest(node: Node, placement: StoragePlacement, path: []const u8, keyring_path: []const u8, primary: NativePrimary, create: bool) kernel_abi.NativePrimaryPrepareRequest {
        var request: kernel_abi.NativePrimaryPrepareRequest = .{
            .create = @intFromBool(create),
            .context = node.storage_context,
            .metadata_incarnation = placement.authority.metadata_incarnation,
            .root_incarnation = undefined,
            .group_id = placement.record.group_id,
            .table_id = placement.namespace.table_id,
            .shard_id = placement.namespace.shard_id,
            .range_id = placement.namespace.range_id,
            .policy_id = placement.policy_id.bytes,
            .path = .fromSlice(path),
            .keyring_path = .fromSlice(keyring_path),
            .range_start = .fromSlice(primary.range.start),
            .range_end = .fromSlice(primary.range.end),
            .schema_json = .fromSlice(primary.schema_json),
        };
        std.mem.writeInt(u128, &request.root_incarnation, placement.root_incarnation, .big);
        return request;
    }

    fn prepareNativePrimary(a: std.mem.Allocator, io: std.Io, node: Node, root: []const u8, placement: StoragePlacement, keyring_path: []const u8, primary: NativePrimary, create: bool) !void {
        const path = try std.fs.path.join(a, &.{ root, NativePrimary.leaf });
        defer a.free(path);
        const request = nativePrimaryRequest(node, placement, path, keyring_path, primary, create);
        if (comptime linked) {
            return kernel_errors.statusToError(kernel_abi.antfly_native_primary_prepare(&request));
        } else {
            var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntime.init(a, .{ .backend = .manual, .filesystem_io = io });
            defer runtime.deinit();
            return @import("../storage/native_primary_prepare.zig").prepare(a, &runtime, &request);
        }
    }

    fn lockLocalPublication(a: std.mem.Allocator, io: std.Io, node: Node, layout: storage.ReplicaPathLayout) !std.Io.File {
        const parent = std.fs.path.dirname(layout.root_dir).?;
        const final_name = std.fs.path.basename(layout.root_dir);
        try fs_paths.createDirPathPortable(io, parent);
        try fs_paths.syncDirPortable(io, node.replica_root_dir);

        // Keep the lock inode across attempts so that two processes never
        // initialize or discard the same unpublished sibling concurrently.
        const lock_path = try std.fmt.allocPrint(a, "{s}/.{s}.managed-bootstrap.lock", .{ parent, final_name });
        defer a.free(lock_path);
        return fs_paths.createFilePortable(io, lock_path, .{
            .truncate = false,
            .lock = .exclusive,
            .lock_nonblocking = true,
        }) catch |err| switch (err) {
            error.WouldBlock, error.FileBusy => return error.StorageOwnerAdmissionPending,
            else => return err,
        };
    }

    fn lockFreshReplica(a: std.mem.Allocator, io: std.Io, node: Node, layout: storage.ReplicaPathLayout) !std.Io.File {
        const lock = try lockLocalPublication(a, io, node, layout);
        errdefer lock.close(io);
        if (try hasPath(io, std.fs.path.dirname(layout.root_dir).?, std.fs.path.basename(layout.root_dir), .directory)) return error.PathAlreadyExists;
        return lock;
    }

    fn publishFreshReplica(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement, layout: storage.ReplicaPathLayout, keys: *const ReplicaKeys, snapshot_keys: ?policy.SnapshotKeyring, voters: ?[]const u64, native: ?NativePrimary) !void {
        const parent = std.fs.path.dirname(layout.root_dir).?;
        const final_name = std.fs.path.basename(layout.root_dir);
        const lock = try lockFreshReplica(a, io, node, layout);
        defer lock.close(io);
        // The other process may have published after the initial check.
        if (try hasIncomingGeneration(io, node, placement.record.group_id)) return error.StorageOwnerAdmissionPending;

        const staging_name = try std.fmt.allocPrint(a, ".{s}.managed-staging", .{final_name});
        defer a.free(staging_name);
        const staging = try std.fs.path.join(a, &.{ parent, staging_name });
        defer a.free(staging);
        const cwd = std.Io.Dir.cwd();
        if (try hasPath(io, parent, staging_name, .directory)) try cwd.deleteTree(io, staging);
        try cwd.createDir(io, staging, .default_dir);
        defer cwd.deleteTree(io, staging) catch {};

        const stage_log = try std.fs.path.join(a, &.{ staging, "raft-log" });
        defer a.free(stage_log);
        const stage_snapshots = try std.fs.path.join(a, &.{ staging, "snapshots" });
        defer a.free(stage_snapshots);
        const stage_apply = try std.fs.path.join(a, &.{ staging, "managed-apply" });
        defer a.free(stage_apply);
        {
            var prepared = try openOwners(a, io, node, placement, .{
                .root_dir = staging,
                .log_dir = stage_log,
                .snapshot_dir = stage_snapshots,
            }, stage_apply, keys, snapshot_keys, .{ .create = true, .managed_row_log = voters != null });
            // No owner may retain a handle whose paths point into staging.
            defer prepared.deinit();
            if (voters) |expected| try prepared.wal.seedConfStateIfEmpty(expected);
        }
        if (native) |primary| {
            try prepareNativePrimary(a, io, node, staging, placement, keys.wal.keyring_path, primary, true);
            try prepareNativePrimary(a, io, node, staging, placement, keys.wal.keyring_path, primary, false);
        }
        try local.storage_db_generation_lifecycle.syncTreePortable(a, io, staging, .files_and_directories);
        try cwd.renamePreserve(staging, cwd, layout.root_dir, io);
    }

    pub fn requireRowKey(self: *const Replica, key: []const u8) !void {
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        const bounds = scope.bounds orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        if (!bounds.contains(key)) return error.ManagedRowOutsideRange;
    }

    pub fn requireEntry(self: *const Replica, entry: raft.Entry) !void {
        return self.requireCommand(raft_entries.project(entry));
    }

    fn requireCommand(self: *const Replica, entry: application.DecodedCommittedEntry) !void {
        if (self.native_writer) |*writer| {
            if (entry.entry_type != .normal) return error.InvalidNativePrimaryReadiness;
            if (entry.data.len != 0) _ = try NativeWriter.decodeCommand(entry.data, writer.plan.digest);
            return;
        }
        if (row_log.Activation.hasPrefix(entry.data)) {
            if (entry.entry_type != .normal or entry.index == 0) return error.InvalidManagedApplyIdentity;
            try self.verifyActivation(try row_log.Activation.decode(entry.data), entry.term);
            return;
        }
        if (!row_log.looksLike(entry.data)) return requireProjectionCommand(entry);
        if (entry.entry_type != .normal or self.row_owner == null) return error.ManagedPrimaryKeyPolicyUnavailable;
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        const command = try row_log.decodeBounded(entry.data, scope.bounds orelse return error.ManagedPrimaryKeyPolicyUnavailable);
        try command.requireOwner(scope.cohort_digest, scope.kind);
        if (command.operation) |operation| {
            if (entry.index != 0 and operation.observed_index >= entry.index) return error.InvalidManagedApplyIdentity;
        }
    }

    fn verifyActivation(self: *const Replica, activation: row_log.Activation, term: u64) !void {
        const cohort = self.cohort orelse return error.InvalidManagedApplyIdentity;
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        if (scope.kind == .document or scope.bounds == null) return error.InvalidManagedApplyIdentity;
        try decoder_lineage.verifyRoster(activation, scope.cohort_digest, term, cohort.members);
    }

    /// The host keeps the replica and its mounted Lite owner alive until
    /// this capture is released. The projection is pinned independently.
    pub const CohortCheckpoint = struct {
        const Projection = if (linked) apply.RaftApplyStore.PreparedSnapshot else *apply.RaftApplyStore.PreparedSnapshot;
        pub const ProjectionFile = if (linked)
            apply.RaftApplyStore.PreparedSnapshot.MaterializedFile
        else
            apply.RaftApplyStore.PreparedSnapshotFile;

        cut: checkpoint_wire.CohortCut,
        primary: ManagedFileOwnerRef,
        primary_receipt: ?checkpoint_wire.CohortPrimaryEvidence,
        decoder: checkpoint_wire.CohortDecoderState,
        projection: Projection,

        pub const Materialized = struct {
            projection: ProjectionFile,
            sealed_manifest: []u8,

            pub fn deinit(self: *Materialized, a: std.mem.Allocator, io: std.Io) void {
                snapshot_files.discardFile(io, .cwd(), self.projection.path);
                a.free(self.projection.path);
                a.free(self.projection.application_manifest);
                a.free(self.sealed_manifest);
                self.* = undefined;
            }
        };

        /// The caller owns the unpublished staging directory and both files
        /// after success. An intervening primary write aborts the capture.
        pub fn materialize(self: *CohortCheckpoint, a: std.mem.Allocator, io: std.Io, operator_secret: []const u8, primary_path: []const u8, keys: policy.SnapshotKeyring) !Materialized {
            const file = try self.projection.materializeFile(a);
            errdefer {
                snapshot_files.discardFile(io, .cwd(), file.path);
                a.free(file.path);
                a.free(file.application_manifest);
            }
            const position = if (self.primary_receipt) |receipt| receipt.position else null;
            try self.primary.exportCheckpoint(operator_secret, primary_path, position, self.cut, keys);
            errdefer snapshot_files.discardFile(io, .cwd(), primary_path);
            const projection = try checkpoint_wire.CohortFile.measure(io, file.path);
            if (projection.bytes != file.size) return error.SourceFileChanged;
            var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keys.keyring_path };
            const authority: checkpoint_wire.Authority = .{ .scope = keys.scope, .provider = keyring.provider() };
            const sealed_manifest = try authority.sealCohortManifest(a, io, .{
                .cut = self.cut,
                .primary_receipt = self.primary_receipt,
                .decoder = self.decoder,
                .projection = projection,
                .primary = try checkpoint_wire.CohortFile.measure(io, primary_path),
            });
            return .{ .projection = file, .sealed_manifest = sealed_manifest };
        }

        pub fn deinit(self: *CohortCheckpoint) void {
            if (linked) self.projection.deinit() else self.projection.destroy();
            self.* = undefined;
        }
    };

    /// The host serializes this call with Raft and apply. Materialization
    /// can subsequently run outside the Raft progress lane.
    pub fn pinCohortCheckpoint(self: *Replica, cut: OrderedApplyReceipt) !CohortCheckpoint {
        if (self.membership_slot != null) return error.PlacementNotReady;
        return self.pinCohortCheckpointInner(cut);
    }

    /// Capture only at the mounted, durable post-exit cut of a surviving
    /// donor. This authorizes conversion, never ordinary checkpoint folding.
    pub fn pinReplacementCheckpoint(
        self: *Replica,
        a: std.mem.Allocator,
        current: replacement_proof.Current,
        status: raft.Status,
        owner: storage.WalReplicaState.PlacementOwner,
    ) !struct { checkpoint: CohortCheckpoint, successor: [32]u8 } {
        const slot = self.membership_slot orelse return error.PlacementNotReady;
        try slot.requireMounted(&self.wal, self.placement);
        if (!std.meta.eql(slot.owner, owner) or status.applied_index < current.membership.exit_index or
            owner.replica == 0 or owner.replica > current.previous.replicas.len or
            current.previous.replicas[@intCast(owner.replica - 1)].identity.node_id != owner.node)
            return error.CheckpointActivationChanged;
        const prepared = try replacement_proof.requireMountedReplacement(a, current, &self.wal, status, owner);
        try slot.requirePrepared(&prepared);
        const term = try self.wal.store.storage().term(status.applied_index);
        if (term < current.membership.exit_term or (status.applied_index == current.membership.exit_index and term != current.membership.exit_term))
            return error.MembershipEntryUnavailable;
        var checkpoint = try self.pinCohortCheckpointInner(.{ .index = status.applied_index, .term = term });
        errdefer checkpoint.deinit();
        if (checkpoint.cut.donor != owner.node or checkpoint.cut.group != owner.group_id or
            !std.meta.eql(checkpoint.cut.cohort, current.predecessor.cohort))
            return error.CheckpointActivationChanged;
        return .{ .checkpoint = checkpoint, .successor = prepared.successor };
    }

    fn pinCohortCheckpointInner(self: *Replica, cut: OrderedApplyReceipt) !CohortCheckpoint {
        const cohort = self.cohort orelse return error.ManagedApplySnapshotProtectionRequired;
        const scope = self.row_scope orelse return error.ManagedApplySnapshotProtectionRequired;
        const owner = self.row_owner orelse return error.ManagedApplySnapshotProtectionRequired;
        const compacted = self.wal.store.compactedIndex();
        const entries = self.wal.store.entries_state.items;
        if (cut.index == 0 or cut.term == 0 or self.wal.completedAppliedIndex() != cut.index or
            cut.index < compacted or cut.index - compacted > entries.len or try self.wal.store.storage().term(cut.index) != cut.term)
            return error.AppliedSnapshotIndexMismatch;

        const group = self.placement.record.group_id;
        const projected = (try self.projection.latestBatch(group)) orelse return error.AppliedSnapshotIndexMismatch;
        if (projected.commit_index != cut.index or projected.last_entry_index != cut.index or projected.last_entry_term != cut.term)
            return error.AppliedSnapshotIndexMismatch;

        const primary = try owner.appliedReceipt();
        if (primary) |receipt| {
            if (receipt.index > cut.index) return error.AppliedSnapshotIndexMismatch;
        }
        const primary_evidence = try self.verifyPrimaryProjection(cohort.alloc, cut.index, primary);
        const inherited: checkpoint_wire.CohortDecoderState = if (self.cohort_base) |base| base.decoder else .{};
        const decoder: checkpoint_wire.CohortDecoderState = if (scope.kind == .document) .{} else try self.verifiedDecoderStateAfter(cohort.alloc, group, entries[0..@intCast(cut.index - compacted)], compacted, inherited);

        const projection = (if (linked)
            try self.projection.pinSnapshot(group, cut.index)
        else
            try self.projection.pinSnapshotHandle(group, cut.index)) orelse return error.AppliedSnapshotIndexMismatch;
        return .{
            .cut = .{ .group = group, .term = cut.term, .index = cut.index, .donor = self.placement.record.local_node_id, .cohort = scope.cohort_digest },
            .primary = owner,
            .primary_receipt = primary_evidence,
            .decoder = decoder,
            .projection = projection,
        };
    }

    pub const CohortGenerationInput = struct {
        projection_path: []const u8,
        primary_path: []const u8,
        cut: checkpoint_wire.CohortCut,
        hard_state: raft.HardState,
        sealed_manifest: []const u8,
        transfer: policy.SnapshotKeyring,
    };

    pub const CohortRotation = struct {
        ticket: managed_file.Ticket,
        sequence: u64,
        file_key_id: []const u8,
        field_key_id: []const u8,
        catalog: ManagedFileCatalog,
        context: RequestContext,
    };

    const CohortCandidateWrapping = union(enum) {
        ordinary,
        inherited: [32]u8,
        rotation: CohortRotation,
    };

    /// Carry the current recipient's wrapping policy to the offered cut.
    /// A pre-existing candidate is cold-verified before reuse.
    pub fn publishReceivedCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, plan: managed_file.Plan, secret: []const u8, input: CohortGenerationInput, manifest_sha256: [32]u8) !CohortSelection {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(input.sealed_manifest, &digest, .{});
        if (!std.crypto.timing_safe.eql([32]u8, digest, manifest_sha256)) return error.InvalidManagedApplyIdentity;
        const current = try node.readCohortSelection(a, io, plan);
        if (self.decoder_history != null and current == null) return error.InvalidManagedApplyIdentity;
        const selection: CohortSelection = .{
            .cut = input.cut,
            .manifest_sha256 = digest,
            .rotation = if (current) |selected| selected.rotation else null,
        };
        try Node.validateSelection(plan, selection);
        if (current) |selected| try cohort_selection.requireSelectionAdvance(selected, selection);
        const destination = try node.selectedCohortPath(a, selection);
        defer a.free(destination);
        const wrapping: CohortCandidateWrapping = if (selection.rotation) |pin|
            .{ .inherited = pin.wrapping_sha256 }
        else if (self.decoder_history) |*lineage|
            .{ .inherited = (lineage.installation orelse return error.IncompleteCheckpointActivation).wrapping_sha256 }
        else
            .ordinary;
        self.publishCohortCandidate(a, io, node, secret, destination, input, wrapping) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        };
        try self.verifyCohortGeneration(a, io, node, secret, destination, selection, input.hard_state, input.transfer);
        return selection;
    }

    /// Prepare a durable recovery generation in the ordinary checkpoint lane.
    pub fn publishCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, operator_secret: []const u8, destination: []const u8, projection_input: []const u8, primary_input: []const u8, expected: checkpoint_wire.CohortCut, hard_state: raft.HardState, sealed_manifest: []const u8, transfer: policy.SnapshotKeyring) !void {
        try self.publishCohortCandidate(a, io, node, operator_secret, destination, .{
            .projection_path = projection_input,
            .primary_path = primary_input,
            .cut = expected,
            .hard_state = hard_state,
            .sealed_manifest = sealed_manifest,
            .transfer = transfer,
        }, .ordinary);
    }

    const LocalRotationCapture = struct {
        lease: local.storage_db_generation_lifecycle.ReadLease,
        intent: managed_file.Rotation,
        cut: checkpoint_wire.CohortCut,
        manifest: []u8,
        projection: []u8,
        primary: []u8,

        fn deinit(self: *LocalRotationCapture, a: std.mem.Allocator) void {
            a.free(self.manifest);
            a.free(self.projection);
            a.free(self.primary);
            self.lease.deinit();
        }
    };

    fn readLocalRotationCapture(a: std.mem.Allocator, io: std.Io, node: Node, plan: managed_file.Plan, sequence: u64, transfer: policy.SnapshotKeyring) !LocalRotationCapture {
        const path = try node.rotationCapturePath(a, plan, sequence);
        defer a.free(path);
        var lease = (try local.storage_db_generation_lifecycle.acquirePublishedGenerationReadWithIo(a, path, io)) orelse return error.FileNotFound;
        errdefer lease.deinit();
        const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
        defer dir.close(io);
        const stored = try dir.readFileAlloc(io, "rotation.json", a, .limited(managed_file.max_command_bytes));
        defer a.free(stored);
        const parsed = try std.json.parseFromSlice(managed_file.Rotation, a, stored, .{});
        defer parsed.deinit();
        const intent = parsed.value;
        if (!intent.local_capture or intent.sequence != sequence) return error.InvalidManagedApplyIdentity;
        const cut: checkpoint_wire.CohortCut = .{
            .group = plan.group.group_id,
            .index = intent.cut_index,
            .term = intent.cut_term,
            .donor = node.node_id,
            .cohort = plan.cohort_digest orelse return error.InvalidManagedApplyIdentity,
        };
        const manifest = try dir.readFileAlloc(io, "cohort.manifest", a, .limited(@import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes));
        errdefer a.free(manifest);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(manifest, &digest, .{});
        try intent.requireLocalCapture(sequence, cut.term, cut.index, digest);
        const projection = try std.fs.path.join(a, &.{ path, "projection.afe" });
        errdefer a.free(projection);
        const primary = try std.fs.path.join(a, &.{ path, "primary.afe" });
        errdefer a.free(primary);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        var files = try authority.openCohortFiles(a, io, cut, manifest, projection, primary);
        files.deinit(io);
        return .{ .lease = lease, .intent = intent, .cut = cut, .manifest = manifest, .projection = projection, .primary = primary };
    }

    /// Persist the encrypted source before requesting metadata authorization.
    /// Retrying the same sequence observes the original manifest commitment.
    pub fn captureLocalRotation(a: std.mem.Allocator, io: std.Io, node: Node, plan: managed_file.Plan, template: managed_file.Rotation, checkpoint: *CohortCheckpoint, transfer: policy.SnapshotKeyring, secret: []const u8) !managed_file.Rotation {
        if (!template.local_capture or checkpoint.cut.donor != node.node_id or checkpoint.cut.group != plan.group.group_id)
            return error.InvalidManagedApplyIdentity;
        publishLocalRotationCapture(a, io, node, plan, template, checkpoint, transfer, secret) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        };
        var capture = try readLocalRotationCapture(a, io, node, plan, template.sequence, transfer);
        defer capture.deinit(a);
        var expected = template;
        expected.cut_index = capture.intent.cut_index;
        expected.cut_term = capture.intent.cut_term;
        expected.manifest_sha256 = capture.intent.manifest_sha256;
        if (!std.meta.eql(expected, capture.intent)) return error.StoreRootEnrollmentChanged;
        return capture.intent;
    }

    fn publishLocalRotationCapture(a: std.mem.Allocator, io: std.Io, node: Node, plan: managed_file.Plan, template: managed_file.Rotation, checkpoint: *CohortCheckpoint, transfer: policy.SnapshotKeyring, secret: []const u8) !void {
        const path = try node.rotationCapturePath(a, plan, template.sequence);
        defer a.free(path);
        const parent = std.fs.path.dirname(path) orelse return error.InvalidManagedApplyIdentity;
        try fs_paths.createDirPathPortable(io, parent);
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(parent) orelse ".");
        var transition = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(path, io);
        defer transition.deinit();
        try transition.reconcilePublished();
        if (std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;
        var stage = try transition.beginStaging();
        defer stage.deinit();
        const primary = try std.fs.path.join(a, &.{ stage.path(), "primary.afe" });
        defer a.free(primary);
        var materialized = try checkpoint.materialize(a, io, secret, primary, transfer);
        defer materialized.deinit(a, io);
        const dir = try std.Io.Dir.cwd().openDir(io, stage.path(), .{});
        defer dir.close(io);
        try std.Io.Dir.cwd().rename(materialized.projection.path, dir, "projection.afe", io);
        var intent = template;
        intent.cut_index = checkpoint.cut.index;
        intent.cut_term = checkpoint.cut.term;
        std.crypto.hash.sha2.Sha256.hash(materialized.sealed_manifest, &intent.manifest_sha256, .{});
        const encoded = try std.json.Stringify.valueAlloc(a, intent, .{});
        defer a.free(encoded);
        try dir.writeFile(io, .{ .sub_path = "rotation.json", .data = encoded, .flags = .{ .exclusive = true } });
        try dir.writeFile(io, .{ .sub_path = "cohort.manifest", .data = materialized.sealed_manifest, .flags = .{ .exclusive = true } });
        if (try stage.publishNew() != .durable) return error.GenerationDurabilityUncertain;
    }

    pub fn publishCapturedRotation(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, secret: []const u8, fields: []const u8, ticket: *const managed_file.BootstrapTicket, request: managed_file.TicketRequest, captured: raft.HardState, catalog: ManagedFileCatalog, context: RequestContext) !?CohortSelection {
        const state = ticket.file.entry.rotation orelse return null;
        if (!state.request.local_capture or state.cancelled or state.cutover != null or state.request.cut_index != captured.commit_index) return null;
        const plan = ticket.file.entry.plan;
        var resolved = try node.snapshot_registry.resolve(a, io, .{ .bytes = plan.primary_policy }, plan.group);
        defer resolved.deinit(a);
        const transfer: policy.SnapshotKeyring = .{ .scope = resolved.scope, .keyring_path = resolved.keyring_path };
        var capture = try readLocalRotationCapture(a, io, node, plan, state.request.sequence, transfer);
        defer capture.deinit(a);
        if (!std.meta.eql(state.request, capture.intent)) return error.StoreRootEnrollmentChanged;
        return self.publishReceivedRotation(a, io, node, secret, fields, .{
            .projection_path = capture.projection,
            .primary_path = capture.primary,
            .cut = capture.cut,
            .hard_state = captured,
            .sealed_manifest = capture.manifest,
            .transfer = transfer,
        }, capture.intent.manifest_sha256, ticket, request, catalog, context);
    }

    /// Prepare a rotation directly from an authenticated checkpoint transfer.
    /// A redelivery verifies the existing candidate instead of rewriting it.
    pub fn publishReceivedRotation(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, secret: []const u8, fields: []const u8, input: CohortGenerationInput, manifest_sha256: [32]u8, ticket: *const managed_file.BootstrapTicket, request: managed_file.TicketRequest, catalog: ManagedFileCatalog, context: RequestContext) !?CohortSelection {
        const state = ticket.file.entry.rotation orelse return null;
        const intent = state.request;
        const wrapping = intent.wrapping_key_refs orelse return null;
        if (state.cancelled or state.cutover != null or (intent.local_capture and input.cut.donor != node.node_id) or
            intent.cut_term != input.cut.term or intent.cut_index != input.cut.index or
            !std.crypto.timing_safe.eql([32]u8, intent.manifest_sha256, manifest_sha256))
            return null;
        const cohort = try ticket.verifiedCohort(a, request);
        defer cohort.deinit();
        const plan = ticket.file.entry.plan;
        if (plan.group.group_id != input.cut.group or !std.meta.eql(plan.cohort_digest, @as(?[32]u8, input.cut.cohort)) or
            plan.identity.node_id != node.node_id or plan.identity.store_id != node.store_id)
            return error.StoreRootEnrollmentChanged;
        var actual: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(input.sealed_manifest, &actual, .{});
        if (!std.crypto.timing_safe.eql([32]u8, actual, manifest_sha256)) return error.InvalidManagedApplyIdentity;
        const file_keyring = try node.registry.keyringPath(a, io, .{ .bytes = plan.primary_policy });
        defer a.free(file_keyring);
        var disk: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = file_keyring };
        var field_keys: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = fields };
        const file_id = try disk.idByFingerprintAlloc(a, wrapping.file);
        defer a.free(file_id);
        const field_id = try field_keys.idByFingerprintAlloc(a, wrapping.field);
        defer a.free(field_id);
        try intent.requireWrappingKeys(file_id, field_id);
        const rotation: CohortRotation = .{
            .ticket = ticket.file,
            .sequence = intent.sequence,
            .file_key_id = file_id,
            .field_key_id = field_id,
            .catalog = catalog,
            .context = context,
        };
        if (self.publishCohortRotation(a, io, node, secret, input, rotation)) |destination| {
            a.free(destination);
        } else |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        }
        return try self.verifyCohortRotation(a, io, node, secret, .{
            .cut = input.cut,
            .manifest_sha256 = manifest_sha256,
        }, input.hard_state, input.transfer, rotation);
    }

    /// Prepare a durable rotation generation with a primary resealed under
    /// the reserved wrappers, its matching projection, and an encrypted WAL.
    /// The caller owns the returned path for later verification and selection.
    pub fn publishCohortRotation(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, operator_secret: []const u8, input: CohortGenerationInput, rotation: CohortRotation) ![]u8 {
        try rotation.context.ensureActive();
        if (input.sealed_manifest.len == 0 or input.sealed_manifest.len > @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes)
            return error.InvalidManagedApplyIdentity;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(input.sealed_manifest, &digest, .{});
        const destination = try node.cohortRotationPath(a, .{ .cut = input.cut, .manifest_sha256 = digest }, rotation.sequence);
        errdefer a.free(destination);
        try self.publishCohortCandidate(a, io, node, operator_secret, destination, input, .{ .rotation = rotation });
        return destination;
    }

    fn publishCohortCandidate(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, operator_secret: []const u8, destination: []const u8, input: CohortGenerationInput, wrapping: CohortCandidateWrapping) !void {
        const expected = input.cut;
        const transfer = input.transfer;
        const group = self.placement.record.group_id;
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        const cohort = self.cohort orelse return error.InvalidManagedApplyIdentity;
        if (expected.group != group or node.node_id != self.placement.record.local_node_id or node.store_id != self.placement.store_id or
            !std.mem.eql(u8, &scope.cohort_digest, &expected.cohort) or
            std.mem.indexOfScalar(u64, cohort.voters, expected.donor) == null or expected.index < input.hard_state.commit_index)
            return error.InvalidManagedApplyIdentity;
        const primary = self.row_owner orelse return error.InvalidManagedApplyIdentity;
        var transfer_keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = transfer_keyring.provider() };
        const admitted = try authority.openCohortManifest(a, expected, input.sealed_manifest);
        const wrapping_key_id = switch (wrapping) {
            .ordinary => null,
            .inherited => if (self.wal.snapshot_keyring) |keys| keys.wrapping_key_id else null,
            .rotation => |rotation| rotation.file_key_id,
        };

        var keys = try ReplicaKeys.resolve(a, io, node, self.placement);
        defer keys.deinit(a);
        const parent = std.fs.path.dirname(destination) orelse return error.InvalidManagedApplyIdentity;
        try fs_paths.createDirPathPortable(io, parent);
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(parent) orelse ".");
        const lifecycle = local.storage_db_generation_lifecycle;
        var transition = try lifecycle.beginProcessExclusiveWithIo(destination, io);
        defer transition.deinit();
        try transition.reconcilePublished();
        if (std.Io.Dir.cwd().statFile(io, destination, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;
        var stage = try transition.beginStaging();
        defer stage.deinit();
        const primary_path = try std.fs.path.join(a, &.{ stage.path(), "primary.aflite" });
        defer a.free(primary_path);
        switch (wrapping) {
            .ordinary => try primary.stageCheckpoint(operator_secret, primary_path, input.primary_path, admitted, transfer),
            .inherited => |digest| try primary.stageCheckpointWithPolicy(operator_secret, primary_path, input.primary_path, admitted, transfer, digest),
            .rotation => |request| try node.stageManagedFileRotation(a, io, primary, request.ticket, operator_secret, request.catalog, request.context, .{
                .sequence = request.sequence,
                .cut = expected,
                .sealed_manifest = input.sealed_manifest,
                .primary_path = input.primary_path,
                .destination = primary_path,
                .transfer_keys = transfer,
                .file_key_id = request.file_key_id,
                .field_key_id = request.field_key_id,
            }),
        }
        try self.stageCohortPersistence(a, io, node, stage.path(), &keys, cohort.voters, input, authority, admitted, admitted, wrapping_key_id);
        if (try stage.publishNew() != .durable) return error.GenerationDurabilityUncertain;
    }

    /// The owner and approved checkpoint decide which roster verifies
    /// inherited decoder receipts. A conversion can preserve them only
    /// while the source and destination carry identical decoder evidence.
    fn stageCohortPersistence(
        self: *Replica,
        a: std.mem.Allocator,
        io: std.Io,
        node: Node,
        root: []const u8,
        keys: *const ReplicaKeys,
        voters: []u64,
        input: CohortGenerationInput,
        authority: checkpoint_wire.Authority,
        admitted: checkpoint_wire.CohortManifest,
        evidence: checkpoint_wire.CohortManifest,
        wrapping_key_id: ?[]const u8,
    ) !void {
        const expected = input.cut;
        const group = expected.group;
        const transfer = input.transfer;
        if (!std.meta.eql(evidence.decoder, admitted.decoder) or !std.meta.eql(evidence.primary_receipt, admitted.primary_receipt))
            return error.InvalidManagedApplyIdentity;
        const apply_root = try std.fs.path.join(a, &.{ root, "managed-apply" });
        defer a.free(apply_root);
        {
            const cfg: apply.RaftApplyStoreConfig = if (linked)
                .{ .root_dir = apply_root, .context = node.storage_context, .wrapping_key_id = wrapping_key_id }
            else
                .{ .root_dir = apply_root, .io = io, .wrapping_key_id = wrapping_key_id };
            var candidate = try apply.RaftApplyStore.initManagedKeyringWithSnapshot(a, cfg, group, keys.apply_scope, keys.wal.keyring_path, transfer);
            defer candidate.deinit();
            const cut: OrderedApplyReceipt = .{ .term = expected.term, .index = expected.index };
            try candidate.stageCohortProjection(a, group, cut, input.projection_path, admitted.projection.bytes, admitted.projection.sha256);
            try self.requireCheckpointDecoderStateFrom(&candidate, a, admitted.decoder, evidence);
            const watermark = (try candidate.latestBatch(group)) orelse return error.InvalidManagedApplyIdentity;
            if (watermark.commit_index != expected.index or watermark.last_entry_term != expected.term) return error.InvalidManagedApplyIdentity;
        }
        {
            const dir = try std.Io.Dir.cwd().openDir(io, root, .{});
            defer dir.close(io);
            try dir.writeFile(io, .{ .sub_path = "cohort.manifest", .data = input.sealed_manifest, .flags = .{ .exclusive = true } });
        }
        var inputs = try authority.openCohortFiles(a, io, expected, input.sealed_manifest, input.projection_path, input.primary_path);
        defer inputs.deinit(io);
        try seedCohortWal(a, keys, voters, root, expected, input.hard_state, .{ .io = io, .files = inputs, .sealed_manifest = input.sealed_manifest }, wrapping_key_id);
    }

    /// The replacement coordinator obtains these fields independently from
    /// its catalog cut and the local storage policy. The seal is the agreed
    /// output of the surviving donor's authenticated checkpoint conversion.
    pub const SuccessorInstall = struct {
        floor: learner.Floor,
        current: replacement_proof.Current,
        source_manifest: []const u8,
        converted: replacement_proof.Seal,
        placement: managed_file.Placement,
        ticket: managed_file.Ticket,
        offer: managed_file.ReservationOffer,
        wrapping_sha256: [32]u8,
        wrapping_key_refs: managed_file.RotationWrappingKeyRefs,
        operator_secret: []const u8,
        field_keyring_path: []const u8,

        fn authorization(self: *const SuccessorInstall) IncomingAuthorization {
            return .{
                .replacement = self.current.replacement(),
                .offer = self.offer,
                .wrapping_sha256 = self.wrapping_sha256,
                .wrapping_key_refs = self.wrapping_key_refs,
                .converted = self.converted,
            };
        }

        fn selection(self: *const SuccessorInstall) CohortSelection {
            return .{ .cut = self.converted.cut, .manifest_sha256 = self.converted.manifest_sha256 };
        }

        fn requireLocal(self: *const SuccessorInstall, node: Node, slot: *const membership.Admission) !void {
            const actual = self.placement;
            const plan = self.ticket.entry.plan;
            if (slot.owner.node != node.node_id or actual.identity.node_id != node.node_id or actual.identity.store_id != node.store_id or
                actual.replica_id != slot.owner.replica or actual.replica_id != plan.replica_id or
                actual.reporter_incarnation != self.ticket.reporter or
                actual.root_generation != try local.storage_db_root_signing_identity.attestedRootGeneration(ManagedFileOwnerRef.root_selection) or
                !std.meta.eql(actual.identity, plan.identity) or !std.meta.eql(actual.group, plan.group) or
                (slot.owner.node == slot.incoming.node_id and !std.meta.eql(actual.identity, slot.incoming)))
                return error.PlacementIdentityMismatch;
            if (self.current.target) |target| if (!std.meta.eql(target.converted, self.converted)) return error.CheckpointActivationChanged;
        }
    };

    fn successorPath(a: std.mem.Allocator, node: Node, seal: replacement_proof.Seal, plan: managed_file.Plan) ![]u8 {
        var name: [160]u8 = undefined;
        return std.fs.path.join(a, &.{ node.replica_root_dir, successor_parent, try successorName(&name, seal, plan) });
    }

    /// Hold the admission fence and quiesce this membership owner. The same
    /// path handles incoming voters and survivors, whose new tickets also
    /// require fresh file identities. A missing transfer means verify-only.
    pub fn installSuccessor(
        self: *Replica,
        a: std.mem.Allocator,
        io: std.Io,
        node: Node,
        status: raft.Status,
        request: *const SuccessorInstall,
        converted: ?*const checkpoint_conversion.Converted,
    ) !replacement_files.Installation {
        const slot = self.membership_slot orelse return error.PlacementNotReady;
        try slot.requireMounted(&self.wal, self.placement);
        try request.requireLocal(node, slot);
        const approval = request.authorization();
        try request.floor.require(approval.replacement);
        const prepared = try approval.requireReservation(a, request.ticket);
        try slot.requirePrepared(&prepared);
        _ = try replacement_proof.requireMountedReplacement(a, request.current, &self.wal, status, slot.owner);
        const cut = request.converted.cut;
        if (cut.index < request.current.membership.exit_index or cut.index > status.applied_index or
            !try self.wal.confirmsCommit(cut.index, cut.term)) return error.MembershipEntryUnavailable;
        // There can only be elections between the converted cut and a
        // refreshed ballot. Never truncate a committed no-op or local vote.
        const tail = try self.wal.managedMembershipSuffix(status, slot.owner, cut.index, cut.term);
        for (tail) |entry| if (entry.entry_type != .normal or entry.data.len != 0) return error.CheckpointActivationChanged;

        var transfer = try node.snapshot_registry.resolve(a, io, self.placement.policy_id, request.placement.group);
        defer transfer.deinit(a);
        const snapshot_keys: policy.SnapshotKeyring = .{ .scope = transfer.scope, .keyring_path = transfer.keyring_path };
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const previous = try authority.openCohortManifest(a, prepared.cut, request.source_manifest);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(request.source_manifest, &digest, .{});
        if (!std.meta.eql(digest, request.current.sealed.manifest_sha256)) return error.CheckpointActivationChanged;
        const original = self.row_owner orelse return error.InvalidManagedApplyIdentity;
        try requireCohortPrimaryReceipt(previous.primary_receipt, try original.appliedReceipt());
        try self.requireCheckpointDecoderStateFrom(&self.projection, a, previous.decoder, previous);
        const path = try successorPath(a, node, request.converted, request.ticket.entry.plan);
        defer a.free(path);
        const parent = std.fs.path.dirname(path).?;
        if (converted) |files| {
            try fs_paths.createDirPathPortable(io, parent);
            try fs_paths.syncDirPortable(io, node.replica_root_dir);
            if (!try hasPath(io, node.replica_root_dir, successor_parent, .directory)) return error.InvalidReplicaState;
            var transition = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(path, io);
            defer transition.deinit();
            try transition.reconcilePublished();
            if (!try hasPath(io, parent, std.fs.path.basename(path), .directory)) {
                var verified = try files.reopen(a, io, authority, request.selection());
                defer verified.deinit(io);
                var stage = try transition.beginStaging();
                defer stage.deinit();
                try stage.validatePath(stage.path());
                try node.stageIncomingPrimary(a, io, .{
                    .authorization = &approval,
                    .ticket = request.ticket,
                    .operator_secret = request.operator_secret,
                    .field_keyring_path = request.field_keyring_path,
                    .sealed_manifest = files.sealed_manifest,
                    .primary_path = files.primary_path,
                    .projection_path = files.projection_path,
                }, stage.path());
                var keys = try ReplicaKeys.resolve(a, io, node, self.placement);
                defer keys.deinit(a);
                const ids = try approval.resolveWrapping(a, io, keys.wal.keyring_path, request.field_keyring_path);
                defer a.free(ids.file);
                defer a.free(ids.field);
                var at_cut = status.hard;
                at_cut.commit_index = cut.index;
                // Snapshot membership comes from the witnessed stable exit.
                // The membership WAL and its joint witness remain untouched.
                try self.stageCohortPersistence(a, io, node, stage.path(), &keys, self.wal.store.conf_state.voters, .{
                    .projection_path = files.projection_path,
                    .primary_path = files.primary_path,
                    .cut = cut,
                    .hard_state = at_cut,
                    .sealed_manifest = files.sealed_manifest,
                    .transfer = snapshot_keys,
                }, authority, verified.manifest, previous, ids.file);
                try request.floor.require(approval.replacement);
                if (try stage.publishNew() != .durable) return error.GenerationDurabilityUncertain;
            }
        }

        if (!try hasPath(io, node.replica_root_dir, successor_parent, .directory) or
            !try hasPath(io, parent, std.fs.path.basename(path), .directory)) return error.MembershipEntryUnavailable;
        var lease = (try local.storage_db_generation_lifecycle.acquirePublishedGenerationReadWithIo(a, path, io)) orelse return error.InvalidReplicaState;
        defer lease.deinit();
        try fs_paths.syncDirPortable(io, parent);
        const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
        defer dir.close(io);
        const sealed = try dir.readFileAlloc(io, "cohort.manifest", a, .limited(@import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes));
        defer a.free(sealed);
        const manifest = try authority.openCohortManifest(a, cut, sealed);
        std.crypto.hash.sha2.Sha256.hash(sealed, &digest, .{});
        if (!std.meta.eql(digest, request.converted.manifest_sha256) or !std.meta.eql(previous.decoder, manifest.decoder) or
            !std.meta.eql(previous.primary_receipt, manifest.primary_receipt)) return error.CheckpointActivationChanged;
        const primary = try openIncomingPrimary(a, io, node, path, request.ticket, request.operator_secret, request.field_keyring_path, &approval);
        defer primary.deinit();
        try requireCohortPrimaryReceipt(manifest.primary_receipt, try primary.appliedReceipt());
        var candidate = try reopenCheckpointOwners(a, io, node, self.placement, path, snapshot_keys, null);
        defer candidate.deinit();
        const receipt = try candidate.wal.publishedSnapshotReceipt(.{ .index = cut.index, .term = cut.term });
        if (!std.meta.eql(receipt.manifest_digest, digest) or receipt.manifest_len != sealed.len or
            receipt.payload_len != manifest.primary.bytes + manifest.projection.bytes or
            !candidate.wal.store.snapshot_state.metadata.conf_state.eql(self.wal.store.conf_state) or
            !candidate.wal.store.conf_state.eql(self.wal.store.conf_state)) return error.InvalidManagedApplyIdentity;
        try self.requireCheckpointDecoderStateFrom(&candidate.projection, a, manifest.decoder, previous);
        try candidate.catchUpSuccessor(a, cut, status.hard, tail);
        try request.floor.require(approval.replacement);
        const ack = try primary.selectedAcknowledgment(a, node, request.ticket, request.operator_secret);
        try ack.verifyEnrollment(&prepared.keys[@intCast(slot.owner.replica - 1)]);
        const registration = try std.json.Stringify.valueAlloc(a, request.placement.identity, .{});
        defer a.free(registration);
        const plan = request.ticket.entry.plan;
        _ = try ack.verify(a, request.placement, registration, plan.policy_id, plan.policy_digest, plan.expected);
        try request.floor.require(approval.replacement);
        return .{ .placement = request.placement, .offer = request.offer, .installed = ack, .wrapping_sha256 = request.wrapping_sha256 };
    }

    /// A crash may separate durable entries, projected watermarks and the
    /// applied cursor. Only extend a prefix of the *actual* committed tail.
    fn catchUpSuccessor(self: *Replica, a: std.mem.Allocator, cut: checkpoint_wire.CohortCut, hard: raft.HardState, tail: []const raft.Entry) !void {
        const wal = &self.wal;
        const state = wal.store.hard_state;
        const completed = wal.durableCompletedAppliedIndex();
        const retained = wal.store.entries_state.items;
        const projected = try self.projection.latestBatch(cut.group) orelse return error.InvalidManagedApplyIdentity;
        if (wal.store.compactedIndex() != cut.index or completed < cut.index or completed > state.commit_index or
            projected.commit_index < completed or projected.commit_index > state.commit_index or
            projected.last_entry_index != projected.commit_index or projected.last_entry_term != try wal.store.storage().term(projected.commit_index) or
            retained.len > tail.len or state.commit_index != cut.index + retained.len or
            hard.commit_index != cut.index + tail.len or state.current_term > hard.current_term or
            (state.current_term == hard.current_term and state.voted_for != null and state.voted_for != hard.voted_for))
            return error.MembershipEntryUnavailable;
        for (retained, tail[0..retained.len]) |entry, expected| {
            if (entry.index != expected.index or entry.term != expected.term or entry.entry_type != .normal or entry.data.len != 0)
                return error.CheckpointActivationChanged;
        }
        if (!state.eql(hard)) try wal.groupStorage().persistReady(cut.group, .{
            .hard_state = hard,
            .entries = tail[retained.len..],
        });
        var offset: usize = @intCast(projected.commit_index - cut.index);
        while (offset < tail.len) {
            const end = offset + @min(tail.len - offset, 128);
            const entries = try raft_entries.encodeCommittedEntries(a, tail[offset..end]);
            defer a.free(entries);
            try self.applyProjection(.{ .group_id = cut.group, .commit_index = tail[end - 1].index, .entries_bytes = entries });
            offset = end;
        }
        if (completed != hard.commit_index) try wal.setAppliedIndex(hard.commit_index);
        try wal.flushForShutdown();
        if (!wal.store.hard_state.eql(hard) or wal.durableCompletedAppliedIndex() != hard.commit_index or
            wal.durable_last_index != hard.commit_index) return error.MembershipEntryUnavailable;
    }

    /// Reopen the local installation after metadata has fixed *all* file
    /// identities. An earlier installation acknowledgment is insufficient.
    pub fn approveSuccessor(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, status: raft.Status, request: *const SuccessorInstall, decision: replacement_proof.Decision, recipients: []const replacement_proof.Recipient) !checkpoint_activation.Approval {
        try decision.validate(a, request.current);
        const installation = try self.installSuccessor(a, io, node, status, request, null);
        const slot = self.membership_slot orelse return error.PlacementNotReady;
        const message = try decision.mountedMessage(a, request.current, &self.wal, status, slot.owner, recipients, .{
            .selected = request.selection(),
            .recipient = installation.recipient(),
        });
        var root = try node.matchingRoot(a, io, request.ticket);
        defer std.crypto.secureZero(u8, &root.seed);
        const signer: @import("../raft/transport/managed_checkpoint_signer.zig").Owner = .{
            .incarnation = root.root_incarnation,
            .classical_public_key = root.public_key,
        };
        const voter = request.current.voters[@intCast(slot.owner.replica - 1)];
        const result: checkpoint_activation.Approval = .{
            .classical = try root.sign(&message),
            .pq = try signer.sign(a, io, node.replica_root_dir, voter.pq_key_id, &message, .raft_checkpoint_policy_activation),
        };
        _ = try decision.verifyApproval(request.current, voter.node, &result);
        try request.floor.require(request.current.replacement());
        return result;
    }

    /// Supply authenticated history in ascending order through the current
    /// metadata publication. The last archive and file plan are paired by
    /// managed_successor_archive.read. Refresh the signed bootstrap request
    /// independently, even on a retry after the local selector was written.
    pub const SuccessorPublication = struct {
        floor: learner.Floor,
        history: []const decoder_lineage.Archive,
        files: *const replacement_files.Plan,
        ticket: managed_file.BootstrapTicket,
        request: managed_file.TicketRequest,
        operator_secret: []const u8,
        field_keyring_path: []const u8,
        grant_secret: ?[]const u8,

        fn requireCurrent(self: *const SuccessorPublication) !void {
            try self.ticket.requireOrdinary();
            if (self.history.len == 0) return error.IncompleteCheckpointActivation;
            const expected = self.history[self.history.len - 1].anchors.published;
            const active = self.floor.observed orelse return error.CheckpointProofDowngrade;
            const plan = self.ticket.file.entry.plan;
            _ = try active.encode();
            if (active.scope.data_group != plan.group.group_id or
                !std.meta.eql(active.scope.metadata_incarnation, plan.group.metadata_incarnation))
                return error.CheckpointActivationChanged;
            try self.floor.retained.observe(active.revision);
            if (!std.meta.eql(expected, active) or !std.meta.eql(active.cohort, plan.cohort_digest orelse return error.CheckpointActivationChanged))
                return error.CheckpointActivationChanged;
        }

        /// Replay the hybrid activation with the original reporters. The
        /// current reporter can differ after a process restart.
        fn requirePublished(a: std.mem.Allocator, archive: *const decoder_lineage.Archive, files: *const replacement_files.Plan, ticket: managed_file.Ticket, request: managed_file.TicketRequest, voters: []checkpoint_activation.Voter) !replacement_proof.Current {
            const anchors = archive.anchors;
            const n = anchors.next.replicas.len;
            const plan = ticket.entry.plan;
            if (files.slots.len != n or files.recipients.len != n or voters.len != n or
                plan.replica_id == 0 or plan.replica_id > n or ticket.entry.installed == null)
                return error.IncompleteCheckpointActivation;
            try replacement_history.verify(a, archive.record, anchors);
            const decision = (try replacement_history.decode(archive.record)).decision;
            const local_index: usize = @intCast(plan.replica_id - 1);
            try request.verifyPq(.bootstrap, &anchors.next_keys[local_index]);
            for (files.slots, anchors.next.replicas, voters, files.recipients, 0..) |*slot, *member, *voter, *recipient, i| {
                const next = try managed_file.validateStored(a, plan.group.metadata_group_id, slot.next.key, slot.next.value);
                const ack = if (next.installed) |*value| value else return error.IncompleteCheckpointActivation;
                if (next.rotation != null or next.previous_selection != null or
                    next.plan.replica_id != i + 1 or !std.meta.eql(next.plan.identity, member.identity) or
                    !std.meta.eql(next.plan.cohort_digest, plan.cohort_digest) or !std.meta.eql(next.plan.group, plan.group) or
                    !std.meta.eql(ack.file.file_id, recipient.file_id) or !std.meta.eql(ack.file.installedDigest(), recipient.installed_digest) or
                    ack.root.root_generation != recipient.root_generation) return error.CheckpointActivationChanged;
                const identity = member.identity;
                voter.* = .{
                    .node = identity.node_id,
                    .store = identity.store_id,
                    .physical_root = identity.root_incarnation,
                    .reporter = ack.root.reporter_incarnation,
                    .classical_key = identity.public_key,
                    .pq_key_id = member.activation_key_id,
                };
                if (i == local_index) {
                    ticket.entry.requireRetainedInstallation(&next, &anchors.next_keys[i]) catch |err| switch (err) {
                        error.CheckpointActivationChanged => return error.StoreRootEnrollmentChanged,
                        else => return err,
                    };
                }
            }
            const target = try replacement_proof.Target.init(decision.target.converted, voters, files.recipients);
            if (!std.meta.eql(target, decision.target)) return error.CheckpointActivationChanged;
            const result: replacement_proof.Current = .{
                .predecessor = anchors.predecessor,
                .authorized_revision = decision.authorized_revision,
                .sealed = decision.sealed,
                .membership = decision.membership,
                .target = target,
                .previous = anchors.previous,
                .successor = anchors.next,
                .voters = voters,
                .keys = anchors.next_keys,
                .catalog_revision = anchors.approved.catalog_revision,
            };
            try decision.validate(a, result);
            return result;
        }
    };

    /// Quiesce and close the membership host before taking the publication
    /// lock. A crash can leave the verified generation in either namespace.
    /// The selector is the sole publication point. Neither prior WAL nor
    /// predecessor files are removed here.
    pub fn openPublishedSuccessor(a: std.mem.Allocator, io: std.Io, node: Node, publication: *const SuccessorPublication) !Replica {
        try publication.requireCurrent();
        const n = publication.files.slots.len;
        if (n < 2 or n > @import("../metadata/managed_replica_cohort.zig").max_replicas) return error.IncompleteCheckpointActivation;
        const voters = try a.alloc(checkpoint_activation.Voter, n);
        defer a.free(voters);
        const archive = &publication.history[publication.history.len - 1];
        const current = try SuccessorPublication.requirePublished(a, archive, publication.files, publication.ticket.file, publication.request, voters);
        const prepared = try current.replacement().prepare(a);
        const ticket = publication.ticket;
        const plan = ticket.file.entry.plan;
        const group = plan.group.group_id;
        const index: usize = @intCast(plan.replica_id - 1);
        const incoming = prepared.before[index] != prepared.after[index];
        const history = try OwnerHistory.verified(publication.history, publication.files, &ticket);
        try history.requireTicket(a, &ticket.file);
        if (ticket.file.entry.rotation) |*state| {
            if (state.cutover != null and state.request.confirm_selection and state.completion != .selected)
                return error.ReadUnavailable;
        }
        if (publication.files.replacement_slot == 0 or publication.files.replacement_slot > n or
            prepared.before[publication.files.replacement_slot - 1] == prepared.after[publication.files.replacement_slot - 1])
            return error.CheckpointActivationChanged;
        const target = current.target.?.converted;
        const converted: CohortSelection = .{ .cut = target.cut, .manifest_sha256 = target.manifest_sha256 };
        const rotated = ticket.file.entry.rotation != null or ticket.file.entry.previous_selection != null;
        const admission = try admitBootstrapTicket(a, io, node, ticket, publication.request);
        defer admission.deinit();
        if (!std.mem.eql(u64, admission.cohort.voters, prepared.after[0..prepared.count]) or
            !std.fs.path.isAbsolute(node.replica_root_dir)) return error.PlacementIdentityMismatch;

        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, group, node.node_id);
        defer layout.deinit(a);
        const lock = try lockLocalPublication(a, io, node, layout);
        defer lock.close(io);
        if (!try hasPath(io, std.fs.path.dirname(layout.root_dir).?, std.fs.path.basename(layout.root_dir), .directory)) {
            if (rotated) return error.InvalidManagedApplyIdentity;
            if (!incoming or !try hasIncomingGeneration(io, node, group)) return error.MembershipEntryUnavailable;
            try std.Io.Dir.cwd().createDir(io, layout.root_dir, .default_dir);
        }
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(layout.root_dir).?);
        const selector_lock = try Node.lockCohortSelection(a, io, layout.root_dir);
        defer selector_lock.close(io);
        const dir = try std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false });
        defer dir.close(io);
        var prior_selection: ?CohortSelection = null;
        const selected = node.readCohortSelection(a, io, plan) catch |err| previous: {
            if (err != error.CorruptInput or incoming or rotated) return err;
            const old = publication.files.slots[index].previous;
            const entry = try managed_file.validateStored(a, plan.group.metadata_group_id, old.key, old.value);
            if (!std.meta.eql(entry.plan.identity, current.previous.replicas[index].identity) or
                !std.meta.eql(entry.plan.group, plan.group) or entry.plan.replica_id != plan.replica_id or
                !std.meta.eql(entry.plan.cohort_digest, @as(?[32]u8, current.predecessor.cohort))) return error.CheckpointActivationChanged;
            const prior = (try node.readCohortSelection(a, io, entry.plan)) orelse return error.InvalidManagedApplyIdentity;
            try requireCommittedRotation(entry, prior);
            if (prior.cut.index > current.sealed.cut.index) return error.CheckpointActivationChanged;
            prior_selection = prior;
            break :previous null;
        };
        const selection = selected orelse converted;
        if (selected == null) {
            // A rotation presupposes an already published successor. Never
            // reconstruct a lost current selector from either older namespace.
            if (rotated) return error.InvalidManagedApplyIdentity;
            const pending = try successorPath(a, node, target, plan);
            defer a.free(pending);
            const destination = try node.cohortGenerationPath(a, selection);
            defer a.free(destination);
            try publication.requireCurrent();
            try promoteSuccessor(io, node, layout.root_dir, pending, destination);
        }

        // The network, query router and file grants have no access to this
        // handle until the last floor check and durable selector replacement.
        try history.requireSelected(ticket.file.entry, selection);
        var candidate = try openAuthorizedCheckpoint(a, io, node, ticket, publication.request, publication.operator_secret, publication.field_keyring_path, publication.grant_secret, selection, null, &history);
        errdefer candidate.deinit();
        const lineage = candidate.decoder_history orelse return error.InvalidManagedApplyIdentity;
        if (!std.meta.eql(lineage.published, publication.floor.observed.?) or !std.meta.eql(lineage.converted, target) or
            lineage.generation != current.membership.generation) return error.CheckpointActivationChanged;
        const ballot = publication.history[publication.history.len - 1].anchors.approved;
        const stable: raft.ConfState = .{ .voters = admission.cohort.voters };
        if (candidate.wal.store.hard_state.current_term < ballot.leader_term or
            !candidate.wal.store.conf_state.eql(stable)) return error.MembershipEntryUnavailable;
        if (selected == null) {
            const prior_root = if (incoming) try incomingPath(a, node, group) else if (prior_selection) |prior|
                try node.selectedCohortPath(a, prior)
            else
                try a.dupe(u8, layout.root_dir);
            defer a.free(prior_root);
            if (incoming and !try hasIncomingGeneration(io, node, group)) return error.MembershipEntryUnavailable;
            try candidate.requirePriorExit(a, io, node, prior_root, current, &prepared, index);
            if (prior_selection != null) try retainSelector(a, io, dir, layout.root_dir, current.predecessor.cohort);
            try publication.requireCurrent();
            try node.publishCohortSelectionRecord(a, io, plan, dir, layout.root_dir, .init(selection, null), null);
        } else try fs_paths.syncDirPortable(io, layout.root_dir);
        try publication.requireCurrent();
        return candidate;
    }

    /// The old host is stopped. Re-open its encrypted journal without
    /// creating anything and compare the actual joint witness, stable exit,
    /// term, vote and all post-checkpoint election entries with the candidate.
    fn requirePriorExit(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, root: []const u8, current: replacement_proof.Current, prepared: *const replacement_proof.Prepared, index: usize) !void {
        const target = current.target.?.converted;
        const cut = target.cut;
        const source = current.sealed.cut;
        const owner: storage.WalReplicaState.PlacementOwner = .{ .node = node.node_id, .replica = index + 1, .generation = prepared.generation, .group_id = cut.group };
        var keys = try ReplicaKeys.resolve(a, io, node, self.placement);
        defer keys.deinit(a);
        const log = try std.fs.path.join(a, &.{ root, "raft-log" });
        defer a.free(log);
        const snapshots = try std.fs.path.join(a, &.{ root, "snapshots" });
        defer a.free(snapshots);
        var prior = try storage.WalReplicaState.init(a, .{ .root_dir = root, .log_dir = log, .snapshot_dir = snapshots }, .{
            .wal = try keys.walOptions(.recover, null),
            .managed_row_log = true,
        });
        defer prior.deinit();
        const member = for (prepared.before[0..prepared.count], prepared.after[0..prepared.count], 0..) |before, after, i| {
            if (before != after) break current.successor.replicas[i].identity;
        } else return error.CheckpointActivationChanged;
        const slot = try membership.Admission.create(a, .{
            .prepared = prepared,
            .owner = owner,
            .authorized_revision = current.authorized_revision,
            .incoming = member,
        }, self.placement, prepared.before[0..prepared.count], source.cohort);
        defer slot.destroy();
        try slot.requireStartup(&prior);
        const hard = prior.store.hard_state;
        if (prior.durableCompletedAppliedIndex() != hard.commit_index or prior.durable_last_index != hard.commit_index or
            hard.commit_index < cut.index or !try prior.confirmsCommit(cut.index, cut.term) or
            self.wal.store.compactedIndex() != cut.index or !self.wal.store.hard_state.eql(hard) or
            self.wal.durableCompletedAppliedIndex() != hard.commit_index or self.wal.durable_last_index != hard.commit_index or
            !self.wal.store.conf_state.eql(prior.store.conf_state) or prior.managed_joint == null)
            return error.MembershipEntryUnavailable;
        const entries = prior.store.entries_state.items;
        var count: usize = 0;
        for (entries) |entry| {
            if (entry.index <= source.index or entry.entry_type != .conf_change_v2) continue;
            count += 1;
            if ((count == 2 and (entry.index != current.membership.joint_index or entry.term != current.membership.joint_term)) or
                (count == 3 and (entry.index != current.membership.exit_index or entry.term != current.membership.exit_term)))
                return error.CheckpointActivationChanged;
        }
        const suffix = self.wal.store.entries_state.items;
        if (count != 3 or suffix.len != hard.commit_index - cut.index or suffix.len > entries.len)
            return error.MembershipEntryUnavailable;
        for (entries[entries.len - suffix.len ..], suffix) |original, entry| {
            if (entry.index != original.index or entry.term != original.term or entry.entry_type != .normal or entry.data.len != 0)
                return error.CheckpointActivationChanged;
        }
    }

    fn promoteSuccessor(io: std.Io, node: Node, root: []const u8, pending: []const u8, destination: []const u8) !void {
        const cwd = std.Io.Dir.cwd();
        if (!try hasPath(io, node.replica_root_dir, successor_parent, .directory)) return error.MembershipEntryUnavailable;
        const new_parent = std.fs.path.dirname(destination).?;
        if (!try hasPath(io, root, std.fs.path.basename(new_parent), .directory)) try cwd.createDir(io, new_parent, .default_dir);
        try fs_paths.syncDirPortable(io, root);
        var from = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(pending, io);
        defer from.deinit();
        try from.reconcilePublished();
        var to = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(destination, io);
        defer to.deinit();
        try to.reconcilePublished();
        const old_parent = std.fs.path.dirname(pending).?;
        const source_exists = try hasPath(io, old_parent, std.fs.path.basename(pending), .directory);
        const target_exists = try hasPath(io, new_parent, std.fs.path.basename(destination), .directory);
        if (source_exists == target_exists) return error.MembershipEntryUnavailable;
        if (source_exists) try cwd.renamePreserve(pending, cwd, destination, io);
        // Retry both barriers if a process died just after the rename.
        try fs_paths.syncDirPortable(io, new_parent);
        try fs_paths.syncDirPortable(io, old_parent);
    }

    /// Preserve the exact predecessor ciphertext before changing its AAD.
    /// An interrupted write never replaces the active or retained selector.
    fn retainSelector(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, root: []const u8, cohort: [32]u8) !void {
        var buffer: [128]u8 = undefined;
        const name = try std.fmt.bufPrint(&buffer, "cohort-previous-{x}.afse", .{&cohort});
        const encoded = try dir.readFileAlloc(io, Node.cohort_selection_name, a, .limited(cohort_selection.max_bytes));
        defer a.free(encoded);
        if (try hasPath(io, root, name, .file)) {
            const prior = try dir.readFileAlloc(io, name, a, .limited(cohort_selection.max_bytes));
            defer a.free(prior);
            if (!std.mem.eql(u8, prior, encoded)) return error.CheckpointActivationChanged;
        } else {
            try Node.writeSelectorBytes(a, io, dir, name, encoded, true);
        }
        try fs_paths.syncDirPortable(io, root);
    }

    const learner = @import("managed_learner.zig");

    /// Re-read the replacement, enrolled file ticket and checkpoint policy
    /// under the metadata owner's admission fence for each publication and
    /// restart. The optional applied floor is the last independently known
    /// durable barrier for this physical owner, never a donor's latest index.
    pub const IncomingMount = struct {
        authority: learner.Floor,
        owner: storage.WalReplicaState.PlacementOwner,
        authorization: *const IncomingAuthorization,
        ticket: managed_file.Ticket,
        operator_secret: []const u8,
        field_keyring_path: []const u8,
        history: []const decoder_lineage.Archive = &.{},
        applied_floor: ?OrderedApplyReceipt = null,

        pub fn require(self: *const IncomingMount, a: std.mem.Allocator, placement: StoragePlacement) !replacement_proof.Prepared {
            try placement.requireStorageOnly();
            const scope = self.authorization.replacement.predecessor.scope;
            if (scope.data_group != placement.record.group_id or
                !std.meta.eql(scope.metadata_incarnation, placement.authority.metadata_incarnation)) return error.PlacementIdentityMismatch;
            try self.authority.require(self.authorization.replacement);
            const prepared = try self.authorization.prepare(a, self.ticket);
            const owner = self.owner;
            const file = self.ticket.entry.plan;
            const record = placement.record;
            if (placement.serving_state != .bootstrapping or owner.group_id != record.group_id or owner.group_id != prepared.cut.group or
                owner.replica != record.replica_id or owner.replica != file.replica_id or owner.node != record.local_node_id or
                owner.node != file.identity.node_id or owner.generation != prepared.generation or
                record.metadata_version != self.authorization.replacement.previous.scope.transition_generation or
                placement.store_id != file.identity.store_id or placement.root_incarnation != file.identity.root_incarnation or
                placement.authority.metadata_group_id != file.group.metadata_group_id or
                !std.meta.eql(placement.authority.metadata_incarnation, file.group.metadata_incarnation) or
                !std.meta.eql(placement.policy_id.bytes, file.primary_policy) or !std.meta.eql(placement.namespace, file.group.namespace))
                return error.PlacementIdentityMismatch;
            return prepared;
        }

        fn requireApplied(self: *const IncomingMount, candidate: *Replica) !void {
            const wal = &candidate.wal;
            const completed = wal.durableCompletedAppliedIndex();
            const cut = self.authorization.replacement.sealed.cut;
            if (wal.store.compactedIndex() != cut.index or completed <= cut.index or
                wal.store.snapshot_state.metadata.term != cut.term or wal.store.snapshot_state.metadata.index != cut.index)
                return error.MembershipEntryUnavailable;
            // requireStartup has validated the canonical ordering, operation,
            // generation, configuration and joint witness. A Ready containing
            // only the *pending* first change is never a published learner.
            const admitted = for (wal.store.entries_state.items) |entry| {
                if (entry.entry_type == .conf_change_v2) break entry.index;
            } else return error.MembershipEntryUnavailable;
            if (admitted > completed) return error.MembershipEntryUnavailable;
            const projected = try candidate.projection.latestBatch(cut.group) orelse return error.MembershipEntryUnavailable;
            if (projected.commit_index < completed or projected.commit_index > wal.store.hard_state.commit_index)
                return error.MembershipEntryUnavailable;
            if (self.applied_floor) |pin| {
                if (pin.index < admitted or pin.index > completed or pin.term == 0 or !try wal.confirmsCommit(pin.index, pin.term))
                    return error.MembershipEntryUnavailable;
            }
        }
    };

    pub const IncomingInput = struct {
        authorization: *const IncomingAuthorization,
        ticket: managed_file.Ticket,
        operator_secret: []const u8,
        field_keyring_path: []const u8,
        sealed_manifest: []const u8,
        projection_path: []const u8,
        primary_path: []const u8,
        history: []const decoder_lineage.Archive = &.{},
    };

    /// Private preparation only. Keep the same exclusion as first boot
    /// until discard or a separate durable handoff. This generation has no
    /// serving grant, selector, installation acknowledgment or vote.
    pub const IncomingGeneration = struct {
        io: std.Io,
        lock: std.Io.File,
        transition: local.storage_db_generation_lifecycle.ExclusiveTransition,
        stage: local.storage_db_generation_lifecycle.StagedGeneration,
        primary: ManagedFileOwnerRef,
        replica: Replica,

        closed: bool = false,

        fn closeOwners(self: *IncomingGeneration) void {
            if (self.closed) return;
            self.replica.deinit();
            self.primary.deinit();
            self.closed = true;
        }

        /// Replay the committed learner entry and election no-ops through
        /// the same state-machine admission as a running host. The unmounted
        /// transfer slot cannot supply a replacement configuration or rows.
        pub fn replay(self: *IncomingGeneration, a: std.mem.Allocator, plan: *learner.Plan) !void {
            if (self.closed) return error.InvalidReplicaState;
            const candidate = &self.replica;
            const wal = &candidate.wal;
            const slot = candidate.membership_slot orelse return error.MembershipEntryUnavailable;
            try slot.requireMounted(wal, candidate.placement);
            if (!std.meta.eql(slot.owner, plan.slot.owner) or !std.meta.eql(slot.operation, plan.slot.operation))
                return error.CheckpointActivationChanged;
            if (wal.durableCompletedAppliedIndex() == plan.leader.applied_index) {
                try plan.verifyAppliedWal(wal);
                return;
            }
            try plan.verifyPreparedWal(wal);
            const projected = try candidate.projection.latestBatch(slot.cut.group) orelse return error.MembershipEntryUnavailable;
            if (projected.commit_index != slot.cut.index and projected.commit_index != plan.leader.applied_index)
                return error.MembershipEntryUnavailable;
            const entries = try raft_entries.encodeCommittedEntries(a, wal.store.entries_state.items);
            defer a.free(entries);
            try candidate.projectionBuilder().applyBatch(.{
                .group_id = slot.cut.group,
                .commit_index = plan.leader.applied_index,
                .entries_bytes = entries,
            });
            try wal.setAppliedIndex(plan.leader.applied_index);
            try wal.flushForShutdown();
            try plan.verifyAppliedWal(wal);
            try candidate.restoreRowState();
        }

        /// Publish only to the isolated learner namespace. The caller holds
        /// the metadata admission fence and has drained the prefix link.
        /// Always deinit before reopening, including on an uncertain rename.
        pub fn publish(self: *IncomingGeneration, a: std.mem.Allocator, plan: *learner.Plan, request: *const IncomingMount) !void {
            if (self.closed) return error.InvalidReplicaState;
            const candidate = &self.replica;
            const prepared = try request.require(a, candidate.placement);
            const slot = candidate.membership_slot orelse return error.MembershipEntryUnavailable;
            try slot.requirePrepared(&prepared);
            try plan.slot.requirePrepared(&prepared);
            if (!std.meta.eql(request.owner, slot.owner) or !std.meta.eql(request.owner, plan.slot.owner) or
                !std.meta.eql(request.ticket.entry.plan.identity, slot.incoming)) return error.PlacementIdentityMismatch;
            try plan.verifyAppliedWal(&candidate.wal);
            try validateMembershipStartup(candidate, &candidate.wal, prepared.before[0..prepared.count], plan.slot.peerIds());
            try request.requireApplied(candidate);
            try self.primary.requireWrappingDigest(request.operator_secret, request.authorization.wrapping_sha256);
            try candidate.restoreRowState();
            const base = candidate.cohort_base orelse return error.InvalidManagedApplyIdentity;
            if ((candidate.decoder_history != null) != (request.history.len != 0)) return error.InvalidManagedApplyIdentity;
            try candidate.requireCheckpointDecoderState(a, base.decoder);

            // The live name must never contain owners opened against staging
            // paths. Seal the tree before the last nonblocking floor check.
            self.closeOwners();
            try self.stage.seal();
            try request.authority.require(request.authorization.replacement);
            if (try self.stage.publishNew() != .durable) return error.GenerationDurabilityUncertain;
        }

        pub fn deinit(self: *IncomingGeneration) void {
            self.closeOwners();
            self.stage.deinit();
            self.transition.deinit();
            self.lock.close(self.io);
            self.* = undefined;
        }
    };

    /// The donor's file carries predecessor AAD and the new primary is
    /// encrypted for the incoming root's independently signed successor
    /// reservation. Only the original roster verifies the sealed row state.
    pub fn prepareIncomingGeneration(
        a: std.mem.Allocator,
        io: std.Io,
        node: Node,
        placement: StoragePlacement,
        plan: *@import("managed_learner.zig").Plan,
        input: IncomingInput,
    ) !IncomingGeneration {
        try plan.requirePlacement(placement);
        try plan.requireReady(input.sealed_manifest);
        const prepared = try input.authorization.prepare(a, input.ticket);
        try plan.slot.requirePrepared(&prepared);
        const cut = prepared.cut;
        const file = input.ticket.entry.plan;
        const owner = plan.slot.owner;
        if (placement.serving_state != .bootstrapping or file.replica_id != owner.replica or
            !std.meta.eql(file.identity, plan.slot.incoming) or !std.meta.eql(file.group, plan.binding) or
            node.node_id != owner.node or node.store_id != placement.store_id or !std.fs.path.isAbsolute(node.replica_root_dir))
            return error.PlacementIdentityMismatch;
        const root = try local.storage_db_root_signing_identity.loadPublic(a, io, node.replica_root_dir);
        if (root.root_incarnation != placement.root_incarnation or !std.meta.eql(root.public_key, file.identity.public_key))
            return error.StoreRootEnrollmentChanged;
        var transfer = try node.snapshot_registry.resolve(a, io, placement.policy_id, plan.binding);
        defer transfer.deinit(a);
        const snapshot_keys: policy.SnapshotKeyring = .{ .scope = transfer.scope, .keyring_path = transfer.keyring_path };
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const manifest = try authority.openCohortManifest(a, cut, input.sealed_manifest);
        var keys = try ReplicaKeys.resolve(a, io, node, placement);
        defer keys.deinit(a);

        var live = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, cut.group, node.node_id);
        defer live.deinit(a);
        const lock = try lockIncomingReplica(a, io, node, live, cut.group);
        errdefer lock.close(io);
        const parent = try std.fs.path.join(a, &.{ node.replica_root_dir, incoming_parent });
        defer a.free(parent);
        try fs_paths.createDirPathPortable(io, parent);
        if (!try hasPath(io, node.replica_root_dir, incoming_parent, .directory)) return error.InvalidReplicaState;
        try fs_paths.syncDirPortable(io, node.replica_root_dir);
        const target = try incomingPath(a, node, cut.group);
        defer a.free(target);
        var transition = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(target, io);
        errdefer transition.deinit();
        if (try hasPath(io, parent, std.fs.path.basename(target), .directory)) return error.InvalidReplicaState;
        var stage = try transition.beginStaging();
        errdefer stage.deinit();
        try stage.validatePath(stage.path());
        const ids = try input.authorization.resolveWrapping(a, io, keys.wal.keyring_path, input.field_keyring_path);
        defer a.free(ids.file);
        defer a.free(ids.field);
        try node.stageIncomingPrimary(a, io, input, stage.path());
        const apply_root = try std.fs.path.join(a, &.{ stage.path(), "managed-apply" });
        defer a.free(apply_root);
        {
            const cfg: apply.RaftApplyStoreConfig = if (linked)
                .{ .root_dir = apply_root, .context = node.storage_context, .wrapping_key_id = ids.file }
            else
                .{ .root_dir = apply_root, .io = io, .wrapping_key_id = ids.file };
            var projection = try apply.RaftApplyStore.initManagedKeyringWithSnapshot(a, cfg, cut.group, keys.apply_scope, keys.wal.keyring_path, snapshot_keys);
            defer projection.deinit();
            try projection.stageCohortProjection(a, cut.group, .{ .term = cut.term, .index = cut.index }, input.projection_path, manifest.projection.bytes, manifest.projection.sha256);
        }
        const dir = try std.Io.Dir.cwd().openDir(io, stage.path(), .{ .follow_symlinks = false });
        defer dir.close(io);
        try dir.writeFile(io, .{ .sub_path = "cohort.manifest", .data = input.sealed_manifest, .flags = .{ .exclusive = true } });
        const log = try std.fs.path.join(a, &.{ stage.path(), "raft-log" });
        defer a.free(log);
        const snapshots = try std.fs.path.join(a, &.{ stage.path(), "snapshots" });
        defer a.free(snapshots);
        const layout: storage.ReplicaPathLayout = .{ .root_dir = stage.path(), .log_dir = log, .snapshot_dir = snapshots };
        try seedIncomingWal(a, io, &keys, layout, placement, plan, .{
            .authority = authority,
            .sealed_manifest = input.sealed_manifest,
            .projection_path = input.projection_path,
            .primary_path = input.primary_path,
        }, ids.file);

        // Cold open all three owners. No applied cursor may advance until
        // committed-entry replay processes the actual learner change.
        const primary = try openIncomingPrimary(a, io, node, stage.path(), input.ticket, input.operator_secret, input.field_keyring_path, input.authorization);
        errdefer primary.deinit();
        var candidate = try openOwners(a, io, node, placement, layout, apply_root, &keys, snapshot_keys, .{ .managed_row_log = true });
        errdefer candidate.deinit();
        try plan.verifyPreparedWal(&candidate.wal);
        const receipt = try candidate.wal.publishedSnapshotReceipt(.{ .term = cut.term, .index = cut.index });
        const sealed = try dir.readFileAlloc(io, "cohort.manifest", a, .limited(@import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes));
        defer a.free(sealed);
        if (!std.mem.eql(u8, sealed, input.sealed_manifest) or receipt.payload_len != manifest.primary.bytes + manifest.projection.bytes or
            receipt.manifest_len != sealed.len) return error.InvalidManagedApplyIdentity;
        const projected = try candidate.projection.latestBatch(cut.group) orelse return error.InvalidManagedApplyIdentity;
        if (projected.commit_index != cut.index or projected.last_entry_index != cut.index or projected.last_entry_term != cut.term)
            return error.InvalidManagedApplyIdentity;
        const replacement = &input.authorization.replacement;
        candidate.cohort_base = manifest;
        candidate.row_owner = primary;
        candidate.placement.record.bootstrap_mode = .persisted;
        const admission = try incomingScope(a, candidate.placement, input.ticket, replacement.previous, cut.cohort);
        candidate.cohort = admission.cohort;
        candidate.row_scope = admission.scope;
        if (input.history.len != 0) {
            const lineage = try candidate.readDecoderHistory(a, authority, input.history);
            if (!std.meta.eql(lineage.published, replacement.predecessor)) return error.InvalidManagedApplyIdentity;
            try lineage.requireSeal(replacement.sealed);
            candidate.decoder_history = lineage;
        }
        try candidate.restoreRowState();
        try candidate.requireCheckpointDecoderState(a, manifest.decoder);
        try candidate.attachMembership(.{
            .owner = owner,
            .prepared = &prepared,
            .authorized_revision = plan.slot.authorized_revision,
            .incoming = plan.slot.incoming,
        });
        try validateMembershipStartup(&candidate, &candidate.wal, prepared.before[0..prepared.count], plan.slot.peerIds());
        return .{ .io = io, .lock = lock, .transition = transition, .stage = stage, .primary = primary, .replica = candidate };
    }

    /// Reopen only a locally published learner under the still-active
    /// predecessor. No donor files, channel, prepared owner or desired roster
    /// are used to fill missing durable state. The returned replica owns its
    /// primary, generation lease and the same process lock as first boot.
    /// Install it on a controlled membership host with the slot's peer union.
    pub fn openIncomingGeneration(
        a: std.mem.Allocator,
        io: std.Io,
        node: Node,
        placement: StoragePlacement,
        request: *const IncomingMount,
    ) !Replica {
        const prepared = try request.require(a, placement);
        const ticket = request.ticket;
        const replacement = &request.authorization.replacement;
        if (node.node_id != request.owner.node or node.store_id != placement.store_id or !std.fs.path.isAbsolute(node.replica_root_dir))
            return error.PlacementIdentityMismatch;
        var signer = try node.enrolledSigner(a, io, placement.root_incarnation, ticket.installation_pq_key_id);
        std.crypto.secureZero(u8, &signer.seed);
        var live = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, prepared.cut.group, node.node_id);
        defer live.deinit(a);
        const lock = try lockIncomingReplica(a, io, node, live, prepared.cut.group);
        errdefer lock.close(io);
        const root = try incomingPath(a, node, prepared.cut.group);
        defer a.free(root);
        if (!try hasIncomingGeneration(io, node, prepared.cut.group)) return error.InvalidReplicaState;
        var lease = (try local.storage_db_generation_lifecycle.acquirePublishedGenerationReadWithIo(a, root, io)) orelse return error.InvalidReplicaState;
        defer lease.deinit();
        // A crash after rename can leave the namespace visible before its
        // parent barrier completes. Retry the barrier before admitting Raft.
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(root).?);
        const primary = try openIncomingPrimary(a, io, node, root, ticket, request.operator_secret, request.field_keyring_path, request.authorization);
        errdefer primary.deinit();
        var transfer = try node.snapshot_registry.resolve(a, io, placement.policy_id, ticket.entry.plan.group);
        defer transfer.deinit(a);
        var checked = loaded: {
            const admission = try incomingScope(a, placement, ticket, replacement.previous, prepared.cut.cohort);
            errdefer admission.deinit();
            var opened = try openCohortFor(a, io, node, placement, admission.cohort, admission.scope, root, prepared.cut, .{
                .scope = transfer.scope,
                .keyring_path = transfer.keyring_path,
            }, .{ .recovered = primary }, null, .{ .archived = request.history });
            opened.replica.cohort = admission.cohort;
            opened.replica.row_scope = admission.scope;
            opened.replica.row_owner = primary;
            opened.replica.placement.record.bootstrap_mode = .persisted;
            break :loaded opened;
        };
        errdefer {
            checked.replica.deinit();
            checked.lease.deinit();
        }
        const candidate = &checked.replica;
        if (!std.meta.eql(checked.selection.manifest_sha256, replacement.sealed.manifest_sha256))
            return error.CheckpointActivationChanged;
        if (candidate.decoder_history) |*lineage| {
            if (!std.meta.eql(lineage.published, replacement.predecessor)) return error.InvalidManagedApplyIdentity;
        }
        const base = candidate.cohort_base orelse return error.InvalidManagedApplyIdentity;
        try requireCohortPrimaryReceipt(base.primary_receipt, checked.receipt);
        try candidate.requireCheckpointDecoderState(a, base.decoder);
        try candidate.attachMembership(.{
            .owner = request.owner,
            .prepared = &prepared,
            .authorized_revision = replacement.authorized_revision,
            .incoming = ticket.entry.plan.identity,
        });
        try validateMembershipStartup(candidate, &candidate.wal, prepared.before[0..prepared.count], candidate.membership_slot.?.peerIds());
        try request.requireApplied(candidate);
        try request.authority.require(replacement.*);
        candidate.recovered_owner = .{ .lease = checked.lease, .primary = primary, .incoming_lock = .{ .file = lock, .io = io } };
        return candidate.*;
    }

    fn openIncomingPrimary(a: std.mem.Allocator, io: std.Io, node: Node, root: []const u8, ticket: managed_file.Ticket, secret: []const u8, fields: []const u8, authorization: *const IncomingAuthorization) !ManagedFileOwnerRef {
        const path = try std.fs.path.join(a, &.{ root, "primary.aflite" });
        defer a.free(path);
        return ManagedFileOwnerRef.openAt(a, io, node, ticket, secret, fields, null, path, authorization);
    }

    fn lockIncomingReplica(a: std.mem.Allocator, io: std.Io, node: Node, layout: storage.ReplicaPathLayout, group: u64) !std.Io.File {
        const lock = try lockFreshReplica(a, io, node, layout);
        errdefer lock.close(io);
        const file_dir = try std.fmt.allocPrint(a, "managed-tables/group-{d}", .{group});
        defer a.free(file_dir);
        const group_dir = try std.fmt.allocPrint(a, "data-apply-groups/group-{d}", .{group});
        defer a.free(group_dir);
        if (try hasPath(io, node.replica_root_dir, file_dir, .directory) or
            try hasPath(io, node.replica_root_dir, group_dir, .directory)) return error.InvalidReplicaState;
        return lock;
    }

    /// Exactly one incoming owner per local group. Generation, slot and
    /// approval revision come from authenticated WAL intent, never a name.
    fn incomingPath(a: std.mem.Allocator, node: Node, group: u64) ![]u8 {
        var buffer: [32]u8 = undefined;
        const child = try std.fmt.bufPrint(&buffer, "group-{d}", .{group});
        return std.fs.path.join(a, &.{ node.replica_root_dir, incoming_parent, child });
    }

    fn hasIncomingGeneration(io: std.Io, node: Node, group: u64) !bool {
        if (!try hasPath(io, node.replica_root_dir, incoming_parent, .directory)) return false;
        var buffer: [64]u8 = undefined;
        const child = try std.fmt.bufPrint(&buffer, incoming_parent ++ "/group-{d}", .{group});
        return hasPath(io, node.replica_root_dir, child, .directory);
    }

    fn incomingScope(a: std.mem.Allocator, placement: StoragePlacement, ticket: managed_file.Ticket, previous: @import("../metadata/managed_replica_cohort.zig").Cohort, digest: [32]u8) !BootstrapAdmission {
        const members = try a.dupe(CohortReplica, previous.replicas);
        errdefer a.free(members);
        const voters = try previous.voterIds(a);
        errdefer a.free(voters);
        const range = ticket.authority.range;
        const start = try a.dupe(u8, range.start_key);
        errdefer a.free(start);
        const end = try a.dupe(u8, range.end_key orelse "");
        return .{
            .placement = placement,
            .cohort = .{ .alloc = a, .members = members, .voters = voters },
            .scope = .{
                .cohort_digest = digest,
                .kind = row_log.Kind.fromDefinition(ticket.authority.pending.definition),
                .bounds = .{ .start = start, .end = end },
            },
        };
    }

    /// Prepare a fresh incoming WAL inside the caller's exclusive private
    /// generation after staging both managed files. Resolve the recipient's
    /// key policy locally. A failed check must discard the entire generation.
    pub fn prepareIncomingWal(
        a: std.mem.Allocator,
        io: std.Io,
        node: Node,
        placement: StoragePlacement,
        plan: *@import("managed_learner.zig").Plan,
        root: []const u8,
        sealed_manifest: []const u8,
        projection_path: []const u8,
        primary_path: []const u8,
    ) !void {
        try plan.requirePlacement(placement);
        try plan.requireReady(sealed_manifest);
        const identity = plan.slot.incoming;
        if (node.node_id != identity.node_id or node.store_id != identity.store_id) return error.PlacementIdentityMismatch;
        const signer = try local.storage_db_root_signing_identity.loadPublic(a, io, node.replica_root_dir);
        if (identity.root_incarnation != signer.root_incarnation or !std.meta.eql(identity.public_key, signer.public_key))
            return error.StoreRootEnrollmentChanged;
        var keys = try ReplicaKeys.resolve(a, io, node, placement);
        defer keys.deinit(a);
        var transfer = try node.snapshot_registry.resolve(a, io, placement.policy_id, plan.binding);
        defer transfer.deinit(a);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const log = try std.fs.path.join(a, &.{ root, "raft-log" });
        defer a.free(log);
        const snapshots = try std.fs.path.join(a, &.{ root, "snapshots" });
        defer a.free(snapshots);
        const layout: storage.ReplicaPathLayout = .{ .root_dir = root, .log_dir = log, .snapshot_dir = snapshots };
        try seedIncomingWal(a, io, &keys, layout, placement, plan, .{
            .authority = .{ .scope = transfer.scope, .provider = ring.provider() },
            .sealed_manifest = sealed_manifest,
            .projection_path = projection_path,
            .primary_path = primary_path,
        }, null);
        var reopened = try storage.WalReplicaState.init(a, layout, .{
            .wal = try keys.walOptions(.recover, null),
            .managed_row_log = true,
        });
        defer reopened.deinit();
        try plan.verifyPreparedWal(&reopened);
    }

    /// Share the exact WAL preparation across standalone verification and
    /// full mounting. The latter does its cold verification in openOwners.
    fn seedIncomingWal(
        a: std.mem.Allocator,
        io: std.Io,
        keys: *const ReplicaKeys,
        layout: storage.ReplicaPathLayout,
        placement: StoragePlacement,
        plan: *@import("managed_learner.zig").Plan,
        files: @import("managed_learner.zig").Files,
        wrapping_key_id: ?[]const u8,
    ) !void {
        if (try hasPath(io, layout.root_dir, "raft-log", .directory) or try hasPath(io, layout.root_dir, "snapshots", .directory))
            return error.InvalidReplicaState;
        var wal = try storage.WalReplicaState.init(a, layout, .{
            .wal = try keys.walOptions(.provision, wrapping_key_id),
            .managed_row_log = true,
        });
        defer wal.deinit();
        try plan.prepareWal(&wal, placement, files);
    }

    fn seedCohortWal(a: std.mem.Allocator, keys: *const ReplicaKeys, voters: []u64, root: []const u8, expected: checkpoint_wire.CohortCut, hard_state: raft.types.HardState, payload: checkpoint_wire.CohortPayload, wrapping_key_id: ?[]const u8) !void {
        const log = try std.fs.path.join(a, &.{ root, "raft-log" });
        defer a.free(log);
        const snapshots = try std.fs.path.join(a, &.{ root, "snapshots" });
        defer a.free(snapshots);
        var wal = try storage.WalReplicaState.init(a, .{ .root_dir = root, .log_dir = log, .snapshot_dir = snapshots }, .{
            .wal = try keys.walOptions(.provision, wrapping_key_id),
            .managed_row_log = true,
        });
        defer wal.deinit();
        try wal.seedCohortCheckpoint(.{
            .term = expected.term,
            .index = expected.index,
            .conf_state = .{ .voters = voters },
        }, hard_state, payload);
    }

    /// Cold-check a published candidate before an installer can select it.
    /// The recipient's enrolled keys and the independently authorized cut
    /// must validate the primary, projection and WAL as one generation.
    pub fn verifyCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, secret: []const u8, root: []const u8, selection: CohortSelection, recipient_state: raft.HardState, transfer: policy.SnapshotKeyring) !void {
        const wrapping: ReplicaCheckpointWrapping = if (selection.rotation) |rotation|
            .{ .require_digest = rotation.wrapping_sha256 }
        else if (self.decoder_history) |*lineage|
            .{ .require_digest = (lineage.installation orelse return error.IncompleteCheckpointActivation).wrapping_sha256 }
        else
            .none;
        var opened = try self.openCheckedCohortGeneration(a, io, node, secret, root, selection.cut, transfer, wrapping);
        defer opened.lease.deinit();
        defer opened.replica.deinit();
        try opened.requireSelection(selection, recipient_state);
    }

    /// Recheck the pending reservation and the authenticated wrapping IDs in
    /// the published primary before the Raft installer can select the cut.
    pub fn verifyCohortRotation(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, secret: []const u8, selection: CohortSelection, recipient_state: raft.HardState, transfer: policy.SnapshotKeyring, rotation: CohortRotation) !CohortSelection {
        const plan = rotation.ticket.entry.plan;
        if (selection.rotation != null or recipient_state.commit_index > selection.cut.index) return error.InvalidManagedApplyIdentity;
        try Node.validateSelection(plan, selection);
        const wrapping: ReplicaCheckpointWrappingIds = .{ .file = rotation.file_key_id, .field = rotation.field_key_id };
        const encoded = try node.fetchManagedFileRotation(a, io, rotation.ticket, rotation.catalog, rotation.context, .{ .sequence = rotation.sequence });
        defer a.free(encoded);
        const digest = try requireRotationTicket(a, encoded, plan, rotation.ticket.reporter, rotation.sequence, selection, wrapping);
        const root = try node.cohortRotationPath(a, selection, rotation.sequence);
        defer a.free(root);
        var opened = try self.openCheckedCohortGeneration(a, io, node, secret, root, selection.cut, transfer, .{ .require_ids = wrapping });
        defer opened.lease.deinit();
        defer opened.replica.deinit();
        try opened.requireSelection(selection, recipient_state);
        try rotation.context.ensureActive();
        return .{
            .cut = selection.cut,
            .manifest_sha256 = selection.manifest_sha256,
            .rotation = .{ .sequence = rotation.sequence, .wrapping_sha256 = digest },
        };
    }

    const CheckedCohortGeneration = struct {
        lease: local.storage_db_generation_lifecycle.ReadLease,
        replica: Replica,
        receipt: ?AppliedReceipt,
        selection: CohortSelection,

        fn requireSelection(self: *const CheckedCohortGeneration, selection: CohortSelection, recipient: raft.HardState) !void {
            const candidate = self.replica.wal.store.hard_state;
            if (!self.selection.matchesCheckpoint(selection) or recipient.commit_index > selection.cut.index or candidate.current_term != recipient.current_term or
                candidate.voted_for != recipient.voted_for or candidate.commit_index != selection.cut.index)
                return error.InvalidManagedApplyIdentity;
        }
    };

    pub const RecoveredCohortGeneration = struct {
        lease: local.storage_db_generation_lifecycle.ReadLease,
        replica: Replica,
        primary: ManagedFileOwnerRef,

        pub fn deinit(self: *RecoveredCohortGeneration) void {
            self.replica.deinit();
            self.primary.deinit();
            self.lease.deinit();
            self.* = undefined;
        }

        fn intoReplica(self: *RecoveredCohortGeneration) Replica {
            var replica = self.replica;
            replica.recovered_owner = .{ .lease = self.lease, .primary = self.primary };
            self.* = undefined;
            return replica;
        }
    };

    /// A mounted owner lends its already verified decoder lineage. Cold
    /// starts replay the terminal installation before acting on a selector
    /// and all historical manifests against the actual reopened projection.
    const OwnerHistory = struct {
        decoder: DecoderHistory = .{ .mounted = null },
        installation: ?decoder_lineage.Verified.Installation = null,

        fn ordinary(ticket: *const managed_file.BootstrapTicket) !OwnerHistory {
            if (ticket.handoff != null) return error.IncompleteCheckpointActivation;
            return .{};
        }

        fn mounted(ticket: *const managed_file.BootstrapTicket, lineage: ?*const decoder_lineage.Verified) !OwnerHistory {
            const prior = lineage orelse return ordinary(ticket);
            const handoff = ticket.handoff orelse return error.IncompleteCheckpointActivation;
            var pin = prior.installation orelse return error.IncompleteCheckpointActivation;
            if (!std.meta.eql(prior.published, handoff.published) or !std.meta.eql(pin.checksum, handoff.checksum))
                return error.CheckpointActivationChanged;

            // A cold mount precedes the first heartbeat. Once the sweep has
            // re-attested this same file, the new receipt can authorize the
            // first rotation. Keep that exact predecessor for all later reads.
            const entry = &ticket.file.entry;
            const ack = try entry.pinnedInstallation(&pin.plan, pin.root_generation);
            const receipt = ack.rotationPredecessorDigest();
            if (ack.root.reporter_incarnation != pin.reporter or !std.meta.eql(receipt, pin.receipt)) {
                if (pin.rotation_bound or ack.root.reporter_incarnation != ticket.file.reporter)
                    return error.StoreRootEnrollmentChanged;
                try ack.verifyEnrollment(&pin.verifier);
                pin.receipt = receipt;
                pin.reporter = ack.root.reporter_incarnation;
            }
            pin.rotation_bound = pin.rotation_bound or entry.rotation != null;
            return .{ .decoder = .{ .mounted = prior }, .installation = pin };
        }

        /// Call only after requirePublished has reconstructed the target with
        /// the whole ordered recipient list and compared the original receipt.
        fn verified(archives: []const decoder_lineage.Archive, files: *const replacement_files.Plan, ticket: *const managed_file.BootstrapTicket) !OwnerHistory {
            const entry = &ticket.file.entry;
            const index: usize = @intCast(entry.plan.replica_id - 1);
            const archive = &archives[archives.len - 1];
            // The catalog reader authenticated this checksum against the
            // terminal archive. Keep it with the local receipt for warm opens.
            const handoff = ticket.handoff orelse return error.IncompleteCheckpointActivation;
            if (!std.meta.eql(handoff.published, archive.anchors.published)) return error.CheckpointActivationChanged;
            return .{
                .decoder = .{ .archived = archives },
                .installation = .{
                    .plan = entry.plan,
                    .root_generation = entry.installed.?.root.root_generation,
                    .reporter = entry.installed.?.root.reporter_incarnation,
                    .rotation_bound = entry.rotation != null,
                    .checksum = handoff.checksum,
                    .receipt = entry.installed.?.rotationPredecessorDigest(),
                    .wrapping_sha256 = files.recipients[index].wrapping_sha256,
                    .verifier = archive.anchors.next_keys[index],
                },
            };
        }

        fn replay(a: std.mem.Allocator, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, archives: []const decoder_lineage.Archive) !OwnerHistory {
            if (archives.len == 0) return ordinary(&ticket);
            const archive = &archives[archives.len - 1];
            const files = if (archive.files) |*plan| plan else return error.IncompleteCheckpointActivation;
            const count = files.slots.len;
            if (count < 2 or count > @import("../metadata/managed_replica_cohort.zig").max_replicas)
                return error.IncompleteCheckpointActivation;
            const voters = try a.alloc(checkpoint_activation.Voter, count);
            defer a.free(voters);
            _ = try SuccessorPublication.requirePublished(a, archive, files, ticket.file, request, voters);
            const cohort = try ticket.verifiedCohort(a, request);
            defer cohort.deinit();
            return verified(archives, files, &ticket);
        }

        fn requireTicket(self: *const OwnerHistory, a: std.mem.Allocator, ticket: *const managed_file.Ticket) !void {
            const pin = if (self.installation) |*value| value else return;
            const entry = &ticket.entry;
            const ack = try entry.pinnedInstallation(&pin.plan, pin.root_generation);
            if (ack.root.reporter_incarnation != pin.reporter or !std.meta.eql(ack.rotationPredecessorDigest(), pin.receipt))
                return error.StoreRootEnrollmentChanged;
            try entry.verifyHybridRotationProofs(a, &pin.verifier);
        }

        fn requireSelected(self: *const OwnerHistory, entry: managed_file.Entry, selected: ?CohortSelection) !void {
            try requireCommittedRotation(entry, selected);
            if (self.installation == null) return;
            const selection = selected orelse return error.InvalidManagedApplyIdentity;
            const target = switch (self.decoder) {
                .mounted => |lineage| lineage.?.converted,
                .archived => |archives| archives[archives.len - 1].anchors.target.converted,
            };
            const converted: CohortSelection = .{ .cut = target.cut, .manifest_sha256 = target.manifest_sha256 };
            try Node.validateSelection(entry.plan, selection);
            if (!std.meta.eql(converted, selection)) try cohort_selection.requireSelectionAdvance(converted, selection);
            if (entry.committedRotation()) |floor| {
                if (floor.cut_index < target.cut.index or floor.cut_term < target.cut.term or
                    (floor.cut_index == target.cut.index and
                        (floor.cut_term != target.cut.term or !std.meta.eql(floor.manifest_sha256, target.manifest_sha256))))
                    return error.InvalidManagedApplyIdentity;
            } else if (selection.rotation != null) return error.InvalidManagedApplyIdentity;
        }
    };

    /// A previously valid selection can be replayed by restoring the local
    /// disk. Metadata's committed intent also binds the earliest acceptable
    /// checkpoint, since a later checkpoint can inherit the same wrapping.
    fn requireCommittedRotation(entry: managed_file.Entry, selected: ?CohortSelection) !void {
        return requireRotationFloor(entry.committedRotation() orelse return, selected);
    }

    fn requireRotationFloor(floor: managed_file.Rotation, selected: ?CohortSelection) !void {
        const selection = selected orelse return error.InvalidManagedApplyIdentity;
        const pin = selection.rotation orelse return error.InvalidManagedApplyIdentity;
        if (pin.sequence != floor.sequence or
            !std.crypto.timing_safe.eql([32]u8, pin.wrapping_sha256, floor.wrapping_sha256) or
            selection.cut.index < floor.cut_index or selection.cut.term < floor.cut_term)
            return error.InvalidManagedApplyIdentity;
        if (selection.cut.index == floor.cut_index and
            (selection.cut.term != floor.cut_term or
                !std.crypto.timing_safe.eql([32]u8, selection.manifest_sha256, floor.manifest_sha256)))
            return error.InvalidManagedApplyIdentity;
    }

    /// Look up only paths implied by the authenticated cohort and reservation.
    /// A published candidate is usable only after a cold verification at the
    /// captured hard state. No storage default can override the wrapping pin.
    pub fn verifyPublishedRotation(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, voters: []const u64, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, captured: raft.HardState) !?CohortSelection {
        return verifyPublishedRotationWithLineage(a, io, node, ticket, request, voters, secret, fields, grant_secret, captured, null);
    }

    pub fn verifyPublishedRotationWithLineage(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, voters: []const u64, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, captured: raft.HardState, lineage: ?*const decoder_lineage.Verified) !?CohortSelection {
        const entry = ticket.file.entry;
        const state = entry.rotation orelse return null;
        if (!state.request.live or state.cancelled or state.cutover != null or captured.commit_index != state.request.cut_index) return null;
        const plan = entry.plan;
        const history = try OwnerHistory.mounted(&ticket, lineage);
        try history.requireTicket(a, &ticket.file);
        try history.requireSelected(entry, try node.readCohortSelection(a, io, plan));
        for (voters) |donor| {
            if (state.request.local_capture and donor != node.node_id) continue;
            const selection: CohortSelection = .{
                .cut = .{ .group = plan.group.group_id, .index = state.request.cut_index, .term = state.request.cut_term, .donor = donor, .cohort = plan.cohort_digest.? },
                .manifest_sha256 = state.request.manifest_sha256,
                .rotation = .{ .sequence = state.request.sequence, .wrapping_sha256 = state.request.wrapping_sha256 },
            };
            const path = try node.selectedCohortPath(a, selection);
            defer a.free(path);
            const directory = std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            directory.close(io);
            var candidate = try openAuthorizedCheckpoint(a, io, node, ticket, request, secret, fields, grant_secret, selection, captured, &history);
            defer candidate.deinit();
            return selection;
        }
        return null;
    }

    /// Consult the durable selection before opening any legacy owner. The
    /// current bootstrap ticket supplies the recipient and voter enrollment.
    pub fn openSelectedBootstrap(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection) !Replica {
        return openSelectedBootstrapWithHistory(a, io, node, ticket, request, secret, fields, grant_secret, selection, &.{});
    }

    /// A previously published voter can be admitted to a new controlled
    /// membership under its own historical enrollment. The caller still
    /// determines whether an ordinary serving mount is authorized.
    pub fn openSelectedBootstrapWithHistory(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection, archives: []const decoder_lineage.Archive) !Replica {
        const history = try OwnerHistory.replay(a, ticket, request, archives);
        return openSelectedOwner(a, io, node, ticket, request, secret, fields, grant_secret, selection, &history);
    }

    fn openSelectedOwner(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection, history: *const OwnerHistory) !Replica {
        const selected = (try node.readCohortSelection(a, io, ticket.file.entry.plan)) orelse return error.InvalidManagedApplyIdentity;
        if (!std.meta.eql(selection, selected)) return error.InvalidManagedApplyIdentity;
        try node.syncSelectedRotation(a, io, ticket.file.entry.plan, selected);
        try history.requireSelected(ticket.file.entry, selection);
        return openAuthorizedCheckpoint(a, io, node, ticket, request, secret, fields, grant_secret, selection, null, history);
    }

    /// Recover a durable fence before mounting an owner. A committed decision
    /// selects the recorded successor. Cancellation restores the predecessor.
    pub fn resumeFencedRotation(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, catalog: ManagedFileCatalog, context: RequestContext) !void {
        return resumeFencedRotationWithHistory(a, io, node, ticket, request, secret, fields, grant_secret, catalog, context, &.{});
    }

    pub fn resumeFencedRotationWithHistory(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, catalog: ManagedFileCatalog, context: RequestContext, archives: []const decoder_lineage.Archive) !void {
        try ticket.requireOrdinary();
        const plan = ticket.file.entry.plan;
        const history = try OwnerHistory.replay(a, ticket, request, archives);
        try history.requireTicket(a, &ticket.file);
        const record = (try node.readCohortSelectionRecord(a, io, plan, null)) orelse
            return history.requireSelected(ticket.file.entry, null);
        const fence = record.rotation_fence orelse {
            const selected = record.selection();
            try history.requireSelected(ticket.file.entry, selected);
            return confirmSelectedRotation(a, io, node, ticket, request, secret, fields, grant_secret, selected, catalog, context, &history);
        };
        const selection = record.selection();
        const pin = selection.rotation.?;
        const parsed = try node.fencedRotationTicket(a, io, ticket.file, catalog, context, pin.sequence);
        defer parsed.deinit();
        const authorized = parsed.value;
        try history.requireTicket(a, &authorized);
        if (history.installation != null and fence.previous == null) return error.InvalidManagedApplyIdentity;
        const decision = try authorized.entry.rotationDecision(a, pin.sequence);
        if (decision == .superseded) {
            try history.requireSelected(authorized.entry, fence.previous);
            try context.ensureActive();
            return node.finishCohortRotationFence(a, io, plan, record, .cancel);
        }
        const rotation = switch (decision) {
            .pending, .cancelled, .committed => |rotation| rotation,
            .superseded => unreachable,
        };
        if (rotation.cut_term != selection.cut.term or rotation.cut_index != selection.cut.index or
            !std.crypto.timing_safe.eql([32]u8, rotation.manifest_sha256, selection.manifest_sha256) or
            !std.crypto.timing_safe.eql([32]u8, rotation.wrapping_sha256, pin.wrapping_sha256)) return error.InvalidManagedApplyIdentity;
        if (decision == .cancelled) {
            try history.requireSelected(authorized.entry, fence.previous);
            try context.ensureActive();
            return node.finishCohortRotationFence(a, io, plan, record, .cancel);
        }
        if (decision == .pending) {
            if (!rotation.resume_cutover) return error.ReadUnavailable;
            try history.requireSelected(authorized.entry, fence.previous);
        } else try history.requireSelected(authorized.entry, selection);
        {
            // The fresh fenced decision authorized this exact candidate. A
            // bootstrap ticket issued before cutover may still pin the predecessor.
            var current = ticket;
            current.file = authorized;
            var opened = try openAuthorizedCheckpoint(a, io, node, current, request, secret, fields, grant_secret, selection, fence.recipient_state, &history);
            defer opened.deinit();
            if (decision == .pending) {
                try node.submitRotationProof(.cutover, a, io, authorized, rotation, catalog, context);
                const confirmed = try node.fencedRotationTicket(a, io, ticket.file, catalog, context, pin.sequence);
                defer confirmed.deinit();
                try history.requireTicket(a, &confirmed.value);
                const outcome = try confirmed.value.entry.rotationDecision(a, pin.sequence);
                if (outcome != .committed or !std.meta.eql(outcome.committed, rotation)) return error.MetadataMutationOutcomeUnknown;
            }
            try context.ensureActive();
            const file_key_id = try node.rotationFileKeyId(a, io, plan, fields, rotation);
            defer if (file_key_id) |id| a.free(id);
            try node.finishCohortRotationFence(a, io, plan, record, .{ .commit = file_key_id });
        }
        try confirmSelectedRotation(a, io, node, ticket, request, secret, fields, grant_secret, selection, catalog, context, &history);
        // Force the next mount attempt to fetch a bootstrap ticket for the
        // successor before admitting it through the ordinary mount path.
        if (ticket.file.entry.committedRotation()) |floor| {
            if (floor.sequence != pin.sequence) return error.ReadUnavailable;
        }
    }

    /// Before serving, acknowledge an opted-in selection even if the prior
    /// process stopped after publishing the local marker or lost the reply.
    fn confirmSelectedRotation(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection, catalog: ManagedFileCatalog, context: RequestContext, history: *const OwnerHistory) !void {
        const reservation = (ticket.file.entry.rotation orelse return).request;
        const pin = selection.rotation orelse return;
        if (!reservation.confirm_selection or pin.sequence != reservation.sequence or ticket.file.entry.hasRotationSelection()) return;
        const authorized = try node.fencedRotationTicket(a, io, ticket.file, catalog, context, pin.sequence);
        defer authorized.deinit();
        try history.requireTicket(a, &authorized.value);
        const decision = try authorized.value.entry.rotationDecision(a, pin.sequence);
        if (decision != .committed or !std.meta.eql(decision.committed, reservation) or
            reservation.cut_term != selection.cut.term or reservation.cut_index != selection.cut.index or
            !std.crypto.timing_safe.eql([32]u8, reservation.manifest_sha256, selection.manifest_sha256) or
            !std.crypto.timing_safe.eql([32]u8, reservation.wrapping_sha256, pin.wrapping_sha256))
            return error.InvalidManagedApplyIdentity;
        if (authorized.value.entry.hasRotationSelection()) return;
        var committed_bootstrap = ticket;
        committed_bootstrap.file = authorized.value;
        var opened = try openSelectedOwner(a, io, node, committed_bootstrap, request, secret, fields, grant_secret, selection, history);
        defer opened.deinit();
        try node.submitRotationProof(.selected, a, io, authorized.value, reservation, catalog, context);
        const observed = try node.fencedRotationTicket(a, io, ticket.file, catalog, context, pin.sequence);
        defer observed.deinit();
        try history.requireTicket(a, &observed.value);
        if (!observed.value.entry.hasRotationSelection()) return error.MetadataMutationOutcomeUnknown;
    }

    /// The range owner holds a lease on the reopened predecessor and has
    /// observed it rejoin Raft. A staged or fenced generation cannot attest.
    pub fn confirmMountedCancellation(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, catalog: ManagedFileCatalog, context: RequestContext) !void {
        const cancellation = ticket.entry.pendingCancellationRecovery() orelse return;
        const plan = ticket.entry.plan;
        const fresh = try node.fencedRotationTicket(a, io, ticket, catalog, context, cancellation.sequence);
        defer fresh.deinit();
        const entry = fresh.value.entry;
        const state = entry.rotation orelse return error.StoreRootEnrollmentChanged;
        if (!state.cancel_recovery_requested or !std.meta.eql(state.request, cancellation))
            return error.StoreRootEnrollmentChanged;
        _ = try entry.rotationDecision(a, cancellation.sequence);
        if (state.completion == .cancel_recovered) return;

        const selected = try node.readCohortSelection(a, io, plan);
        try requireCommittedRotation(entry, selected);
        const primary = self.row_owner orelse return error.ReadUnavailable;
        if (selected) |selection| try node.syncSelectedRotation(a, io, plan, selection);
        if (entry.committedRotation()) |floor| {
            if (self.wal.durableCompletedAppliedIndex() < floor.cut_index) return error.ReadUnavailable;
            try primary.requireWrappingDigest(secret, floor.wrapping_sha256);
        }
        try node.submitRotationProof(.cancellation, a, io, fresh.value, cancellation, catalog, context);
        const observed = try node.fencedRotationTicket(a, io, ticket, catalog, context, cancellation.sequence);
        defer observed.deinit();
        const recovered = observed.value.entry.rotation orelse return error.MetadataMutationOutcomeUnknown;
        if (!std.meta.eql(recovered.request, cancellation) or recovered.completion != .cancel_recovered)
            return error.MetadataMutationOutcomeUnknown;
    }

    /// Open an unpublished owner for the exact prepared cut. The caller
    /// retains the old owner and publishes the selection only at cutover.
    pub fn openCheckpointBootstrap(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection, recipient_state: ?raft.HardState) !Replica {
        return openCheckpointBootstrapWithLineage(a, io, node, ticket, request, secret, fields, grant_secret, selection, recipient_state, null);
    }

    pub fn openCheckpointBootstrapWithLineage(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection, recipient_state: ?raft.HardState, lineage: ?*const decoder_lineage.Verified) !Replica {
        const history = try OwnerHistory.mounted(&ticket, lineage);
        try history.requireSelected(ticket.file.entry, selection);
        return openAuthorizedCheckpoint(a, io, node, ticket, request, secret, fields, grant_secret, selection, recipient_state, &history);
    }

    /// The owner supplies the independently verified catalog history only
    /// after checking the ordinary ticket, selection and recovery fence.
    fn openAuthorizedCheckpoint(a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.BootstrapTicket, request: managed_file.TicketRequest, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, selection: CohortSelection, recipient_state: ?raft.HardState, history: *const OwnerHistory) !Replica {
        try history.requireTicket(a, &ticket.file);
        const admission = try admitBootstrapTicket(a, io, node, ticket, request);
        errdefer admission.deinit();
        var transfer = try node.snapshot_registry.resolve(a, io, admission.placement.policy_id, ticket.file.entry.plan.group);
        defer transfer.deinit(a);
        try Node.validateSelection(ticket.file.entry.plan, selection);
        const root = try node.selectedCohortPath(a, selection);
        defer a.free(root);
        const lifecycle = local.storage_db_generation_lifecycle;
        var lease = (try lifecycle.acquirePublishedGenerationReadWithIo(a, root, io)) orelse return error.InvalidReplicaState;
        defer lease.deinit();
        const primary_path = try std.fs.path.join(a, &.{ root, "primary.aflite" });
        defer a.free(primary_path);
        const primary = try ManagedFileOwnerRef.openAt(a, io, node, ticket.file, secret, fields, grant_secret, primary_path, null);
        errdefer primary.deinit();
        if (history.installation) |*installed| {
            if (selection.rotation == null) try primary.requireWrappingDigest(secret, installed.wrapping_sha256);
        }
        const file_key_id = id: {
            const pin = selection.rotation orelse break :id null;
            try primary.requireWrappingDigest(secret, pin.wrapping_sha256);
            const entry = ticket.file.entry;
            const rotation = if (entry.rotation) |head| head.request else break :id null;
            const matched = if (rotation.sequence == pin.sequence) rotation else entry.committedRotation() orelse break :id null;
            if (matched.sequence != pin.sequence or !std.crypto.timing_safe.eql([32]u8, matched.wrapping_sha256, pin.wrapping_sha256))
                return error.InvalidManagedApplyIdentity;
            break :id try node.rotationFileKeyId(a, io, entry.plan, fields, matched);
        };
        defer if (file_key_id) |id| a.free(id);
        var opened = try openCohortFor(a, io, node, admission.placement, admission.cohort, admission.scope, root, selection.cut, .{
            .scope = transfer.scope,
            .keyring_path = transfer.keyring_path,
        }, .{ .recovered = primary }, file_key_id, history.decoder);
        errdefer {
            opened.replica.deinit();
            opened.lease.deinit();
        }
        if (!opened.selection.matchesCheckpoint(selection)) return error.InvalidManagedApplyIdentity;
        if (recipient_state) |state| try opened.requireSelection(selection, state);
        if (history.installation) |*installed| {
            const lineage = if (opened.replica.decoder_history) |*value| value else return error.IncompleteCheckpointActivation;
            lineage.installation = installed.*;
        }
        opened.replica.cohort = admission.cohort;
        opened.replica.row_scope = admission.scope;
        opened.replica.row_owner = primary;
        opened.replica.placement.record.bootstrap_mode = .persisted;
        var recovered: RecoveredCohortGeneration = .{ .lease = opened.lease, .replica = opened.replica, .primary = primary };
        return recovered.intoReplica();
    }

    /// Mount a fully verified generation under its existing enrollment.
    /// The installer owns the generation and must keep it alive for as long
    /// as the Raft host borrows either owner.
    pub fn openCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, root: []const u8, expected: checkpoint_wire.CohortCut, transfer: policy.SnapshotKeyring) !RecoveredCohortGeneration {
        return self.openCohortGenerationAt(a, io, node, ticket, secret, fields, grant_secret, root, expected, transfer, null);
    }

    /// Switch the durable selection only while the installer has quiesced
    /// the old Raft owner's progress and is ready to replace it.
    pub fn selectCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, selection: CohortSelection, transfer: policy.SnapshotKeyring) !void {
        if (selection.rotation != null) return error.InvalidManagedApplyIdentity;
        const expected = selection.cut;
        try ticket.validate(a);
        if (expected.index < self.wal.store.hard_state.commit_index) return error.InvalidManagedApplyIdentity;
        const root = try node.cohortGenerationPath(a, selection);
        defer a.free(root);
        var opened = try self.openCheckedCohortGeneration(a, io, node, secret, root, expected, transfer, .none);
        defer opened.lease.deinit();
        defer opened.replica.deinit();
        try opened.requireSelection(selection, self.wal.store.hard_state);
        try node.writeCohortSelection(a, io, ticket.entry.plan, opened.selection);
    }

    pub fn openSelectedCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, transfer: policy.SnapshotKeyring) !?RecoveredCohortGeneration {
        try ticket.validate(a);
        const selection = (try node.readCohortSelection(a, io, ticket.entry.plan)) orelse return null;
        try node.syncSelectedRotation(a, io, ticket.entry.plan, selection);
        const root = try node.selectedCohortPath(a, selection);
        defer a.free(root);
        return try self.openCohortGenerationAt(a, io, node, ticket, secret, fields, grant_secret, root, selection.cut, transfer, selection);
    }

    fn openCohortGenerationAt(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, ticket: managed_file.Ticket, secret: []const u8, fields: []const u8, grant_secret: ?[]const u8, root: []const u8, expected: checkpoint_wire.CohortCut, transfer: policy.SnapshotKeyring, selection: ?CohortSelection) !RecoveredCohortGeneration {
        const plan = ticket.entry.plan;
        if (plan.group.group_id != expected.group or plan.replica_id != self.placement.record.replica_id or
            !std.meta.eql(plan.cohort_digest, @as(?[32]u8, expected.cohort))) return error.InvalidManagedApplyIdentity;
        var opened = try self.openCheckedCohortGeneration(a, io, node, secret, root, expected, transfer, .none);
        errdefer {
            opened.replica.deinit();
            opened.lease.deinit();
        }
        if (selection) |selected| {
            if (!opened.selection.matchesCheckpoint(selected)) return error.InvalidManagedApplyIdentity;
        }
        const primary_path = try std.fs.path.join(a, &.{ root, "primary.aflite" });
        defer a.free(primary_path);
        const primary = try ManagedFileOwnerRef.openAt(a, io, node, ticket, secret, fields, grant_secret, primary_path, null);
        errdefer primary.deinit();
        if (!std.meta.eql(opened.receipt, try primary.appliedReceipt())) return error.InvalidManagedApplyIdentity;
        if (selection) |selected| {
            if (selected.rotation) |rotation| try primary.requireWrappingDigest(secret, rotation.wrapping_sha256);
        }

        const cohort = self.cohort.?;
        var scope = self.row_scope.?;
        const members = try a.dupe(CohortReplica, cohort.members);
        errdefer a.free(members);
        const voters = try a.dupe(u64, cohort.voters);
        errdefer a.free(voters);
        if (scope.bounds) |bounds| {
            const start = try a.dupe(u8, bounds.start);
            errdefer a.free(start);
            scope.bounds = .{ .start = start, .end = try a.dupe(u8, bounds.end) };
        }
        opened.replica.cohort = .{ .alloc = a, .members = members, .voters = voters };
        opened.replica.row_scope = scope;
        opened.replica.row_owner = primary;
        return .{ .lease = opened.lease, .replica = opened.replica, .primary = primary };
    }

    fn openCheckedCohortGeneration(self: *Replica, a: std.mem.Allocator, io: std.Io, node: Node, secret: []const u8, root: []const u8, expected: checkpoint_wire.CohortCut, transfer: policy.SnapshotKeyring, wrapping: ReplicaCheckpointWrapping) !CheckedCohortGeneration {
        const cohort = self.cohort orelse return error.InvalidManagedApplyIdentity;
        const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
        const owner = self.row_owner orelse return error.InvalidManagedApplyIdentity;
        const active_key = if (self.wal.snapshot_keyring) |keys| keys.wrapping_key_id else null;
        return openCohortFor(a, io, node, self.placement, cohort, scope, root, expected, transfer, .{ .mounted = .{ .owner = owner, .secret = secret, .wrapping = wrapping } }, active_key, .{ .mounted = if (self.decoder_history) |*lineage| lineage else null });
    }

    const CheckpointPrimary = union(enum) {
        mounted: struct { owner: ManagedFileOwnerRef, secret: []const u8, wrapping: ReplicaCheckpointWrapping },
        recovered: ManagedFileOwnerRef,
    };

    fn readLocalCohortBase(self: *Replica, a: std.mem.Allocator, io: std.Io, authority: checkpoint_wire.Authority, scope: RowScope, voters: []const u64) !checkpoint_wire.CohortManifest {
        const snapshot = self.wal.store.snapshot_state.metadata;
        const boundary = self.wal.store.compactedIndex();
        const conf = snapshot.conf_state;
        if (boundary == 0 or snapshot.index != boundary or self.wal.durableCompletedAppliedIndex() < boundary or
            !std.mem.eql(u64, conf.voters, voters) or conf.voters_outgoing.len != 0 or
            conf.learners.len != 0 or conf.learners_next.len != 0 or conf.auto_leave)
            return error.InvalidManagedApplyIdentity;
        const receipt = try self.wal.publishedSnapshotReceipt(.{ .index = boundary, .term = snapshot.term });
        const wal_keys = self.wal.snapshot_keyring orelse return error.InvalidManagedApplyIdentity;
        const sealed = try storage.snapshot_payload_store.readBoundApplicationManifest(a, io, self.wal.layout.snapshot_dir, receipt, wal_keys);
        defer a.free(sealed);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(sealed, &digest, .{});
        if (sealed.len != receipt.manifest_len or !std.crypto.timing_safe.eql([32]u8, digest, receipt.manifest_digest))
            return error.InvalidManagedApplyIdentity;
        const base = try authority.openCohortManifest(a, .{
            .group = self.placement.record.group_id,
            .term = snapshot.term,
            .index = boundary,
            .donor = self.placement.record.local_node_id,
            .cohort = scope.cohort_digest,
        }, sealed);
        if (receipt.payload_len != base.projection.bytes + base.primary.bytes) return error.InvalidManagedApplyIdentity;
        return base;
    }

    const DecoderHistory = union(enum) {
        archived: []const decoder_lineage.Archive,
        mounted: ?*const decoder_lineage.Verified,
    };

    fn reopenCheckpointOwners(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement, root: []const u8, transfer: policy.SnapshotKeyring, wrapping_key_id: ?[]const u8) !Replica {
        var keys = try ReplicaKeys.resolve(a, io, node, placement);
        defer keys.deinit(a);
        const log_dir = try std.fs.path.join(a, &.{ root, "raft-log" });
        defer a.free(log_dir);
        const snapshots = try std.fs.path.join(a, &.{ root, "snapshots" });
        defer a.free(snapshots);
        const apply_root = try std.fs.path.join(a, &.{ root, "managed-apply" });
        defer a.free(apply_root);
        return openOwners(a, io, node, placement, .{ .root_dir = root, .log_dir = log_dir, .snapshot_dir = snapshots }, apply_root, &keys, transfer, .{ .managed_row_log = true, .wrapping_key_id = wrapping_key_id });
    }

    fn openCohortFor(a: std.mem.Allocator, io: std.Io, node: Node, placement: StoragePlacement, cohort: CohortRoster, scope: RowScope, root: []const u8, expected: checkpoint_wire.CohortCut, transfer: policy.SnapshotKeyring, primary: CheckpointPrimary, wrapping_key_id: ?[]const u8, history: DecoderHistory) !CheckedCohortGeneration {
        const group = placement.record.group_id;
        if (expected.group != group or node.node_id != placement.record.local_node_id or node.store_id != placement.store_id or
            !std.mem.eql(u8, &scope.cohort_digest, &expected.cohort) or std.mem.indexOfScalar(u64, cohort.voters, expected.donor) == null)
            return error.InvalidManagedApplyIdentity;

        const lifecycle = local.storage_db_generation_lifecycle;
        var lease = (try lifecycle.acquirePublishedGenerationReadWithIo(a, root, io)) orelse return error.InvalidReplicaState;
        errdefer lease.deinit();
        const dir = try std.Io.Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
        defer dir.close(io);
        const sealed = try dir.readFileAlloc(io, "cohort.manifest", a, .limited(@import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes));
        defer a.free(sealed);
        var transfer_keys: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint_wire.Authority = .{ .scope = transfer.scope, .provider = transfer_keys.provider() };
        const manifest = try authority.openCohortManifest(a, expected, sealed);

        var candidate = try reopenCheckpointOwners(a, io, node, placement, root, transfer, wrapping_key_id);
        errdefer candidate.deinit();
        const snapshot = candidate.wal.store.snapshot_state.metadata;
        const conf = snapshot.conf_state;
        if (snapshot.index < expected.index or snapshot.term < expected.term or candidate.wal.store.compactedIndex() != snapshot.index or
            candidate.wal.durableCompletedAppliedIndex() < expected.index or candidate.wal.store.hard_state.commit_index < expected.index or
            try candidate.wal.store.storage().lastIndex() < candidate.wal.store.hard_state.commit_index or !std.mem.eql(u64, conf.voters, cohort.voters) or
            conf.voters_outgoing.len != 0 or conf.learners.len != 0 or conf.learners_next.len != 0 or conf.auto_leave)
            return error.InvalidManagedApplyIdentity;
        var manifest_digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(sealed, &manifest_digest, .{});
        candidate.cohort_base = if (snapshot.index == expected.index) selected: {
            const payload = try candidate.wal.publishedSnapshotReceipt(.{ .term = expected.term, .index = expected.index });
            if (payload.payload_len != manifest.primary.bytes + manifest.projection.bytes or payload.manifest_len != sealed.len or
                !std.crypto.timing_safe.eql([32]u8, manifest_digest, payload.manifest_digest)) return error.InvalidManagedApplyIdentity;
            break :selected manifest;
        } else try candidate.readLocalCohortBase(a, io, authority, scope, cohort.voters);
        candidate.decoder_history = switch (history) {
            .archived => |archives| if (archives.len == 0) null else try candidate.readDecoderHistory(a, authority, archives),
            .mounted => |verified| if (verified) |lineage| lineage.* else null,
        };
        if (candidate.decoder_history) |*lineage| {
            if (!std.meta.eql(lineage.published.scope.metadata_incarnation, placement.authority.metadata_incarnation))
                return error.InvalidManagedApplyIdentity;
            try lineage.requireSeal(.{ .cut = expected, .manifest_sha256 = manifest_digest });
            try lineage.requireManifest(group, scope.cohort_digest, manifest);
            try lineage.requireManifest(group, scope.cohort_digest, candidate.cohort_base.?);
        }
        const receipt = switch (primary) {
            .mounted => |mounted| receipt: {
                const primary_path = try std.fs.path.join(a, &.{ root, "primary.aflite" });
                defer a.free(primary_path);
                break :receipt try mounted.owner.verifyCheckpoint(mounted.secret, primary_path, mounted.wrapping);
            },
            .recovered => |opened| try opened.appliedReceipt(),
        };
        {
            candidate.cohort = cohort;
            candidate.row_scope = scope;
            defer {
                candidate.cohort = null;
                candidate.row_scope = null;
            }
            try candidate.restoreRowStateWithPrimary(receipt);
        }
        return .{ .lease = lease, .replica = candidate, .receipt = receipt, .selection = .{ .cut = expected, .manifest_sha256 = manifest_digest } };
    }

    fn requireCohortPrimaryReceipt(expected: ?checkpoint_wire.CohortPrimaryEvidence, receipt: ?AppliedReceipt) !void {
        const wanted: ?AppliedReceipt = if (expected) |evidence| .{
            .term = evidence.position.term,
            .index = evidence.position.index,
            .proof = if (evidence.conditional_outcome) |outcome| .{ .digest = evidence.command_digest, .outcome = outcome } else null,
        } else null;
        if (!std.meta.eql(receipt, wanted)) return error.InvalidManagedApplyIdentity;
    }

    fn restoreCohortDecoder(self: *Replica, decoder: checkpoint_wire.CohortDecoderState) void {
        self.row_activation = if (decoder.initial) |proof| .{ .index = proof.index, .protocol = proof.protocol } else null;
        self.row_operation_activation = if (decoder.operation) |proof| proof.index else null;
        self.row_no_match_activation = if (decoder.no_match) |proof| proof.index else null;
    }

    fn verifyPrimaryProjection(self: *Replica, a: std.mem.Allocator, projected_index: u64, primary: ?AppliedReceipt) !?checkpoint_wire.CohortPrimaryEvidence {
        const compacted = self.wal.store.compactedIndex();
        const base = self.cohort_base;
        if (compacted != (if (base) |checkpoint| checkpoint.cut.index else 0)) return error.InvalidManagedApplyIdentity;
        const inherited = if (base) |checkpoint| checkpoint.primary_receipt else null;
        const digest = (try requirePrimaryCutAfter(self.wal.store.entries_state.items, compacted, projected_index, primary, inherited)) orelse {
            if (primary) |receipt| if (receipt.index <= compacted) return inherited;
            return null;
        };
        const receipt = primary.?;
        const outcome = try self.verifyCommittedRow(a, receipt.term, receipt.index, digest, receipt.proof != null);
        if (outcome != (if (receipt.proof) |proof| proof.outcome else .applied))
            return error.InvalidManagedApplyIdentity;
        return .{
            .position = .{ .term = receipt.term, .index = receipt.index },
            .command_digest = digest,
            .conditional_outcome = if (receipt.proof != null) outcome else null,
        };
    }

    pub fn restoreRowState(self: *Replica) !void {
        errdefer self.restoreCohortDecoder(.{});
        const primary = if (self.row_owner) |owner| try owner.appliedReceipt() else null;
        try self.restoreRowStateWithPrimary(primary);
    }

    fn restoreRowStateWithPrimary(self: *Replica, primary: ?AppliedReceipt) !void {
        self.row_activation = null;
        self.row_operation_activation = null;
        self.row_no_match_activation = null;
        const scope = self.row_scope orelse return;
        const a = self.cohort.?.alloc;
        const group = self.placement.record.group_id;
        const storage_iface = self.wal.store.storage();
        const projected = try self.projection.latestBatch(group);
        const projected_index = if (projected) |batch| batch.commit_index else 0;
        // Accept a projection that committed before the WAL's applied cursor
        // was flushed. An older projection paired with a newer completed
        // cursor would silently skip entries during replay.
        if (projected_index < self.wal.durableCompletedAppliedIndex() or
            projected_index > try storage_iface.lastIndex()) return error.InvalidManagedApplyIdentity;
        if (projected) |batch| {
            if (batch.last_entry_index != projected_index or
                batch.last_entry_term != try storage_iface.term(projected_index)) return error.InvalidManagedApplyIdentity;
        }
        const compacted = self.wal.store.compactedIndex();
        const checkpoint = self.cohort_base;
        if (compacted != (if (checkpoint) |base| base.cut.index else 0) or projected_index < compacted) return error.InvalidManagedApplyIdentity;
        const retained_entries = self.wal.store.entries_state.items;
        _ = try self.verifyPrimaryProjection(a, projected_index, primary);
        if (scope.kind == .document) {
            if (checkpoint) |base| if (!std.meta.eql(base.decoder, checkpoint_wire.CohortDecoderState{})) return error.InvalidManagedApplyIdentity;
            return;
        }
        const applied_entries = retained_entries[0..@intCast(projected_index - compacted)];
        const inherited: checkpoint_wire.CohortDecoderState = if (checkpoint) |base| base.decoder else .{};
        const decoder = try self.verifiedDecoderStateAfter(a, group, applied_entries, compacted, inherited);
        const operation_activation = decoder.operation;
        const no_match_activation = decoder.no_match;
        const activation = decoder.initial orelse {
            if (operation_activation != null or no_match_activation != null) return error.InvalidManagedApplyIdentity;
            return requireLegacyRowEncoding(applied_entries);
        };
        if (activation.protocol != .protected_wal) return error.InvalidManagedApplyIdentity;
        if (activation.index > compacted) try requireLegacyRowEncoding(applied_entries[0..@intCast(activation.index - compacted - 1)]);
        if (operation_activation) |proof| {
            if (proof.protocol != .operation_wal or proof.index <= activation.index) return error.InvalidManagedApplyIdentity;
        }
        if (no_match_activation) |proof| {
            const previous = operation_activation orelse return error.InvalidManagedApplyIdentity;
            if (proof.protocol != .no_match_wal or proof.index <= previous.index) return error.InvalidManagedApplyIdentity;
        }
        const after_activation = applied_entries[@intCast(@max(activation.index, compacted) - compacted)..];
        if (checkpoint != null or self.wal.row_decoder_floor == .operation or self.wal.row_decoder_floor == .no_match) {
            var first_operation_proof = if (inherited.operation) |proof| @as(?u64, proof.index) else null;
            for (after_activation) |entry| {
                if (row_log.hasOperation(entry.data)) {
                    if (first_operation_proof == null) return error.InvalidManagedApplyIdentity;
                } else if (row_log.Activation.isOperationActivation(entry.data) and first_operation_proof == null) {
                    if (operation_activation == null or operation_activation.?.index != entry.index)
                        return error.InvalidManagedApplyIdentity;
                    first_operation_proof = entry.index;
                }
            }
        }
        if (checkpoint != null or self.wal.row_decoder_floor == .no_match) {
            var first_no_match_proof = if (inherited.no_match) |proof| @as(?u64, proof.index) else null;
            for (after_activation) |entry| {
                if (row_log.hasNoMatch(entry.data)) {
                    if (first_no_match_proof == null) return error.InvalidManagedApplyIdentity;
                } else if (row_log.Activation.isNoMatchActivation(entry.data) and first_no_match_proof == null) {
                    if (no_match_activation == null or no_match_activation.?.index != entry.index)
                        return error.InvalidManagedApplyIdentity;
                    first_no_match_proof = entry.index;
                }
            }
        }
        self.restoreCohortDecoder(decoder);
    }

    const ProjectedActivation = struct { index: u64, protocol: row_log.Activation.Protocol };
    const ActivationEvidence = union(enum) {
        wal: struct { entries: []const raft.Entry, compacted: u64, inherited: ?checkpoint_wire.CohortActivation },
        checkpoint: ?checkpoint_wire.CohortActivation,
    };

    fn verifiedDecoderState(self: *Replica, a: std.mem.Allocator, group: u64, entries: []const raft.Entry) !checkpoint_wire.CohortDecoderState {
        return self.verifiedDecoderStateAfter(a, group, entries, 0, .{});
    }

    fn verifiedDecoderStateAfter(self: *Replica, a: std.mem.Allocator, group: u64, entries: []const raft.Entry, compacted: u64, inherited: checkpoint_wire.CohortDecoderState) !checkpoint_wire.CohortDecoderState {
        if (self.decoder_history) |*lineage| {
            const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
            const base = self.cohort_base orelse return error.InvalidManagedApplyIdentity;
            if (base.cut.index != compacted or !std.meta.eql(base.decoder, inherited)) return error.InvalidManagedApplyIdentity;
            try lineage.requireManifest(group, scope.cohort_digest, base);
            // A repeated activation in a retained suffix is still a new WAL
            // entry, even if the projection only retained the original row.
            for (entries) |entry| if (row_log.Activation.hasPrefix(entry.data)) {
                try self.requireEntry(entry);
            };
        }
        const decoder: checkpoint_wire.CohortDecoderState = .{
            .initial = try self.projectedActivation(a, group, activation_key, .{ .wal = .{ .entries = entries, .compacted = compacted, .inherited = inherited.initial } }),
            .operation = try self.projectedActivation(a, group, operation_activation_key, .{ .wal = .{ .entries = entries, .compacted = compacted, .inherited = inherited.operation } }),
            .no_match = try self.projectedActivation(a, group, no_match_activation_key, .{ .wal = .{ .entries = entries, .compacted = compacted, .inherited = inherited.no_match } }),
        };
        decoder.validate(null) catch return error.InvalidManagedApplyIdentity;
        return decoder;
    }

    /// Validate an installed projection against an authenticated manifest.
    /// Historical proofs are eligible only at their inherited positions.
    pub fn requireCheckpointDecoderState(self: *Replica, a: std.mem.Allocator, expected: checkpoint_wire.CohortDecoderState) !void {
        return self.requireCheckpointDecoderStateFrom(&self.projection, a, expected, self.cohort_base);
    }

    fn requireCheckpointDecoderStateFrom(self: *Replica, projection: *apply.RaftApplyStore, a: std.mem.Allocator, expected: checkpoint_wire.CohortDecoderState, manifest: ?checkpoint_wire.CohortManifest) !void {
        const group = self.placement.record.group_id;
        expected.validate(null) catch return error.InvalidManagedApplyIdentity;
        if (self.decoder_history) |*lineage| {
            const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
            const base = manifest orelse return error.InvalidManagedApplyIdentity;
            if (!std.meta.eql(expected, base.decoder)) return error.InvalidManagedApplyIdentity;
            try lineage.requireManifest(group, scope.cohort_digest, base);
        }
        _ = try self.projectedActivationFrom(projection, a, group, activation_key, .{ .checkpoint = expected.initial });
        _ = try self.projectedActivationFrom(projection, a, group, operation_activation_key, .{ .checkpoint = expected.operation });
        _ = try self.projectedActivationFrom(projection, a, group, no_match_activation_key, .{ .checkpoint = expected.no_match });
    }

    fn projectedActivation(self: *Replica, a: std.mem.Allocator, group: u64, comptime key: []const u8, evidence: ActivationEvidence) !?checkpoint_wire.CohortActivation {
        return self.projectedActivationFrom(&self.projection, a, group, key, evidence);
    }

    const DecoderPage = if (linked) apply.projection_wire.GroupStatePage else apply.GroupStatePage;

    fn decoderPage(projection: *apply.RaftApplyStore, a: std.mem.Allocator, group: u64, comptime key: []const u8) !DecoderPage {
        return projection.groupStatePageInRange(a, group, .{
            .start = key,
            .end = key ++ "\x00",
        }, null, 1, row_log.Activation.max_encoded_bytes + 128);
    }

    fn decoderValue(page: *const DecoderPage, key: []const u8) !?[]const u8 {
        if (page.entries.len == 0) return null;
        const record = page.entries[0];
        if (!std.mem.eql(u8, record.key, key) or record.value.len <= 8) return error.InvalidManagedApplyIdentity;
        return record.value;
    }

    fn readDecoderHistory(self: *Replica, a: std.mem.Allocator, authority: checkpoint_wire.Authority, archives: []const decoder_lineage.Archive) !decoder_lineage.Verified {
        const group = self.placement.record.group_id;
        var initial = try decoderPage(&self.projection, a, group, activation_key);
        defer initial.deinit(a);
        var operation = try decoderPage(&self.projection, a, group, operation_activation_key);
        defer operation.deinit(a);
        var no_match = try decoderPage(&self.projection, a, group, no_match_activation_key);
        defer no_match.deinit(a);
        const verified = try decoder_lineage.recover(a, authority, archives, .{
            .initial = try decoderValue(&initial, activation_key),
            .operation = try decoderValue(&operation, operation_activation_key),
            .no_match = try decoderValue(&no_match, no_match_activation_key),
        });
        if (verified.published.scope.data_group != group or
            !std.meta.eql(verified.published.scope.metadata_incarnation, self.placement.authority.metadata_incarnation))
            return error.InvalidManagedApplyIdentity;
        return verified;
    }

    fn projectedActivationFrom(self: *Replica, projection: *apply.RaftApplyStore, a: std.mem.Allocator, group: u64, comptime key: []const u8, evidence: ActivationEvidence) !?checkpoint_wire.CohortActivation {
        var page = try decoderPage(projection, a, group, key);
        defer page.deinit(a);
        const inherited = switch (evidence) {
            .checkpoint => |proof| proof,
            .wal => |retained| retained.inherited,
        };
        const value = (try decoderValue(&page, key)) orelse {
            if (inherited != null) return error.InvalidManagedApplyIdentity;
            return null;
        };
        const index = std.mem.readInt(u64, value[0..8], .big);
        if (index == 0) return error.InvalidManagedApplyIdentity;
        const activation = try row_log.Activation.decode(value[8..]);
        const proof = checkpoint_wire.CohortActivation.identify(index, activation.challenge.term, activation.challenge.protocol, value[8..]);
        if (inherited) |expected| {
            if (!std.meta.eql(expected, proof)) return error.InvalidManagedApplyIdentity;
            if (self.decoder_history) |*lineage| {
                const scope = self.row_scope orelse return error.InvalidManagedApplyIdentity;
                if (scope.kind == .document or scope.bounds == null or self.cohort == null)
                    return error.InvalidManagedApplyIdentity;
                if (try lineage.inherited(proof)) return proof;
            }
        } else {
            if (evidence != .wal) return error.InvalidManagedApplyIdentity;
            const retained = evidence.wal;
            // The activation must already be in the WAL even when its
            // commit cursor is behind the durable projection.
            if (index <= retained.compacted or index - retained.compacted > retained.entries.len) return error.InvalidManagedApplyIdentity;
            const entry = retained.entries[@intCast(index - retained.compacted - 1)];
            if (entry.index != index or entry.term != proof.term or entry.entry_type != .normal or !std.mem.eql(u8, entry.data, value[8..]))
                return error.InvalidManagedApplyIdentity;
        }
        try self.verifyActivation(activation, proof.term);
        return proof;
    }

    fn requireLegacyRowEncoding(entries: []const raft.Entry) !void {
        for (entries) |entry| {
            if (row_log.hasConditions(entry.data) or row_log.Activation.hasPrefix(entry.data))
                return error.InvalidManagedApplyIdentity;
        }
    }

    /// Return the WAL command digest when the published projection includes
    /// the Lite receipt. A receipt ahead of that cut is checked against the
    /// WAL, and the normal apply path publishes its projection on replay.
    fn requirePrimaryCut(entries: []const raft.Entry, projected: u64, primary: ?AppliedReceipt) !?[32]u8 {
        return requirePrimaryCutAfter(entries, 0, projected, primary, null);
    }

    fn requirePrimaryCutAfter(entries: []const raft.Entry, compacted: u64, projected: u64, primary: ?AppliedReceipt, checkpoint: ?checkpoint_wire.CohortPrimaryEvidence) !?[32]u8 {
        if (projected < compacted or projected - compacted > entries.len) return error.InvalidManagedApplyIdentity;
        var covered_digest: ?[32]u8 = null;
        const applied = if (primary) |position| entry: {
            if (position.index <= compacted) {
                try requireCohortPrimaryReceipt(checkpoint, primary);
                break :entry compacted;
            }
            if (position.index - compacted > entries.len or position.term == 0)
                return error.InvalidManagedApplyIdentity;
            const entry = entries[@intCast(position.index - compacted - 1)];
            if (entry.index != position.index or entry.term != position.term or entry.entry_type != .normal or
                !row_log.looksLike(entry.data)) return error.InvalidManagedApplyIdentity;
            if (row_log.hasConditions(entry.data) != (position.proof != null))
                return error.InvalidManagedApplyIdentity;
            if (position.proof != null or position.index <= projected) {
                var digest: [32]u8 = undefined;
                std.crypto.hash.Blake3.hash(entry.data, &digest, .{});
                if (position.proof) |proof| {
                    if (!std.crypto.timing_safe.eql([32]u8, digest, proof.digest))
                        return error.InvalidManagedApplyIdentity;
                }
                if (position.index <= projected) covered_digest = digest;
            }
            break :entry position.index;
        } else absent: {
            try requireCohortPrimaryReceipt(checkpoint, null);
            break :absent compacted;
        };
        if (applied < projected) {
            for (entries[@intCast(applied - compacted)..@intCast(projected - compacted)]) |entry| {
                if (row_log.looksLike(entry.data)) return error.InvalidManagedApplyIdentity;
            }
        }
        return covered_digest;
    }

    pub fn verifyCommittedRow(self: *Replica, a: std.mem.Allocator, term: u64, index: u64, digest: [32]u8, conditional: bool) !row_log.Outcome {
        const group = self.placement.record.group_id;
        const max_bytes = if (conditional) row_log.Projection.max_encoded_bytes else row_log.Projection.legacy_bytes;
        const receipt = if (linked) native: {
            var committed = try self.projection.committedNormalEntry(group, term, index, max_bytes);
            defer committed.deinit();
            break :native try row_log.Projection.decode(committed.bytes());
        } else local: {
            const committed = try self.projection.committedNormalEntry(a, group, term, index, max_bytes);
            defer a.free(committed);
            break :local try row_log.Projection.decode(committed);
        };
        if ((receipt.outcome != null) != conditional or !std.crypto.timing_safe.eql([32]u8, digest, receipt.digest)) return error.InvalidManagedApplyIdentity;
        return receipt.outcome orelse .applied;
    }

    pub fn validateRecoveredEntry(ptr: *anyopaque, entry: raft.Entry) !void {
        const self: *Replica = @ptrCast(@alignCast(ptr));
        try self.requireEntry(entry);
    }

    pub fn proposalAdmission(self: *Replica) raft.ProposalAdmission {
        return .{ .ptr = self, .check = checkProposals };
    }

    fn checkProposals(ptr: *anyopaque, ctx: raft.ProposalAdmission.Context) !void {
        const self: *Replica = @ptrCast(@alignCast(ptr));
        if (ctx.group_id != self.placement.record.group_id) return error.InvalidManagedApplyIdentity;
        if (self.membership_slot) |slot| {
            try slot.requireMounted(&self.wal, self.placement);
            return slot.requireProposal(ctx);
        }
        if (self.native_writer != null) {
            if (ctx.proposed_entries.len != 1) return error.Forbidden;
            const entry = ctx.proposed_entries[0];
            try self.requireEntry(entry);
            // Raft appends an empty normal entry when it becomes leader.
            if (entry.data.len == 0) return;
            if (self.nativeRetirement() != null) return error.NativePrimaryRetired;
            const admitted = self.admitted_native_digest orelse return error.Forbidden;
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(entry.data, &digest, .{});
            if (!std.crypto.timing_safe.eql([32]u8, admitted, digest)) return error.Forbidden;
            return;
        }
        for (ctx.proposed_entries) |entry| {
            if (row_log.Activation.hasPrefix(entry.data)) {
                if (entry.entry_type != .normal or ctx.proposed_entries.len != 1) return error.Forbidden;
                const term = self.admitted_activation_term orelse return error.Forbidden;
                const proof = try row_log.Activation.decode(entry.data);
                if (proof.challenge.protocol == .no_match_wal) {
                    const tracked = self.row_operation_activation orelse return error.TableTopologyProtocolUpgradeRequired;
                    if (self.row_no_match_activation != null) return error.TableTopologyProtocolUpgradeRequired;
                    if (tracked > ctx.applied_index) return error.ReadUnavailable;
                } else if (proof.challenge.protocol == .operation_wal) {
                    const conditional = self.conditionalActivationIndex() orelse return error.TableTopologyProtocolUpgradeRequired;
                    if (self.row_operation_activation != null) return error.TableTopologyProtocolUpgradeRequired;
                    if (conditional > ctx.applied_index) return error.ReadUnavailable;
                } else {
                    if (self.conditionalActivationIndex() != null or proof.challenge.protocol != .protected_wal)
                        return error.TableTopologyProtocolUpgradeRequired;
                }
                try self.verifyActivation(proof, term);
                continue;
            }
            try self.requireEntry(entry);
            if (row_log.hasConditions(entry.data)) {
                const activation = self.conditionalActivationIndex() orelse return error.TableTopologyProtocolUpgradeRequired;
                if (activation > ctx.applied_index) return error.ReadUnavailable;
            }
            if (row_log.hasOperation(entry.data)) {
                const cut = self.row_operation_activation orelse return error.TableTopologyProtocolUpgradeRequired;
                if (cut > ctx.applied_index) return error.ReadUnavailable;
                const command = try row_log.decode(entry.data);
                if (command.operation.?.observed_index > ctx.applied_index) return error.ReadUnavailable;
            }
            if (row_log.hasNoMatch(entry.data)) {
                const cut = self.row_no_match_activation orelse return error.TableTopologyProtocolUpgradeRequired;
                if (cut > ctx.applied_index) return error.ReadUnavailable;
            }
            if (!row_log.looksLike(entry.data)) continue;
            const expected = self.admitted_row_digest orelse return error.Forbidden;
            var actual: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(entry.data, &actual, .{});
            if (ctx.proposed_entries.len != 1 or !std.crypto.timing_safe.eql([32]u8, expected, actual)) return error.Forbidden;
        }
    }

    /// This placement owns the live projection only. Peer and retained
    /// snapshots require separate admission and cannot use the general builder.
    pub fn projectionBuilder(self: *Replica) application.SnapshotBuilder {
        return .{ .ptr = self, .vtable = &.{ .build_snapshot = denySnapshotExport, .install_snapshot = denySnapshotInstall, .apply_batch = applyBatch } };
    }

    fn denySnapshotExport(_: *anyopaque, _: std.mem.Allocator, _: u64) ![]u8 {
        return error.ManagedApplySnapshotProtectionRequired;
    }

    fn denySnapshotInstall(_: *anyopaque, _: std.mem.Allocator, _: u64, _: u64, _: []const u8) !void {
        return error.ManagedApplySnapshotProtectionRequired;
    }

    // A recovered projection may lead the WAL's completed cursor. Accept its
    // replayed prefix, but never let a gap reach a primary or a decoder fence.
    fn requireOrderedBatch(self: *Replica, batch: application.ApplyBatch, entries: []const application.DecodedCommittedEntry) !u64 {
        if (entries.len == 0 or entries[entries.len - 1].index != batch.commit_index)
            return error.InvalidCommittedEntriesEncoding;
        for (entries, 0..) |entry, i| {
            if (entry.index == 0 or entry.term == 0 or (i != 0 and entry.index - 1 != entries[i - 1].index))
                return error.InvalidCommittedEntriesEncoding;
        }
        const latest = try self.projection.latestBatch(batch.group_id);
        const applied = if (latest) |prior| prior.commit_index else 0;
        if (entries[0].index > applied +| 1) return error.InvalidCommittedEntriesEncoding;
        return applied;
    }

    fn applyBatch(ptr: *anyopaque, batch: application.ApplyBatch) !void {
        const self: *Replica = @ptrCast(@alignCast(ptr));
        if (batch.group_id != self.placement.record.group_id) return error.InvalidManagedApplyIdentity;
        if (self.native_writer != null) return self.applyNativeBatch(batch);
        if (self.row_scope == null) return self.applyProjection(batch);
        const a = self.cohort.?.alloc;
        const entries = try application.decodeCommittedEntries(a, batch.entries_bytes);
        defer a.free(entries);
        if (self.membership_slot) |slot| {
            try slot.requireMounted(&self.wal, self.placement);
            const projected = try self.projection.latestBatch(batch.group_id) orelse return error.MembershipEntryUnavailable;
            try slot.requireApplied(&self.wal, projected.commit_index, batch.commit_index, entries);
            return self.applyProjection(batch);
        }
        var native: usize = 0;
        var activation = self.row_activation;
        var operation_activation = self.row_operation_activation;
        var no_match_activation = self.row_no_match_activation;
        var projected_proofs: usize = 0;
        var projected_proof_bytes: usize = 0;
        _ = try self.requireOrderedBatch(batch, entries);
        for (entries) |entry| {
            try self.requireCommand(entry);
            if (row_log.looksLike(entry.data)) native += 1;
            const activation_index = if (activation) |current| current.index else entry.index;
            if (row_log.hasConditions(entry.data) and activation_index >= entry.index)
                return error.TableTopologyProtocolUpgradeRequired;
            if (row_log.hasOperation(entry.data) and (operation_activation orelse entry.index) >= entry.index)
                return error.TableTopologyProtocolUpgradeRequired;
            if (row_log.hasNoMatch(entry.data) and (no_match_activation orelse entry.index) >= entry.index)
                return error.TableTopologyProtocolUpgradeRequired;
            if (row_log.Activation.hasPrefix(entry.data)) {
                const previous_count = projected_proofs;
                const proof = try row_log.Activation.decode(entry.data);
                if (proof.challenge.protocol == .no_match_wal) {
                    const previous = operation_activation orelse return error.InvalidManagedApplyIdentity;
                    if (entry.index <= previous) return error.InvalidManagedApplyIdentity;
                    if (no_match_activation == null) no_match_activation = entry.index;
                    if (no_match_activation.? == entry.index) projected_proofs += 1;
                } else if (proof.challenge.protocol == .operation_wal) {
                    if (entry.index <= activation_index) return error.InvalidManagedApplyIdentity;
                    if (operation_activation == null) operation_activation = entry.index;
                    if (operation_activation.? == entry.index) projected_proofs += 1;
                } else {
                    if (activation == null) activation = .{ .index = entry.index, .protocol = proof.challenge.protocol };
                    if (activation.?.index == entry.index) projected_proofs += 1;
                }
                if (projected_proofs != previous_count) projected_proof_bytes += entry.data.len;
            }
        }
        if (native == 0 and projected_proofs == 0) return self.applyProjection(batch);

        // The private store commits the rows and Raft position together.
        // Its durable receipt makes replay safe if projection publication
        // or the WAL applied-index update subsequently fails.
        const Digest = std.crypto.hash.Blake3;
        const redacted = try a.alloc([row_log.Projection.max_encoded_bytes]u8, native);
        defer a.free(redacted);
        const max_overhead = @max(activation_put_prefix.len, operation_activation_put_prefix.len, no_match_activation_put_prefix.len) + 8;
        const projected_activations = try a.alloc(u8, projected_proof_bytes + max_overhead * projected_proofs);
        defer a.free(projected_activations);
        var next_proof: usize = 0;
        var next: usize = 0;
        const durable_applied = self.wal.durableCompletedAppliedIndex();
        for (entries) |*entry| {
            var data = entry.data;
            const prefix: ?[]const u8 = if (!row_log.Activation.hasPrefix(data))
                null
            else if (activation != null and activation.?.index == entry.index)
                activation_put_prefix
            else if (operation_activation != null and operation_activation.? == entry.index)
                operation_activation_put_prefix
            else if (no_match_activation != null and no_match_activation.? == entry.index)
                no_match_activation_put_prefix
            else
                null;
            if (prefix) |put| {
                const output = projected_activations[next_proof..];
                next_proof += put.len + 8 + data.len;
                @memcpy(output[0..put.len], put);
                std.mem.writeInt(u64, output[put.len..][0..8], entry.index, .big);
                const end = put.len + 8 + data.len;
                @memcpy(output[put.len + 8 .. end], data);
                data = output[0..end];
            } else if (row_log.looksLike(data)) {
                const activated = if (activation) |current| current.index < entry.index else false;
                const receipt = if (activated)
                    try self.row_owner.?.applyVersionedRows(entry.term, entry.index, data, durable_applied)
                else legacy: {
                    try self.row_owner.?.applyRows(entry.term, entry.index, data);
                    var digest: [32]u8 = undefined;
                    Digest.hash(data, &digest, .{});
                    break :legacy row_log.Projection{ .digest = digest };
                };
                data = receipt.encode(&redacted[next]);
                next += 1;
            }
            entry.data = data;
        }
        const bytes = try application.encodeCommittedEntries(a, entries);
        defer a.free(bytes);
        try self.applyProjection(.{ .group_id = batch.group_id, .commit_index = batch.commit_index, .entries_bytes = bytes });
        self.row_activation = activation;
        self.row_operation_activation = operation_activation;
        self.row_no_match_activation = no_match_activation;
    }

    fn applyNativeBatch(self: *Replica, batch: application.ApplyBatch) !void {
        const writer = &self.native_writer.?;
        const a = writer.alloc;
        const entries = try application.decodeCommittedEntries(a, batch.entries_bytes);
        defer a.free(entries);
        const applied = try self.requireOrderedBatch(batch, entries);
        const projected = try a.dupe(application.DecodedCommittedEntry, entries);
        defer a.free(projected);
        const digests = try a.alloc([NativeWriter.digest_frame.len + 32]u8, entries.len);
        defer a.free(digests);
        var retirement = writer.retirement;
        var retirement_projection: [NativeWriter.max_projection_bytes]u8 = undefined;
        for (entries, projected, digests) |entry, *projection, *digest| {
            if (entry.entry_type != .normal) return error.InvalidNativePrimaryReadiness;
            if (entry.data.len == 0) {
                if (retirement) |receipt| if (receipt.index == entry.index) return error.ConflictingDataApplyBatch;
            } else {
                const command = try NativeWriter.decodeCommand(entry.data, writer.plan.digest);
                const fenced = if (retirement) |receipt| receipt.index < entry.index else false;
                if (command == .retirement and !fenced) {
                    const receipt: NativeRetirement = .{ .term = entry.term, .index = entry.index, .intent = command.retirement };
                    if (retirement) |prior| if (!std.meta.eql(prior, receipt)) return error.ConflictingDataApplyBatch;
                    retirement = receipt;
                    projection.data = receipt.encodeProjection(&retirement_projection);
                } else {
                    if (retirement) |receipt| if (receipt.index == entry.index) return error.ConflictingDataApplyBatch;
                    const tag = if (fenced) NativeWriter.fenced_frame else NativeWriter.digest_frame;
                    @memcpy(digest[0..tag.len], tag);
                    std.crypto.hash.Blake3.hash(entry.data, digest[tag.len..], .{});
                    projection.data = digest;
                }
            }
            if (entry.index <= applied) try self.verifyNativeProjection(a, batch.group_id, projection.*);
        }
        const projection_bytes = try application.encodeCommittedEntries(a, projected);
        defer a.free(projection_bytes);

        // A committed fence must stop admissions even if applying the
        // preceding data or publishing the projection needs a retry.
        writer.retirement = retirement;
        var document_position: ?OrderedApplyReceipt = null;
        for (entries) |entry| {
            if (retirement) |receipt| if (entry.index >= receipt.index) break;
            if (entry.data.len == 0 or entry.index <= applied) continue;
            try writer.apply(try writer.payload(entry.data), entry.term, entry.index);
            document_position = .{ .term = entry.term, .index = entry.index };
        }
        // The primary persists each row and its ordered receipt atomically.
        // Publish the apply watermark only after the primary is durable.
        if (document_position != null) try writer.sync();
        try self.applyProjection(.{ .group_id = batch.group_id, .commit_index = batch.commit_index, .entries_bytes = projection_bytes });
        if (document_position) |position| writer.document_position = position;
    }

    fn verifyNativeProjection(self: *Replica, a: std.mem.Allocator, group: u64, entry: application.DecodedCommittedEntry) !void {
        if (linked) {
            var prior = try self.projection.committedNormalEntry(group, entry.term, entry.index, NativeWriter.max_projection_bytes);
            defer prior.deinit();
            if (!std.mem.eql(u8, prior.bytes(), entry.data)) return error.ConflictingDataApplyBatch;
        } else {
            const prior = try self.projection.committedNormalEntry(a, group, entry.term, entry.index, NativeWriter.max_projection_bytes);
            defer a.free(prior);
            if (!std.mem.eql(u8, prior, entry.data)) return error.ConflictingDataApplyBatch;
        }
    }

    fn applyProjection(self: *Replica, batch: application.ApplyBatch) !void {
        if (linked)
            try self.projection.applyBatch(batch.group_id, batch.commit_index, batch.entries_bytes)
        else
            try self.projection.snapshotBuilder().applyBatch(batch);
    }

    fn hasPath(io: std.Io, root: []const u8, leaf: []const u8, kind: std.Io.File.Kind) !bool {
        var buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = std.fmt.bufPrint(&buf, "{s}/{s}", .{ root, leaf }) catch return error.NameTooLong;
        const stat = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        if (stat.kind != kind) return error.InvalidReplicaState;
        return true;
    }

    fn hasEnvelope(a: std.mem.Allocator, io: std.Io, root: []const u8, directory: []const u8) !bool {
        const path = try std.fs.path.join(a, &.{ root, directory });
        defer a.free(path);
        return hasPath(io, path, "directory.key", .file);
    }

    fn closePersistence(self: *Replica) void {
        self.wal.deinit();
        self.projection.deinit();
    }

    pub fn deinit(self: *Replica) void {
        if (self.membership_slot) |slot| slot.destroy();
        if (self.native_writer) |*writer| writer.deinit();
        self.closePersistence();
        if (self.recovered_owner) |*owner| {
            owner.primary.deinit();
            owner.lease.deinit();
            if (owner.incoming_lock) |held| held.file.close(held.io);
        }
        if (self.cohort) |cohort| {
            cohort.alloc.free(cohort.voters);
            cohort.alloc.free(cohort.members);
            if (self.row_scope.?.bounds) |bounds| {
                cohort.alloc.free(bounds.start);
                cohort.alloc.free(bounds.end);
            }
        }
        self.* = undefined;
    }
};

/// Exercise the projection and WAL owners behind the historical verifier
/// with the same authenticated roster and signed decoder rows as the decision.
pub const decoder_testing = if (@import("builtin").is_test) struct {
    const A = std.mem.Allocator;

    fn sealFile(a: A, authority: checkpoint_wire.Authority, id: local.common_secret_record.Identity, header: []const u8, bytes: []const u8, path: []const u8) !checkpoint_wire.CohortFile {
        const io = std.testing.io;
        const output = try std.Io.Dir.cwd().createFile(io, path, .{ .exclusive = true, .permissions = .fromMode(0o600) });
        defer output.close(io);
        var buffer: [4096]u8 = undefined;
        var writer = output.writer(io, &buffer);
        var sealed = try local.storage_encrypted_backup.Sealer.initScoped(a, io, authority.provider, id, header, &writer.interface);
        defer sealed.deinit(a);
        try sealed.interface.writeAll(bytes);
        try sealed.finish();
        try writer.end();
        try output.sync(io);
        return checkpoint_wire.CohortFile.measure(io, path);
    }

    pub fn components(a: A, directory: []const u8, authority: checkpoint_wire.Authority, comptime name: []const u8, policy_digest: [32]u8, manifest: *checkpoint_wire.CohortManifest, rows: decoder_lineage.Rows) !void {
        const projection_path = try std.fs.path.join(a, &.{ directory, name ++ ".projection" });
        defer a.free(projection_path);
        const primary_path = try std.fs.path.join(a, &.{ directory, name ++ ".primary" });
        defer a.free(primary_path);
        const body = try @import("storage/shard_state_store.zig").encodeGroupStateSnapshot(a, .{ .start = "", .end = "" }, &.{
            .{ .key = Replica.activation_key, .value = rows.initial.? },
            .{ .key = Replica.operation_activation_key, .value = rows.operation.? },
            .{ .key = Replica.no_match_activation_key, .value = rows.no_match.? },
        }, &.{});
        defer a.free(body);
        var key: [224]u8 = undefined;
        const materialization: [16]u8 = @splat(@intCast(manifest.cut.index));
        manifest.projection = try sealFile(a, authority, try authority.cohortProjectionIdentity(manifest.cut, &key), &materialization, body, projection_path);
        const header = local.storage_lite_protected_documents.Table.replicaCheckpointManifest(policy_digest, null);
        manifest.primary = try sealFile(a, authority, try authority.cohortPrimaryIdentity(manifest.cut, &key), &header, &.{ 0, 0, 0, 0 }, primary_path);
    }

    pub fn reopen(a: A, directory: []const u8, authority: checkpoint_wire.Authority, transfer: policy.SnapshotKeyring, archive: decoder_lineage.Archive, last_row: []u8) !void {
        const t = std.testing;
        const io = t.io;
        const next = archive.anchors.next;
        const seal = archive.anchors.target.converted;
        const cut = seal.cut;
        const scope = next.scope;
        const incoming = next.replicas[next.replicas.len - 1].identity;
        const root = try std.fmt.allocPrint(a, "{s}/{d}", .{ directory, incoming.node_id });
        defer a.free(root);
        try t.expectEqual(incoming.root_incarnation, (try local.storage_db_root_identity.load(a, io, root)).incarnation);
        const node: Node = .{
            .node_id = incoming.node_id,
            .store_id = incoming.store_id,
            .replica_root_dir = root,
            .registry = .{ .directory = directory },
            .snapshot_registry = .{ .directory = directory },
        };
        const placement: StoragePlacement = .{
            .authority = .{ .metadata_group_id = scope.range.metadata_group_id, .metadata_incarnation = scope.range.metadata_incarnation },
            .metadata_epoch = archive.anchors.snapshot_index,
            .store_id = node.store_id,
            .root_incarnation = incoming.root_incarnation,
            .record = .{ .group_id = cut.group, .replica_id = next.replicas.len, .local_node_id = node.node_id, .bootstrap_mode = .empty },
            .serving_state = .bootstrapping,
            .namespace = scope.range.namespace,
            .policy_id = .{ .bytes = scope.primary_policy },
        };
        var keys = try Replica.ReplicaKeys.resolve(a, io, node, placement);
        defer keys.deinit(a);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, root, cut.group, node.node_id);
        defer layout.deinit(a);
        const apply_root = try std.fs.path.join(a, &.{ layout.root_dir, "managed-apply" });
        defer a.free(apply_root);
        const voters = try a.alloc(u64, next.replicas.len);
        defer a.free(voters);
        for (voters, next.replicas) |*voter, *member| voter.* = member.identity.node_id;
        {
            const projection_path = try std.fs.path.join(a, &.{ directory, "converted.projection" });
            defer a.free(projection_path);
            const primary_path = try std.fs.path.join(a, &.{ directory, "converted.primary" });
            defer a.free(primary_path);
            var files = try authority.openCohortFiles(a, io, cut, archive.converted_manifest, projection_path, primary_path);
            defer files.deinit(io);
            var staged = try Replica.openOwners(a, io, node, placement, layout, apply_root, &keys, transfer, .{ .create = true, .managed_row_log = true });
            defer staged.closePersistence();
            const projection = files.manifest.projection;
            try staged.projection.stageCohortProjection(a, cut.group, .{ .term = cut.term, .index = cut.index }, projection_path, projection.bytes, projection.sha256);
            try staged.wal.seedCohortCheckpoint(.{
                .term = cut.term,
                .index = cut.index,
                .conf_state = .{ .voters = voters },
            }, .{ .current_term = cut.term }, checkpoint_wire.CohortPayload{ .io = io, .files = files, .sealed_manifest = archive.converted_manifest });
        }

        var opened = try Replica.openOwners(a, io, node, placement, layout, apply_root, &keys, transfer, .{ .managed_row_log = true });
        defer opened.closePersistence();
        const payload = try opened.wal.publishedSnapshotReceipt(.{ .term = cut.term, .index = cut.index });
        try t.expectEqual(seal.manifest_sha256, payload.manifest_digest);
        const base = try authority.openCohortManifest(a, cut, archive.converted_manifest);
        opened.cohort_base = base;
        const members = try a.dupe(Replica.CohortReplica, next.replicas);
        defer a.free(members);
        opened.cohort = .{ .alloc = a, .members = members, .voters = voters };
        defer opened.cohort = null;
        opened.row_scope = .{ .cohort_digest = cut.cohort, .kind = .relational, .bounds = .{ .start = "", .end = "" } };
        try t.expectError(error.InvalidManagedApplyIdentity, opened.restoreRowState());
        opened.decoder_history = try opened.readDecoderHistory(a, authority, &.{archive});
        try opened.restoreRowState();
        try opened.requireCheckpointDecoderState(a, base.decoder);
        try t.expectEqual(@as(?u64, 1), opened.conditionalActivationIndex());
        try t.expectEqual(@as(?u64, 2), opened.row_operation_activation);
        try t.expectEqual(@as(?u64, 3), opened.row_no_match_activation);

        // The exact same archived signature cannot authorize a new entry.
        const replay: raft.Entry = .{ .index = cut.index + 1, .term = base.decoder.no_match.?.term, .data = last_row[8..] };
        try t.expectError(error.InvalidManagedApplyIdentity, opened.requireEntry(replay));
        try t.expectError(error.InvalidManagedApplyIdentity, opened.verifiedDecoderStateAfter(a, cut.group, &.{replay}, cut.index, base.decoder));
        opened.cohort_base.?.decoder.operation.?.proof_sha256[0] ^= 1;
        try t.expectError(error.InvalidManagedApplyIdentity, opened.restoreRowState());
        try t.expect(opened.conditionalActivationIndex() == null);
    }
} else struct {};

test "controlled native replica publishes the encrypted primary with WAL and apply state" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const physical = try local.storage_db_root_identity.loadOrCreate(a, io, root);
    const cfg: @import("runtime.zig").DataServerConfig = .{
        .replica_root_dir = root,
        .store_registration = .{ .store_id = 19, .node_id = 4 },
        .primary_key_registry = .{ .directory = root },
    };
    const authority: Authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') };
    const id = try policy.PolicyId.parse("00112233445566778899aabbccddeeff");
    const tm = @import("../metadata/table_manager.zig");
    var tables = [_]tm.TableRecord{.{ .name = "accounts", .table_id = 7, .storage = .{ .primary_key_policy_id = id }, .desired_replica_count = 3 }};
    var ranges = [_]tm.RangeRecord{.{ .group_id = 31, .range_id = 9, .table_id = 7, .start_key = "a", .end_key = "z", .doc_identity_shard_id = 31, .doc_identity_range_id = 9 }};
    var peers: [2][:0]u8 = undefined;
    var initialized: usize = 0;
    defer for (peers[0..initialized]) |path| a.free(path);
    const peer_names = [_][]const u8{ "node-8", "node-12" };
    for (&peers, peer_names) |*path, name| {
        try tmp.dir.createDir(io, name, .default_dir);
        path.* = try tmp.dir.realPathFileAlloc(io, name, a);
        initialized += 1;
    }
    const physical8 = try local.storage_db_root_identity.loadOrCreate(a, io, peers[0]);
    const physical12 = try local.storage_db_root_identity.loadOrCreate(a, io, peers[1]);
    var stores = [_]tm.StoreRecord{
        .{ .store_id = 19, .node_id = 4, .api_url = "http://store-19", .replica_root_incarnation = physical.incarnation },
        .{ .store_id = 20, .node_id = 8, .api_url = "http://store-20", .replica_root_incarnation = physical8.incarnation },
        .{ .store_id = 21, .node_id = 12, .api_url = "http://store-21", .replica_root_incarnation = physical12.incarnation },
    };
    const signing = local.storage_db_root_signing_identity;
    const enrollment = @import("../metadata/store_root_enrollment.zig");
    const enrollment_path = try std.fmt.allocPrintSentinel(a, "{s}/enrollments", .{root}, 0);
    defer a.free(enrollment_path);
    var enrollment_db = try local.storage_docstore.DocStore.open(a, enrollment_path.ptr, .{});
    defer enrollment_db.close();
    {
        var txn = try enrollment_db.beginWriteTxn();
        errdefer txn.abort();
        for ([_][]const u8{ root, peers[0], peers[1] }, &stores) |path, *store| {
            var signing_root = try signing.loadOrCreate(a, io, path);
            defer std.crypto.secureZero(u8, &signing_root.seed);
            var pq = try signing.preparePqIdentity(a, io, path);
            defer std.crypto.secureZero(u8, &pq.seed);
            var pq_pair = try signing.MLDSA87.KeyPair.generateDeterministic(pq.seed);
            defer std.crypto.secureZero(u8, std.mem.asBytes(&pq_pair.secret_key));
            store.replica_root_public_key = signing_root.public_key;
            const record = try std.json.Stringify.valueAlloc(a, enrollment.Identity{
                .metadata_incarnation = authority.metadata_incarnation,
                .node_id = store.node_id,
                .store_id = store.store_id,
                .root_incarnation = store.replica_root_incarnation,
                .public_key = signing_root.public_key,
                .pq_key_id = pq.key_id,
            }, .{});
            defer a.free(record);
            var key: [256]u8 = undefined;
            try txn.put(try enrollment.key(&key, 1, store.store_id, store.replica_root_incarnation), record);
            try txn.put(try enrollment.pqKey(&key, 1, store.store_id, store.replica_root_incarnation), &pq_pair.public_key.toBytes());
        }
        try txn.commit();
    }
    const Intent = @import("../raft/reconciler.zig").PlacementIntent;
    var intents = [_]Intent{
        .{ .record = .{ .group_id = 31, .replica_id = 2, .local_node_id = 4, .bootstrap_mode = .empty, .metadata_version = 1 }, .store_id = 19, .peer_node_ids = &.{ 4, 8, 12 }, .serving_state = .planned },
        .{ .record = .{ .group_id = 31, .replica_id = 3, .local_node_id = 8, .bootstrap_mode = .empty, .metadata_version = 1 }, .store_id = 20, .peer_node_ids = &.{ 8, 12, 4 }, .serving_state = .planned },
        .{ .record = .{ .group_id = 31, .replica_id = 4, .local_node_id = 12, .bootstrap_mode = .empty, .metadata_version = 1 }, .store_id = 21, .peer_node_ids = &.{ 4, 8, 12 }, .serving_state = .planned },
    };
    var cut: metadata.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metadata_incarnation = authority.metadata_incarnation, .metadata_epoch = 3, .metrics = .{} },
        .tables = &tables,
        .ranges = &ranges,
        .stores = &stores,
        .placement_intents = &intents,
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const replica_path = "group-31/node-4";
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, cfg.prepareControlledNativeReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, replica_path, .{}));

    const filename = "00112233445566778899aabbccddeeff.json";
    const keyring =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data = keyring });
    try std.testing.expectError(error.InvalidNativePrimaryReadiness, Replica.prepareNativeReadiness(a, io, .{ .node_id = 4, .store_id = 19, .replica_root_dir = root, .registry = cfg.primary_key_registry }, authority, &cut, 31, @splat(1)));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, replica_path, .{}));
    cut.placement_intents = intents[0..2];
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    cut.placement_intents = &intents;
    stores[1].drain_requested = true;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    stores[1].drain_requested = false;
    intents[2].serving_state = .serving;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    intents[2].serving_state = .planned;
    ranges[0].end_key = "a";
    try std.testing.expectError(error.InvalidRangeState, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, replica_path, .{}));
    ranges[0].end_key = "z";
    try tmp.dir.createDir(io, "group-31/table-db", .default_dir);
    try std.testing.expectError(error.InvalidReplicaState, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, replica_path, .{}));
    try tmp.dir.deleteDir(io, "group-31/table-db");

    var receipts: [3]native_readiness.Receipt = undefined;
    receipts[0] = try cfg.prepareControlledNativeReplica(a, io, authority, &cut, 31);
    for ([_][]const u8{
        replica_path ++ "/native-primary/directory.key",
        replica_path ++ "/raft-log/state-wal/directory.key",
        replica_path ++ "/managed-apply/data-apply-groups/group-31/directory.key",
    }) |file| {
        try std.testing.expectEqual(std.Io.File.Kind.file, (try tmp.dir.statFile(io, file, .{})).kind);
    }
    for (peers, stores[1..], receipts[1..]) |path, store, *receipt| {
        var peer_cfg = cfg;
        peer_cfg.replica_root_dir = path;
        peer_cfg.primary_key_registry.directory = path;
        peer_cfg.store_registration = .{ .node_id = store.node_id, .store_id = store.store_id };
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, peer_cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
        const dir = try std.Io.Dir.cwd().openDir(io, path, .{});
        defer dir.close(io);
        try dir.writeFile(io, .{ .sub_path = filename, .data = keyring });
        receipt.* = try peer_cfg.prepareControlledNativeReplica(a, io, authority, &cut, 31);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, path, 31, store.node_id);
        defer layout.deinit(a);
        try std.testing.expect(try Replica.hasEnvelope(a, io, layout.root_dir, "native-primary"));
        try std.testing.expect(try Replica.hasEnvelope(a, io, layout.log_dir, "state-wal"));
        try std.testing.expect(try Replica.hasEnvelope(a, io, layout.root_dir, "managed-apply/data-apply-groups/group-31"));
    }
    // Use the real bounded HTTP transport and collector against the three
    // physical replicas. The executor supplies the recipient's catalog read
    // in process so this storage fixture needs no listening sockets.
    const transport_http = @import("../raft/transport/http_common.zig");
    const Executor = struct {
        nodes: [3]Node,
        cut: *const metadata.AdminSnapshot,
        authority: Authority,
        io: std.Io,
        calls: usize = 0,
        fn execute(ptr: *anyopaque, allocator: std.mem.Allocator, outgoing: transport_http.HttpRequest) !transport_http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const parsed = try std.json.parseFromSlice(native_readiness.PrepareRequest, allocator, outgoing.body, .{});
            defer parsed.deinit();
            const input = parsed.value;
            const node = self.nodes[self.calls];
            self.calls += 1;
            try std.testing.expectEqual(node.node_id, input.node_id);
            try std.testing.expectEqual(node.store_id, input.store_id);
            try std.testing.expectEqual(native_readiness.max_receipt_bytes, outgoing.max_response_bytes.?);
            try std.testing.expect(std.mem.endsWith(u8, outgoing.uri, @import("../internal/routes.zig").native_primary_prepare));
            try std.testing.expectEqualStrings(@import("../api/internal_service_auth.zig").header_name, outgoing.headers[0].name);
            const receipt = try Replica.prepareNativeReadiness(allocator, self.io, node, self.authority, self.cut, input.data_group, input.plan);
            return .{ .status = 200, .body = try std.json.Stringify.valueAlloc(allocator, receipt, .{}) };
        }
    };
    var executor: Executor = .{
        .nodes = .{
            .{ .node_id = 4, .store_id = 19, .replica_root_dir = root, .registry = .{ .directory = root } },
            .{ .node_id = 8, .store_id = 20, .replica_root_dir = peers[0], .registry = .{ .directory = peers[0] } },
            .{ .node_id = 12, .store_id = 21, .replica_root_dir = peers[1], .registry = .{ .directory = peers[1] } },
        },
        .cut = &cut,
        .authority = authority,
        .io = io,
    };
    const gathered = try @import("../metadata/native_primary_coordinator.zig").collectRange(a, .{}, .{
        .executor = .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } },
        .secret = "0123456789abcdef0123456789abcdef",
        .issuer = "native-prepare-test",
    }, authority, &cut, tables[0].table_id, 31);
    defer a.free(gathered.receipts);
    try std.testing.expectEqual(@as(usize, 3), executor.calls);
    @memcpy(&receipts, gathered.receipts);

    var plan = try native_readiness.Plan.fromCatalog(a, authority, &cut, 31);
    defer plan.deinit(a);
    {
        var enrollments = try enrollment_db.beginReadTxn();
        defer enrollments.abort();
        try std.testing.expectEqual(plan.digest, try plan.verifyAll(a, &enrollments, &receipts));
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyAll(a, &enrollments, receipts[0..2]));
        std.mem.swap(native_readiness.Receipt, &receipts[0], &receipts[2]);
        try std.testing.expectEqual(plan.digest, try plan.verifyAll(a, &enrollments, &receipts));
        const pristine = receipts[0];
        receipts[0] = receipts[1];
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyAll(a, &enrollments, &receipts));
        receipts[0] = pristine;
        receipts[0].mldsa87[0] = '!';
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyAll(a, &enrollments, &receipts));
        receipts[0] = pristine;
        receipts[0].ed25519[0] ^= 1;
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyAll(a, &enrollments, &receipts));
        receipts[0] = pristine;
        const wire = try std.json.Stringify.valueAlloc(a, pristine, .{});
        defer a.free(wire);
        const decoded = try std.json.parseFromSlice(native_readiness.Receipt, a, wire, .{});
        defer decoded.deinit();
        try std.testing.expectEqualDeep(pristine, decoded.value);

        var completion: native_readiness.RestoreCompletionBinding = .{
            .reservation = @splat(5),
            .manifest_sha256 = @splat(6),
            .shard_sha256 = @splat(7),
            .scope = @splat(8),
            .logical_digest = @splat(9),
            .rows = 12,
            .version_floor = 14,
            .term = 2,
            .index = 16,
        };
        var completion_receipts: [3]native_readiness.Receipt = undefined;
        for (executor.nodes, &completion_receipts) |node, *receipt| {
            var signer = try Replica.NativeReadinessSigner.load(a, io, node);
            defer signer.deinit();
            receipt.* = try plan.signRestoreCompletion(node.node_id, node.store_id, signer.root, &signer.pq, completion);
        }
        try plan.verifyRestoreCompletion(a, &enrollments, completion, &completion_receipts);
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyRestoreCompletion(a, &enrollments, completion, &receipts));
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyRestoreCompletion(a, &enrollments, completion, completion_receipts[0..2]));
        completion.rows += 1;
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyRestoreCompletion(a, &enrollments, completion, &completion_receipts));
        completion.rows -= 1;
        completion.shard_sha256[0] ^= 1;
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, plan.verifyRestoreCompletion(a, &enrollments, completion, &completion_receipts));

        // The group plan survives a reordered catalog and unrelated changes, but
        // an ABA re-admission of the same assignment increments its version.
        cut.status.metadata_epoch += 1;
        std.mem.swap(Intent, &intents[0], &intents[2]);
        var reordered = try native_readiness.Plan.fromCatalog(a, authority, &cut, 31);
        defer reordered.deinit(a);
        try std.testing.expectEqual(plan.digest, try reordered.verifyAll(a, &enrollments, &receipts));
        std.mem.swap(Intent, &intents[0], &intents[2]);
        intents[1].record.metadata_version += 1;
        var changed = try native_readiness.Plan.fromCatalog(a, authority, &cut, 31);
        defer changed.deinit(a);
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, changed.verifyAll(a, &enrollments, &receipts));
        intents[1].record.metadata_version -= 1;
    }
    {
        var txn = try enrollment_db.beginWriteTxn();
        errdefer txn.abort();
        var key: [256]u8 = undefined;
        try txn.delete(try enrollment.pqKey(&key, 1, stores[0].store_id, stores[0].replica_root_incarnation));
        try txn.commit();
    }
    {
        var enrollments = try enrollment_db.beginReadTxn();
        defer enrollments.abort();
        try std.testing.expectError(error.StoreRootEnrollmentChanged, plan.verifyAll(a, &enrollments, &receipts));
    }

    intents[0].record.bootstrap_mode = .persisted;
    intents[0].serving_state = .bootstrapping;
    {
        var reopened = try cfg.openControlledNativeReplica(a, io, authority, &cut, 31);
        reopened.deinit();
    }
    cut.placement_intents = intents[0..1];
    tables[0].desired_replica_count = 1;
    intents[0].peer_node_ids = &.{4};
    try std.testing.expectError(error.InvalidReplicaState, cfg.openControlledReplica(a, io, authority, &cut, 31));
    cut.placement_intents = &intents;
    tables[0].desired_replica_count = 3;
    intents[0].peer_node_ids = &.{ 4, 8, 12 };
    ranges[0].end_key = "x";
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    ranges[0].end_key = "z";
    tables[0].schema_json = "{}";
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, cfg.openControlledNativeReplica(a, io, authority, &cut, 31));
    tables[0].schema_json = "";

    try tmp.dir.deleteFile(io, replica_path ++ "/native-primary/directory.key");
    try std.testing.expectError(error.InvalidReplicaState, cfg.prepareControlledNativeReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, replica_path ++ "/native-primary/directory.key", .{}));
}

test "admitted encrypted native replica applies and replays ordered Raft batches" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const signing = local.storage_db_root_signing_identity;
    var identity = try signing.loadOrCreate(a, io, root);
    defer std.crypto.secureZero(u8, &identity.seed);
    const id = try policy.PolicyId.parse("00112233445566778899aabbccddeeff");
    const authority: Authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') };
    const peer = @import("../metadata/table_manager.zig");
    const Intent = @import("../raft/reconciler.zig").PlacementIntent;
    var stores = [_]peer.StoreRecord{.{
        .store_id = 19,
        .node_id = 4,
        .replica_root_incarnation = identity.root_incarnation,
        .replica_root_public_key = identity.public_key,
    }};
    var intents = [_]Intent{.{
        .record = .{ .group_id = 31, .replica_id = 1, .local_node_id = 4, .bootstrap_mode = .empty, .metadata_version = 1 },
        .store_id = 19,
        .peer_node_ids = &.{4},
        .serving_state = .planned,
    }};
    var cut: native_birth.PreparationCut = .{
        .authority = authority,
        .epoch = 1,
        .table = .{ .name = "accounts", .table_id = 7, .storage = .{ .primary_key_policy_id = id }, .desired_replica_count = 1 },
        .range = .{ .group_id = 31, .range_id = 9, .table_id = 7, .start_key = "", .end_key = null, .doc_identity_shard_id = 31, .doc_identity_range_id = 9 },
        .stores = &stores,
        .placements = &intents,
    };
    try tmp.dir.writeFile(io, .{ .sub_path = "00112233445566778899aabbccddeeff.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });

    var context: ?*anyopaque = null;
    try kernel_errors.statusToError(kernel_abi.antfly_storage_context_create(&.{}, &context));
    defer std.testing.expectEqual(kernel_abi.Status.ok, kernel_abi.antfly_storage_context_destroy(context)) catch unreachable;
    const runtime = @import("runtime.zig");
    const transport = @import("../raft/transport/managed_cohort.zig");
    var router = transport.Router.init(a, io, 4);
    defer router.deinit();
    const cfg: runtime.DataServerConfig = .{
        .replica_root_dir = root,
        .store_registration = .{ .store_id = 19, .node_id = 4 },
        .primary_key_registry = .{ .directory = root },
        .storage_kernel_context_handle = context,
    };
    try std.testing.expectError(error.StorageOwnerAdmissionPending, cfg.openControlledAdmittedNativeHost(a, io, authority, &cut, null, null));
    cut.admitted_plan = @splat(21);
    try std.testing.expectError(error.InvalidNativePrimaryReadiness, cfg.openControlledAdmittedNativeHost(a, io, authority, &cut, null, null));

    const snapshot = cut.snapshot();
    var plan = try native_readiness.Plan.fromCatalog(a, authority, &snapshot, 31);
    defer plan.deinit(a);
    cut.admitted_plan = plan.digest;
    try std.testing.expectError(error.InvalidReplicaState, cfg.openControlledAdmittedNativeHost(a, io, authority, &cut, null, null));
    {
        var staged = try cfg.openControlledNativeReplica(a, io, authority, &snapshot, 31);
        defer staged.deinit();
        try std.testing.expectEqual(@as(usize, 0), staged.wal.store.conf_state.voters.len);
    }

    // A staged primary alone cannot authorize even a single-voter writer.
    try std.testing.expectError(error.StoreRootEnrollmentChanged, runtime.NativeRaftMount.open(a, io, cfg, authority, &cut, &router, undefined, 16 * 1024 * 1024, null));
    var signer = try signing.preparePqIdentity(a, io, root);
    defer std.crypto.secureZero(u8, &signer.seed);
    cut.writer_pins = &.{signer.key_id};

    const doc_key = "private-native-account";
    const req: local.storage_db_types.BatchRequest = .{ .writes = &.{.{ .key = doc_key, .value = "{\"value\":\"encrypted-ordered-account\",\"counter\":0}" }} };
    var index: u64 = 0;
    var term: u64 = 0;
    {
        const mount = try runtime.NativeRaftMount.open(a, io, cfg, authority, &cut, &router, undefined, 16 * 1024 * 1024, null);
        defer mount.deinit();
        const host = mount.host;
        try std.testing.expectEqualSlices(u64, &.{4}, host.replica.voterIds().?);
        try host.raft.host.campaignGroup(31);
        for (0..16) |_| _ = try host.raft.runRound(1, 8);
        const untrusted = try host.replica.encodeNativeProposal(a, req);
        defer a.free(untrusted);
        try std.testing.expectError(error.Forbidden, host.raft.host.propose(31, untrusted));
        const restore_route: native_birth.RestoreRoute = .{
            .request = .{ .source = .{ .table_id = 2, .manifest_sha256 = @splat(5) }, .table_id = 7, .ordinal = 0 },
            .authority = authority,
            .reservation = @splat(6),
            .transition_generation = 1,
            .table = "accounts",
            .range = .{ .group_id = 31, .range_id = 9, .start_key = "", .end_key = null, .plan = plan.digest },
            .mounted = .{ .leader_id = 4, .term = 1, .index = 1 },
            .endpoints = &.{},
        };
        try host.replica.validateNativeRestoreBatch(a, restore_route, req);
        try std.testing.expectEqual(@as(?[]u8, null), try host.replica.readNativeRestoreProgress(a, restore_route, @splat(7)));
        var stale = restore_route;
        stale.range.end_key = "z";
        try std.testing.expectError(error.CatalogGenerationChanged, host.replica.validateNativeRestoreBatch(a, stale, req));
        stale = restore_route;
        stale.request.table_id += 1;
        try std.testing.expectError(error.CatalogGenerationChanged, host.replica.validateNativeRestoreBatch(a, stale, req));
        try std.testing.expectError(error.CatalogGenerationChanged, host.replica.readNativeRestoreProgress(a, stale, @splat(7)));
        var accepted: ?u64 = null;
        try host.proposeNativeBatch(req, &accepted, null);
        index = accepted orelse return error.TestUnexpectedResult;
        for (0..32) |_| {
            _ = try host.raft.runRound(1, 8);
            if (try host.replica.projection.latestBatch(31)) |applied| {
                if (applied.commit_index == index) {
                    term = applied.last_entry_term;
                    break;
                }
            }
        }
        try std.testing.expect(term != 0);
        const committed = host.replica.wal.store.entries_state.items[@intCast(index - 1)];
        const payload = try host.replica.native_writer.?.payload(committed.data);
        var admitted = try local.api_internal_batch.parseInternalBatchRequest(a, payload);
        defer admitted.deinit(a);
        try std.testing.expectEqual(.legacy, admitted.req.document_version_scheme);
        try std.testing.expect(admitted.req.timestamp_ns != 0);
        const written = (try host.replica.lookupNativeDocument(a, doc_key)) orelse return error.TestUnexpectedResult;
        defer a.free(written.json);
        try std.testing.expectEqual(admitted.req.timestamp_ns, written.version);
    }
    // Recover a crash after the primary commit but before the projection
    // watermark. The increment must be visible exactly once after replay.
    const next_index = index + 1;
    const retirement_intent: Replica.NativeRetirement.Intent = @splat(0x37);
    const late_batch: local.storage_db_types.BatchRequest = .{ .writes = &.{.{ .key = "private-native-late", .value = "{}" }} };
    var retirement: ?Replica.NativeRetirement = null;
    {
        var interrupted = try Replica.openAdmittedNativePlacement(a, io, .{
            .node_id = 4,
            .store_id = 19,
            .replica_root_dir = root,
            .registry = cfg.primary_key_registry,
            .storage_context = context,
        }, authority, &cut);
        defer interrupted.deinit();
        try std.testing.expectEqual(OrderedApplyReceipt{ .term = term, .index = index }, (try interrupted.nativeBackupDocumentPosition(index)).?);
        const body = try interrupted.encodeNativeProposal(a, .{ .transforms = &.{.{
            .key = doc_key,
            .operations = &.{.{ .op = .inc, .path = "counter", .value_json = "1" }},
        }} });
        defer a.free(body);
        var hard = interrupted.wal.store.hard_state;
        hard.commit_index = next_index;
        try interrupted.wal.groupStorage().persistReady(31, .{
            .hard_state = hard,
            .entries = &.{.{ .term = term, .index = next_index, .data = body }},
        });
        const writer = &interrupted.native_writer.?;
        try writer.apply(try writer.payload(body), term, next_index);
        try writer.sync();
        try std.testing.expectEqual(index, (try interrupted.projection.latestBatch(31)).?.commit_index);
    }
    {
        const mount = try runtime.NativeRaftMount.open(a, io, cfg, authority, &cut, &router, undefined, 16 * 1024 * 1024, null);
        defer mount.deinit();
        const host = mount.host;
        for (0..32) |_| {
            _ = try host.raft.runRound(1, 8);
            if ((try host.replica.projection.latestBatch(31)).?.commit_index == next_index) break;
        }
        try std.testing.expectEqual(next_index, (try host.replica.projection.latestBatch(31)).?.commit_index);
        try std.testing.expectEqual(OrderedApplyReceipt{ .term = term, .index = next_index }, (try host.replica.nativeBackupDocumentPosition(next_index)).?);
        // Replay the exact admitted bytes so the projection digest matches.
        const body = try a.dupe(u8, host.replica.wal.store.entries_state.items[@intCast(index - 1)].data);
        defer a.free(body);
        const entries = try raft_entries.encodeCommittedEntries(a, &.{.{ .index = index, .term = term, .entry_type = .normal, .data = body }});
        defer a.free(entries);
        try host.replica.projectionBuilder().applyBatch(.{ .group_id = 31, .commit_index = index, .entries_bytes = entries });
        body[body.len - 1] ^= 1;
        const changed = try raft_entries.encodeCommittedEntries(a, &.{.{ .index = index, .term = term, .entry_type = .normal, .data = body }});
        defer a.free(changed);
        try std.testing.expectError(error.ConflictingDataApplyBatch, host.replica.projectionBuilder().applyBatch(.{ .group_id = 31, .commit_index = index, .entries_bytes = changed }));

        var output: kernel_abi.VersionedOwnedBytes = .{};
        defer Replica.NativeWriter.destroyBuffer(&output.buffer);
        try kernel_errors.statusToError(kernel_abi.antfly_storage_owner_lookup_json(host.replica.native_writer.?.handle, &.{
            .table_name = .fromSlice("accounts"),
            .request_json = .fromSlice("{\"key\":\"private-native-account\"}"),
        }, &output));
        const row = try std.json.parseFromSlice(struct { value: []const u8, counter: u64 }, a, output.buffer.slice(), .{ .ignore_unknown_fields = true });
        defer row.deinit();
        try std.testing.expectEqualStrings("encrypted-ordered-account", row.value.value);
        try std.testing.expectEqual(@as(u64, 1), row.value.counter);

        // The archive is admitted by the primary receipt in the same read
        // transaction as the rows, including after interrupted Raft apply.
        const wrapping = try std.fs.path.join(a, &.{ root, "archive-keyring.json" });
        defer a.free(wrapping);
        try tmp.dir.writeFile(io, .{ .sub_path = "archive-keyring.json", .data =
            \\{"active":"archive","keys":[{"id":"archive","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
        });
        const archive_path = try std.fs.path.join(a, &.{ root, "native-shard.afe" });
        defer a.free(archive_path);
        try std.testing.expectError(error.SourceSnapshotCutMismatch, host.replica.pinNativeArchive("accounts", .{ .term = term, .index = index }));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "native-shard.afe", .{}));
        const pin = try host.replica.pinNativeArchive("accounts", .{ .term = term, .index = next_index });
        var pinned = true;
        defer if (pinned) pin.deinit();

        // The pinned archive must remain on the replayed cut even after the
        // leader commits a newer row on the same mounted owner.
        try host.raft.host.campaignGroup(31);
        for (0..16) |_| _ = try host.raft.runRound(1, 8);
        const newer_key = "native-after-backup-pin";
        var newer_index: ?u64 = null;
        const explicit_version: u64 = 1_725_000_000_123_456_789;
        try host.proposeNativeBatch(.{ .timestamp_ns = explicit_version, .writes = &.{.{ .key = newer_key, .value = "{\"counter\":2}" }} }, &newer_index, null);
        const committed_newer = newer_index orelse return error.TestUnexpectedResult;
        for (0..32) |_| {
            _ = try host.raft.runRound(1, 8);
            if (host.replica.wal.completedAppliedIndex() >= committed_newer) break;
        }
        try std.testing.expectEqual(committed_newer, (try host.replica.nativeBackupDocumentPosition(host.replica.wal.completedAppliedIndex())).?.index);
        const newer = (try host.replica.lookupNativeDocument(a, newer_key)) orelse return error.TestUnexpectedResult;
        defer a.free(newer.json);
        try std.testing.expectEqual(explicit_version, newer.version);

        var backup: kernel_abi.NativePrimaryBackupWriteRequest = .{
            .backup_id = .fromSlice("native-replayed-shard"),
            .output_path = .fromSlice(archive_path),
            .wrapping_keyring_path = .fromSlice(wrapping),
            .execution_deadline_ns = 0,
        };
        try std.testing.expectError(error.Timeout, pin.writeWithCipher(&backup, .aes256_gcm));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "native-shard.afe", .{}));
        backup.execution_deadline_ns = std.math.maxInt(u64);
        const artifact = try pin.writeWithCipher(&backup, .aes256_gcm);
        pin.deinit();
        pinned = false;
        const wire = try tmp.dir.readFileAlloc(io, "native-shard.afe", a, .limited(16 * 1024 * 1024));
        defer a.free(wire);
        try std.testing.expectEqual(.aes256_gcm, try local.storage_encrypted_backup.declaredCipher(wire));
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
        try std.testing.expectEqual(@as(u64, wire.len), artifact.size_bytes);
        try std.testing.expectEqual(digest, artifact.sha256);
        try std.testing.expect(std.mem.indexOf(u8, wire, doc_key) == null);
        try std.testing.expect(std.mem.indexOf(u8, wire, "encrypted-ordered-account") == null);
        var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = wrapping };
        const file = try tmp.dir.openFile(io, "native-shard.afe", .{});
        defer file.close(io);
        var archive = try local.storage_encrypted_backup.IndexedFile.init(a, io, file, keyring.provider(), 16 * 1024 * 1024, 16 * 1024 * 1024);
        defer archive.deinit();
        const Inspect = struct {
            count: usize = 0,

            fn block(self: *@This(), kind: local.storage_backup_codec.BlockType, bytes: []const u8) !void {
                if (kind != .document_batch) return;
                const rows = try local.storage_backup_codec.decodeDocumentBatchBorrowed(a, bytes);
                defer a.free(rows);
                for (rows) |entry| {
                    try std.testing.expectEqualStrings(doc_key, entry.key);
                    var decoder: local.storage_portable_backup.InspectionDocumentDecoder = .{};
                    defer decoder.deinit(a);
                    const json = try decoder.documentJsonLimitedAlloc(a, entry, 1024);
                    defer a.free(json);
                    const verified = try std.json.parseFromSlice(struct { value: []const u8, counter: u64 }, a, json, .{ .ignore_unknown_fields = true });
                    defer verified.deinit();
                    try std.testing.expectEqualStrings("encrypted-ordered-account", verified.value.value);
                    try std.testing.expectEqual(@as(u64, 1), verified.value.counter);
                    self.count += 1;
                }
            }
        };
        var inspected: Inspect = .{};
        _ = try local.storage_portable_backup.inspectEncryptedPortableBlocks(a, &archive, .{}, &inspected, Inspect.block);
        try std.testing.expectEqual(@as(usize, 1), inspected.count);

        const untrusted_fence = try host.replica.encodeNativeRetirementProposal(a, retirement_intent);
        defer a.free(untrusted_fence);
        try std.testing.expectError(error.Forbidden, host.raft.host.propose(31, untrusted_fence));
        untrusted_fence[Replica.NativeWriter.retirement_frame.len] ^= 1;
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, host.replica.requireEntry(.{ .term = term, .index = next_index + 1, .data = untrusted_fence }));
        try std.testing.expectError(error.InvalidNativePrimaryReadiness, host.replica.encodeNativeRetirementProposal(a, @splat(0)));

        var retiring_index: ?u64 = null;
        try host.proposeNativeRetirement(retirement_intent, &retiring_index);
        try std.testing.expect(retiring_index != null);
        try std.testing.expect((try host.durableNativeRetirement(retirement_intent)) == null);
        // A stale request can be proposed after the fence has entered the
        // log and before applying it. The reducer must reject it in order.
        var late_index: ?u64 = null;
        var late_digest: [32]u8 = undefined;
        try host.proposeNativeBatch(late_batch, &late_index, &late_digest);
        try std.testing.expect(late_index.? > retiring_index.?);
        var retry_retirement: ?u64 = null;
        try host.proposeNativeRetirement(@splat(0x77), &retry_retirement);
        try std.testing.expect(retry_retirement.? > late_index.?);
        for (0..32) |_| {
            _ = try host.raft.runRound(1, 8);
            if (host.replica.wal.completedAppliedIndex() >= retry_retirement.?) break;
        }
        retirement = (try host.durableNativeRetirement(retirement_intent)) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(retiring_index.?, retirement.?.index);
        try std.testing.expect(host.replica.wal.completedAppliedIndex() >= retry_retirement.?);
        try std.testing.expectError(error.CatalogGenerationChanged, host.durableNativeRetirement(@splat(0x77)));
        try std.testing.expectError(error.ConflictingDataApplyBatch, host.replica.verifyCommittedNativeBatch(a, retirement.?.term, late_index.?, late_digest));
        try std.testing.expect((try host.replica.lookupNativeDocument(a, "private-native-late")) == null);
        try std.testing.expectError(error.NativePrimaryRetired, host.proposeNativeBatch(late_batch, &late_index, null));
    }
    {
        const mount = try runtime.NativeRaftMount.open(a, io, cfg, authority, &cut, &router, undefined, 16 * 1024 * 1024, null);
        defer mount.deinit();
        const host = mount.host;
        try std.testing.expectEqualDeep(retirement, host.replica.nativeRetirement());
        try std.testing.expectEqualDeep(retirement, try host.durableNativeRetirement(retirement_intent));
        try std.testing.expect((try host.replica.lookupNativeDocument(a, "private-native-late")) == null);
        var accepted: ?u64 = null;
        try std.testing.expectError(error.NativePrimaryRetired, host.proposeNativeBatch(req, &accepted, null));
    }
}

test "controlled data replica requires catalog and physical authority for both durable stores" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const config: @import("runtime.zig").DataServerConfig = .{
        .replica_root_dir = root,
        .store_registration = .{ .store_id = 19, .node_id = 4 },
        .primary_key_registry = .{ .directory = root },
    };
    const authority: Authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') };
    const id = try policy.PolicyId.parse("00112233445566778899aabbccddeeff");
    const tm = @import("../metadata/table_manager.zig");
    var tables = [_]tm.TableRecord{.{ .name = "accounts", .table_id = 7, .storage = .{ .primary_key_policy_id = id }, .desired_replica_count = 1 }};
    var ranges = [_]tm.RangeRecord{.{ .group_id = 31, .range_id = 9, .table_id = 7, .start_key = "", .doc_identity_shard_id = 31, .doc_identity_range_id = 9 }};
    var stores = [_]tm.StoreRecord{.{ .store_id = 19, .node_id = 4, .replica_root_incarnation = 1 }};
    var intents = [_]@import("../raft/reconciler.zig").PlacementIntent{.{ .record = .{ .group_id = 31, .replica_id = 2, .local_node_id = 4 }, .store_id = 19, .peer_node_ids = &.{4} }};
    var cut: metadata.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metadata_incarnation = authority.metadata_incarnation, .metadata_epoch = 3, .metrics = .{} },
        .tables = &tables,
        .ranges = &ranges,
        .stores = &stores,
        .placement_intents = &intents,
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    try std.testing.expectError(error.FileNotFound, config.openControlledReplica(a, io, authority, &cut, 31));
    const physical = try local.storage_db_root_identity.loadOrCreate(a, io, root);
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    stores[0].replica_root_incarnation = physical.incarnation;
    cut.peer_view = true;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    cut.peer_view = false;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, .{ .metadata_group_id = 1, .metadata_incarnation = @splat('b') }, &cut, 31));
    intents[0].record.local_node_id = 8;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    intents[0].record.local_node_id = 4;
    intents[0].peer_node_ids = &.{ 4, 8 };
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    intents[0].peer_node_ids = &.{4};
    tables[0].storage.primary_key_policy_id = null;
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, config.openControlledReplica(a, io, authority, &cut, 31));
    tables[0].storage.primary_key_policy_id = id;
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, config.openControlledReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "data-apply-store", .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "group-31", .{}));
    const filename = "00112233445566778899aabbccddeeff.json";
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try std.testing.expectError(error.InvalidReplicaState, config.openControlledReplica(a, io, authority, &cut, 31));
    intents[0].record.bootstrap_mode = .empty;
    const marker = "put:account=private-controlled-projection-32880";
    const entries = [_]@import("raft_engine").core.types.Entry{.{ .term = 2, .index = 1, .entry_type = .normal, .data = @constCast(marker) }};
    {
        var replica = try config.openControlledReplica(a, io, authority, &cut, 31);
        defer replica.deinit();
        try replica.wal.groupStorage().persistReady(31, .{ .hard_state = .{ .current_term = 2, .voted_for = 4, .commit_index = 1 }, .entries = &entries });
        const encoded = try @import("../raft/state_machine/mod.zig").encodeCommittedEntries(a, &entries);
        defer a.free(encoded);
        if (linked) {
            try replica.projection.applyBatch(31, 1, encoded);
            try std.testing.expectError(error.InvalidManagedApplyIdentity, replica.projection.applyBatch(32, 1, encoded));
        } else {
            try replica.projection.snapshotBuilder().applyBatch(.{ .group_id = 31, .commit_index = 1, .entries_bytes = encoded });
            try std.testing.expectError(error.InvalidManagedApplyIdentity, replica.projection.snapshotBuilder().applyBatch(.{ .group_id = 32, .commit_index = 1, .entries_bytes = encoded }));
        }
        try replica.wal.setAppliedIndex(1);
    }
    {
        // The transfer registry is independent of node-local WAL credentials.
        // The actual Raft host keeps its peer export/install admission closed.
        try tmp.dir.createDir(io, "transfer", .default_dir);
        const transfer_dir = try tmp.dir.realPathFileAlloc(io, "transfer", a);
        defer a.free(transfer_dir);
        var scoped_config = config;
        scoped_config.snapshot_key_registry.directory = transfer_dir;
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, scoped_config.openControlledReplica(a, io, authority, &cut, 31));
        const transfer_file = try std.fs.path.join(a, &.{ "transfer", filename });
        defer a.free(transfer_file);
        try tmp.dir.writeFile(io, .{ .sub_path = transfer_file, .data =
            \\{"active":"transfer","keys":[{"id":"transfer","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
        });
        var replica = try scoped_config.openControlledReplica(a, io, authority, &cut, 31);
        defer replica.deinit();
        if (linked) {
            var prepared = (try replica.projection.prepareSnapshot(31, 1)) orelse return error.InvalidSnapshot;
            defer prepared.deinit();
        } else {
            const prepared = (try replica.projection.prepareSnapshotHandle(31, 1)) orelse return error.InvalidSnapshot;
            defer prepared.destroy();
        }
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, replica.projectionBuilder().buildSnapshot(a, 31));
    }
    var files = try tmp.dir.walk(a);
    defer files.deinit();
    var envelopes: usize = 0;
    while (try files.next(io)) |f| {
        if (f.kind != .file or std.mem.eql(u8, f.basename, filename)) continue;
        if (std.mem.eql(u8, f.basename, "directory.key")) envelopes += 1;
        const bytes = try tmp.dir.readFileAlloc(io, f.path, a, .limited(8 << 20));
        defer a.free(bytes);
        try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
    }
    try std.testing.expectEqual(@as(usize, 3), envelopes);
    intents[0].record.bootstrap_mode = .persisted;
    ranges[0].doc_identity_range_id = 10;
    try std.testing.expectError(error.CorruptInput, config.openControlledReplica(a, io, authority, &cut, 31));
    ranges[0].doc_identity_range_id = 9;
    const key = "group-31/node-4/raft-log/state-wal/directory.key";
    try tmp.dir.rename(key, tmp.dir, "removed-key", io);
    try std.testing.expectError(error.InvalidReplicaState, config.openControlledReplica(a, io, authority, &cut, 31));
    try tmp.dir.rename("removed-key", tmp.dir, key, io);
    // Simulate a replacement between inventory and the storage owner's open.
    // Use the real lower-level owners with the catalog's already-resolved keys.
    const ns: policy.Namespace = .{ .table_id = 7, .shard_id = 31, .range_id = 9 };
    var binding: policy.Binding = .{ .metadata_incarnation = authority.metadata_incarnation, .replica_root_incarnation = physical.incarnation, .group_id = 31, .role = .{ .consensus_wal = .{ .raft_node_id = 4, .namespace = ns } } };
    var resolved = try config.primary_key_registry.resolve(a, io, id, binding);
    defer resolved.deinit(a);
    const wal_path = "group-31/node-4/raft-log/state-wal";
    const wal_abs = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, wal_path }, 0);
    defer a.free(wal_abs);
    try tmp.dir.rename(wal_path, tmp.dir, "preserved-wal", io);
    try tmp.dir.createDirPath(io, wal_path);
    try std.testing.expectError(error.LsmDirectoryKeyMissing, wal_mod.WAL.open(wal_abs.ptr, wal_mod.WalOptions{
        .backend = .lsm,
        .directory_keyring = .{ .owner = &resolved.owner, .keyring_path = resolved.keyring_path, .create_if_missing = false },
    }));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, key, .{}));
    try tmp.dir.rename(wal_path, tmp.dir, "rejected-wal", io);
    try tmp.dir.rename("preserved-wal", tmp.dir, wal_path, io);
    binding.role = .{ .data_apply = .{ .raft_node_id = 4, .namespace = ns } };
    const apply_owner = try binding.owner(id);
    var node_scope: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&node_scope, apply_owner[0..32]);
    const apply_root = "group-31/node-4/managed-apply";
    const group_dir = apply_root ++ "/data-apply-groups/group-31";
    try tmp.dir.rename(group_dir, tmp.dir, "preserved-projection", io);
    try tmp.dir.createDirPath(io, group_dir);
    const apply_abs = try tmp.dir.realPathFileAlloc(io, apply_root, a);
    defer a.free(apply_abs);
    const existing: apply.RaftApplyStoreConfig = if (linked) .{ .root_dir = apply_abs, .create_if_missing = false } else .{ .root_dir = apply_abs, .io = io, .create_if_missing = false };
    try std.testing.expectError(error.LsmDirectoryKeyMissing, apply.RaftApplyStore.initManagedKeyring(a, existing, 31, node_scope, resolved.keyring_path));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, group_dir ++ "/directory.key", .{}));
    try tmp.dir.rename(group_dir, tmp.dir, "rejected-projection", io);
    try tmp.dir.rename("preserved-projection", tmp.dir, group_dir, io);
    const partial = apply_root ++ "/snapshot-spool/group-31-9.sealed-partial";
    try tmp.dir.writeFile(io, .{ .sub_path = partial, .data = "interrupted" });
    const spool_entry = apply_root ++ "/snapshot-spool/unclassified";
    try tmp.dir.writeFile(io, .{ .sub_path = spool_entry, .data = "pending-transfer" });
    try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, config.openControlledReplica(a, io, authority, &cut, 31));
    const retained = try tmp.dir.readFileAlloc(io, spool_entry, a, .limited(64));
    defer a.free(retained);
    try std.testing.expectEqualStrings("pending-transfer", retained);
    try tmp.dir.rename(spool_entry, tmp.dir, "preserved-transfer", io);
    for ([_][]const u8{ "group-32-9.sealed-partial", "group-31-09.sealed-partial", "group-31-9.snap" }) |name| {
        const other = try std.fs.path.join(a, &.{ apply_root, "snapshot-spool", name });
        defer a.free(other);
        try tmp.dir.writeFile(io, .{ .sub_path = other, .data = "unknown" });
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, config.openControlledReplica(a, io, authority, &cut, 31));
        _ = try tmp.dir.statFile(io, partial, .{});
        try tmp.dir.deleteFile(io, other);
    }
    {
        var reopened = try config.openControlledReplica(a, io, authority, &cut, 31);
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 1), try reopened.wal.storage().lastIndex());
        try std.testing.expectEqual(@as(u64, 1), reopened.wal.completedAppliedIndex());
        try std.testing.expectEqual(@as(u64, 1), (try reopened.projection.latestBatch(31)).?.commit_index);
    }
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, partial, .{}));
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, config.openControlledRaftHost(a, io, authority, &cut, 31));
    intents[0].serving_state = .planned;
    const committed_marker = "put:hosted=controlled-committed-private-marker";
    var accepted: u64 = 0;
    {
        const hosted = try config.openControlledRaftHost(a, io, authority, &cut, 31);
        defer hosted.deinit();
        const h = hosted.raft.host;
        try std.testing.expect(h.hasReplica(31));
        try std.testing.expectError(error.ReplicaAdmissionRejected, h.ensureReplica(.{ .group_id = 32, .local_node_id = 4, .replica_id = 2 }));
        try std.testing.expectError(error.ReplicaAdmissionRejected, h.ensureReplica(.{ .group_id = 31, .local_node_id = 3, .replica_id = 2 }));
        try std.testing.expectError(error.ReplicaAdmissionRejected, h.ensureReplica(.{ .group_id = 31, .local_node_id = 4, .replica_id = 2, .bootstrap_mode = .fetch_snapshot }));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, h.proposeConfChange(31, .{ .change_type = .add_node, .node_id = 8 }));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, h.proposeConfChangeV2(31, .{}));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, h.enqueueInboundBatch(.{ .peer_id = 8, .groups = &.{} }));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, hosted.raft.replacePlacementIntents(&intents));
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, hosted.replica.projectionBuilder().installSnapshot(a, 31, 1, "untrusted"));
        try h.campaignGroup(31);
        for (0..16) |_| _ = try hosted.raft.runRound(1, 4);
        const before = try hosted.replica.wal.storage().lastIndex();
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, h.propose(31, "split_prepare:unsupported"));
        try std.testing.expectEqual(before, try hosted.replica.wal.storage().lastIndex());
        var index: ?u64 = null;
        try h.proposeWithReceipt(31, committed_marker, &index);
        accepted = index orelse return error.TestUnexpectedResult;
        for (0..16) |_| _ = try hosted.raft.runRound(1, 4);
        try std.testing.expectEqual(accepted, hosted.replica.wal.completedAppliedIndex());
        try std.testing.expectEqual(accepted, (try hosted.replica.projection.latestBatch(31)).?.commit_index);
    }
    // Simulate a crash after durable Ready but before applying its entries.
    {
        var interrupted = try config.openControlledReplica(a, io, authority, &cut, 31);
        defer interrupted.deinit();
        var hard = interrupted.wal.store.hard_state;
        hard.commit_index = accepted + 1;
        try interrupted.wal.groupStorage().persistReady(31, .{ .hard_state = hard, .entries = &.{.{
            .term = hard.current_term,
            .index = hard.commit_index,
            .data = @constCast("put:replay=private-interrupted-projection-marker"),
        }} });
        try std.testing.expectEqual(accepted, interrupted.wal.completedAppliedIndex());
    }
    var after = try tmp.dir.walk(a);
    defer after.deinit();
    while (try after.next(io)) |f| {
        if (f.kind != .file or std.mem.eql(u8, f.basename, filename)) continue;
        const bytes = try tmp.dir.readFileAlloc(io, f.path, a, .limited(8 << 20));
        defer a.free(bytes);
        try std.testing.expect(std.mem.indexOf(u8, bytes, committed_marker) == null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "private-interrupted-projection-marker") == null);
    }
    {
        const hosted = try config.openControlledRaftHost(a, io, authority, &cut, 31);
        defer hosted.deinit();
        try std.testing.expectEqual(accepted, hosted.replica.wal.completedAppliedIndex());
        try std.testing.expectEqual(accepted, (try hosted.replica.projection.latestBatch(31)).?.commit_index);
        for (0..16) |_| _ = try hosted.raft.runRound(1, 4);
        try std.testing.expectEqual(accepted + 1, hosted.replica.wal.completedAppliedIndex());
        try std.testing.expectEqual(accepted + 1, (try hosted.replica.projection.latestBatch(31)).?.commit_index);
        // An authenticated WAL can belong to a cluster with membership the
        // controlled node cannot currently serve. Never reset that membership.
        try hosted.replica.wal.setConfState(.{ .voters = @constCast(&[_]u64{ 4, 8 }) });
    }
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledRaftHost(a, io, authority, &cut, 31));

    // Even a complete set of authentic envelopes cannot authorize mounting
    // the projection at the node root, with or without a scoped directory.
    for ([_][]const u8{ "data-apply-store", "data-apply-groups", "snapshot-spool" }) |leaf| {
        const from = try std.fs.path.join(a, &.{ apply_root, leaf });
        defer a.free(from);
        try tmp.dir.rename(from, tmp.dir, leaf, io);
    }
    try std.testing.expectError(error.InvalidReplicaState, config.openControlledReplica(a, io, authority, &cut, 31));
    try tmp.dir.deleteDir(io, apply_root);
    try std.testing.expectError(error.InvalidReplicaState, config.openControlledReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, apply_root, .{}));
    _ = try tmp.dir.statFile(io, "data-apply-groups/group-31/directory.key", .{});
}

test "managed relational activation survives cold reopen and rejects mismatched stores" {
    const protocol: row_log.Activation.Protocol = .protected_wal;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const identity = try local.storage_db_root_identity.loadOrCreate(a, io, root);
    try tmp.dir.writeFile(io, .{ .sub_path = "00112233445566778899aabbccddeeff.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const node: Node = .{ .node_id = 4, .store_id = 19, .replica_root_dir = root, .registry = .{ .directory = root } };
    const placement: StoragePlacement = .{
        .authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') },
        .metadata_epoch = 0,
        .store_id = node.store_id,
        .root_incarnation = identity.incarnation,
        .record = .{ .group_id = 31, .replica_id = 2, .local_node_id = node.node_id, .bootstrap_mode = .empty },
        .serving_state = .bootstrapping,
        .namespace = .{ .table_id = 7, .shard_id = 31, .range_id = 9 },
        .policy_id = try policy.PolicyId.parse("00112233445566778899aabbccddeeff"),
    };
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(7));
    var members: [1]Replica.CohortReplica = undefined;
    members[0].identity.public_key = pair.public_key.toBytes();
    members[0].activation_key_id = @splat(0);
    var voters = [_]u64{4};
    const cohort_digest: [32]u8 = @splat(8);
    const activation_index = 1;
    const projected_index: u64 = activation_index;
    {
        var legacy = try Replica.openBoundPlacement(a, io, node, placement, &voters, null);
        defer legacy.deinit();
        try std.testing.expectEqual(@as(u64, 0), legacy.wal.completedAppliedIndex());
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, requireProjectionEntry(.{ .data = @constCast(Replica.activation_put_prefix ++ "injected") }));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, requireProjectionEntry(.{ .data = @constCast("del:" ++ Replica.activation_key) }));

        legacy.cohort = .{ .alloc = a, .members = &members, .voters = &voters };
        defer legacy.cohort = null;
        legacy.row_scope = .{ .cohort_digest = cohort_digest, .kind = .relational, .bounds = .{ .start = "", .end = "" } };
        var hard = legacy.wal.store.hard_state;
        hard.current_term = 2;
        hard.commit_index = activation_index;
        const challenge: row_log.Activation.Challenge = .{
            .term = hard.current_term,
            .cohort_digest = cohort_digest,
            .nonce = @splat(9),
            .protocol = protocol,
        };
        const transcript = try challenge.transcript();
        const signature = (try pair.sign(&transcript, null)).toBytes();
        var contributions: [1]row_log.Activation.Contribution = undefined;
        {
            var pq = try local.storage_db_root_signing_identity.preparePqIdentity(a, io, root);
            defer std.crypto.secureZero(u8, &pq.seed);
            members[0].activation_key_id = pq.key_id;
            var signer = try row_log.Activation.Signer.init(&pq, pq.key_id);
            defer std.crypto.secureZero(u8, &signer.root.seed);
            contributions[0] = try signer.countersign(.approval, &transcript, signature);
        }
        const proof = try (row_log.Activation{ .challenge = challenge, .signatures = &.{signature}, .contributions = &contributions }).encode(a);
        defer a.free(proof);
        const entry: raft.Entry = .{ .index = activation_index, .term = hard.current_term, .data = proof };
        try legacy.wal.groupStorage().persistReady(31, .{ .hard_state = hard, .entries = &.{entry} });
        try std.testing.expectEqual(.conditional, legacy.wal.row_decoder_floor);
        const gap = try application.encodeSingleCommand(a, entry.term, activation_index + 1, entry.data);
        defer a.free(gap);
        try std.testing.expectError(error.InvalidCommittedEntriesEncoding, legacy.projectionBuilder().applyBatch(.{
            .group_id = 31,
            .commit_index = activation_index + 1,
            .entries_bytes = gap,
        }));
        try std.testing.expect(legacy.row_activation == null);
        try std.testing.expect(try legacy.projection.latestBatch(31) == null);
        const encoded = try raft_entries.encodeCommittedEntries(a, &.{entry});
        defer a.free(encoded);
        try legacy.projectionBuilder().applyBatch(.{ .group_id = 31, .commit_index = activation_index, .entries_bytes = encoded });
        try std.testing.expectEqualDeep(Replica.ProjectedActivation{ .index = activation_index, .protocol = protocol }, legacy.row_activation.?);

        // Projection publication can lead the completed cursor. Retrying
        // the same prefix must work while a missing successor must fail.
        try legacy.projectionBuilder().applyBatch(.{ .group_id = 31, .commit_index = activation_index, .entries_bytes = encoded });
        const skipped = try application.encodeSingleCommand(a, entry.term, activation_index + 2, "");
        defer a.free(skipped);
        try std.testing.expectError(error.InvalidCommittedEntriesEncoding, legacy.projectionBuilder().applyBatch(.{
            .group_id = 31,
            .commit_index = activation_index + 2,
            .entries_bytes = skipped,
        }));
        try std.testing.expectEqual(@as(u64, activation_index), (try legacy.projection.latestBatch(31)).?.commit_index);
        try std.testing.expectEqual(@as(u64, 0), legacy.wal.completedAppliedIndex());
    }
    {
        var reopened = try Replica.openBoundPlacement(a, io, node, placement, &voters, null);
        defer reopened.deinit();
        try std.testing.expectEqual(.conditional, reopened.wal.row_decoder_floor);
        reopened.cohort = .{ .alloc = a, .members = &members, .voters = &voters };
        defer reopened.cohort = null;
        reopened.row_scope = .{ .cohort_digest = cohort_digest, .kind = .relational, .bounds = .{ .start = "", .end = "" } };
        try reopened.restoreRowState();
        try std.testing.expectEqualDeep(Replica.ProjectedActivation{ .index = activation_index, .protocol = protocol }, reopened.row_activation.?);
        try std.testing.expectEqual(@as(?u64, projected_index), reopened.conditionalActivationIndex());
    }
    {
        var reopened = try Replica.openBoundPlacement(a, io, node, placement, &voters, null);
        defer reopened.deinit();
        reopened.cohort = .{ .alloc = a, .members = &members, .voters = &voters };
        defer reopened.cohort = null;
        reopened.row_scope = .{ .cohort_digest = cohort_digest, .kind = .relational, .bounds = .{ .start = "", .end = "" } };
        try reopened.restoreRowState();
        try std.testing.expectEqual(@as(?u64, projected_index), reopened.conditionalActivationIndex());
        const committed_decoder = try reopened.verifiedDecoderState(a, 31, reopened.wal.store.entries_state.items[0..@intCast(projected_index)]);
        try reopened.requireCheckpointDecoderState(a, committed_decoder);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.requireCheckpointDecoderState(a, .{}));
        var wrong_decoder = committed_decoder;
        wrong_decoder.initial.?.term += 1;
        try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.requireCheckpointDecoderState(a, wrong_decoder));
        {
            members[0].activation_key_id[0] ^= 1;
            try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.requireCheckpointDecoderState(a, committed_decoder));
            members[0].activation_key_id[0] ^= 1;
        }
        members[0].identity.public_key[0] ^= 1;
        try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.requireCheckpointDecoderState(a, committed_decoder));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, reopened.restoreRowState());
        try std.testing.expect(reopened.row_activation == null);
        members[0].identity.public_key[0] ^= 1;

        // Reproduce a recovery assembled from an older apply projection and
        // a WAL whose completed cursor has already passed that projection.
        var hard = reopened.wal.store.hard_state;
        hard.commit_index = projected_index + 1;
        const next: raft.Entry = .{ .index = hard.commit_index, .term = hard.current_term };
        try reopened.wal.groupStorage().persistReady(31, .{ .hard_state = hard, .entries = &.{next} });
        try reopened.wal.setAppliedIndex(next.index);
        try reopened.wal.flushForShutdown();
    }
    {
        var mismatched = try Replica.openBoundPlacement(a, io, node, placement, &voters, null);
        defer mismatched.deinit();
        try std.testing.expect(mismatched.wal.row_decoder_floor != .ordinary);
        mismatched.cohort = .{ .alloc = a, .members = &members, .voters = &voters };
        defer mismatched.cohort = null;
        mismatched.row_scope = .{ .cohort_digest = cohort_digest, .kind = .relational, .bounds = .{ .start = "", .end = "" } };
        try std.testing.expectEqual(projected_index + 1, mismatched.wal.durableCompletedAppliedIndex());
        try std.testing.expectError(error.InvalidManagedApplyIdentity, mismatched.restoreRowState());
        try std.testing.expect(mismatched.row_activation == null);

        const entry: raft.Entry = .{
            .index = projected_index + 1,
            .term = mismatched.wal.store.hard_state.current_term,
            .data = @constCast("del:" ++ Replica.activation_key),
        };
        const encoded = try raft_entries.encodeCommittedEntries(a, &.{entry});
        defer a.free(encoded);
        // Inject a projection that has reached the durable cut but lacks
        // the activation. The normal reducer forbids this mutation.
        try mismatched.applyProjection(.{ .group_id = 31, .commit_index = entry.index, .entries_bytes = encoded });
        try std.testing.expectError(error.InvalidManagedApplyIdentity, mismatched.restoreRowState());
        try std.testing.expect(mismatched.row_activation == null);
    }
}

test "managed row recovery reconciles the primary receipt with the encrypted WAL projection" {
    const a = std.testing.allocator;
    const command = try row_log.encode(a, @splat(1), 10, .document, &.{.{ .key = "row", .json = "{}" }});
    defer a.free(command);
    const entries = [_]raft.Entry{
        .{ .index = 1, .term = 1 },
        .{ .index = 2, .term = 1, .data = command },
        .{ .index = 3, .term = 2 },
        .{ .index = 4, .term = 2, .data = command },
    };
    var document_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(command, &document_digest, .{});
    try std.testing.expectEqual(null, try Replica.requirePrimaryCut(&entries, 1, null));
    try std.testing.expectEqual(document_digest, (try Replica.requirePrimaryCut(&entries, 3, .{ .term = 1, .index = 2 })).?);
    try std.testing.expectEqual(null, try Replica.requirePrimaryCut(&entries, 3, .{ .term = 2, .index = 4 }));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCut(&entries, 2, null));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCut(&entries, 4, .{ .term = 1, .index = 2 }));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCut(&entries, 3, .{ .term = 1, .index = 4 }));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCut(&entries, 3, .{ .term = 2, .index = 3 }));
    const base_receipt: checkpoint_wire.CohortPrimaryEvidence = .{ .position = .{ .term = 1, .index = 2 }, .command_digest = document_digest, .conditional_outcome = null };
    try std.testing.expectEqual(null, try Replica.requirePrimaryCutAfter(entries[2..], 2, 3, .{ .term = 1, .index = 2 }, base_receipt));
    try std.testing.expectEqual(document_digest, (try Replica.requirePrimaryCutAfter(entries[2..], 2, 4, .{ .term = 2, .index = 4 }, base_receipt)).?);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCutAfter(entries[2..], 2, 4, .{ .term = 1, .index = 2 }, base_receipt));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCutAfter(entries[2..], 2, 3, null, base_receipt));
    try Replica.requireLegacyRowEncoding(&entries);
    const conditional = try row_log.encode(a, @splat(1), 11, .relational, &.{.{ .key = "row", .json = "{}", .condition = .absent }});
    defer a.free(conditional);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requireLegacyRowEncoding(&.{.{ .index = 5, .term = 2, .data = conditional }}));
    const conditional_entries = entries ++ [_]raft.Entry{.{ .index = 5, .term = 2, .data = conditional }};
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(conditional, &digest, .{});
    const matched: AppliedReceipt = .{ .term = 2, .index = 5, .proof = .{ .digest = digest, .outcome = .duplicate_key } };
    try std.testing.expectEqual(digest, (try Replica.requirePrimaryCut(&conditional_entries, 5, matched)).?);
    try std.testing.expectEqual(null, try Replica.requirePrimaryCut(&conditional_entries, 4, matched));
    var wrong_digest = matched;
    wrong_digest.proof.?.digest[0] ^= 1;
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCut(&conditional_entries, 5, wrong_digest));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Replica.requirePrimaryCut(&conditional_entries, 5, .{ .term = 2, .index = 5 }));
}

test "controlled data replica isolates two encrypted groups beside an ordinary projection" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const physical = try local.storage_db_root_identity.loadOrCreate(a, io, root);
    const node: Node = .{ .node_id = 4, .store_id = 19, .replica_root_dir = root, .registry = .{ .directory = root } };
    const authority: Authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') };
    const first_id = try policy.PolicyId.parse("00112233445566778899aabbccddeeff");
    const second_id = try policy.PolicyId.parse("ffeeddccbbaa99887766554433221100");
    try tmp.dir.writeFile(io, .{ .sub_path = "00112233445566778899aabbccddeeff.json", .data =
        \\{"active":"first","keys":[{"id":"first","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "ffeeddccbbaa99887766554433221100.json", .data =
        \\{"active":"second","keys":[{"id":"second","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const tm = @import("../metadata/table_manager.zig");
    var tables = [_]tm.TableRecord{
        .{ .name = "accounts", .table_id = 7, .storage = .{ .primary_key_policy_id = first_id }, .desired_replica_count = 1 },
        .{ .name = "orders", .table_id = 8, .storage = .{ .primary_key_policy_id = second_id }, .desired_replica_count = 1 },
        .{ .name = "public", .table_id = 9, .desired_replica_count = 1 },
    };
    var ranges = [_]tm.RangeRecord{
        .{ .group_id = 31, .range_id = 9, .table_id = 7, .start_key = "", .doc_identity_shard_id = 31, .doc_identity_range_id = 9 },
        .{ .group_id = 32, .range_id = 10, .table_id = 8, .start_key = "", .doc_identity_shard_id = 32, .doc_identity_range_id = 10 },
        .{ .group_id = 33, .range_id = 11, .table_id = 9, .start_key = "", .doc_identity_shard_id = 33, .doc_identity_range_id = 11 },
    };
    var stores = [_]tm.StoreRecord{.{ .store_id = 19, .node_id = 4, .replica_root_incarnation = physical.incarnation }};
    var intents = [_]@import("../raft/reconciler.zig").PlacementIntent{
        .{ .record = .{ .group_id = 31, .replica_id = 1, .local_node_id = 4, .bootstrap_mode = .empty }, .store_id = 19, .peer_node_ids = &.{4} },
        .{ .record = .{ .group_id = 32, .replica_id = 1, .local_node_id = 4, .bootstrap_mode = .empty }, .store_id = 19, .peer_node_ids = &.{4} },
        .{ .record = .{ .group_id = 33, .replica_id = 1, .local_node_id = 4, .bootstrap_mode = .empty }, .store_id = 19, .peer_node_ids = &.{4} },
    };
    const cut: metadata.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metadata_incarnation = authority.metadata_incarnation, .metadata_epoch = 3, .metrics = .{} },
        .tables = &tables,
        .ranges = &ranges,
        .stores = &stores,
        .placement_intents = &intents,
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const marker = "put:shared-node=per-group-projection";
    const entries = [_]raft.Entry{.{ .term = 2, .index = 1, .entry_type = .normal, .data = @constCast(marker) }};
    const encoded = try raft_entries.encodeCommittedEntries(a, &entries);
    defer a.free(encoded);
    {
        const cfg: apply.RaftApplyStoreConfig = if (linked) .{ .root_dir = root } else .{ .root_dir = root, .io = io };
        var plain = try apply.RaftApplyStore.init(a, cfg);
        defer plain.deinit();
        if (linked)
            try plain.applyBatch(33, 1, encoded)
        else
            try plain.snapshotBuilder().applyBatch(.{ .group_id = 33, .commit_index = 1, .entries_bytes = encoded });

        var first = try Replica.open(a, io, node, authority, &cut, 31);
        defer first.deinit();

        // Interrupt a predecessor after it creates part of the unpublished
        // directory. An active initializer's lock keeps that state private.
        const staging = "group-32/.node-4.managed-staging";
        try tmp.dir.createDirPath(io, staging ++ "/managed-apply/data-apply-store");
        try tmp.dir.writeFile(io, .{ .sub_path = staging ++ "/managed-apply/data-apply-store/previous-attempt", .data = "abandoned" });
        {
            const lock = try tmp.dir.createFile(io, "group-32/.node-4.managed-bootstrap.lock", .{ .truncate = false, .lock = .exclusive });
            defer lock.close(io);
            try std.testing.expectError(error.StorageOwnerAdmissionPending, Replica.open(a, io, node, authority, &cut, 32));
            _ = try tmp.dir.statFile(io, staging ++ "/managed-apply/data-apply-store/previous-attempt", .{});
            try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "group-32/node-4", .{}));
        }
        // An existing final directory must remain intact even when it is
        // an incomplete or incompatible owner.
        try tmp.dir.createDir(io, "group-32/node-4", .default_dir);
        try tmp.dir.writeFile(io, .{ .sub_path = "group-32/node-4/other-owner", .data = "preserve" });
        try std.testing.expectError(error.InvalidReplicaState, Replica.open(a, io, node, authority, &cut, 32));
        _ = try tmp.dir.statFile(io, "group-32/node-4/other-owner", .{});
        try tmp.dir.rename("group-32/node-4", tmp.dir, "retained-other-owner", io);

        var second = try Replica.open(a, io, node, authority, &cut, 32);
        defer second.deinit();
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, staging, .{}));
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "group-32/node-4/managed-apply/data-apply-store/previous-attempt", .{}));
        for ([_]*Replica{ &first, &second }) |replica| {
            const group = replica.placement.record.group_id;
            try replica.wal.groupStorage().persistReady(group, .{
                .hard_state = .{ .current_term = 2, .voted_for = 4, .commit_index = 1 },
                .entries = &entries,
            });
            try replica.projectionBuilder().applyBatch(.{ .group_id = group, .commit_index = 1, .entries_bytes = encoded });
            try replica.wal.setAppliedIndex(1);
        }
        try std.testing.expectEqual(@as(u64, 1), (try plain.latestBatch(33)).?.commit_index);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, first.projectionBuilder().applyBatch(.{ .group_id = 32, .commit_index = 1, .entries_bytes = encoded }));
        try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, Replica.open(a, io, node, authority, &cut, 33));
        // Changing the catalog policy alone cannot enroll a plaintext
        // projection in place. It must remain available for migration.
        tables[2].storage.primary_key_policy_id = first_id;
        try std.testing.expectError(error.InvalidReplicaState, Replica.open(a, io, node, authority, &cut, 33));
        tables[2].storage.primary_key_policy_id = null;
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "group-33", .{}));
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "data-apply-store/directory.key", .{}));
    }
    const first_path = "group-31/node-4/managed-apply/data-apply-store/directory.key";
    const second_path = "group-32/node-4/managed-apply/data-apply-store/directory.key";
    const first_key = try tmp.dir.readFileAlloc(io, first_path, a, .limited(8192));
    defer a.free(first_key);
    const second_key = try tmp.dir.readFileAlloc(io, second_path, a, .limited(8192));
    defer a.free(second_key);
    try tmp.dir.rename(second_path, tmp.dir, "retained-second-key", io);
    try std.testing.expectError(error.InvalidReplicaState, Replica.open(a, io, node, authority, &cut, 32));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, second_path, .{}));
    try tmp.dir.writeFile(io, .{ .sub_path = second_path, .data = first_key });
    try std.testing.expectError(error.CorruptInput, Replica.open(a, io, node, authority, &cut, 32));
    try tmp.dir.writeFile(io, .{ .sub_path = second_path, .data = second_key });
    intents[1].record.bootstrap_mode = .persisted;
    var reopened = try Replica.open(a, io, node, authority, &cut, 32);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 1), reopened.wal.completedAppliedIndex());
    try std.testing.expectEqual(@as(u64, 1), (try reopened.projection.latestBatch(32)).?.commit_index);
    // Reopen the released plaintext layout beside the managed projection.
    const existing: apply.RaftApplyStoreConfig = if (linked) .{ .root_dir = root, .create_if_missing = false } else .{ .root_dir = root, .io = io, .create_if_missing = false };
    var reopened_plain = try apply.RaftApplyStore.init(a, existing);
    defer reopened_plain.deinit();
    try std.testing.expectEqual(@as(u64, 1), (try reopened_plain.latestBatch(33)).?.commit_index);
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "data-apply-groups/group-33/directory.key", .{}));
}
