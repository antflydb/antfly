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

//! Durable source actor authority. Provider offsets, admission receipts and
//! authoritative commit references are separate positions. All returned state
//! borrows its inputs plus the supplied attempt arena; encode before releasing
//! either. This module never treats acceptance as an index publication.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const source_contract = @This();
pub const Digest = [32]u8;
pub const artifact_control = @import("source_artifact_control.zig");
pub const checkpoint_authority = @import("source_checkpoint_authority.zig");
pub const protocol_version: u16 = 101;
pub const closing_protocol_version: u16 = 115;
pub const native_bootstrap_protocol_version: u16 = 130;
pub const scoped_snapshot_protocol_version: u16 = 131;
pub const legacy_handover_protocol_version: u16 = 137;
pub const scoped_stream_lifecycle_protocol_version: u16 = 138;
pub const scoped_completion_health_protocol_version: u16 = 252;
pub const independent_completion_stall_protocol_version: u16 = 253;
pub const qualified_completion_stall_protocol_version: u16 = 254;
pub const retained_payload_protocol_version: u16 = 255;
pub const payload_prewrite_protocol_version: u16 = 258;
pub const epoch_attempt_retirement_protocol_version: u16 = 259;
pub const epoch_attempt_progress_protocol_version: u16 = 260;
pub const stream_progress_protocol_version: u16 = 403;
/// Enroll the decoders needed through the first streaming commit before
/// publishing any snapshot page. A successor may have only a quorum.
pub const native_bootstrap_decoder_floor = @max(payload_prewrite_protocol_version, stream_progress_protocol_version);
pub const max_payload_cleanup_cursor_bytes = 2048;
pub const completion_wait_timeout_ms = 30 * std.time.ms_per_s;
pub const completion_wait_error = "SourceOutcomeUnresolved";
pub const legacy_handover_phase = "native_legacy_handover";

pub fn legacyHandoverCheckpoint(record: anytype) ?[]const u8 {
    if ((!std.mem.eql(u8, record.phase, "streaming") and !std.mem.eql(u8, record.phase, legacy_handover_phase)) or
        !std.mem.eql(u8, record.cutover_mode, "exported_snapshot") or
        record.prepared_checkpoint.len == 0 or record.stream_checkpoint.len == 0 or
        record.retired_cutover_authority_id != 0 or record.pending_snapshot_page != null or
        record.snapshot_cleanup_job.len != 0) return null;
    return record.stream_checkpoint;
}

pub fn supportsLegacyHandover(source: std.json.Value) bool {
    if (source != .object) return false;
    const kind = source.object.get("type") orelse return false;
    if (kind != .string or !std.mem.eql(u8, kind.string, "postgres")) return false;
    for ([_][]const u8{ "routes", "on_update" }) |key| {
        if (source.object.get(key)) |value| {
            if (value != .null and !(value == .array and value.array.items.len == 0)) return false;
        }
    }
    if (source.object.get("on_delete")) |value| {
        if (value == .null) return true;
        if (value != .array or value.array.items.len > 1) return false;
        if (value.array.items.len == 1) {
            const transform = value.array.items[0];
            if (transform != .object or transform.object.count() != 1) return false;
            const operation = transform.object.get("op") orelse return false;
            return operation == .string and std.mem.eql(u8, operation.string, "$delete_document");
        }
    }
    return true;
}
pub const native_bootstrap_preparing_phase = "native_bootstrap_preparing";
pub const native_bootstrap_snapshot_phase = "native_bootstrap_snapshot";
pub const native_bootstrap_retry_phase = "native_bootstrap_retry";
pub const native_bootstrap_applying_phase = "native_bootstrap_applying";
pub const native_bootstrap_prepared_phase = "native_bootstrap_prepared";
pub const native_bootstrap_reseed_phase = "native_bootstrap_reseed_pending";
pub fn nativeBootstrapCanReplaceExport(phase: []const u8) bool {
    return std.mem.eql(u8, phase, native_bootstrap_preparing_phase) or
        std.mem.eql(u8, phase, native_bootstrap_snapshot_phase);
}
pub fn nativeBootstrapCanReplaceStatus(record: anytype) bool {
    if (record.snapshot_offset != 0 or record.stream_checkpoint.len != 0) return false;
    if (nativeBootstrapCanReplaceExport(record.phase) or
        std.mem.eql(u8, record.phase, native_bootstrap_reseed_phase)) return true;
    if (!std.mem.eql(u8, record.phase, native_bootstrap_applying_phase)) return false;
    const page = record.pending_snapshot_page orelse return false;
    return page.managed_dispatch and page.recovery_job.len == 0;
}
pub fn isNativeBootstrapPhase(phase: []const u8) bool {
    return nativeBootstrapCanReplaceExport(phase) or
        std.mem.eql(u8, phase, native_bootstrap_reseed_phase) or
        std.mem.eql(u8, phase, native_bootstrap_applying_phase) or
        std.mem.eql(u8, phase, native_bootstrap_retry_phase) or
        std.mem.eql(u8, phase, native_bootstrap_prepared_phase);
}
pub const manifest_protocol_version: u16 = 116;
pub const max_pending_bytes = 1024 * 1024;
pub const max_state_bytes = 8 * 1024 * 1024;
pub const max_outstanding = 256;
pub const max_outstanding_encoded_bytes = 1024 * 1024;
// JSON's worst expansion is six bytes per UTF-8 input byte. Reserve one
// complete receipt/checkpoint entry, including fixed digests and field names.
const acceptance_credit = 6 * (8192 + 1024) + 1024;
fn outstandingBytes(entries: []const Accepted) usize {
    var buffer: [256]u8 = undefined;
    var counter = std.Io.Writer.Discarding.init(&buffer);
    std.json.Stringify.value(entries, .{}, &counter.writer) catch unreachable;
    return counter.fullCount();
}

pub fn digest(bytes: []const u8) Digest {
    var result: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &result, .{});
    return result;
}
fn nonzero(value: anytype) bool {
    return !std.mem.allEqual(u8, &value, 0);
}
fn text(value: []const u8, max: usize, empty: bool) bool {
    return (empty or value.len != 0) and value.len <= max and std.unicode.utf8ValidateSlice(value);
}
fn hashValue(value: anytype) Digest {
    const Output = struct {
        writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain, .flush = std.Io.Writer.noopFlush }, .buffer = &.{} },
        hash: std.crypto.hash.sha2.Sha256 = .init(.{}),
        fn drain(writer: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("writer", writer));
            for (data[0 .. data.len - 1]) |bytes| self.hash.update(bytes);
            for (0..splat) |_| self.hash.update(data[data.len - 1]);
            return std.Io.Writer.countSplat(data, splat);
        }
    };
    var out: Output = .{};
    std.json.Stringify.value(value, .{}, &out.writer) catch unreachable;
    return out.hash.finalResult();
}
pub const Destination = enum { native, writable_iceberg };
pub const Scope = struct {
    table_id: u64,
    source_id: Digest,
    source_ordinal: u32,
    generation: u64,
    definition: Digest,
    provider: Digest,
    destination: Destination,
    destination_binding: Digest,
    pub fn validate(self: Scope) !void {
        if (self.table_id == 0 or self.generation == 0 or !nonzero(self.source_id) or !nonzero(self.definition) or !nonzero(self.provider) or !nonzero(self.destination_binding)) return error.InvalidSourceControl;
    }
    pub fn sameBinding(self: Scope, other: Scope) bool {
        var left = self;
        var right = other;
        // Ordinal is a catalog locator, never the source's identity.
        left.source_ordinal = 0;
        right.source_ordinal = 0;
        return std.meta.eql(left, right);
    }
    pub fn identity(self: Scope) Digest {
        return hashValue(.{
            .domain = "antfly:source-binding:v1",
            .table_id = self.table_id,
            .source_id = self.source_id,
            .generation = self.generation,
            .definition = self.definition,
            .provider = self.provider,
            .destination = self.destination,
            .destination_binding = self.destination_binding,
        });
    }
};
/// Logical source ownership is independent of a destination plan/upload attempt.
/// Including artifact or manifest digests here would create a circular identity
/// when the frozen PREPARE bytes themselves carry this purpose.
pub const LogicalInput = struct {
    source_sequence: u64,
    batch_id: []const u8,
    checkpoint: []const u8,
    expected_checkpoint: ?[]const u8 = null,
    payload_digest: Digest,
    accepted_at_ns: u64,
};
pub fn inputFingerprint(scope: Scope, input: LogicalInput) !Digest {
    try scope.validate();
    if (input.source_sequence == 0 or input.accepted_at_ns == 0 or input.accepted_at_ns == std.math.maxInt(u64) or !text(input.batch_id, 256, false) or !text(input.checkpoint, 1024, false) or !nonzero(input.payload_digest)) return error.InvalidSourceControl;
    if (input.expected_checkpoint) |prior| if (!text(prior, 1024, false)) return error.InvalidSourceControl;
    return hashValue(.{ .domain = "antfly:logical-source-input:v1", .scope = scope.identity(), .input = input });
}
pub fn replacementTransactionId(purpose: Digest, prior: Digest, token: u64) [16]u8 {
    var id = hashValue(.{ .domain = "antfly:native-cdc-replacement:v1", .input = purpose, .previous = prior, .token = token })[0..16].*;
    if (!nonzero(id)) id[15] = 1;
    return id;
}

pub const Reservation = struct {
    sequence: u64,
    /// Null for bootstrap pages and keepalives. A change whose provider
    /// supplied no timestamp still advances the applied clock with zero.
    source_commit_at_ms: ?u64 = null,
    batch_id: []const u8,
    checkpoint: []const u8,
    expected_checkpoint: ?[]const u8 = null,
    accepted_at_ns: u64,
    payload_digest: Digest,
    plan_digest: Digest,
    transaction_id: [16]u8,
    destination: Destination,
    /// Recoverable original routing/destination authority, not current routes.
    delivery_manifest: []const u8,
    previous_reservation_digest: Digest = @splat(0),
    replan_receipt: []const u8 = "",
    artifact: ?artifact_control.Spec = null,
    retain_manifest: bool = false,
    retain_payload: bool = false,
    pub fn jsonStringify(self: Reservation, stream: anytype) @TypeOf(stream.*).Error!void {
        return writeArtifactFields(self, stream);
    }

    pub fn validate(self: Reservation) !void {
        if (self.sequence == 0 or self.accepted_at_ns == 0 or self.accepted_at_ns == std.math.maxInt(u64) or
            !text(self.batch_id, 256, false) or !text(self.checkpoint, 1024, false) or
            !text(self.delivery_manifest, max_pending_bytes, false) or
            !nonzero(self.payload_digest) or !nonzero(self.plan_digest) or !nonzero(self.transaction_id)) return error.InvalidSourceControl;
        if (self.artifact) |spec| try spec.validate();
        if (self.retain_payload and (!self.retain_manifest or self.destination != .native)) return error.InvalidSourceControl;
        if (self.retain_manifest and (self.artifact == null or self.delivery_manifest.len > artifact_control.max_manifest_bytes)) return error.InvalidSourceControl;
        if (self.expected_checkpoint) |previous| if (!text(previous, 1024, false)) return error.InvalidSourceControl;
        if (!text(self.replan_receipt, 8192, true) or nonzero(self.previous_reservation_digest) != (self.replan_receipt.len != 0)) return error.InvalidSourceControl;
    }
    pub fn inputFingerprint(self: Reservation, scope: Scope) !Digest {
        return source_contract.inputFingerprint(scope, .{ .source_sequence = self.sequence, .batch_id = self.batch_id, .checkpoint = self.checkpoint, .expected_checkpoint = self.expected_checkpoint, .payload_digest = self.payload_digest, .accepted_at_ns = self.accepted_at_ns });
    }
    pub fn identity(self: Reservation, scope: Scope) Digest {
        const legacy = hashValue(.{
            .domain = "antfly:source-reservation:v1",
            .scope = scope.identity(),
            .sequence = self.sequence,
            .batch_id = self.batch_id,
            .checkpoint = self.checkpoint,
            .expected_checkpoint = self.expected_checkpoint,
            .accepted_at_ns = self.accepted_at_ns,
            .payload_digest = self.payload_digest,
            .plan_digest = self.plan_digest,
            .transaction_id = self.transaction_id,
            .destination = self.destination,
            .delivery_manifest = self.delivery_manifest,
            .previous_reservation_digest = self.previous_reservation_digest,
            .replan_receipt = self.replan_receipt,
        });
        const prior = if (self.artifact) |spec| hashValue(.{ .domain = "antfly:source-reservation:v2", .legacy = legacy, .artifact = spec }) else legacy;
        const retained = if (self.retain_manifest) hashValue(.{ .domain = "antfly:source-reservation:v3", .prior = prior, .retain_manifest = true }) else prior;
        const prior_payload = if (self.retain_payload) hashValue(.{ .domain = "antfly:source-reservation:v4", .prior = retained, .retain_payload = true }) else retained;
        if (self.source_commit_at_ms) |time| return hashValue(.{ .domain = "antfly:source-reservation:v5", .prior = prior_payload, .source_commit_at_ms = time });
        return prior_payload;
    }
};
pub const Frontier = struct {
    sequence: u64 = 0,
    checkpoint: []const u8 = "",
    receipt_digest: Digest = @splat(0),
    reservation_digest: Digest = @splat(0),
    reference: []const u8 = "",
};
pub const Accepted = struct {
    sequence: u64,
    source_commit_at_ms: ?u64 = null,

    checkpoint: []const u8,
    reservation_digest: Digest,
    payload_digest: Digest,
    receipt: []const u8,

    pub fn jsonStringify(self: Accepted, stream: anytype) @TypeOf(stream.*).Error!void {
        return writeArtifactFields(self, stream);
    }
};
pub fn lastChange(entries: []const Accepted) ?Accepted {
    var i = entries.len;
    while (i > 0) {
        i -= 1;
        if (entries[i].source_commit_at_ms != null) return entries[i];
    }
    return null;
}

pub const StreamChange = struct {
    sequence: u64,
    source_commit_at_ms: u64,
    applied_at_ms: u64,
};

pub const Commit = struct {
    sequence: u64,
    receipt_digest: Digest,
    reference: []const u8,
    /// The publisher samples this only after verifying destination
    /// completion. Replicas and duplicate commits never sample a clock.
    applied_at_ms: ?u64 = null,

    pub fn jsonStringify(self: Commit, stream: anytype) @TypeOf(stream.*).Error!void {
        return writeArtifactFields(self, stream);
    }
};

pub const StreamFailure = struct {
    code: []const u8,
    terminal: bool,
    observed_at_ms: u64,

    fn validate(self: StreamFailure) !void {
        if (!text(self.code, 128, false) or self.observed_at_ms == 0) return error.InvalidSourceControl;
    }
};

pub const PayloadPrewrite = struct {
    manifest: artifact_control.RecoveryManifest,
    discarding: bool = false,
    cleanup_cursor: ?[]const u8 = null,
};

pub const State = struct {
    version: u32 = 1,
    revision: u64 = 0,
    scope: ?Scope = null,
    pending: ?Reservation = null,
    pending_no_admission_receipt: ?[]const u8 = null,
    epoch_retirement_next_member: ?u16 = null,
    superseded_payload: ?artifact_control.RecoveryManifest = null,
    payload_prewrite: ?PayloadPrewrite = null,
    payload_cleanup_cursor: ?[]const u8 = null,
    accepted: Frontier = .{},
    committed: Frontier = .{},
    last_stream_change: ?StreamChange = null,
    outstanding: []const Accepted = &.{},
    retired: bool = false,
    closing: bool = false,
    scope_fencing: bool = false,
    native_bootstrap_checkpoint: ?[]const u8 = null,
    native_bootstrap_first_page: ?Digest = null,
    stream_failure: ?StreamFailure = null,
    completion_wait_since_ms: ?u64 = null,
    completion_stalled_at_ms: ?u64 = null,
    completion_wait_independent: bool = false,

    manifest_retention: bool = false,
    retirement_receipt: []const u8 = "",
    retired_reservation_digest: Digest = @splat(0),
    artifact_control: ?@import("source_artifact_control.zig").State = null,
    checkpoint_authority: ?source_contract.checkpoint_authority.Spec = null,
    checkpoint_transfer_merge_id: ?u64 = null,
    checkpoint_transfer_target: ?checkpoint_authority.Spec = null,
    checkpoint_preparation: ?checkpoint_authority.Preparation = null,
    checkpoint_install_receipt: ?@import("antfly_local_sources").storage_source_scope.CheckpointInstallReceipt = null,
    pub fn checkpointTransferDrained(self: State) bool {
        const ledger = self.artifact_control orelse return false;
        return self.scope_fencing and !self.closing and !self.retired and self.outstanding.len == 0 and
            self.superseded_payload == null and self.payload_prewrite == null and self.accepted.sequence == self.committed.sequence and
            ledger.current == null and (self.pending == null or self.pending_no_admission_receipt != null);
    }
    fn requireCheckpointDrain(self: State, transfer: @FieldType(checkpoint_authority.Preparation, "transfer")) !void {
        const actor = self.scope orelse return error.SourceBindingConflict;
        if (!self.checkpointTransferDrained()) return error.SourcePendingWork;
        const ledger = self.artifact_control.?;
        const donor = transfer.donor;
        if (donor.spec.actor_table_id != actor.table_id or !std.meta.eql(donor.spec.source_id, actor.source_id) or
            donor.spec.generation != actor.generation or !std.meta.eql(donor.spec.binding, actor.identity()) or
            donor.last_committed_sequence != self.committed.sequence or donor.closed_through_token > ledger.next_token)
            return error.SourceCheckpointConflict;
        if (transfer.handoff().checkpoint) |bytes| {
            const head = try @import("antfly_local_sources").storage_source_checkpoint.Head.decode(bytes);
            if (!std.mem.eql(u8, head.checkpoint, self.committed.checkpoint)) return error.SourceCheckpointConflict;
        }
    }

    pub fn reportedStreamFailure(self: State) ?StreamFailure {
        if (self.stream_failure) |failure| return failure;
        if (self.completion_stalled_at_ms) |observed|
            return .{ .code = completion_wait_error, .terminal = false, .observed_at_ms = observed };
        return null;
    }

    pub fn jsonStringify(self: State, stream: anytype) @TypeOf(stream.*).Error!void {
        return writeArtifactFields(self, stream);
    }

    fn requireInitialBootstrapCheckpoint(self: State, checkpoint: []const u8) !void {
        if (self.native_bootstrap_first_page) |page| {
            const first = nativeSnapshotScopedCheckpoint(page);
            if (!std.mem.eql(u8, &first, checkpoint)) return error.SourceCheckpointConflict;
        } else if (self.native_bootstrap_checkpoint) |expected| {
            if (!std.mem.eql(u8, expected, checkpoint)) return error.SourceCheckpointConflict;
        }
    }

    pub fn validate(self: State) !void {
        if (self.version != 1 or self.outstanding.len > max_outstanding or !text(self.retirement_receipt, 8192, true)) return error.InvalidSourceControl;
        if (self.scope) |scope| try scope.validate() else {
            if (self.revision != 0 or self.pending != null or self.artifact_control != null or self.checkpoint_authority != null or self.accepted.sequence != 0 or self.committed.sequence != 0 or self.outstanding.len != 0 or self.retired or self.closing or self.scope_fencing) return error.InvalidSourceControl;
        }
        if (self.checkpoint_authority) |authority| {
            try authority.validate();
            if (self.scope == null or self.scope.?.destination != .native or self.artifact_control == null or !std.mem.eql(u8, &authority.binding, &self.scope.?.identity()) or (authority.retirement != null and !self.retired)) return error.InvalidSourceControl;
        }
        if (self.stream_failure) |failure| {
            if (!self.scope_fencing) return error.InvalidSourceControl;
            try failure.validate();
        }
        if (self.manifest_retention and (self.scope == null or self.artifact_control == null)) return error.InvalidSourceControl;
        if (self.native_bootstrap_checkpoint) |checkpoint| {
            if (!self.scope_fencing or !text(checkpoint, 1024, false)) return error.InvalidSourceControl;
        }
        if (self.native_bootstrap_first_page) |digest_value| {
            if (self.native_bootstrap_checkpoint == null or !nonzero(digest_value)) return error.InvalidSourceControl;
        }
        if (self.scope_fencing and (self.checkpoint_authority == null or self.scope == null or self.scope.?.destination != .native)) return error.InvalidSourceControl;
        if (self.committed.sequence > self.accepted.sequence) return error.InvalidSourceControl;
        if (self.last_stream_change) |last| {
            if (last.sequence == 0 or last.sequence > self.committed.sequence or last.applied_at_ms == 0)
                return error.InvalidSourceControl;
        }
        for ([_]Frontier{ self.accepted, self.committed }) |frontier| {
            if (!text(frontier.checkpoint, 1024, frontier.sequence == 0) or !text(frontier.reference, 8192, frontier.sequence == 0)) return error.InvalidSourceControl;
            if ((frontier.sequence == 0) != (frontier.checkpoint.len == 0)) return error.InvalidSourceControl;
            if (frontier.sequence == 0) {
                if (nonzero(frontier.receipt_digest) or nonzero(frontier.reservation_digest) or frontier.reference.len != 0) return error.InvalidSourceControl;
            } else if (!nonzero(frontier.receipt_digest) or !nonzero(frontier.reservation_digest)) return error.InvalidSourceControl;
        }
        if (self.payload_prewrite) |prewrite| {
            if (prewrite.cleanup_cursor) |cursor| {
                if (!prewrite.discarding or !text(cursor, max_payload_cleanup_cursor_bytes, true)) return error.InvalidSourceControl;
            }
            try prewrite.manifest.validate();
            if (!self.scope_fencing or self.scope == null or self.retired or
                self.artifact_control == null or self.artifact_control.?.current != null)
                return error.InvalidSourceControl;
        }
        if (self.pending) |pending| {
            try pending.validate();
            if (pending.sequence == 1) {
                self.requireInitialBootstrapCheckpoint(pending.checkpoint) catch return error.InvalidSourceControl;
            }
            if (pending.retain_manifest != self.manifest_retention) return error.InvalidSourceControl;
            if (self.scope == null or pending.destination != self.scope.?.destination) return error.SourceBindingConflict;
            if (pending.sequence != (std.math.add(u64, self.accepted.sequence, 1) catch return error.InvalidSourceControl) or !predecessor(pending.expected_checkpoint, self.accepted)) return error.InvalidSourceControl;
        }
        var next = self.committed.sequence;
        for (self.outstanding) |entry| {
            next = std.math.add(u64, next, 1) catch return error.InvalidSourceControl;
            if (entry.sequence != next or !text(entry.checkpoint, 1024, false) or !text(entry.receipt, 8192, false) or !nonzero(entry.reservation_digest) or !nonzero(entry.payload_digest)) return error.InvalidSourceControl;
        }
        if (next != self.accepted.sequence) return error.InvalidSourceControl;
        const queued_bytes = outstandingBytes(self.outstanding);
        if (queued_bytes > max_outstanding_encoded_bytes or (self.pending != null and
            acceptance_credit > max_outstanding_encoded_bytes - queued_bytes)) return error.InvalidSourceControl;
        if (self.accepted.sequence != 0 and !std.mem.eql(u8, &self.accepted.receipt_digest, &digest(self.accepted.reference))) return error.InvalidSourceControl;
        if (self.outstanding.len != 0) {
            const last = self.outstanding[self.outstanding.len - 1];
            if (!std.mem.eql(u8, last.checkpoint, self.accepted.checkpoint) or
                !std.mem.eql(u8, &last.reservation_digest, &self.accepted.reservation_digest) or
                !std.mem.eql(u8, last.receipt, self.accepted.reference)) return error.InvalidSourceControl;
        } else if (self.accepted.sequence != 0 and
            (!std.mem.eql(u8, &self.accepted.receipt_digest, &self.committed.receipt_digest) or
                !std.mem.eql(u8, &self.accepted.reservation_digest, &self.committed.reservation_digest) or
                !std.mem.eql(u8, self.accepted.checkpoint, self.committed.checkpoint))) return error.InvalidSourceControl;
        if (self.artifact_control) |ledger| {
            try ledger.validate();
            if (ledger.last_reclaimed) |last| if (!std.mem.eql(u8, &last.spec.binding, &self.scope.?.identity())) return error.InvalidSourceControl;
            if (ledger.current) |record| {
                if (self.manifest_retention != (record.recovery != null)) return error.InvalidSourceControl;
                if (self.pending) |pending| {
                    if (pending.retain_manifest != self.manifest_retention) return error.InvalidSourceControl;
                    if (pending.retain_manifest) {
                        const retained = record.recovery orelse return error.InvalidSourceControl;
                        if (!std.mem.eql(u8, &retained.digest, &pending.plan_digest) or !std.mem.eql(u8, retained.bytes, pending.delivery_manifest)) return error.InvalidSourceControl;
                    }
                }
                if (!std.mem.eql(u8, &record.spec.binding, &self.scope.?.identity()) or self.retired) return error.InvalidSourceControl;
                switch (record.phase) {
                    .reserved, .sealed => {
                        const pending = self.pending orelse return error.InvalidSourceControl;
                        if (!std.mem.eql(u8, &record.reservation, &pending.identity(self.scope.?)) or pending.artifact == null or !std.meta.eql(record.spec, pending.artifact.?)) return error.InvalidSourceControl;
                    },
                    .accepted => if (self.pending != null or !std.mem.eql(u8, &record.reservation, &self.accepted.reservation_digest)) return error.InvalidSourceControl,
                    .garbage => {
                        if (self.pending) |pending| {
                            if (!std.mem.eql(u8, &record.reservation, &pending.identity(self.scope.?)) or pending.artifact == null or !std.meta.eql(record.spec, pending.artifact.?)) return error.InvalidSourceControl;
                        } else if (!std.mem.eql(u8, &record.reservation, &self.accepted.reservation_digest)) return error.InvalidSourceControl;
                    },
                }
            } else if (self.pending) |pending| {
                const reclaimed = ledger.last_reclaimed orelse return error.InvalidSourceControl;
                if (pending.artifact == null or !std.mem.eql(u8, &reclaimed.reservation, &pending.identity(self.scope.?)) or !std.meta.eql(reclaimed.spec, pending.artifact.?)) return error.InvalidSourceControl;
            }
        } else if (self.pending) |pending| if (pending.artifact != null) return error.InvalidSourceControl;
        if (self.checkpoint_transfer_merge_id == 0 or (self.checkpoint_transfer_merge_id != null and self.checkpoint_transfer_target == null)) return error.InvalidSourceControl;
        if (self.checkpoint_transfer_target) |target| {
            const prior = self.checkpoint_authority orelse return error.InvalidSourceControl;
            if (!self.scope_fencing or self.closing or self.retired) return error.InvalidSourceControl;
            try prior.requireSuccessor(target);
        }
        if (self.checkpoint_preparation) |preparation| {
            const target = self.checkpoint_transfer_target orelse return error.InvalidSourceControl;
            if (!target.sameAuthority(preparation.successor)) return error.SourceBindingConflict;
            const prior = self.checkpoint_authority orelse return error.InvalidSourceControl;
            try preparation.requirePrior(prior);
            try self.requireCheckpointDrain(preparation.transfer);
        }
        if (self.checkpoint_install_receipt) |receipt| {
            try receipt.validate();
            const authority = self.checkpoint_authority orelse return error.InvalidSourceControl;
            const native = @import("antfly_local_sources").storage_source_scope;
            if (!std.meta.eql(receipt.successor, try native.Basis.fromOwner(authority.owner)))
                return error.InvalidSourceControl;
        }
        if (self.payload_cleanup_cursor) |cursor| {
            if (!text(cursor, max_payload_cleanup_cursor_bytes, false)) return error.InvalidSourceControl;
            if (self.superseded_payload == null) {
                const ledger = self.artifact_control orelse return error.InvalidSourceControl;
                if (self.pending != null) {
                    if (!self.closing or self.pending_no_admission_receipt == null or ledger.current != null)
                        return error.InvalidSourceControl;
                } else {
                    const record = ledger.current orelse return error.InvalidSourceControl;
                    if (record.phase != .garbage or record.recovery == null) return error.InvalidSourceControl;
                }
            }
        }
        if (self.superseded_payload) |payload| {
            try payload.validate();
            if (self.pending == null or !self.pending.?.retain_payload or self.scope == null)
                return error.InvalidSourceControl;
        }
        if (self.epoch_retirement_next_member) |next_member| {
            if (next_member == 0 or next_member > 1024 or self.pending_no_admission_receipt != null or
                self.pending == null or !self.pending.?.retain_payload or
                self.artifact_control == null or self.artifact_control.?.current == null or
                self.artifact_control.?.current.?.phase != .sealed) return error.InvalidSourceControl;
        }
        if (self.pending_no_admission_receipt) |receipt| {
            if (!text(receipt, 8192, false)) return error.InvalidSourceControl;
            const pending = self.pending orelse return error.InvalidSourceControl;
            const scope = self.scope orelse return error.InvalidSourceControl;
            if (!self.scope_fencing or scope.destination != .native or pending.artifact == null)
                return error.InvalidSourceControl;
            const ledger = self.artifact_control orelse return error.InvalidSourceControl;
            const retirement = if (ledger.current) |record|
                record.retirement orelse return error.InvalidSourceControl
            else
                (ledger.last_reclaimed orelse return error.InvalidSourceControl).retirement;
            if (!std.meta.eql(retirement, digest(receipt))) return error.InvalidSourceControl;
        }
        if (self.retired and (self.pending != null or self.outstanding.len != 0 or self.retirement_receipt.len == 0)) return error.InvalidSourceControl;
        if (!self.retired and (self.retirement_receipt.len != 0 or nonzero(self.retired_reservation_digest))) return error.InvalidSourceControl;
    }
    fn advance(self: State) !State {
        var next = self;
        next.revision = std.math.add(u64, self.revision, 1) catch return error.InvalidSourceControl;
        return next;
    }
};
fn predecessor(previous: ?[]const u8, accepted: Frontier) bool {
    if (accepted.sequence == 0) return previous == null;
    return previous != null and std.mem.eql(u8, previous.?, accepted.checkpoint);
}
/// Persist the applied native evidence, so metadata can revalidate it after
/// reclamation or a process restart without consulting the retired root.
pub const NativeNoAdmissionProof = struct {
    command: native.control.Command,
    cut: native.control.scope.Cut,
    observation: native.control.Observation,

    const native = @import("antfly_local_sources").storage_source_scope_ordered;

    fn requireAttempt(self: NativeNoAdmissionProof, state: State, reservation: Digest) !void {
        try native.validateOutcome(self.command, self.cut, .{ .applied = self.observation });
        const intent = self.command.intent;
        if (intent.action != .fence_attempt) return error.SourcePayloadConflict;
        const attempt = intent.action.fence_attempt;
        const pending = state.pending orelse return error.SourcePendingWork;
        const actor = state.scope orelse return error.SourceBindingConflict;
        const authority = state.checkpoint_authority orelse return error.SourceBindingConflict;
        try authority.requireOwner(intent.owner);
        if (intent.spec.actor_table_id != actor.table_id or !std.meta.eql(intent.spec.source_id, actor.source_id) or
            !std.meta.eql(intent.spec.binding, actor.identity()) or intent.spec.generation != actor.generation or
            !std.meta.eql(attempt.transaction_id, pending.transaction_id) or !std.meta.eql(attempt.reservation, reservation) or
            attempt.reference.sequence != pending.sequence or attempt.reference.token != pending.artifact.?.token())
            return error.SourcePayloadConflict;
    }
};

pub const Replan = struct {
    reservation_digest: Digest,
    plan_digest: Digest,
    transaction_id: [16]u8,
    delivery_manifest: []const u8,
    not_admitted_receipt: []const u8,
    artifact: ?artifact_control.Spec = null,
    retain_manifest: bool = false,
    retain_payload: bool = false,
    pub fn jsonStringify(self: Replan, stream: anytype) @TypeOf(stream.*).Error!void {
        return writeArtifactFields(self, stream);
    }
};

pub const ScopedSnapshotCut = struct {
    provider_checkpoint: []const u8,
    first_page: Digest,
};

const native_snapshot_checkpoint_prefix = "native_snapshot_page:";
pub fn nativeSnapshotScopedCheckpoint(page: Digest) [native_snapshot_checkpoint_prefix.len + 64]u8 {
    return native_snapshot_checkpoint_prefix.* ++ std.fmt.bytesToHex(page, .lower);
}

pub fn isNativeSnapshotScopedCheckpoint(checkpoint: []const u8) bool {
    return std.mem.startsWith(u8, checkpoint, native_snapshot_checkpoint_prefix);
}

pub const Mutation = union(enum) {
    observe_stream_failure: ?StreamFailure,
    observe_qualified_stream_failure: ?StreamFailure,
    observe_completion_wait: u64,
    observe_completion_stall: u64,
    observe_qualified_completion_stall: u64,
    begin_legacy_handover: struct {
        scope: Scope,
        authority: checkpoint_authority.Spec,
        checkpoint: []const u8,
    },
    /// Stop new grants while preserving original recovery and cleanup debt.
    close: void,
    enable_scope_fencing: void,
    certify_native_bootstrap: []const u8,
    certify_native_snapshot_pages: ScopedSnapshotCut,
    configure: Scope,
    bind_checkpoint: checkpoint_authority.Spec,
    begin_checkpoint_transfer: checkpoint_authority.TransferIntent,
    prepare_checkpoint_successor: checkpoint_authority.Preparation,
    adopt_checkpoint_successor: checkpoint_authority.Adoption,
    fence_checkpoint: struct { authority_digest: Digest, proof: Digest },
    pin_payload_prewrite: artifact_control.RecoveryManifest,
    discard_payload_prewrite: Digest,
    clear_payload_prewrite: Digest,
    checkpoint_payload_prewrite: struct { manifest_digest: Digest, cursor: []const u8 },
    reserve: Reservation,
    /// The adapter proves old routes cannot admit a delayed original attempt.
    /// This changes delivery authority, not logical source progress or payload.
    replan: Replan,
    seal_artifact: struct { reservation_digest: Digest, stamp: Digest },
    /// Persist the full terminal proof before removing the old native upload.
    /// A metadata seal is required before any native admission can start.
    /// Win the actor CAS against that seal to prove the attempt was unadmitted.
    fence_unsealed_delivery_attempt: Digest,
    reclaim_superseded_payload: Digest,
    discard_fenced_pending: Digest,
    checkpoint_payload_cleanup: struct { manifest_digest: Digest, cursor: []const u8 },
    checkpoint_epoch_retirement: struct { reservation_digest: Digest, next_member: u16 },
    fence_delivery_attempt: struct { reservation_digest: Digest, no_admission_receipt: []const u8 },
    retire_artifact: struct { reservation_digest: Digest, proof: Digest, reason: enum { unsealed, not_admitted, committed } },
    reclaim_artifact: struct { reservation_digest: Digest, proof: Digest },
    accept: struct {
        reservation_digest: Digest,
        receipt: []const u8,
        /// Only a proven authoritative commit supplies this reference.
        commit_reference: ?[]const u8 = null,
    },
    commit: Commit,
    retire: struct { receipt: []const u8 },
    /// The adapter must prove the original attempt was rejected/fenced and
    /// source-owned retirement is complete. An ambiguous attempt cannot use
    /// this transition. The pending identity remains in the retired record.
    reject_and_retire: struct { reservation_digest: Digest, receipt: []const u8 },
    reseed: Scope,

    pub fn validate(self: Mutation) !void {
        switch (self) {
            .pin_payload_prewrite => |manifest| try manifest.validate(),
            .checkpoint_payload_prewrite => |progress| if (!nonzero(progress.manifest_digest) or !text(progress.cursor, max_payload_cleanup_cursor_bytes, true)) return error.InvalidSourceControl,
            .discard_payload_prewrite, .clear_payload_prewrite => |id| if (!nonzero(id)) return error.InvalidSourceControl,
            .observe_stream_failure, .observe_qualified_stream_failure => |failure| if (failure) |value| try value.validate(),
            .observe_completion_wait, .observe_completion_stall, .observe_qualified_completion_stall => |observed| if (observed == 0) return error.InvalidSourceControl,
            .begin_legacy_handover => |handover| {
                try handover.scope.validate();
                try handover.authority.validate();
                if (handover.scope.destination != .native or handover.authority.retirement != null or
                    !std.meta.eql(handover.authority.binding, handover.scope.identity()) or
                    !text(handover.checkpoint, 1024, false)) return error.InvalidSourceControl;
            },
            .close, .enable_scope_fencing => {},
            .certify_native_bootstrap => |checkpoint| if (!text(checkpoint, 1024, false)) return error.InvalidSourceControl,
            .certify_native_snapshot_pages => |cut| if (!text(cut.provider_checkpoint, 1024, false) or !nonzero(cut.first_page)) return error.InvalidSourceControl,
            .configure, .reseed => |scope| try scope.validate(),
            .begin_checkpoint_transfer => |target| try target.validate(),
            .prepare_checkpoint_successor => |preparation| try preparation.validate(),
            .adopt_checkpoint_successor => |adoption| try adoption.validate(),
            .bind_checkpoint => |authority| {
                try authority.validate();
                if (authority.retirement != null) return error.InvalidSourceControl;
            },
            .fence_checkpoint => |fence| if (!nonzero(fence.authority_digest) or !nonzero(fence.proof)) return error.InvalidSourceControl,
            .reserve => |reservation| try reservation.validate(),
            .replan => |plan| {
                if (plan.artifact) |spec| try spec.validate();
                if (plan.retain_payload and !plan.retain_manifest) return error.InvalidSourceControl;
                if (plan.retain_manifest and (plan.artifact == null or plan.delivery_manifest.len > artifact_control.max_manifest_bytes)) return error.InvalidSourceControl;
                if (!nonzero(plan.reservation_digest) or !nonzero(plan.plan_digest) or !nonzero(plan.transaction_id) or
                    !text(plan.delivery_manifest, max_pending_bytes, false) or !text(plan.not_admitted_receipt, 8192, false)) return error.InvalidSourceControl;
            },
            .seal_artifact => |seal| if (!nonzero(seal.reservation_digest) or !nonzero(seal.stamp)) return error.InvalidSourceControl,
            .checkpoint_payload_cleanup => |progress| if (!nonzero(progress.manifest_digest) or !text(progress.cursor, max_payload_cleanup_cursor_bytes, true)) return error.InvalidSourceControl,
            .fence_unsealed_delivery_attempt, .reclaim_superseded_payload, .discard_fenced_pending => |id| if (!nonzero(id)) return error.InvalidSourceControl,
            .checkpoint_epoch_retirement => |progress| if (!nonzero(progress.reservation_digest) or progress.next_member == 0 or progress.next_member > 1024) return error.InvalidSourceControl,
            .fence_delivery_attempt => |fence| if (!nonzero(fence.reservation_digest) or !text(fence.no_admission_receipt, 8192, false)) return error.InvalidSourceControl,
            .retire_artifact => |retirement| if (!nonzero(retirement.reservation_digest) or !nonzero(retirement.proof)) return error.InvalidSourceControl,
            .reclaim_artifact => |reclaimed| if (!nonzero(reclaimed.reservation_digest) or !nonzero(reclaimed.proof)) return error.InvalidSourceControl,
            .accept => |accepted| {
                if (!nonzero(accepted.reservation_digest) or !text(accepted.receipt, 8192, false)) return error.InvalidSourceControl;
                if (accepted.commit_reference) |ref| if (!text(ref, 8192, false)) return error.InvalidSourceControl;
            },
            .commit => |committed| if (committed.applied_at_ms == 0 or committed.sequence == 0 or !nonzero(committed.receipt_digest) or !text(committed.reference, 8192, false)) return error.InvalidSourceControl,
            .retire => |retirement| if (!text(retirement.receipt, 8192, false)) return error.InvalidSourceControl,
            .reject_and_retire => |retirement| if (!nonzero(retirement.reservation_digest) or !text(retirement.receipt, 8192, false)) return error.InvalidSourceControl,
        }
    }
    pub fn apply(self: Mutation, a: A, state: State) !State {
        try self.validate();
        try state.validate();
        if (state.checkpoint_transfer_target != null) switch (self) {
            .reserve, .replan, .close, .retire, .reject_and_retire => return error.SourcePendingWork,
            else => {},
        };
        var next = try state.advance();
        switch (self) {
            .observe_completion_wait, .observe_completion_stall, .observe_qualified_completion_stall => |observed| {
                if (!state.scope_fencing or state.closing or state.retired or
                    state.pending != null or state.accepted.sequence <= state.committed.sequence)
                    return error.SourceCheckpointConflict;
                if (state.completion_wait_since_ms) |since| {
                    if (observed -| since < completion_wait_timeout_ms) return state;
                    if (self != .observe_completion_wait) {
                        if (state.completion_stalled_at_ms != null) return state;
                        next.completion_stalled_at_ms = observed;
                    } else {
                        if (state.stream_failure) |failure| {
                            if (failure.terminal or std.mem.eql(u8, failure.code, completion_wait_error)) return state;
                        }
                        next.stream_failure = .{ .code = completion_wait_error, .terminal = false, .observed_at_ms = observed };
                    }
                } else {
                    next.completion_wait_since_ms = observed;
                    next.completion_wait_independent = self == .observe_qualified_completion_stall;
                }
            },
            .observe_stream_failure, .observe_qualified_stream_failure => |failure| {
                if (!state.scope_fencing or state.closing or state.retired) return error.SourceBindingConflict;
                if (self == .observe_qualified_stream_failure and state.completion_wait_since_ms != null)
                    next.completion_wait_independent = true;
                next.stream_failure = if (failure) |value| .{
                    .code = try a.dupe(u8, value.code),
                    .terminal = value.terminal,
                    .observed_at_ms = value.observed_at_ms,
                } else null;
            },
            .begin_legacy_handover => |handover| {
                if (state.scope != null) return error.SourceBindingConflict;
                next.scope = handover.scope;
                next.checkpoint_authority = handover.authority;
                next.artifact_control = .{};
                next.scope_fencing = true;
                next.native_bootstrap_checkpoint = try a.dupe(u8, handover.checkpoint);
            },
            .enable_scope_fencing => {
                if (state.scope_fencing) return state;
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (state.closing or state.retired or scope.destination != .native or state.checkpoint_authority == null) return error.SourceBindingConflict;
                if (state.pending != null or state.outstanding.len != 0 or (if (state.artifact_control) |ledger| ledger.current != null else false)) return error.SourcePendingWork;
                next.scope_fencing = true;
            },
            .certify_native_bootstrap, .certify_native_snapshot_pages => {
                const checkpoint = switch (self) {
                    .certify_native_bootstrap => |checkpoint| checkpoint,
                    .certify_native_snapshot_pages => |cut| cut.provider_checkpoint,
                    else => unreachable,
                };
                const first_page: ?Digest = if (self == .certify_native_snapshot_pages) self.certify_native_snapshot_pages.first_page else null;
                if (!state.scope_fencing or state.closing or state.retired) return error.SourceBindingConflict;
                if (state.native_bootstrap_checkpoint) |prior| {
                    if (!std.mem.eql(u8, prior, checkpoint) or !std.meta.eql(state.native_bootstrap_first_page, first_page))
                        return error.SourceCheckpointConflict;
                    return state;
                }
                if (state.pending != null or state.accepted.sequence != 0 or
                    state.outstanding.len != 0 or state.artifact_control.?.current != null)
                    return error.SourcePendingWork;
                next.native_bootstrap_checkpoint = try a.dupe(u8, checkpoint);
                next.native_bootstrap_first_page = first_page;
            },
            .close => {
                if (state.scope == null) return error.SourceBindingConflict;
                if (state.closing or state.retired) return state;
                next.closing = true;
            },
            .configure => |scope| {
                if (state.scope) |prior| if (!prior.sameBinding(scope) or state.retired) return error.SourceBindingConflict;
                next.scope = scope;
            },
            .bind_checkpoint => |authority| {
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (state.retired or scope.destination != .native or !std.mem.eql(u8, &scope.identity(), &authority.binding)) return error.SourceBindingConflict;
                if (state.checkpoint_authority) |bound| {
                    if (!bound.sameAuthority(authority) or bound.retirement != null) return error.SourceBindingConflict;
                    return state;
                }
                if (state.closing) return error.SourceBindingConflict;
                if (state.pending != null or state.accepted.sequence != 0 or state.outstanding.len != 0) return error.SourcePendingWork;
                if (state.artifact_control) |ledger| if (ledger.current != null) return error.SourcePendingWork;
                next.checkpoint_authority = authority;
                next.artifact_control = state.artifact_control orelse .{};
            },
            .begin_checkpoint_transfer => |transfer| {
                const target = transfer.target;
                const prior = state.checkpoint_authority orelse return error.SourceBindingConflict;
                if (!state.scope_fencing or state.closing or state.retired) return error.SourceBindingConflict;
                if (state.pending) |pending| {
                    if (!pending.retain_payload) return error.SourcePendingWork;
                }
                try prior.requireSuccessor(target);
                if (state.checkpoint_transfer_target) |existing| {
                    if (!existing.sameAuthority(target) or state.checkpoint_transfer_merge_id != transfer.online_merge_id) return error.SourceBindingConflict;
                    return state;
                }
                next.checkpoint_transfer_target = target;
                next.checkpoint_transfer_merge_id = transfer.online_merge_id;
            },
            .prepare_checkpoint_successor => |preparation| {
                const target = state.checkpoint_transfer_target orelse return error.SourcePendingWork;
                if (!target.sameAuthority(preparation.successor)) return error.SourceBindingConflict;
                const prior = state.checkpoint_authority orelse return error.SourceBindingConflict;
                try preparation.requirePrior(prior);
                try state.requireCheckpointDrain(preparation.transfer);
                if (state.checkpoint_preparation) |existing| {
                    if (!existing.matches(preparation)) return error.SourceBindingConflict;
                    return state;
                }
                next.checkpoint_preparation = preparation;
            },
            .adopt_checkpoint_successor => |adoption| {
                const prior = state.checkpoint_authority orelse return error.SourceBindingConflict;
                if (prior.sameAuthority(adoption.successor)) {
                    if (!std.meta.eql(state.checkpoint_install_receipt, @as(?@TypeOf(adoption.installed), adoption.installed)))
                        return error.SourceBindingConflict;
                    return state;
                }
                const prepared = state.checkpoint_preparation orelse return error.SourcePendingWork;
                if (!prepared.matches(.{ .successor = adoption.successor, .transfer = adoption.transfer })) return error.SourceBindingConflict;
                try adoption.requireTransfer(a, prior);
                try state.requireCheckpointDrain(adoption.transfer);
                next.checkpoint_preparation = null;
                next.checkpoint_transfer_target = null;
                next.checkpoint_transfer_merge_id = null;
                next.checkpoint_authority = adoption.successor;
                next.checkpoint_install_receipt = adoption.installed;
            },
            .fence_checkpoint => |fence| {
                const authority = state.checkpoint_authority orelse return error.SourceBindingConflict;
                if (!state.retired or !std.mem.eql(u8, &authority.digest(), &fence.authority_digest)) return error.SourceBindingConflict;
                if (authority.retirement) |prior| {
                    if (!std.mem.eql(u8, &prior, &fence.proof)) return error.SourcePayloadConflict;
                    return state;
                }
                if (state.pending != null or state.outstanding.len != 0) return error.SourcePendingWork;
                if (state.artifact_control) |ledger| if (ledger.current != null) return error.SourcePendingWork;
                next.checkpoint_authority.?.retirement = fence.proof;
            },
            .reseed => |scope| {
                const prior = state.scope orelse return error.SourceBindingConflict;
                if (!state.retired or scope.table_id != prior.table_id or !std.mem.eql(u8, &scope.source_id, &prior.source_id) or
                    scope.generation != (std.math.add(u64, prior.generation, 1) catch return error.SourceBindingConflict)) return error.SourceBindingConflict;
                if (state.artifact_control) |ledger| if (ledger.current != null) return error.SourcePendingWork;
                if (state.checkpoint_authority) |authority| if (authority.retirement == null) return error.SourcePendingWork;
                // Preserve the negotiated artifact contract for the same destination.
                // An explicit, fully drained destination migration renegotiates it.
                const retain_profile = state.artifact_control != null and scope.destination == prior.destination and std.mem.eql(u8, &scope.destination_binding, &prior.destination_binding);
                next = .{ .scope = scope, .revision = next.revision, .artifact_control = if (retain_profile) .{} else null, .manifest_retention = retain_profile and state.manifest_retention };
            },
            .pin_payload_prewrite => |manifest| {
                if (!state.scope_fencing or state.scope == null or state.closing or state.retired or
                    state.checkpoint_transfer_target != null or state.payload_prewrite != null or
                    state.artifact_control == null or state.artifact_control.?.current != null or
                    (state.pending != null and state.pending_no_admission_receipt == null))
                    return error.SourcePendingWork;
                next.payload_prewrite = .{ .manifest = manifest };
            },
            .discard_payload_prewrite => |id| {
                const prewrite = state.payload_prewrite orelse return error.SourcePendingWork;
                if (!std.meta.eql(prewrite.manifest.digest, id)) return error.SourcePayloadConflict;
                if (prewrite.discarding) return state;
                next.payload_prewrite.?.discarding = true;
            },
            .checkpoint_payload_prewrite => |progress| {
                const prewrite = state.payload_prewrite orelse return error.SourcePendingWork;
                if (!prewrite.discarding or !std.meta.eql(prewrite.manifest.digest, progress.manifest_digest)) return error.SourcePayloadConflict;
                next.payload_prewrite.?.cleanup_cursor = try a.dupe(u8, progress.cursor);
            },
            .clear_payload_prewrite => |id| {
                const prewrite = state.payload_prewrite orelse return error.SourcePendingWork;
                if (!prewrite.discarding or !std.meta.eql(prewrite.manifest.digest, id)) return error.SourcePayloadConflict;
                next.payload_prewrite = null;
            },
            .reserve => |reservation| {
                if (state.payload_prewrite) |prewrite| {
                    if (prewrite.discarding or !reservation.retain_payload or
                        !std.meta.eql(prewrite.manifest.digest, reservation.plan_digest) or
                        !std.mem.eql(u8, prewrite.manifest.bytes, reservation.delivery_manifest))
                        return error.SourcePayloadConflict;
                    next.payload_prewrite = null;
                }
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (state.retired or reservation.destination != scope.destination) return error.SourceBindingConflict;
                if (state.pending) |pending| {
                    if (!std.mem.eql(u8, &pending.identity(scope), &reservation.identity(scope))) return error.SourcePayloadConflict;
                    return state;
                }
                if (state.closing) return error.SourceBindingConflict;
                if (state.manifest_retention and !reservation.retain_manifest) return error.UnsupportedOperation;
                if (nonzero(reservation.previous_reservation_digest) or reservation.replan_receipt.len != 0) return error.InvalidSourceControl;
                if (state.outstanding.len == max_outstanding or
                    acceptance_credit > max_outstanding_encoded_bytes - outstandingBytes(state.outstanding)) return error.SourceAdmissionBackpressure;
                if (reservation.sequence != (std.math.add(u64, state.accepted.sequence, 1) catch return error.SourceReceiptExpired)) return error.SourceReceiptExpired;
                if (state.accepted.sequence == 0) try state.requireInitialBootstrapCheckpoint(reservation.checkpoint);
                if (!predecessor(reservation.expected_checkpoint, state.accepted)) return error.SourceCheckpointConflict;
                if (reservation.artifact) |spec| {
                    next.artifact_control = try (state.artifact_control orelse artifact_control.State{}).reserve(reservation.identity(scope), spec, scope.identity());
                } else if (state.artifact_control != null) return error.UnsupportedOperation;
                if (reservation.retain_manifest) {
                    next.artifact_control = try next.artifact_control.?.retainManifest(reservation.identity(scope), .{ .digest = reservation.plan_digest, .bytes = reservation.delivery_manifest });
                    next.manifest_retention = true;
                }
                next.pending = reservation;
            },
            .replan => |plan| {
                if (state.payload_prewrite) |prewrite| {
                    if (prewrite.discarding or !plan.retain_payload or
                        !std.meta.eql(prewrite.manifest.digest, plan.plan_digest) or
                        !std.mem.eql(u8, prewrite.manifest.bytes, plan.delivery_manifest))
                        return error.SourcePayloadConflict;
                    next.payload_prewrite = null;
                }
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (state.retired) return error.SourceBindingConflict;
                const pending = state.pending orelse return error.SourceCheckpointConflict;
                if (std.mem.eql(u8, &pending.previous_reservation_digest, &plan.reservation_digest) and
                    std.mem.eql(u8, &pending.plan_digest, &plan.plan_digest) and
                    std.mem.eql(u8, &pending.transaction_id, &plan.transaction_id) and
                    std.mem.eql(u8, pending.delivery_manifest, plan.delivery_manifest) and
                    std.mem.eql(u8, pending.replan_receipt, plan.not_admitted_receipt) and std.meta.eql(pending.artifact, plan.artifact) and pending.retain_manifest == plan.retain_manifest and pending.retain_payload == plan.retain_payload) return state;
                if (state.superseded_payload != null) return error.SourcePendingWork;
                if (pending.retain_payload and !plan.retain_payload) return error.UnsupportedOperation;
                if (plan.retain_payload and (scope.destination != .native or pending.artifact == null))
                    return error.UnsupportedOperation;
                if (plan.retain_payload) {
                    const receipt = state.pending_no_admission_receipt orelse return error.SourcePendingWork;
                    if (!std.mem.eql(u8, receipt, plan.not_admitted_receipt)) return error.SourcePendingWork;
                }
                if (state.closing) return error.SourceBindingConflict;
                if (state.manifest_retention and !plan.retain_manifest) return error.UnsupportedOperation;
                if (!std.mem.eql(u8, &pending.identity(scope), &plan.reservation_digest)) return error.SourcePayloadConflict;
                if (std.mem.eql(u8, &pending.transaction_id, &plan.transaction_id) or
                    std.mem.eql(u8, &pending.plan_digest, &plan.plan_digest) or
                    std.mem.eql(u8, pending.delivery_manifest, plan.delivery_manifest)) return error.InvalidSourceControl;
                if (pending.artifact != null) {
                    const ledger = state.artifact_control orelse return error.InvalidSourceControl;
                    const reclaimed = ledger.last_reclaimed orelse return error.SourcePendingWork;
                    if (ledger.current != null or !std.mem.eql(u8, &reclaimed.reservation, &plan.reservation_digest) or !std.mem.eql(u8, &reclaimed.retirement, &digest(plan.not_admitted_receipt)) or plan.artifact == null) return error.SourcePendingWork;
                } else if (state.artifact_control != null and plan.artifact == null) return error.UnsupportedOperation;
                if (pending.retain_payload) next.superseded_payload = .{
                    .digest = pending.plan_digest,
                    .bytes = pending.delivery_manifest,
                };
                next.pending.?.previous_reservation_digest = plan.reservation_digest;
                next.pending.?.plan_digest = plan.plan_digest;
                next.pending.?.transaction_id = plan.transaction_id;
                next.pending.?.delivery_manifest = plan.delivery_manifest;
                next.pending.?.replan_receipt = plan.not_admitted_receipt;
                next.pending.?.artifact = plan.artifact;
                next.pending.?.retain_manifest = plan.retain_manifest;
                next.pending.?.retain_payload = plan.retain_payload;
                next.pending_no_admission_receipt = null;
                if (plan.artifact) |spec| next.artifact_control = try (state.artifact_control orelse artifact_control.State{}).reserve(next.pending.?.identity(scope), spec, scope.identity());
                if (plan.retain_manifest) {
                    next.artifact_control = try next.artifact_control.?.retainManifest(next.pending.?.identity(scope), .{ .digest = plan.plan_digest, .bytes = plan.delivery_manifest });
                    next.manifest_retention = true;
                }
            },
            .seal_artifact => |seal| {
                const pending = state.pending orelse return error.SourcePendingWork;
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (pending.artifact == null or !std.mem.eql(u8, &pending.identity(scope), &seal.reservation_digest)) return error.SourcePayloadConflict;
                const ledger = state.artifact_control orelse return error.InvalidSourceControl;
                const sealed = try ledger.seal(seal.reservation_digest, seal.stamp);
                if (std.meta.eql(ledger, sealed)) return state;
                next.artifact_control = sealed;
            },
            .checkpoint_payload_cleanup => |progress| {
                const payload = state.superseded_payload orelse payload: {
                    const ledger = state.artifact_control orelse return error.SourcePendingWork;
                    if (state.pending) |pending| {
                        if (!state.closing or state.pending_no_admission_receipt == null or ledger.current != null)
                            return error.SourcePendingWork;
                        break :payload artifact_control.RecoveryManifest{ .digest = pending.plan_digest, .bytes = pending.delivery_manifest };
                    }
                    const record = ledger.current orelse return error.SourcePendingWork;
                    if (record.phase != .garbage) return error.SourcePendingWork;
                    break :payload record.recovery orelse return error.SourcePendingWork;
                };
                if (!std.meta.eql(payload.digest, progress.manifest_digest)) return error.SourcePayloadConflict;
                if (std.mem.eql(u8, state.payload_cleanup_cursor orelse "", progress.cursor)) return state;
                next.payload_cleanup_cursor = if (progress.cursor.len == 0) null else try a.dupe(u8, progress.cursor);
            },
            .reclaim_superseded_payload => |id| {
                const payload = state.superseded_payload orelse return state;
                if (!std.meta.eql(payload.digest, id)) return error.SourcePayloadConflict;
                next.superseded_payload = null;
                next.payload_cleanup_cursor = null;
            },
            .discard_fenced_pending => |id| {
                const pending = state.pending orelse return error.SourcePendingWork;
                const scope = state.scope orelse return error.SourceBindingConflict;
                const ledger = state.artifact_control orelse return error.SourcePendingWork;
                if (!state.closing or state.pending_no_admission_receipt == null or
                    state.superseded_payload != null or ledger.current != null)
                    return error.SourcePendingWork;
                if (!std.meta.eql(pending.identity(scope), id)) return error.SourcePayloadConflict;
                next.pending = null;
                next.epoch_retirement_next_member = null;
                next.pending_no_admission_receipt = null;
                next.payload_cleanup_cursor = null;
            },
            .fence_unsealed_delivery_attempt => |id| {
                const pending = state.pending orelse return error.SourcePendingWork;
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (!pending.retain_payload or !std.meta.eql(pending.identity(scope), id))
                    return error.SourcePayloadConflict;
                if (state.pending_no_admission_receipt != null) return state;
                const ledger = state.artifact_control orelse return error.InvalidSourceControl;
                const record = ledger.current orelse return error.SourcePendingWork;
                if (record.phase != .reserved) return error.SourcePendingWork;
                const receipt = try std.fmt.allocPrint(a, "metadata-unsealed-v1:{x}:{d}", .{ &id, state.revision });
                next.artifact_control = try ledger.retire(id, digest(receipt));
                next.pending_no_admission_receipt = receipt;
            },
            .checkpoint_epoch_retirement => |progress| {
                const pending = state.pending orelse return error.SourcePendingWork;
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (!std.meta.eql(pending.identity(scope), progress.reservation_digest)) return error.SourcePayloadConflict;
                const previous = state.epoch_retirement_next_member orelse 0;
                // At most one follower and the coordinator can be consumed
                // in a single recovery turn.
                if (progress.next_member <= previous or progress.next_member - previous > 2) return error.SourceControlConflict;
                next.epoch_retirement_next_member = progress.next_member;
            },
            .fence_delivery_attempt => |fence| {
                const pending = state.pending orelse return error.SourcePendingWork;
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (!state.scope_fencing or scope.destination != .native or pending.artifact == null)
                    return error.UnsupportedOperation;
                if (!std.meta.eql(pending.identity(scope), fence.reservation_digest))
                    return error.SourcePayloadConflict;
                if (state.pending_no_admission_receipt) |existing| {
                    if (!std.mem.eql(u8, existing, fence.no_admission_receipt)) return error.SourcePayloadConflict;
                    return state;
                }
                var proof = try record_reader.parseFromSlice(NativeNoAdmissionProof, a, fence.no_admission_receipt, .{
                    .duplicate_field_behavior = .@"error",
                });
                defer proof.deinit();
                try proof.value.requireAttempt(state, fence.reservation_digest);
                const ledger = state.artifact_control orelse return error.InvalidSourceControl;
                if (ledger.current == null or ledger.current.?.phase != .sealed) return error.SourcePendingWork;
                next.artifact_control = try ledger.retire(fence.reservation_digest, digest(fence.no_admission_receipt));
                next.pending_no_admission_receipt = try a.dupe(u8, fence.no_admission_receipt);
                next.epoch_retirement_next_member = null;
            },
            .retire_artifact => |retirement| {
                const ledger = state.artifact_control orelse return error.SourcePendingWork;
                const record = ledger.current orelse return error.SourcePendingWork;
                switch (retirement.reason) {
                    .unsealed => {
                        const pending = state.pending orelse return error.SourcePendingWork;
                        if ((record.phase != .reserved and record.phase != .garbage) or record.stamp != null or !std.mem.eql(u8, &pending.identity(state.scope.?), &retirement.reservation_digest)) return error.SourcePendingWork;
                    },
                    .not_admitted => {
                        const pending = state.pending orelse return error.SourcePendingWork;
                        if (record.phase == .accepted or !std.mem.eql(u8, &pending.identity(state.scope.?), &retirement.reservation_digest)) return error.SourcePendingWork;
                    },
                    .committed => if (state.pending != null or !std.mem.eql(u8, &state.committed.reservation_digest, &retirement.reservation_digest) or (record.phase != .accepted and record.phase != .garbage)) return error.SourcePendingWork,
                }
                const retired = try ledger.retire(retirement.reservation_digest, retirement.proof);
                if (std.meta.eql(ledger, retired)) return state;
                next.artifact_control = retired;
            },
            .reclaim_artifact => |reclaimed| {
                const ledger = state.artifact_control orelse return error.SourcePendingWork;
                const released = try ledger.reclaim(reclaimed.reservation_digest, reclaimed.proof);
                if (std.meta.eql(ledger, released)) return state;
                next.artifact_control = released;
                if (state.superseded_payload == null) next.payload_cleanup_cursor = null;
            },
            .accept => |accepted| {
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (state.retired) return error.SourceBindingConflict;
                const pending = state.pending orelse {
                    if (std.mem.eql(u8, &state.accepted.receipt_digest, &digest(accepted.receipt)) and std.mem.eql(u8, &state.accepted.reservation_digest, &accepted.reservation_digest)) {
                        if (accepted.commit_reference) |ref| return (Mutation{ .commit = .{ .sequence = state.accepted.sequence, .receipt_digest = state.accepted.receipt_digest, .reference = ref } }).apply(a, state);
                        return state;
                    }
                    return error.SourceCheckpointConflict;
                };
                const id = pending.identity(scope);
                if (!std.mem.eql(u8, &id, &accepted.reservation_digest)) return error.SourcePayloadConflict;
                if (pending.artifact != null) next.artifact_control = try (state.artifact_control orelse return error.InvalidSourceControl).accept(accepted.reservation_digest);
                const outstanding = try a.alloc(Accepted, state.outstanding.len + 1);
                @memcpy(outstanding[0..state.outstanding.len], state.outstanding);
                outstanding[state.outstanding.len] = .{
                    .sequence = pending.sequence,
                    .source_commit_at_ms = pending.source_commit_at_ms,
                    .checkpoint = pending.checkpoint,
                    .reservation_digest = id,
                    .payload_digest = pending.payload_digest,
                    .receipt = accepted.receipt,
                };
                next.outstanding = outstanding;
                next.accepted = .{ .sequence = pending.sequence, .checkpoint = pending.checkpoint, .receipt_digest = digest(accepted.receipt), .reservation_digest = id, .reference = accepted.receipt };
                if (state.superseded_payload != null) return error.SourcePendingWork;
                next.pending = null;
                next.epoch_retirement_next_member = null;
                next.pending_no_admission_receipt = null;
                if (accepted.commit_reference) |ref| {
                    const revision = next.revision;
                    next = try (Mutation{ .commit = .{ .sequence = pending.sequence, .receipt_digest = next.accepted.receipt_digest, .reference = ref } }).apply(a, next);
                    next.revision = revision;
                }
            },
            .commit => |committed| {
                if (committed.sequence == state.committed.sequence) {
                    if (!std.mem.eql(u8, &state.committed.receipt_digest, &committed.receipt_digest) or !std.mem.eql(u8, state.committed.reference, committed.reference)) return error.SourcePayloadConflict;
                    return state;
                }
                if (committed.sequence < state.committed.sequence) return error.SourceReceiptExpired;
                const index = for (state.outstanding, 0..) |entry, i| {
                    if (entry.sequence == committed.sequence) break i;
                } else return error.SourceCheckpointConflict;
                const accepted = state.outstanding[index];
                if (!std.mem.eql(u8, &digest(accepted.receipt), &committed.receipt_digest)) return error.SourcePayloadConflict;
                next.committed = .{ .sequence = accepted.sequence, .checkpoint = accepted.checkpoint, .receipt_digest = committed.receipt_digest, .reservation_digest = accepted.reservation_digest, .reference = committed.reference };
                // An advancing checkpoint can cover several transactions and
                // idle polls. Report the last actual change in that prefix.
                const changed = lastChange(state.outstanding[0 .. index + 1]);
                if (changed) |change| {
                    next.last_stream_change = .{
                        .sequence = change.sequence,
                        .source_commit_at_ms = change.source_commit_at_ms.?,
                        .applied_at_ms = committed.applied_at_ms orelse return error.InvalidSourceControl,
                    };
                } else if (committed.applied_at_ms != null) return error.InvalidSourceControl;
                next.outstanding = state.outstanding[index + 1 ..];
                if (committed.sequence == state.accepted.sequence and state.completion_wait_since_ms != null) {
                    next.completion_wait_since_ms = null;
                    next.completion_stalled_at_ms = null;
                    next.completion_wait_independent = false;
                    if (!state.completion_wait_independent) {
                        if (state.stream_failure) |failure| {
                            if (!failure.terminal and std.mem.eql(u8, failure.code, completion_wait_error))
                                next.stream_failure = null;
                        }
                    }
                }
            },
            .reject_and_retire => |retirement| {
                if (state.scope_fencing and !state.closing) return error.SourcePendingWork;
                const scope = state.scope orelse return error.SourceBindingConflict;
                if (state.outstanding.len != 0) return error.SourcePendingWork;
                if (state.retired) {
                    if (!std.mem.eql(u8, &state.retired_reservation_digest, &retirement.reservation_digest) or
                        !std.mem.eql(u8, state.retirement_receipt, retirement.receipt)) return error.SourcePayloadConflict;
                    return state;
                }
                const pending = state.pending orelse return error.SourceCheckpointConflict;
                if (!std.mem.eql(u8, &pending.identity(scope), &retirement.reservation_digest)) return error.SourcePayloadConflict;
                if (pending.artifact != null) {
                    const ledger = state.artifact_control orelse return error.InvalidSourceControl;
                    const reclaimed = ledger.last_reclaimed orelse return error.SourcePendingWork;
                    if (ledger.current != null or !std.mem.eql(u8, &reclaimed.reservation, &retirement.reservation_digest) or !std.mem.eql(u8, &reclaimed.retirement, &digest(retirement.receipt))) return error.SourcePendingWork;
                }
                if (state.superseded_payload != null) return error.SourcePendingWork;
                next.pending = null;
                next.epoch_retirement_next_member = null;
                next.pending_no_admission_receipt = null;
                next.retired = true;
                next.retired_reservation_digest = retirement.reservation_digest;
                next.retirement_receipt = retirement.receipt;
            },
            .retire => |retirement| {
                if (state.scope_fencing and !state.closing) return error.SourcePendingWork;
                if (state.pending != null or state.outstanding.len != 0 or (if (state.artifact_control) |ledger| ledger.current != null else false)) return error.SourcePendingWork;
                if (state.scope == null) return error.SourceBindingConflict;
                if (state.retired) {
                    if (!std.mem.eql(u8, state.retirement_receipt, retirement.receipt) or nonzero(state.retired_reservation_digest)) return error.SourcePayloadConflict;
                    return state;
                }
                next.retired = true;
                next.retirement_receipt = retirement.receipt;
            },
        }
        try next.validate();
        return next;
    }
};
pub const Write = struct {
    table_id: u64,
    source_id: Digest,
    expected_revision: u64,
    expected_binding: Digest,
    /// CAS against current catalog, in addition to immutable source identity.
    expected_catalog_digest: Digest,
    mutation: Mutation,
    pub fn validate(self: Write) !void {
        if (self.table_id == 0 or !nonzero(self.source_id) or !nonzero(self.expected_catalog_digest) or !nonzero(self.expected_binding)) return error.InvalidSourceControl;
        try self.mutation.validate();
        switch (self.mutation) {
            .begin_legacy_handover => |handover| if (handover.scope.table_id != self.table_id or
                !std.meta.eql(handover.scope.source_id, self.source_id) or
                !std.meta.eql(handover.scope.identity(), self.expected_binding)) return error.SourceBindingConflict,
            .configure, .reseed => |scope| if (scope.table_id != self.table_id or !std.mem.eql(u8, &scope.source_id, &self.source_id)) return error.SourceBindingConflict,
            else => {},
        }
    }
};
pub fn encode(a: A, state: State) ![]u8 {
    try state.validate();
    const bytes = try std.json.Stringify.valueAlloc(a, state, .{});
    errdefer a.free(bytes);
    if (bytes.len > max_state_bytes) return error.InvalidSourceControl;
    return bytes;
}
pub fn parse(a: A, bytes: []const u8) !std.json.Parsed(State) {
    if (bytes.len == 0 or bytes.len > max_state_bytes) return error.SourceControlCorrupt;
    var parsed = record_reader.parseFromSlice(State, a, bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.SourceControlCorrupt,
    };
    errdefer parsed.deinit();
    parsed.value.validate() catch return error.SourceControlCorrupt;
    return parsed;
}
pub fn encodeWrite(a: A, write: Write) ![]u8 {
    try write.validate();
    const bytes = try std.json.Stringify.valueAlloc(a, write, .{});
    errdefer a.free(bytes);
    if (bytes.len > max_state_bytes) return error.InvalidSourceControl;
    return bytes;
}
pub fn parseWrite(a: A, bytes: []const u8) !std.json.Parsed(Write) {
    if (bytes.len == 0 or bytes.len > max_state_bytes) return error.InvalidSourceControl;
    var parsed = record_reader.parseFromSlice(Write, a, bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidSourceControl,
    };
    errdefer parsed.deinit();
    try parsed.value.validate();
    return parsed;
}

test "source control persists pending identity and separates acceptance from authoritative commitment" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .writable_iceberg, .destination_binding = @splat(7) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    var pending: Reservation = .{
        .sequence = 1,
        .batch_id = "one",
        .checkpoint = "same-opaque-value",
        .accepted_at_ns = 100,
        .payload_digest = @splat(4),
        .plan_digest = @splat(5),
        .transaction_id = @splat(6),
        .destination = .writable_iceberg,
        .delivery_manifest = "{\"catalog\":\"binding\"}",
    };
    state = try (Mutation{ .reserve = pending }).apply(ca, state);
    const saved = try encode(a, state);
    defer a.free(saved);
    var restored = try parse(a, saved);
    defer restored.deinit();
    try std.testing.expectEqual(@as(u64, 0), restored.value.accepted.sequence);
    var changed = pending;
    changed.payload_digest = @splat(9);
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .reserve = changed }).apply(ca, restored.value));
    state = try (Mutation{ .accept = .{ .reservation_digest = pending.identity(scope), .receipt = "wal-accepted-one" } }).apply(ca, restored.value);
    try std.testing.expectEqual(@as(u64, 1), state.accepted.sequence);
    try std.testing.expectEqual(@as(u64, 0), state.committed.sequence);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .retire = .{ .receipt = "retired" } }).apply(ca, state));
    pending.sequence = 2;
    pending.batch_id = "two";
    pending.expected_checkpoint = "same-opaque-value";
    pending.accepted_at_ns = 101;
    state = try (Mutation{ .reserve = pending }).apply(ca, state);
    state = try (Mutation{ .accept = .{ .reservation_digest = pending.identity(scope), .receipt = "wal-accepted-two" } }).apply(ca, state);
    try std.testing.expectEqual(@as(usize, 2), state.outstanding.len);
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .commit = .{ .sequence = 2, .receipt_digest = digest("wrong"), .reference = "snapshot-9" } }).apply(ca, state));
    state = try (Mutation{ .commit = .{ .sequence = 1, .receipt_digest = digest("wal-accepted-one"), .reference = "snapshot-8" } }).apply(ca, state);
    try std.testing.expectEqual(@as(u64, 2), state.accepted.sequence);
    try std.testing.expectEqual(@as(u64, 1), state.committed.sequence);
    state = try (Mutation{ .commit = .{ .sequence = 2, .receipt_digest = digest("wal-accepted-two"), .reference = "snapshot-9" } }).apply(ca, state);
    try std.testing.expectEqual(@as(usize, 0), state.outstanding.len);
    try std.testing.expectError(error.SourceReceiptExpired, (Mutation{ .reserve = pending }).apply(ca, state));
    state = try (Mutation{ .retire = .{ .receipt = "destination-fenced" } }).apply(ca, state);
    try std.testing.expectError(error.SourceBindingConflict, (Mutation{ .reserve = pending }).apply(ca, state));
    var replacement = scope;
    replacement.generation = 2;
    replacement.provider = @splat(8);
    state = try (Mutation{ .reseed = replacement }).apply(ca, state);
    try std.testing.expectEqual(@as(u64, 0), state.accepted.sequence);
    try std.testing.expectEqual(@as(u64, 2), state.scope.?.generation);
}

test "source control checkpoints report only completed stream changes across recovery and idle polls" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const scope: Scope = .{ .table_id = 8, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(7) };
    var state = try (Mutation{ .configure = scope }).apply(a, .{});
    var change: Reservation = .{
        .sequence = 1,
        .batch_id = "one",
        .checkpoint = "one",
        .source_commit_at_ms = 250,
        .accepted_at_ns = 300 * std.time.ns_per_ms,
        .payload_digest = @splat(4),
        .plan_digest = @splat(5),
        .transaction_id = @splat(6),
        .destination = .native,
        .delivery_manifest = "delivery",
    };
    var write: Write = .{ .table_id = scope.table_id, .source_id = scope.source_id, .expected_revision = state.revision, .expected_binding = scope.identity(), .expected_catalog_digest = @splat(9), .mutation = .{ .reserve = change } };
    try std.testing.expectEqual(stream_progress_protocol_version, requiredProtocolEncoded(try encodeWrite(a, write)));
    state = try write.mutation.apply(a, state);
    var retimed = change;
    retimed.source_commit_at_ms = 251;
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .reserve = retimed }).apply(a, state));
    state = try (Mutation{ .accept = .{ .reservation_digest = change.identity(scope), .receipt = "receipt" } }).apply(a, state);
    var recovered = try parse(a, try encode(a, state));
    defer recovered.deinit();
    state = recovered.value;
    try std.testing.expect(state.last_stream_change == null);
    var commit: Commit = .{ .sequence = 1, .receipt_digest = state.accepted.receipt_digest, .reference = "verified" };
    try std.testing.expectError(error.InvalidSourceControl, (Mutation{ .commit = commit }).apply(a, state));
    commit.applied_at_ms = 380;
    write.expected_revision = state.revision;
    write.mutation = .{ .commit = commit };
    try std.testing.expectEqual(stream_progress_protocol_version, requiredProtocolEncoded(try encodeWrite(a, write)));
    state = try write.mutation.apply(a, state);
    const progress: StreamChange = .{ .sequence = 1, .source_commit_at_ms = 250, .applied_at_ms = 380 };
    try std.testing.expectEqual(progress, state.last_stream_change.?);
    commit.applied_at_ms = 999;
    state = try (Mutation{ .commit = commit }).apply(a, state);
    try std.testing.expectEqual(progress, state.last_stream_change.?);

    change.sequence = 2;
    change.batch_id = "heartbeat";
    change.expected_checkpoint = "one";
    change.checkpoint = "idle";
    change.source_commit_at_ms = null;
    state = try (Mutation{ .reserve = change }).apply(a, state);
    state = try (Mutation{ .accept = .{ .reservation_digest = change.identity(scope), .receipt = "idle-receipt", .commit_reference = "verified-idle" } }).apply(a, state);
    var cold = try parse(a, try encode(a, state));
    defer cold.deinit();
    try std.testing.expectEqualStrings("idle", cold.value.committed.checkpoint);
    try std.testing.expectEqual(progress, cold.value.last_stream_change.?);
    cold.value.last_stream_change.?.sequence = 3;
    try std.testing.expectError(error.InvalidSourceControl, cold.value.validate());
}

test "source control bounds accepted backlog without weakening original pending reservations" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{ .table_id = 1, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .writable_iceberg, .destination_binding = @splat(7) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    for (0..max_outstanding) |i| {
        const reservation: Reservation = .{
            .sequence = i + 1,
            .batch_id = try std.fmt.allocPrint(ca, "b-{d}", .{i}),
            .checkpoint = "opaque",
            .expected_checkpoint = if (i == 0) null else "opaque",
            .accepted_at_ns = i + 1,
            .payload_digest = @splat(4),
            .plan_digest = @splat(5),
            .transaction_id = @splat(6),
            .destination = .writable_iceberg,
            .delivery_manifest = "{}",
        };
        state = try (Mutation{ .reserve = reservation }).apply(ca, state);
        state = try (Mutation{ .accept = .{ .reservation_digest = reservation.identity(scope), .receipt = try std.fmt.allocPrint(ca, "receipt-{d}", .{i}) } }).apply(ca, state);
    }
    const extra: Reservation = .{
        .sequence = max_outstanding + 1,
        .batch_id = "blocked",
        .checkpoint = "next",
        .expected_checkpoint = "opaque",
        .accepted_at_ns = 999,
        .payload_digest = @splat(4),
        .plan_digest = @splat(5),
        .transaction_id = @splat(6),
        .destination = .writable_iceberg,
        .delivery_manifest = "{}",
    };
    try std.testing.expectError(error.SourceAdmissionBackpressure, (Mutation{ .reserve = extra }).apply(ca, state));
    state = try (Mutation{ .commit = .{ .sequence = max_outstanding, .receipt_digest = digest("receipt-255"), .reference = "snapshot" } }).apply(ca, state);
    state = try (Mutation{ .reserve = extra }).apply(ca, state);
    try std.testing.expect(state.pending != null);
}

pub fn cutoverAuthorityMatches(
    record: anytype,
    expected: @TypeOf(record),
) bool {
    return record.table_id == expected.table_id and
        record.source_ordinal == expected.source_ordinal and
        record.cutover_intent_id == expected.cutover_intent_id and
        record.cutover_authority_id == expected.cutover_authority_id and
        std.mem.eql(
            u8,
            &record.cutover_config_fingerprint,
            &expected.cutover_config_fingerprint,
        ) and
        std.mem.eql(
            u8,
            &record.cutover_provider_identity,
            &expected.cutover_provider_identity,
        ) and
        std.mem.eql(u8, record.source_kind, expected.source_kind) and
        std.mem.eql(u8, record.external_table, expected.external_table) and
        std.mem.eql(u8, record.slot_name, expected.slot_name) and
        std.mem.eql(u8, record.publication_name, expected.publication_name);
}

pub fn cutoverRetirementMatches(
    record: anytype,
    expected: @TypeOf(record),
) bool {
    return record.retired_cutover_authority_id ==
        expected.retired_cutover_authority_id and
        std.mem.eql(
            u8,
            record.retired_slot_name,
            expected.retired_slot_name,
        ) and
        std.mem.eql(
            u8,
            record.retired_publication_name,
            expected.retired_publication_name,
        );
}

/// Bind scoped admission to the exact managed slot incarnation as well as
/// the PostgreSQL instance. A new cutover on the same instance needs a handoff.
pub fn nativeSourceProviderBinding(status: anytype) ![32]u8 {
    if (status.cutover_intent_id == 0 or status.cutover_authority_id == 0 or
        status.slot_name.len == 0 or status.publication_name.len == 0 or
        std.mem.allEqual(u8, &status.cutover_provider_identity, 0))
        return error.ReplicationCutoverAuthorityLost;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:scoped-postgres-provider:v1");
    hash.update(&status.cutover_provider_identity);
    hash.update(&status.cutover_config_fingerprint);
    var epoch: [16]u8 = undefined;
    std.mem.writeInt(u64, epoch[0..8], status.cutover_intent_id, .big);
    std.mem.writeInt(u64, epoch[8..16], status.cutover_authority_id, .big);
    hash.update(&epoch);
    for ([_][]const u8{ status.slot_name, status.publication_name }) |identifier| {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, identifier.len, .big);
        hash.update(&length);
        hash.update(identifier);
    }
    return hash.finalResult();
}

pub fn nativeBootstrapSourceId(table_id: u64, ordinal: u32, definition: Digest) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-postgres-source:v1");
    var input: [12]u8 = undefined;
    std.mem.writeInt(u64, input[0..8], table_id, .big);
    std.mem.writeInt(u32, input[8..12], ordinal, .big);
    hash.update(&input);
    hash.update(&definition);
    return hash.finalResult();
}

/// Scheduler hint for one immutable catalog view. Raft rechecks membership in
/// its writer transaction before closing legacy intake.
pub const ProducerCounts = std.StringHashMapUnmanaged(usize);

pub const routeStorageTable = @import("antfly_local_sources").api_stored_destination_authorization.routeStorageTable;

pub fn nativeProducerCounts(a: A, scratch: A, tables: anytype, context: anytype) !ProducerCounts {
    var counts: ProducerCounts = .empty;
    for (tables) |table| {
        try context.ensureActive();
        if (table.replication_sources_json.len == 0) continue;
        var sources = try std.json.parseFromSlice(std.json.Value, scratch, table.replication_sources_json, .{ .duplicate_field_behavior = .@"error" });
        defer sources.deinit();
        if (sources.value != .array) return error.InvalidSourceControl;
        for (sources.value.array.items) |source| {
            if (source != .object) return error.InvalidSourceControl;
            const routes = source.object.get("routes") orelse std.json.Value.null;
            if (routes == .null or (routes == .array and routes.array.items.len == 0)) {
                try countNativeProducer(a, &counts, table.name);
                continue;
            }
            if (routes != .array) return error.InvalidSourceControl;
            for (routes.array.items) |route| {
                if (route != .object) return error.InvalidSourceControl;
                const target = routeStorageTable(route) catch return error.InvalidSourceControl;
                try countNativeProducer(a, &counts, target);
            }
        }
    }
    return counts;
}

fn countNativeProducer(a: A, counts: *ProducerCounts, destination: []const u8) !void {
    const entry = try counts.getOrPut(a, destination);
    if (entry.found_existing) {
        entry.value_ptr.* = 2;
    } else {
        entry.key_ptr.* = try a.dupe(u8, destination);
        entry.value_ptr.* = 1;
    }
}

pub fn sourceMayWriteNativeDestination(source: std.json.Value, default_table: []const u8, destination: []const u8) !bool {
    if (source != .object) return error.InvalidReplicationSourceConfig;
    const routes = source.object.get("routes") orelse return std.mem.eql(u8, default_table, destination);
    if (routes == .null) return std.mem.eql(u8, default_table, destination);
    if (routes != .array) return error.InvalidReplicationSourceConfig;
    if (routes.array.items.len == 0) return std.mem.eql(u8, default_table, destination);
    var may_write = false;
    for (routes.array.items) |route| {
        if (route != .object) return error.InvalidReplicationSourceConfig;
        const target = try routeStorageTable(route);
        may_write = may_write or std.mem.eql(u8, target, destination);
    }
    return may_write;
}

pub fn nativeBootstrapCatalogDigest(table: anytype) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-postgres-bootstrap-catalog:v1");
    var table_id: [8]u8 = undefined;
    std.mem.writeInt(u64, &table_id, table.table_id, .big);
    hash.update(&table_id);
    hashField(&hash, table.name);
    hashField(&hash, table.schema_json);
    hashField(&hash, table.replication_sources_json);
    hashField(&hash, @tagName(table.storage.engine));
    return hash.finalResult();
}

/// Commit and capture adapters correlate the same immutable provider page.
pub fn nativeSnapshotPageDigest(cutover: anytype, start_offset: u64, end_offset: u64, final: bool, cursor: []const u8, encoded_rows: []const u8) !Digest {
    if (end_offset <= start_offset or cursor.len == 0 or encoded_rows.len == 0)
        return error.InvalidSourceControl;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-postgres-snapshot-payload:v1");
    hash.update(&try nativeSnapshotPageId(cutover, start_offset));
    var end: [8]u8 = undefined;
    std.mem.writeInt(u64, &end, end_offset, .big);
    hash.update(&end);
    hash.update(&.{@intFromBool(final)});
    hashField(&hash, cutover.prepared_checkpoint);
    hashField(&hash, cursor);
    hashField(&hash, encoded_rows);
    return hash.finalResult();
}

pub fn nativeSnapshotPageId(cutover: anytype, row_offset: u64) ![16]u8 {
    const provider = try nativeSourceProviderBinding(cutover);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-postgres-snapshot-page:v1");
    hash.update(&provider);
    var value: [8]u8 = undefined;
    for ([_]u64{ cutover.table_id, cutover.source_ordinal, row_offset }) |number| {
        std.mem.writeInt(u64, &value, number, .big);
        hash.update(&value);
    }
    var id = hash.finalResult()[0..16].*;
    if (std.mem.allEqual(u8, &id, 0)) id[15] = 1;
    return id;
}

pub fn nativeSnapshotTransactionId(cutover: anytype, row_offset: u64) ![16]u8 {
    const page_id = try nativeSnapshotPageId(cutover, row_offset);
    if (cutover.snapshot_page_attempt == 0) return page_id;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-postgres-snapshot-attempt:v1");
    hash.update(&page_id);
    var attempt: [4]u8 = undefined;
    std.mem.writeInt(u32, &attempt, cutover.snapshot_page_attempt, .big);
    hash.update(&attempt);
    var id = hash.finalResult()[0..16].*;
    if (std.mem.allEqual(u8, &id, 0)) id[15] = 1;
    return id;
}

fn hashField(hash: *std.crypto.hash.sha2.Sha256, bytes: []const u8) void {
    var length: [8]u8 = undefined;
    std.mem.writeInt(u64, &length, bytes.len, .little);
    hash.update(&length);
    hash.update(bytes);
}
fn hashJson(a: A, hash: *std.crypto.hash.sha2.Sha256, value: std.json.Value) anyerror!void {
    hashField(hash, @tagName(value));
    switch (value) {
        .object => |object| {
            const names = try a.dupe([]const u8, object.keys());
            defer a.free(names);
            stable_sort.sort([]const u8, names, {}, struct {
                fn less(_: void, left: []const u8, right: []const u8) bool {
                    return std.mem.lessThan(u8, left, right);
                }
            }.less);
            for (names) |name| {
                hashField(hash, name);
                try hashJson(a, hash, object.get(name).?);
            }
        },
        .array => |array| for (array.items) |item| try hashJson(a, hash, item),
        else => {
            const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
            defer a.free(bytes);
            hashField(hash, bytes);
        },
    }
    hashField(hash, "end");
}
/// Formatting and object-field order do not change a logical source definition.
/// Ordered route/transform arrays and numeric spellings remain significant.
pub fn definitionDigest(a: A, sources_json: []const u8, ordinal: u32) !Digest {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, sources_json, .{ .parse_numbers = false });
    defer parsed.deinit();
    if (parsed.value != .array or ordinal >= parsed.value.array.items.len) return error.InvalidSourceControl;
    return definitionValueDigest(a, parsed.value.array.items[ordinal]);
}
pub fn definitionValueDigest(a: A, value: std.json.Value) !Digest {
    if (value != .object) return error.InvalidSourceControl;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:source-definition:v1");
    try hashJson(a, &hash, value);
    return hash.finalResult();
}
pub fn hasWork(state: State) bool {
    return (state.closing and !state.retired) or (state.scope_fencing and if (state.checkpoint_authority) |authority| authority.retirement == null else true) or state.pending != null or state.outstanding.len != 0 or (if (state.artifact_control) |ledger| ledger.current != null else false) or (state.retired and if (state.checkpoint_authority) |authority| authority.retirement == null else false);
}
pub fn validateEncodedWrite(bytes: []const u8) !void {
    var parsed = try parseWrite(std.heap.page_allocator, bytes);
    defer parsed.deinit();
}
pub fn prefixForGroup(buffer: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "\x00\x00__metadata__:source_control:{d}:", .{group_id});
}
pub fn keyForGroup(buffer: []u8, group_id: u64, table_id: u64, source_id: Digest) ![]const u8 {
    return std.fmt.bufPrint(buffer, "\x00\x00__metadata__:source_control:{d}:state:{d}:{s}", .{ group_id, table_id, std.fmt.bytesToHex(source_id, .lower) });
}
pub fn workKey(buffer: []u8, group_id: u64, table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "\x00\x00__metadata__:source_control:{d}:work:{d}", .{ group_id, table_id });
}

pub fn readOnService(svc: anytype, a: A, table_id: u64, source_id: Digest, request: anytype) ![]u8 {
    try svc.ensureLinearizableReadWithContext(request);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.getSourceControl(a, svc.metadata_group_id, table_id, source_id);
}
pub fn mutateOnService(svc: anytype, a: A, write: Write, request: anytype) !void {
    _ = try mutateOnServiceConfirmed(svc, a, write, request, false);
}

pub fn mutateOnServiceConfirmed(svc: anytype, a: A, write: Write, request: anytype, comptime return_state: bool) !?std.json.Parsed(State) {
    return mutateObservedOnService(svc, a, write, request, return_state, {});
}

pub fn mutateOnServiceGuarded(svc: anytype, a: A, write: Write, request: anytype, guard: anytype) !void {
    _ = try mutateObservedOnService(svc, a, write, request, false, guard);
}

fn mutateObservedOnService(svc: anytype, a: A, write: Write, request: anytype, comptime return_state: bool, guard: anytype) !?std.json.Parsed(State) {
    try write.validate();
    try request.ensureActive();
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(request, requiredProtocol(write.mutation));
    try svc.ensureLinearizableReadWithContext(request);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (comptime @TypeOf(guard) != void) try guard.check(a, store, svc.metadata_group_id);
    const bytes = try store.getSourceControl(a, svc.metadata_group_id, write.table_id, write.source_id);
    defer a.free(bytes);
    var before = try parse(a, bytes);
    defer before.deinit();
    if (before.value.revision != write.expected_revision) return error.SourceControlConflict;
    if (before.value.scope) |scope| {
        if (!std.mem.eql(u8, &scope.identity(), &write.expected_binding)) return error.SourceBindingConflict;
    } else {
        const scope = switch (write.mutation) {
            .configure => |configured| configured,
            .begin_legacy_handover => |handover| handover.scope,
            else => return error.SourceBindingConflict,
        };
        if (!std.meta.eql(scope.identity(), write.expected_binding)) return error.SourceBindingConflict;
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const next = try write.mutation.apply(arena.allocator(), before.value);
    const expected = try encode(arena.allocator(), next);
    const command = try encodeWrite(arena.allocator(), write);
    try request.ensureActive();
    const Service = @TypeOf(svc.*);
    if (comptime @hasDecl(Service, "commitSourceControlWithContext")) {
        try svc.commitSourceControlWithContext(command, request);
    } else {
        const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .apply_source_control = command });
        svc.waitForTransitionAppliedWithContext(receipt, request) catch return error.MetadataMutationOutcomeUnknown;
    }
    const observed = try store.getSourceControl(a, svc.metadata_group_id, write.table_id, write.source_id);
    defer a.free(observed);
    if (!std.mem.eql(u8, expected, observed)) return error.MetadataMutationOutcomeUnknown;
    return if (return_state) try parse(a, observed) else null;
}

test "source control proposal acknowledgments never grant unobserved progress or bypass decoder fencing" {
    const a = std.testing.allocator;
    const Context = struct {
        pub fn ensureActive(_: @This()) !void {}
    };
    const Service = struct {
        a: A,
        value: []u8,
        metadata_group_id: u64 = 1,
        blocked: bool = true,
        lose_ack: bool = false,
        reject_proposal: bool = false,
        proposals: usize = 0,
        pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: Context, required: u16) !u8 {
            try std.testing.expectEqual(protocol_version, required);
            if (self.blocked) return error.TableTopologyProtocolUpgradeRequired;
            return 0;
        }
        pub fn ensureLinearizableReadWithContext(_: *@This(), _: Context) !void {}
        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        pub fn getSourceControl(self: *@This(), allocator: A, _: u64, _: u64, _: Digest) ![]u8 {
            return allocator.dupe(u8, self.value);
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: anytype) !u64 {
            self.proposals += 1;
            if (!self.reject_proposal) {
                var write = try parseWrite(self.a, command.apply_source_control);
                defer write.deinit();
                var current = try parse(self.a, self.value);
                defer current.deinit();
                var arena = std.heap.ArenaAllocator.init(self.a);
                defer arena.deinit();
                const output = try encode(self.a, try write.value.mutation.apply(arena.allocator(), current.value));
                self.a.free(self.value);
                self.value = output;
            }
            return self.proposals;
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: Context) !void {
            if (self.lose_ack) return error.TestLostAcknowledgment;
        }
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scope: Scope = .{
        .table_id = 7,
        .source_id = @splat(1),
        .source_ordinal = 0,
        .generation = 1,
        .definition = @splat(2),
        .provider = @splat(3),
        .destination = .native,
        .destination_binding = @splat(7),
    };
    var service: Service = .{ .a = a, .value = try encode(a, try (Mutation{ .configure = scope }).apply(arena.allocator(), .{})) };
    defer a.free(service.value);
    const reservation: Reservation = .{
        .sequence = 1,
        .batch_id = "same-original",
        .checkpoint = "cp",
        .accepted_at_ns = 123,
        .payload_digest = @splat(4),
        .plan_digest = @splat(5),
        .transaction_id = @splat(6),
        .destination = .native,
        .delivery_manifest = "{}",
    };
    var write: Write = .{
        .table_id = 7,
        .source_id = scope.source_id,
        .expected_revision = 1,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = @splat(9),
        .mutation = .{ .reserve = reservation },
    };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, mutateOnService(&service, a, write, Context{}));
    try std.testing.expectEqual(@as(usize, 0), service.proposals);
    service.blocked = false;
    service.lose_ack = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, mutateOnService(&service, a, write, Context{}));
    const recovered_bytes = try readOnService(&service, a, 7, scope.source_id, Context{});
    defer a.free(recovered_bytes);
    var recovered = try parse(a, recovered_bytes);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u64, 123), recovered.value.pending.?.accepted_at_ns);
    try std.testing.expectEqual(reservation.identity(scope), recovered.value.pending.?.identity(scope));
    service.lose_ack = false;
    write.expected_revision = recovered.value.revision;
    try mutateOnService(&service, a, write, Context{});
    service.reject_proposal = true;
    write.mutation = .{ .accept = .{ .reservation_digest = reservation.identity(scope), .receipt = "native-accepted", .commit_reference = "native-commit" } };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, mutateOnService(&service, a, write, Context{}));
    service.reject_proposal = false;
    try mutateOnService(&service, a, write, Context{});
    var committed = try parse(a, service.value);
    defer committed.deinit();
    try std.testing.expectEqual(@as(u64, 1), committed.value.accepted.sequence);
    try std.testing.expectEqual(@as(u64, 1), committed.value.committed.sequence);
}

test "source control canonical definitions and stored corruption cannot forge progress" {
    const a = std.testing.allocator;
    const first = try definitionDigest(a, "[{\"type\":\"postgres\",\"key_template\":\"id\"}]", 0);
    const reordered = try definitionDigest(a, "[ {\"key_template\":\"id\",\"type\":\"postgres\"} ]", 0);
    try std.testing.expectEqual(first, reordered);
    const changed = try definitionDigest(a, "[{\"key_template\":\"other\",\"type\":\"postgres\"}]", 0);
    try std.testing.expect(!std.mem.eql(u8, &first, &changed));
    try std.testing.expectError(error.SourceControlCorrupt, parse(a, "{\"revision\":4}"));
    try std.testing.expectError(error.SourceControlCorrupt, parse(a, "{"));
    try std.testing.expectError(error.InvalidSourceControl, parseWrite(a, "{"));
}

test "source control reserves worst case receipt bytes before admitting destination work" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{
        .table_id = 1,
        .source_id = @splat(1),
        .source_ordinal = 0,
        .generation = 1,
        .definition = @splat(2),
        .provider = @splat(3),
        .destination = .writable_iceberg,
        .destination_binding = @splat(7),
    };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const receipt: [8192]u8 = @splat(1);
    var accepted: usize = 0;
    while (true) {
        const reservation: Reservation = .{
            .sequence = accepted + 1,
            .batch_id = try std.fmt.allocPrint(ca, "b-{d}", .{accepted}),
            .checkpoint = "cp",
            .expected_checkpoint = if (accepted == 0) null else "cp",
            .accepted_at_ns = accepted + 1,
            .payload_digest = @splat(4),
            .plan_digest = @splat(5),
            .transaction_id = @splat(6),
            .destination = .writable_iceberg,
            .delivery_manifest = "{}",
        };
        const reserved = (Mutation{ .reserve = reservation }).apply(ca, state) catch |err| {
            try std.testing.expectEqual(error.SourceAdmissionBackpressure, err);
            break;
        };
        state = try (Mutation{ .accept = .{ .reservation_digest = reservation.identity(scope), .receipt = &receipt } }).apply(ca, reserved);
        const encoded = try encode(a, state);
        a.free(encoded);
        accepted += 1;
    }
    try std.testing.expect(accepted > 0 and accepted < max_outstanding);
    try std.testing.expect(state.pending == null);
    state = try (Mutation{ .commit = .{ .sequence = accepted, .receipt_digest = digest(&receipt), .reference = "catalog-committed" } }).apply(ca, state);
    try std.testing.expect(!hasWork(state));
}

test "source control retires rejected pending attempts only with their original identity" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{
        .table_id = 1,
        .source_id = @splat(1),
        .source_ordinal = 0,
        .generation = 1,
        .definition = @splat(2),
        .provider = @splat(3),
        .destination = .native,
        .destination_binding = @splat(7),
    };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const reservation: Reservation = .{
        .sequence = 1,
        .batch_id = "rejected",
        .checkpoint = "cp",
        .accepted_at_ns = 100,
        .payload_digest = @splat(4),
        .plan_digest = @splat(5),
        .transaction_id = @splat(6),
        .destination = .native,
        .delivery_manifest = "{\"original_route\":1}",
    };
    state = try (Mutation{ .reserve = reservation }).apply(ca, state);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .retire = .{ .receipt = "not-enough" } }).apply(ca, state));
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .reject_and_retire = .{ .reservation_digest = @splat(9), .receipt = "fenced" } }).apply(ca, state));
    state = try (Mutation{ .reject_and_retire = .{ .reservation_digest = reservation.identity(scope), .receipt = "fenced-and-retired" } }).apply(ca, state);
    try std.testing.expect(!hasWork(state) and state.retired);
    try std.testing.expectEqual(reservation.identity(scope), state.retired_reservation_digest);
    try std.testing.expectEqual(@as(u64, 0), state.accepted.sequence);
    try std.testing.expectError(error.SourceBindingConflict, (Mutation{ .accept = .{ .reservation_digest = reservation.identity(scope), .receipt = "late-acceptance" } }).apply(ca, state));
}

test "source control replans only proven unadmitted delivery while retaining logical source identity" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{
        .table_id = 1,
        .source_id = @splat(1),
        .source_ordinal = 0,
        .generation = 1,
        .definition = @splat(2),
        .provider = @splat(3),
        .destination = .native,
        .destination_binding = @splat(7),
    };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const reservation: Reservation = .{
        .sequence = 1,
        .batch_id = "same-source-commit",
        .checkpoint = "opaque",
        .accepted_at_ns = 123,
        .payload_digest = @splat(4),
        .plan_digest = @splat(5),
        .transaction_id = @splat(6),
        .destination = .native,
        .delivery_manifest = "{\"epoch\":1}",
    };
    state = try (Mutation{ .reserve = reservation }).apply(ca, state);
    const changed: Mutation = .{ .replan = .{
        .reservation_digest = reservation.identity(scope),
        .plan_digest = @splat(8),
        .transaction_id = @splat(9),
        .delivery_manifest = "{\"epoch\":2}",
        .not_admitted_receipt = "old-epoch-fenced-and-no-admission",
    } };
    state = try changed.apply(ca, state);
    try std.testing.expectEqual(@as(u64, 0), state.accepted.sequence);
    try std.testing.expectEqual(reservation.payload_digest, state.pending.?.payload_digest);
    try std.testing.expectEqual(reservation.accepted_at_ns, state.pending.?.accepted_at_ns);
    try std.testing.expectEqualStrings(reservation.batch_id, state.pending.?.batch_id);
    try std.testing.expectEqualStrings(reservation.checkpoint, state.pending.?.checkpoint);
    try std.testing.expectEqual(state.revision, (try changed.apply(ca, state)).revision);
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .accept = .{ .reservation_digest = reservation.identity(scope), .receipt = "late-old-attempt" } }).apply(ca, state));
    const current = state.pending.?.identity(scope);
    state = try (Mutation{ .accept = .{ .reservation_digest = current, .receipt = "new-route-accepted", .commit_reference = "new-route-committed" } }).apply(ca, state);
    try std.testing.expectEqual(@as(u64, 1), state.committed.sequence);
}

fn writeArtifactFields(value: anytype, stream: anytype) @TypeOf(stream.*).Error!void {
    try stream.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
        // Keep the original explicitly present fields byte-for-byte. All
        // later optional evidence and flags are omitted when absent.
        const include = switch (@typeInfo(@TypeOf(@field(value, name)))) {
            .bool => (comptime std.mem.eql(u8, name, "retired")) or @field(value, name),
            .optional => (comptime std.mem.eql(u8, name, "scope") or
                std.mem.eql(u8, name, "pending") or
                std.mem.eql(u8, name, "expected_checkpoint")) or @field(value, name) != null,
            else => true,
        };
        if (include) {
            try stream.objectField(name);
            try stream.write(@field(value, name));
        }
    }
    try stream.endObject();
}
pub fn requiredProtocol(mutation: Mutation) u16 {
    return switch (mutation) {
        .begin_legacy_handover => legacy_handover_protocol_version,
        .observe_stream_failure => scoped_stream_lifecycle_protocol_version,
        .observe_completion_wait => scoped_completion_health_protocol_version,
        .observe_completion_stall => independent_completion_stall_protocol_version,
        .observe_qualified_completion_stall, .observe_qualified_stream_failure => qualified_completion_stall_protocol_version,
        .close, .enable_scope_fencing => closing_protocol_version,
        .certify_native_bootstrap => native_bootstrap_protocol_version,
        .certify_native_snapshot_pages => scoped_snapshot_protocol_version,
        .bind_checkpoint, .fence_checkpoint => checkpoint_authority.protocol_version,
        .begin_checkpoint_transfer, .prepare_checkpoint_successor, .adopt_checkpoint_successor => checkpoint_authority.successor_protocol_version,
        .commit => |commit| if (commit.applied_at_ms != null) stream_progress_protocol_version else protocol_version,
        .reserve => |reservation| if (reservation.source_commit_at_ms != null) stream_progress_protocol_version else if (reservation.retain_payload) retained_payload_protocol_version else if (reservation.retain_manifest) manifest_protocol_version else if (reservation.artifact != null) artifact_control.protocol_version else protocol_version,
        .replan => |plan| if (plan.retain_payload) retained_payload_protocol_version else if (plan.retain_manifest) manifest_protocol_version else if (plan.artifact != null) artifact_control.protocol_version else protocol_version,
        .fence_unsealed_delivery_attempt, .fence_delivery_attempt, .reclaim_superseded_payload, .checkpoint_payload_cleanup, .discard_fenced_pending => retained_payload_protocol_version,
        .checkpoint_epoch_retirement => epoch_attempt_progress_protocol_version,
        .pin_payload_prewrite, .discard_payload_prewrite, .clear_payload_prewrite, .checkpoint_payload_prewrite => payload_prewrite_protocol_version,
        .seal_artifact, .retire_artifact, .reclaim_artifact => artifact_control.protocol_version,
        else => protocol_version,
    };
}
pub fn requiredProtocolEncoded(bytes: []const u8) u16 {
    var write = parseWrite(std.heap.page_allocator, bytes) catch return manifest_protocol_version;
    defer write.deinit();
    switch (write.value.mutation) {
        .reserve, .replan, .commit => {
            // Presence is a decoder requirement even for an explicit false.
            // Parse field names so escaped keys cannot bypass negotiation.
            var json = std.json.parseFromSlice(std.json.Value, std.heap.page_allocator, bytes, .{ .duplicate_field_behavior = .@"error" }) catch return manifest_protocol_version;
            defer json.deinit();
            const mutation = json.value.object.get("mutation").?.object;
            const payload = mutation.get(@tagName(write.value.mutation)).?;
            if (payload.object.contains("source_commit_at_ms") or payload.object.contains("applied_at_ms")) return stream_progress_protocol_version;
            if (payload.object.contains("retain_payload")) return retained_payload_protocol_version;
            if (payload.object.contains("retain_manifest")) return manifest_protocol_version;
        },
        else => {},
    }
    return requiredProtocol(write.value.mutation);
}

fn artifactTestSpec(scope: Scope, token: u64) artifact_control.Spec {
    var attempt: [16]u8 = @splat(1);
    std.mem.writeInt(u64, attempt[0..8], token, .big);
    return .{ .namespace = @splat(9), .binding = scope.identity(), .domain = artifact_control.domainFor(scope.identity()), .attempt = attempt, .bytes = 1024, .checksum = @splat(10), .plan_digest = @splat(11) };
}

test "source control artifact quota remains charged through acceptance and returns only after reclamation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const legacy = try encode(ca, state);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "artifact_control") == null);
    var reservation: Reservation = .{ .sequence = 1, .batch_id = "batch", .checkpoint = "cp1", .accepted_at_ns = 1, .payload_digest = @splat(5), .plan_digest = @splat(6), .transaction_id = @splat(7), .destination = .native, .delivery_manifest = "frozen-reference" };
    const legacy_id = reservation.identity(scope);
    const old_write: Write = .{ .table_id = 7, .source_id = scope.source_id, .expected_revision = state.revision, .expected_binding = scope.identity(), .expected_catalog_digest = @splat(8), .mutation = .{ .reserve = reservation } };
    const old_bytes = try encodeWrite(ca, old_write);
    try std.testing.expect(std.mem.indexOf(u8, old_bytes, "artifact") == null);
    try std.testing.expectEqual(protocol_version, requiredProtocolEncoded(old_bytes));
    reservation.artifact = artifactTestSpec(scope, 1);
    try std.testing.expect(!std.mem.eql(u8, &legacy_id, &reservation.identity(scope)));
    var modern_write = old_write;
    modern_write.mutation = .{ .reserve = reservation };
    const modern_bytes = try encodeWrite(ca, modern_write);
    try std.testing.expectEqual(artifact_control.protocol_version, requiredProtocolEncoded(modern_bytes));
    const escaped = try std.mem.replaceOwned(u8, ca, modern_bytes, "\"artifact\"", "\"arti\\u0066act\"");
    try std.testing.expectEqual(artifact_control.protocol_version, requiredProtocolEncoded(escaped));
    const duplicate = try std.mem.replaceOwned(u8, ca, modern_bytes, "\"artifact\":", "\"artifact\":null,\"artifact\":");
    try std.testing.expectError(error.InvalidSourceControl, parseWrite(ca, duplicate));
    state = try modern_write.mutation.apply(ca, state);
    const id = reservation.identity(scope);
    try std.testing.expectEqual(@as(u64, 1024), state.artifact_control.?.chargedBytes());
    try std.testing.expect(hasWork(state));
    const accept: Mutation = .{ .accept = .{ .reservation_digest = id, .receipt = "native-accepted", .commit_reference = "native-commit" } };
    try std.testing.expectError(error.SourcePendingWork, accept.apply(ca, state));
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .reclaim_artifact = .{ .reservation_digest = id, .proof = @splat(12) } }).apply(ca, state));
    const seal: Mutation = .{ .seal_artifact = .{ .reservation_digest = id, .stamp = @splat(13) } };
    state = try seal.apply(ca, state);
    try std.testing.expectEqual(state.revision, (try seal.apply(ca, state)).revision);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .retire_artifact = .{ .reservation_digest = id, .proof = @splat(14), .reason = .unsealed } }).apply(ca, state));
    const saved = try encode(ca, state);
    var reopened = try parse(a, saved);
    defer reopened.deinit();
    try std.testing.expectEqual(.sealed, reopened.value.artifact_control.?.current.?.phase);
    try std.testing.expectEqual(@as(u64, 1024), reopened.value.artifact_control.?.chargedBytes());
    state = try accept.apply(ca, state);
    try std.testing.expectEqual(@as(u64, 1), state.committed.sequence);
    try std.testing.expectEqual(@as(usize, 0), state.outstanding.len);
    try std.testing.expect(hasWork(state));
    try std.testing.expectEqual(@as(u64, 1024), state.artifact_control.?.chargedBytes());
    var next_reservation = reservation;
    next_reservation.sequence = 2;
    next_reservation.batch_id = "batch2";
    next_reservation.expected_checkpoint = "cp1";
    next_reservation.checkpoint = "cp2";
    next_reservation.artifact = artifactTestSpec(scope, 2);
    try std.testing.expectError(error.SourceAdmissionBackpressure, (Mutation{ .reserve = next_reservation }).apply(ca, state));
    const retire: Mutation = .{ .retire_artifact = .{ .reservation_digest = id, .proof = @splat(14), .reason = .committed } };
    state = try retire.apply(ca, state);
    try std.testing.expectEqual(@as(u64, 1024), state.artifact_control.?.chargedBytes());
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .retire = .{ .receipt = "source-closed" } }).apply(ca, state));
    const reclaim: Mutation = .{ .reclaim_artifact = .{ .reservation_digest = id, .proof = @splat(15) } };
    state = try reclaim.apply(ca, state);
    try std.testing.expectEqual(@as(u64, 0), state.artifact_control.?.chargedBytes());
    try std.testing.expect(!hasWork(state));
    try std.testing.expectEqual(state.revision, (try reclaim.apply(ca, state)).revision);
    next_reservation.artifact = null;
    try std.testing.expectError(error.UnsupportedOperation, (Mutation{ .reserve = next_reservation }).apply(ca, state));
    next_reservation.artifact = artifactTestSpec(scope, 1);
    try std.testing.expectError(error.SourceReceiptExpired, (Mutation{ .reserve = next_reservation }).apply(ca, state));
    next_reservation.artifact = artifactTestSpec(scope, 2);
    state = try (Mutation{ .reserve = next_reservation }).apply(ca, state);
    // A late proof for the previous allocation cannot release current quota.
    state = try reclaim.apply(ca, state);
    try std.testing.expectEqual(@as(u64, 1024), state.artifact_control.?.chargedBytes());
    var corrupt = state;
    corrupt.artifact_control.?.current.?.spec.checksum[0] ^= 1;
    try std.testing.expectError(error.InvalidSourceControl, corrupt.validate());
}

test "source control artifact replanning requires fenced cleanup and never reuses upload authority" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    var scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const reservation: Reservation = .{ .sequence = 1, .batch_id = "batch", .checkpoint = "cp1", .accepted_at_ns = 1, .payload_digest = @splat(5), .plan_digest = @splat(6), .transaction_id = @splat(7), .destination = .native, .delivery_manifest = "original", .artifact = artifactTestSpec(scope, 1) };
    state = try (Mutation{ .reserve = reservation }).apply(ca, state);
    const id = reservation.identity(scope);
    const logical_input = try reservation.inputFingerprint(scope);
    const replacement: Mutation = .{ .replan = .{ .reservation_digest = id, .plan_digest = @splat(8), .transaction_id = @splat(9), .delivery_manifest = "replacement", .not_admitted_receipt = "fenced-original", .artifact = artifactTestSpec(scope, 2) } };
    try std.testing.expectError(error.SourcePendingWork, replacement.apply(ca, state));
    state = try (Mutation{ .retire_artifact = .{ .reservation_digest = id, .proof = digest("fenced-original"), .reason = .unsealed } }).apply(ca, state);
    try std.testing.expectError(error.SourcePendingWork, replacement.apply(ca, state));
    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = id, .proof = @splat(10) } }).apply(ca, state);
    var wrong = replacement;
    wrong.replan.not_admitted_receipt = "different-proof";
    try std.testing.expectError(error.SourcePendingWork, wrong.apply(ca, state));
    state = try replacement.apply(ca, state);
    try std.testing.expectEqual(logical_input, try state.pending.?.inputFingerprint(scope));
    try std.testing.expectEqual(@as(u64, 1), state.pending.?.sequence);
    try std.testing.expectEqual(@as(u64, 2), state.artifact_control.?.current.?.spec.token());
    try std.testing.expectEqual(@as(u64, 0), state.accepted.sequence);
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .seal_artifact = .{ .reservation_digest = id, .stamp = @splat(13) } }).apply(ca, state));
    const replacement_id = state.pending.?.identity(scope);
    state = try (Mutation{ .retire_artifact = .{ .reservation_digest = replacement_id, .proof = digest("fenced-replacement"), .reason = .unsealed } }).apply(ca, state);
    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = replacement_id, .proof = @splat(11) } }).apply(ca, state);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .reject_and_retire = .{ .reservation_digest = replacement_id, .receipt = "different-proof" } }).apply(ca, state));
    state = try (Mutation{ .reject_and_retire = .{ .reservation_digest = replacement_id, .receipt = "fenced-replacement" } }).apply(ca, state);
    try std.testing.expect(state.retired and !hasWork(state));
    const retired = state;
    scope.generation += 1;
    state = try (Mutation{ .reseed = scope }).apply(ca, state);
    var fresh = reservation;
    fresh.artifact = null;
    try std.testing.expectError(error.UnsupportedOperation, (Mutation{ .reserve = fresh }).apply(ca, state));
    fresh.artifact = artifactTestSpec(scope, 1);
    state = try (Mutation{ .reserve = fresh }).apply(ca, state);
    try std.testing.expectEqual(@as(u64, 1), state.artifact_control.?.next_token);
    try std.testing.expect(!std.mem.eql(u8, &reservation.artifact.?.domain, &state.pending.?.artifact.?.domain));
    var lake_scope = scope;
    lake_scope.destination = .writable_iceberg;
    lake_scope.destination_binding = @splat(19);
    const migrated = try (Mutation{ .reseed = lake_scope }).apply(ca, retired);
    try std.testing.expect(migrated.artifact_control == null);
    var lake_reservation = reservation;
    lake_reservation.destination = .writable_iceberg;
    lake_reservation.artifact = null;
    _ = try (Mutation{ .reserve = lake_reservation }).apply(ca, migrated);
}

test "source checkpoint authority is immutable and retirement debt blocks reseeding" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    var scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const authority: checkpoint_authority.Spec = .{ .binding = scope.identity(), .table_name = "checkpoint-owner", .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = @splat(1), .table_binding = @splat(5), .root_generation = 0, .group_id = 17, .topology_epoch = 1 } };
    const bind: Mutation = .{ .bind_checkpoint = authority };
    var refreshed = authority.owner;
    refreshed.topology_epoch += 1;
    refreshed.table_binding = @splat(6);
    try authority.requireOwner(refreshed);
    refreshed.root_generation += 1;
    try std.testing.expectError(error.SourceBindingConflict, authority.requireOwner(refreshed));
    const legacy = try encode(a, state);
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "checkpoint_authority") == null);
    state = try bind.apply(ca, state);
    try std.testing.expect(state.artifact_control != null);
    try std.testing.expect(!hasWork(state));
    try std.testing.expectEqual(state.revision, (try bind.apply(ca, state)).revision);
    var replaced = authority;
    replaced.owner.group_id += 1;
    try std.testing.expectError(error.SourceBindingConflict, (Mutation{ .bind_checkpoint = replaced }).apply(ca, state));
    scope.source_ordinal = 9;
    state = try (Mutation{ .configure = scope }).apply(ca, state);
    try std.testing.expect(state.checkpoint_authority.?.sameAuthority(authority));
    const bytes = try encode(a, state);
    defer a.free(bytes);
    var reopened = try parse(a, bytes);
    defer reopened.deinit();
    try std.testing.expect(reopened.value.checkpoint_authority.?.sameAuthority(authority));
    const write = try encodeWrite(a, .{ .table_id = 7, .source_id = scope.source_id, .expected_revision = state.revision, .expected_binding = scope.identity(), .expected_catalog_digest = @splat(8), .mutation = bind });
    defer a.free(write);
    try std.testing.expectEqual(checkpoint_authority.protocol_version, requiredProtocolEncoded(write));
    const fence: Mutation = .{ .fence_checkpoint = .{ .authority_digest = authority.digest(), .proof = @splat(9) } };
    try std.testing.expectError(error.SourceBindingConflict, fence.apply(ca, state));
    state = try (Mutation{ .retire = .{ .receipt = "qualified-source-retirement" } }).apply(ca, state);
    try std.testing.expect(hasWork(state));
    var next_scope = scope;
    next_scope.generation += 1;
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .reseed = next_scope }).apply(ca, state));
    state = try fence.apply(ca, state);
    try std.testing.expect(!hasWork(state));
    try std.testing.expectEqual(state.revision, (try fence.apply(ca, state)).revision);
    state = try (Mutation{ .reseed = next_scope }).apply(ca, state);
    try std.testing.expect(state.checkpoint_authority == null);
    try std.testing.expect(state.artifact_control != null);
}

test "source control closing intent survives reopen blocks new grants and retains cleanup debt" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const legacy = try encode(a, state);
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "closing") == null);
    const pending: Reservation = .{ .sequence = 1, .batch_id = "original", .checkpoint = "first", .accepted_at_ns = 10, .payload_digest = @splat(5), .plan_digest = @splat(6), .transaction_id = @splat(7), .destination = .native, .delivery_manifest = "original-plan" };
    state = try (Mutation{ .reserve = pending }).apply(ca, state);
    state = try (Mutation{ .close = {} }).apply(ca, state);
    try std.testing.expect(state.closing and !state.retired);
    try std.testing.expect(hasWork(state));
    try std.testing.expectEqual(state.revision, (try (Mutation{ .close = {} }).apply(ca, state)).revision);
    const bytes = try encode(a, state);
    defer a.free(bytes);
    var reopened = try parse(a, bytes);
    defer reopened.deinit();
    try std.testing.expect(reopened.value.closing);
    try std.testing.expectEqual(pending.identity(scope), reopened.value.pending.?.identity(scope));
    // Lost reservation acknowledgements can still confirm the exact old grant.
    try std.testing.expectEqual(state.revision, (try (Mutation{ .reserve = pending }).apply(ca, reopened.value)).revision);
    try std.testing.expectError(error.SourceBindingConflict, (Mutation{ .replan = .{ .reservation_digest = pending.identity(scope), .plan_digest = @splat(8), .transaction_id = @splat(9), .delivery_manifest = "replacement", .not_admitted_receipt = "proof" } }).apply(ca, state));
    // Positive original outcomes still drain while admission remains closed.
    state = try (Mutation{ .accept = .{ .reservation_digest = pending.identity(scope), .receipt = "accepted-original", .commit_reference = "committed-original" } }).apply(ca, state);
    var next = pending;
    next.sequence = 2;
    next.batch_id = "new";
    next.expected_checkpoint = "first";
    try std.testing.expectError(error.SourceBindingConflict, (Mutation{ .reserve = next }).apply(ca, state));
    try std.testing.expect(hasWork(state));
    state = try (Mutation{ .retire = .{ .receipt = "all-roots-fenced" } }).apply(ca, state);
    try std.testing.expect(!hasWork(state));
    var replacement = scope;
    replacement.generation += 1;
    state = try (Mutation{ .reseed = replacement }).apply(ca, state);
    try std.testing.expect(!state.closing and !state.retired);
    const close_write = try encodeWrite(a, .{ .table_id = 7, .source_id = scope.source_id, .expected_revision = 1, .expected_binding = scope.identity(), .expected_catalog_digest = @splat(10), .mutation = .{ .close = {} } });
    defer a.free(close_write);
    try std.testing.expectEqual(closing_protocol_version, requiredProtocolEncoded(close_write));
    try std.testing.expectEqual(manifest_protocol_version, requiredProtocolEncoded("{}"));
}

test "source control scope fencing pins idle bindings until closing retirement and native proof" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    try std.testing.expectError(error.SourceBindingConflict, (Mutation{ .enable_scope_fencing = {} }).apply(ca, state));
    const authority: checkpoint_authority.Spec = .{ .binding = scope.identity(), .table_name = "checkpoint", .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "11111111111111111111111111111111".*, .namespace = @splat(1), .table_binding = @splat(5), .root_generation = 0, .group_id = 17, .topology_epoch = 1 } };
    const handover: Mutation = .{ .begin_legacy_handover = .{ .scope = scope, .authority = authority, .checkpoint = "lsn:0/1235" } };
    const handed_over = try handover.apply(ca, .{});
    try std.testing.expectEqual(legacy_handover_protocol_version, requiredProtocol(handover));
    try std.testing.expect(handed_over.scope_fencing and hasWork(handed_over));
    try std.testing.expect(handed_over.checkpoint_authority.?.sameAuthority(authority));
    try std.testing.expectEqual(@as(u64, 0), handed_over.accepted.sequence);
    try std.testing.expectError(error.SourceCheckpointConflict, handed_over.requireInitialBootstrapCheckpoint("lsn:0/1234"));
    try handed_over.requireInitialBootstrapCheckpoint("lsn:0/1235");
    try std.testing.expectError(error.SourceBindingConflict, handover.apply(ca, handed_over));
    state = try (Mutation{ .bind_checkpoint = authority }).apply(ca, state);
    try std.testing.expect(!hasWork(state));
    const legacy = try encode(a, state);
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "scope_fencing") == null);
    state = try (Mutation{ .enable_scope_fencing = {} }).apply(ca, state);
    try std.testing.expect(hasWork(state));
    const manifest: artifact_control.RecoveryManifest = .{ .digest = @splat(11), .bytes = "frozen-spool-manifest" };
    const pinned = try (Mutation{ .pin_payload_prewrite = manifest }).apply(ca, state);
    const encoded_prewrite = try encode(ca, pinned);
    var reopened_prewrite = try parse(ca, encoded_prewrite);
    defer reopened_prewrite.deinit();
    try std.testing.expectEqualDeep(manifest, reopened_prewrite.value.payload_prewrite.?.manifest);
    try std.testing.expect(!reopened_prewrite.value.checkpointTransferDrained());
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .clear_payload_prewrite = manifest.digest }).apply(ca, reopened_prewrite.value));
    const discarded = try (Mutation{ .discard_payload_prewrite = manifest.digest }).apply(ca, reopened_prewrite.value);
    try std.testing.expect(discarded.payload_prewrite.?.discarding);
    const checkpoint = try (Mutation{ .checkpoint_payload_prewrite = .{
        .manifest_digest = manifest.digest,
        .cursor = "next",
    } }).apply(ca, discarded);
    var resumed = try parse(ca, try encode(ca, checkpoint));
    defer resumed.deinit();
    try std.testing.expectEqualStrings("next", resumed.value.payload_prewrite.?.cleanup_cursor.?);
    const cleared = try (Mutation{ .clear_payload_prewrite = manifest.digest }).apply(ca, resumed.value);
    try std.testing.expect(cleared.payload_prewrite == null);
    try std.testing.expectEqual(state.artifact_control.?.next_token, cleared.artifact_control.?.next_token);
    try std.testing.expect(cleared.revision > pinned.revision);
    try std.testing.expectEqual(state.revision, (try (Mutation{ .enable_scope_fencing = {} }).apply(ca, state)).revision);
    const first_page: Digest = @splat(8);
    const certify_pages: Mutation = .{ .certify_native_snapshot_pages = .{ .provider_checkpoint = "lsn:0/1234", .first_page = first_page } };
    try std.testing.expectEqual(scoped_snapshot_protocol_version, requiredProtocol(certify_pages));
    const pages = try certify_pages.apply(ca, state);
    try std.testing.expectError(error.SourceCheckpointConflict, pages.requireInitialBootstrapCheckpoint("lsn:0/1234"));
    try pages.requireInitialBootstrapCheckpoint(&nativeSnapshotScopedCheckpoint(first_page));
    const encoded_pages = try encode(ca, pages);
    var decoded_pages = try parse(ca, encoded_pages);
    defer decoded_pages.deinit();
    try std.testing.expectEqual(first_page, decoded_pages.value.native_bootstrap_first_page.?);
    try std.testing.expectEqualStrings("lsn:0/1234", decoded_pages.value.native_bootstrap_checkpoint.?);

    const certify: Mutation = .{ .certify_native_bootstrap = "lsn:0/1234" };
    try std.testing.expectEqual(native_bootstrap_protocol_version, requiredProtocol(certify));
    state = try certify.apply(ca, state);
    try std.testing.expectEqualStrings("lsn:0/1234", state.native_bootstrap_checkpoint.?);
    try std.testing.expectEqual(state.revision, (try certify.apply(ca, state)).revision);
    try std.testing.expectError(error.SourceCheckpointConflict, (Mutation{ .certify_native_bootstrap = "lsn:0/1235" }).apply(ca, state));
    var reservation: Reservation = .{ .sequence = 1, .batch_id = "bootstrap", .checkpoint = "lsn:0/1235", .accepted_at_ns = 1, .payload_digest = @splat(5), .plan_digest = @splat(6), .transaction_id = @splat(7), .destination = .native, .delivery_manifest = "bootstrap", .artifact = artifactTestSpec(scope, 1) };
    try std.testing.expectError(error.SourceCheckpointConflict, (Mutation{ .reserve = reservation }).apply(ca, state));
    reservation.checkpoint = state.native_bootstrap_checkpoint.?;
    var retained_reservation = reservation;
    retained_reservation.retain_manifest = true;
    retained_reservation.retain_payload = true;
    retained_reservation.plan_digest = manifest.digest;
    retained_reservation.delivery_manifest = manifest.bytes;
    const ready = try (Mutation{ .pin_payload_prewrite = manifest }).apply(ca, state);
    const admitted = try (Mutation{ .reserve = retained_reservation }).apply(ca, ready);
    try std.testing.expect(admitted.payload_prewrite == null);
    try std.testing.expect(admitted.pending != null);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .discard_payload_prewrite = manifest.digest }).apply(ca, admitted));
    const abandoned = try (Mutation{ .discard_payload_prewrite = manifest.digest }).apply(ca, ready);
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .reserve = retained_reservation }).apply(ca, abandoned));
    var waiting = try (Mutation{ .reserve = reservation }).apply(ca, state);
    const reservation_id = reservation.identity(scope);
    waiting = try (Mutation{ .seal_artifact = .{ .reservation_digest = reservation_id, .stamp = @splat(8) } }).apply(ca, waiting);
    waiting = try (Mutation{ .accept = .{ .reservation_digest = reservation_id, .receipt = "accepted" } }).apply(ca, waiting);
    waiting = try (Mutation{ .observe_completion_wait = 100_000 }).apply(ca, waiting);
    try std.testing.expect(waiting.stream_failure == null);
    const before_timeout = try (Mutation{ .observe_completion_wait = 129_999 }).apply(ca, waiting);
    try std.testing.expectEqual(waiting.revision, before_timeout.revision);
    waiting = try (Mutation{ .observe_completion_wait = 130_000 }).apply(ca, waiting);
    try std.testing.expectEqualStrings(completion_wait_error, waiting.stream_failure.?.code);
    var persisted_wait = try parse(ca, try encode(ca, waiting));
    defer persisted_wait.deinit();
    waiting = try (Mutation{ .commit = .{ .sequence = 1, .receipt_digest = digest("accepted"), .reference = "committed" } }).apply(ca, persisted_wait.value);
    try std.testing.expect(waiting.completion_wait_since_ms == null);
    try std.testing.expect(waiting.stream_failure == null);
    try std.testing.expectEqual(@as(u64, 1), waiting.committed.sequence);
    var independent = try (Mutation{ .reserve = reservation }).apply(ca, state);
    independent = try (Mutation{ .seal_artifact = .{ .reservation_digest = reservation_id, .stamp = @splat(8) } }).apply(ca, independent);
    independent = try (Mutation{ .accept = .{ .reservation_digest = reservation_id, .receipt = "accepted" } }).apply(ca, independent);
    independent = try (Mutation{ .observe_completion_wait = 100_000 }).apply(ca, independent);
    independent = try (Mutation{ .observe_qualified_stream_failure = .{ .code = completion_wait_error, .terminal = false, .observed_at_ms = 110_000 } }).apply(ca, independent);
    independent = try (Mutation{ .observe_qualified_completion_stall = 130_000 }).apply(ca, independent);
    try std.testing.expectEqual(@as(?u64, 130_000), independent.completion_stalled_at_ms);
    independent = try (Mutation{ .commit = .{ .sequence = 1, .receipt_digest = digest("accepted"), .reference = "committed" } }).apply(ca, independent);
    try std.testing.expect(independent.completion_stalled_at_ms == null);
    try std.testing.expectEqual(@as(u64, 110_000), independent.reportedStreamFailure().?.observed_at_ms);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .retire = .{ .receipt = "too-early" } }).apply(ca, state));
    state = try (Mutation{ .close = {} }).apply(ca, state);
    state = try (Mutation{ .retire = .{ .receipt = "cohort-closed" } }).apply(ca, state);
    try std.testing.expect(hasWork(state));
    const saved = try encode(a, state);
    defer a.free(saved);
    var reopened = try parse(a, saved);
    defer reopened.deinit();
    try std.testing.expect(reopened.value.scope_fencing and reopened.value.closing);
    try std.testing.expectEqualStrings("lsn:0/1234", reopened.value.native_bootstrap_checkpoint.?);
    state = try (Mutation{ .fence_checkpoint = .{ .authority_digest = authority.digest(), .proof = @splat(6) } }).apply(ca, reopened.value);
    try std.testing.expect(!hasWork(state));
    try std.testing.expectEqual(closing_protocol_version, requiredProtocol(.{ .enable_scope_fencing = {} }));
}

test "source control retained manifests survive acceptance without profile downgrade" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const scope: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    var state = try (Mutation{ .configure = scope }).apply(ca, .{});
    const authority: checkpoint_authority.Spec = .{ .binding = scope.identity(), .table_name = "checkpoint", .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "11111111111111111111111111111111".*, .namespace = @splat(1), .table_binding = @splat(5), .root_generation = 0, .group_id = 17, .topology_epoch = 1 } };
    state = try (Mutation{ .bind_checkpoint = authority }).apply(ca, state);
    state = try (Mutation{ .enable_scope_fencing = {} }).apply(ca, state);
    var reservation: Reservation = .{ .sequence = 1, .batch_id = "one", .checkpoint = "cp1", .accepted_at_ns = 1, .payload_digest = @splat(5), .plan_digest = @splat(6), .transaction_id = @splat(7), .destination = .native, .delivery_manifest = "original-owner-and-artifact", .artifact = artifactTestSpec(scope, 1) };
    const old_identity = reservation.identity(scope);
    reservation.retain_manifest = true;
    try std.testing.expect(!std.mem.eql(u8, &old_identity, &reservation.identity(scope)));
    try std.testing.expectEqual(manifest_protocol_version, requiredProtocol(.{ .reserve = reservation }));
    const write = try encodeWrite(ca, .{ .table_id = 7, .source_id = scope.source_id, .expected_revision = state.revision, .expected_binding = scope.identity(), .expected_catalog_digest = @splat(8), .mutation = .{ .reserve = reservation } });
    try std.testing.expectEqual(manifest_protocol_version, requiredProtocolEncoded(write));
    const explicit_false = try std.mem.replaceOwned(u8, ca, write, "\"retain_manifest\":true", "\"retain_manifest\":false");
    try std.testing.expectEqual(manifest_protocol_version, requiredProtocolEncoded(explicit_false));
    const escaped_false = try std.mem.replaceOwned(u8, ca, explicit_false, "retain_manifest", "reta\\u0069n_manifest");
    try std.testing.expectEqual(manifest_protocol_version, requiredProtocolEncoded(escaped_false));
    var durable_reservation = reservation;
    durable_reservation.retain_payload = true;
    const durable_write = try encodeWrite(ca, .{ .table_id = 7, .source_id = scope.source_id, .expected_revision = state.revision, .expected_binding = scope.identity(), .expected_catalog_digest = @splat(8), .mutation = .{ .reserve = durable_reservation } });
    try std.testing.expectEqual(retained_payload_protocol_version, requiredProtocolEncoded(durable_write));
    const durable_false = try std.mem.replaceOwned(u8, ca, durable_write, "\"retain_payload\":true", "\"reta\\u0069n_payload\":false");
    try std.testing.expectEqual(retained_payload_protocol_version, requiredProtocolEncoded(durable_false));
    state = try (Mutation{ .reserve = reservation }).apply(ca, state);
    const id = reservation.identity(scope);
    try std.testing.expect(state.manifest_retention);
    try std.testing.expectEqualStrings(reservation.delivery_manifest, state.artifact_control.?.current.?.recovery.?.bytes);
    state = try (Mutation{ .seal_artifact = .{ .reservation_digest = id, .stamp = @splat(9) } }).apply(ca, state);
    state = try (Mutation{ .accept = .{ .reservation_digest = id, .receipt = "accepted", .commit_reference = "committed" } }).apply(ca, state);
    try std.testing.expect(state.pending == null);
    const saved = try encode(ca, state);
    var reopened = try parse(a, saved);
    defer reopened.deinit();
    try std.testing.expect(reopened.value.manifest_retention);
    try std.testing.expectEqualStrings(reservation.delivery_manifest, reopened.value.artifact_control.?.current.?.recovery.?.bytes);
    var corrupt = reopened.value;
    corrupt.artifact_control.?.current.?.recovery = null;
    try std.testing.expectError(error.InvalidSourceControl, corrupt.validate());
    state = try (Mutation{ .retire_artifact = .{ .reservation_digest = id, .proof = @splat(10), .reason = .committed } }).apply(ca, state);
    try std.testing.expectEqualStrings(reservation.delivery_manifest, state.artifact_control.?.current.?.recovery.?.bytes);
    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = id, .proof = @splat(11) } }).apply(ca, state);
    try std.testing.expect(state.artifact_control.?.current == null);
    try std.testing.expect(state.manifest_retention);
    reservation.sequence = 2;
    reservation.batch_id = "two";
    reservation.expected_checkpoint = "cp1";
    reservation.checkpoint = "cp2";
    reservation.artifact = artifactTestSpec(scope, 2);
    reservation.retain_manifest = false;
    try std.testing.expectError(error.UnsupportedOperation, (Mutation{ .reserve = reservation }).apply(ca, state));
    reservation.retain_manifest = true;
    state = try (Mutation{ .reserve = reservation }).apply(ca, state);
    try std.testing.expectEqual(@as(u64, 2), state.artifact_control.?.next_token);
    const old_attempt = state.pending.?.identity(scope);
    state = try (Mutation{ .retire_artifact = .{ .reservation_digest = old_attempt, .proof = digest("fenced"), .reason = .unsealed } }).apply(ca, state);
    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = old_attempt, .proof = @splat(12) } }).apply(ca, state);
    var replacement: Replan = .{ .reservation_digest = old_attempt, .plan_digest = @splat(13), .transaction_id = @splat(14), .delivery_manifest = "replacement-owner-and-artifact", .not_admitted_receipt = "fenced", .artifact = artifactTestSpec(scope, 3) };
    try std.testing.expectError(error.UnsupportedOperation, (Mutation{ .replan = replacement }).apply(ca, state));
    replacement.retain_manifest = true;
    try std.testing.expectEqual(manifest_protocol_version, requiredProtocol(.{ .replan = replacement }));
    state = try (Mutation{ .replan = replacement }).apply(ca, state);
    try std.testing.expectEqualStrings(replacement.delivery_manifest, state.artifact_control.?.current.?.recovery.?.bytes);
    try std.testing.expectEqual(state.revision, (try (Mutation{ .replan = replacement }).apply(ca, state)).revision);

    const staged = state.pending.?;
    const staged_identity = staged.identity(scope);
    replacement.reservation_digest = staged_identity;
    replacement.plan_digest = @splat(15);
    replacement.transaction_id = @splat(16);
    replacement.delivery_manifest = "replacement-with-shared-payload";
    state = try (Mutation{ .seal_artifact = .{ .reservation_digest = staged_identity, .stamp = @splat(21) } }).apply(ca, state);
    const ordered = @import("antfly_local_sources").storage_source_scope_ordered;
    const basis = try ordered.control.scope.Basis.fromOwner(authority.owner);
    const spec: ordered.control.scope.Spec = .{ .actor_table_id = scope.table_id, .source_id = scope.source_id, .generation = scope.generation, .binding = scope.identity(), .checkpoint_owner = basis };
    const command: ordered.control.Command = .{
        .version = 3,
        .intent = .{
            .version = 1,
            .owner = authority.owner,
            .spec = spec,
            .minimum_metadata_index = 10,
            .action = .{ .fence_attempt = .{
                .reference = .{ .domain = spec.domain(), .binding = spec.binding, .generation = spec.generation, .token = 3, .sequence = staged.sequence },
                .transaction_id = staged.transaction_id,
                .reservation = staged_identity,
            } },
        },
        .metadata_cut = .{ .group_id = basis.metadata_group_id, .incarnation = basis.metadata_incarnation, .index = 10 },
    };
    const proof: NativeNoAdmissionProof = .{
        .command = command,
        .cut = .{ .term = 1, .index = 11 },
        .observation = .{
            .version = 1,
            .owner = authority.owner,
            .domain = spec.domain(),
            .cut = .{ .term = 1, .index = 11 },
            .header = .{ .root = basis, .strict = true, .domains = 1, .metadata_floor = 10 },
            .record = .{ .spec = spec, .bound_metadata_index = 10, .closed_through_token = 3 },
        },
    };
    replacement.not_admitted_receipt = try std.json.Stringify.valueAlloc(ca, proof, .{});
    replacement.artifact = artifactTestSpec(scope, 4);
    replacement.retain_payload = true;
    try std.testing.expectEqual(retained_payload_protocol_version, requiredProtocol(.{ .replan = replacement }));
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .replan = replacement }).apply(ca, state));
    state = try (Mutation{ .fence_delivery_attempt = .{ .reservation_digest = staged_identity, .no_admission_receipt = replacement.not_admitted_receipt } }).apply(ca, state);
    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = staged_identity, .proof = @splat(17) } }).apply(ca, state);
    var reclaimed_state = try parse(ca, try encode(ca, state));
    defer reclaimed_state.deinit();
    state = reclaimed_state.value;
    try std.testing.expectEqualStrings(replacement.not_admitted_receipt, state.pending_no_admission_receipt.?);
    var incorrect = replacement;
    incorrect.not_admitted_receipt = "unrelated-owner-fence";
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .replan = incorrect }).apply(ca, state));
    state = try (Mutation{ .replan = replacement }).apply(ca, state);
    const restaged = state.pending.?;
    try std.testing.expect(restaged.retain_payload);
    try std.testing.expect(state.pending_no_admission_receipt == null);
    try std.testing.expectEqual(staged.sequence, restaged.sequence);
    try std.testing.expectEqualStrings(staged.checkpoint, restaged.checkpoint);
    try std.testing.expectEqual(try staged.inputFingerprint(scope), try restaged.inputFingerprint(scope));
    try std.testing.expect(!std.meta.eql(staged.transaction_id, restaged.transaction_id));
    try std.testing.expectEqual(state.revision, (try (Mutation{ .replan = replacement }).apply(ca, state)).revision);

    const new_identity = restaged.identity(scope);
    const unsealed_fence: Mutation = .{ .fence_unsealed_delivery_attempt = new_identity };
    const seal: Mutation = .{ .seal_artifact = .{ .reservation_digest = new_identity, .stamp = @splat(18) } };
    const sealed_first = try seal.apply(ca, state);
    try std.testing.expectError(error.SourcePendingWork, unsealed_fence.apply(ca, sealed_first));
    const fenced_first = try unsealed_fence.apply(ca, state);
    try std.testing.expectError(error.SourcePendingWork, seal.apply(ca, fenced_first));
    try std.testing.expectEqual(fenced_first.revision, (try unsealed_fence.apply(ca, fenced_first)).revision);

    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = new_identity, .proof = @splat(19) } }).apply(ca, fenced_first);
    replacement.reservation_digest = new_identity;
    replacement.plan_digest = @splat(20);
    replacement.transaction_id = replacementTransactionId(try restaged.inputFingerprint(scope), new_identity, 5);
    replacement.not_admitted_receipt = state.pending_no_admission_receipt.?;
    replacement.delivery_manifest = "third-retained-payload";
    replacement.artifact = artifactTestSpec(scope, 5);
    state = try (Mutation{ .replan = replacement }).apply(ca, state);
    try std.testing.expectEqual(restaged.plan_digest, state.superseded_payload.?.digest);
    try std.testing.expectEqualStrings(restaged.delivery_manifest, state.superseded_payload.?.bytes);
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .reclaim_superseded_payload = replacement.plan_digest }).apply(ca, state));
    try std.testing.expectError(error.SourcePayloadConflict, (Mutation{ .checkpoint_payload_cleanup = .{ .manifest_digest = replacement.plan_digest, .cursor = "next" } }).apply(ca, state));
    state = try (Mutation{ .checkpoint_payload_cleanup = .{ .manifest_digest = restaged.plan_digest, .cursor = "next" } }).apply(ca, state);
    var cleanup_state = try parse(ca, try encode(ca, state));
    defer cleanup_state.deinit();
    state = cleanup_state.value;
    try std.testing.expectEqualStrings("next", state.payload_cleanup_cursor.?);
    state = try (Mutation{ .reclaim_superseded_payload = restaged.plan_digest }).apply(ca, state);
    try std.testing.expect(state.superseded_payload == null);
    try std.testing.expect(state.payload_cleanup_cursor == null);

    const closing_id = state.pending.?.identity(scope);
    const discard: Mutation = .{ .discard_fenced_pending = closing_id };
    try std.testing.expectError(error.SourcePendingWork, discard.apply(ca, state));
    state = try (Mutation{ .close = {} }).apply(ca, state);
    state = try (Mutation{ .fence_unsealed_delivery_attempt = closing_id }).apply(ca, state);
    try std.testing.expectError(error.SourcePendingWork, discard.apply(ca, state));
    state = try (Mutation{ .reclaim_artifact = .{ .reservation_digest = closing_id, .proof = @splat(22) } }).apply(ca, state);
    state = try (Mutation{ .checkpoint_payload_cleanup = .{ .manifest_digest = replacement.plan_digest, .cursor = "closing" } }).apply(ca, state);
    state = try discard.apply(ca, state);
    try std.testing.expect(state.closing and !state.retired and state.pending == null and state.payload_cleanup_cursor == null);
    try std.testing.expectEqual(@as(u64, 1), state.committed.sequence);
}

test "source control checkpoint successor preparation survives reload and fences conflicting adoption" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    const actor: Scope = .{ .table_id = 7, .source_id = @splat(1), .source_ordinal = 0, .generation = 1, .definition = @splat(2), .provider = @splat(3), .destination = .native, .destination_binding = @splat(4) };
    const prior: checkpoint_authority.Spec = .{ .binding = actor.identity(), .table_name = "checkpoint", .owner = .{ .metadata_group_id = 1, .metadata_incarnation = "11111111111111111111111111111111".*, .namespace = @splat(1), .table_binding = @splat(5), .root_generation = 0, .group_id = 17, .topology_epoch = 99 } };
    var state = try (Mutation{ .configure = actor }).apply(ca, .{});
    state = try (Mutation{ .bind_checkpoint = prior }).apply(ca, state);
    state = try (Mutation{ .enable_scope_fencing = {} }).apply(ca, state);

    const native = @import("antfly_local_sources").storage_source_scope;
    const original = try native.Basis.fromOwner(prior.owner);
    const donor: native.Record = .{
        .spec = .{ .actor_table_id = actor.table_id, .source_id = actor.source_id, .generation = actor.generation, .binding = prior.binding, .checkpoint_owner = original },
        .bound_metadata_index = 10,
        .close_metadata_index = 11,
        .closed_at = .{ .term = 2, .index = 20 },
        .phase = .closed,
    };
    var successor = prior;
    successor.owner.group_id += 1;
    successor.owner.namespace = @splat(2);
    successor.owner.topology_epoch = 12;
    const prepare: Mutation = .{ .prepare_checkpoint_successor = .{ .successor = successor, .transfer = .{ .donor = donor, .bytes = null } } };
    const adoption: Mutation = .{ .adopt_checkpoint_successor = .{
        .previous = prior.digest(),
        .successor = successor,
        .transfer = prepare.prepare_checkpoint_successor.transfer,
        .installed = .{
            .handoff_digest = try prepare.prepare_checkpoint_successor.transfer.handoff().digest(ca),
            .donor = original,
            .successor = try native.Basis.fromOwner(successor.owner),
            .domain = donor.spec.domain(),
            .authorization = .{ .group_id = original.metadata_group_id, .incarnation = original.metadata_incarnation, .index = 12 },
            .applied = .{ .term = 1, .index = 6 },
        },
    } };
    try std.testing.expectError(error.SourcePendingWork, adoption.apply(ca, state));
    try std.testing.expectError(error.SourcePendingWork, prepare.apply(ca, state));
    state = try (Mutation{ .begin_checkpoint_transfer = .{ .target = successor } }).apply(ca, state);
    try std.testing.expect(state.checkpointTransferDrained());
    state = try prepare.apply(ca, state);
    const encoded = try encode(ca, state);
    var decoded = try parse(a, encoded);
    defer decoded.deinit();
    try std.testing.expectEqual(state.revision, (try prepare.apply(ca, decoded.value)).revision);
    try std.testing.expectError(error.SourcePendingWork, (Mutation{ .close = {} }).apply(ca, decoded.value));
    var conflicting = adoption;
    conflicting.adopt_checkpoint_successor.installed.handoff_digest[0] ^= 1;
    try std.testing.expectError(error.SourceBindingConflict, conflicting.apply(ca, decoded.value));
    state = try adoption.apply(ca, decoded.value);
    try std.testing.expect(state.checkpoint_authority.?.sameAuthority(successor));
    try std.testing.expect(state.checkpoint_preparation == null);
    try std.testing.expectEqual(adoption.adopt_checkpoint_successor.installed, state.checkpoint_install_receipt.?);
    try std.testing.expectEqual(state.revision, (try adoption.apply(ca, state)).revision);
}
