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

//! Ordered statement envelope for a distributed timeline.
//! The caller supplies the descriptor and fence at this log position.
//! No new external BatchRequest fields or fallback to an unstamped batch.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const Fence = local.metadata_catalog_route_contract.CatalogRouteFence;
const Descriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const Stamp = @import("statement_close.zig").Stamp;
const batch = local.api_internal_batch;
const Request = local.storage_db_selected_root.db.types.BatchRequest;
const visibility = local.storage_db_apply_receipts.visibility;
pub const max_bytes = 16 * 1024 * 1024;

pub const Target = struct {
    table: []const u8,
    fence: *const Fence,
    descriptor: Descriptor,
    // A process-local cache epoch. Never use it as a replicated route.
    mount_generation: ?u64 = null,

    /// A native install can advance a single replica's visible generation.
    /// The ordered route selects the current backend root. Local admission
    /// and prepared work still bind the exact observed mount.
    pub fn fromMount(table: []const u8, fence: *const Fence, observed: Descriptor) Target {
        var ordered = observed;
        ordered.lsm_root_generation = local.api_local_query_contract.backend_current_root_generation;
        return .{ .table = table, .fence = fence, .descriptor = ordered, .mount_generation = observed.lsm_root_generation };
    }

    pub fn mountedDescriptor(self: Target) Descriptor {
        var current = self.descriptor;
        current.lsm_root_generation = self.mount_generation orelse current.lsm_root_generation;
        return current;
    }

    // A schema edit or an index change advances the catalog cut. Neither
    // changes the physical route that split and merge lineage authenticate.
    fn physicalDescriptor(self: Target) Descriptor {
        var route = self.descriptor;
        route.schema_json = "";
        route.indexes_json = "";
        return route;
    }

    pub fn admissionDigest(self: Target, a: std.mem.Allocator) ![32]u8 {
        try self.validate();
        var route = self;
        route.descriptor = self.physicalDescriptor();
        route.mount_generation = null;
        var baseline = self.fence.*;
        baseline.catalog_revision = 1;
        route.fence = &baseline;
        return route.catalogDigest(a);
    }

    // Prepared bytes may only be reused for the exact admitted catalog.
    /// Handoff controls run under the installed route. The current mounted
    /// schema may have advanced since installation. Check its physical
    /// identity, but never stamp newer catalog bytes with an older revision.
    pub fn forHandoff(installed: Target, a: std.mem.Allocator, mounted: Target) !struct { target: Target, digest: [32]u8 } {
        const digest = try installed.admissionDigest(a);
        if (!std.meta.eql(digest, try mounted.admissionDigest(a))) return error.InvalidTimelineOwner;
        return .{ .target = installed, .digest = digest };
    }

    pub fn catalogDigest(self: Target, a: std.mem.Allocator) ![32]u8 {
        var observed = self;
        observed.descriptor = self.mountedDescriptor();
        observed.mount_generation = null;
        const projection = try encode(a, observed, .{ .close = local.storage_statement_read_fence.timeline.Time.tick(1) }, null);
        defer a.free(projection);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(projection, &digest, .{});
        return digest;
    }

    pub fn validate(self: Target) !void {
        try self.fence.validate();
        const d = self.descriptor;
        if (self.mount_generation != null and d.lsm_root_generation != local.api_local_query_contract.backend_current_root_generation)
            return error.InvalidTimelineOwner;
        const ns = self.fence.route.identity_namespace;
        if (self.table.len == 0 or self.table.len > 1024 or
            !std.unicode.utf8ValidateSlice(self.table) or std.mem.indexOfScalar(u8, self.table, 0) != null or
            d.identity.table_id != ns.table_id or d.identity.shard_id != ns.shard_id or d.identity.range_id != ns.range_id or
            d.schema_json.len > 1024 * 1024 or d.indexes_json.len > 1024 * 1024 or
            d.restore != null or d.restore_cancel_recovery or d.restore_ha_replay or
            d.restore_bootstrap_json.len != 0 or d.initial_child_bootstrap_json.len != 0) return error.InvalidTimelineOwner;
        if (comptime @hasField(Descriptor, "native_reset_source")) {
            if (d.native_reset_source != null or d.sql_persistence != null) return error.InvalidTimelineOwner;
        }
        if (d.table_storage) |storage| if (storage.engine != .local) return error.InvalidTimelineOwner;
    }
};

// Both wrappers are JSON strings to preserve exact decimal tokens. Match
// the descriptor bytes against the independently resolved expected target.
// Legacy decoders see batch=null without a protocol barrier and must fail.
const Wire = struct {
    table: []const u8,
    batch: ?u8,
    statement_v1: Stamp.Bytes,
    descriptor_json: []const u8,
    statement_rows: ?[]const u8,
    catalog: Catalog,

    const Catalog = struct {
        revision: u64,
        schema_json: []const u8,
        indexes_json: []const u8,
        // An ordered owner control names the exact originating lease in its
        // authenticated body. This counter is never a receiver root selector.
        control_generation: ?u64 = null,

        pub fn jsonStringify(self: Catalog, writer: anytype) !void {
            try writer.beginObject();
            inline for (@typeInfo(Catalog).@"struct".field_names) |field| {
                if (comptime std.mem.eql(u8, field, "control_generation")) {
                    if (self.control_generation) |generation| {
                        try writer.objectField(field);
                        try writer.write(generation);
                    }
                } else {
                    try writer.objectField(field);
                    try writer.write(@field(self, field));
                }
            }
            try writer.endObject();
        }

        fn validate(self: Catalog, a: std.mem.Allocator, target: Target) !void {
            const installed = target.fence.catalog_revision;
            if (self.revision < installed) return error.InvalidTimelineOwner;
            inline for (.{ "schema_json", "indexes_json" }) |field| {
                const json = @field(self, field);
                if (json.len > 1024 * 1024 or
                    (self.revision == installed and !std.mem.eql(u8, json, @field(target.descriptor, field))) or
                    (json.len != 0 and !try std.json.validate(a, json))) return error.InvalidTimelineOwner;
            }
        }

        fn project(self: Catalog, route: Descriptor) Descriptor {
            var result = route;
            result.schema_json = self.schema_json;
            result.indexes_json = self.indexes_json;
            return result;
        }

        fn clone(self: Catalog, a: std.mem.Allocator) !Catalog {
            const schema = try a.dupe(u8, self.schema_json);
            errdefer a.free(schema);
            return .{ .revision = self.revision, .schema_json = schema, .indexes_json = try a.dupe(u8, self.indexes_json) };
        }
    };

    fn init(target: Target, header: Stamp.Bytes, descriptor: []const u8, body: ?[]const u8) Wire {
        return .{ .table = target.table, .batch = null, .statement_v1 = header, .descriptor_json = descriptor, .statement_rows = body, .catalog = .{
            .revision = target.fence.catalog_revision,
            .schema_json = target.descriptor.schema_json,
            .indexes_json = target.descriptor.indexes_json,
        } };
    }

    fn routeDescriptor(a: std.mem.Allocator, target: Target) ![]u8 {
        return std.json.Stringify.valueAlloc(a, target.physicalDescriptor(), .{});
    }
};

// A distinct canonical wrapper lets admission fence the unapplied
// suffix without decoding arbitrary row bodies. The stamp and action
// must also match this wrapper at decode.
const FreezeWire = struct { statement_freeze: Wire };
const ReleaseWire = struct { statement_release: Wire };
// A retiring source restores its original raw range in the same batch
// as the native release (or an ordered close if it never sealed). Keep
// legacy bytes unchanged, including the projection used by admissionDigest.
pub const SourceControl = struct {
    transition: u64,
    attempt: u64,
    destination: u64,
    prior: [32]u8,
    boundary: []const u8,
    kind: enum { rollback, prepare, start, acknowledge } = .rollback,
    sequence: ?u64 = null,
    allow_unprepared: bool = false,

    original: ?Original = null,
    pub const Original = struct { start: []const u8, end: []const u8 };

    const Envelope = struct { identity: SourceControl, command: []const u8 };
    const Sealed = struct { statement_rollback_release: Envelope };
    const Forward = struct { statement_source_step: Envelope };
    const Open = struct { statement_rollback_close: Envelope };

    pub fn encode(self: SourceControl, a: std.mem.Allocator, command: []const u8) ![]u8 {
        const wrapper = Envelope{ .identity = self, .command = command };
        const bytes = if (self.kind != .rollback)
            try std.json.Stringify.valueAlloc(a, Forward{ .statement_source_step = wrapper }, .{})
        else if (sealAction(command) == .release)
            try std.json.Stringify.valueAlloc(a, Sealed{ .statement_rollback_release = wrapper }, .{})
        else
            try std.json.Stringify.valueAlloc(a, Open{ .statement_rollback_close = wrapper }, .{});
        errdefer a.free(bytes);
        if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
        return bytes;
    }

    fn unpack(self: SourceControl, a: std.mem.Allocator, target: Target, command: []const u8, sealed: bool) !Owned {
        if (self.transition == 0 or self.attempt == 0 or self.destination == 0 or self.destination == target.fence.route.group_id or
            self.boundary.len == 0 or std.mem.allEqual(u8, &self.prior, 0)) return error.InvalidTimelineRecord;
        if ((self.kind == .acknowledge) != (self.sequence != null) or
            (self.kind != .rollback and (sealed or self.allow_unprepared))) return error.InvalidTimelineRecord;
        // Decode exactly one inner command. Never recurse through wrappers.
        var owned = try decodeCommand(a, target, command);
        errdefer owned.deinit(a);
        if (sealed) {
            if (self.allow_unprepared) return error.InvalidTimelineRecord;
            const control = owned.seal orelse return error.InvalidTimelineRecord;
            const copy = control.split orelse return error.InvalidTimelineRecord;
            if (control.action != .release or !std.meta.eql(control.prior_cut, self.prior) or
                copy.transition_id != self.transition or copy.attempt_epoch != self.attempt or
                copy.destination_group_id != self.destination) return error.InvalidTimelineRecord;
        } else if ((try Stamp.decode(&owned.stamp, target.fence)) != .close) return error.InvalidTimelineRecord;
        var identity = self;
        identity.boundary = try a.dupe(u8, self.boundary);
        errdefer a.free(identity.boundary);
        if (self.original) |range| {
            if (self.kind != .prepare and !(self.kind == .rollback and self.allow_unprepared and !sealed)) return error.InvalidTimelineRecord;
            const start = try a.dupe(u8, range.start);
            errdefer a.free(start);
            identity.original = .{ .start = start, .end = try a.dupe(u8, range.end) };
        }
        owned.source = identity;
        return owned;
    }
};

pub fn sourceStep(data: []const u8) bool {
    return std.mem.startsWith(u8, data, "{\"statement_source_step\":");
}

pub fn sourceControl(data: []const u8) bool {
    return sourceStep(data) or std.mem.startsWith(u8, data, "{\"statement_rollback_release\":") or
        std.mem.startsWith(u8, data, "{\"statement_rollback_close\":");
}

pub fn sealAction(data: []const u8) ?visibility.SealAction {
    if (std.mem.startsWith(u8, data, "{\"statement_rollback_release\":")) return .release;
    if (std.mem.startsWith(u8, data, "{\"statement_freeze\":")) return .freeze;
    if (std.mem.startsWith(u8, data, "{\"statement_release\":")) return .release;
    return null;
}

const sql_locks = local.storage_pessimistic_lock_control;

/// Both replication modes bind the participant to the same catalog cut.
/// The unadmitted request can precede the live check. Durable entries must
/// additionally contain the checked participant or its terminal authority.
pub fn validateSqlLockRoute(command: sql_locks.Command, table: []const u8, fence: Fence) !void {
    const expected = fence.route.identity_namespace;
    const binding = command.admission.binding;
    if (binding.namespace.group != fence.route.group_id or command.admission.source.group != fence.metadata_group_id or
        !std.meta.eql(fence.metadata_incarnation, @as(@TypeOf(fence.metadata_incarnation), std.fmt.bytesToHex(binding.namespace.incarnation, .lower))) or
        !binding.identity.eql(.{ .table_id = expected.table_id, .shard_id = expected.shard_id, .range_id = expected.range_id }))
        return error.IdentityNamespaceMismatch;
    const spec = if (command.retirement_control) |control| control.participant.spec else if (command.checked) |checked| checked.participant.spec else return;
    if (!std.mem.eql(u8, table, spec.table_name)) return error.IdentityNamespaceMismatch;
    const captured = if (command.retirement_control) |control| control.route else spec.route;
    try fence.validateStatementRoute(captured);
    if (captured.metadata_group_id != fence.metadata_group_id or !std.meta.eql(captured.metadata_incarnation, fence.metadata_incarnation) or
        captured.table_id != fence.table_id or captured.topology_epoch != fence.topology_epoch or !std.meta.eql(captured.route, fence.route))
        return error.TopologyChanged;
}

fn validateStatementLock(rows: Request, table: []const u8, fence: *const Fence) !void {
    try sql_locks.validateBatch(rows);
    const command = rows.sql_lock.?;
    if (rows.sync_level != .write or rows.timestamp_ns != 0 or command.native_control != null or
        fence.statement_timeline == null or fence.route.execution != .replicated or
        fence.protocol == Fence.decision_protocol) return error.InvalidTimelineOwner;
    try validateSqlLockRoute(command, table, fence.*);
    if (command.checked) |checked| {
        try checked.validate(command.admission);
        if (command.operation != .close) try checked.requireExecuting(command.admission);
    } else if (command.retirement_control == null and command.operation != .prepare and command.operation != .resolve) {
        return error.InvalidTimelineVote;
    }
}

// Participant commands never contain a projected row batch. BEGIN and
// PREPARE are private to the replicated owner until a durable decision.
// The metadata registry owns the roster. The primary range still owns
// its reservation, native visibility and atomic participant receipt.
const RegistryCommand = struct {
    batch_json: []const u8,
    vote: ?struct {
        physical: u64,
        dependency: [16]u8,
        proposed: [16]u8,
    } = null,

    // A registry ACK can also release DAG receipts. Only a plain control
    // with an isolated envelope may drain before graph admission.
    fn metadataOnly(rows: Request) bool {
        const tx = rows.transaction orelse return false;
        switch (tx) {
            .begin, .acknowledge, .publish_completion => {},
            .acknowledge_many => |ack| if (ack.dag_receipt_release != null or ack.replication_source_ack != null) return false,
            else => return false,
        }
        batch.validateCompletionControlRequest(rows) catch return false;
        return true;
    }

    fn validate(rows: Request, table: []const u8, fence: *const Fence) !bool {
        try checkOwner(fence, rows);
        if (rows.sql_lock != null) {
            try validateStatementLock(rows, table, fence);
            return false;
        }
        const operation = rows.transaction orelse return error.InvalidTimelineRecord;
        if (operation.retainedOwner() != null) {
            if (fence.statement_timeline == null or fence.route.execution != .replicated or
                rows.restore_staging_scope != null or rows.restore_staging_plan_id != null)
                return error.InvalidTimelineOwner;
            // New votes require the exact admitted route. Recovery can
            // finish a sealed publication under a refreshed catalog epoch,
            // but never for a different physical participant.
            const routed = try operation.completionRoutingOwner(fence.topology_epoch);
            try @import("../api/source_owner_scope.zig").requireFence(routed, fence.*);
            if (operation != .prepare) try batch.validateCompletionControlRequest(rows);
            switch (operation) {
                .begin => |b| {
                    if (b.completion_admission == null or b.topology_epoch != fence.topology_epoch or
                        b.sql_locks != null or b.document_revision_scope != null) return error.InvalidTimelineDecision;
                },
                .prepare => |p| {
                    if (p.topology_epoch != fence.topology_epoch or p.replication_source_permit != null or
                        p.external_activation or p.dag_source_seal_version != null or p.dag_domains.len != 0)
                        return error.InvalidTimelineVote;
                    return true;
                },
                .resolve => |r| {
                    if (r.replication_source_permit != null or r.status == .pending or r.commit_version == 0 or
                        r.statement_abort_group != 0 or (r.status == .committed) != (r.statement_time != null))
                        return error.InvalidTimelineDecision;
                },
                .publish_completion => {},
                .acknowledge_many => |ack| if (ack.dag_receipt_release != null or ack.replication_source_ack != null)
                    return error.InvalidTimelineDecision,
                else => return error.UnsupportedTimelineEffect,
            }
            return false;
        }
        const owner = operation.externalOwner() orelse return error.InvalidTimelineOwner;
        try owner.validate();
        if (!std.meta.eql(fence.metadata_incarnation orelse return error.InvalidTimelineOwner, owner.metadata_incarnation) or
            fence.statement_timeline == null or fence.route.execution != .replicated or
            rows.restore_staging_scope != null or rows.restore_staging_plan_id != null)
            return error.InvalidTimelineOwner;
        switch (operation) {
            .begin => |begin| {
                if (begin.topology_epoch != fence.topology_epoch or !begin.retain_terminal) return error.InvalidTimelineDecision;
                try owner.requireFreshVoteAt(rows.timestamp_ns);
            },
            .prepare => |p| {
                if (p.topology_epoch != fence.topology_epoch or p.replication_source_permit != null) return error.InvalidTimelineVote;
                if (p.external_activation or p.dag_source_seal_version != null) return false;
                try owner.requireFreshVoteAt(if (p.external_vote_admitted_at_ns != 0) p.external_vote_admitted_at_ns else rows.timestamp_ns);
                return true;
            },
            .resolve => |r| {
                if (r.replication_source_permit != null or r.status == .pending or r.commit_version == 0 or r.statement_abort_group != 0 or
                    (r.status == .committed) != (r.statement_time != null)) return error.InvalidTimelineDecision;
            },
            .acknowledge_many => |ack| if (ack.replication_source_ack != null) return error.InvalidTimelineDecision,
            .acknowledge => {},
            else => return error.UnsupportedTimelineEffect,
        }
        return false;
    }

    fn encode(a: std.mem.Allocator, target: Target, probe: visibility.TimelineProbe, clock: visibility.RowClock, rows: Request) ![]u8 {
        const needs_vote = try validate(rows, target.table, target.fence);
        const inner = try batch.encodeBatchRequest(a, rows);
        defer a.free(inner);
        var command = RegistryCommand{ .batch_json = inner };
        if (needs_vote) {
            const vote = try probe.progress.propose(admission.PrepareWindow.physical(clock.physical), clock.dependency);
            command.vote = .{ .physical = vote.physical, .dependency = encodeTime(vote.dependency), .proposed = encodeTime(vote.proposed) };
        }
        const body = try std.json.Stringify.valueAlloc(a, command, .{ .emit_null_optional_fields = false });
        defer a.free(body);
        return encodeBody(a, target, try Stamp.encode(target.fence, .{ .registry = Participant.digest(body) }), body, null);
    }

    const Parsed = struct { rows: Request, vote: ?visibility.Assignment };

    fn parse(arena: std.mem.Allocator, table: []const u8, fence: *const Fence, digest: [32]u8, body: []const u8) !Parsed {
        if (body.len > max_bytes or !std.meta.eql(digest, Participant.digest(body))) return error.InvalidTimelineRecord;
        const wire = try record_reader.parseFromSliceLeaky(RegistryCommand, arena, body, .{ .duplicate_field_behavior = .@"error" });
        // The arena owns the batch until dispatch has returned.
        const owned = try batch.parseInternalBatchRequest(arena, wire.batch_json);
        if ((try validate(owned.req, table, fence)) != (wire.vote != null)) return error.InvalidTimelineVote;
        const vote: ?visibility.Assignment = if (wire.vote) |v| .{
            .physical = v.physical,
            .dependency = @fromBackingInt(std.mem.readInt(u128, &v.dependency, .big)),
            .proposed = @fromBackingInt(std.mem.readInt(u128, &v.proposed, .big)),
        } else null;
        return .{ .rows = owned.req, .vote = vote };
    }
};

pub fn applyRegistry(a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, position: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8, worker: bool) !void {
    // The owner ABI transports typed failures as status codes. Reserve the
    // lock statuses on this operation for persisted outcomes. In particular
    // a malformed command must never look like a completed lock refusal.
    var recorded: ?sql_locks.Rejection = null;
    applyRegistryChecked(a, db, table, fence, position, stamp, body, worker, &recorded) catch |err| {
        if (visibility.Rejection.lockDecision(err) != null) return error.InvalidTimelineRecord;
        return err;
    };
    if (recorded) |denied| return denied;
}

fn applyRegistryChecked(a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, position: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8, worker: bool, recorded: *?sql_locks.Rejection) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .registry) return error.InvalidTimelineRecord;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const command = try RegistryCommand.parse(arena.allocator(), table, fence, payload.registry, body);
    const lineage = (fence.statement_timeline orelse return error.MissingTimelineBaseline).lineage;
    const current = try visibility.TimelineProbe.require(db, lineage);
    const ns = fence.route.identity_namespace;
    if (!current.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }))
        return error.InvalidTimelineOwner;
    if (command.rows.sql_lock != null) {
        if (comptime !@hasDecl(@TypeOf(db.*), "applyOrderedStatementLock")) return error.UnsupportedTimelineEffect;
        if (try db.applyOrderedStatementLock(command.rows, position, lineage, worker)) |reason|
            recorded.* = reason.lockFailure() orelse return error.InvalidTimelineRecord;
        return;
    }
    if (try db.timelineRejection(position, lineage)) |reason| {
        if (reason == .intent_conflict) return error.IntentConflict;
        return reason.dagFailure();
    }
    const admission_info = visibility.RegistryApply{
        .entry = .{ .owner = current.progress.owner, .term = position.term, .index = position.index, .predecessor = current.progress.position.index },
        .vote = command.vote,
        .independent_worker = worker,
    };
    @import("../storage/server_transaction_dispatch.zig").applyRegistryTransaction(a, db, table, fence.route.group_id, command.rows, position, admission_info) catch |err| {
        // Decisions and cleanup cannot be turned into failed votes.
        const phase = command.rows.transaction.?;
        if (phase != .prepare or phase.prepare.external_activation) return err;
        const reason: visibility.Rejection = if (err == error.IntentConflict) .intent_conflict else visibility.Rejection.dagDecision(err) orelse return err;
        try db.recordTimelineRejectionWithAdmission(position, lineage, reason, .{ .worker = worker });
        if (reason == .intent_conflict) return error.IntentConflict;
        return reason.dagFailure();
    };
}

pub const Participant = struct {
    const Write = struct { key: []const u8, value: []const u8 };
    id: [16]u8,
    groups: []const u64,
    /// Present only for a roster spanning table lineages. Topology,
    /// coordinator ownership and live names never enter WAL replay.
    lineages: ?[]const [16]u8 = null,
    operation: union(enum) {
        begin: struct {
            timestamp: u64,
            created: u64,
            // Omitted on ordinary BEGIN, preserving its exact durable digest.
            retention: ?enum { session } = null,
        },
        complete: struct { seal: bool, timestamp: u64, commit: ?[16]u8 },
        purge: struct { timestamp: u64, commit: ?[16]u8, retry_cut: u64 },
        // Only the coordinator consumes votes. Other owners replay a
        // delivery derived from its durable outcome, never a local timeout.
        decision: struct {
            timestamp: u64,
            commit: ?[16]u8,
            votes: []const [16]u8,
        },
        prepare: struct {
            physical: u64,
            dependency: [16]u8,
            proposed: [16]u8,
            writes: []const Write,
            deletes: []const []const u8,
            prepared_v1: ?visibility.PreparedVoteV1 = null,
        },
    },

    fn validateAt(self: Participant, a: std.mem.Allocator, fence: *const Fence) !void {
        const index = try self.validate(a, fence.route.group_id);
        if (self.operation == .prepare) {
            if (self.operation.prepare.prepared_v1) |input| {
                if (input.guarded) |guarded| {
                    var command: Request = .{};
                    guarded.restore(&command);
                    const trigger_admission = local.sql_catalog.trigger_native_admission;
                    try trigger_admission.requireOwnerGroup(command, fence.route.group_id);
                    try trigger_admission.requireOwnerTable(command, fence.table_id);
                }
            }
        }
        const lineages = self.lineages orelse return;
        if (lineages.len != self.groups.len) return error.InvalidTimelineDecision;
        const authority = fence.statement_timeline orelse return error.MissingTimelineBaseline;
        if (!std.meta.eql(lineages[index], authority.lineage)) return error.InvalidTimelineOwner;
        var mixed = false;
        for (lineages) |lineage| {
            if (std.mem.allEqual(u8, &lineage, 0)) return error.InvalidTimelineDecision;
            if (!std.meta.eql(lineage, authority.lineage)) mixed = true;
        }
        if (!mixed) return error.InvalidTimelineDecision;
    }

    fn validate(self: Participant, a: std.mem.Allocator, group: u64) !u32 {
        if (self.groups.len == 0 or self.groups.len > 64) return error.InvalidTimelineVote;
        var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer seen.deinit(a);
        var ordinal: ?u32 = null;
        for (self.groups, 0..) |candidate, i| {
            if (candidate == 0 or (try seen.getOrPut(a, candidate)).found_existing) return error.InvalidTimelineVote;
            if (candidate == group) ordinal = @intCast(i);
        }
        switch (self.operation) {
            .purge => |p| {
                if (p.timestamp == 0 or p.timestamp >= p.retry_cut) return error.InvalidTimelineDecision;
                if (p.commit) |value| {
                    const at = std.mem.readInt(u128, &value, .big);
                    if (at == 0 or at == std.math.maxInt(u128)) return error.InvalidTimelineDecision;
                }
            },
            .complete => |c| {
                if (c.timestamp == 0 or (c.seal and ordinal != 0)) return error.InvalidTimelineDecision;
                if (c.commit) |value| {
                    const at = std.mem.readInt(u128, &value, .big);
                    if (at == 0 or at == std.math.maxInt(u128)) return error.InvalidTimelineDecision;
                }
            },
            .decision => |d| {
                const index = ordinal orelse return error.InvalidTimelineOwner;
                if (d.timestamp == 0) return error.InvalidTimelineDecision;
                const required = if (index == 0 and d.commit != null) self.groups.len else 0;
                if (d.votes.len != required) return error.IncompletePrepare;
                if (d.commit) |raw| {
                    const at = std.mem.readInt(u128, &raw, .big);
                    if (at == 0 or at == std.math.maxInt(u128)) return error.InvalidTimelineDecision;
                    var greatest: u128 = 0;
                    for (d.votes) |encoded| {
                        const vote = std.mem.readInt(u128, &encoded, .big);
                        if (vote == 0) return error.InvalidTimelineVote;
                        greatest = @max(greatest, vote);
                    }
                    if (index == 0 and greatest != at) return error.InvalidTimelineDecision;
                }
            },
            .begin => |b| {
                if (b.timestamp == 0 or b.created == 0) return error.InvalidTimelineVote;
            },
            .prepare => |p| {
                const proposed = std.mem.readInt(u128, &p.proposed, .big);
                if (p.physical == 0 or proposed == std.math.maxInt(u128) or
                    proposed < (@as(u128, p.physical) << 64) or proposed <= std.mem.readInt(u128, &p.dependency, .big) or
                    !visibility.PreparedVoteV1.hasInput(p.writes.len, p.deletes.len, p.prepared_v1))
                    return error.InvalidTimelineVote;
                var keys: Participant.KeySet = .empty;
                defer keys.deinit(a);
                for (p.writes) |row| try checkKey(&keys, a, row.key, .write);
                for (p.deletes) |key| try checkKey(&keys, a, key, .delete);
                if (p.prepared_v1) |prepared| {
                    try validatePreparedInput(a, p.writes, p.deletes, prepared, &keys);
                } else {
                    // Explicit seeds must be resolved once by the leader.
                    // Never let a malformed vote silently turn into a bare row.
                    for (p.writes) |row| if (try local.storage_db_artifact_seeds.documentHasSeedMember(a, row.value))
                        return error.InvalidTimelineVote;
                }
            },
        }
        return ordinal orelse error.InvalidTimelineOwner;
    }

    const KeyEffect = enum { write, delete, guarded };
    const KeySet = std.StringHashMapUnmanaged(KeyEffect);

    fn checkKey(keys: *KeySet, a: std.mem.Allocator, key: []const u8, kind: KeyEffect) !void {
        if (key.len == 0 or key[0] == 0) return error.InvalidTimelineVote;
        const slot = try keys.getOrPut(a, key);
        if (slot.found_existing) return error.InvalidTimelineVote;
        slot.value_ptr.* = kind;
    }

    fn validatePreparedInput(a: std.mem.Allocator, rows: anytype, deletes: []const []const u8, prepared: visibility.PreparedVoteV1, keys: *KeySet) !void {
        for (prepared.transforms) |transform| {
            if (transform.key.len == 0 or transform.key[0] == 0 or transform.operations.len == 0) return error.InvalidTimelineVote;
            // Multiple operations on one document resolve to one intent.
            try keys.put(a, transform.key, .write);
        }
        // Only a policy-bearing participant may carry a SQL reservation.
        // Check each typed guard against one matching mutation in linear
        // time. Storage still verifies the principal, purpose and policy.
        if (prepared.predicates.len > local.storage_transactions.max_read_guards_per_transaction)
            return error.TransactionTooLarge;
        for (prepared.predicates) |predicate| {
            if (predicate.key.len == 0 or predicate.key[0] == 0 or
                (predicate.expected_version == 0 and predicate.expected_content_digest != null)) return error.InvalidTimelineVote;
            if (predicate.expected_mutation_revision) |revision|
                if (revision == 0 or predicate.expected_content_digest == null) return error.InvalidTimelineVote;
            const requirement = predicate.row_policy_requirement;
            if (requirement == .native and !predicate.unique_absence) continue;
            // SQL supplies the mutation kind for both protected and
            // unprotected tables. The storage owner checks its policy gate
            // against the original principal proof when applying this vote.
            if (!prepared.hasSqlBinding()) return error.InvalidTimelineVote;
            const effect = keys.getPtr(predicate.key) orelse return error.InvalidTimelineVote;
            if (effect.* == .guarded or requirement.isDelete() != (effect.* == .delete) or
                (requirement != .native and requirement.isInsert() != predicate.unique_absence) or
                predicate.unique_absence != (predicate.expected_version == 0)) return error.InvalidTimelineVote;
            effect.* = .guarded;
        }

        // hasInput admits packet-free guards only with literal keys.
        // The statement digest already binds their complete predicate set.
        if (prepared.guarded) |proof| {
            try proof.validate();
            for (proof.trigger_receipts) |receipt| try receipt.validate(a);
        }
        const bytes = prepared.prepared_enrichments_json orelse {
            for (rows) |row| if (try local.storage_db_artifact_seeds.documentHasSeedMember(a, row.value))
                return error.InvalidTimelineVote;
            return;
        };
        if (bytes.len > max_bytes) return error.InvalidTimelineVote;
        const Packet = local.storage_db_execution_resources.PreparedEnrichments;
        const parsed = try record_reader.parseFromSlice(Packet, a, bytes, .{ .duplicate_field_behavior = .@"error" });
        defer parsed.deinit();
        const packet = parsed.value;
        if (!packet.supportedVersion() or (packet.mode == .direct) != (prepared.commit_requires == .direct_enrichments) or
            (prepared.guarded == null and (packet.graph_writes.len != 0 or packet.graph_deletes.len != 0)) or
            (packet.mode == .seeds and packet.producers.len != 0)) return error.InvalidTimelineVote;

        // The private packet cannot introduce a second primary key space
        // or duplicate an intent.
        if (packet.deletes.len != deletes.len) return error.InvalidTimelineVote;
        for (packet.deletes, deletes) |actual, expected| {
            if (!std.mem.eql(u8, actual, expected) or !keys.remove(actual)) return error.InvalidTimelineVote;
        }
        for (packet.writes) |row| {
            if (row.prepared_domain != null or row.json_null_fields.len != 0 or !keys.remove(row.key))
                return error.InvalidTimelineVote;
        }
        if (keys.count() != 0) return error.InvalidTimelineVote;

        const writes = try a.alloc(local.storage_db_selected_root.db.types.BatchWrite, rows.len);
        defer a.free(writes);
        for (writes, rows) |*dest, row| dest.* = .{ .key = row.key, .value = row.value };
        var original = Request{
            .document_version_scheme = prepared.document_version_scheme,
            .writes = writes,
            .deletes = deletes,
            .transforms = prepared.transforms,
            .predicates = prepared.predicates,
        };
        if (prepared.guarded) |guarded| guarded.restore(&original);
        if (!std.meta.eql(try Packet.requestDigest(a, original), packet.request_digest)) return error.InvalidTimelineVote;
        if (prepared.guarded != null) {
            // Restoring a packet substitutes its edge arrays. Check those
            // bytes against the same digest before storage sees them.
            original.graph_writes = packet.graph_writes;
            original.graph_deletes = packet.graph_deletes;
            if (!std.meta.eql(try Packet.requestDigest(a, original), packet.request_digest)) return error.InvalidTimelineVote;
        }
        if (packet.mode == .seeds) {
            try local.storage_db_artifact_seeds.validateSeedOnlyDocuments(a, original, packet.seed_only_documents);
        } else if (packet.seed_only_documents.len != 0) return error.InvalidTimelineVote;
    }

    // Existing PREPARE bytes are durable and their canonical digest must
    // still match. Omit the new extension entirely for literal participants.
    fn encodeBodyAlloc(self: Participant, a: std.mem.Allocator) ![]u8 {
        // A missing range-counter generation is an explicit absence proof.
        const options: std.json.Stringify.Options = .{ .emit_null_optional_fields = switch (self.operation) {
            .prepare => |vote| if (vote.prepared_v1) |input| input.guarded != null else false,
            .begin => false,
            else => true,
        } };
        if (self.lineages == null) return std.json.Stringify.valueAlloc(a, .{
            .id = self.id,
            .groups = self.groups,
            .operation = self.operation,
        }, options);
        return std.json.Stringify.valueAlloc(a, self, options);
    }

    fn digest(body: []const u8) [32]u8 {
        var result: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(body, &result, .{});
        return result;
    }

    fn parse(a: std.mem.Allocator, fence: *const Fence, hash: [32]u8, body: []const u8) !std.json.Parsed(Participant) {
        if (body.len > max_bytes or !std.meta.eql(hash, digest(body))) return error.InvalidTimelineRecord;
        const parsed = try record_reader.parseFromSlice(Participant, a, body, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
        errdefer parsed.deinit();
        try parsed.value.validateAt(a, fence);
        const canonical = try parsed.value.encodeBodyAlloc(a);
        defer a.free(canonical);
        if (!std.mem.eql(u8, body, canonical)) return error.InvalidTimelineRecord;
        return parsed;
    }

    fn applyTo(self: Participant, a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, worker: bool) !?visibility.Rejection {
        // parse() has already validated this group and the complete packet.
        const ordinal: u32 = @intCast(std.mem.indexOfScalar(u64, self.groups, fence.route.group_id) orelse return error.InvalidTimelineOwner);
        const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
        const current = try visibility.TimelineProbe.require(db, timeline.lineage);
        const ns = fence.route.identity_namespace;
        if (!current.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id })) return error.InvalidTimelineOwner;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const roster = try scratch.alloc([]const u8, self.groups.len);
        const contract = local.api_local_transaction_contract;
        for (self.groups, roster, 0..) |group, *name, i| {
            name.* = if (self.lineages) |all|
                try (contract.StatementMember{ .lineage = all[i], .group_id = group }).allocId(scratch)
            else
                try contract.participantIdForGroup(scratch, table, group);
        }
        const entry = visibility.Entry{ .owner = current.progress.owner, .term = receipt.term, .index = receipt.index, .predecessor = current.progress.position.index };
        const route = local.storage_transactions.DecisionRoute{ .ordinal = ordinal, .roster = roster };
        switch (self.operation) {
            .purge => |p| try db.purgeTimelineRetirement(self.id, p.timestamp, p.retry_cut, .{
                .independent_worker = worker,
                .entry = entry,
                .route = route,
                .commit = if (p.commit) |value| @fromBackingInt(std.mem.readInt(u128, &value, .big)) else null,
            }),
            .complete => |c| try db.acknowledgeTimelineDecision(self.id, c.timestamp, c.seal, .{
                .independent_worker = worker,
                .entry = entry,
                .route = route,
                .commit = if (c.commit) |value| @fromBackingInt(std.mem.readInt(u128, &value, .big)) else null,
            }),
            .decision => |d| {
                const votes = try scratch.alloc(local.storage_transactions.TimelineVote, d.votes.len);
                for (votes, d.votes, 0..) |*vote, encoded, i| vote.* = .{
                    .id = self.id,
                    .participant = roster[i],
                    .at = @fromBackingInt(std.mem.readInt(u128, &encoded, .big)),
                };
                try db.resolveTimelineDecision(self.id, d.timestamp, .{
                    .independent_worker = worker,
                    .fence_unstarted = ordinal != 0 and d.commit == null,
                    .entry = entry,
                    .route = route,
                    .commit = if (d.commit) |value| @fromBackingInt(std.mem.readInt(u128, &value, .big)) else null,
                    .votes = votes,
                });
            },
            .begin => |b| {
                if (comptime @hasDecl(@TypeOf(db.*), "beginReplicatedProducerWithAdmission")) {
                    _ = try db.beginReplicatedProducerWithAdmission(self.id, b.timestamp, b.created, roster, ordinal == 0, b.retention != null, receipt, null, .ordinary, worker);
                } else {
                    _ = try db.beginReplicatedTransactionAtOrderedReceipt(self.id, b.timestamp, b.created, roster, ordinal == 0, b.retention != null, receipt);
                }
            },
            .prepare => |p| {
                const writes = try scratch.alloc(local.storage_db_selected_root.db.types.TransactionWrite, p.writes.len);
                for (writes, p.writes) |*dest, row| dest.* = .{ .key = row.key, .value = row.value };
                db.prepareTimelineIntentVote(self.id, writes, p.deletes, p.prepared_v1, .{
                    .independent_worker = worker,
                    .ordinal = ordinal,
                    .roster = roster,
                    .entry = entry,
                    .assignment = .{ .physical = p.physical, .dependency = @fromBackingInt(std.mem.readInt(u128, &p.dependency, .big)), .proposed = @fromBackingInt(std.mem.readInt(u128, &p.proposed, .big)) },
                }) catch |err| {
                    // Only an admitted packet can lose its source or catalog
                    // binding here. Never turn a failed probe, a busy owner or
                    // a committed decision into a rejected prepare.
                    if (@as(anyerror, err) == error.IntentConflict) return .intent_conflict;
                    if (p.prepared_v1) |prepared| {
                        switch (@as(anyerror, err)) {
                            error.VersionConflict, error.EnrichmentSourceChanged, error.ArtifactCatalogDrift => return .version_conflict,
                            error.UniqueConstraintViolation => if (prepared.requiresUniqueAbsence()) return .unique_constraint_violation,
                            else => {},
                        }
                        // A policy may become active between admission and
                        // ordered apply. Persist the refusal before advancing
                        // the log even if the caller supplied no principal.
                        if (visibility.Rejection.policyDecision(err)) |denied| {
                            if (canRecordPolicyRefusal(prepared, denied)) return denied;
                        }
                    }
                    return err;
                };
            },
        }
        return null;
    }

    fn coordinatorEvent(self: Participant, group: u64) ?CoordinatorEvent {
        if (self.groups.len < 2 or self.groups[0] != group) return null;
        return .{ .id = self.id, .event = switch (self.operation) {
            .begin, .purge => return null,
            .prepare => .prepare,
            .decision => |decision| if (decision.commit != null) .commit else .abort,
            .complete => |ack| if (ack.seal) .seal else .retire,
        } };
    }
};

const CoordinatorEvent = struct {
    id: [16]u8,
    event: enum { prepare, commit, abort, seal, retire },

    pub fn trace(self: CoordinatorEvent, table: []const u8) void {
        if (std.c.getenv("ANTFLY_HOURLY_RETIREMENT\x00") == null) return;
        var key = std.crypto.hash.Blake3.init(.{});
        key.update(table);
        key.update(&self.id);
        var tag: [16]u8 = undefined;
        key.final(&tag);
        std.debug.print("statement_terminal id={s} event={s}\n", .{ std.fmt.bytesToHex(tag, .lower), @tagName(self.event) });
    }
};

/// A prepare fixes its reservation before replication. Unlike a plain
/// row it cannot be reordered behind an outstanding clock advance.
pub fn proposeParticipant(a: std.mem.Allocator, target: Target, before: Proof, probe: visibility.TimelineProbe, now: admission.Admission, last_index: u64, command: Participant) ![]u8 {
    if (last_index != now.completed or !try admission.admitsProposal(target.fence, before, probe.binding, probe.progress, now))
        return error.ReadUnavailable;
    if (command.operation == .prepare) {
        const p = command.operation.prepare;
        const floor = try probe.progress.propose(p.physical, @fromBackingInt(std.mem.readInt(u128, &p.dependency, .big)));
        if (std.mem.readInt(u128, &p.proposed, .big) < @backingInt(floor.proposed)) return error.InvalidTimelineVote;
    }
    return encodeParticipant(a, target, command);
}

fn canRecordPolicyRefusal(vote: visibility.PreparedVoteV1, reason: visibility.Rejection) bool {
    return vote.hasPolicy() or (vote.hasSqlBinding() and reason == .row_policy_authentication_required);
}

pub fn encodeParticipant(a: std.mem.Allocator, target: Target, command: Participant) ![]u8 {
    // Raw participant commands prove no session or policy admission.
    if (command.operation == .begin and command.operation.begin.retention != null) return error.InvalidSourceAdmission;
    if (command.operation == .prepare) if (command.operation.prepare.prepared_v1) |vote| {
        if (vote.hasSqlBinding()) return error.InvalidSourceAdmission;
    };
    if (command.operation == .decision or command.operation == .complete or command.operation == .purge) return error.InvalidTimelineDecision;
    return encodeCommand(a, target, command);
}

const Time = @FieldType(visibility.Progress, "closed");

fn encodeTime(value: Time) [16]u8 {
    return @bitCast(std.mem.nativeToBig(u128, @backingInt(value)));
}

fn rosterLineages(record: anytype) ?[]const [16]u8 {
    if (std.mem.allEqual(u8, &record.lineages[0], 0)) return null;
    return record.lineages[0..record.count];
}

/// Recovery supplies the earlier of the service's ordinary and retained
/// retry cutoffs. The reader uses authenticated, timeline-fenced group
/// reads. As with COMPLETE, append must revalidate the local proposal cut.
/// A retired coordinator is durable proof that every follower retired.
/// Only then can a subsequent absent reply prove a follower was purged.
pub const Purge = struct {
    id: [16]u8,
    here: ParticipantProbe,
    retry_cut: u64,

    pub fn collect(id: [16]u8, destination: u64, here: ParticipantProbe, retry_cut: u64, reader: anytype) !Purge {
        try here.validate(destination);
        if (here.retired == 0 or here.timestamp >= retry_cut) return error.IncompleteDelivery;
        if (here.ordinal == 0) {
            if (here.certified == 0) return error.IncompleteDelivery;
            for (here.groups[1..here.count]) |group| {
                const follower = try reader.read(group, id);
                try follower.validate(group);
                if (follower.phase != .absent) return error.IncompleteDelivery;
            }
        } else {
            const group = here.groups[0];
            const authority = try reader.read(group, id);
            try authority.validate(group);
            if (authority.certified == 0 or authority.retired == 0) return error.IncompleteDelivery;
            if (authority.ordinal != 0 or authority.phase != here.phase or authority.timestamp != here.timestamp or
                !std.meta.eql(authority.logical, here.logical) or authority.count != here.count or
                !authority.sameRoster(&here)) return error.InvalidTimelineDecision;
        }
        return .{ .id = id, .here = here, .retry_cut = retry_cut };
    }

    pub fn encode(self: *const Purge, a: std.mem.Allocator, target: Target, observed: ParticipantProbe) ![]u8 {
        try observed.validate(target.fence.route.group_id);
        if (!std.meta.eql(observed, self.here) or observed.retired == 0) return error.InvalidTimelineDecision;
        return encodeCommand(a, target, .{ .id = self.id, .groups = observed.groups[0..observed.count], .lineages = rosterLineages(&observed), .operation = .{ .purge = .{
            .timestamp = observed.timestamp,
            .commit = if (observed.phase == .committed) observed.logical else null,
            .retry_cut = self.retry_cut,
        } } });
    }
};

fn encodeCommand(a: std.mem.Allocator, target: Target, command: Participant) ![]u8 {
    try target.validate();
    try command.validateAt(a, target.fence);
    const body = try command.encodeBodyAlloc(a);
    defer a.free(body);
    if (body.len > max_bytes) return error.InvalidReplicatedBatch;
    return encodeBody(a, target, try Stamp.encode(target.fence, .{ .participant = Participant.digest(body) }), body, null);
}

fn encodeBody(a: std.mem.Allocator, target: Target, header: Stamp.Bytes, body: []const u8, action: ?visibility.SealAction) ![]u8 {
    return encodeBodyAt(a, target, header, body, action, null);
}

fn encodeBodyAt(a: std.mem.Allocator, target: Target, header: Stamp.Bytes, body: []const u8, action: ?visibility.SealAction, control_generation: ?u64) ![]u8 {
    try target.validate();
    const descriptor = try Wire.routeDescriptor(a, target);
    defer a.free(descriptor);
    var wire = Wire.init(target, header, descriptor, body);
    wire.catalog.control_generation = control_generation;
    const options = std.json.Stringify.Options{ .emit_null_optional_fields = true };
    const bytes = if (action) |control| switch (control) {
        .freeze => try std.json.Stringify.valueAlloc(a, FreezeWire{ .statement_freeze = wire }, options),
        .release => try std.json.Stringify.valueAlloc(a, ReleaseWire{ .statement_release = wire }, options),
    } else try std.json.Stringify.valueAlloc(a, wire, options);
    errdefer a.free(bytes);
    if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
    return bytes;
}

pub fn applyParticipant(a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8) !void {
    return applyParticipantWithAdmission(a, db, table, fence, receipt, stamp, body, false);
}

pub fn applyParticipantWithAdmission(a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8, worker: bool) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .participant) return error.UnsupportedTimelineEffect;
    const parsed = try Participant.parse(a, fence, payload.participant, body);
    defer parsed.deinit();
    if (parsed.value.operation != .prepare) {
        const rejection = parsed.value.applyTo(a, db, table, fence, receipt, worker) catch |err| {
            if (err == error.IntentConflict) return error.InvalidTimelineDecision;
            return err;
        };
        if (rejection != null) return error.InvalidTimelineDecision;
        return;
    }
    const lineage = (fence.statement_timeline orelse return error.MissingTimelineBaseline).lineage;
    // The terminal error may escape only after the no-effect marker, head
    // and ordered receipt have been written in a single storage batch.
    const reason = try db.timelineRejection(receipt, lineage) orelse record: {
        const rejected = try parsed.value.applyTo(a, db, table, fence, receipt, worker) orelse return;
        try db.recordTimelineRejectionWithAdmission(receipt, lineage, rejected, .{ .worker = worker });
        break :record rejected;
    };
    switch (reason) {
        .intent_conflict => return error.IntentConflict,
        .version_conflict => {
            if (parsed.value.operation.prepare.prepared_v1 == null) return error.InvalidTimelineRecord;
            return error.TimelineVersionConflict;
        },
        .unique_constraint_violation => {
            const prepared = parsed.value.operation.prepare.prepared_v1 orelse return error.InvalidTimelineRecord;
            if (!prepared.requiresUniqueAbsence()) return error.InvalidTimelineRecord;
            return error.TimelineUniqueConstraintViolation;
        },
        else => {
            const prepared = parsed.value.operation.prepare.prepared_v1 orelse return error.InvalidTimelineRecord;
            if (!canRecordPolicyRefusal(prepared, reason)) return error.InvalidTimelineRecord;
            return reason.policyFailure();
        },
    }
}

pub fn applyMutation(db: anytype, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, rows: ?Request, bypass: bool) !void {
    _ = try applyMutationWithAdmission(db, fence, receipt, stamp, rows, bypass, .{});
}

pub fn applyMutationWithAdmission(db: anytype, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, rows: ?Request, bypass: bool, order: local.storage_db_types.mutation_admission.Ordered) !?[16]u8 {
    try checkOwner(fence, rows);
    if (order.client != null and rows != null and visibility.ArtifactEffect.isControl(rows.?))
        return error.InvalidReplicatedBatch;
    // Catalog and DAG controls consume their own durable, typed rejections.
    if (rows == null or rows.?.artifact_catalog != null or rows.?.dag_source_fence != null)
        return Stamp.applyWithAdmission(db, fence, receipt, stamp, rows, bypass, order);
    const lineage = (fence.statement_timeline orelse return error.MissingTimelineBaseline).lineage;
    const frozen = rows.?.prepared_enrichments_json != null;
    if (try db.timelineRejection(receipt, lineage)) |reason| switch (reason) {
        .intent_conflict => return error.IntentConflict,
        .version_conflict => return if (frozen) error.TimelineVersionConflict else error.InvalidTimelineRecord,
        .topology_busy => return error.TimelineTopologyBusy,
        .history_full => return if (canRejectHistory(rows.?)) error.TimelineHistoryFull else error.InvalidTimelineRecord,
        else => return error.InvalidTimelineRecord,
    };
    return Stamp.applyWithAdmission(db, fence, receipt, stamp, rows, bypass, order) catch |err| {
        // History admission runs inside the primary transaction. Its
        // bounded consumer floor cannot move until later ordered controls
        // apply. Record the no-effect decision before reporting pressure.
        // Never convert a disk failure or an unknown commit into a refusal.
        const rejected: visibility.Rejection = switch (err) {
            error.IntentConflict => .intent_conflict,
            error.StalePreparedTimelineVote => if (frozen) .version_conflict else return err,
            error.TimelineTopologyBusy => .topology_busy,
            error.HistoryFull => if (canRejectHistory(rows.?)) .history_full else return err,
            else => return err,
        };
        try db.recordTimelineRejectionWithAdmission(receipt, lineage, rejected, order);
        return switch (rejected) {
            .version_conflict => error.TimelineVersionConflict,
            .intent_conflict => error.IntentConflict,
            .topology_busy => error.TimelineTopologyBusy,
            .history_full => error.TimelineHistoryFull,
            else => unreachable,
        };
    };
}

// Only standalone effects of ordinary rows qualify. Participant decisions,
// frozen postimages and internal writes have their own outcome contracts.
pub fn canRejectHistory(rows: Request) bool {
    return rows.source_producer == .ordinary and rows.hasOnlyOrdinaryDocumentEffects();
}

/// Replicated logical identity only. Each follower resolves its own
/// physical incarnation under the descriptor lease at the applied index.
pub const SealCommand = struct {
    action: visibility.SealAction,
    prior_cut: [32]u8,
    predecessor: local.storage_db_apply_receipts.OrderedApplyReceipt,
    seal: visibility.SourceSeal,
    // A merge parent attests an actual donor image. It cannot use the
    // delta receipt of a split destination.
    merge: bool = false,
    split: ?struct {
        transition_id: u64,
        attempt_epoch: u64,
        destination_group_id: u64,
        delta_sequence: u64,
        destination_bounds: [32]u8,
    } = null,

    /// The signed proof and the proposed control must cover the same
    /// original interval, even on the owner whose raw range has shrunk.
    /// The caller supplies the drained native head under a metadata fence.
    pub fn forSplit(plan: *const @import("../metadata/storage/statement_activation.zig").Split.Prepared, group: u64, sequence: u64, point: visibility.Progress, action: visibility.SealAction) !SealCommand {
        return forMountedSplit(plan, group, sequence, point, action, null);
    }

    pub fn forMountedSplit(plan: *const @import("../metadata/storage/statement_activation.zig").Split.Prepared, group: u64, sequence: u64, point: visibility.Progress, action: visibility.SealAction, release_root: ?u128) !SealCommand {
        return forParent(plan, group, sequence, null, point, action, release_root);
    }

    pub fn forParent(plan: *const @import("../metadata/storage/statement_activation.zig").Split.Prepared, group: u64, sequence: u64, donor_copy: ?[32]u8, point: visibility.Progress, action: visibility.SealAction, release_root: ?u128) !SealCommand {
        const split = @import("../metadata/storage/statement_activation.zig").Split;
        const parent = for (plan.prior.ranges) |r| {
            if (r.group == group) break r;
        } else return error.InvalidTimelineOwner;
        var local_parent = parent;
        if (release_root) |root| {
            if (action != .release or root == 0) return error.InvalidTimelineOwner;
            local_parent.primary_root = root;
        }
        if (!std.meta.eql(point.owner.lineage, (try plan.prior.timeline()).lineage) or
            !std.meta.eql(point.owner.incarnation, try local_parent.domain(plan.prior.table))) return error.InvalidTimelineOwner;
        const merging = plan.kind == .merge and (plan.source == group or plan.destination == group);
        if ((merging and action == .freeze) != (donor_copy != null)) return error.InvalidTimelineOwner;
        const expected = if (donor_copy) |copy|
            try split.Frozen.mergeSeal(plan, parent, sequence, copy)
        else if (merging) release: {
            // The rollback grant fences this plan. Use the exact ordered
            // receipt even if the donor or its leader is no longer available.
            const held = point.seal orelse return error.InvalidTimelineOwner;
            if (!std.meta.eql(held.plan, plan.plan) or !std.meta.eql(held.bounds, parent.bounds))
                return error.InvalidTimelineOwner;
            break :release held;
        } else try split.Frozen.expectedSeal(plan, parent, sequence);
        switch (action) {
            .freeze => if (point.seal) |held| {
                if (!expected.finishesDrain(held) or group != plan.source or !merging) return error.TimelineSealed;
            },
            .release => if (!std.meta.eql(point.seal orelse return error.InvalidTimelineOwner, expected)) return error.InvalidTimelineOwner,
        }
        const command = SealCommand{
            .prior_cut = plan.prior_cut,
            .predecessor = point.position,
            .action = action,
            .seal = expected,
            .merge = merging,
            .split = if (plan.kind == .split and group == plan.source) .{
                .transition_id = plan.transition,
                .attempt_epoch = plan.attempt,
                .destination_group_id = plan.destination,
                .delta_sequence = sequence,
                .destination_bounds = plan.destination_bounds,
            } else null,
        };
        try command.validate(group);
        return command;
    }

    fn validate(self: SealCommand, group: u64) !void {
        try self.seal.validate();
        if (self.predecessor.term == 0 or self.predecessor.index == 0 or std.mem.allEqual(u8, &self.prior_cut, 0))
            return error.InvalidTimelineRecord;
        if (self.seal.drain) |cut| {
            if (!self.merge or cut.receiver == group) return error.InvalidTimelineRecord;
        }
        if (self.merge) {
            if (self.split != null or std.mem.allEqual(u8, &self.seal.copy, 0)) return error.InvalidTimelineRecord;
            return;
        }
        const expected = if (self.split) |cut| try visibility.SourceSeal.splitCopy(cut.destination_bounds, .{
            .marker = .{ .transition_id = cut.transition_id, .attempt_epoch = cut.attempt_epoch, .source_group_id = group, .destination_group_id = cut.destination_group_id, .bootstrap_complete = true },
            .sequence = cut.delta_sequence,
        }) else @as([32]u8, @splat(0));
        if (!std.meta.eql(self.seal.copy, expected)) return error.InvalidTimelineRecord;
    }

    pub fn encode(self: SealCommand, a: std.mem.Allocator, target: Target) ![]u8 {
        try target.validate();
        try self.validate(target.fence.route.group_id);
        const body = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(body);
        return encodeBody(a, target, try Stamp.encode(target.fence, .{ .seal = Participant.digest(body) }), body, self.action);
    }

    fn parse(a: std.mem.Allocator, fence: *const Fence, digest: [32]u8, body: []const u8) !SealCommand {
        if (body.len > 4096 or !std.meta.eql(Participant.digest(body), digest)) return error.InvalidTimelineRecord;
        const command = try record_reader.parseFromSlice(SealCommand, a, body, .{});
        defer command.deinit();
        try command.value.validate(fence.route.group_id);
        return command.value;
    }
};

pub fn applySeal(a: std.mem.Allocator, db: anytype, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .seal) return error.InvalidTimelineRecord;
    const cmd = try SealCommand.parse(a, fence, payload.seal, body);
    const ns = fence.route.identity_namespace;
    const binding = db.statementBinding();
    if (!binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id })) return error.InvalidTimelineOwner;
    if (cmd.predecessor.term > receipt.term or cmd.predecessor.index >= receipt.index) return error.InvalidTimelinePosition;
    _ = try db.applyOrderedTimelineSeal(.{
        .owner = .{ .lineage = fence.statement_timeline.?.lineage, .incarnation = binding.domain() orelse return error.InvalidTimelineOwner },
        .term = receipt.term,
        .index = receipt.index,
        .predecessor = cmd.predecessor.index,
    }, cmd.predecessor.term, cmd.action, cmd.seal);
}

/// Only backup commands may arrive through the ordinary routed transport.
pub fn validateBackup(req: Request, route: *const Fence) !void {
    const control = req.relational_topology orelse return error.InvalidBatchRequest;
    if (control.fence.role != .backup_snapshot) return error.InvalidBatchRequest;
    try validateTopology(req, route);
}

pub fn validateTopology(req: Request, route: *const Fence) !void {
    try excludeMergeInputs(req);
    try TopologyControl.topology.validateTimelineTopologyBatch(req);
    try validateTopologyOwner(req, route);
}

pub fn validateSqlPredecessor(req: Request, route: *const Fence) !void {
    try excludeMergeInputs(req);
    try TopologyControl.topology.validateSqlPredecessorBatch(req);
    try validateTopologyOwner(req, route);
}

fn validateTopologyOwner(req: Request, route: *const Fence) !void {
    const owner = req.relational_topology.?.fence;
    const ns = route.route.identity_namespace;
    if (owner.owner_group_id != route.route.group_id or
        !owner.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }))
        return error.InvalidTimelineOwner;
}

// Isolated topology controls share one non-row stamp. Its digest binds
// the owner fence and all command-specific proof fields.
const TopologyControl = struct {
    const topology = local.storage_db_relational_integrity_topology_contract;
    fence: topology.Fence,
    action: @FieldType(topology.Command, "action"),
    generation_handoff: @FieldType(topology.Command, "generation_handoff") = null,
    generation_handoff_seal: @FieldType(topology.Command, "generation_handoff_seal") = null,
    graph_retirement: @FieldType(topology.Command, "graph_retirement") = null,
    retirement: ?struct {
        sql_drop_control: bool,
        document_schema_digest: [32]u8,
    } = null,

    fn request(self: @This(), route: *const Fence) !Request {
        var command = topology.Command{
            .fence = self.fence,
            .action = self.action,
            .generation_handoff = self.generation_handoff,
            .generation_handoff_seal = self.generation_handoff_seal,
            .graph_retirement = self.graph_retirement,
        };
        if (self.retirement) |proof| {
            command.sql_drop_control = proof.sql_drop_control;
            command.document_schema_digest = proof.document_schema_digest;
        }
        const req = Request{ .relational_topology = command };
        try validateTopology(req, route);
        return req;
    }

    fn requireSchema(req: Request, schema: []const u8) !void {
        if (req.relational_topology.?.document_schema_digest) |expected| {
            var actual: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(schema, &actual, .{});
            if (!std.meta.eql(actual, expected)) return error.IntegrityCatalogChanged;
        }
    }

    fn encode(self: @This(), a: std.mem.Allocator, target: Target) ![]u8 {
        try target.validate();
        try requireSchema(try self.request(target.fence), target.descriptor.schema_json);
        const body = try std.json.Stringify.valueAlloc(a, self, .{ .emit_null_optional_fields = false });
        defer a.free(body);
        return encodeBody(a, target, try Stamp.encode(target.fence, .{ .topology = Participant.digest(body) }), body, null);
    }

    fn parse(a: std.mem.Allocator, route: *const Fence, expected: [32]u8, body: []const u8) !Request {
        if (body.len > 4096 or !std.meta.eql(Participant.digest(body), expected)) return error.InvalidTimelineRecord;
        const control = try record_reader.parseFromSlice(@This(), a, body, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" });
        defer control.deinit();
        return control.value.request(route);
    }
};

const control_batch = @import("raft_batch.zig");

/// Keep the original control's protocol floor, root and typed outcome. The
/// outer envelope binds its bytes to the same route and lineage as row work.
pub fn encodeOwnerControl(a: std.mem.Allocator, target: Target, body: []const u8) ![]u8 {
    const digest = Participant.digest(body);
    const observed = target.mountedDescriptor();
    var control = try parseOwnerControl(a, target.table, target.fence, observed, digest, body);
    defer control.deinit();
    const origin = if (observed.lsm_root_generation == target.descriptor.lsm_root_generation) null else target.mount_generation;
    return encodeBodyAt(a, target, try Stamp.encode(target.fence, .{ .owner_control = digest }), body, null, origin);
}

fn parseOwnerControl(a: std.mem.Allocator, table: []const u8, fence: *const Fence, descriptor: ?Descriptor, digest: [32]u8, body: []const u8) !control_batch.OwnedControl {
    if (body.len > max_bytes or !std.meta.eql(Participant.digest(body), digest)) return error.InvalidTimelineRecord;
    var control = try control_batch.decodeOwnerControl(a, body);
    errdefer control.deinit();
    switch (control) {
        inline else => |owned, tag| {
            const entry = owned.value();
            // The legacy decoder accepts older history records during replay.
            // A stamped entry must always satisfy the current command protocol.
            try entry.validate();
            if (!std.mem.eql(u8, table, entry.table)) return error.InvalidTimelineOwner;
            try (Target{ .table = table, .fence = fence, .descriptor = entry.storage_owner }).validate();
            if (descriptor) |expected| {
                const actual = try std.json.Stringify.valueAlloc(a, entry.storage_owner, .{});
                defer a.free(actual);
                const wanted = try std.json.Stringify.valueAlloc(a, expected, .{});
                defer a.free(wanted);
                if (!std.mem.eql(u8, actual, wanted)) return error.InvalidTimelineOwner;
            }
            if (comptime tag != .history_control) {
                var owner = entry.source_owner;
                // Cleanup may name the previous topology epoch, never a
                // different root or metadata incarnation.
                if (comptime tag == .source_retirement) owner.topology_epoch = fence.topology_epoch;
                if (comptime tag == .source_plan) {
                    if (entry.source_plan.action == .fence or entry.source_plan.action == .reclaim) owner.topology_epoch = fence.topology_epoch;
                }
                try @import("../api/source_owner_scope.zig").requireFence(owner, fence.*);
                if (owner.root_generation != entry.storage_owner.lsm_root_generation) return error.InvalidTimelineOwner;
            }
        },
    }
    return control;
}

pub fn applyOwnerControl(a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8, bypass: bool) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .owner_control) return error.UnsupportedTimelineEffect;
    var control = try parseOwnerControl(a, table, fence, null, payload.owner_control, body);
    defer control.deinit();
    const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
    // Deterministic rejection is itself an ordered outcome. Callers recover
    // the typed result by receipt after apply, including after a restart.
    switch (control) {
        .history_control => |entry| _ = try db.applyOrderedHistoryConsumerControlAt(entry.value().history_control.command, receipt, bypass, timeline.lineage),
        .source_scope_control => |entry| _ = try db.applyOrderedSourceScopeControlAt(entry.value().source_scope_control, receipt, bypass, timeline.lineage),
        .source_plan => |entry| {
            var plan = try local.storage_source_plan_wire.fromCommand(a, entry.value().source_plan);
            defer plan.deinit();
            _ = try db.applyOrderedSourcePlanControlAt(plan.request, receipt, bypass, timeline.lineage);
        },
        .source_retirement => |entry| _ = try db.applyOrderedSourceRetirementAt(entry.value().source_retirement, receipt, bypass, timeline.lineage),
        .source_producer_closure => |entry| _ = try db.applyOrderedSourceProducerClosureAt(entry.value().source_owner, receipt, bypass, timeline.lineage),
    }
}

pub fn applyTopology(a: std.mem.Allocator, db: anytype, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8, bypass: bool) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .topology) return error.UnsupportedTimelineEffect;
    const req = try TopologyControl.parse(a, fence, payload.topology, body);
    const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
    db.applyOrderedTimelineTopology(req, receipt, timeline.lineage, bypass) catch |err| {
        // A delayed cancel cannot revoke a sealed handoff. Use the same
        // ordered rejection as any other terminal topology reservation.
        const control = req.relational_topology.?;
        if (control.fence.role == .rewrite_source and err == error.StorageBusy)
            return error.RaftApplyWriterUnavailable;
        if (control.fence.role == .rewrite_source and control.action == .cancel and
            (err == error.GenerationHandoffSealed or err == error.IntegrityTopologyCutoverRequired))
            return error.IntegrityTopologyCompleted;
        return err;
    };
}

/// Only the native receiver can install or discard this copy. The ordered
/// envelope keeps copied rows out of the user projector and changefeed.
pub const MergeCopy = struct {
    const types = local.storage_db_selected_root.db.types;
    const Position = local.storage_db_apply_receipts.OrderedApplyReceipt;
    const Document = local.storage_db_merge_contract.TimelineDocument;
    const Vector = local.storage_db_merge_contract.TimelineVector;
    const Timestamp = local.storage_db_merge_contract.TimelineTimestamp;
    const max_rows = Document.max_rows;
    const page_bytes = Document.max_bytes;
    const max_body = Document.max_row_bytes;
    const Envelope = struct { statement_merge_copy: Wire };

    pub const Prefix = struct {
        predecessor: Position,
        bounds: [32]u8,
        last: [16]u8,
        closed: [16]u8,

        /// A concurrent receiver write can win the next slot. A missing
        /// predecessor, backwards term or a future claim is never a retry.
        pub fn current(self: Prefix, previous: Position, incoming: Position) !bool {
            if (self.predecessor.index == 0 or self.predecessor.term == 0 or
                self.predecessor.index > previous.index or self.predecessor.term > previous.term or
                previous.index >= incoming.index or previous.term > incoming.term or
                (self.predecessor.index == previous.index and self.predecessor.term != previous.term))
                return error.InvalidTimelinePosition;
            return self.predecessor.index == previous.index;
        }
    };

    // Bounds are binary and document values are exact JSON byte strings.
    // Never parse and reserialize numbers or expand an arbitrary BatchRequest.
    const Control = struct {
        kind: types.MergeReplicationCheckpoint.Kind,
        base_start: []const u8,
        base_end: []const u8,
        merged_start: []const u8,
        merged_end: []const u8,
        donor: @FieldType(types.MergeReplicationContext, "identity_namespace"),
        donor_index: u64,
        donor_copy: [32]u8,
        version_floor: u64,
        sibling_domain: ?[16]u8 = null,
    };
    const Effect = union(enum) {
        checkpoint: Control,
        ledger: struct { checkpoint: Control, page: []const u8 },
        writes: []const Document,
        deletes: []const []const u8,
    };

    prefix: Prefix,
    context: types.MergeReplicationContext,
    timestamp_ns: u64,
    scheme: @FieldType(Request, "document_version_scheme"),
    producer: @FieldType(Request, "source_producer"),
    effect: Effect,

    pub fn encode(a: std.mem.Allocator, target: Target, prior: visibility.Progress, bounds: [32]u8, req: Request) ![]u8 {
        return encodeBatch(a, target, prior, bounds, req, &.{});
    }

    pub fn encodeDocuments(a: std.mem.Allocator, target: Target, prior: visibility.Progress, bounds: [32]u8, req: Request, rows: []const Document) ![]u8 {
        if (rows.len == 0) return error.InvalidReplicatedBatch;
        return encodeBatch(a, target, prior, bounds, req, rows);
    }

    fn bindDocuments(arena: std.mem.Allocator, req: *Request, rows: []const Document) !void {
        if (rows.len == 0 or rows.len > max_rows) return error.InvalidReplicatedBatch;
        const writes = try arena.alloc(types.BatchWrite, rows.len);
        const timestamps = try arena.alloc(?Timestamp, rows.len);
        var vectors: usize = 0;
        const aligned = try arena.alloc([]const Vector, rows.len);
        for (rows, writes, timestamps, aligned) |row, *write, *at, *sidecars| {
            vectors +|= row.vectors.len;
            if (vectors > Document.max_vectors) return error.InvalidReplicatedBatch;
            try row.validateVectors(arena);
            write.* = .{ .key = row.key, .value = row.value };
            at.* = row.timestamp;
            sidecars.* = row.vectors;
        }
        req.writes = writes;
        req.timeline_merge_timestamps = timestamps;
        if (vectors != 0) req.timeline_merge_vectors = aligned;
    }

    fn encodeBatch(a: std.mem.Allocator, target: Target, prior: visibility.Progress, bounds: [32]u8, base: Request, rows: []const Document) ![]u8 {
        try target.validate();
        const timeline = target.fence.statement_timeline orelse return error.MissingTimelineBaseline;
        if (prior.seal != null) return error.TimelineSealed;
        if (!std.meta.eql(prior.owner.lineage, timeline.lineage) or std.mem.allEqual(u8, &prior.owner.incarnation, 0))
            return error.InvalidTimelineOwner;
        // Only the checked donor documents can supply timestamps and vectors.
        if (base.writes.len != 0) return error.InvalidBatchRequest;
        try excludeMergeInputs(base);
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const arena = scratch.allocator();
        const req = try arena.create(Request);
        req.* = base;
        if (rows.len != 0) try bindDocuments(arena, req, rows);
        try req.requireTimelineMerge();
        const effect: Effect = if (req.merge_checkpoint) |cp| blk: {
            if (cp.timeline_sibling_domain) |domain| {
                if (std.meta.eql(domain, prior.owner.incarnation)) return error.InvalidTimelineOwner;
            }
            const control = Control{
                .kind = cp.kind,
                .base_start = cp.receiver_base_start,
                .base_end = cp.receiver_base_end,
                .merged_start = cp.merged_start,
                .merged_end = cp.merged_end,
                .donor = cp.page_source.?.namespace,
                .donor_index = cp.page_source.?.applied_index,
                .donor_copy = cp.page_source.?.pin_digest,
                .version_floor = cp.timeline_version_floor,
                .sibling_domain = cp.timeline_sibling_domain,
            };
            if (cp.timeline_dag_page) |page| break :blk .{ .ledger = .{ .checkpoint = control, .page = page } };
            break :blk .{ .checkpoint = control };
        } else if (rows.len == 0) .{ .deletes = req.deletes } else .{ .writes = rows };
        const cmd = MergeCopy{
            .prefix = .{ .predecessor = prior.position, .bounds = bounds, .last = encodeTime(prior.last), .closed = encodeTime(prior.closed) },
            .context = req.merge_replication.?,
            .timestamp_ns = req.timestamp_ns,
            .scheme = req.document_version_scheme,
            .producer = req.source_producer,
            .effect = effect,
        };
        _ = try cmd.request(arena, target.fence);
        const body = try std.json.Stringify.valueAlloc(arena, cmd, .{});
        if (body.len > max_body) return error.InvalidReplicatedBatch;
        const header = try Stamp.encode(target.fence, .{ .merge_copy = Participant.digest(body) });
        const wire = Wire.init(target, header, try Wire.routeDescriptor(arena, target), body);
        const bytes = try std.json.Stringify.valueAlloc(a, Envelope{ .statement_merge_copy = wire }, .{ .emit_null_optional_fields = true });
        errdefer a.free(bytes);
        if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
        return bytes;
    }

    fn request(self: *const MergeCopy, arena: std.mem.Allocator, fence: *const Fence) !*Request {
        const ns = fence.route.identity_namespace;
        if (self.context.receiver_group_id != fence.route.group_id or
            !self.context.identity_namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }) or
            std.mem.allEqual(u8, &self.prefix.bounds, 0)) return error.InvalidTimelineOwner;
        if (self.prefix.predecessor.term == 0 or self.prefix.predecessor.index == 0) return error.InvalidTimelinePosition;
        for ([_][16]u8{ self.prefix.last, self.prefix.closed }) |instant|
            if (std.mem.allEqual(u8, &instant, 0) or std.mem.allEqual(u8, &instant, 0xff)) return error.InvalidTimelineRecord;
        const req = try arena.create(Request);
        req.* = .{
            .sync_level = .write,
            .timestamp_ns = self.timestamp_ns,
            .source_producer = self.producer,
            .document_version_scheme = self.scheme,
            .merge_replication = self.context,
        };
        var size: usize = 0;
        switch (self.effect) {
            .checkpoint, .ledger => {
                const cp = if (self.effect == .ledger) self.effect.ledger.checkpoint else self.effect.checkpoint;
                if (!std.meta.eql(self.prefix.bounds, local.storage_statement_read_fence.RankedRead.rangeDigest(cp.base_start, cp.base_end)))
                    return error.InvalidTimelineOwner;
                size = cp.base_start.len +| cp.base_end.len +| cp.merged_start.len +| cp.merged_end.len;
                req.merge_checkpoint = .{
                    .kind = cp.kind,
                    .copy_attempt = self.context.copy_attempt,
                    .transition_id = self.context.transition_id,
                    .donor_group_id = self.context.donor_group_id,
                    .receiver_group_id = self.context.receiver_group_id,
                    .receiver_base_start = cp.base_start,
                    .receiver_base_end = cp.base_end,
                    .merged_start = cp.merged_start,
                    .merged_end = cp.merged_end,
                    .bootstrap_applied_index = if (cp.kind == .bootstrap_complete) cp.donor_index else 0,
                    .timeline_version_floor = cp.version_floor,
                    .timeline_sibling_domain = cp.sibling_domain,
                    .timeline_dag_page = if (self.effect == .ledger) self.effect.ledger.page else null,
                    .page_source = .{ .namespace = cp.donor, .applied_index = cp.donor_index, .pin_digest = cp.donor_copy },
                    .page_receiver_namespace = self.context.identity_namespace,
                };
            },
            .writes => |rows| {
                try bindDocuments(arena, req, rows);
                for (rows) |row| {
                    size +|= row.transferSize();
                    if (size > max_body or !try std.json.validate(arena, row.value)) return error.InvalidReplicatedBatch;
                }
            },
            .deletes => |keys| {
                if (keys.len == 0 or keys.len > max_rows) return error.InvalidReplicatedBatch;
                for (keys, 0..) |key, i| {
                    size +|= key.len;
                    if (i > 0 and !std.mem.lessThan(u8, keys[i - 1], key)) return error.InvalidReplicatedBatch;
                }
                req.deletes = keys;
            },
        }
        // The bounded scanner allows a single oversize document to progress.
        if (size > max_body or (size > page_bytes and req.writes.len + req.deletes.len != 1))
            return error.InvalidReplicatedBatch;
        try req.requireTimelineMerge();
        return req;
    }

    fn parse(arena: std.mem.Allocator, fence: *const Fence, digest: [32]u8, body: []const u8) !struct { prefix: Prefix, request: *const Request } {
        if (body.len == 0 or body.len > max_body or !std.meta.eql(Participant.digest(body), digest)) return error.InvalidTimelineRecord;
        const cmd = try record_reader.parseFromSliceLeaky(MergeCopy, arena, body, .{ .duplicate_field_behavior = .@"error", .ignore_unknown_fields = false });
        const req = try cmd.request(arena, fence);
        const canonical = try std.json.Stringify.valueAlloc(arena, cmd, .{});
        if (!std.mem.eql(u8, canonical, body)) return error.InvalidTimelineRecord;
        return .{ .prefix = cmd.prefix, .request = req };
    }
};

pub fn isMergeCopy(data: []const u8) bool {
    return std.mem.startsWith(u8, data, "{\"statement_merge_copy\":");
}

pub fn applyMergeCopy(a: std.mem.Allocator, db: anytype, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8, bypass: bool, worker: bool) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .merge_copy) return error.UnsupportedTimelineEffect;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const parsed = try MergeCopy.parse(scratch.allocator(), fence, payload.merge_copy, body);
    const expected = parsed.prefix;
    const lineage = fence.statement_timeline.?.lineage;
    const mounted = try db.probeMountedTimeline(lineage, expected.bounds) orelse return error.RaftApplyWriterUnavailable;
    const prior = mounted.progress;
    if (!mounted.binding.namespace.eql(parsed.request.merge_replication.?.identity_namespace) or
        !std.meta.eql(prior.owner.incarnation, mounted.binding.domain() orelse return error.InvalidTimelineOwner) or
        !std.meta.eql(prior.owner.lineage, lineage)) return error.InvalidTimelineOwner;
    // Data Raft has already verified the exact stored entry. A leading
    // primary can cover a replay even after completion or a later release.
    if (try local.storage_db_apply_receipts.orderedApplyDisposition(prior.position, receipt) == .already_applied) {
        if (try db.timelineRejection(receipt, lineage)) |reason| {
            if (reason != .version_conflict) return error.InvalidTimelineRecord;
            return error.TimelineVersionConflict;
        }
        return;
    }
    if (prior.seal != null) return error.TimelineSealed;
    if (try expected.current(prior.position, receipt)) {
        if (!std.meta.eql(expected.last, encodeTime(prior.last)) or !std.meta.eql(expected.closed, encodeTime(prior.closed)))
            return error.InvalidTimelineRecord;
        const assigned = db.applyOrderedTimelineMutationWithAdmission(parsed.request.*, receipt, .{ .lineage = lineage, .physical = parsed.request.timestamp_ns }, bypass, .{ .worker = worker }) catch |err| switch (err) {
            error.MergeCopyFenced, error.TimelineDrainRequired => {
                try db.recordTimelineRejectionWithAdmission(receipt, lineage, .version_conflict, .{ .worker = worker });
                return error.TimelineVersionConflict;
            },
            else => return err,
        };
        if (assigned != null) return error.InvalidTimelinePosition;
        return;
    }
    // Another receiver mutation won the slot. Persist a retryable rejection
    // with its position, preserving both visibility clocks on every replica.
    try db.recordTimelineRejectionWithAdmission(receipt, lineage, .version_conflict, .{ .worker = worker });
    return error.TimelineVersionConflict;
}

pub const Owned = struct {
    client_receipt: ?local.storage_db_types.ClientReceipt = null,
    catalog: Wire.Catalog = .{ .revision = 0, .schema_json = "", .indexes_json = "" },
    source: ?SourceControl = null,
    seal: ?SealCommand = null,
    seal_body: ?[]u8 = null,
    // A validated control can lose its admission epoch while queued in Raft.
    // Only deterministic fence decisions may advance the no-effect checkpoint.
    control_rejection: ?(error{ HistoryFull, IntegrityTopologyBusy, IntegrityTopologyChanged, IntegrityTopologyFenceMissing, IntegrityTopologyCompleted, IntegrityCatalogChanged, ArtifactCatalogEpochChanged, ArtifactCatalogScopeChanged, InvalidArtifactCatalogCommand } || @import("../api/dag_errors.zig").Error || visibility.Rejection.PolicyRejection || sql_locks.Rejection || error{UniqueConstraintViolation}) = null,
    topology_body: ?[]u8 = null,
    owner_control_body: ?[]u8 = null,
    permits_history_drain: bool = false,
    merge_copy: ?MergeCopy.Prefix = null,
    merge_copy_body: ?[]u8 = null,
    participant_body: ?[]u8 = null,
    // Keep decisions distinct from metadata for projection invalidation.
    participant_effect: enum { none, metadata_only, frozen_prepare, decision } = .none,
    registry: bool = false,
    registry_lock: bool = false,
    operation_tag: []const u8 = "statement",
    // The validated decision is also the lower bound to request from
    // other ranges. Never reconstruct it from the local receipt or clock.
    participant_commit: ?[16]u8 = null,
    // Assigned by ordered storage apply, never decoded from a request.
    applied_row_commit: ?[16]u8 = null,
    // Observed only at the storage boundary, never read from the command.
    ordered_intent_rejection: bool = false,
    closes_frontier: bool = false,

    coordinator_event: if (trace_enabled) ?CoordinatorEvent else void = if (trace_enabled) null else {},
    stamp: Stamp.Bytes,
    // Row decoders own large relational, policy and graph payloads. Keep that
    // storage out of the control envelope and the replicated apply stack.
    rows: ?*batch.OwnedBatchRequest,

    const trace_enabled = @hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace;

    /// Only the storage owner's recorded refusal can complete this slot.
    /// A raw storage error still needs application or recovery.
    pub fn acceptPrepareRejection(self: *Owned, err: anyerror) bool {
        if (self.participant_effect != .frozen_prepare or self.registry) return false;
        self.control_rejection = switch (err) {
            error.TimelineUniqueConstraintViolation => error.UniqueConstraintViolation,
            else => visibility.Rejection.recordedPolicyFailure(err) orelse return false,
        };
        return true;
    }

    pub fn applyDescriptor(self: *const Owned, route: Descriptor) Descriptor {
        return self.catalog.project(route);
    }

    /// Require the entry catalog for new effects. A participant decision
    /// only materializes or discards its durable vote. Storage checks the
    /// prepared graph generations and definitions when resolving it. A
    /// later DAG cannot be certified until those same intents drain.
    pub fn needsGraphReplayIndexes(self: *const Owned) bool {
        if (self.merge_copy_body != null) return true;
        if (self.participant_body != null) return switch (self.participant_effect) {
            .metadata_only => false,
            // Registry resolutions can carry additional DAG effects. The
            // native Participant.decision wire only carries time and votes.
            .decision => self.registry,
            .none, .frozen_prepare => true,
        };
        const rows = self.rows orelse return false;
        // decodeRows required an isolated envelope for each of these.
        const req = &rows.req;
        if (req.group_source) |command| return switch (command.action) {
            .publish, .retire => true,
            else => false,
        };
        return !req.activate_range_tracking and req.dag_source_fence == null and req.artifact_catalog == null and
            req.context_dependency == null and req.leann_record == null and req.row_policy_publication == null;
    }

    // Validated rows are literal storage effects. Apply them under the
    // same per-group ordering as participant mutations. The driver still
    // owns outcome publication and cursor advancement. Split source
    // controls can wrap a close and must stay on the topology lane.
    pub fn independentStorageApply(self: *const Owned) bool {
        return self.source == null and (self.rows != null or self.closes_frontier or self.participant_body != null or self.owner_control_body != null or self.merge_copy_body != null);
    }

    pub fn deinit(self: *Owned, a: std.mem.Allocator) void {
        a.free(self.catalog.schema_json);
        a.free(self.catalog.indexes_json);
        if (self.source) |control| {
            a.free(control.boundary);
            if (control.original) |range| {
                a.free(range.start);
                a.free(range.end);
            }
        }
        if (self.seal_body) |body| a.free(body);
        if (self.topology_body) |body| a.free(body);
        if (self.merge_copy_body) |body| a.free(body);
        if (self.owner_control_body) |body| a.free(body);
        if (self.participant_body) |body| a.free(body);
        freeRows(a, self.rows);
        self.* = undefined;
    }
};

// These fields exist only on the request reconstructed from a stamped
// MergeCopy body. Ordinary rows and participant commands cannot supply them.
fn excludeMergeInputs(req: Request) !void {
    if (req.timeline_merge_timestamps.len != 0 or req.timeline_merge_vectors.len != 0) return error.InvalidBatchRequest;
}

/// Both consensus engines validate the logical key under the same
/// catalog admission used to bind the descriptor in the proposed entry.
pub fn checkRouteScope(fence: Fence, routing: anytype) !void {
    const current = routing.fenceForRoute(fence.route);
    try current.validateStatementRoute(fence);
    if (current.table_id != fence.table_id or current.metadata_group_id != fence.metadata_group_id or
        !std.meta.eql(current.metadata_incarnation, fence.metadata_incarnation) or current.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
}

pub fn checkRowKeys(routing: anytype, fence: Fence, req: Request) !void {
    for (req.writes) |row| try checkRoutedKey(routing, fence, row.key);
    for (req.transforms) |row| try checkRoutedKey(routing, fence, row.key);
    for (req.deletes) |key| try checkRoutedKey(routing, fence, key);
    for (req.predicates) |predicate| try checkRoutedKey(routing, fence, predicate.key);
}

pub fn checkRoutedKey(routing: anytype, fence: Fence, key: []const u8) !void {
    const route = routing.resolveRouteForKey(key) orelse return error.TopologyChanged;
    if (!std.meta.eql(route, fence.route)) return error.TopologyChanged;
}

pub fn checkGroupSourceKey(a: std.mem.Allocator, routing: anytype, fence: Fence, command: local.storage_db_group_source_contract.Command) !void {
    if (routing.has_dag and !routing.coversKeyspace()) return error.TopologyChanged;
    const key = try command.routeAlloc(a);
    defer a.free(key);
    try checkRoutedKey(routing, fence, key);
}

pub fn checkGroupedOwner(fence: *const Fence, command: local.storage_db_group_source_contract.Command) !void {
    if (command.definition.table_incarnation != fence.table_id) return error.IdentityNamespaceMismatch;
    if (command.publish) |publication| if (publication.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
    try checkArtifactNamespace(fence, command.namespace);
}

fn checkOwner(fence: *const Fence, rows: ?Request) !void {
    const req = rows orelse return;
    try excludeMergeInputs(req);
    if (req.row_policy_publication) |policy| {
        if (fence.protocol == Fence.decision_protocol) return error.InvalidTimelineOwner;
        if (policy.table_id != fence.table_id or policy.owner_group_id != fence.route.group_id)
            return error.IdentityNamespaceMismatch;
    }
    if (req.group_source) |command| return checkGroupedOwner(fence, command);
    const ns = visibility.ArtifactEffect.namespace(req) orelse return;
    try local.storage_db_dag_activation_contract.authority.SourceIdentity.requireGroup(req, fence.route.group_id);
    // Pruning covers the whole physical range. Its canonical payload
    // requires the reserved zero namespace, and the stamp binds the range.
    if (req.artifact_publication_transport) |upload| if (upload.action == .prune) return;
    try checkArtifactNamespace(fence, ns);
}

fn checkArtifactNamespace(fence: *const Fence, ns: [24]u8) !void {
    const identity = fence.route.identity_namespace;
    if (!local.storage_db_artifact_publication.namespaceFromBytes(ns).eql(.{
        .table_id = identity.table_id,
        .shard_id = identity.shard_id,
        .range_id = identity.range_id,
    })) return error.IdentityNamespaceMismatch;
}

fn checkMutation(a: std.mem.Allocator, payload: Stamp.Payload, rows: ?Request) !void {
    if (rows) |req| {
        if (visibility.ArtifactEffect.isControl(req)) {
            if (payload != .rows) return error.UnsupportedTimelineEffect;
            return visibility.ArtifactEffect.requireIsolated(a, req, payload.rows);
        }
        if (req.prepared_enrichments_json != null) {
            // This path owns the leader-resolved postimages. It never
            // projects the original writes as an ordinary split delta.
            if (payload != .rows) return error.UnsupportedTimelineEffect;
            const prepared = try visibility.MetadataReceipt.captureFrozenRow(req);
            var keys: Participant.KeySet = .empty;
            defer keys.deinit(a);
            for (req.writes) |row| {
                if (row.prepared_domain != null or row.json_null_fields.len != 0) return error.InvalidTimelineVote;
                try Participant.checkKey(&keys, a, row.key, .write);
            }
            for (req.deletes) |key| try Participant.checkKey(&keys, a, key, .delete);
            return Participant.validatePreparedInput(a, req.writes, req.deletes, prepared, &keys);
        }
    }
    try check(payload, rows);
}

fn check(payload: Stamp.Payload, rows: ?Request) !void {
    switch (payload) {
        .participant, .seal, .topology, .owner_control, .merge_copy, .registry => return error.UnsupportedTimelineEffect,
        .close => if (rows != null) return error.UnsupportedTimelineEffect,
        .rows => {
            const req = rows orelse return error.MissingTimelineRows;
            if (comptime @hasField(Request, "source_producer")) {
                if (req.source_producer != .ordinary) return error.InvalidSourceAdmission;
            }
            try visibility.MetadataReceipt.requireRowEffect(&req);
            // A raw-first projection may only contain literal effects.
            // Conditional writes need a durable outcome and transforms
            // need their resolved post-images before split projection.
            if (req.transforms.len != 0 or req.schema_version != null or
                req.row_policy_principal_proof.len != 0 or req.row_policy_database.len != 0 or
                req.row_policy_admitted_at_seconds != 0) return error.UnsupportedTimelineEffect;
        },
    }
}

pub fn freeRows(a: std.mem.Allocator, rows: ?*batch.OwnedBatchRequest) void {
    const parsed = rows orelse return;
    parsed.deinit(a);
    a.destroy(parsed);
}

pub fn decodeRows(a: std.mem.Allocator, payload: Stamp.Payload, body: ?[]const u8) !?*batch.OwnedBatchRequest {
    if (body) |json| {
        if (payload != .rows) return error.UnsupportedTimelineEffect;
        const parsed = try a.create(batch.OwnedBatchRequest);
        errdefer a.destroy(parsed);
        parsed.* = try batch.parseInternalBatchRequest(a, json);
        errdefer parsed.deinit(a);
        try checkMutation(a, payload, parsed.req);
        // Reject keys ignored or normalized away by the legacy parser.
        const canonical = try batch.encodeBatchRequest(a, parsed.req);
        defer a.free(canonical);
        if (!std.mem.eql(u8, canonical, json)) return error.InvalidReplicatedBatch;
        return parsed;
    }
    try check(payload, null);
    return null;
}

const admission = @import("statement_close.zig");
const Proof = local.storage_read_consistency.ReadSafetyBarrier.FrozenProof;

/// Final leader-side admission under proposal serialization. The dependency
/// is already resolved by the transaction owner. A failed proof must stop
/// the append, never send an ordinary unstamped write to an activated root.
/// Apply recomputes the assignment after all preceding entries, including
/// those accepted after the observed primary receipt.
pub const ParticipantProbe = @import("kernel_owner_abi").StatementParticipantResult;

/// Build phase two from authenticated durable owner reads made before
/// taking the proposal mutex. Votes are immutable while unresolved. The
/// destination's original leader proof must still hold at append.
pub const DecisionPlan = union(enum) {
    resolve: Resolution,
    completion: struct { id: [16]u8, here: ParticipantProbe },
    purge: Purge,

    const Resolution = struct {
        id: [16]u8,
        timestamp: u64,
        count: u32,
        ordinal: u32,
        logical: ?[16]u8 = null,

        // At append the ordered owner already holds a current participant
        // observation. Bind that roster here instead of retaining another
        // copy next to the votes. A missing BEGIN is the only case without
        // a local observation, and an abort never needs votes.
        binding: [32]u8,
        evidence: union(enum) {
            none,
            votes: [64][16]u8,
            missing_abort: struct { groups: [64]u64, lineages: [64][16]u8 },
        } = .none,

        // Process-local only. The durable entry still carries the complete
        // group and lineage arrays, validated again at each participant.
        fn bind(id: [16]u8, timestamp: u64, ordinal: u32, count: u32, roster: anytype) [32]u8 {
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update(&id);
            hash.update(std.mem.asBytes(&timestamp));
            hash.update(std.mem.asBytes(&ordinal));
            hash.update(std.mem.asBytes(&count));
            hash.update(std.mem.sliceAsBytes(roster.groups[0..count]));
            hash.update(std.mem.sliceAsBytes(roster.lineages[0..count]));
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }

        fn matches(self: *const Resolution, roster: anytype) bool {
            if (self.count == 0 or self.count > 64 or self.ordinal >= self.count) return false;
            return std.meta.eql(self.binding, bind(self.id, self.timestamp, self.ordinal, self.count, roster));
        }
    };

    fn completionPlan(id: [16]u8, here: ParticipantProbe) DecisionPlan {
        return .{ .completion = .{ .id = id, .here = here } };
    }

    /// Recovery can seal the coordinator and retire a peer between the
    /// local sample and the peer read. A retired peer only hints at progress.
    /// Require the current owner to prove the exact local operation. Never
    /// use a partially collected roster to append or infer a new decision.
    pub fn completionOrReplay(a: std.mem.Allocator, table: []const u8, destination: u64, rows: Request, here: ParticipantProbe, reader: anytype, current: anytype) !?DecisionPlan {
        const id = try transactionId(rows) orelse return error.InvalidTimelineDecision;
        return collectCompletion(id, destination, here, reader) catch |err| switch (err) {
            error.CompletionAdvanced => {
                const expected = completionPlan(id, here);
                if (try confirmReplay(a, table, destination, rows, here, &expected, current)) return null;
                return error.ReadUnavailable;
            },
            else => return err,
        };
    }

    // An ACK is a hint to re-evaluate delivery. It never certifies the
    // named members. Seal only after observing the entire roster, then
    // retire followers against the seal and the coordinator last.
    pub fn collectCompletion(id: [16]u8, destination: u64, here: ParticipantProbe, reader: anytype) !DecisionPlan {
        try here.validate(destination);
        if (here.phase != .committed and here.phase != .aborted) return error.IncompleteDelivery;
        if (here.retired != 0) return error.DecisionConflict;
        for (here.groups[0..here.count], 0..) |group, i| {
            if (i == here.ordinal or (here.ordinal != 0 and i != 0)) continue;
            const peer = try reader.read(group, id);
            try peer.validate(group);
            if (peer.phase == .absent or peer.phase == .begun or peer.phase == .prepared) return error.IncompleteDelivery;
            if (peer.phase != here.phase or peer.timestamp != here.timestamp or peer.ordinal != i or
                peer.count != here.count or !std.meta.eql(peer.logical, here.logical) or
                !peer.sameRoster(&here)) return error.InvalidTimelineDecision;
            if (i == 0) {
                if (peer.certified == 0) return error.IncompleteDelivery;
                if (peer.retired != 0) return error.CompletionAdvanced;
            } else if (peer.retired != here.certified) {
                if (peer.retired != 0) return error.CompletionAdvanced;
                return error.IncompleteDelivery;
            }
        }
        return completionPlan(id, here);
    }

    pub fn encodeCompletion(self: *const DecisionPlan, a: std.mem.Allocator, target: Target, observed: ParticipantProbe) ![]u8 {
        if (self.* != .completion) return error.IncompleteDelivery;
        const held = &self.completion.here;
        try observed.validate(target.fence.route.group_id);
        if (!std.meta.eql(held.*, observed) or held.retired != 0 or
            (held.phase != .committed and held.phase != .aborted)) return error.InvalidTimelineDecision;
        return encodeCommand(a, target, .{ .id = self.completion.id, .groups = held.groups[0..held.count], .lineages = rosterLineages(held), .operation = .{ .complete = .{
            .seal = held.ordinal == 0 and held.certified == 0,
            .timestamp = held.timestamp,
            .commit = if (held.phase == .committed) held.logical else null,
        } } });
    }

    /// The recovery roster is a routing hint. Read the actual decision
    /// through the same authenticated, timeline-fenced reader as phase two.
    /// A sealed decision may already have retired this participant.
    pub fn collectMissingAbort(id: [16]u8, version: u64, destination: u64, groups: []const u64, local_state: ParticipantProbe, reader: anytype) !DecisionPlan {
        try local_state.validate(destination);
        if (local_state.phase != .absent) return error.DecisionConflict;
        if (version == 0 or groups.len < 2 or groups.len > 64 or groups[0] == 0 or destination == 0)
            return error.InvalidTimelineDecision;
        const ordinal = std.mem.indexOfScalar(u64, groups, destination) orelse return error.InvalidTimelineOwner;
        if (ordinal == 0) return error.InvalidTimelineOwner;
        const coordinator = try reader.read(groups[0], id);
        return missingAbortFromRead(id, version, destination, groups, ordinal, coordinator);
    }

    pub fn recoverMissingAbort(id: [16]u8, version: u64, destination: u64, hint: u64, local_state: ParticipantProbe, reader: anytype) !DecisionPlan {
        try local_state.validate(destination);
        if (local_state.phase != .absent or hint == 0 or hint == destination or version == 0) return error.InvalidTimelineDecision;
        const coordinator = try reader.read(hint, id);
        try coordinator.validate(hint);
        if (coordinator.ordinal != 0 or coordinator.phase != .aborted) return error.InvalidTimelineDecision;
        const groups = coordinator.groups[0..coordinator.count];
        const ordinal = std.mem.indexOfScalar(u64, groups, destination) orelse return error.InvalidTimelineOwner;
        return missingAbortFromRead(id, version, destination, groups, ordinal, coordinator);
    }

    fn missingAbortFromRead(id: [16]u8, version: u64, destination: u64, groups: []const u64, ordinal: usize, coordinator: ParticipantProbe) !DecisionPlan {
        try coordinator.validate(groups[0]);
        if (coordinator.phase != .aborted or coordinator.ordinal != 0 or coordinator.timestamp != version or
            coordinator.certified != 0 or coordinator.retired != 0 or coordinator.count != groups.len or
            !std.mem.eql(u64, coordinator.groups[0..coordinator.count], groups) or ordinal == 0 or
            ordinal >= groups.len or groups[ordinal] != destination)
            return error.InvalidTimelineDecision;
        return .{ .resolve = .{
            .id = id,
            .timestamp = version,
            .count = coordinator.count,
            .ordinal = @intCast(ordinal),
            .binding = Resolution.bind(id, version, @intCast(ordinal), coordinator.count, &coordinator),
            .evidence = .{ .missing_abort = .{ .groups = coordinator.groups, .lineages = coordinator.lineages } },
        } };
    }

    pub fn collect(id: [16]u8, commit: bool, version: u64, local_state: ParticipantProbe, reader: anytype) !DecisionPlan {
        const count = local_state.count;
        const index = local_state.ordinal;
        if (count == 0 or count > 64 or index >= count or version == 0) return error.InvalidTimelineDecision;
        if (local_state.phase == .committed or local_state.phase == .aborted) return error.DecisionConflict;
        if (local_state.phase != .prepared and (commit or local_state.phase != .begun)) return error.IncompletePrepare;
        var result = DecisionPlan{ .resolve = .{ .id = id, .timestamp = version, .binding = Resolution.bind(id, version, index, count, &local_state), .count = count, .ordinal = index } };
        if (index == 0 and !commit) return result;
        if (index == 0) result.resolve.evidence = .{ .votes = undefined };
        var times: [64]Time = undefined;
        const required: usize = if (index == 0) count else 1;
        for (0..required) |i| {
            const sample = if (index == i) local_state else try reader.read(local_state.groups[i], id);
            if (sample.count != count or sample.ordinal != i or
                !sample.sameRoster(&local_state)) return error.InvalidTimelineDecision;
            const instant = std.mem.readInt(u128, &sample.logical, .big);
            if (index != 0) {
                if (sample.timestamp != version or (if (commit) sample.phase != .committed else sample.phase != .aborted)) return error.InvalidTimelineDecision;
                if (commit) {
                    const reservation = std.mem.readInt(u128, &local_state.logical, .big);
                    if (reservation == 0 or instant < reservation or instant == std.math.maxInt(u128)) return error.InvalidTimelineDecision;
                    result.resolve.logical = sample.logical;
                } else if (instant != 0) return error.InvalidTimelineDecision;
                return result;
            }
            if (sample.phase != .prepared or instant == 0 or instant == std.math.maxInt(u128)) return error.IncompletePrepare;
            result.resolve.evidence.votes[i] = sample.logical;
            times[i] = @fromBackingInt(instant);
        }
        result.resolve.logical = encodeTime(try local.storage_statement_read_fence.timeline.decision(count, times[0..count]));
        return result;
    }

    /// Only after a successful apply. Use the observation that supplied
    /// the roster at encode time, never a new owner or a second copy.
    pub fn appliedCoordinatorTime(self: *const DecisionPlan, id: [16]u8, version: u64, observed: *const ParticipantProbe) ?[16]u8 {
        if (self.* != .resolve or observed.ordinal != 0 or observed.phase != .prepared) return null;
        const decision = &self.resolve;
        if (decision.ordinal != 0 or decision.count != observed.count or decision.timestamp != version or
            !std.meta.eql(decision.id, id) or decision.evidence != .votes or !decision.matches(observed)) return null;
        return decision.logical;
    }

    pub fn encode(self: *const DecisionPlan, a: std.mem.Allocator, target: Target, observed: *const ParticipantProbe) ![]u8 {
        if (self.* != .resolve) return error.InvalidTimelineDecision;
        const decision = &self.resolve;
        if (decision.ordinal >= decision.count or decision.count > 64) return error.InvalidTimelineOwner;
        if (decision.evidence == .missing_abort) {
            if (observed.phase != .absent or decision.logical != null or decision.ordinal == 0)
                return error.InvalidTimelineDecision;
            return encodeRoster(a, target, decision, &decision.evidence.missing_abort);
        }
        if (decision.count != observed.count or decision.ordinal != observed.ordinal) return error.InvalidTimelineDecision;
        return encodeRoster(a, target, decision, observed);
    }

    fn encodeRoster(a: std.mem.Allocator, target: Target, decision: *const Resolution, roster: anytype) ![]u8 {
        if (!decision.matches(roster)) return error.InvalidTimelineDecision;
        if (roster.groups[decision.ordinal] != target.fence.route.group_id) return error.InvalidTimelineOwner;
        if ((decision.ordinal == 0 and decision.logical != null) != (decision.evidence == .votes)) return error.InvalidTimelineVote;
        const count = decision.count;
        return encodeCommand(a, target, .{ .id = decision.id, .groups = roster.groups[0..count], .lineages = if (std.mem.allEqual(u8, &roster.lineages[0], 0)) null else roster.lineages[0..count], .operation = .{ .decision = .{
            .timestamp = decision.timestamp,
            .commit = decision.logical,
            .votes = if (decision.evidence == .votes) decision.evidence.votes[0..count] else &.{},
        } } });
    }
};

/// Convert only the literal document subset of routed 2PC. Never silently
/// remove another producer's authority, locks, predicates, or schema work.
fn requireLiteralControl(control: anytype) !void {
    inline for (@typeInfo(@TypeOf(control)).@"struct".field_names) |name| {
        if (comptime std.mem.eql(u8, name, "txn_id") or std.mem.eql(u8, name, "topology_epoch") or
            std.mem.eql(u8, name, "begin_timestamp") or std.mem.eql(u8, name, "created_at_ns") or
            std.mem.eql(u8, name, "participants") or std.mem.eql(u8, name, "status") or std.mem.eql(u8, name, "commit_version") or std.mem.eql(u8, name, "statement_abort_group")) continue;
        const field = @field(control, name);
        if (comptime @hasField(@TypeOf(control), "begin_timestamp") and std.mem.eql(u8, name, "retain_terminal")) continue;
        if (comptime std.mem.eql(u8, name, "ordinary_producer")) {
            if (!field) return error.InvalidSourceAdmission;
            continue;
        }
        switch (@typeInfo(@TypeOf(field))) {
            .optional => if (field != null) return error.UnsupportedTimelineEffect,
            .pointer => if (field.len != 0) return error.UnsupportedTimelineEffect,
            .bool => if (field) return error.UnsupportedTimelineEffect,
            .int => if (field != 0) return error.UnsupportedTimelineEffect,
            else => @compileError("classify timeline transaction control " ++ name),
        }
    }
}

/// A lost BEGIN reply can be confirmed without appending a duplicate.
/// Only the current, fenced owner can authenticate producer and retention
/// from the very snapshot that supplied the roster. Neither a public
/// pending status nor a peer observation alone supplies that evidence.
pub fn confirmOrdinaryBegin(a: std.mem.Allocator, table: []const u8, fence: *const Fence, rows: Request, sample: ParticipantProbe, reader: anytype) !bool {
    if (sample.phase != .begun or sample.ordinal != 0 or sample.created_at == 0) return false;
    const txn = rows.transaction orelse return false;
    if (txn != .begin) return false;
    const begin = txn.begin;
    if (begin.retain_terminal or !begin.ordinary_producer or begin.participants.len < 2 or
        fence.route.execution != .replicated or fence.protocol == Fence.decision_protocol or
        fence.metadata_incarnation == null or fence.catalog_revision == 0 or !fence.requires_statement_timeline)
        return false;
    const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
    if (begin.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
    try requireLiteralControl(begin);
    const ordinary = try literalEnvelope(rows);
    try requireControlEnvelope(&ordinary);
    const group = fence.route.group_id;
    try sample.requireLineage(group, timeline.lineage);
    var roster: ParticipantProbe = .{};
    try local.api_local_transaction_contract.resolveStatementRoster(a, table, begin.participants, &roster.groups, &roster.lineages);
    roster.count = @intCast(begin.participants.len);
    if (sample.timestamp != begin.begin_timestamp or !sample.sameRoster(&roster)) return error.DecisionConflict;
    // created_at_ns is assigned by the receiving node. The retried
    // request may have a new one, but the durable record must not change.
    const current = try reader.readOrdinaryBegin(group, begin.txn_id);
    if (!std.meta.eql(current, sample)) return error.DecisionConflict;
    return true;
}

/// A proposal sample can rule out a completed operation, never prove one.
/// A negative observation must still pass collectCompletion, refreshDecision
/// and exact-prefix admission. Recheck ambiguous or conflicting samples on
/// the current leader before returning an outcome to the caller.
pub fn needsReplayConfirmation(a: std.mem.Allocator, table: []const u8, group: u64, rows: Request, sample: ParticipantProbe) bool {
    return terminalReplay(a, table, group, rows, sample) catch true;
}

fn sameReplayRecord(expected: *const ParticipantProbe, current: *const ParticipantProbe) bool {
    return expected.timestamp == current.timestamp and expected.ordinal == current.ordinal and
        current.sameRoster(expected);
}

/// A background resolver can finish the same operation while a foreground
/// request gathers votes. Never append those votes against a changed record.
/// The observation only selects a fast path. A fresh owner read must prove
/// both the requested effects and, when available, the exact collected plan.
pub fn confirmReplay(a: std.mem.Allocator, table: []const u8, group: u64, rows: Request, sample: ParticipantProbe, plan: ?*const DecisionPlan, reader: anytype) !bool {
    const txn = rows.transaction orelse return false;
    if ((txn != .resolve and txn != .acknowledge and txn != .acknowledge_many) or
        (sample.phase != .committed and sample.phase != .aborted) or
        (plan == null and !needsReplayConfirmation(a, table, group, rows, sample))) return false;
    const id = try transactionId(rows) orelse return error.InvalidTimelineDecision;
    const current = try reader.readCurrent(group, id);
    if (!try terminalReplay(a, table, group, rows, current)) {
        if (plan != null or !std.meta.eql(sample, current)) return error.ReadUnavailable;
        return false;
    }
    if (plan) |expected| switch (expected.*) {
        .purge => return error.InvalidTimelineDecision,
        .completion => |*completion| {
            const terminal = &completion.here;
            if (txn == .resolve or !std.meta.eql(id, completion.id) or !sameReplayRecord(terminal, &current))
                return error.InvalidTimelineDecision;
            if (terminal.phase != current.phase or !std.meta.eql(terminal.logical, current.logical))
                return error.DecisionConflict;
        },
        .resolve => |*decision| {
            if (txn != .resolve or !std.meta.eql(id, decision.id) or decision.timestamp != current.timestamp or
                decision.count != current.count or decision.ordinal != current.ordinal or !decision.matches(&current))
                return error.InvalidTimelineDecision;
            if (decision.logical) |logical| {
                if (current.phase != .committed or !std.meta.eql(logical, current.logical)) return error.DecisionConflict;
            } else if (current.phase != .aborted) return error.DecisionConflict;
        },
    };
    return true;
}

/// Only a linearizable read at the current leader may satisfy a retry.
/// Check every requested effect before treating the operation as done.
pub fn terminalReplay(a: std.mem.Allocator, table: []const u8, group: u64, rows: Request, observed: ParticipantProbe) !bool {
    try observed.validate(group);
    if (observed.phase != .aborted and observed.phase != .committed) return false;
    const transaction = rows.transaction orelse return false;
    const ordinary = try literalEnvelope(rows);
    try requireControlEnvelope(&ordinary);
    switch (transaction) {
        .resolve => |r| {
            try requireLiteralControl(r);
            if (r.statement_abort_group != 0 and (r.status != .aborted or observed.groups[0] != r.statement_abort_group)) return error.InvalidTimelineDecision;
            if (r.commit_version != observed.timestamp or r.status == .pending or
                (r.status == .committed) != (observed.phase == .committed)) return error.DecisionConflict;
            return true;
        },
        .acknowledge, .acknowledge_many => {
            const single = transaction == .acknowledge;
            if (single) {
                if (comptime @hasField(@TypeOf(transaction.acknowledge), "external_decision_owner"))
                    if (transaction.acknowledge.external_decision_owner != null) return error.UnsupportedTimelineEffect;
            } else try requireLiteralControl(transaction.acknowledge_many);
            const names: []const []const u8 = if (single) &.{transaction.acknowledge.participant} else transaction.acknowledge_many.participants;
            var roster: ParticipantProbe = .{};
            try local.api_local_transaction_contract.resolveStatementRoster(a, table, names, &roster.groups, &roster.lineages);
            roster.count = @intCast(names.len);
            const seal = observed.ordinal == 0 and names.len == 1 and roster.groups[0] == group and
                std.meta.eql(roster.lineages[0], observed.lineages[0]);
            if (!seal and !observed.sameRoster(&roster)) return error.InvalidTimelineDecision;
            if (observed.retired != 0) return true;
            if (observed.ordinal == 0 and observed.count > 1) {
                if (seal) return observed.certified != 0;
                if (observed.certified == 0) return error.IncompleteDelivery;
            }
            return false;
        },
        else => return false,
    }
}

fn admitMutation(target: Target, before: Proof, probe: visibility.TimelineProbe, now: admission.Admission, last_index: u64, clock: visibility.RowClock) !void {
    if (!std.meta.eql(clock.lineage, probe.progress.owner.lineage)) return error.IncompatibleTimeline;
    if (before.applied_index != now.completed or last_index != now.completed or !try admission.admitsProposal(target.fence, before, probe.binding, probe.progress, now))
        return error.ReadUnavailable;
}

fn literalEnvelope(rows: Request) !Request {
    try excludeMergeInputs(rows);
    var ordinary = rows;
    ordinary.transaction = null;
    if (comptime @hasField(Request, "source_producer")) {
        if (ordinary.source_producer != .ordinary and ordinary.source_producer != .unlabelled) return error.InvalidSourceAdmission;
        ordinary.source_producer = .ordinary;
    }
    return ordinary;
}

// BEGIN, resolution, retirement and replay may carry no row effects.
// PREPARE validates its row envelope separately before encoding a vote.
fn requireControlEnvelope(ordinary: *const Request) !void {
    try visibility.MetadataReceipt.requireEnvelope(ordinary);
    if (ordinary.writes.len != 0 or ordinary.deletes.len != 0 or ordinary.transforms.len != 0 or ordinary.predicates.len != 0 or ordinary.schema_version != null or
        ordinary.row_policy_principal_proof.len != 0 or ordinary.row_policy_database.len != 0 or ordinary.row_policy_admitted_at_seconds != 0) return error.UnsupportedTimelineEffect;
}

fn validatePrepare(target: Target, clock: visibility.RowClock, rows: Request, observed: ParticipantProbe) !?visibility.PreparedVoteV1 {
    const txn = rows.transaction orelse return error.InvalidTimelineVote;
    if (txn != .prepare) return error.InvalidTimelineVote;
    const p = txn.prepare;
    const ordinary = try literalEnvelope(rows);
    try requireLiteralControl(p);
    if (p.topology_epoch != target.fence.topology_epoch) return error.TopologyChanged;
    if (observed.phase != .begun or observed.count == 0 or observed.count > 64 or observed.ordinal >= observed.count or observed.groups[observed.ordinal] != target.fence.route.group_id) return error.InvalidTimelineVote;
    if (ordinary.prepared_enrichments_json != null or ordinary.predicates.len != 0 or
        visibility.PreparedVoteV1.Guarded.required(ordinary))
        return try visibility.PreparedVoteV1.capture(ordinary, .participant);
    try check(.{ .rows = clock }, ordinary);
    return null;
}

const EncodedPrepare = struct {
    bytes: []u8,
    input: ?visibility.PreparedVoteV1,
};

// The vote depends on the sampled prefix and immutable request. Encoding
// and checking duplicate keys need no proposal lock. The caller must still
// admit that exact prefix at append, even for an already encoded vote.
fn encodePrepare(a: std.mem.Allocator, target: Target, probe: visibility.TimelineProbe, clock: visibility.RowClock, rows: Request, observed: ParticipantProbe) !EncodedPrepare {
    const prepared = try validatePrepare(target, clock, rows, observed);
    const p = rows.transaction.?.prepare;
    const assignment = try probe.progress.propose(admission.PrepareWindow.physical(clock.physical), clock.dependency);
    const writes = try a.alloc(Participant.Write, rows.writes.len);
    defer a.free(writes);
    for (rows.writes, writes) |row, *out| {
        if (row.json_null_fields.len != 0) return error.UnsupportedTimelineEffect;
        if (comptime @hasField(@TypeOf(row), "prepared_domain")) if (row.prepared_domain != null) return error.UnsupportedTimelineEffect;
        out.* = .{ .key = row.key, .value = row.value };
    }
    const bytes = try encodeCommand(a, target, .{ .id = p.txn_id, .groups = observed.groups[0..observed.count], .lineages = rosterLineages(&observed), .operation = .{ .prepare = .{
        .physical = assignment.physical,
        .dependency = encodeTime(assignment.dependency),
        .proposed = encodeTime(assignment.proposed),
        .writes = writes,
        .deletes = rows.deletes,
        .prepared_v1 = prepared,
    } } });
    return .{ .bytes = bytes, .input = prepared };
}

pub const StagedPrepare = struct {
    bytes: ?[]u8,
    clock: visibility.RowClock,
    id: [16]u8,
    writes: @FieldType(Request, "writes"),
    deletes: @FieldType(Request, "deletes"),
    prepared: ?visibility.PreparedVoteV1,
    before: Proof,
    probe: visibility.TimelineProbe,
    participant: ParticipantProbe,
    owner: [32]u8,

    pub fn init(a: std.mem.Allocator, target: Target, before: Proof, probe: visibility.TimelineProbe, clock: visibility.RowClock, rows: Request, observed: ParticipantProbe) !StagedPrepare {
        const owner = try target.catalogDigest(a);
        const encoded = try encodePrepare(a, target, probe, clock, rows, observed);
        return .{ .bytes = encoded.bytes, .clock = clock, .id = rows.transaction.?.prepare.txn_id, .writes = rows.writes, .deletes = rows.deletes, .prepared = encoded.input, .before = before, .probe = probe, .participant = observed, .owner = owner };
    }

    pub fn deinit(self: *StagedPrepare, a: std.mem.Allocator) void {
        if (self.bytes) |body| a.free(body);
        self.bytes = null;
    }

    pub fn take(self: *StagedPrepare, target: Target, now: admission.Admission, last_index: u64, rows: Request, owner: [32]u8) ![]u8 {
        try admitMutation(target, self.before, self.probe, now, last_index, self.clock);
        const current = try validatePrepare(target, self.clock, rows, self.participant);
        if (self.prepared) |captured| {
            if (!captured.sameInput(current orelse return error.InvalidTimelineVote)) return error.InvalidTimelineVote;
        } else if (current != null) return error.InvalidTimelineVote;
        // Negotiation may update the envelope but may never substitute the
        // transaction or the immutable row slices borrowed by this attempt.
        if (!std.meta.eql(self.owner, owner) or !std.meta.eql(self.id, rows.transaction.?.prepare.txn_id) or
            self.writes.ptr != rows.writes.ptr or self.writes.len != rows.writes.len or
            self.deletes.ptr != rows.deletes.ptr or self.deletes.len != rows.deletes.len)
            return error.InvalidTimelineVote;
        const bytes = self.bytes orelse return error.InvalidTimelineVote;
        self.bytes = null;
        return bytes;
    }
};

pub fn transactionId(req: Request) !?[16]u8 {
    // Registry and retained history each have their own recovery authority.
    // Neither can be resolved or expired by the ordinary statement worker.
    if (req.transaction) |txn| if (txn.externalOwner() != null or txn.retainedOwner() != null) return null;
    return if (req.transaction) |txn| switch (txn) {
        .begin => |b| b.txn_id,
        .prepare => |p| p.txn_id,
        .acknowledge => |ack| ack.txn_id,
        .acknowledge_many => |ack| ack.txn_id,
        .cleanup => |cleanup| cleanup.txn_id,
        .resolve => |r| r.txn_id,
        else => return error.TimelineDecisionRequired,
    } else null;
}

pub fn proposeMutation(a: std.mem.Allocator, target: Target, before: Proof, probe: visibility.TimelineProbe, now: admission.Admission, last_index: u64, clock: visibility.RowClock, rows: Request, readback: ?ParticipantProbe, plan: ?*const DecisionPlan) ![]u8 {
    return proposeAdmittedMutation(a, target, before, probe, now, last_index, clock, rows, readback, plan, .ordinary);
}

fn proposeAdmittedMutation(a: std.mem.Allocator, target: Target, before: Proof, probe: visibility.TimelineProbe, now: admission.Admission, last_index: u64, clock: visibility.RowClock, rows: Request, readback: ?ParticipantProbe, plan: ?*const DecisionPlan, origin: enum { ordinary, participant }) ![]u8 {
    if (rows.relational_topology) |control| {
        try validateTopology(rows, target.fence);
        try admitMutation(target, before, probe, now, last_index, clock);
        return (TopologyControl{
            .fence = control.fence,
            .action = control.action,
            .generation_handoff = control.generation_handoff,
            .generation_handoff_seal = control.generation_handoff_seal,
            .graph_retirement = control.graph_retirement,
            .retirement = if (control.document_schema_digest) |digest| .{
                .sql_drop_control = control.sql_drop_control,
                .document_schema_digest = digest,
            } else null,
        }).encode(a, target);
    }
    if (rows.sql_lock != null) {
        if (readback != null or plan != null or origin != .ordinary) return error.InvalidTimelineDecision;
        try admitMutation(target, before, probe, now, last_index, clock);
        return RegistryCommand.encode(a, target, probe, clock, rows);
    }
    const transaction = rows.transaction orelse {
        // Like a participant, a frozen packet depends on the observed
        // primary prefix. A split start can keep the same route and epoch.
        if (rows.prepared_enrichments_json != null)
            try admitMutation(target, before, probe, now, last_index, clock);
        return proposeRows(a, target, before, probe, now, clock, rows);
    };
    try admitMutation(target, before, probe, now, last_index, clock);
    if (transaction.externalOwner() != null or transaction.retainedOwner() != null) {
        if (readback != null or plan != null) return error.InvalidTimelineDecision;
        return RegistryCommand.encode(a, target, probe, clock, rows);
    }
    const observed = readback orelse return error.ReadUnavailable;
    const ordinary = try literalEnvelope(rows);
    switch (transaction) {
        .cleanup => |cleanup| {
            try requireControlEnvelope(&ordinary);
            const selected = plan orelse return error.TimelineDecisionRequired;
            if (selected.* != .purge) return error.TimelineDecisionRequired;
            const purge = &selected.purge;
            if (!std.meta.eql(cleanup.txn_id, purge.id) or purge.retry_cut != @min(cleanup.cutoff_timestamp, cleanup.retained_cutoff_timestamp)) return error.InvalidTimelineDecision;
            return purge.encode(a, target, observed);
        },
        .acknowledge, .acknowledge_many => {
            const selected = plan orelse return error.TimelineDecisionRequired;
            const id = if (transaction == .acknowledge) transaction.acknowledge.txn_id else transaction.acknowledge_many.txn_id;
            if (selected.* != .completion or !std.meta.eql(id, selected.completion.id) or try terminalReplay(a, target.table, target.fence.route.group_id, rows, observed))
                return error.InvalidTimelineDecision;
            return selected.encodeCompletion(a, target, observed);
        },
        .resolve => |resolution| {
            try requireLiteralControl(resolution);
            try requireControlEnvelope(&ordinary);
            const collected = plan orelse return error.TimelineDecisionRequired;
            if (collected.* != .resolve) return error.InvalidTimelineDecision;
            const selected = &collected.resolve;
            if (!std.meta.eql(resolution.txn_id, selected.id) or resolution.status == .pending or
                (resolution.status == .committed) != (selected.logical != null) or resolution.commit_version != selected.timestamp)
                return error.InvalidTimelineDecision;
            try observed.validate(target.fence.route.group_id);
            const missing = selected.evidence == .missing_abort;
            const coordinator = if (missing) selected.evidence.missing_abort.groups[0] else observed.groups[0];
            if (resolution.statement_abort_group != 0 and
                (resolution.status != .aborted or coordinator != resolution.statement_abort_group)) return error.InvalidTimelineDecision;
            if (missing) return collected.encode(a, target, &observed);
            if (selected.logical) |instant| {
                if (observed.phase != .prepared or std.mem.order(u8, &instant, &observed.logical) == .lt or
                    (selected.ordinal == 0 and (selected.evidence != .votes or !std.meta.eql(selected.evidence.votes[0], observed.logical)))) return error.InvalidTimelineVote;
            } else if (observed.phase != .begun and observed.phase != .prepared) return error.InvalidTimelineDecision;
            return collected.encode(a, target, &observed);
        },
        .begin => |begin| {
            // Only the internal transaction coordinator can request a
            // retained terminal record. Its attempt owns this exact routed
            // participant probe. A client receipt or a raw BEGIN cannot.
            var control = begin;
            if (begin.retain_terminal) {
                if (origin != .participant or !begin.ordinary_producer or plan != null or
                    target.fence.route.execution != .replicated or target.fence.protocol == Fence.decision_protocol or
                    !target.fence.requires_statement_timeline or target.fence.catalog_revision == 0)
                    return error.InvalidSourceAdmission;
                control.retain_terminal = false;
            }
            try requireLiteralControl(control);
            if (begin.topology_epoch != target.fence.topology_epoch) return error.TopologyChanged;
            if (observed.phase != .absent) return error.DecisionConflict;
            try requireControlEnvelope(&ordinary);
            var roster: ParticipantProbe = .{};
            try local.api_local_transaction_contract.resolveStatementRoster(a, target.table, begin.participants, &roster.groups, &roster.lineages);
            roster.count = @intCast(begin.participants.len);
            return encodeCommand(a, target, .{
                .id = begin.txn_id,
                .groups = roster.groups[0..roster.count],
                .lineages = rosterLineages(&roster),
                .operation = .{ .begin = .{
                    .timestamp = begin.begin_timestamp,
                    .created = begin.created_at_ns,
                    .retention = if (begin.retain_terminal) .session else null,
                } },
            });
        },
        .prepare => return (try encodePrepare(a, target, probe, clock, rows, observed)).bytes,
        .publish_completion => return error.TimelineDecisionRequired,
    }
}

pub fn proposeRows(
    a: std.mem.Allocator,
    target: Target,
    before: Proof,
    probe: visibility.TimelineProbe,
    now: admission.Admission,
    clock: visibility.RowClock,
    rows: Request,
) ![]u8 {
    if (!try admission.admitsProposal(target.fence, before, probe.binding, probe.progress, now))
        return error.ReadUnavailable;
    if (!std.meta.eql(clock.lineage, probe.progress.owner.lineage)) return error.IncompatibleTimeline;
    _ = try probe.progress.propose(clock.physical, clock.dependency);
    return encode(a, target, .{ .rows = clock }, rows);
}

/// Idle progress is an ordinary ordered entry. Only an empty suffix can
/// prove there is no prior close in flight after a lost reply or election.
/// This restriction does not serialize ordinary row appends.
pub fn admitsClose(
    target: Target,
    before: Proof,
    probe: visibility.TimelineProbe,
    now: admission.Admission,
    last_index: u64,
) !bool {
    if (last_index != now.completed) return false;
    return admission.admitsProposal(target.fence, before, probe.binding, probe.progress, now);
}

pub fn encode(a: std.mem.Allocator, target: Target, payload: Stamp.Payload, incoming: ?Request) ![]u8 {
    try target.validate();
    // Every public single-shard batch carries a process-local response
    // sink, even without seeds. The leader keeps the original request for
    // reporting. Only the value copy enters validation and serialized Raft
    // state. Prepared payloads and all durable effects remain checked.
    var rows = incoming;
    if (rows) |*request| request.seed_report = null;
    try checkOwner(target.fence, rows);
    try checkMutation(a, payload, rows);
    const header = try Stamp.encode(target.fence, payload);
    const descriptor = try Wire.routeDescriptor(a, target);
    defer a.free(descriptor);
    const body = if (rows) |req| try batch.encodeBatchRequest(a, req) else null;
    defer if (body) |json| a.free(json);
    // Never append an entry which the corresponding reader would reject.
    freeRows(a, try decodeRows(a, payload, body));
    const wire = Wire.init(target, header, descriptor, body);
    const out = try std.json.Stringify.valueAlloc(a, wire, .{ .emit_null_optional_fields = true });
    errdefer a.free(out);
    if (out.len > max_bytes) return error.InvalidReplicatedBatch;
    return out;
}

const request_identity = @import("../replication/request_identity.zig");

// The request key competes with ordinary row writes. A graph claim binds
// the original fingerprint to a position-preserving close in the same slot.
const GraphClaim = struct {
    statement_graph_reservation: request_identity.Digest,
    close: Wire,

    const prefix = "\"statement_graph_reservation\":";

    fn tagged(self: GraphClaim, a: std.mem.Allocator, id: u128) ![]u8 {
        const body = try std.json.Stringify.valueAlloc(a, self, .{ .emit_null_optional_fields = true });
        defer a.free(body);
        const tag = request_identity.graphReservation(self.statement_graph_reservation);
        const result = try request_identity.Statement.encode(a, id, tag, body);
        errdefer a.free(result);
        if (result.len > max_bytes) return error.InvalidReplicatedBatch;
        return result;
    }

    fn open(a: std.mem.Allocator, target: Target, id: u128, bytes: []const u8, plain: []const u8) !Owned {
        try target.validate();
        // Parse only the native wire. A second identity, work claim, or
        // source wrapper cannot dispatch another command from this field.
        const parsed = record_reader.parseFromSlice(GraphClaim, a, plain, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidReplicatedBatch,
        };
        defer parsed.deinit();
        if (parsed.value.close.statement_rows != null) return error.InvalidReplicatedBatch;
        // Recompute the domain-separated tag and verify the complete wire,
        // including the recorded catalog, even on a later replay.
        const expected = try parsed.value.tagged(a, id);
        defer a.free(expected);
        if (!std.mem.eql(u8, bytes, expected)) return error.InvalidReplicatedBatch;
        return decodeWire(a, target, parsed.value.close, null, .graph_reservation);
    }
};

const mutation = local.storage_db_types.mutation_admission;

/// Derived once from the original packet. Never recompute this identity
/// from a frozen transform or from a retry against another schema.
pub const Identified = struct {
    submission: *mutation.Submission,
    receipt: local.storage_db_types.ClientReceipt,

    pub fn bind(a: std.mem.Allocator, group: u64, table: []const u8, rows: Request, submission: *mutation.Submission) !Identified {
        if (submission.result != null) return error.InvalidRequestIdentity;
        return .{
            .submission = submission,
            .receipt = try local.storage_db_types.ClientReceipt.init(table, group, submission.id, try batch.identifiedFingerprint(a, table, rows)),
        };
    }

    pub fn receipts(self: Identified) mutation.ReceiptResolver {
        return .{ .fingerprint = self.receipt.digest, .submission = self.submission };
    }

    pub fn checkScope(_: Identified, routing: anytype, fence: Fence, rows: Request) !void {
        try checkRouteScope(fence, routing);
        try checkRowKeys(routing, fence, rows);
    }
};

/// One attempt binds expensive work to a sampled storage prefix. The only
/// legal next step after lost admission is to discard this attempt. A
/// dispatch failure cannot be turned into a new proposal by this executor.
pub const MutationAttempt = struct {
    const requirements = @import("batch_requirements.zig");
    pub const Key = union(enum) {
        anonymous,
        durable: Identified,
        windowed: request_identity.Digest,
    };
    pub const Dispatch = union(enum) { accepted: u64, applied: u64 };
    pub const Result = union(enum) {
        // These errors precede any adapter dispatch and only these may
        // request a fresh observation of the prefix.
        before_dispatch: anyerror,
        accepted: u64,
        applied: u64,
    };
    pub const Position = struct {
        target: Target,
        current: admission.Admission,
        last_index: u64,
        clock: visibility.RowClock,
        participant: ?ParticipantProbe = null,
        decision: ?*const DecisionPlan = null,
        staged: ?struct { vote: *StagedPrepare, owner: [32]u8 } = null,
    };

    before: Proof,
    probe: visibility.TimelineProbe,
    key: Key,
    /// Every answer, including a rejection from optimistic preparation,
    /// belongs to the same conditional predecessor as a successful append.
    action: union(enum) { replay, submit: mutation.Intent, reject: anyerror },
    pub const Answer = enum { replay, rejection };

    /// Only a proven receipt miss may enter here. The authoritative
    /// definition can be newer than the installed storage descriptor.
    pub fn validateFreshClient(a: std.mem.Allocator, intent: mutation.Intent, constraints: mutation.Constraints, schema: []const u8, rows: Request) !void {
        try intent.validate(constraints);
        if (rows.writes.len != 0) try local.api_local_tables.validatePrimaryWriteSchema(a, true, schema, rows.writes);
    }

    /// Sample history first. Replays and reservations have no new row
    /// postimages. Only fresh mutations examine mappings or run inference.
    pub fn prepare(
        before: Proof,
        probe: visibility.TimelineProbe,
        key: Key,
        rows: *Request,
        required: requirements.BatchRequirements,
        port: anytype,
    ) !MutationAttempt {
        const intent: ?mutation.Intent = switch (key) {
            .durable => |client| if (probe.client_history == .absent) client.submission.intent else null,
            .windowed, .anonymous => .rows,
        };
        var attempt: MutationAttempt = .{ .before = before, .probe = probe, .key = key, .action = .replay };
        const effect = intent orelse return attempt;
        attempt.action = .{ .submit = effect };
        // Another copy may apply between receipt absence and evaluating
        // a precondition. Do not report its postimage as a fresh conflict.
        const packet = if (effect == .rows) required.packet(rows.*, true) else .none;
        prepareEffect(effect, rows, packet, port) catch |err| {
            if (key == .anonymous) return err;
            switch (err) {
                error.Cancelled, error.DeadlineExceeded, error.OutOfMemory => return err,
                else => attempt.action = .{ .reject = err },
            }
        };
        return attempt;
    }

    fn prepareEffect(effect: mutation.Intent, rows: *Request, packet: requirements.BatchRequirements.Packet, port: anytype) !void {
        try port.preflight(effect, rows.*, packet != .none);

        const freeze = switch (packet) {
            .none => false,
            .required => true,
            .explicit => port.allowed,
            .mapped => port.allowed and try port.hasMappings(),
        };
        if (freeze) {
            try port.freeze(rows, packet == .required);
            if (rows.prepared_enrichments_json == null) return error.UnsupportedRaftBatchProtocolVersion;
        }
    }

    fn proposal(self: *const MutationAttempt, a: std.mem.Allocator, at: Position, rows: Request) !ClientProposal {
        if (self.key != .anonymous and (at.staged != null or at.participant != null or at.decision != null))
            return error.InvalidRequestIdentity;
        if (self.key == .durable) {
            const client = self.key.durable;
            if (client.submission.result != null) return error.InvalidRequestIdentity;
            return proposeIdentified(a, at.target, self.before, self.probe, at.current, at.last_index, at.clock, rows, client.submission.id, client.receipt.digest, client.submission.intent);
        }
        if (at.staged) |prepared| return .{ .command = try prepared.vote.take(at.target, at.current, at.last_index, rows, prepared.owner) };
        const plain = try proposeAdmittedMutation(a, at.target, self.before, self.probe, at.current, at.last_index, at.clock, rows, at.participant, at.decision, if (self.key == .anonymous and at.participant != null) .participant else .ordinary);
        if (self.key == .anonymous) return .{ .command = plain };
        defer a.free(plain);
        return .{ .command = try request_identity.Statement.encodeWindowed(a, self.key.windowed, plain) };
    }

    /// The adapter either owns an uninterrupted proposal fence or submits
    /// conditionally on this exact prefix. It may borrow bytes only until
    /// submit returns. Raft reports acceptance and confirms after its waiter.
    pub fn order(self: *const MutationAttempt, a: std.mem.Allocator, at: Position, rows: Request, port: anytype) !Result {
        switch (self.action) {
            .replay => try port.authorizeResult(rows, .replay),
            .reject => |cause| {
                try port.authorizeResult(rows, .rejection);
                admitMutation(at.target, self.before, self.probe, at.current, at.last_index, at.clock) catch |err|
                    return .{ .before_dispatch = err };
                return .{ .before_dispatch = cause };
            },
            .submit => {},
        }
        const proposed = self.proposal(a, at, rows) catch |err| return .{ .before_dispatch = err };
        switch (proposed) {
            .replay => |claim| {
                try self.key.durable.receipts().complete(claim);
                return .{ .applied = self.before.applied_index };
            },
            .command => |bytes| {
                defer a.free(bytes);
                if (bytes.len > max_bytes) return .{ .before_dispatch = error.InvalidReplicatedBatch };
                switch (try port.submit(bytes, rows)) {
                    .accepted => |index| return .{ .accepted = index },
                    .applied => |index| {
                        try self.confirm();
                        return .{ .applied = index };
                    },
                }
            },
        }
    }

    pub fn confirm(self: *const MutationAttempt) !void {
        if (self.action != .submit) return error.InvalidRequestIdentity;
        if (self.key == .durable) try self.key.durable.receipts().complete(self.action.submit.applied());
    }
};

const ClientProposal = union(enum) {
    replay: local.storage_db_types.mutation_admission.Claim,
    command: []u8,
};

/// An absent receipt is useful only for the *very next* ordered slot.
/// Recheck both the physical owner and the suffix under proposal ownership.
/// No new version, intent or graph is evaluated for an existing result.
fn proposeIdentified(
    a: std.mem.Allocator,
    target: Target,
    before: Proof,
    probe: visibility.TimelineProbe,
    now: admission.Admission,
    last_index: u64,
    clock: visibility.RowClock,
    rows: Request,
    id: u128,
    fingerprint: request_identity.Digest,
    intent: mutation.Intent,
) !ClientProposal {
    try admitMutation(target, before, probe, now, last_index, clock);
    // Both adapters validate new intent against authoritative routing
    // under the owner gate. A replay always retains its original intent.
    if (try mutation.recorded(mutation.decide(fingerprint, probe.client_history, .{}))) |prior|
        return .{ .replay = prior };
    if (intent == .reserve_graph) {
        if (probe.progress.seal != null) return error.TopologyChanged;
        return .{ .command = try graphReservation(a, target, id, probe.progress.closed, fingerprint) };
    }
    const plain = try proposeRows(a, target, before, probe, now, clock, rows);
    defer a.free(plain);
    return .{ .command = try identifiedRows(a, id, fingerprint, plain) };
}

/// Stamp the same command for any consensus transport. Quorum selection
/// and last-slot validation belong to the adapter, receipt contents do not.
pub fn identifiedRows(a: std.mem.Allocator, id: u128, fingerprint: request_identity.Digest, plain: []const u8) ![]u8 {
    const bytes = try request_identity.Statement.encode(a, id, fingerprint, plain);
    errdefer a.free(bytes);
    if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
    return bytes;
}

pub fn graphReservation(a: std.mem.Allocator, target: Target, id: u128, through: @FieldType(visibility.Progress, "closed"), fingerprint: request_identity.Digest) ![]u8 {
    try target.validate();
    const stamp = try Stamp.encode(target.fence, .{ .close = through });
    const descriptor = try Wire.routeDescriptor(a, target);
    defer a.free(descriptor);
    const claim = GraphClaim{ .statement_graph_reservation = fingerprint, .close = Wire.init(target, stamp, descriptor, null) };
    return claim.tagged(a, id);
}

/// Fast dispatch for the canonical internal wire shape. The strict
/// decoder still verifies every field and the independent binding.
/// Noncanonical forms are rejected by the legacy envelope parser.
const WorkClaim = @import("quepaxa_work.zig").Claim;

pub fn looksLikeEntry(bytes: []const u8) bool {
    if (WorkClaim.isStatement(bytes)) return true;
    if (sourceControl(bytes) or sealAction(bytes) != null or isMergeCopy(bytes)) return true;
    const tagged = request_identity.Statement.decode(bytes) catch return false;
    const data = if (tagged) |identity| identity.fields else if (bytes.len > 0 and bytes[0] == '{') bytes[1..] else return false;
    if (tagged != null and std.mem.startsWith(u8, data, GraphClaim.prefix)) return tagged.?.id != null;
    return stampFields(data) != null;
}

fn stampFields(data: []const u8) ?[]const u8 {
    const prefix = "\"table\":\"";
    const field = ",\"batch\":null,\"statement_v1\":";
    if (!std.mem.startsWith(u8, data, prefix)) return null;
    // At most six encoded bytes per byte of a validated table name.
    // A nested lookalike in a legacy row never selects this dispatcher.
    var i = prefix.len;
    while (i < @min(data.len, prefix.len + 6 * 1024 + 1)) : (i += 1) {
        switch (data[i]) {
            '\\' => i += 1,
            '"' => {
                const fields = data[i + 1 ..];
                if (!std.mem.startsWith(u8, fields, field)) return null;
                return fields[field.len..];
            },
            else => {},
        }
    }
    return null;
}

/// Classify only a committed slot already checked by the projection and
/// native apply. This cannot validate a new proposal or authenticate a log.
/// Decode just the fixed stamp under the Raft owner lock, independent of the
/// size of the document, client receipt or catalog in the original command.
pub fn continuesAppliedRoute(bytes: []const u8, route: Stamp.Route) bool {
    if (bytes.len < 2 or bytes.len > max_bytes or bytes[0] != '{' or bytes[bytes.len - 1] != '}') return false;
    const tagged = request_identity.Statement.decode(bytes) catch return false;
    const fields = if (tagged) |identity| identity.fields else bytes[1..];
    const value = stampFields(fields) orelse return false;
    // Stringify emits a string for UTF-8 (up to six bytes per escape)
    // and a decimal array otherwise. Bound both forms before decoding.
    const boundary = ",\"descriptor_json\":";
    const end = std.mem.indexOf(u8, value[0..@min(value.len, @sizeOf(Stamp.Bytes) * 6 + 2 + boundary.len)], boundary) orelse return false;
    var scratch: [1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const stamp = record_reader.parseFromSliceLeaky(Stamp.Bytes, fixed.allocator(), value[0..end], .{}) catch return false;
    const kind = Stamp.decodeBound(&stamp, route) catch return false;
    return switch (kind) {
        .rows, .close, .participant, .registry => true,
        .seal, .topology, .owner_control, .merge_copy => false,
    };
}

pub fn decode(a: std.mem.Allocator, target: Target, bytes: []const u8) !Owned {
    if (WorkClaim.isStatement(bytes)) {
        if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
        const work = (try WorkClaim.entry(bytes)) orelse return error.InvalidShardWorkClaim;
        // Do not recurse through work, source or identity wrappers.
        var owned = try decodeCommand(a, target, work.close orelse return error.InvalidShardWorkClaim);
        errdefer owned.deinit(a);
        if (!owned.closes_frontier) return error.InvalidShardWorkClaim;
        return owned;
    }
    if (try request_identity.Statement.decode(bytes)) |identity| {
        if (bytes.len > max_bytes or !looksLikeEntry(bytes)) return error.InvalidReplicatedBatch;
        const plain = try std.mem.concat(a, u8, &.{ "{", identity.fields });
        defer a.free(plain);
        const claim = std.mem.startsWith(u8, identity.fields, GraphClaim.prefix);
        var owned = if (claim)
            try GraphClaim.open(a, target, identity.id orelse return error.InvalidReplicatedBatch, bytes, plain)
        else
            try decodeCommand(a, target, plain);
        errdefer owned.deinit(a);
        if (!claim and (owned.rows == null or owned.participant_body != null or owned.source != null or
            visibility.ArtifactEffect.isControl(owned.rows.?.req))) return error.InvalidReplicatedBatch;
        if (identity.id) |id|
            owned.client_receipt = try local.storage_db_types.ClientReceipt.init(target.table, target.fence.route.group_id, id, identity.fingerprint);
        return owned;
    }
    if (std.mem.startsWith(u8, bytes, "{" ++ GraphClaim.prefix)) return error.InvalidReplicatedBatch;
    if (!sourceControl(bytes)) return decodeCommand(a, target, bytes);
    if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sealed = sealAction(bytes) == .release;
    const step = sourceStep(bytes);
    const envelope = if (step)
        (try record_reader.parseFromSliceLeaky(SourceControl.Forward, arena.allocator(), bytes, .{})).statement_source_step
    else if (sealed)
        (try record_reader.parseFromSliceLeaky(SourceControl.Sealed, arena.allocator(), bytes, .{})).statement_rollback_release
    else
        (try record_reader.parseFromSliceLeaky(SourceControl.Open, arena.allocator(), bytes, .{})).statement_rollback_close;
    if (step != (envelope.identity.kind != .rollback)) return error.InvalidTimelineRecord;
    return envelope.identity.unpack(a, target, envelope.command, sealed);
}

fn decodeCommand(a: std.mem.Allocator, target: Target, bytes: []const u8) !Owned {
    if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
    try target.validate();
    const action = sealAction(bytes);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const options = std.json.ParseOptions{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" };
    const merge = isMergeCopy(bytes);
    const wire = if (merge)
        (try record_reader.parseFromSliceLeaky(MergeCopy.Envelope, arena.allocator(), bytes, options)).statement_merge_copy
    else if (action) |kind| switch (kind) {
        .freeze => (try record_reader.parseFromSliceLeaky(FreezeWire, arena.allocator(), bytes, options)).statement_freeze,
        .release => (try record_reader.parseFromSliceLeaky(ReleaseWire, arena.allocator(), bytes, options)).statement_release,
    } else try record_reader.parseFromSliceLeaky(Wire, arena.allocator(), bytes, options);
    return decodeWire(a, target, wire, action, if (merge) .merge_copy else .ordinary);
}

fn decodeWire(a: std.mem.Allocator, target: Target, wire: Wire, action: ?visibility.SealAction, kind: enum { ordinary, merge_copy, graph_reservation }) !Owned {
    if (wire.batch != null or !std.mem.eql(u8, wire.table, target.table)) return error.InvalidReplicatedBatch;
    const payload = try Stamp.decode(&wire.statement_v1, target.fence);
    if (kind == .graph_reservation and payload != .close) return error.InvalidReplicatedBatch;
    if ((kind == .merge_copy) != (payload == .merge_copy)) return error.InvalidTimelineRecord;
    // Every command carries the leader's catalog at admission. The mounted
    // descriptor supplies the route only, never a substitute index projection.
    const descriptor = try Wire.routeDescriptor(a, target);
    defer a.free(descriptor);
    if (!std.mem.eql(u8, descriptor, wire.descriptor_json)) return error.InvalidTimelineOwner;
    try wire.catalog.validate(a, target);
    if (wire.catalog.control_generation) |origin| {
        if (payload != .owner_control or origin == 0 or
            target.descriptor.lsm_root_generation != local.api_local_query_contract.backend_current_root_generation)
            return error.InvalidTimelineOwner;
    }
    var result = try decodePayload(a, target, wire, action, payload);
    errdefer result.deinit(a);
    result.catalog = try wire.catalog.clone(a);
    return result;
}

fn decodePayload(a: std.mem.Allocator, target: Target, wire: Wire, action: ?visibility.SealAction, payload: Stamp.Payload) !Owned {
    if (payload == .merge_copy) {
        if (action != null) return error.InvalidTimelineRecord;
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const cmd = try MergeCopy.parse(scratch.allocator(), target.fence, payload.merge_copy, body);
        return .{ .stamp = wire.statement_v1, .rows = null, .merge_copy = cmd.prefix, .merge_copy_body = try a.dupe(u8, body), .operation_tag = "merge_copy" };
    }
    if (payload == .owner_control) {
        if (action != null) return error.InvalidTimelineRecord;
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        var expected = wire.catalog.project(target.descriptor);
        if (wire.catalog.control_generation) |origin| expected.lsm_root_generation = origin;
        var control = try parseOwnerControl(a, target.table, target.fence, expected, payload.owner_control, body);
        defer control.deinit();
        return .{
            .stamp = wire.statement_v1,
            .rows = null,
            .owner_control_body = try a.dupe(u8, body),
            .permits_history_drain = control == .history_control and control.history_control.value().history_control.command.permitsMergeDrain(),
            .operation_tag = "owner_control",
        };
    }
    if (payload == .topology) {
        if (action != null) return error.InvalidTimelineRecord;
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        const control = try TopologyControl.parse(a, target.fence, payload.topology, body);
        try TopologyControl.requireSchema(control, wire.catalog.schema_json);
        return .{ .stamp = wire.statement_v1, .rows = null, .topology_body = try a.dupe(u8, body) };
    }
    if ((action != null) != (payload == .seal)) return error.InvalidTimelineRecord;
    if (payload == .seal) {
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        const seal = try SealCommand.parse(a, target.fence, payload.seal, body);
        if (seal.action != action.?) return error.InvalidTimelineRecord;
        return .{ .stamp = wire.statement_v1, .rows = null, .seal = seal, .seal_body = try a.dupe(u8, body) };
    }
    if (payload == .registry) {
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const command = try RegistryCommand.parse(arena.allocator(), target.table, target.fence, payload.registry, body);
        if (command.rows.sql_lock != null) return .{
            .stamp = wire.statement_v1,
            .rows = null,
            .participant_body = try a.dupe(u8, body),
            .participant_effect = .metadata_only,
            .registry = true,
            .registry_lock = true,
            .operation_tag = "sql_lock",
        };
        const tx = command.rows.transaction.?;
        return .{
            .stamp = wire.statement_v1,
            .rows = null,
            .participant_body = try a.dupe(u8, body),
            .participant_effect = if (tx == .resolve) .decision else if (RegistryCommand.metadataOnly(command.rows)) .metadata_only else .none,
            .participant_commit = if (tx == .resolve) tx.resolve.statement_time else null,
            .registry = true,
            .operation_tag = @tagName(tx),
        };
    }
    if (payload == .participant) {
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        const phase = try Participant.parse(a, target.fence, payload.participant, body);
        defer phase.deinit();
        // Leave .rows empty. The split projector and changefeed must
        // never observe an intent as a committed row.
        return .{
            .stamp = wire.statement_v1,
            .rows = null,
            .participant_body = try a.dupe(u8, body),
            .participant_effect = switch (phase.value.operation) {
                .prepare => |vote| if (vote.prepared_v1 != null) .frozen_prepare else .none,
                .decision => .decision,
                .begin, .complete, .purge => .metadata_only,
            },
            .operation_tag = @tagName(phase.value.operation),
            .participant_commit = if (phase.value.operation == .decision) phase.value.operation.decision.commit else null,
            .coordinator_event = if (Owned.trace_enabled) phase.value.coordinatorEvent(target.fence.route.group_id) else {},
        };
    }
    const rows = try decodeRows(a, payload, wire.statement_rows);
    errdefer freeRows(a, rows);
    if (rows) |parsed| try checkOwner(target.fence, parsed.req);
    return .{ .stamp = wire.statement_v1, .operation_tag = @tagName(payload), .closes_frontier = payload == .close, .rows = rows };
}

/// Replay only while holding the descriptor lease for this log position.
/// The caller must supply the authenticated target independently of bytes.
pub fn apply(a: std.mem.Allocator, db: anytype, target: Target, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, bytes: []const u8, bypass: bool) !void {
    var owned = try decode(a, target, bytes);
    defer owned.deinit(a);
    if (owned.merge_copy_body) |body| return applyMergeCopy(a, db, target.fence, receipt, &owned.stamp, body, bypass, false);
    if (owned.owner_control_body) |body| return applyOwnerControl(a, db, target.table, target.fence, receipt, &owned.stamp, body, bypass);
    if (owned.topology_body) |body| return applyTopology(a, db, target.fence, receipt, &owned.stamp, body, bypass);
    if (owned.seal_body) |body| return applySeal(a, db, target.fence, receipt, &owned.stamp, body);
    if (owned.registry) {
        if (comptime @hasDecl(@TypeOf(db.*), "beginExternalTransaction"))
            return applyRegistry(a, db, target.table, target.fence, receipt, &owned.stamp, owned.participant_body.?, false);
        return error.UnsupportedTimelineEffect;
    }
    if (owned.participant_body) |body| return applyParticipant(a, db, target.table, target.fence, receipt, &owned.stamp, body);
    const rows = if (owned.rows) |value| value.req else null;
    try applyMutation(db, target.fence, receipt, &owned.stamp, rows, bypass);
}

fn checkPrepareRejection(a: std.mem.Allocator, target: Target, probe: visibility.TimelineProbe, stamp: *const Stamp.Bytes, body: []const u8) !void {
    // Exercise the real ordered decoder and marker codec. One injected
    // failure before marker publication must leave the entry retryable.
    const Receipt = local.storage_db_apply_receipts.OrderedApplyReceipt;
    const Owner = struct {
        current: visibility.TimelineProbe,
        failure: ?anyerror,
        busy: bool = false,
        bytes: [17]u8 = @splat(0),
        size: usize = 0,
        votes: usize = 0,

        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualSlices(u8, &visibility.rejection_key, key);
            if (self.size == 0) return error.NotFound;
            return self.bytes[0..self.size];
        }
        pub fn timelineRejection(self: *@This(), position: Receipt, lineage: [16]u8) !?visibility.Rejection {
            try std.testing.expectEqual(self.current.progress.owner.lineage, lineage);
            return visibility.rejection(self, position);
        }
        pub fn recordTimelineRejectionWithAdmission(self: *@This(), position: Receipt, lineage: [16]u8, reason: visibility.Rejection, order: local.storage_db_types.mutation_admission.Ordered) !void {
            const worker = order.worker;
            try std.testing.expectEqual(self.current.progress.owner.lineage, lineage);
            try std.testing.expect(worker and self.size == 0);
            if (self.busy) return error.RaftApplyWriterUnavailable;
            self.size = reason.encode(position, &self.bytes).len;
        }
        pub fn probeTimeline(self: *@This(), lineage: [16]u8) !?visibility.TimelineProbe {
            try std.testing.expectEqual(self.current.progress.owner.lineage, lineage);
            return self.current;
        }
        pub fn prepareTimelineIntentVote(self: *@This(), _: [16]u8, _: anytype, _: anytype, prepared: ?visibility.PreparedVoteV1, vote: local.storage_transactions.TimelinePrepare) !void {
            self.votes += 1;
            try std.testing.expect(prepared != null and vote.independent_worker);
            if (self.failure) |err| return err;
        }
        pub fn beginReplicatedTransactionAtOrderedReceipt(_: *@This(), _: [16]u8, _: u64, _: u64, _: anytype, _: bool, _: bool, _: Receipt) ![16]u8 {
            return error.TestUnexpectedResult;
        }
        pub fn purgeTimelineRetirement(_: *@This(), _: [16]u8, _: u64, _: u64, _: local.storage_transactions.TimelineDecision) !void {
            return error.TestUnexpectedResult;
        }
        pub fn acknowledgeTimelineDecision(_: *@This(), _: [16]u8, _: u64, _: bool, _: local.storage_transactions.TimelineDecision) !void {
            return error.TestUnexpectedResult;
        }
        pub fn resolveTimelineDecision(_: *@This(), _: [16]u8, _: u64, _: local.storage_transactions.TimelineDecision) !void {
            return error.TestUnexpectedResult;
        }
    };
    const receipt = Receipt{ .term = 2, .index = 8 };
    var blocked = Owner{ .current = probe, .failure = error.StorageReadTemporarilyUnavailable };
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, applyParticipantWithAdmission(a, &blocked, target.table, target.fence, receipt, stamp, body, true));
    try std.testing.expectEqual(0, blocked.size);

    const parsed = try Participant.parse(a, target.fence, (try Stamp.decode(stamp, target.fence)).participant, body);
    defer parsed.deinit();
    const packet = parsed.value.operation.prepare.prepared_v1.?;
    var duplicate = Owner{ .current = probe, .failure = error.UniqueConstraintViolation, .busy = true };
    for (packet.predicates) |predicate| {
        if (!predicate.unique_absence) continue;
        // The committed PREPARE must retain the duplicate-key outcome
        // before the caller can observe it, even if the row is later gone.
        try std.testing.expectError(error.RaftApplyWriterUnavailable, applyParticipantWithAdmission(a, &duplicate, target.table, target.fence, receipt, stamp, body, true));
        try std.testing.expectEqual(0, duplicate.size);
        duplicate.busy = false;
        try std.testing.expectError(error.TimelineUniqueConstraintViolation, applyParticipantWithAdmission(a, &duplicate, target.table, target.fence, receipt, stamp, body, true));
        var reopened = Owner{ .current = probe, .failure = null, .bytes = duplicate.bytes, .size = duplicate.size };
        try std.testing.expectError(error.TimelineUniqueConstraintViolation, applyParticipant(a, &reopened, target.table, target.fence, receipt, stamp, body));
        try std.testing.expectEqual(0, reopened.votes);
        break;
    } else {
        try std.testing.expectError(error.UniqueConstraintViolation, applyParticipantWithAdmission(a, &duplicate, target.table, target.fence, receipt, stamp, body, true));
        try std.testing.expectEqual(0, duplicate.size);
        duplicate.size = visibility.Rejection.unique_constraint_violation.encode(receipt, &duplicate.bytes).len;
        try std.testing.expectError(error.InvalidTimelineRecord, applyParticipant(a, &duplicate, target.table, target.fence, receipt, stamp, body));
        try std.testing.expectEqual(1, duplicate.votes);
    }
    if (packet.hasPolicy()) {
        var waiting = Owner{ .current = probe, .failure = error.RowPolicyReadersActive };
        try std.testing.expectError(error.RowPolicyReadersActive, applyParticipantWithAdmission(a, &waiting, target.table, target.fence, receipt, stamp, body, true));
        try std.testing.expectEqual(0, waiting.size);
        const causes = [_]anyerror{
            error.RowPolicyDenied,
            error.RowPolicyAuthenticationRequired,
            error.RowPolicyCatalogChanged,
            error.Forbidden,
            error.RowPolicyMutationUnsupported,
            error.RowPolicyUnsupported,
        };
        for (causes) |cause| {
            var owner = Owner{ .current = probe, .failure = cause, .busy = true };
            try std.testing.expect(visibility.Rejection.recordedPolicyFailure(cause) == null);
            try std.testing.expectError(error.RaftApplyWriterUnavailable, applyParticipantWithAdmission(a, &owner, target.table, target.fence, receipt, stamp, body, true));
            try std.testing.expectEqual(0, owner.size);
            owner.busy = false;
            const terminal = visibility.Rejection.policyDecision(cause).?.policyFailure();
            try std.testing.expectError(terminal, applyParticipantWithAdmission(a, &owner, target.table, target.fence, receipt, stamp, body, true));
            try std.testing.expectEqual(cause, visibility.Rejection.recordedPolicyFailure(terminal).?);
            var restored = Owner{ .current = probe, .failure = null, .bytes = owner.bytes, .size = owner.size };
            try std.testing.expectError(terminal, applyParticipant(a, &restored, target.table, target.fence, receipt, stamp, body));
            try std.testing.expectEqual(0, restored.votes);
        }
    } else {
        var unsigned = Owner{ .current = probe, .failure = error.RowPolicyDenied };
        try std.testing.expectError(error.RowPolicyDenied, applyParticipantWithAdmission(a, &unsigned, target.table, target.fence, receipt, stamp, body, true));
        try std.testing.expectEqual(0, unsigned.size);
        if (parsed.value.operation.prepare.prepared_v1.?.hasSqlBinding()) {
            unsigned.failure = error.RowPolicyAuthenticationRequired;
            try std.testing.expectError(error.TimelineRowPolicyAuthenticationRequired, applyParticipantWithAdmission(a, &unsigned, target.table, target.fence, receipt, stamp, body, true));
            var restored = Owner{ .current = unsigned.current, .bytes = unsigned.bytes, .size = unsigned.size, .failure = null };
            try std.testing.expectError(error.TimelineRowPolicyAuthenticationRequired, applyParticipantWithAdmission(a, &restored, target.table, target.fence, receipt, stamp, body, true));
            try std.testing.expectEqual(0, restored.votes);
        }
    }

    for ([_]anyerror{ error.EnrichmentSourceChanged, error.ArtifactCatalogDrift, error.VersionConflict, error.IntentConflict }) |cause| {
        var owner = Owner{ .current = probe, .failure = cause, .busy = true };
        try std.testing.expectError(error.RaftApplyWriterUnavailable, applyParticipantWithAdmission(a, &owner, target.table, target.fence, receipt, stamp, body, true));
        try std.testing.expectEqual(0, owner.size);
        owner.busy = false;
        const terminal: anyerror = if (cause == error.IntentConflict) error.IntentConflict else error.TimelineVersionConflict;
        try std.testing.expectError(terminal, applyParticipantWithAdmission(a, &owner, target.table, target.fence, receipt, stamp, body, true));
        try std.testing.expectEqual(2, owner.votes);
        try std.testing.expectEqual(@as(usize, if (cause == error.IntentConflict) 16 else 17), owner.size);

        // Only the persisted bytes survive. The new inline owner could
        // accept the vote now, but it must never attempt to prepare again.
        var restored = Owner{ .current = probe, .failure = null, .bytes = owner.bytes, .size = owner.size };
        try std.testing.expectError(terminal, applyParticipant(a, &restored, target.table, target.fence, receipt, stamp, body));
        try std.testing.expectEqual(0, restored.votes);
        try std.testing.expectError(error.InvalidTimelinePosition, visibility.rejection(&restored, .{ .term = 3, .index = 8 }));
        try std.testing.expect(try visibility.rejection(&restored, .{ .term = 2, .index = 9 }) == null);
        restored.size = 17;
        restored.bytes[16] = 0xff;
        try std.testing.expectError(error.InvalidTimelineRecord, applyParticipant(a, &restored, target.table, target.fence, receipt, stamp, body));
        try std.testing.expectEqual(0, restored.votes);
    }
}

fn checkGraphReplayAdmission(a: std.mem.Allocator, target: Target, probe: visibility.TimelineProbe, clock: visibility.RowClock) !void {
    const id: [16]u8 = @splat(7);
    const commit = encodeTime(Time.tick(4));
    const Case = struct { op: @FieldType(Participant, "operation"), needs_indexes: bool };
    for ([_]Case{
        .{ .op = .{ .begin = .{ .timestamp = 1, .created = 1 } }, .needs_indexes = false },
        .{ .op = .{ .complete = .{ .timestamp = 1, .seal = true, .commit = commit } }, .needs_indexes = false },
        .{ .op = .{ .purge = .{ .timestamp = 1, .retry_cut = 2, .commit = commit } }, .needs_indexes = false },
        .{ .op = .{ .prepare = .{
            .physical = 3,
            .dependency = encodeTime(Time.tick(2)),
            .proposed = commit,
            .writes = &.{.{ .key = "doc", .value = "{}" }},
            .deletes = &.{},
        } }, .needs_indexes = true },
        .{ .op = .{ .decision = .{ .timestamp = 1, .commit = commit, .votes = &.{commit} } }, .needs_indexes = false },
        .{ .op = .{ .decision = .{ .timestamp = 1, .commit = null, .votes = &.{} } }, .needs_indexes = false },
    }) |case| {
        const bytes = try encodeCommand(a, target, .{ .id = id, .groups = &.{target.fence.route.group_id}, .operation = case.op });
        defer a.free(bytes);
        var entry = try decode(a, target, bytes);
        defer entry.deinit(a);
        try std.testing.expect(!entry.registry and entry.participant_body != null);
        try std.testing.expectEqual(case.op == .decision, entry.participant_effect == .decision);
        try std.testing.expectEqual(case.needs_indexes, entry.needsGraphReplayIndexes());
    }

    const owner: local.storage_transactions.ExternalDecisionOwner = .{
        .metadata_incarnation = target.fence.metadata_incarnation.?,
        .operation_id = @splat(2),
        .admission_digest = @splat(3),
        .expires_at_unix_ns = 1000,
    };
    const epoch = target.fence.topology_epoch;
    const member = try local.api_local_transaction_contract.participantIdForGroup(a, target.table, target.fence.route.group_id);
    defer a.free(member);
    const RegistryCase = struct { tx: @typeInfo(@FieldType(Request, "transaction")).optional.child, needs_indexes: bool };
    const sid = target.fence.route.identity_namespace;
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], sid.table_id, .big);
    std.mem.writeInt(u64, namespace[8..16], sid.shard_id, .big);
    std.mem.writeInt(u64, namespace[16..24], sid.range_id, .big);
    const retained: local.storage_transaction_completion.RoutedOwner = .{
        .metadata_group_id = target.fence.metadata_group_id,
        .metadata_incarnation = target.fence.metadata_incarnation.?,
        .group_id = target.fence.route.group_id,
        .namespace = namespace,
        .table_binding = @splat(11),
        .root_generation = target.descriptor.lsm_root_generation,
        .topology_epoch = epoch,
    };
    for ([_]RegistryCase{
        .{ .tx = .{ .resolve = .{
            .txn_id = id,
            .status = .committed,
            .commit_version = 11,
            .statement_time = commit,
            .completion_votes = &.{ encodeTime(Time.tick(2)), commit },
            .completion_owner = retained,
        } }, .needs_indexes = true },
        .{ .tx = .{ .acknowledge_many = .{ .txn_id = id, .participants = &.{member}, .completion_owner = retained } }, .needs_indexes = false },
    }) |case| {
        var req: Request = .{ .timestamp_ns = 1, .transaction = case.tx };
        // Only retained history may finish this transaction. Never let an
        // ordinary statement timeout synthesize a new decision.
        try std.testing.expect(try transactionId(req) == null);
        const bytes = try RegistryCommand.encode(a, target, probe, clock, req);
        defer a.free(bytes);
        var entry = try decode(a, target, bytes);
        defer entry.deinit(a);
        try std.testing.expect(entry.registry and entry.participant_body != null);
        try std.testing.expectEqual(case.needs_indexes, entry.needsGraphReplayIndexes());
        var moved = target.fence.*;
        moved.metadata_incarnation = @splat('b');
        try std.testing.expectError(error.InvalidCatalogRouteFence, RegistryCommand.validate(req, target.table, &moved));
        moved = target.fence.*;
        moved.topology_epoch += 1;
        if (case.tx == .resolve) {
            try std.testing.expectError(error.InvalidCatalogRouteFence, RegistryCommand.validate(req, target.table, &moved));
            req.transaction.?.resolve.completion_votes = &.{encodeTime(Time.tick(3))};
            try std.testing.expectError(error.InvalidBatchRequest, RegistryCommand.encode(a, target, probe, clock, req));
        } else {
            try std.testing.expect(!try RegistryCommand.validate(req, target.table, &moved));
            moved.route.group_id += 1;
            try std.testing.expectError(error.InvalidCatalogRouteFence, RegistryCommand.validate(req, target.table, &moved));
        }
    }
    for ([_]RegistryCase{
        .{ .tx = .{ .begin = .{
            .txn_id = id,
            .begin_timestamp = 1,
            .created_at_ns = 1,
            .topology_epoch = epoch,
            .retain_terminal = true,
            .participants = &.{member},
            .external_decision_owner = owner,
        } }, .needs_indexes = false },
        .{ .tx = .{ .acknowledge = .{ .txn_id = id, .participant = member, .external_decision_owner = owner } }, .needs_indexes = false },
        .{ .tx = .{ .acknowledge_many = .{ .txn_id = id, .participants = &.{member}, .external_decision_owner = owner } }, .needs_indexes = false },
        .{ .tx = .{ .acknowledge_many = .{
            .txn_id = id,
            .participants = &.{member},
            .external_decision_owner = owner,
            .dag_receipt_release = .{ .commit_version = 4, .upload = null },
        } }, .needs_indexes = true },
        .{ .tx = .{ .prepare = .{ .txn_id = id, .topology_epoch = epoch, .external_decision_owner = owner, .external_activation = true } }, .needs_indexes = true },
        .{ .tx = .{ .resolve = .{ .txn_id = id, .status = .committed, .commit_version = 4, .statement_time = commit, .external_decision_owner = owner } }, .needs_indexes = true },
    }) |case| {
        var req: Request = .{ .timestamp_ns = 1, .transaction = case.tx };
        const bytes = try RegistryCommand.encode(a, target, probe, clock, req);
        defer a.free(bytes);
        var entry = try decode(a, target, bytes);
        defer entry.deinit(a);
        try std.testing.expect(entry.registry and entry.participant_body != null);
        try std.testing.expectEqual(case.needs_indexes, entry.needsGraphReplayIndexes());
        if (!case.needs_indexes) {
            req.writes = &.{.{ .key = "doc", .value = "{}" }};
            try std.testing.expect(!RegistryCommand.metadataOnly(req));
            req.writes = &.{};
            req.prepared_enrichments_json = "{}";
            try std.testing.expect(!RegistryCommand.metadataOnly(req));
        }
    }
}

fn checkMutationExecutor(a: std.mem.Allocator, target: Target, proof: Proof, probe: visibility.TimelineProbe, ready: admission.Admission, clock: visibility.RowClock) !void {
    const Port = struct {
        allowed: bool = true,
        preflights: usize = 0,
        dispatched: usize = 0,
        rechecks: usize = 0,
        frozen: usize = 0,
        denied: bool = false,
        freeze_error: ?anyerror = null,
        failure: ?anyerror = null,
        result: MutationAttempt.Dispatch = .{ .accepted = 8 },

        pub fn preflight(self: *@This(), _: mutation.Intent, _: Request, _: bool) !void {
            self.preflights += 1;
        }
        pub fn hasMappings(_: *@This()) !bool {
            return error.UnexpectedLookup;
        }
        pub fn freeze(self: *@This(), rows: *Request, _: bool) !void {
            self.frozen += 1;
            if (self.freeze_error) |err| return err;
            rows.prepared_enrichments_json = "{}";
        }
        pub fn authorizeResult(self: *@This(), _: Request, _: MutationAttempt.Answer) !void {
            self.rechecks += 1;
            if (self.denied) return error.TopologyChanged;
        }
        pub fn submit(self: *@This(), bytes: []const u8, _: Request) !MutationAttempt.Dispatch {
            self.dispatched += 1;
            try std.testing.expect(bytes.len != 0);
            if (self.failure) |err| return err;
            return self.result;
        }
    };
    var rows = Request{ .timestamp_ns = 17, .writes = &.{.{ .key = "x", .value = "{}" }} };
    if (comptime @hasField(Request, "source_producer")) rows.source_producer = .ordinary;
    var request: mutation.Submission = .{ .id = 42, .intent = .rows };
    const fp = request_identity.digest("increment");
    const original = Identified{ .submission = &request, .receipt = .{ .key = @splat(1), .digest = fp } };
    {
        var direct = rows;
        direct.commit_requires = .direct_enrichments;
        const normal = try Identified.bind(a, 42, "docs", rows, &request);
        const prepared = try Identified.bind(a, 42, "docs", direct, &request);
        try std.testing.expect(!std.meta.eql(normal.receipt.digest, prepared.receipt.digest));
        try std.testing.expect(!direct.hasOnlyOrdinaryDocumentEffects());
        direct.prepared_enrichments_json = "{}";
        try std.testing.expectError(error.IdentifiedBatchUnsupported, Identified.bind(a, 42, "docs", direct, &request));
    }
    const key: MutationAttempt.Key = .{ .durable = original };
    const Required = @import("batch_requirements.zig").BatchRequirements;
    const required = Required.init(rows, 1, .vote);
    const ordinary = Required.init(rows, 1, .none);
    var at: MutationAttempt.Position = .{ .target = target, .current = ready, .clock = clock, .last_index = 7 };
    var cut = probe;
    cut.client_history = .{ .committed = mutation.graphReservation(fp) };
    var port: Port = .{ .denied = true };
    const replay = try MutationAttempt.prepare(proof, cut, key, &rows, required, &port);
    try std.testing.expectError(error.TopologyChanged, replay.order(a, at, rows, &port));
    port.denied = false;
    at.last_index = 8;
    try std.testing.expect((try replay.order(a, at, rows, &port)).before_dispatch == error.ReadUnavailable);
    try std.testing.expect(request.result == null);
    at.last_index = 7;
    try std.testing.expectEqual(7, (try replay.order(a, at, rows, &port)).applied);
    try std.testing.expectEqual(mutation.Claim.graph_reserved, try request.completed());
    try std.testing.expectEqual(3, port.rechecks);
    try std.testing.expectEqual(0, port.preflights + port.frozen + port.dispatched);
    request.result = null;
    cut.client_history = .absent;
    {
        // The first conditional write won its slot during a duplicate's
        // owner preflight. A stable cut may reject. An accepted suffix or
        // a newly applied position must instead resample the receipt.
        var pending: Port = .{ .freeze_error = error.CommitRequirementUnavailable };
        try std.testing.expectError(error.CommitRequirementUnavailable, MutationAttempt.prepare(proof, cut, .anonymous, &rows, required, &pending));
        try std.testing.expectEqual(0, pending.dispatched);
        var race: Port = .{ .freeze_error = error.VersionConflict };
        const failed = try MutationAttempt.prepare(proof, cut, key, &rows, required, &race);
        try std.testing.expect((try failed.order(a, at, rows, &race)).before_dispatch == error.VersionConflict);
        var next = at;
        next.last_index = 8;
        try std.testing.expect((try failed.order(a, next, rows, &race)).before_dispatch == error.ReadUnavailable);
        var advanced = proof;
        advanced.applied_index = 8;
        next.current = admission.Admission.atRaftBarrier(2, target.fence.statement_timeline.?, advanced, 8, true);
        try std.testing.expect((try failed.order(a, next, rows, &race)).before_dispatch == error.ReadUnavailable);
        try std.testing.expect(request.result == null);
        var committed = cut;
        committed.progress.position.index = 8;
        committed.client_history = .{ .committed = fp };
        const winner = try MutationAttempt.prepare(advanced, committed, key, &rows, required, &race);
        try std.testing.expectEqual(8, (try winner.order(a, next, rows, &race)).applied);
        try request.requireRows();
        try std.testing.expectEqual(1, race.frozen);
        try std.testing.expectEqual(0, race.dispatched);
        request.result = null;
    }
    const fresh = try MutationAttempt.prepare(proof, cut, key, &rows, ordinary, &port);
    at.last_index = 8;
    try std.testing.expect((try fresh.order(a, at, rows, &port)).before_dispatch == error.ReadUnavailable);
    try std.testing.expectEqual(0, port.dispatched);
    at.last_index = 7;
    // The same error after the adapter starts cannot authorize a retry.
    port.failure = error.ReadUnavailable;
    try std.testing.expectError(error.ReadUnavailable, fresh.order(a, at, rows, &port));
    try std.testing.expectEqual(1, port.dispatched);
    try std.testing.expect(request.result == null);
    port.failure = null;
    const accepted = try MutationAttempt.prepare(proof, cut, key, &rows, ordinary, &port);
    try std.testing.expectEqual(8, (try accepted.order(a, at, rows, &port)).accepted);
    try std.testing.expect(request.result == null);
    try accepted.confirm();
    try request.requireRows();
    request.result = null;
    port.result = .{ .applied = 8 };
    const quorum = try MutationAttempt.prepare(proof, cut, key, &rows, ordinary, &port);
    try std.testing.expectEqual(8, (try quorum.order(a, at, rows, &port)).applied);
    try request.requireRows();
    request.result = null;
    request.intent = .reserve_graph;
    _ = try MutationAttempt.prepare(proof, cut, key, &rows, required, &port);
    try std.testing.expectEqual(0, port.frozen);
    request.intent = .rows;
    _ = try MutationAttempt.prepare(proof, cut, key, &rows, required, &port);
    try std.testing.expectEqual(1, port.frozen);
}

fn checkOrderedSqlLock(a: std.mem.Allocator, target: Target, proof: Proof, probe: visibility.TimelineProbe, ready: admission.Admission, clock: visibility.RowClock) !void {
    var lock = sql_locks.testStatementLock(target.table, target.fence.*, null);
    var rows: Request = .{ .sql_lock = lock, .sync_level = .write };
    rows.sql_lock.?.checked = null;
    try std.testing.expectError(error.InvalidTimelineVote, RegistryCommand.encode(a, target, probe, clock, rows));
    try lock.admitOrdered(clock.physical);
    rows.sql_lock = lock;
    const bytes = try proposeMutation(a, target, proof, probe, ready, 7, clock, rows, null, null);
    defer a.free(bytes);
    var decoded = try decode(a, target, bytes);
    defer decoded.deinit(a);
    try std.testing.expect(decoded.registry_lock and decoded.registry and decoded.rows == null and decoded.participant_commit == null);
    try std.testing.expect(!decoded.needsGraphReplayIndexes());
    try std.testing.expectEqualStrings("sql_lock", decoded.operation_tag);
    const stamp = try Stamp.decode(&decoded.stamp, target.fence);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const copy = try RegistryCommand.parse(arena.allocator(), target.table, target.fence, stamp.registry, decoded.participant_body.?);
    try std.testing.expect(copy.vote == null and copy.rows.transaction == null);
    try std.testing.expectEqual(3000, copy.rows.sql_lock.?.checked.?.admitted_at_ms);
    try std.testing.expectError(error.ReadUnavailable, proposeMutation(a, target, proof, probe, ready, 8, clock, rows, null, null));
    try std.testing.expectError(error.LockOwnerBusy, lock.admitOrdered(5 * std.time.ns_per_s));
    try std.testing.expectError(error.IdentityNamespaceMismatch, RegistryCommand.parse(arena.allocator(), "different", target.fence, stamp.registry, decoded.participant_body.?));
    rows.sql_lock.?.checked.?.participant.spec.table_name = "different";
    try std.testing.expectError(error.IdentityNamespaceMismatch, RegistryCommand.encode(a, target, probe, clock, rows));
    rows.sql_lock = copy.rows.sql_lock;
    rows.sql_lock.?.checked.?.participant.spec.route.statement_timeline = null;
    try std.testing.expectError(error.TopologyChanged, RegistryCommand.encode(a, target, probe, clock, rows));
    rows.sql_lock = copy.rows.sql_lock;
    rows.sql_lock.?.checked.?.participant.spec.route.topology_epoch += 1;
    try std.testing.expectError(error.TopologyChanged, RegistryCommand.encode(a, target, probe, clock, rows));
    rows.sql_lock = copy.rows.sql_lock;
    rows.deletes = &.{"unrelated"};
    try std.testing.expectError(error.InvalidBatchRequest, RegistryCommand.encode(a, target, probe, clock, rows));
}

fn checkPreparedSeedVote(a: std.mem.Allocator, target: Target) !void {
    const timeline = target.fence.statement_timeline.?;
    const binding = visibility.Binding{ .root = 1, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } };
    const probe = visibility.TimelineProbe{ .binding = binding, .progress = .{
        .owner = .{ .lineage = timeline.lineage, .incarnation = binding.domain().? },
        .position = .{ .term = 2, .index = 7 },
        .last = Time.tick(2),
        .closed = Time.tick(2),
    } };
    const proof = Proof{ .incarnation = 77, .term = 2, .applied_index = 7, .local_mount = 5 };
    const ready = admission.Admission.atRaftBarrier(2, timeline, proof, 7, true);
    const clock = visibility.RowClock{ .lineage = timeline.lineage, .physical = 3 * std.time.ns_per_s + 127 };
    try checkOrderedSqlLock(a, target, proof, probe, ready, clock);
    try checkGraphReplayAdmission(a, target, probe, clock);
    try checkMutationExecutor(a, target, proof, probe, ready, clock);
    {
        var fence = target.fence.*;
        fence.requires_statement_timeline = true;
        var routed = target;
        routed.fence = &fence;
        const member = try local.api_local_transaction_contract.participantIdForGroup(a, target.table, fence.route.group_id);
        defer a.free(member);
        var request: Request = .{ .transaction = .{ .begin = .{
            .txn_id = @splat(7),
            .begin_timestamp = 12,
            .created_at_ns = 13,
            .participants = &.{member},
            .topology_epoch = fence.topology_epoch,
            .ordinary_producer = true,
            .retain_terminal = true,
        } } };
        try std.testing.expectError(error.InvalidSourceAdmission, proposeMutation(a, routed, proof, probe, ready, 7, clock, request, .{}, null));
        const attempt = MutationAttempt{ .before = proof, .probe = probe, .key = .anonymous, .action = .{ .submit = .rows } };
        const at = MutationAttempt.Position{ .target = routed, .current = ready, .last_index = 7, .clock = clock, .participant = .{} };
        {
            const Reader = struct {
                record: ParticipantProbe,
                calls: usize = 0,
                pub fn readOrdinaryBegin(self: *@This(), group: u64, id: [16]u8) !ParticipantProbe {
                    try std.testing.expectEqual(group, self.record.groups[0]);
                    try std.testing.expectEqualDeep(@as([16]u8, @splat(7)), id);
                    self.calls += 1;
                    return self.record;
                }
            };
            const peer = try local.api_local_transaction_contract.participantIdForGroup(a, target.table, 9);
            defer a.free(peer);
            var first = request;
            first.transaction.?.begin.participants = &.{ member, peer };
            var held: ParticipantProbe = .{ .phase = .begun, .count = 2, .timestamp = 12, .created_at = 11 };
            held.groups[0] = fence.route.group_id;
            held.groups[1] = 9;
            var reader = Reader{ .record = held };
            try std.testing.expect(!try confirmOrdinaryBegin(a, target.table, &fence, first, held, &reader));
            first.transaction.?.begin.retain_terminal = false;
            try std.testing.expect(!try confirmOrdinaryBegin(a, target.table, &fence, first, .{}, &reader));
            var changed = first;
            changed.transaction.?.begin.begin_timestamp += 1;
            try std.testing.expectError(error.DecisionConflict, confirmOrdinaryBegin(a, target.table, &fence, changed, held, &reader));
            changed = first;
            changed.transaction.?.begin.participants = &.{ peer, member };
            try std.testing.expectError(error.DecisionConflict, confirmOrdinaryBegin(a, target.table, &fence, changed, held, &reader));
            changed = first;
            changed.transaction.?.begin.topology_epoch += 1;
            try std.testing.expectError(error.TopologyChanged, confirmOrdinaryBegin(a, target.table, &fence, changed, held, &reader));
            changed = first;
            changed.writes = &.{.{ .key = "extra", .value = "{}" }};
            try std.testing.expectError(error.UnsupportedTimelineEffect, confirmOrdinaryBegin(a, target.table, &fence, changed, held, &reader));
            try std.testing.expectEqual(0, reader.calls);
            try std.testing.expect(try confirmOrdinaryBegin(a, target.table, &fence, first, held, &reader));
            reader.record.created_at += 1;
            try std.testing.expectError(error.DecisionConflict, confirmOrdinaryBegin(a, target.table, &fence, first, held, &reader));
            reader.record = held;
            reader.record.phase = .prepared;
            try std.testing.expectError(error.DecisionConflict, confirmOrdinaryBegin(a, target.table, &fence, first, held, &reader));
            try std.testing.expectEqual(3, reader.calls);
        }
        const proposal = try attempt.proposal(a, at, request);
        defer a.free(proposal.command);
        var entry = try decode(a, routed, proposal.command);
        defer entry.deinit(a);
        const hash = (try Stamp.decode(&entry.stamp, &fence)).participant;
        const parsed = try Participant.parse(a, &fence, hash, entry.participant_body.?);
        defer parsed.deinit();
        try std.testing.expect(parsed.value.operation.begin.retention == .session);
        try std.testing.expectError(error.InvalidSourceAdmission, encodeParticipant(a, routed, parsed.value));
        var downgraded = parsed.value;
        downgraded.operation.begin.retention = null;
        const changed = try downgraded.encodeBodyAlloc(a);
        defer a.free(changed);
        try std.testing.expectError(error.InvalidTimelineRecord, Participant.parse(a, &fence, hash, changed));
        {
            const contract = local.api_local_transaction_contract;
            const other = try local.common_topology_records.TableRecord.StatementTimeline.derive(fence.metadata_incarnation.?, 3, 5);
            const home: contract.StatementMember = .{ .group_id = fence.route.group_id, .lineage = timeline.lineage };
            const control: contract.StatementMember = .{ .group_id = 9, .lineage = other.lineage };
            const first = try home.allocId(a);
            defer a.free(first);
            const last = try control.allocId(a);
            defer a.free(last);
            var multi = request;
            multi.transaction.?.begin.participants = &.{ first, last };
            try std.testing.expectError(error.InvalidSourceAdmission, proposeMutation(a, routed, proof, probe, ready, 7, clock, multi, .{}, null));
            const prepared = try attempt.proposal(a, at, multi);
            defer a.free(prepared.command);
            var admitted = try decode(a, routed, prepared.command);
            defer admitted.deinit(a);
            const signature = (try Stamp.decode(&admitted.stamp, &fence)).participant;
            const mixed = try Participant.parse(a, &fence, signature, admitted.participant_body.?);
            defer mixed.deinit();
            try std.testing.expectEqualSlices([16]u8, &.{ timeline.lineage, other.lineage }, mixed.value.lineages.?);
            try std.testing.expect(mixed.value.operation.begin.retention == .session);
        }
        var unbound = at;
        unbound.target = target;
        try std.testing.expectError(error.InvalidSourceAdmission, attempt.proposal(a, unbound, request));
        request.transaction.?.begin.ordinary_producer = false;
        try std.testing.expectError(error.InvalidSourceAdmission, attempt.proposal(a, at, request));
    }
    {
        var keyed = probe;
        keyed.client_history = .absent;
        var rows = Request{ .timestamp_ns = 17, .writes = &.{.{ .key = "x", .value = "{}" }} };
        if (comptime @hasField(Request, "source_producer")) rows.source_producer = .ordinary;
        const fingerprint = request_identity.digest("increment");
        const proposal = try proposeIdentified(a, target, proof, keyed, ready, 7, clock, rows, 42, fingerprint, .rows);
        defer a.free(proposal.command);
        var command = try decode(a, target, proposal.command);
        defer command.deinit(a);
        try std.testing.expectEqual(fingerprint, command.client_receipt.?.digest);
        try std.testing.expectError(error.ReadUnavailable, proposeIdentified(a, target, proof, keyed, ready, 8, clock, rows, 42, fingerprint, .rows));
        var lost = ready;
        lost.local_leader = false;
        if (proposeIdentified(a, target, proof, keyed, lost, 7, clock, rows, 42, fingerprint, .rows)) |unexpected| {
            if (unexpected == .command) a.free(unexpected.command);
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expect(err == error.ReadUnavailable or err == error.NotLeader);
        try std.testing.expectError(error.TopologyChanged, mutation.Intent.rows.validate(.{ .graph = true }));
        const reservation = try proposeIdentified(a, target, proof, keyed, ready, 7, clock, rows, 42, fingerprint, .reserve_graph);
        defer a.free(reservation.command);
        var reserved = try decode(a, target, reservation.command);
        defer reserved.deinit(a);
        try std.testing.expectEqual(request_identity.graphReservation(fingerprint), reserved.client_receipt.?.digest);
        keyed.client_history = .{ .committed = fingerprint };
        try std.testing.expect((try proposeIdentified(a, target, proof, keyed, ready, 7, clock, rows, 42, fingerprint, .reserve_graph)).replay == .ordinary_applied);
        keyed.client_history = .{ .committed = request_identity.graphReservation(fingerprint) };
        try std.testing.expect((try proposeIdentified(a, target, proof, keyed, ready, 7, clock, rows, 42, fingerprint, .reserve_graph)).replay == .graph_reserved);
        try std.testing.expect((try proposeIdentified(a, target, proof, keyed, ready, 7, clock, rows, 42, fingerprint, .rows)).replay == .graph_reserved);
        try std.testing.expectError(error.ReadUnavailable, proposeIdentified(a, target, proof, keyed, ready, 8, clock, rows, 42, fingerprint, .rows));
        try std.testing.expectError(error.RequestConflict, proposeIdentified(a, target, proof, keyed, ready, 7, clock, rows, 42, @splat(9), .rows));
    }
    {
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(target.descriptor.schema_json, &digest, .{});
        const retirement: Request = .{ .relational_topology = .{
            .fence = .{ .transition_id = 1, .attempt = 2, .owner_group_id = 2, .peer_group_id = 2, .role = .document_retirement_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .catalog_digest = @splat(3) },
            .action = .begin,
            .sql_drop_control = true,
            .document_schema_digest = digest,
        } };
        try std.testing.expectError(error.InvalidBatchRequest, validateBackup(retirement, target.fence));
        try std.testing.expectError(error.ReadUnavailable, proposeMutation(a, target, proof, probe, ready, 8, clock, retirement, null, null));
        const bytes = try proposeMutation(a, target, proof, probe, ready, 7, clock, retirement, null, null);
        defer a.free(bytes);
        var decoded = try decode(a, target, bytes);
        defer decoded.deinit(a);
        try std.testing.expect(decoded.rows == null and !decoded.independentStorageApply());
        const control = try Stamp.decode(&decoded.stamp, target.fence);
        const original = try TopologyControl.parse(a, target.fence, control.topology, decoded.topology_body.?);
        try std.testing.expect(std.meta.eql(retirement.relational_topology, original.relational_topology));
        const body = decoded.topology_body.?;
        const marker = std.mem.indexOf(u8, body, "true") orelse return error.MissingMarker;
        body[marker] = 'f';
        try std.testing.expectError(error.InvalidTimelineRecord, TopologyControl.parse(a, target.fence, control.topology, body));
        var wrong = retirement;
        wrong.relational_topology.?.document_schema_digest.?[0] ^= 1;
        try std.testing.expectError(error.IntegrityCatalogChanged, proposeMutation(a, target, proof, probe, ready, 7, clock, wrong, null, null));
        wrong = retirement;
        wrong.relational_topology.?.sql_drop_control = false;
        try std.testing.expectError(error.InvalidBatchRequest, proposeMutation(a, target, proof, probe, ready, 7, clock, wrong, null, null));
        wrong = retirement;
        wrong.relational_topology.?.fence.namespace.range_id += 1;
        try std.testing.expectError(error.InvalidTimelineOwner, proposeMutation(a, target, proof, probe, ready, 7, clock, wrong, null, null));
    }
    {
        const topology = TopologyControl.topology;
        var intent = topology.GenerationHandoffIntent{ .plan_id = undefined, .plan_digest = @splat(1) };
        std.mem.writeInt(u64, intent.plan_id[0..8], 11, .little);
        std.mem.writeInt(u64, intent.plan_id[8..16], 12, .little);
        const owner: topology.Fence = .{ .transition_id = 11, .attempt = 12, .owner_group_id = 2, .peer_group_id = 4, .role = .rewrite_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .catalog_digest = @splat(3) };
        const graph: local.storage_db_graph_retirement_seal.Scope = .{ .fence = owner, .plan_id = intent.plan_id, .plan_digest = intent.plan_digest, .target_table_id = 5, .graph_config_digest = @splat(4) };
        for ([_]topology.Command{
            .{ .action = .begin, .fence = owner, .generation_handoff = intent },
            .{ .action = .begin, .fence = owner, .generation_handoff = intent, .graph_retirement = graph },
            .{ .action = .seal_generation_handoff, .fence = owner, .generation_handoff_seal = .{ .plan_digest = intent.plan_digest, .admissions_digest = @splat(2), .retired_digest = @splat(3), .retired_count = 9007199254740993 } },
            .{ .action = .seal_graph_retirement, .fence = owner, .graph_retirement = graph },
            .{ .action = .cancel, .fence = owner },
        }) |command| {
            const predecessor = Request{ .relational_topology = command };
            try std.testing.expectError(error.InvalidBatchRequest, validateBackup(predecessor, target.fence));
            if (command.graph_retirement != null)
                try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessor(predecessor, target.fence))
            else
                try validateSqlPredecessor(predecessor, target.fence);
            const bytes = try proposeMutation(a, target, proof, probe, ready, 7, clock, predecessor, null, null);
            defer a.free(bytes);
            var decoded = try decode(a, target, bytes);
            defer decoded.deinit(a);
            const control = try Stamp.decode(&decoded.stamp, target.fence);
            const replay = try TopologyControl.parse(a, target.fence, control.topology, decoded.topology_body.?);
            try std.testing.expect(decoded.rows == null and std.meta.eql(command, replay.relational_topology.?));
        }
        var mixed = Request{ .relational_topology = .{ .action = .begin, .fence = owner, .generation_handoff = intent, .graph_retirement = graph } };
        mixed.relational_topology.?.graph_retirement.?.plan_digest[0] ^= 1;
        try std.testing.expectError(error.InvalidBatchRequest, validateTopology(mixed, target.fence));
        mixed.relational_topology.?.graph_retirement = null;
        mixed.deletes = &.{"user"};
        try std.testing.expectError(error.InvalidBatchRequest, validateTopology(mixed, target.fence));
    }
    var observed = ParticipantProbe{ .phase = .begun, .count = 1, .timestamp = 10 };
    observed.groups[0] = 2;
    var req: Request = .{
        .timestamp_ns = 18,
        .document_version_scheme = .revision_v1,
        .transaction = .{ .prepare = .{ .txn_id = @splat(6), .topology_epoch = target.fence.topology_epoch, .ordinary_producer = true } },
        .transforms = &.{.{ .key = "x", .operations = &.{.{ .op = .set, .path = "_artifacts.notes", .value_json = "{\"value\":\"seed\"}" }} }},
        .predicates = &.{.{ .key = "x", .expected_version = 9007199254740993 }},
    };
    const Packet = local.storage_db_execution_resources.PreparedEnrichments;
    var packet = Packet{
        .mode = .seeds,
        .version = local.storage_db_artifact_seeds.seed_effects_packet_version,
        .request_digest = try Packet.requestDigest(a, req),
        .catalog_digest = @splat(2),
        .writes = &.{.{ .key = "x", .value = "{}" }},
        .deletes = &.{},
        .guards = &.{},
        .artifact_writes = &.{},
        .artifact_deletes = &.{},
        .pending = &.{},
        .coverage = &.{},
        .producers = &.{},
        .seed_only_documents = &.{"x"},
    };
    const json = try std.json.Stringify.valueAlloc(a, packet, .{});
    defer a.free(json);
    req.prepared_enrichments_json = json;
    {
        // A second table may be the transaction's only writer. The read
        // set on this participant still owns its ordered predicate vote.
        var guarded = req;
        guarded.transforms = &.{};
        guarded.predicates = &.{};
        guarded.prepared_enrichments_json = null;
        guarded.normalized_graph_rows = true;
        guarded.range_guards = &.{.{ .bucket = 19, .generation = null }};
        guarded.graph_writes = &.{.{
            .index_name = "links",
            .source = "left",
            .target = "right",
            .edge_type = "cites",
            .edge_id = "explicit",
            .owner_document = "left",
        }};
        const guarded_encoded = try encodePrepare(a, target, probe, clock, guarded, observed);
        defer a.free(guarded_encoded.bytes);
        var guarded_decoded = try decode(a, target, guarded_encoded.bytes);
        defer guarded_decoded.deinit(a);
        const guarded_prepared = try Participant.parse(a, target.fence, (try Stamp.decode(&guarded_decoded.stamp, target.fence)).participant, guarded_decoded.participant_body.?);
        defer guarded_prepared.deinit();
        var guarded_intent: local.storage_db_types.TransactionIntentRequest = .{};
        try guarded_prepared.value.operation.prepare.prepared_v1.?.restore(&guarded_intent);
        try std.testing.expectEqualDeep(guarded.graph_writes, guarded_intent.graph_writes);
        try std.testing.expectEqualDeep(guarded.range_guards, guarded_intent.range_guards);
        try std.testing.expect(guarded_intent.normalized_graph_rows);
        var invalid = guarded;
        invalid.range_guards = &.{.{ .bucket = 65535, .generation = 2 }};
        try std.testing.expectError(error.InvalidRangeTrackingProof, encodePrepare(a, target, probe, clock, invalid, observed));
        invalid = guarded;
        invalid.graph_writes = &.{};
        try std.testing.expect(!guarded_encoded.input.?.sameInput((try validatePrepare(target, clock, invalid, observed)).?));
        invalid.source_producer = .legacy_cdc;
        try std.testing.expectError(error.InvalidSourceAdmission, encodePrepare(a, target, probe, clock, invalid, observed));
        const guarded_standalone = try literalEnvelope(guarded);
        try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.requireRowEffect(&guarded_standalone));
    }
    {
        var insert = req;
        insert.transforms = &.{};
        insert.prepared_enrichments_json = null;
        insert.row_policy_database = "default";
        insert.row_policy_admitted_at_seconds = 23;
        insert.row_policy_principal_proof = "policy";
        insert.writes = &.{.{ .key = "x", .value = "{}" }};
        for ([_]local.storage_db_types.TransactionVersionPredicate{
            .{ .key = "x", .expected_version = 0, .unique_absence = true },
            .{ .key = "x", .expected_version = 0, .unique_absence = true, .row_policy_requirement = .insert_select },
        }) |reservation| {
            insert.predicates = &.{reservation};
            const encoded = try encodePrepare(a, target, probe, clock, insert, observed);
            defer a.free(encoded.bytes);
            var decoded = try decode(a, target, encoded.bytes);
            defer decoded.deinit(a);
            const parsed = try Participant.parse(a, target.fence, (try Stamp.decode(&decoded.stamp, target.fence)).participant, decoded.participant_body.?);
            defer parsed.deinit();
            const operation = parsed.value.operation.prepare;
            try std.testing.expectEqual(1, operation.writes.len);
            const row = operation.writes[0];
            var intent: local.storage_db_types.TransactionIntentRequest = .{
                .writes = &.{.{ .key = row.key, .value = row.value }},
            };
            try operation.prepared_v1.?.restore(&intent);
            try std.testing.expectEqualDeep(insert.predicates, intent.predicates);
            try checkPrepareRejection(a, target, probe, &decoded.stamp, decoded.participant_body.?);
            try std.testing.expect(!decoded.acceptPrepareRejection(error.UniqueConstraintViolation));
            try std.testing.expect(decoded.control_rejection == null);
            try std.testing.expect(decoded.acceptPrepareRejection(error.TimelineUniqueConstraintViolation));
            try std.testing.expectEqual(error.UniqueConstraintViolation, decoded.control_rejection.?);
            try std.testing.expectEqualStrings(insert.row_policy_principal_proof, intent.row_policy_principal_proof);
        }
        for ([_]local.storage_db_types.TransactionVersionPredicate{
            .{ .key = "y", .expected_version = 0, .unique_absence = true },
            .{ .key = "x", .expected_version = 1, .unique_absence = true },
            .{ .key = "x", .expected_version = 0, .unique_absence = true, .row_policy_requirement = .update },
            .{ .key = "x", .expected_version = 1, .row_policy_requirement = .delete },
        }) |bad| {
            insert.predicates = &.{bad};
            try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, insert, observed));
        }
    }
    {
        var guard = req;
        guard.transforms = &.{};
        guard.prepared_enrichments_json = null;
        var reindex = guard;
        reindex.row_policy_principal_proof = "policy";
        reindex.row_policy_database = "default";
        reindex.row_policy_admitted_at_seconds = 23;
        reindex.predicates = &.{.{ .key = "doc", .expected_version = 3, .expected_content_digest = @splat(7) }};
        const protected = try encodePrepare(a, target, probe, clock, reindex, observed);
        defer a.free(protected.bytes);
        var reindex_decoded = try decode(a, target, protected.bytes);
        defer reindex_decoded.deinit(a);
        const reindex_vote = try Participant.parse(a, target.fence, (try Stamp.decode(&reindex_decoded.stamp, target.fence)).participant, reindex_decoded.participant_body.?);
        defer reindex_vote.deinit();
        const policy_vote = reindex_vote.value.operation.prepare.prepared_v1.?;
        try std.testing.expectEqualDeep(reindex.predicates, policy_vote.predicates);
        try std.testing.expectEqualStrings("policy", policy_vote.guarded.?.row_policy_principal_proof);
        reindex.predicates = &.{.{ .key = "doc", .expected_version = 1, .row_policy_requirement = .update }};
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, reindex, observed));
        var staged = try StagedPrepare.init(a, target, proof, probe, clock, guard, observed);
        defer staged.deinit(a);
        const catalog = try target.catalogDigest(a);
        var invalid = guard;
        invalid.predicates = &.{.{ .key = "x", .expected_version = 3 }};
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(target, ready, 7, invalid, catalog));
        invalid.predicates = &.{};
        try std.testing.expectError(error.UnsupportedTimelineEffect, encodePrepare(a, target, probe, clock, invalid, observed));
        invalid = guard;
        invalid.prepared_enrichments_json = json;
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, invalid, observed));
        invalid = guard;
        invalid.transforms = req.transforms;
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, invalid, observed));

        for ([_]local.storage_db_types.TransactionVersionPredicate{
            .{ .key = "x", .expected_version = 0, .expected_content_digest = @splat(3) },
            .{ .key = "x", .expected_version = 1, .expected_mutation_revision = 3 },
            .{ .key = "x", .expected_version = 1, .expected_content_digest = @splat(3), .expected_mutation_revision = 0 },
            .{ .key = "x", .expected_version = 0, .unique_absence = true },
        }) |bad| {
            invalid = guard;
            invalid.predicates = &.{bad};
            try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, invalid, observed));
        }
        const bytes = try staged.take(target, ready, 7, guard, catalog);
        defer a.free(bytes);
        var reader = try decode(a, target, bytes);
        defer reader.deinit(a);
        try std.testing.expect(reader.participant_effect == .frozen_prepare);
        try checkPrepareRejection(a, target, probe, &reader.stamp, reader.participant_body.?);
        const checked = try Participant.parse(a, target.fence, (try Stamp.decode(&reader.stamp, target.fence)).participant, reader.participant_body.?);
        defer checked.deinit();
        const checked_vote = checked.value.operation.prepare.prepared_v1.?;
        try std.testing.expect(checked_vote.prepared_enrichments_json == null);
        try std.testing.expectEqualDeep(guard.predicates, checked_vote.predicates);
        const unbound = try literalEnvelope(guard);
        try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.requireRowEffect(&unbound));
        for ([_][]const u8{ "x", "other" }) |key| {
            var deletion = guard;
            deletion.deletes = &.{key};
            const stamped = try encodePrepare(a, target, probe, clock, deletion, observed);
            defer a.free(stamped.bytes);
            var replay = try decode(a, target, stamped.bytes);
            defer replay.deinit(a);
            try std.testing.expect(replay.participant_effect == .frozen_prepare);
            const plain = try literalEnvelope(deletion);
            try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.requireRowEffect(&plain));
            try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, .{ .rows = clock }, plain));
        }
    }
    // The SQL column binding belongs to the ordered PREPARE even if
    // no policy, trigger or graph guard accompanies the document.
    for ([_]u32{ 0, 7 }) |version| {
        var document = req;
        document.writes = &.{.{ .key = "x", .value = "{}" }};
        document.transforms = &.{};
        document.schema_version = version;
        document.predicates = &.{.{ .key = "x", .expected_version = 7, .row_policy_requirement = .update_select }};
        var frozen = packet;
        frozen.seed_only_documents = &.{};
        frozen.request_digest = try Packet.requestDigest(a, document);
        const postimage = try std.json.Stringify.valueAlloc(a, frozen, .{});
        defer a.free(postimage);
        document.prepared_enrichments_json = postimage;

        var staged = try StagedPrepare.init(a, target, proof, probe, clock, document, observed);
        defer staged.deinit(a);
        const catalog = try target.catalogDigest(a);
        var changed = document;
        changed.schema_version = version + 1;
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(target, ready, 7, changed, catalog));
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, changed, observed));
        changed.schema_version = null;
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(target, ready, 7, changed, catalog));

        const bytes = try staged.take(target, ready, 7, document, catalog);
        defer a.free(bytes);
        var decoded_document = try decode(a, target, bytes);
        defer decoded_document.deinit(a);
        const hash = (try Stamp.decode(&decoded_document.stamp, target.fence)).participant;
        const parsed = try Participant.parse(a, target.fence, hash, decoded_document.participant_body.?);
        defer parsed.deinit();
        const vote = parsed.value.operation.prepare.prepared_v1.?;
        try std.testing.expect(vote.hasSqlBinding() and !vote.hasPolicy());
        try std.testing.expectError(error.InvalidSourceAdmission, encodeParticipant(a, target, parsed.value));
        try checkPrepareRejection(a, target, probe, &decoded_document.stamp, decoded_document.participant_body.?);
        var intent: local.storage_db_types.TransactionIntentRequest = .{ .writes = &.{.{ .key = "x", .value = "{}" }} };
        try vote.restore(&intent);
        try std.testing.expectEqual(@as(?u32, version), intent.schema_version);
        try std.testing.expectEqualDeep(document.predicates, intent.predicates);
        try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.captureFrozenRow(try literalEnvelope(document)));

        document.prepared_enrichments_json = null;
        document.writes = &.{};
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, document, observed));
        document.predicates = req.predicates;
        const guarded = try encodePrepare(a, target, probe, clock, document, observed);
        defer a.free(guarded.bytes);
        try std.testing.expectEqual(@as(?u32, version), guarded.input.?.guarded.?.schema_version);
        document.predicates = &.{};
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, document, observed));
    }
    {
        // A tenant data participant can share a decision with an ordinary
        // grant and stream participant. Rebuild the exact policy-bearing
        // request on replay, including the original SQL INSERT guard.
        var secured = req;
        secured.writes = &.{.{ .key = "x", .value = "{}" }};
        secured.transforms = &.{};
        secured.predicates = &.{.{ .key = "x", .expected_version = 0, .unique_absence = true, .row_policy_requirement = .insert_select }};
        secured.schema_version = 0; // A newly created table can still be at its initial schema.
        secured.row_policy_principal_proof = "principal";
        secured.row_policy_database = "default";
        secured.row_policy_admitted_at_seconds = 100;
        var frozen = packet;
        frozen.seed_only_documents = &.{};
        frozen.request_digest = try Packet.requestDigest(a, secured);
        const postimage = try std.json.Stringify.valueAlloc(a, frozen, .{});
        defer a.free(postimage);
        secured.prepared_enrichments_json = postimage;
        var staged = try StagedPrepare.init(a, target, proof, probe, clock, secured, observed);
        defer staged.deinit(a);
        const catalog = try target.catalogDigest(a);
        var altered = secured;
        altered.row_policy_principal_proof = "different";
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(target, ready, 7, altered, catalog));
        altered = secured;
        altered.row_policy_admitted_at_seconds += 1;
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(target, ready, 7, altered, catalog));
        altered = secured;
        altered.row_policy_database = "other";
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(target, ready, 7, altered, catalog));
        altered = secured;
        altered.schema_version = 4;
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, altered, observed));
        altered = secured;
        altered.row_policy_principal_proof = "";
        // The schema alone can be encoded. An incomplete principal binding
        // is still invalid even if it has a valid schema version.
        try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, altered, observed));
        altered = secured;
        altered.transaction.?.prepare.ordinary_producer = false;
        try std.testing.expectError(error.InvalidSourceAdmission, encodePrepare(a, target, probe, clock, altered, observed));
        const raw = try literalEnvelope(secured);
        try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.captureFrozenRow(raw));

        const bytes = try staged.take(target, ready, 7, secured, catalog);
        defer a.free(bytes);
        var decoded_policy = try decode(a, target, bytes);
        defer decoded_policy.deinit(a);
        const hash = (try Stamp.decode(&decoded_policy.stamp, target.fence)).participant;
        const body = decoded_policy.participant_body.?;
        try checkPrepareRejection(a, target, probe, &decoded_policy.stamp, body);
        const parsed = try Participant.parse(a, target.fence, hash, body);
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidSourceAdmission, encodeParticipant(a, target, parsed.value));
        var rebuilt: local.storage_db_types.TransactionIntentRequest = .{ .writes = &.{.{ .key = "x", .value = "{}" }} };
        try parsed.value.operation.prepare.prepared_v1.?.restore(&rebuilt);
        try std.testing.expectEqualDeep(secured.predicates, rebuilt.predicates);
        try std.testing.expectEqualStrings(secured.row_policy_principal_proof, rebuilt.row_policy_principal_proof);
        try std.testing.expectEqualStrings(secured.row_policy_database, rebuilt.row_policy_database);
        try std.testing.expectEqual(secured.row_policy_admitted_at_seconds, rebuilt.row_policy_admitted_at_seconds);
        try std.testing.expectEqual(secured.schema_version, rebuilt.schema_version);
        var stripped = parsed.value;
        stripped.operation.prepare.prepared_v1.?.guarded = null;
        const changed_body = try stripped.encodeBodyAlloc(a);
        defer a.free(changed_body);
        try std.testing.expectError(error.InvalidTimelineRecord, Participant.parse(a, target.fence, hash, changed_body));
        try std.testing.expectError(error.InvalidTimelineVote, stripped.validateAt(a, target.fence));

        secured.writes = &.{};
        secured.prepared_enrichments_json = null;
        secured.deletes = &.{"x"};
        secured.predicates = &.{.{ .key = "x", .expected_version = 7, .row_policy_requirement = .delete_select }};
        const deletion = try encodePrepare(a, target, probe, clock, secured, observed);
        defer a.free(deletion.bytes);
        for ([_]local.storage_db_types.TransactionVersionPredicate{
            .{ .key = "x", .expected_version = 0, .unique_absence = true, .row_policy_requirement = .insert_select },
            .{ .key = "x", .expected_version = 7, .row_policy_requirement = .update_select },
            .{ .key = "x", .expected_version = 0, .row_policy_requirement = .delete_select },
            .{ .key = "other", .expected_version = 7, .row_policy_requirement = .delete_select },
        }) |bad| {
            secured.predicates = &.{bad};
            try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, secured, observed));
        }
    }
    // PREPARE-specific validation must not open the generic metadata envelope.
    const isolated = try literalEnvelope(req);
    try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.requireEnvelope(&isolated));
    {
        // The single-owner path uses the same frozen representation as
        // PREPARE. A transform binds the input and exact output key set.
        var direct = isolated;
        direct.commit_requires = .direct_enrichments;
        direct.transforms = &.{.{ .key = "x", .operations = &.{.{ .op = .set, .path = "$.value", .value_json = "2" }} }};
        direct.predicates = &.{};
        var resolved = packet;
        resolved.mode = .direct;
        resolved.version = 1;
        resolved.seed_only_documents = &.{};
        resolved.request_digest = try Packet.requestDigest(a, direct);
        const frozen = try std.json.Stringify.valueAlloc(a, resolved, .{});
        defer a.free(frozen);
        direct.prepared_enrichments_json = frozen;
        try visibility.MetadataReceipt.requireRowEffect(&direct);
        try std.testing.expectError(error.ReadUnavailable, proposeMutation(a, target, proof, probe, ready, 8, clock, direct, null, null));
        const bytes = try proposeMutation(a, target, proof, probe, ready, 7, clock, direct, null, null);
        defer a.free(bytes);
        var decoded = try decode(a, target, bytes);
        defer decoded.deinit(a);
        try std.testing.expectEqualStrings(frozen, decoded.rows.?.req.prepared_enrichments_json.?);
        // Even a correctly bound packet cannot skip PREPARE for a
        // conditional mutation. The participant case is exercised below.
        var conditional = direct;
        conditional.predicates = &.{.{ .key = "x", .expected_version = 99 }};
        conditional.prepared_enrichments_json = null;
        resolved.request_digest = try Packet.requestDigest(a, conditional);
        const with_predicate = try std.json.Stringify.valueAlloc(a, resolved, .{});
        defer a.free(with_predicate);
        conditional.prepared_enrichments_json = with_predicate;
        try std.testing.expectError(error.UnsupportedTimelineEffect, visibility.MetadataReceipt.requireRowEffect(&conditional));
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, .{ .rows = clock }, conditional));
        direct.transforms = &.{.{ .key = "x", .operations = &.{.{ .op = .set, .path = "$.value", .value_json = "3" }} }};
        try std.testing.expectError(error.InvalidTimelineVote, encode(a, target, .{ .rows = clock }, direct));
        direct.prepared_enrichments_json = null;
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, .{ .rows = clock }, direct));
    }
    var pending = try StagedPrepare.init(a, target, proof, probe, clock, req, observed);
    defer pending.deinit(a);
    const owner = try target.catalogDigest(a);
    var changed = req;
    changed.predicates = &.{.{ .key = "x", .expected_version = 3 }};
    try std.testing.expectError(error.InvalidTimelineVote, pending.take(target, ready, 7, changed, owner));
    try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, changed, observed));
    changed = req;
    changed.commit_requires = .direct_enrichments;
    try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, changed, observed));
    changed = req;
    changed.document_version_scheme = .legacy;
    try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, changed, observed));
    changed = req;
    changed.activate_range_tracking = true;
    try std.testing.expectError(error.UnsupportedTimelineEffect, encodePrepare(a, target, probe, clock, changed, observed));
    packet.writes = &.{.{ .key = "foreign", .value = "{}" }};
    const substituted = try std.json.Stringify.valueAlloc(a, packet, .{});
    defer a.free(substituted);
    changed = req;
    changed.prepared_enrichments_json = substituted;
    try std.testing.expectError(error.InvalidTimelineVote, pending.take(target, ready, 7, changed, owner));
    try std.testing.expectError(error.InvalidTimelineVote, encodePrepare(a, target, probe, clock, changed, observed));

    const wire = try pending.take(target, ready, 7, req, owner);
    defer a.free(wire);
    var decoded = try decode(a, target, wire);
    defer decoded.deinit(a);
    try std.testing.expect(decoded.rows == null and decoded.independentStorageApply());
    try std.testing.expect(decoded.participant_effect == .frozen_prepare);
    try std.testing.expect(decoded.needsGraphReplayIndexes());
    const body = decoded.participant_body.?;
    try checkPrepareRejection(a, target, probe, &decoded.stamp, body);
    const parsed = try Participant.parse(a, target.fence, (try Stamp.decode(&decoded.stamp, target.fence)).participant, body);
    defer parsed.deinit();
    const staged_vote = parsed.value.operation.prepare;
    try std.testing.expectEqual(3 * std.time.ns_per_s, staged_vote.physical);
    try std.testing.expectEqual(encodeTime(Time.tick(staged_vote.physical)), staged_vote.proposed);
    const direct = try encodePrepare(a, target, probe, clock, req, observed);
    defer a.free(direct.bytes);
    try std.testing.expect(staged_vote.prepared_v1 != null and direct.input.?.sameInput(pending.prepared.?));
    try std.testing.expectEqualSlices(u8, wire, direct.bytes);
    // A pre-existing entry carries its original unrounded vote. Changing
    // proposal cadence cannot require rewriting persisted participant logs.
    var previous = parsed.value;
    previous.operation.prepare.physical = clock.physical;
    previous.operation.prepare.proposed = encodeTime(Time.tick(clock.physical));
    const prior_wire = try proposeParticipant(a, target, proof, probe, ready, 7, previous);
    defer a.free(prior_wire);
    var prior = try decode(a, target, prior_wire);
    defer prior.deinit(a);
    const restored = try Participant.parse(a, target.fence, (try Stamp.decode(&prior.stamp, target.fence)).participant, prior.participant_body.?);
    defer restored.deinit();
    try std.testing.expectEqual(clock.physical, restored.value.operation.prepare.physical);
    try std.testing.expectEqual(encodeTime(Time.tick(clock.physical)), restored.value.operation.prepare.proposed);

    const prepared = staged_vote.prepared_v1.?;
    var intent: local.storage_db_selected_root.db.types.TransactionIntentRequest = .{};
    try prepared.restore(&intent);
    try std.testing.expectEqualStrings(json, intent.prepared_enrichments_json.?);
    try std.testing.expectEqual(req.document_version_scheme, intent.document_version_scheme);
    try std.testing.expectEqualDeep(req.transforms, intent.transforms);
    try std.testing.expectEqualDeep(req.predicates, intent.predicates);

    // A well-framed but internally inconsistent entry must fail on replay.
    var tampered = parsed.value;
    tampered.operation.prepare.prepared_v1.?.prepared_enrichments_json = substituted;
    const bad = try tampered.encodeBodyAlloc(a);
    defer a.free(bad);
    try std.testing.expectError(error.InvalidTimelineVote, Participant.parse(a, target.fence, Participant.digest(bad), bad));
}

fn checkOrderedOwnerControl(a: std.mem.Allocator, target: Target) !void {
    const history = @import("history_control_entry.zig");
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 1, .big);
    std.mem.writeInt(u64, namespace[8..16], 2, .big);
    std.mem.writeInt(u64, namespace[16..24], 3, .big);
    var command = history.Entry{
        .table = target.table,
        .storage_owner = target.descriptor,
        .history_control = .{ .command = .{ .enroll = .{
            .namespace = namespace,
            .authority = @splat(1),
            .sequence = 1,
            .consumer = @splat(2),
            .definition = @splat(3),
            .expires_at_seconds = 1000,
            .policy_revision = 1,
        } } },
    };
    const body = try history.encode(a, command, history.required_protocol_version);
    defer a.free(body);
    const encoded = try encodeOwnerControl(a, target, body);
    defer a.free(encoded);
    var control = try decode(a, target, encoded);
    defer control.deinit(a);
    try std.testing.expect(control.rows == null and !control.closes_frontier and control.independentStorageApply());
    try std.testing.expectEqualStrings(body, control.owner_control_body.?);
    const stamp = try Stamp.decode(&control.stamp, target.fence);
    try std.testing.expectEqual(Participant.digest(body), stamp.owner_control);
    {
        // A warm install and a cold restart use different local cache
        // epochs for the same ordered owner. Neither local epoch may be
        // used as the other replica's root selector.
        const writer = Target.fromMount(target.table, target.fence, target.descriptor);
        var replacement = target.descriptor;
        replacement.lsm_root_generation += 1;
        const receiver = Target.fromMount(target.table, target.fence, replacement);
        const ordered = Target{ .table = writer.table, .fence = writer.fence, .descriptor = writer.descriptor };
        try std.testing.expectEqual(@as(u64, 0), ordered.descriptor.lsm_root_generation);
        try std.testing.expectEqual(try writer.admissionDigest(a), try receiver.admissionDigest(a));
        try std.testing.expectEqual(try ordered.admissionDigest(a), try writer.admissionDigest(a));
        try std.testing.expect(!std.meta.eql(try writer.catalogDigest(a), try receiver.catalogDigest(a)));
        const wire = try encodeOwnerControl(a, writer, body);
        defer a.free(wire);
        try std.testing.expectError(error.InvalidTimelineOwner, encodeOwnerControl(a, receiver, body));
        var published = try decode(a, ordered, wire);
        defer published.deinit(a);
        try std.testing.expectEqualStrings(body, published.owner_control_body.?);
        try std.testing.expectEqual(@as(u64, 0), published.applyDescriptor(ordered.descriptor).lsm_root_generation);
        const rebound_control = try encodeBodyAt(a, ordered, control.stamp, body, null, replacement.lsm_root_generation);
        defer a.free(rebound_control);
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, ordered, rebound_control));
        const close = try encode(a, writer, .{ .close = local.storage_statement_read_fence.timeline.Time.tick(5) }, null);
        defer a.free(close);
        try std.testing.expect(std.mem.indexOf(u8, close, "control_generation") == null);
        var reopened = try decode(a, receiver, close);
        defer reopened.deinit(a);
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, target, close));
        const invalid = try encodeBodyAt(a, ordered, reopened.stamp, body, null, replacement.lsm_root_generation);
        defer a.free(invalid);
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, ordered, invalid));
    }
    body[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineRecord, parseOwnerControl(a, target.table, target.fence, target.descriptor, stamp.owner_control, body));
    body[0] ^= 1;
    var different = target;
    different.descriptor.lsm_root_generation += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, encodeOwnerControl(a, different, body));
    const rebound = try encodeBody(a, different, control.stamp, body, null);
    defer a.free(rebound);
    try std.testing.expectError(error.InvalidTimelineOwner, decode(a, different, rebound));
    different = target;
    different.table = "another";
    try std.testing.expectError(error.InvalidTimelineOwner, encodeOwnerControl(a, different, body));
    try std.testing.expectError(error.UnsupportedTimelineEffect, encodeOwnerControl(a, target, "{\"batch\":null}"));
    try std.testing.expectError(error.UnsupportedTimelineEffect, encodeOwnerControl(a, target, "{\"source_legacy_terminal\":{}}"));
    command.protocol = 30;
    const unstamped = try std.json.Stringify.valueAlloc(a, command, .{ .emit_null_optional_fields = true });
    defer a.free(unstamped);
    try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, encodeOwnerControl(a, target, unstamped));

    const closure = @import("source_producer_closure_entry.zig");
    var close = closure.Entry{
        .table = target.table,
        .storage_owner = target.descriptor,
        .source_producer_closure = true,
        .source_owner = .{
            .metadata_group_id = 1,
            .metadata_incarnation = target.fence.metadata_incarnation.?,
            .namespace = namespace,
            .table_binding = @splat(3),
            .root_generation = 1,
            .group_id = 2,
            .topology_epoch = 7,
        },
    };
    const valid = try closure.encode(a, close, closure.required_protocol_version);
    defer a.free(valid);
    const closing = try encodeOwnerControl(a, target, valid);
    defer a.free(closing);
    var replay = try decode(a, target, closing);
    defer replay.deinit(a);
    try std.testing.expectEqualStrings(valid, replay.owner_control_body.?);
    close.source_owner.metadata_incarnation[0] = 'b';
    const foreign = try closure.encode(a, close, closure.required_protocol_version);
    defer a.free(foreign);
    try std.testing.expectError(error.InvalidCatalogRouteFence, encodeOwnerControl(a, target, foreign));
}

fn checkRoster(a: std.mem.Allocator, target: Target) !void {
    const contract = local.api_local_transaction_contract;
    const lineage = target.fence.statement_timeline.?.lineage;
    const other = try local.common_topology_records.TableRecord.StatementTimeline.derive(target.fence.metadata_incarnation.?, 3, 5);
    const home: contract.StatementMember = .{ .group_id = target.fence.route.group_id, .lineage = lineage };
    const foreign: contract.StatementMember = .{ .group_id = 9, .lineage = other.lineage };
    const first = try home.allocId(a);
    defer a.free(first);
    const last = try foreign.allocId(a);
    defer a.free(last);
    const single = try contract.participantIdForGroup(a, target.table, home.group_id);
    defer a.free(single);
    var state = ParticipantProbe{ .phase = .aborted, .timestamp = 5, .count = 2 };
    try std.testing.expectError(error.InvalidTimelineDecision, contract.resolveStatementRoster(a, target.table, &.{ single, last }, &state.groups, &state.lineages));
    try std.testing.expectError(error.InvalidTimelineDecision, contract.resolveStatementRoster(a, target.table, &.{ first, first }, &state.groups, &state.lineages));
    const leading = first[0];
    first[0] = 'S';
    try std.testing.expect(!contract.validAcknowledgement(first));
    first[0] = leading;
    try contract.resolveStatementRoster(a, target.table, &.{ first, last }, &state.groups, &state.lineages);
    try state.requireLineage(home.group_id, lineage);
    try std.testing.expectError(error.InvalidTimelineOwner, state.requireLineage(home.group_id, other.lineage));
    var invalid = state;
    invalid.lineages[1] = @splat(0);
    try std.testing.expectError(error.InvalidTimelineDecision, invalid.validate(home.group_id));
    invalid = state;
    invalid.lineages[2] = lineage;
    try std.testing.expectError(error.InvalidTimelineDecision, invalid.validate(home.group_id));

    const id: [16]u8 = @splat(7);
    var packet = Participant{ .id = id, .groups = state.groups[0..2], .operation = .{ .begin = .{ .created = 2, .timestamp = 3 } } };
    const ordinary = try packet.encodeBodyAlloc(a);
    defer a.free(ordinary);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "lineages") == null);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "retention") == null);
    {
        var retained = packet;
        retained.operation.begin.retention = .session;
        const bytes = try retained.encodeBodyAlloc(a);
        defer a.free(bytes);
        const decoded = try Participant.parse(a, target.fence, Participant.digest(bytes), bytes);
        defer decoded.deinit();
        try std.testing.expect(decoded.value.operation.begin.retention == .session);
        try std.testing.expectError(error.InvalidTimelineRecord, Participant.parse(a, target.fence, Participant.digest(ordinary), bytes));
        var tx = Request{ .transaction = .{ .begin = .{
            .ordinary_producer = true,
            .txn_id = id,
            .begin_timestamp = 3,
            .created_at_ns = 2,
            .topology_epoch = target.fence.topology_epoch,
            .participants = &.{single},
            .retain_terminal = true,
        } } };
        try requireLiteralControl(tx.transaction.?.begin);
        tx.transaction.?.begin.source_checkpoint = true;
        try std.testing.expectError(error.UnsupportedTimelineEffect, requireLiteralControl(tx.transaction.?.begin));
    }
    packet.lineages = rosterLineages(&state);
    packet.operation.begin.retention = .session;
    {
        // A retained BEGIN can span the document and private control tables.
        // Admission still requires the routed session attempt, never raw input.
        try std.testing.expectError(error.InvalidSourceAdmission, encodeParticipant(a, target, packet));
        const bytes = try packet.encodeBodyAlloc(a);
        defer a.free(bytes);
        const hash = Participant.digest(bytes);
        const retained = try Participant.parse(a, target.fence, hash, bytes);
        defer retained.deinit();
        try std.testing.expect(retained.value.operation.begin.retention == .session);
        try std.testing.expectEqualSlices([16]u8, state.lineages[0..2], retained.value.lineages.?);
        var wrong_owner = target.fence.*;
        wrong_owner.statement_timeline = other;
        try std.testing.expectError(error.InvalidTimelineOwner, Participant.parse(a, &wrong_owner, hash, bytes));
        var no_retention = packet;
        no_retention.operation.begin.retention = null;
        const altered = try no_retention.encodeBodyAlloc(a);
        defer a.free(altered);
        try std.testing.expectError(error.InvalidTimelineRecord, Participant.parse(a, target.fence, hash, altered));
    }
    packet.operation.begin.retention = null;
    const body = try packet.encodeBodyAlloc(a);
    defer a.free(body);
    const parsed = try Participant.parse(a, target.fence, Participant.digest(body), body);
    defer parsed.deinit();
    try std.testing.expectEqualSlices([16]u8, state.lineages[0..2], parsed.value.lineages.?);
    var replacement = target.fence.*;
    replacement.statement_timeline = other;
    try std.testing.expectError(error.InvalidTimelineOwner, Participant.parse(a, &replacement, Participant.digest(body), body));
    // Only the same authority can replay even an already-sealed decision.
    const ack: Request = .{ .transaction = .{ .acknowledge_many = .{ .txn_id = id, .participants = &.{first} } }, .sync_level = .write };
    state.certified = 1;
    try std.testing.expect(try terminalReplay(a, target.table, home.group_id, ack, state));
    const wrong: Request = .{ .transaction = .{ .acknowledge_many = .{ .txn_id = id, .participants = &.{single} } }, .sync_level = .write };
    try std.testing.expectError(error.InvalidTimelineDecision, terminalReplay(a, target.table, home.group_id, wrong, state));
}

pub fn checkOrderedEnvelope() !void {
    const a = std.testing.allocator;
    const realm: [32]u8 = @splat('a');
    const timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 1, 3);
    const fence: Fence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 10,
        .table_id = 1,
        .topology_epoch = 7,
        .statement_timeline = timeline,
        .route = .{ .group_id = 2, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
    };
    const target: Target = .{
        .table = "docs",
        .fence = &fence,
        .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
    };
    try checkRoster(a, target);
    try checkPreparedSeedVote(a, target);
    try checkOrderedOwnerControl(a, target);
    try checkMergeCopy(a, target);
    try checkOrderedRows(a, target);
    try checkHistoryRefusal(target);
}

fn checkMergeCheckpoints(temp: std.mem.Allocator, target: Target, prior: visibility.Progress, bounds: [32]u8, context: MergeCopy.types.MergeReplicationContext) !void {
    var request = Request{ .sync_level = .write, .timestamp_ns = 5, .merge_replication = context };
    for ([_]MergeCopy.types.MergeReplicationCheckpoint.Kind{ .begin_copy, .bootstrap_complete, .rollback }) |kind| {
        request.merge_checkpoint = .{
            .kind = kind,
            .transition_id = 8,
            .donor_group_id = 3,
            .receiver_group_id = 2,
            .receiver_base_start = "",
            .receiver_base_end = "m",
            .merged_start = "",
            .merged_end = "",
            .copy_attempt = context.copy_attempt,
            .bootstrap_applied_index = if (kind == .bootstrap_complete) 55 else 0,
            .timeline_version_floor = 9007199254740995,
            .page_source = .{ .namespace = context.identity_namespace, .applied_index = 55, .pin_digest = @splat(8) },
            .page_receiver_namespace = context.identity_namespace,
        };
        try std.testing.expectError(error.InvalidTimelineOwner, MergeCopy.encode(temp, target, prior, bounds, request));
        request.merge_checkpoint.?.timeline_sibling_domain = prior.owner.incarnation;
        try std.testing.expectError(error.InvalidTimelineOwner, MergeCopy.encode(temp, target, prior, bounds, request));
        request.merge_checkpoint.?.timeline_sibling_domain = @splat(0xbb);
        const control = try MergeCopy.encode(temp, target, prior, bounds, request);
        try std.testing.expect(isMergeCopy(control) and looksLikeEntry(control));
        var checked = try decode(temp, target, control);
        defer checked.deinit(temp);
        const payload = try Stamp.decode(&checked.stamp, target.fence);
        const captured = try MergeCopy.parse(temp, target.fence, payload.merge_copy, checked.merge_copy_body.?);
        try std.testing.expectEqualDeep(request.merge_checkpoint, captured.request.merge_checkpoint);
        try std.testing.expect(checked.rows == null and !checked.closes_frontier and checked.independentStorageApply());
        try std.testing.expect(checked.needsGraphReplayIndexes());
        request.merge_checkpoint.?.timeline_dag_page = "ledger\x00\xff";
        if (kind != .begin_copy) {
            try std.testing.expectError(error.InvalidMergeCheckpoint, MergeCopy.encode(temp, target, prior, bounds, request));
            continue;
        }
        const ledger = try MergeCopy.encode(temp, target, prior, bounds, request);
        var owned = try decode(temp, target, ledger);
        defer owned.deinit(temp);
        const stamp = try Stamp.decode(&owned.stamp, target.fence);
        const step = try MergeCopy.parse(temp, target.fence, stamp.merge_copy, owned.merge_copy_body.?);
        try std.testing.expectEqualDeep(request.merge_checkpoint, step.request.merge_checkpoint);
        try std.testing.expect(!std.meta.eql(stamp.merge_copy, payload.merge_copy));
        try std.testing.expectError(error.InvalidTimelineRecord, MergeCopy.parse(temp, target.fence, payload.merge_copy, owned.merge_copy_body.?));
    }
    request.merge_checkpoint.?.timeline_dag_page = null;
    try std.testing.expectError(error.InvalidTimelineOwner, MergeCopy.encode(temp, target, prior, @splat(7), request));
}

fn checkMergeCopy(a: std.mem.Allocator, target: Target) !void {
    const namespace = local.storage_db_doc_identity_namespace.Namespace{ .table_id = 1, .shard_id = 2, .range_id = 3 };
    const binding = visibility.Binding{ .root = 44, .namespace = namespace };
    const prior = visibility.Progress{
        .owner = .{ .lineage = target.fence.statement_timeline.?.lineage, .incarnation = binding.domain().? },
        .position = .{ .term = 4, .index = 22 },
        .last = Time.tick(7),
        .closed = Time.tick(10),
    };
    const bounds = local.storage_statement_read_fence.RankedRead.rangeDigest("", "m");
    const context = MergeCopy.types.MergeReplicationContext{
        .transition_id = 8,
        .donor_group_id = 3,
        .receiver_group_id = 2,
        .identity_namespace = namespace,
        .copy_attempt = .{ .donor_term = 6, .sequence = 4 },
    };
    var request = Request{ .sync_level = .write, .timestamp_ns = 5, .merge_replication = context };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    try checkMergeCheckpoints(temp, target, prior, bounds, context);
    request.deletes = &.{ "s", "t" };
    const cleanup = try MergeCopy.encode(temp, target, prior, bounds, request);
    var deletion = try decode(a, target, cleanup);
    defer deletion.deinit(a);
    const original = "{ \"n\" : 9007199254740993, \"f\" : 1.000e-3 }";
    request.writes = &.{.{ .key = "x\x00y", .value = original }};
    try std.testing.expectError(error.InvalidBatchRequest, MergeCopy.encode(temp, target, prior, bounds, request));
    request.deletes = &.{};
    try std.testing.expectError(error.InvalidBatchRequest, MergeCopy.encode(temp, target, prior, bounds, request));
    request.writes = &.{};
    const documents = [_]MergeCopy.Document{
        .{ .key = "x\x00y", .value = original, .timestamp = MergeCopy.Timestamp.init(9007199254740994, -(@as(i128, 1) << 83)) },
        .{ .key = "z", .value = "{}", .timestamp = null },
    };
    request.activate_range_tracking = true;
    try std.testing.expectError(error.InvalidBatchRequest, MergeCopy.encodeDocuments(temp, target, prior, bounds, request, &documents));
    request.activate_range_tracking = false;
    request.merge_replication.?.identity_namespace.range_id += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, MergeCopy.encodeDocuments(temp, target, prior, bounds, request, &documents));
    request.merge_replication = context;
    try std.testing.expectError(error.InvalidReplicatedBatch, MergeCopy.encodeDocuments(temp, target, prior, bounds, request, &.{}));
    const page = try MergeCopy.encodeDocuments(temp, target, prior, bounds, request, &documents);
    var decoded = try decode(a, target, page);
    defer decoded.deinit(a);
    const body = decoded.merge_copy_body.?;
    const hash = (try Stamp.decode(&decoded.stamp, target.fence)).merge_copy;
    try std.testing.expectError(error.InvalidTimelineRecord, MergeCopy.parse(temp, target.fence, hash, deletion.merge_copy_body.?));
    var indexed = documents;
    const vectors = [_]MergeCopy.Vector{.{
        .key = try local.storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(temp, "z", "dense"),
        .value = try local.storage_db_enrichment_artifact_codec.encodeAuthoredDenseEmbeddingAlloc(temp, &.{ 1, 0 }),
    }};
    indexed[1].vectors = &vectors;
    var copied = try decode(a, target, try MergeCopy.encodeDocuments(temp, target, prior, bounds, request, &indexed));
    defer copied.deinit(a);
    const indexed_hash = (try Stamp.decode(&copied.stamp, target.fence)).merge_copy;
    const indexed_body = copied.merge_copy_body.?;
    try std.testing.expectError(error.InvalidTimelineRecord, MergeCopy.parse(temp, target.fence, hash, indexed_body));
    const checked = try MergeCopy.parse(temp, target.fence, indexed_hash, indexed_body);
    const aligned = checked.request.timeline_merge_vectors;
    try std.testing.expectEqual(@as(usize, 2), aligned.len);
    try std.testing.expectEqual(@as(usize, 0), aligned[0].len);
    try std.testing.expectEqualDeep(indexed[1].vectors, aligned[1]);
    var forged = request;
    forged.timeline_merge_vectors = aligned;
    try std.testing.expectError(error.InvalidBatchRequest, MergeCopy.encodeDocuments(temp, target, prior, bounds, forged, &documents));
    try std.testing.expectError(error.InvalidBatchRequest, checkOwner(target.fence, forged));
    try std.testing.expectError(error.InvalidBatchRequest, literalEnvelope(forged));
    const unwrapped = try record_reader.parseFromSliceLeaky(MergeCopy.Envelope, temp, page, .{});
    const bare = try std.json.Stringify.valueAlloc(temp, unwrapped.statement_merge_copy, .{ .emit_null_optional_fields = true });
    try std.testing.expectError(error.InvalidTimelineRecord, decode(a, target, bare));
    try std.testing.expectError(error.UnsupportedTimelineEffect, decodeRows(a, .{ .merge_copy = hash }, body));

    try checkMergeReplay(a, target, binding, prior, bounds, &decoded, original);
}

fn checkMergeReplay(a: std.mem.Allocator, target: Target, binding: visibility.Binding, prior: visibility.Progress, bounds: [32]u8, decoded: *const Owned, comptime original: []const u8) !void {
    const Position = local.storage_db_apply_receipts.OrderedApplyReceipt;
    const body = decoded.merge_copy_body.?;
    const Owner = struct {
        mounted: visibility.TimelineProbe,
        expected_bounds: [32]u8,
        applied: usize = 0,
        rejection: ?visibility.Rejection = null,
        busy: bool = false,

        pub fn probeMountedTimeline(self: *@This(), lineage: [16]u8, expected: ?[32]u8) !?visibility.TimelineProbe {
            if (!std.meta.eql(lineage, self.mounted.progress.owner.lineage) or !std.meta.eql(expected.?, self.expected_bounds)) return error.InvalidTimelineOwner;
            return self.mounted;
        }
        pub fn timelineRejection(self: *@This(), _: Position, _: [16]u8) !?visibility.Rejection {
            return self.rejection;
        }
        pub fn recordTimelineRejectionWithAdmission(self: *@This(), position: Position, _: [16]u8, reason: visibility.Rejection, _: local.storage_db_types.mutation_admission.Ordered) !void {
            if (self.busy) return error.RaftApplyWriterUnavailable;
            self.rejection = reason;
            self.mounted.progress.position = position;
        }
        pub fn applyOrderedTimelineMutationWithAdmission(self: *@This(), rows: Request, position: Position, clock: visibility.RowClock, bypass: bool, order: local.storage_db_types.mutation_admission.Ordered) anyerror!?[16]u8 {
            const worker = order.worker;
            try rows.requireTimelineMerge();
            try std.testing.expect(bypass and worker);
            try std.testing.expectEqual(rows.timestamp_ns, clock.physical);
            try std.testing.expectEqualStrings("x\x00y", rows.writes[0].key);
            try std.testing.expectEqualStrings(original, rows.writes[0].value);
            try std.testing.expectEqual(@as(usize, 2), rows.timeline_merge_timestamps.len);
            try std.testing.expectEqual(@as(u64, 9007199254740994), rows.timeline_merge_timestamps[0].?.version);
            try std.testing.expectEqual(-(@as(i128, 1) << 83), rows.timeline_merge_timestamps[0].?.sourceNs());
            try std.testing.expect(rows.timeline_merge_timestamps[1] == null);
            self.applied += 1;
            self.mounted.progress.position = position;
            return null;
        }
    };
    const next = Position{ .term = 5, .index = 24 };
    var live = Owner{ .expected_bounds = bounds, .mounted = .{ .binding = binding, .progress = prior } };
    try applyMergeCopy(a, &live, target.fence, next, &decoded.stamp, body, true, true);
    try applyMergeCopy(a, &live, target.fence, next, &decoded.stamp, body, true, true);
    try std.testing.expectEqual(1, live.applied);
    var late = Owner{ .expected_bounds = bounds, .mounted = .{ .binding = binding, .progress = prior }, .busy = true };
    late.mounted.progress.closed = Time.tick(11);
    try std.testing.expectError(error.InvalidTimelineRecord, applyMergeCopy(a, &late, target.fence, next, &decoded.stamp, body, true, true));
    late.mounted.progress.position.index += 1;
    try std.testing.expectError(error.RaftApplyWriterUnavailable, applyMergeCopy(a, &late, target.fence, next, &decoded.stamp, body, true, true));
    try std.testing.expect(late.rejection == null);
    late.busy = false;
    for (0..2) |_| try std.testing.expectError(error.TimelineVersionConflict, applyMergeCopy(a, &late, target.fence, next, &decoded.stamp, body, true, true));
    try std.testing.expectEqual(0, late.applied);
    try std.testing.expectEqualDeep(next, late.mounted.progress.position);
    try std.testing.expectEqual(prior.last, late.mounted.progress.last);
    try std.testing.expectEqual(Time.tick(11), late.mounted.progress.closed);
}

fn checkGraphReservation(a: std.mem.Allocator, target: Target, ordinary: []const u8, plain_close: []const u8) !void {
    const fingerprint = request_identity.digest(ordinary);
    const tag = request_identity.graphReservation(fingerprint);
    const through = local.storage_statement_read_fence.timeline.Time.tick(15);
    const bytes = try graphReservation(a, target, 55, through, fingerprint);
    defer a.free(bytes);
    try std.testing.expect(looksLikeEntry(bytes));
    try std.testing.expectEqual(tag, (try request_identity.fromAdmitted(bytes)).?);
    var claim = try decode(a, target, bytes);
    defer claim.deinit(a);
    try std.testing.expect(claim.closes_frontier and claim.rows == null and claim.independentStorageApply());
    try std.testing.expectEqual(through, (try Stamp.decode(&claim.stamp, target.fence)).close);
    var wrong_root = target;
    wrong_root.descriptor.lsm_root_generation += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, decode(a, wrong_root, bytes));

    try std.testing.expectEqualDeep(try local.storage_db_types.ClientReceipt.init(target.table, target.fence.route.group_id, 55, tag), claim.client_receipt.?);
    const fields = (try request_identity.Statement.decode(bytes)).?.fields;
    const untagged = try std.mem.concat(a, u8, &.{ "{", fields });
    defer a.free(untagged);
    try std.testing.expect(!looksLikeEntry(untagged));
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, untagged));
    const substituted = try request_identity.Statement.encode(a, 55, fingerprint, untagged);
    defer a.free(substituted);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, substituted));
    const bare = try request_identity.Statement.encode(a, 55, tag, plain_close);
    defer a.free(bare);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, bare));
    const nested = try request_identity.Statement.encode(a, 55, tag, bytes);
    defer a.free(nested);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, nested));
    const noncanonical = try std.mem.concat(a, u8, &.{ bytes, " " });
    defer a.free(noncanonical);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, noncanonical));

    // Even a valid tag cannot authorize a document payload or a second claim.
    const inner = try record_reader.parseFromSlice(Wire, a, ordinary, .{});
    defer inner.deinit();
    var substituted_claim = GraphClaim{ .statement_graph_reservation = fingerprint, .close = inner.value };
    const rows = try substituted_claim.tagged(a, 55);
    defer a.free(rows);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, rows));
    substituted_claim.close.statement_rows = null;
    const masquerading = try substituted_claim.tagged(a, 55);
    defer a.free(masquerading);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, masquerading));
    const label = "\"close\":";
    const offset = std.mem.indexOf(u8, bytes, label).? + label.len;
    const wrapped = try std.mem.concat(a, u8, &.{ bytes[0..offset], bytes, "}" });
    defer a.free(wrapped);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, wrapped));
}

fn checkHistoryRefusal(target: Target) !void {
    const Receipt = local.storage_db_apply_receipts.OrderedApplyReceipt;
    const Ordered = local.storage_db_types.mutation_admission.Ordered;
    const Owner = struct {
        order: Ordered,
        attempts: usize = 0,
        failure: anyerror = error.HistoryFull,
        fail_marker: bool = false,
        bytes: [17]u8 = @splat(0),
        size: usize = 0,

        pub fn statementBinding(_: *const @This()) visibility.Binding {
            return .{ .root = 1, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } };
        }
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualSlices(u8, &visibility.rejection_key, key);
            if (self.size == 0) return error.NotFound;
            return self.bytes[0..self.size];
        }
        pub fn timelineRejection(self: *@This(), position: Receipt, _: [16]u8) !?visibility.Rejection {
            return visibility.rejection(self, position);
        }
        pub fn recordTimelineRejectionWithAdmission(self: *@This(), position: Receipt, _: [16]u8, reason: visibility.Rejection, order: Ordered) !void {
            try std.testing.expectEqualDeep(self.order, order);
            try std.testing.expectEqual(visibility.Rejection.history_full, reason);
            try std.testing.expectEqual(0, self.size);
            if (self.fail_marker) return error.NoSpaceLeft;
            self.size = reason.encode(position, &self.bytes).len;
        }
        pub fn applyOrderedTimelineMutationWithAdmission(self: *@This(), _: Request, _: Receipt, _: visibility.RowClock, _: bool, order: Ordered) anyerror!?[16]u8 {
            try std.testing.expectEqualDeep(self.order, order);
            self.attempts += 1;
            return self.failure;
        }
        pub fn applyOrderedTimelineCloseWithAdmission(_: *@This(), _: Receipt, _: anytype, _: anytype, _: Ordered) !void {
            return error.InvalidTimelineRecord;
        }
    };
    const fence = target.fence;
    const receipt: Receipt = .{ .index = 38, .term = 1 };
    const stamp = try Stamp.encode(fence, .{ .rows = .{ .lineage = fence.statement_timeline.?.lineage, .physical = 93 } });
    const rows: Request = .{ .source_producer = .ordinary, .deletes = &.{"doc"} };
    for ([_]Ordered{ .{}, .{ .worker = true, .client = .{ .key = @splat(2), .digest = @splat(3) } } }) |order| {
        var owner: Owner = .{ .order = order, .fail_marker = true };
        try std.testing.expectError(error.NoSpaceLeft, applyMutationWithAdmission(&owner, fence, receipt, &stamp, rows, false, order));
        try std.testing.expectEqual(0, owner.size);
        owner.fail_marker = false;
        try std.testing.expectError(error.TimelineHistoryFull, applyMutationWithAdmission(&owner, fence, receipt, &stamp, rows, false, order));
        // The consumer may have drained before delivery of the reply.
        // Replay the marker instead of evaluating the row again.
        owner.failure = error.UnexpectedReplay;
        try std.testing.expectError(error.TimelineHistoryFull, applyMutationWithAdmission(&owner, fence, receipt, &stamp, rows, false, order));
        try std.testing.expectEqual(2, owner.attempts);
    }
    var owner: Owner = .{ .order = .{} };
    var control = rows;
    control.activate_range_tracking = true;
    try std.testing.expectError(error.HistoryFull, applyMutation(&owner, fence, receipt, &stamp, control, false));
    for ([_]anyerror{ error.NoSpaceLeft, error.DiskQuota, error.RaftApplyWriterUnavailable, error.DurabilityOutcomeUnknown }) |failure| {
        owner.failure = failure;
        try std.testing.expectError(failure, applyMutation(&owner, fence, receipt, &stamp, rows, false));
    }
    try std.testing.expectEqual(0, owner.size);
}

fn checkOrderedRows(a: std.mem.Allocator, initial: Target) !void {
    var target = initial;
    const fence = initial.fence.*;
    const timeline = fence.statement_timeline.?;
    {
        var baseline = target;
        baseline.descriptor.schema_json = "{\"version\":1}";
        var later = fence;
        later.catalog_revision += 1;
        var updated = baseline;
        updated.fence = &later;
        updated.descriptor.schema_json = "{\"version\":2}";
        updated.descriptor.indexes_json = "{}";
        try std.testing.expectEqual(try baseline.admissionDigest(a), try updated.admissionDigest(a));
        var wrong_schema = updated;
        wrong_schema.descriptor.schema_json = baseline.descriptor.schema_json;
        try std.testing.expect(!std.meta.eql(try wrong_schema.catalogDigest(a), try updated.catalogDigest(a)));
        const schema_close = Stamp.Payload{ .close = local.storage_statement_read_fence.timeline.Time.tick(1) };
        const entry = try encode(a, updated, schema_close, null);
        defer a.free(entry);
        var replay = try decode(a, baseline, entry);
        defer replay.deinit(a);
        const admitted = replay.applyDescriptor(baseline.descriptor);
        try std.testing.expectEqualStrings(updated.descriptor.schema_json, admitted.schema_json);
        try std.testing.expectEqualStrings(updated.descriptor.indexes_json, admitted.indexes_json);
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, wrong_schema, entry));
        var wrong_root = baseline;
        wrong_root.descriptor.lsm_root_generation += 1;
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, wrong_root, entry));
        // A freshly mounted index need not be present at the frozen route's
        // catalog revision. The serialized control must replay on that route.
        var mounted = updated;
        mounted.fence = baseline.fence;
        const mixed = try encode(a, mounted, schema_close, null);
        defer a.free(mixed);
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, baseline, mixed));
        const handoff = try baseline.forHandoff(a, mounted);
        try std.testing.expectEqual(try baseline.admissionDigest(a), handoff.digest);
        const control = try encode(a, handoff.target, schema_close, null);
        defer a.free(control);
        var decoded_control = try decode(a, baseline, control);
        defer decoded_control.deinit(a);
        try std.testing.expectError(error.InvalidTimelineOwner, baseline.forHandoff(a, wrong_root));
        updated.descriptor.schema_json = "invalid";
        const invalid = try encode(a, updated, schema_close, null);
        defer a.free(invalid);
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, baseline, invalid));
    }
    {
        var later = fence;
        later.catalog_revision += 1;
        var indexed = target;
        indexed.fence = &later;
        indexed.descriptor.indexes_json = "{}";
        try std.testing.expectEqual(try target.admissionDigest(a), try indexed.admissionDigest(a));
        try std.testing.expect(!std.meta.eql(try target.catalogDigest(a), try indexed.catalogDigest(a)));
        const entry = try encode(a, indexed, .{ .close = local.storage_statement_read_fence.timeline.Time.tick(1) }, null);
        defer a.free(entry);
        var replay = try decode(a, target, entry);
        defer replay.deinit(a);
        try std.testing.expectEqualStrings("{}", replay.catalog.indexes_json);
        // A full mounted descriptor matched the retired wire layout, but it
        // cannot attest which catalog the proposer held for this entry.
        const full = try std.json.Stringify.valueAlloc(a, indexed.descriptor, .{});
        defer a.free(full);
        const no_catalog = try std.json.Stringify.valueAlloc(a, .{
            .table = indexed.table,
            .batch = @as(?u8, null),
            .statement_v1 = replay.stamp,
            .descriptor_json = full,
            .statement_rows = @as(?[]const u8, null),
        }, .{ .emit_null_optional_fields = true });
        defer a.free(no_catalog);
        try std.testing.expectError(error.MissingField, decode(a, indexed, no_catalog));
        indexed.descriptor.indexes_json = "";
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, indexed, entry));
        later.catalog_revision += 1;
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, indexed, entry));
        indexed.fence = &fence;
        indexed.descriptor.lsm_root_generation += 1;
        try std.testing.expectError(error.InvalidTimelineOwner, decode(a, indexed, entry));
    }
    const payload: Stamp.Payload = .{ .rows = .{ .lineage = timeline.lineage, .physical = 9007199254740993, .dependency = @fromBackingInt(1 << 98) } };
    for ([_]@FieldType(TopologyControl.topology.Command, "action"){ .begin, .release, .cancel }) |action| {
        var backup = TopologyControl{ .fence = .{ .transition_id = 1, .attempt = 1, .owner_group_id = 2, .peer_group_id = 2, .role = .backup_snapshot, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .catalog_digest = @splat(3) }, .action = action };
        const wire = try backup.encode(a, target);
        defer a.free(wire);
        var recovered = try decode(a, target, wire);
        defer recovered.deinit(a);
        try std.testing.expect(recovered.rows == null and recovered.topology_body != null);
        try std.testing.expect(!recovered.independentStorageApply());
        const control = try Stamp.decode(&recovered.stamp, &fence);
        const decoded = try TopologyControl.parse(a, &fence, control.topology, recovered.topology_body.?);
        try std.testing.expectEqual(action, decoded.relational_topology.?.action);
        var mixed = decoded;
        mixed.sync_level = .full_index;
        try std.testing.expectError(error.InvalidBatchRequest, validateBackup(mixed, &fence));
        mixed = decoded;
        mixed.activate_range_tracking = true;
        try std.testing.expectError(error.InvalidBatchRequest, validateBackup(mixed, &fence));
        mixed = decoded;
        mixed.relational_topology.?.fence.role = .rewrite_source;
        try std.testing.expectError(error.InvalidBatchRequest, validateBackup(mixed, &fence));
        try std.testing.expectError(error.InvalidTimelineRecord, TopologyControl.parse(a, &fence, control.topology, "{}"));
        backup.fence.owner_group_id = 7;
        backup.fence.peer_group_id = 7;
        try std.testing.expectError(error.InvalidTimelineOwner, backup.encode(a, target));
    }
    const close: Stamp.Payload = .{ .close = @fromBackingInt(1 << 99) };
    var req: Request = .{ .timestamp_ns = 17, .writes = &.{.{ .key = "x", .value = "{}" }} };
    if (comptime @hasField(Request, "source_producer")) req.source_producer = .ordinary;
    try requireControlEnvelope(&.{});
    try std.testing.expectError(error.UnsupportedTimelineEffect, requireControlEnvelope(&req));
    try std.testing.expectError(error.UnsupportedTimelineEffect, requireControlEnvelope(&.{ .row_policy_database = "other" }));
    try std.testing.expectError(error.UnsupportedTimelineEffect, requireControlEnvelope(&.{ .schema_version = 9 }));
    var conditional = req;
    conditional.predicates = &.{.{ .key = "x", .expected_version = 9 }};
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, conditional));
    try std.testing.expect(!looksLikeEntry("{\"table\":\"docs\",\"batch\":{\"x\":0,\"batch\":null,\"statement_v1\":0}}"));
    const encoded = try encode(a, target, payload, req);
    defer a.free(encoded);
    const Collector = struct {
        fn report(_: *anyopaque, _: []const u8) void {
            unreachable;
        }
    };
    var public_req = req;
    public_req.seed_report = .{ .ptr = &target, .report = Collector.report };
    const reported = try encode(a, target, payload, public_req);
    defer a.free(reported);
    try std.testing.expectEqualSlices(u8, encoded, reported);
    try std.testing.expect(public_req.seed_report != null);
    public_req.predicates = conditional.predicates;
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, public_req));
    try std.testing.expect(looksLikeEntry(encoded));
    const identities = @import("../replication/request_identity.zig");
    {
        // SQL may need to enroll range tracking before capturing its first
        // statement on a restored document table. It is a stamped control,
        // without an ordinary producer, row time or client identity.
        var marker: Request = .{ .activate_range_tracking = true };
        const command = try encode(a, target, payload, marker);
        defer a.free(command);
        var decoded = try decode(a, target, command);
        defer decoded.deinit(a);
        try std.testing.expect(decoded.rows.?.req.activate_range_tracking);
        try std.testing.expect(!decoded.needsGraphReplayIndexes());
        try std.testing.expect(decoded.independentStorageApply());
        marker.timestamp_ns = 1;
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, marker));
        marker.timestamp_ns = 0;
        marker.schema_version = 1;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, marker));
        marker.schema_version = null;
        marker.deletes = &.{"x"};
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, marker));
    }
    {
        var install: Request = .{
            .row_policy_publication = .{
                .table_id = fence.table_id,
                .owner_group_id = fence.route.group_id,
                .expected_generation = 5,
                .expected_catalog_epoch = 9,
                .expected_phase = .pending_install,
                .expected_descriptor_digest = @splat(7),
            },
            .row_policy_install_bundle = "{}",
        };
        const command = try encode(a, target, payload, install);
        defer a.free(command);
        var decoded = try decode(a, target, command);
        defer decoded.deinit(a);
        try std.testing.expectEqualDeep(install.row_policy_publication, decoded.rows.?.req.row_policy_publication);
        try std.testing.expectEqualStrings(install.row_policy_install_bundle, decoded.rows.?.req.row_policy_install_bundle);
        try std.testing.expect(!decoded.needsGraphReplayIndexes());
        install.row_policy_publication.?.owner_group_id += 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, encode(a, target, payload, install));
        install.row_policy_publication.?.owner_group_id = fence.route.group_id;
        install.row_policy_publication.?.table_id += 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, encode(a, target, payload, install));
        install.row_policy_publication.?.table_id = fence.table_id;
        var decision_fence = target.fence.*;
        decision_fence.protocol = Fence.decision_protocol;
        try std.testing.expectError(error.InvalidTimelineOwner, checkOwner(&decision_fence, install));
        install.writes = req.writes;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, install));
        install.writes = &.{};
        install.deletes = &.{"x"};
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, install));
    }
    {
        const ns = fence.route.identity_namespace;
        var notice: Request = .{ .group_source = .{
            .action = .acknowledge_at_local_cut,
            .artifact = "turns",
            .namespace = local.storage_db_online_source_contract.namespaceBytes(.{
                .table_id = ns.table_id,
                .shard_id = ns.shard_id,
                .range_id = ns.range_id,
            }),
            .definition = .{ .table_incarnation = fence.table_id, .configuration = @splat(2) },
            .acknowledge = .{ .document = "doc", .key_base64 = "YQ==", .observed_base64 = "Yg==" },
        } };
        const command = try encode(a, target, payload, notice);
        defer a.free(command);
        var decoded = try decode(a, target, command);
        defer decoded.deinit(a);
        try std.testing.expectEqualDeep(notice.group_source, decoded.rows.?.req.group_source);
        try std.testing.expect(!decoded.needsGraphReplayIndexes());
        notice.group_source.?.namespace[23] ^= 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, encode(a, target, payload, notice));
        notice.group_source.?.namespace[23] ^= 1;
        notice.group_source.?.action = .acknowledge;
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, notice));
    }
    {
        var activation: Request = .{ .sync_level = .write, .activate_range_tracking = true };
        const command = try encode(a, target, payload, activation);
        defer a.free(command);
        var recovered = try decode(a, target, command);
        defer recovered.deinit(a);
        try std.testing.expect(recovered.rows.?.req.activate_range_tracking);
        try std.testing.expectEqual(@as(u64, 0), recovered.rows.?.req.timestamp_ns);
        activation.writes = req.writes;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, activation));
        activation.writes = &.{};
        activation.timestamp_ns = 10;
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, activation));
    }
    {
        const ns = fence.route.identity_namespace;
        var review: Request = .{ .sync_level = .write, .resolver_review = .{
            .namespace = local.storage_db_online_source_contract.namespaceBytes(.{
                .table_id = ns.table_id,
                .shard_id = ns.shard_id,
                .range_id = ns.range_id,
            }),
            .resolver = "concepts",
            .document = "source",
            .source_artifact = "raw",
            .resolution_artifact = "resolved",
            .local_id = "candidate",
            .expected_hash = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            .config_generation = 2,
            .curation_revision = 3,
            .decision = .suppressed,
            .table = "items",
            .key = "",
        } };
        const bytes = try encode(a, target, payload, review);
        defer a.free(bytes);
        var decoded = try decode(a, target, bytes);
        defer decoded.deinit(a);
        try std.testing.expectEqualDeep(review.resolver_review, decoded.rows.?.req.resolver_review);
        review.resolver_review.?.namespace[23] ^= 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, encode(a, target, payload, review));
        review.resolver_review.?.namespace[23] ^= 1;
        review.writes = &.{.{ .key = "injected", .value = "{}" }};
        try std.testing.expectError(error.InvalidResolverCurationRequest, encode(a, target, payload, review));
    }
    {
        const cleanup = (local.storage_db_selected_root.db.types.GraphEndpointCleanupStatus{
            .guards = &.{.{ .endpoint = "01", .generation = 4 }},
            .graph_deletes = &.{.{ .index_name = "links", .source = "00", .target = "01", .edge_type = "link" }},
        }).request();
        const command = try encode(a, target, payload, cleanup);
        defer a.free(command);
        var decoded = try decode(a, target, command);
        defer decoded.deinit(a);
        try std.testing.expect(decoded.needsGraphReplayIndexes());
        try std.testing.expectEqualDeep(cleanup.graph_endpoint_cleanup_guards, decoded.rows.?.req.graph_endpoint_cleanup_guards);
        try std.testing.expectEqualDeep(cleanup.graph_deletes, decoded.rows.?.req.graph_deletes);
        var injected = cleanup;
        injected.deletes = &.{"00"};
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, injected));
        injected = cleanup;
        injected.graph_endpoint_cleanup_guards = &.{};
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, injected));
        injected = cleanup;
        injected.graph_endpoint_cleanup_planned = false;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, injected));
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, close, cleanup));
    }
    {
        const plan: Request = .{ .context_dependency = .{ .reads = &.{.{ .key = "00" }} }, .sync_level = .write };
        const command = try encode(a, target, payload, plan);
        defer a.free(command);
        var decoded = try decode(a, target, command);
        defer decoded.deinit(a);
        try std.testing.expectEqualDeep(plan.context_dependency, decoded.rows.?.req.context_dependency);
        try std.testing.expect(!decoded.needsGraphReplayIndexes());
        const identified_plan = try identities.Statement.encode(a, 55, @splat(9), command);
        defer a.free(identified_plan);
        try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, identified_plan));
        var injected = plan;
        injected.writes = req.writes;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, injected));
        injected = plan;
        injected.context_dependency.?.deletes = &.{"01"};
        try std.testing.expectError(error.InvalidContextDependencyCommand, encode(a, target, payload, injected));
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, close, plan));
    }
    {
        const ns = fence.route.identity_namespace;
        const activation: Request = .{ .dag_source_fence = .{
            .namespace = local.storage_db_online_source_contract.namespaceBytes(.{
                .table_id = ns.table_id,
                .shard_id = ns.shard_id,
                .range_id = ns.range_id,
            }),
            .action = .activation_job,
            .fence = .{ .activation = @splat(2), .snapshot = @splat(3) },
            .activation_job = .{
                .next = .{
                    .fence = .{ .activation = @splat(2), .snapshot = @splat(3) },
                    .catalog_digest = @splat(4),
                    .catalog_epoch = 5,
                    .owner_epoch = 6,
                },
                .plan_json = "{}",
            },
        } };
        const body = try encode(a, target, payload, activation);
        defer a.free(body);
        var recovered = try decode(a, target, body);
        defer recovered.deinit(a);
        try std.testing.expectEqualDeep(activation.dag_source_fence, recovered.rows.?.req.dag_source_fence);
        try std.testing.expect(!recovered.needsGraphReplayIndexes());
        var wrong = activation;
        wrong.dag_source_fence.?.namespace[0] ^= 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, encode(a, target, payload, wrong));
        wrong = activation;
        wrong.writes = req.writes;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, wrong));
        wrong = activation;
        wrong.source_producer = .ordinary;
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, wrong));
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, close, activation));
        const identified_dag = try identities.Statement.encode(a, 55, @splat(8), body);
        defer a.free(identified_dag);
        try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, identified_dag));
    }
    {
        const graph: Request = .{
            .sync_level = .write,
            .leann_record = .{ .index_name = "ann", .record = "immutable" },
        };
        const ordered_graph = try encode(a, target, payload, graph);
        defer a.free(ordered_graph);
        var decoded_graph = try decode(a, target, ordered_graph);
        defer decoded_graph.deinit(a);
        try std.testing.expectEqualStrings("immutable", decoded_graph.rows.?.req.leann_record.?.record);
        try std.testing.expect(!decoded_graph.needsGraphReplayIndexes());
        const tagged_graph = try identities.Statement.encode(a, 55, @splat(8), ordered_graph);
        defer a.free(tagged_graph);
        try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, tagged_graph));
        var mixed_graph = graph;
        mixed_graph.writes = req.writes;
        try std.testing.expectError(error.InvalidBatchRequest, encode(a, target, payload, mixed_graph));
        try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, close, graph));
    }
    {
        const windowed = try identities.Statement.encodeWindowed(a, @splat(7), encoded);
        defer a.free(windowed);
        try std.testing.expect(looksLikeEntry(windowed));
        try std.testing.expectEqualDeep(@as([32]u8, @splat(7)), (try identities.fromAdmitted(windowed)).?);
        var recovered = try decode(a, target, windowed);
        defer recovered.deinit(a);
        try std.testing.expect(recovered.rows != null and recovered.client_receipt == null);
        const nested_window = try identities.Statement.encodeWindowed(a, @splat(7), windowed);
        defer a.free(nested_window);
        try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, nested_window));
    }
    const tagged = try identities.Statement.encode(a, 55, @splat(7), encoded);
    defer a.free(tagged);
    try std.testing.expect(looksLikeEntry(tagged));
    var identified = try decode(a, target, tagged);
    defer identified.deinit(a);
    try std.testing.expectEqual(17, identified.rows.?.req.timestamp_ns);
    try std.testing.expect(identified.independentStorageApply());
    try std.testing.expectEqualDeep(try local.storage_db_types.ClientReceipt.init(target.table, target.fence.route.group_id, 55, @splat(7)), identified.client_receipt.?);
    try std.testing.expectError(error.InvalidReplicatedBatch, identities.Statement.encode(a, 0, @splat(7), encoded));
    const no_id = try identities.addToBatch(a, @splat(7), encoded);
    defer a.free(no_id);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, no_id));
    const nested = try identities.Statement.encode(a, 55, @splat(8), tagged);
    defer a.free(nested);
    try std.testing.expect(!looksLikeEntry(nested));
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, nested));
    const plain_close = try encode(a, target, .{ .close = local.storage_statement_read_fence.timeline.Time.tick(15) }, null);
    defer a.free(plain_close);
    try checkGraphReservation(a, target, encoded, plain_close);
    {
        const claim = WorkClaim{ .previous = 8, .node = 2 };
        const work = try claim.atStatement(a, plain_close);
        defer a.free(work);
        try std.testing.expect(looksLikeEntry(work));
        try std.testing.expectEqualDeep(claim, (try WorkClaim.entry(work)).?.claim);
        try std.testing.expectEqualDeep(claim, (try WorkClaim.entry(&claim.encode())).?.claim);
        try std.testing.expectError(error.InvalidShardWorkClaim, decode(a, target, work[0..12]));
        var entry = try decode(a, target, work);
        defer entry.deinit(a);
        try std.testing.expect(entry.closes_frontier and entry.rows == null);
        const invalid = try claim.atStatement(a, encoded);
        defer a.free(invalid);
        try std.testing.expectError(error.InvalidShardWorkClaim, decode(a, target, invalid));
    }
    const windowed_close = try identities.Statement.encodeWindowed(a, @splat(7), plain_close);
    defer a.free(windowed_close);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, windowed_close));
    const tagged_close = try identities.Statement.encode(a, 55, @splat(8), plain_close);
    defer a.free(tagged_close);
    try std.testing.expectError(error.InvalidReplicatedBatch, decode(a, target, tagged_close));
    if (@import("raft_batch.zig").decode(a, encoded)) |legacy| {
        var unsafe = legacy;
        unsafe.deinit(a);
        return error.LegacyDecoderAcceptedTimeline;
    } else |err| if (err == error.OutOfMemory) return err;
    // A mixed envelope must not downgrade to an ordinary write or barrier.
    inline for (.{ "statement_v1", "statement_rows" }) |key| {
        inline for (.{ "\"batch\":{}", "\"protocol_barrier\":1" }) |effect| {
            const mixed = "{\"table\":\"docs\",\"" ++ key ++ "\":null," ++ effect ++ "}";
            try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, @import("raft_batch.zig").decode(a, mixed));
        }
    }
    const route = @import("statement_route.zig");
    const record = route.Record{ .logical_digest = @splat(7), .bounds = local.storage_statement_read_fence.RankedRead.rangeDigest("", ""), .installed = .{ .term = 4, .index = 21 }, .table = target.table, .descriptor = target.descriptor, .fence = fence };
    const control = try record.encode(a, 2);
    defer a.free(control);
    try std.testing.expectError(error.InvalidTimelineOwner, route.decode(a, 3, control));
    var recovered = try route.decode(a, 2, control);
    defer recovered.deinit();
    control[32] ^= 1;
    try std.testing.expectError(error.InvalidTimelineRecord, route.decode(a, 2, control));
    try std.testing.expectError(error.InvalidTimelinePosition, recovered.value.forEntry(2, record.installed));
    try std.testing.expectError(error.InvalidTimelinePosition, recovered.value.forEntry(2, .{ .term = 3, .index = 22 }));
    const restored = try recovered.value.forEntry(2, .{ .term = 5, .index = 22 });
    var decoded = try decode(a, restored, encoded);
    defer decoded.deinit(a);
    try std.testing.expectEqualDeep(payload, try Stamp.decode(&decoded.stamp, &fence));
    try std.testing.expectEqual(17, decoded.rows.?.req.timestamp_ns);
    try std.testing.expect(decoded.needsGraphReplayIndexes());
    try std.testing.expect(decoded.independentStorageApply());
    const closed = try encode(a, target, close, null);
    defer a.free(closed);
    var idle = try decode(a, target, closed);
    defer idle.deinit(a);
    try std.testing.expect(idle.rows == null);
    try std.testing.expect(idle.independentStorageApply());
    const wrapped = try (SourceControl{ .transition = 1, .attempt = 1, .destination = target.fence.route.group_id + 1, .prior = @splat(1), .boundary = "m" }).encode(a, closed);
    defer a.free(wrapped);
    var rollback = try decode(a, target, wrapped);
    defer rollback.deinit(a);
    try std.testing.expect(!rollback.independentStorageApply());
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, close, req));
    try std.testing.expectError(error.MissingTimelineRows, encode(a, target, payload, null));
    req.activate_range_tracking = true;
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, req));
    target.descriptor.lsm_root_generation += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, decode(a, target, encoded));
    target.descriptor.identity.range_id += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, encode(a, target, close, null));
}
