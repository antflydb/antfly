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

//! Apply-only envelope for activated roots on main and v0.3.x.
//! A distinct all-member capability must be active before append or apply.
//! The caller supplies the descriptor and fence at this log position.
//! No new external BatchRequest fields or fallback to an unstamped batch.

const std = @import("std");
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

    /// Bind admission to exactly what the follower decoder compares.
    /// Use the canonical fixed payload to omit client deadlines, local
    /// mount identities and unrelated catalog revision changes.
    pub fn admissionDigest(self: Target, a: std.mem.Allocator) ![32]u8 {
        const projection = try encode(a, self, .{ .close = local.storage_statement_read_fence.timeline.Time.tick(1) }, null);
        defer a.free(projection);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(projection, &digest, .{});
        return digest;
    }

    pub fn validate(self: Target) !void {
        try self.fence.validate();
        const d = self.descriptor;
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
};

pub const Owned = struct {
    stamp: Stamp.Bytes,
    rows: ?batch.OwnedBatchRequest,

    pub fn deinit(self: *Owned, a: std.mem.Allocator) void {
        if (self.rows) |*r| r.deinit(a);
        self.* = undefined;
    }
};

fn check(payload: Stamp.Payload, rows: ?Request) !void {
    switch (payload) {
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
            if (req.transforms.len != 0 or req.predicates.len != 0 or req.schema_version != null or
                req.row_policy_principal_proof.len != 0 or req.row_policy_database.len != 0 or
                req.row_policy_admitted_at_seconds != 0) return error.UnsupportedTimelineEffect;
        },
    }
}

pub fn decodeRows(a: std.mem.Allocator, payload: Stamp.Payload, body: ?[]const u8) !?batch.OwnedBatchRequest {
    if (body) |json| {
        if (payload != .rows) return error.UnsupportedTimelineEffect;
        var parsed = try batch.parseInternalBatchRequest(a, json);
        errdefer parsed.deinit(a);
        try check(payload, parsed.req);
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

pub fn encode(a: std.mem.Allocator, target: Target, payload: Stamp.Payload, rows: ?Request) ![]u8 {
    try target.validate();
    try check(payload, rows);
    const header = try Stamp.encode(target.fence, payload);
    const descriptor = try std.json.Stringify.valueAlloc(a, target.descriptor, .{});
    defer a.free(descriptor);
    const body = if (rows) |req| try batch.encodeBatchRequest(a, req) else null;
    defer if (body) |json| a.free(json);
    // Never append an entry which the corresponding reader would reject.
    if (try decodeRows(a, payload, body)) |owned| {
        var parsed = owned;
        parsed.deinit(a);
    }
    const wire = Wire{ .table = target.table, .batch = null, .statement_v1 = header, .descriptor_json = descriptor, .statement_rows = body };
    const out = try std.json.Stringify.valueAlloc(a, wire, .{ .emit_null_optional_fields = true });
    errdefer a.free(out);
    if (out.len > max_bytes) return error.InvalidReplicatedBatch;
    return out;
}

/// Fast dispatch for the canonical internal wire shape. The strict
/// decoder still verifies every field and the independent binding.
/// Noncanonical forms are rejected by the legacy envelope parser.
pub fn looksLikeEntry(data: []const u8) bool {
    const prefix = "{\"table\":\"";
    if (!std.mem.startsWith(u8, data, prefix)) return false;
    // At most six encoded bytes per byte of a validated table name.
    // A nested lookalike in a legacy row never selects this dispatcher.
    var i = prefix.len;
    while (i < @min(data.len, prefix.len + 6 * 1024 + 1)) : (i += 1) {
        switch (data[i]) {
            '\\' => i += 1,
            '"' => return std.mem.startsWith(u8, data[i + 1 ..], ",\"batch\":null,\"statement_v1\":"),
            else => {},
        }
    }
    return false;
}

pub fn decode(a: std.mem.Allocator, target: Target, bytes: []const u8) !Owned {
    if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
    try target.validate();
    var parsed = try std.json.parseFromSlice(Wire, a, bytes, .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    const wire = parsed.value;
    if (wire.batch != null or !std.mem.eql(u8, wire.table, target.table)) return error.InvalidReplicatedBatch;
    const payload = try Stamp.decode(&wire.statement_v1, target.fence);
    const descriptor = try std.json.Stringify.valueAlloc(a, target.descriptor, .{});
    defer a.free(descriptor);
    if (!std.mem.eql(u8, descriptor, wire.descriptor_json)) return error.InvalidTimelineOwner;
    return .{ .stamp = wire.statement_v1, .rows = try decodeRows(a, payload, wire.statement_rows) };
}

/// Replay only while holding the descriptor lease for this log position.
/// The caller must supply the authenticated target independently of bytes.
pub fn apply(a: std.mem.Allocator, db: anytype, target: Target, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, bytes: []const u8, bypass: bool) !void {
    var owned = try decode(a, target, bytes);
    defer owned.deinit(a);
    const rows = if (owned.rows) |value| value.req else null;
    try Stamp.apply(db, target.fence, receipt, &owned.stamp, rows, bypass);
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
    var target: Target = .{
        .table = "docs",
        .fence = &fence,
        .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
    };
    const payload: Stamp.Payload = .{ .rows = .{ .lineage = timeline.lineage, .physical = 9007199254740993, .dependency = @fromBackingInt(1 << 98) } };
    const close: Stamp.Payload = .{ .close = @fromBackingInt(1 << 99) };
    var req: Request = .{ .timestamp_ns = 17, .writes = &.{.{ .key = "x", .value = "{}" }} };
    if (comptime @hasField(Request, "source_producer")) req.source_producer = .ordinary;
    var conditional = req;
    conditional.predicates = &.{.{ .key = "x", .expected_version = 9 }};
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, conditional));
    try std.testing.expect(!looksLikeEntry("{\"table\":\"docs\",\"batch\":{\"x\":0,\"batch\":null,\"statement_v1\":0}}"));
    const encoded = try encode(a, target, payload, req);
    defer a.free(encoded);
    try std.testing.expect(looksLikeEntry(encoded));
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
    const record = route.Record{ .bounds = local.storage_statement_read_fence.RankedRead.rangeDigest("", ""), .installed = .{ .term = 4, .index = 21 }, .table = target.table, .descriptor = target.descriptor, .fence = fence };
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
    const closed = try encode(a, target, close, null);
    defer a.free(closed);
    var idle = try decode(a, target, closed);
    defer idle.deinit(a);
    try std.testing.expect(idle.rows == null);
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, close, req));
    try std.testing.expectError(error.MissingTimelineRows, encode(a, target, payload, null));
    req.activate_range_tracking = true;
    try std.testing.expectError(error.UnsupportedTimelineEffect, encode(a, target, payload, req));
    target.descriptor.lsm_root_generation += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, decode(a, target, encoded));
    target.descriptor.identity.range_id += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, encode(a, target, close, null));
}
