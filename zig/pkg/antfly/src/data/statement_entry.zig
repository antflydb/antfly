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

// A phase-one command never contains a projected row batch. BEGIN and
// PREPARE are private to the replicated owner until a durable decision.
pub const Participant = struct {
    id: [16]u8,
    groups: []const u64,
    operation: union(enum) {
        begin: struct { timestamp: u64, created: u64 },
        prepare: struct {
            physical: u64,
            dependency: [16]u8,
            proposed: [16]u8,
            writes: []const struct { key: []const u8, value: []const u8 },
            deletes: []const []const u8,
        },
    },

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
            .begin => |b| if (b.timestamp == 0 or b.created == 0) return error.InvalidTimelineVote,
            .prepare => |p| {
                const proposed = std.mem.readInt(u128, &p.proposed, .big);
                if (p.physical == 0 or proposed == std.math.maxInt(u128) or
                    proposed < (@as(u128, p.physical) << 64) or proposed <= std.mem.readInt(u128, &p.dependency, .big) or
                    (p.writes.len == 0 and p.deletes.len == 0)) return error.InvalidTimelineVote;
                var keys: std.StringHashMapUnmanaged(void) = .empty;
                defer keys.deinit(a);
                for (p.writes) |row| try checkKey(&keys, a, row.key);
                for (p.deletes) |key| try checkKey(&keys, a, key);
            },
        }
        return ordinal orelse error.InvalidTimelineOwner;
    }

    fn checkKey(keys: *std.StringHashMapUnmanaged(void), a: std.mem.Allocator, key: []const u8) !void {
        if (key.len == 0 or key[0] == 0 or (try keys.getOrPut(a, key)).found_existing) return error.InvalidTimelineVote;
    }

    fn digest(body: []const u8) [32]u8 {
        var result: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(body, &result, .{});
        return result;
    }

    fn parse(a: std.mem.Allocator, fence: *const Fence, hash: [32]u8, body: []const u8) !std.json.Parsed(Participant) {
        if (body.len > max_bytes or !std.meta.eql(hash, digest(body))) return error.InvalidTimelineRecord;
        const parsed = try std.json.parseFromSlice(Participant, a, body, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
        errdefer parsed.deinit();
        _ = try parsed.value.validate(a, fence.route.group_id);
        const canonical = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
        defer a.free(canonical);
        if (!std.mem.eql(u8, body, canonical)) return error.InvalidTimelineRecord;
        return parsed;
    }

    fn applyTo(self: Participant, a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt) !void {
        const ordinal = try self.validate(a, fence.route.group_id);
        const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
        const current = try db.probeTimeline(timeline.lineage) orelse return error.RaftApplyWriterUnavailable;
        const ns = fence.route.identity_namespace;
        if (!current.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id })) return error.InvalidTimelineOwner;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const roster = try scratch.alloc([]const u8, self.groups.len);
        for (self.groups, roster) |group, *name| name.* = try local.api_local_transaction_contract.participantIdForGroup(scratch, table, group);
        switch (self.operation) {
            .begin => |b| {
                if (comptime @hasDecl(@TypeOf(db.*), "beginReplicatedProducerTransactionScoped")) {
                    _ = try db.beginReplicatedProducerTransactionScoped(self.id, b.timestamp, b.created, roster, ordinal == 0, false, receipt, null, .ordinary);
                } else {
                    _ = try db.beginReplicatedTransactionAtOrderedReceipt(self.id, b.timestamp, b.created, roster, ordinal == 0, false, receipt);
                }
            },
            .prepare => |p| {
                const writes = try scratch.alloc(local.storage_db_selected_root.db.types.TransactionWrite, p.writes.len);
                for (writes, p.writes) |*dest, row| dest.* = .{ .key = row.key, .value = row.value };
                try db.prepareTimelineVote(self.id, writes, p.deletes, .{
                    .ordinal = ordinal,
                    .roster = roster,
                    .entry = .{ .owner = current.progress.owner, .term = receipt.term, .index = receipt.index, .predecessor = current.progress.position.index },
                    .assignment = .{ .physical = p.physical, .dependency = @fromBackingInt(std.mem.readInt(u128, &p.dependency, .big)), .proposed = @fromBackingInt(std.mem.readInt(u128, &p.proposed, .big)) },
                });
            },
        }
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

pub fn encodeParticipant(a: std.mem.Allocator, target: Target, command: Participant) ![]u8 {
    try target.validate();
    _ = try command.validate(a, target.fence.route.group_id);
    const body = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(body);
    if (body.len > max_bytes) return error.InvalidReplicatedBatch;
    const header = try Stamp.encode(target.fence, .{ .participant = Participant.digest(body) });
    const descriptor = try std.json.Stringify.valueAlloc(a, target.descriptor, .{});
    defer a.free(descriptor);
    const bytes = try std.json.Stringify.valueAlloc(a, Wire{ .table = target.table, .batch = null, .statement_v1 = header, .descriptor_json = descriptor, .statement_rows = body }, .{ .emit_null_optional_fields = true });
    errdefer a.free(bytes);
    if (bytes.len > max_bytes) return error.InvalidReplicatedBatch;
    return bytes;
}

pub fn applyParticipant(a: std.mem.Allocator, db: anytype, table: []const u8, fence: *const Fence, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, stamp: *const Stamp.Bytes, body: []const u8) !void {
    const payload = try Stamp.decode(stamp, fence);
    if (payload != .participant) return error.UnsupportedTimelineEffect;
    const parsed = try Participant.parse(a, fence, payload.participant, body);
    defer parsed.deinit();
    return parsed.value.applyTo(a, db, table, fence, receipt);
}

pub const Owned = struct {
    participant_body: ?[]u8 = null,
    stamp: Stamp.Bytes,
    rows: ?batch.OwnedBatchRequest,

    pub fn deinit(self: *Owned, a: std.mem.Allocator) void {
        if (self.participant_body) |body| a.free(body);
        if (self.rows) |*r| r.deinit(a);
        self.* = undefined;
    }
};

fn check(payload: Stamp.Payload, rows: ?Request) !void {
    switch (payload) {
        .participant => return error.UnsupportedTimelineEffect,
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
    if (payload == .participant) {
        const body = wire.statement_rows orelse return error.InvalidTimelineRecord;
        const phase = try Participant.parse(a, target.fence, payload.participant, body);
        defer phase.deinit();
        // Leave .rows empty. The split projector and changefeed must
        // never observe an intent as a committed row.
        return .{ .stamp = wire.statement_v1, .rows = null, .participant_body = try a.dupe(u8, body) };
    }
    return .{ .stamp = wire.statement_v1, .rows = try decodeRows(a, payload, wire.statement_rows) };
}

/// Replay only while holding the descriptor lease for this log position.
/// The caller must supply the authenticated target independently of bytes.
pub fn apply(a: std.mem.Allocator, db: anytype, target: Target, receipt: local.storage_db_apply_receipts.OrderedApplyReceipt, bytes: []const u8, bypass: bool) !void {
    var owned = try decode(a, target, bytes);
    defer owned.deinit(a);
    if (owned.participant_body) |body| return applyParticipant(a, db, target.table, target.fence, receipt, &owned.stamp, body);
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
