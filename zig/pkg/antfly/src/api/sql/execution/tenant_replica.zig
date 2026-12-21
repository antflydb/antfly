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

//! Incremental copy of a single authorized tenant. Copy the ordered union
//! of keys, then replay the durable suffix from the *start* of the copy.
//! Each replay reads current images, so overlapping pages converge. The
//! final transaction pins the source head and transfers write authority.
const std = @import("std");
const docs = @import("tenant_documents.zig");
const http = @import("../../http_server.zig");
const Adapter = @import("execution.zig").Adapter;
const S = []const u8;
const Access = docs.Access;
const Stream = docs.Stream;
const Control = docs.Control;
const Json = std.json.Value;
fn eq(a: S, b: S) bool {
    return std.mem.eql(u8, a, b);
}
const Handoff = struct { target: u64 };
const placement = @import("antfly_local_sources").common_config.TenantProfile.placement_types;

fn fenceKey(x: Access, id: u64) !S {
    return std.fmt.allocPrint(x.a, "c1/{d}/{s}handoff", .{ id, x.bounds.from });
}

// Even a writer that began before the handoff must predicate its commit
// on the same fence. A sealed source never becomes writable on restart.
pub fn admit(x: Access, stream: Stream, tx: *Control) !void {
    const key = try fenceKey(x, x.entry.replica_source orelse x.table.id);
    if (x.entry.partitioned or x.entry.partition != null) {
        // Bind the *observed version*, including absence. The active table
        // ID alone cannot detect a concurrent move away and back.
        const pin = x.owner_pin orelse return error.Forbidden;
        if (pin.active != x.table.id or !eq(pin.key, key) or !eq(pin.control, stream.name)) return error.Forbidden;
        try tx.guards.append(x.a, .{ .key = key, .expected_version = pin.version, .expected_content_digest = pin.digest, .unique_absence = pin.version == 0 });
        return;
    }
    const row = try Stream.read(x, stream.name, key);
    if (x.entry.replica_source != null) {
        const handoff = try std.json.parseFromSliceLeaky(Handoff, x.a, (row orelse return error.Forbidden).json, .{});
        if (handoff.target != x.table.id) return error.Forbidden;
    } else if (row != null) return error.Forbidden;
    try tx.observe(x.a, key, row);
}

const Position = struct {
    source: u64,
    principal: S,
    source_generation: u64,
    target_generation: u64,
    source_epoch: u64,
    target_epoch: u64,
    source_schema: u32,
    target_schema: u32,
    copied: bool = false,
    after: S = "",
    sequence: u64,
    applied: u64,
};

fn page(x: Access, after: S, limit: u8) ![]const S {
    if (after.len != 0) try x.key(after);
    const reader = x.server.table_reads orelse return error.ReadUnavailable;
    const result = (try reader.scan(x.a, x.table.physical_name, if (after.len == 0) x.bounds.from else after, x.bounds.to, .{
        .inclusive_from = after.len == 0,
        .exclusive_to = true,
        .limit = limit,
        .include_documents = true,
        .include_all_fields = true,
        .row_policy_principal_proof = x.proof,
        .row_policy_database = "default",
        .execution_deadline_ns = x.context.deadline_ns,
        .cancellation = x.context.cancellation,
    }, .read_index)) orelse return error.ReadUnavailable;
    var keys: std.ArrayList(S) = .empty;
    var lines = std.mem.tokenizeScalar(u8, result.ndjson, '\n');
    var last = after;
    while (lines.next()) |line| {
        const key = (try std.json.parseFromSliceLeaky(struct { _id: S }, x.a, line, .{ .ignore_unknown_fields = true }))._id;
        try x.key(key);
        if (keys.items.len >= limit or !std.mem.lessThan(u8, last, key)) return error.InvalidSqlBackendResponse;
        try keys.append(x.a, key);
        last = key;
    }
    return keys.items;
}

// Never skip a short page. If either nonempty input runs out, resume the
// merge at the common high water mark on the following request.
fn baseline(x: Access, source: Access, pos: *Position, limit: u8) ![]const S {
    const left = try page(source, pos.after, limit);
    const right = try page(x, pos.after, limit);
    var result: std.ArrayList(S) = .empty;
    var i: usize = 0;
    var j: usize = 0;
    while (result.items.len < limit and (i < left.len or j < right.len)) {
        if ((i == left.len and i != 0) or (j == right.len and j != 0)) break;
        const key = if (j == right.len or (i < left.len and std.mem.lessThan(u8, left[i], right[j]))) left[i] else right[j];
        if (i < left.len and eq(left[i], key)) i += 1;
        if (j < right.len and eq(right[j], key)) j += 1;
        try result.append(x.a, key);
        pos.after = key;
    }
    if (result.items.len == 0) pos.copied = true;
    return result.items;
}

fn replay(x: Access, origin: Stream, pos: *Position) ![]const S {
    if (pos.sequence == origin.state.sequence) return &.{};
    const slot = try origin.state.slot(x.a, origin.prefix, pos.sequence + 1);
    const row = try Stream.read(x, origin.name, slot) orelse return error.CursorExpired;
    const event = try std.json.parseFromSliceLeaky(Stream.Event, x.a, row.json, .{});
    if (event.sequence != pos.sequence + 1 or (event.invalidate and event.deleted == null)) return error.CursorExpired;
    pos.sequence += 1;
    return std.mem.concat(x.a, S, &.{ event.keys, event.deleted orelse &.{} });
}

pub fn sourceAccess(x: *Access, adapter: *Adapter, source: S, id: u64) !Access {
    const delegated = if (x.entry.replica_principal) |principal| eq(principal, x.caller.credential_principal) else x.grant.replicate;
    if (!delegated or !try http.tablePermissionCurrentlyAllowed(x.caller, source, .read) or !try http.tablePermissionCurrentlyAllowed(x.caller, source, .write)) return error.Forbidden;
    if (x.entry.partition != null) adapter.copying_root = id;
    defer adapter.copying_root = null;
    const tables = try adapter.resolveMany(x.a, &.{.{ .database = "default", .namespace = "public", .table = source }}, .read);
    // Resolution can install aliases and replace the permissions array.
    x.caller = adapter.identity.* orelse return error.Forbidden;
    if (tables.len != 1 or tables[0].id != id or tables[0].storage_mode != .document) return error.Forbidden;
    var src = x.*;
    src.table = tables[0];
    src.entry = try x.server.tenantProfile().?.lookup(id);
    if (!src.entry.durable_changes or src.entry.replica_source != null or !eq(src.entry.tenant_column, x.entry.tenant_column)) return error.Forbidden;
    if (x.entry.partition != null and (!src.entry.partitioned or !eq(src.table.schema_json, x.table.schema_json))) return error.Forbidden;
    if (try http.resolveEffectiveRowFilterJson(x.a, x.caller, src.table.physical_name) != null) return error.Forbidden;
    try adapter.verify(x.a, src.table);
    src.proof = try x.server.rowPolicyReadProof(x.a, &x.caller, x.context, id, src.table.physical_name, "default", src.table.schema_version) orelse return error.Forbidden;
    return src;
}

fn progress(a: std.mem.Allocator, status: S, applied: u64, head: u64, n: usize) !docs.Response {
    return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .status = status, .sequence = applied, .head = head, .rows_affected = n }, .{}) };
}

// Only an enrolled replica job drives automatic transfers. The active
// owner's stream is sampled independently of changes made by the copier.
// A decision and its budget reservation commit in the same transaction.
fn automatic(x: Access, stream: Stream, owner: placement.Owner, rule: placement.Partition, now: u64, attempt: @import("tenant_jobs.zig").Attempt, cuts: *Adapter.TenantPolicies, adapter: *Adapter, tx: *Control) !bool {
    const a = x.a;
    const key = try std.fmt.allocPrint(a, "{s}observation", .{stream.prefix});
    const row = try Stream.read(x, stream.name, key);
    const previous = if (row) |value| try std.json.parseFromSliceLeaky(placement.Observation, a, value.json, .{}) else placement.Observation{ .epoch = owner.epoch, .generation = rule.generation, .at_ms = now, .sequence = stream.state.sequence };
    const next = try previous.sample(rule, owner, stream.state.sequence, now);
    try tx.observe(a, key, row);
    if (row != null and std.meta.eql(previous, next)) return next.moving;
    if (next.moving) {
        const budget = "placement/v1/start";
        const token = try Stream.read(x, stream.name, budget);
        if (token) |r| {
            const prior = try std.json.parseFromSliceLeaky(struct { at_ms: u64 }, a, r.json, .{});
            if (now -| prior.at_ms < x.server.tenantProfile().?.placement.migration_interval_ms) return false;
        }
        try tx.observe(a, budget, token);
        try tx.put(a, budget, .{ .at_ms = now });
    }
    try tx.put(a, key, next);
    // This is a monotonic observation, not a snapshot. A concurrent write
    // counts toward the next sample. Only cutover needs a quiet source.
    try attempt.advance(x, tx, 0, false);
    try cuts.validate(adapter);
    try tx.commit(x, stream);
    // Resume from the committed decision on the next bounded step.
    return false;
}

// Controllers can run different profiles during a rolling deployment. Once
// the new generation is observed, every old in-flight step must conflict,
// even if the new desired state already matches the serving owner.
fn pinIntent(x: Access, stream: Stream, fence: S, rule: placement.Partition, tx: *Control) !void {
    const Intent = struct { table_id: u64, rule: placement.Partition };
    const a = x.a;
    const key = try std.fmt.allocPrint(a, "{s}/intent", .{fence});
    var row = try Stream.read(x, stream.name, key);
    if (row) |r| {
        const prior = try std.json.parseFromSliceLeaky(Intent, a, r.json, .{});
        if (prior.table_id != x.table.id or prior.rule.generation > rule.generation) return error.VersionConflict;
        if (prior.rule.generation == rule.generation) {
            if (!eq(try std.json.Stringify.valueAlloc(a, prior.rule, .{}), try std.json.Stringify.valueAlloc(a, rule, .{}))) return error.VersionConflict;
            return tx.observe(a, key, row);
        }
    }
    var change = try Control.init(x);
    try change.observe(a, key, row);
    try change.put(a, key, Intent{ .table_id = x.table.id, .rule = rule });
    try change.commit(x, stream);
    row = try Stream.read(x, stream.name, key);
    const saved = try std.json.parseFromSliceLeaky(Intent, a, (row orelse return error.VersionConflict).json, .{});
    if (saved.table_id != x.table.id or saved.rule.generation != rule.generation) return error.VersionConflict;
    try tx.observe(a, key, row);
}

fn checkPool(x: Access, rule: placement.Partition) !void {
    const profile = x.server.tenantProfile() orelse return error.Forbidden;
    const pool = profile.placement.forTenant(rule.tenant_id);
    if (pool.consensus_groups != .partition) return;
    var targets: std.ArrayList(u64) = .empty;
    for (profile.tables) |t| {
        const p = t.partition orelse continue;
        if (eq(p.tenant_id, rule.tenant_id)) try targets.append(x.a, t.table_id);
    }
    var snapshot = try x.server.source.linearizableSnapshot(x.context) orelse return error.ReadUnavailable;
    defer x.server.source.freeAdminSnapshot(&snapshot);
    if (snapshot.peer_view) return error.ReadUnavailable;
    try @import("tenant_pool.zig").check(x.a, snapshot, targets.items, pool.node_ids, @import("../../../metadata/table_manager.zig").voterSetFingerprint);
}

pub fn advance(access: Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route, body: S) !docs.Response {
    var x = access;
    const a = x.a;
    const id = x.entry.replica_source orelse return error.Forbidden;
    const input = std.json.parseFromSliceLeaky(struct { source: S, limit: u8 = 64 }, a, body, .{}) catch return error.InvalidQueryRequest;
    if (input.limit == 0 or input.limit > 128) return error.InvalidQueryRequest;
    const source = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = input.source });
    var src = try sourceAccess(&x, adapter, source, id);
    if (req.attempt) |attempt| if (attempt.record.sources.len != 1 or attempt.record.sources[0] != id) return error.Forbidden;
    var origin = try Stream.open(src);
    var dest = try Stream.open(x);
    var tx = try Control.init(x);
    const fence = try fenceKey(x, id);
    const sealed = try Stream.read(x, dest.name, fence);
    var route = placement.Owner{ .partition = x.table.id, .target = id, .epoch = 0, .moved_ms = 0 };
    const managed = x.entry.partition;
    const job_access = x;
    if (managed) |p| {
        if (!(cuts.cuts.get(id) orelse return error.Forbidden).portable or !(cuts.cuts.get(x.table.id) orelse return error.Forbidden).portable) return error.Forbidden;
        if (sealed) |row| {
            route = try std.json.parseFromSliceLeaky(placement.Owner, a, row.json, .{});
            if (route.epoch == 0) return error.Forbidden;
        }
        const dedicated = try route.dedicated(id, x.table.id);
        try pinIntent(x, dest, fence, p, &tx);
        try tx.observe(a, fence, sealed);
        if (dedicated) {
            std.mem.swap(Access, &x, &src);
            std.mem.swap(Stream, &origin, &dest);
        }
        if (p.mode == .automatic) {
            const attempt = req.attempt orelse return error.Forbidden;
            if (!attempt.continuous()) return error.Forbidden;
            const now: u64 = @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_ms));
            if (!try automatic(job_access, origin, route, p, now, attempt, cuts, adapter, &tx))
                return progress(a, "caught_up", origin.state.sequence, origin.state.sequence, 0);
        } else if (dedicated == (p.mode == .dedicated)) {
            if (req.attempt) |attempt| if (!attempt.continuous()) {
                try attempt.done(job_access, &tx, 0);
                try cuts.validate(adapter);
                try tx.commit(x, dest);
            };
            return progress(a, "cutover", origin.state.sequence, origin.state.sequence, 0);
        }
    } else if (sealed) |row| {
        const handoff = try std.json.parseFromSliceLeaky(Handoff, a, row.json, .{});
        if (handoff.target != x.table.id) return error.Forbidden;
        if (req.attempt) |attempt| {
            try tx.observe(a, fence, row);
            try attempt.done(x, &tx, 0);
            try cuts.validate(adapter);
            try tx.commit(x, dest);
        }
        return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .status = "cutover", .sequence = origin.state.sequence, .head = origin.state.sequence, .rows_affected = 0 }, .{}) };
    }
    if (managed == null) try tx.observe(a, fence, null);
    const key = if (managed != null) try std.fmt.allocPrint(a, "{s}partition/{d}", .{ dest.prefix, route.epoch }) else try std.fmt.allocPrint(a, "{s}replica", .{dest.prefix});
    const prior = try Stream.read(x, dest.name, key);
    try tx.observe(a, key, prior);
    const from = cuts.cuts.get(src.table.id) orelse return error.Forbidden;
    const to = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    if (!from.whole_tenant or !to.whole_tenant) return error.Forbidden;
    var pos = if (prior) |row| try std.json.parseFromSliceLeaky(Position, a, row.json, .{}) else Position{
        .source = src.table.id,
        .principal = x.grant.grant_key,
        .source_generation = from.generation,
        .target_generation = to.generation,
        .source_epoch = from.epoch,
        .target_epoch = to.epoch,
        .source_schema = from.schema,
        .target_schema = to.schema,
        .sequence = origin.state.sequence,
        .applied = dest.state.sequence,
    };
    if (pos.source != src.table.id or !eq(pos.principal, x.grant.grant_key) or pos.source_generation != from.generation or pos.target_generation != to.generation or
        pos.source_epoch != from.epoch or pos.target_epoch != to.epoch or pos.source_schema != from.schema or pos.target_schema != to.schema) return error.Forbidden;
    if (pos.applied != dest.state.sequence or pos.sequence > origin.state.sequence) return error.VersionConflict;
    const previous = pos;
    const keys = if (!pos.copied) try baseline(x, src, &pos, input.limit) else replay(x, origin, &pos) catch |err| blk: {
        if (managed == null or err != error.CursorExpired) return err;
        // Full merge scans include destination-only keys, so restarting
        // also removes deletes lost when the source ring wrapped.
        pos.copied = false;
        pos.after = "";
        pos.sequence = origin.state.sequence;
        break :blk try baseline(x, src, &pos, input.limit);
    };
    if (keys.len > 128) return error.CursorExpired;
    var data: docs.Batch = .{};
    var deletes: std.ArrayList(S) = .empty;
    for (keys) |k| {
        try x.context.ensureActive();
        const item = try src.lookup(k, "");
        if (item.status == 404) {
            if ((try x.lookup(k, "")).status == 200) try deletes.append(a, k);
        } else {
            var doc = try std.json.parseFromSliceLeaky(Json, a, item.body, .{ .parse_numbers = false });
            if (doc != .object) return error.InvalidSqlBackendResponse;
            _ = doc.object.orderedRemove("_id");
            try data.inserts.object.put(a, k, doc);
        }
    }
    data.deletes = deletes.items;
    const n = data.inserts.object.count() + deletes.items.len;
    if (n != 0) pos.applied = std.math.add(u64, pos.applied, 1) catch return error.SqlProgramLimitExceeded;
    const caught_up = pos.copied and pos.sequence == origin.state.sequence;
    const handoff = (req.op == .cutover or (managed != null and req.attempt != null and req.attempt.?.continuous())) and caught_up;
    if (handoff) {
        try tx.pin(a, origin);
        if (managed) |rule| {
            if (x.table.id == route.partition) try checkPool(x, rule);
            route.epoch = try std.math.add(u64, route.epoch, 1);
            route.target = x.table.id;
            route.moved_ms = @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_ms));
            try tx.put(a, fence, route);
        } else try tx.put(a, fence, Handoff{ .target = x.table.id });
    }
    const finish_job = if (req.attempt) |attempt| caught_up and !attempt.continuous() else false;
    if (finish_job or handoff or prior == null or !std.meta.eql(previous, pos)) {
        if (req.attempt) |attempt| try attempt.advance(job_access, &tx, n, finish_job);
        if (managed != null and handoff) {
            if (prior != null) tx.deletes = try std.mem.concat(a, S, &.{ tx.deletes, &.{key} });
        } else try tx.put(a, key, pos);
        if (n == 0) {
            try tx.pin(a, dest);
            try cuts.validate(adapter);
            try tx.commit(x, dest);
        } else {
            const result = try docs.commitCoordinated(x, cuts, adapter, req, data, &.{}, dest, &.{}, &tx);
            if (result.status == 202) return error.ReadUnavailable;
        }
    }
    const status: S = if (handoff) "cutover" else if (caught_up) "caught_up" else if (pos.copied) "replaying" else "copying";
    return progress(a, status, pos.sequence, origin.state.sequence, n);
}
