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
const record_reader = @import("antfly-json").records;
const docs = @import("tenant_documents.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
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
const routing = @import("tenant_routing.zig");
const controller = @import("tenant_controller.zig");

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
        try tx.pinVersion(x.a, key, pin.version, pin.digest);
        return;
    }
    const row = try Stream.read(x, stream.name, key);
    if (x.entry.replica_source != null) {
        const handoff = try record_reader.parseFromSliceLeaky(Handoff, x.a, (row orelse return error.Forbidden).json, .{});
        if (handoff.target != x.table.id) return error.Forbidden;
    } else if (row != null) return error.Forbidden;
    try tx.observe(x.a, key, row);
}

pub const Position = struct {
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

pub fn page(x: Access, after: S, limit: u8) ![]const S {
    if (after.len != 0) try x.key(after);
    const reader = x.server.table_reads orelse return error.ReadUnavailable;
    // Enumerate the union through policy-bound owner sessions. Only retain
    // keys across pages. Hydration reads the current image under its own cut.
    const view = (try reader.openRelationalRead(x.a, x.table.physical_name, if (after.len == 0) x.bounds.from else after, x.bounds.to, .{
        .inclusive_from = after.len == 0,
        .exclusive_to = true,
        .limit = limit,
        .include_documents = true,
        .relational_query = .{ .fields = &.{}, .auto_index = true, .page_bytes = 256 << 10, .schema_version = x.table.schema_version },
        .row_policy_principal_proof = x.proof,
        .row_policy_database = "default",
        .execution_deadline_ns = x.context.deadline_ns,
        .cancellation = x.context.cancellation,
    }, .read_index)) orelse return error.SqlStatementReadUnavailable;
    defer view.deinit();
    var keys: std.ArrayList(S) = .empty;
    var last = after;
    // An owner may advance past filtered rows without returning any keys.
    for (0..4096) |_| {
        try x.context.ensureActive();
        var chunk = try view.next(x.scratchAllocator(), limit);
        defer chunk.deinit();
        if (chunk.rows.len > limit) return error.InvalidSqlBackendResponse;
        for (chunk.rows) |row| {
            if (row.schema_version != x.table.schema_version) return error.PreparedGenerationChanged;
            try x.key(row.id);
            if (!std.mem.lessThan(u8, last, row.id)) return error.InvalidSqlBackendResponse;
            last = try x.a.dupe(u8, row.id);
            try keys.append(x.a, last);
        }
        if (keys.items.len != 0 or chunk.after == null) return keys.items;
    }
    return error.SqlProgramLimitExceeded;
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
    const event = try record_reader.parseFromSliceLeaky(Stream.Event, x.a, row.json, .{});
    if (event.sequence != pos.sequence + 1 or (event.invalidate and event.deleted == null)) return error.CursorExpired;
    pos.sequence += 1;
    return std.mem.concat(x.a, S, &.{ event.keys, event.deleted orelse &.{} });
}

// Catalog pairs with managed dispatch have a single execution authority.
// Check both submission and execution so a pre-upgrade queue entry cannot
// keep copying after a pair has switched to ticketed maintenance.
pub fn requireDispatch(x: *const Access, ticketed: bool) !void {
    const part = x.entry.partition orelse return;
    if (part.mode != .catalog) return;
    const config = x.server.tenantProfile() orelse return error.Forbidden;
    if (config.placement.managed_workers != ticketed) return error.Forbidden;
}

pub fn sourceAccess(x: *const Access, adapter: *Adapter, source: S, id: u64) !Access {
    const delegated = if (x.entry.replica_principal) |principal| eq(principal, x.caller.credential_principal) else x.grant.replicate;
    if (!delegated or !try http.tablePermissionCurrentlyAllowed(x.caller.*, source, .read) or !try http.tablePermissionCurrentlyAllowed(x.caller.*, source, .write)) return error.Forbidden;
    if (x.entry.partition != null) adapter.copying_root = id;
    defer adapter.copying_root = null;
    const tables = try adapter.resolveMany(x.a, &.{.{ .database = "default", .namespace = "public", .table = source }}, .read);
    if (tables.len != 1 or tables[0].id != id or tables[0].storage_mode != .document) return error.Forbidden;
    var src = x.*;
    src.table = tables[0];
    src.entry = try x.server.tenantProfile().?.lookup(id);
    if (!src.entry.durable_changes or src.entry.replica_source != null or !eq(src.entry.tenant_column, x.entry.tenant_column)) return error.Forbidden;
    if (x.entry.partition != null and (!src.entry.partitioned or !eq(src.table.schema_json, x.table.schema_json))) return error.Forbidden;
    if (try http.resolveEffectiveRowFilterJson(x.a, x.caller.*, src.table.physical_name) != null) return error.Forbidden;
    try adapter.verify(x.a, src.table);
    src.proof = try x.server.rowPolicyReadProof(x.a, x.caller, x.context, id, src.table.physical_name, "default", src.table.schema_version) orelse return error.Forbidden;
    return src;
}

pub fn progress(a: std.mem.Allocator, status: S, applied: u64, head: u64, n: usize) !docs.Response {
    return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .status = status, .sequence = applied, .head = head, .rows_affected = n }, .{}) };
}

// A group consumes one start permit. Keep its direction until every
// checkpoint is ready, even if the pressure disappears mid-copy. Owner
// epochs, unlike generation, change on every automatic round trip.
const Decision = struct {
    generation: u64,
    dedicated: bool,
    epochs: [8]u64 = @splat(0),

    fn applies(self: Decision, plan: routing.Request, owner: placement.Owner) bool {
        if (self.generation != plan.generation or self.dedicated != (owner.target == owner.partition)) return false;
        for (plan.members, 0..) |m, i| if (m.root == plan.root) return self.epochs[i] == owner.epoch;
        return false;
    }
};

fn decideGroup(x: Access, stream: Stream, owner: placement.Owner, plan: routing.Request, now: u64, tx: *Control) !?Decision {
    const profile = x.server.tenantProfile() orelse return error.Forbidden;
    var decision = Decision{ .generation = plan.generation, .dedicated = owner.target == owner.partition };
    for (plan.members, 0..) |m, i| {
        if (m.root == plan.root) {
            decision.epochs[i] = owner.epoch;
            continue;
        }
        const entry = profile.partitionFor(m.root, x.tenant) orelse return error.Forbidden;
        if (entry.table_id != m.target or entry.partition.?.mode != .catalog) return error.Forbidden;
        const part = entry.partition.?;
        const prefix = try std.fmt.allocPrint(x.a, "c1/{d}/{s}", .{ m.root, x.bounds.from });
        const key = try std.fmt.allocPrint(x.a, "{s}placement", .{prefix});
        const row = try Stream.read(x, stream.name, key) orelse return null;
        const other = try routing.parseRequest(x.a, row.json, entry);
        if (!controller.sameGroup(plan, other)) return null;
        try tx.observe(x.a, key, row);
        const fence = try std.fmt.allocPrint(x.a, "{s}handoff", .{prefix});
        const sealed = try Stream.read(x, stream.name, fence);
        const route = if (sealed) |r| try record_reader.parseFromSliceLeaky(placement.Owner, x.a, r.json, .{}) else placement.Owner{ .target = m.root, .partition = m.target, .epoch = 0, .moved_ms = 0 };
        if ((sealed != null and route.epoch == 0) or decision.dedicated != try route.dedicated(m.root, m.target)) return null;
        if (route.epoch != 0 and now -| route.moved_ms < part.cooldown_ms) return null;
        try tx.observe(x.a, fence, sealed);
        decision.epochs[i] = route.epoch;
        // Any hot member promotes. Every member must independently show
        // recent, sustained low demand before we let the group return.
        if (decision.dedicated) {
            const observation = try std.fmt.allocPrint(x.a, "c1/{d}/{s}observation", .{ m.target, x.bounds.from });
            const sample = try Stream.read(x, stream.name, observation) orelse return null;
            const vote = try record_reader.parseFromSliceLeaky(placement.Observation, x.a, sample.json, .{});
            if (!vote.moving or vote.generation != plan.generation or vote.epoch != route.epoch or
                vote.at_ms > now or now - vote.at_ms >= @as(u64, part.window_ms) * 2) return null;
            try tx.observe(x.a, observation, sample);
        }
    }
    return decision;
}

// A newly enrolled ticket still has to bind its credential when the
// replica is already current. Clear a recovered block the same way.
// Subsequent idle polls do no writes, even on a continuous job.
fn acknowledgeIdle(x: Access, stream: Stream, attempt: @import("tenant_jobs.zig").Attempt, cuts: *Adapter.TenantPolicies, adapter: *Adapter, tx: *Control) !void {
    const task = attempt.task orelse return;
    if (task.phase != .queued and task.reason == .none) return;
    try attempt.advance(x, tx, 0, false);
    try cuts.validate(adapter);
    try tx.commit(x, stream);
}

// Only an enrolled replica job drives automatic transfers. The active
// owner's stream is sampled independently of changes made by the copier.
// A decision and its budget reservation commit in the same transaction.
fn automatic(x: Access, stream: Stream, owner: placement.Owner, rule: placement.Partition, request: ?routing.Request, now: u64, attempt: @import("tenant_jobs.zig").Attempt, cuts: *Adapter.TenantPolicies, adapter: *Adapter, tx: *Control) !bool {
    const a = x.a;
    const key = try std.fmt.allocPrint(a, "{s}observation", .{stream.prefix});
    const grouped = request != null and request.?.mode == .automatic and request.?.members.len != 0;
    const decision_key = if (grouped) try std.fmt.allocPrint(a, "c1/{d}/{s}decision", .{ request.?.members[0].root, x.bounds.from }) else "";
    if (grouped) {
        const decision = try Stream.read(x, stream.name, decision_key);
        try tx.observe(a, decision_key, decision);
        if (decision) |r| {
            const saved = try record_reader.parseFromSliceLeaky(Decision, a, r.json, .{});
            if (saved.applies(request.?, owner)) return true;
        }
    }
    const row = try Stream.read(x, stream.name, key);
    const previous = if (row) |value| try record_reader.parseFromSliceLeaky(placement.Observation, a, value.json, .{}) else placement.Observation{ .epoch = owner.epoch, .generation = rule.generation, .at_ms = now, .sequence = stream.state.sequence };
    const work = if (request) |r| try controller.workload(x, stream, r) else null;
    const next = try previous.measure(rule, owner, stream.state.sequence, now, request, work);
    const execute = request == null or request.?.mode != .observe;
    try tx.observe(a, key, row);
    if (row != null and std.meta.eql(previous, next)) {
        if (!grouped and next.moving and execute) return true;
        try acknowledgeIdle(x, stream, attempt, cuts, adapter, tx);
        return false;
    }
    if (next.moving and execute) {
        const decision = if (grouped) try decideGroup(x, stream, owner, request.?, now, tx) else null;
        if (!grouped or decision != null) {
            const budget = "placement/v1/start";
            const token = try Stream.read(x, stream.name, budget);
            if (token) |r| {
                const prior = try record_reader.parseFromSliceLeaky(struct { at_ms: u64 }, a, r.json, .{});
                if (now -| prior.at_ms < x.server.tenantProfile().?.placement.migration_interval_ms) {
                    try acknowledgeIdle(x, stream, attempt, cuts, adapter, tx);
                    return false;
                }
            }
            try tx.observe(a, budget, token);
            try tx.put(a, budget, .{ .at_ms = now });
            if (decision) |value| try tx.put(a, decision_key, value);
        }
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
const Intent = struct { table_id: u64, rule: placement.Partition, request: ?routing.Request = null };

pub fn requireIntent(x: Access, stream: Stream, fence: S, rule: placement.Partition, request: routing.Request, tx: ?*Control) !routing.Pin {
    const key = try std.fmt.allocPrint(x.a, "{s}/intent", .{fence});
    const row = try Stream.read(x, stream.name, key) orelse return error.ReadUnavailable;
    const saved = try record_reader.parseFromSliceLeaky(Intent, x.a, row.json, .{});
    const desired = Intent{ .table_id = x.table.id, .rule = rule, .request = request };
    if (!eq(try std.json.Stringify.valueAlloc(x.a, saved, .{}), try std.json.Stringify.valueAlloc(x.a, desired, .{}))) return error.VersionConflict;
    if (tx) |t| try t.observe(x.a, key, row);
    if (row.version == 0 or row.expected_content_digest == null) return error.Forbidden;
    return .{ .control = stream.name, .key = key, .version = row.version, .digest = row.expected_content_digest, .active = x.table.id };
}

fn pinIntent(x: Access, stream: Stream, fence: S, rule: placement.Partition, request: ?routing.Request, tx: *Control) !void {
    const a = x.a;
    const desired = Intent{ .table_id = x.table.id, .rule = rule, .request = request };
    const key = try std.fmt.allocPrint(a, "{s}/intent", .{fence});
    var row = try Stream.read(x, stream.name, key);
    if (row) |r| {
        const prior = try record_reader.parseFromSliceLeaky(Intent, a, r.json, .{});
        if (prior.table_id != x.table.id or prior.rule.generation > rule.generation) return error.VersionConflict;
        if (prior.rule.generation == rule.generation) {
            if (!eq(try std.json.Stringify.valueAlloc(a, prior, .{}), try std.json.Stringify.valueAlloc(a, desired, .{}))) return error.VersionConflict;
            return tx.observe(a, key, row);
        }
    }
    var change = try Control.init(x);
    if (request != null) try change.guards.appendSlice(a, tx.guards.items[1..]);
    try change.observe(a, key, row);
    try change.put(a, key, desired);
    try change.commit(x, stream);
    row = try Stream.read(x, stream.name, key);
    const saved = try record_reader.parseFromSliceLeaky(Intent, a, (row orelse return error.VersionConflict).json, .{});
    if (!eq(try std.json.Stringify.valueAlloc(a, saved, .{}), try std.json.Stringify.valueAlloc(a, desired, .{}))) return error.VersionConflict;
    try tx.observe(a, key, row);
}

pub fn checkPool(x: Access) !void {
    const profile = x.server.tenantProfile() orelse return error.Forbidden;
    const pool = profile.placement.forTenant(x.tenant);
    if (pool.consensus_groups != .partition) return;
    var targets: std.ArrayList(u64) = .empty;
    for (profile.tables) |t| {
        const p = t.partition orelse continue;
        if (eq(p.tenant_id, x.tenant)) try targets.append(x.a, t.table_id);
    }
    var snapshot = try x.server.source.linearizableSnapshot(x.context) orelse return error.ReadUnavailable;
    defer x.server.source.freeAdminSnapshot(&snapshot);
    if (snapshot.peer_view) return error.ReadUnavailable;
    try @import("tenant_pool.zig").check(x.a, snapshot, targets.items, pool.node_ids, @import("../../../metadata/table_manager.zig").voterSetFingerprint);
}

pub fn advance(access: Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route, body: S) !docs.Response {
    var phase: S = "bind";
    return advancePage(access, cuts, adapter, req, body, &phase) catch |err| {
        if (comptime @import("builtin").mode == .debug) std.log.warn("tenant replica phase={s} err={s}", .{ phase, @errorName(err) });
        return err;
    };
}

fn advancePage(access: Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route, body: S, phase: *S) !docs.Response {
    var x = access;
    const a = x.a;
    const id = x.entry.replica_source orelse return error.Forbidden;
    try requireDispatch(&x, req.attempt != null and req.attempt.?.task != null);
    const input = record_reader.parseFromSliceLeaky(struct { source: S, limit: u8 = 64 }, a, body, .{}) catch return error.InvalidQueryRequest;
    if (input.limit == 0 or input.limit > 128) return error.InvalidQueryRequest;
    const source = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = input.source });
    var src = try sourceAccess(&x, adapter, source, id);
    if (req.attempt) |attempt| if (attempt.record.sources.len != 1 or attempt.record.sources[0] != id) return error.Forbidden;
    phase.* = "streams";
    var origin = try Stream.open(src);
    var dest = try Stream.open(x);
    var tx = try Control.init(x);
    const fence = try fenceKey(x, id);
    const sealed = try Stream.read(x, dest.name, fence);
    var route = placement.Owner{ .partition = x.table.id, .target = id, .epoch = 0, .moved_ms = 0 };
    var managed = x.entry.partition;
    var request: ?routing.Request = null;
    const budget = x.server.tenantProfile().?.placement.transfers;
    const limit = if (managed != null and budget != null) @min(input.limit, budget.?.page_rows, if (req.attempt) |attempt| attempt.page_rows else 128) else input.limit;
    const job_access = x;
    if (managed) |p| {
        if (!(cuts.cuts.get(id) orelse return error.Forbidden).portable or !(cuts.cuts.get(x.table.id) orelse return error.Forbidden).portable) return error.Forbidden;
        if (sealed) |row| {
            route = try record_reader.parseFromSliceLeaky(placement.Owner, a, row.json, .{});
            if (route.epoch == 0) return error.Forbidden;
        }
        const dedicated = try route.dedicated(id, x.table.id);
        if (p.mode == .catalog) {
            const r = try controller.desired(x, origin, &tx);
            // Only the adaptive primary consults a secondary for candidates.
            // Validate external requests before pinning an intent or copying.
            if (r.mode == .indexes and !src.entry.adaptive_search) return error.Forbidden;
            if (req.attempt) |attempt| if (attempt.task) |task| {
                if (task.generation != r.generation or task.root != r.root or task.target != r.target) return error.VersionConflict;
            };
            request = r;
            managed.?.generation = r.generation;
        }
        phase.* = "intent";
        try pinIntent(x, dest, fence, managed.?, request, &tx);
        try tx.observe(a, fence, sealed);
        const goal: placement.control.Goal = if (request) |r| r.mode else switch (p.mode) {
            .automatic => .automatic,
            .dedicated => .dedicated,
            .shared => .shared,
            .catalog => unreachable,
        };
        if (goal == .retire) {
            if (dedicated) return error.VersionConflict;
            return controller.retire(x, dest, route, limit, req, &tx, cuts, adapter);
        }
        if (goal == .indexes and dedicated) return error.VersionConflict;
        if (dedicated) {
            std.mem.swap(Access, &x, &src);
            std.mem.swap(Stream, &origin, &dest);
        }
        if (goal == .automatic or goal == .observe) {
            const attempt = req.attempt orelse return error.Forbidden;
            if (!attempt.continuous()) return error.Forbidden;
            const now: u64 = @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_ms));
            if (!try automatic(job_access, origin, route, managed.?, request, now, attempt, cuts, adapter, &tx))
                return progress(a, "caught_up", origin.state.sequence, origin.state.sequence, 0);
        } else if (goal != .indexes and dedicated == (goal == .dedicated)) {
            if (req.attempt) |attempt| if (!attempt.continuous() or attempt.task != null) {
                try attempt.done(job_access, &tx, 0);
                try cuts.validate(adapter);
                try tx.commit(x, dest);
            };
            return progress(a, "cutover", origin.state.sequence, origin.state.sequence, 0);
        }
    } else if (sealed) |row| {
        const handoff = try record_reader.parseFromSliceLeaky(Handoff, a, row.json, .{});
        if (handoff.target != x.table.id) return error.Forbidden;
        if (req.attempt) |attempt| {
            try tx.observe(a, fence, row);
            try attempt.done(x, &tx, 0);
            try cuts.validate(adapter);
            try tx.commit(x, dest);
        }
        return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .status = "cutover", .sequence = origin.state.sequence, .head = origin.state.sequence, .rows_affected = 0 }, .{}) };
    }
    phase.* = "position";
    if (managed == null) try tx.observe(a, fence, null);
    const key = if (managed != null) try std.fmt.allocPrint(a, "{s}partition/{d}", .{ dest.prefix, route.epoch }) else try std.fmt.allocPrint(a, "{s}replica", .{dest.prefix});
    const prior = try Stream.read(x, dest.name, key);
    try tx.observe(a, key, prior);
    const from = cuts.cuts.get(src.table.id) orelse return error.Forbidden;
    const to = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    if (!from.whole_tenant or !to.whole_tenant) return error.Forbidden;
    const initial = Position{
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
    var pos = if (prior) |row| try record_reader.parseFromSliceLeaky(Position, a, row.json, .{}) else initial;
    if (pos.source != src.table.id) return error.Forbidden;
    if (pos.applied != dest.state.sequence or pos.sequence > origin.state.sequence) return error.VersionConflict;
    if (!eq(pos.principal, x.grant.grant_key)) {
        // A catalog replacement has pinned the newly authorized request,
        // worker intent and previous checkpoint in this transaction. Start
        // the union scan over. Never inherit the prior worker's progress.
        if (request == null) return error.Forbidden;
        pos = initial;
    }
    if (pos.source_generation != from.generation or pos.target_generation != to.generation or
        pos.source_epoch != from.epoch or pos.target_epoch != to.epoch or pos.source_schema != from.schema or pos.target_schema != to.schema) return error.Forbidden;
    const previous = pos;
    phase.* = if (pos.copied) "replay" else "baseline";
    const keys = if (!pos.copied) try baseline(x, src, &pos, limit) else replay(x, origin, &pos) catch |err| blk: {
        if (managed == null or err != error.CursorExpired) return err;
        // Full merge scans include destination-only keys, so restarting
        // also removes deletes lost when the source ring wrapped.
        pos.copied = false;
        pos.after = "";
        pos.sequence = origin.state.sequence;
        break :blk try baseline(x, src, &pos, limit);
    };
    if (keys.len > 128) return error.CursorExpired;
    phase.* = "hydrate";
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
    const grouped = request != null and request.?.members.len != 0;
    const secondary = request != null and request.?.mode == .indexes;
    const handoff = !secondary and (!grouped or (prior != null and n == 0 and previous.copied and previous.sequence == pos.sequence)) and (req.op == .cutover or (managed != null and req.attempt != null and req.attempt.?.continuous())) and caught_up;
    if (handoff) {
        phase.* = "handoff";
        if (grouped) try controller.group(job_access, request.?, route, input.source, &tx, cuts, adapter);
        try tx.pin(a, origin);
        if (managed) |rule| {
            if (!grouped and !rule.pooled and x.table.id == route.partition) try checkPool(x);
            route.epoch = try std.math.add(u64, route.epoch, 1);
            route.target = x.table.id;
            route.moved_ms = @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_ms));
            try tx.put(a, fence, route);
        } else try tx.put(a, fence, Handoff{ .target = x.table.id });
    }
    // A final event can catch up this member without transferring the
    // group. Keep CUTOVER in replay until a quiet step can check all
    // members and commit the handoff. SYNC still reports its local head.
    const step_complete = caught_up and (!grouped or req.op != .cutover or handoff);
    const finish_job = if (req.attempt) |attempt| step_complete and !attempt.continuous() else false;
    if (finish_job or handoff or prior == null or !std.meta.eql(previous, pos)) {
        phase.* = "admit";
        if (managed != null and budget != null) try controller.charge(x, dest, &tx, fence, data, caught_up);
        if (req.attempt) |attempt| try attempt.advance(job_access, &tx, n, finish_job);
        if (managed != null and handoff) {
            if (prior != null) tx.deletes = try std.mem.concat(a, S, &.{ tx.deletes, &.{key} });
        } else try tx.put(a, key, pos);
        if (n == 0) {
            phase.* = "checkpoint";
            try tx.pin(a, dest);
            try cuts.validate(adapter);
            try tx.commit(x, dest);
        } else {
            phase.* = "commit";
            const result = try docs.commitCoordinated(x, cuts, adapter, req, data, &.{}, dest, &.{}, &tx);
            if (result.status == 202) return error.ReadUnavailable;
        }
    } else if (req.attempt) |attempt| {
        try acknowledgeIdle(job_access, dest, attempt, cuts, adapter, &tx);
    }
    const status: S = if (handoff) "cutover" else if (step_complete) "caught_up" else if (pos.copied) "replaying" else "copying";
    return progress(a, status, pos.sequence, origin.state.sequence, n);
}
