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

//! All transfer decisions and owner records live in the same private
//! table as the change heads. No external orchestration call holds a lock.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const docs = @import("tenant_documents.zig");
const routing = @import("tenant_routing.zig");
const replica = @import("tenant_replica.zig");
const Adapter = @import("execution.zig").Adapter;
const placement = @import("antfly_local_sources").common_config.TenantProfile.placement_types;
const control = placement.control;
const Access = docs.Access;
const Stream = docs.Stream;
const S = []const u8;
const eq = std.mem.eql;

fn now(x: Access) u64 {
    return @intCast(@divFloor(x.server.internalAuthRealtimeNs(), std.time.ns_per_ms));
}

pub fn desired(x: Access, origin: Stream, tx: *docs.Control) !control.Request {
    const key = try std.fmt.allocPrint(x.a, "{s}placement", .{origin.prefix});
    const row = try Stream.read(x, origin.name, key) orelse return error.ReadUnavailable;
    const request = try routing.parseRequest(x.a, row.json, x.entry);
    if (!eq(u8, request.worker, x.caller.credential_principal)) return error.Forbidden;
    const budget = x.server.tenantProfile().?.placement.transfers orelse return error.InvalidConfig;
    if (request.promote.needsReads() and !budget.meter_reads) return error.InvalidConfig;
    try tx.observe(x.a, key, row);
    return request;
}

pub fn charge(x: Access, dest: Stream, tx: *docs.Control, key: S, data: docs.Batch, done: bool) !void {
    return chargeTable(x, dest.name, tx, key, data, done);
}

pub fn chargeTable(x: Access, name: S, tx: *docs.Control, key: S, data: docs.Batch, done: bool) !void {
    // Inspection and validation never acquire or extend a transfer lease.
    if (!done and data.deletes.len == 0 and data.inserts.object.count() == 0) return;
    const ledger = "placement/v1/transfers";
    const row = try Stream.read(x, name, ledger);
    const prior = if (row) |value| try record_reader.parseFromSliceLeaky(control.Ledger, x.a, value.json, .{}) else control.Ledger{};
    var counter = std.Io.Writer.Discarding.init(&.{});
    if (data.deletes.len != 0 or data.inserts.object.count() != 0) try std.json.Stringify.value(data, .{}, &counter.writer);
    const budget = x.server.tenantProfile().?.placement.transfers orelse return error.InvalidConfig;
    const next = try prior.charge(x.a, budget, key, now(x), counter.fullCount(), done);
    if (done and counter.fullCount() == 0 and prior.slots.len == next.slots.len) return;
    try tx.observe(x.a, ledger, row);
    // Preserve the original ledger encoding when quantum scheduling is off.
    try tx.writes.append(x.a, .{ .key = ledger, .value = try std.json.Stringify.valueAlloc(x.a, next, .{ .emit_null_optional_fields = false }) });
}

// Retirement removes only the inactive tenant prefix. It cannot destroy
// tables, backup material or history referenced by a retained snapshot.
pub fn retire(x: Access, dest: Stream, owner: placement.Owner, limit: u8, req: docs.Route, tx: *docs.Control, cuts: *Adapter.TenantPolicies, adapter: *Adapter) !docs.Response {
    const a = x.a;
    if (owner.target == x.table.id or owner.partition != x.table.id) return error.Forbidden;
    const key = try std.fmt.allocPrint(a, "{s}partition/{d}", .{ dest.prefix, owner.epoch });
    const prior = try Stream.read(x, dest.name, key);
    const keys = try replica.page(x, "", limit);
    const done = keys.len == 0;
    try tx.observe(a, key, prior);
    if (prior != null) tx.deletes = try std.mem.concat(a, S, &.{ tx.deletes, &.{key} });
    const data = docs.Batch{ .deletes = keys };
    const fence = try std.fmt.allocPrint(a, "c1/{d}/{s}handoff", .{ owner.target, x.bounds.from });
    try charge(x, dest, tx, fence, data, done);
    if (done and prior == null and tx.writes.items.len == 0 and (req.attempt == null or (req.attempt.?.continuous() and req.attempt.?.task == null)))
        return replica.progress(a, "retired", dest.state.sequence, dest.state.sequence, 0);
    if (req.attempt) |attempt| try attempt.advance(x, tx, keys.len, done and (!attempt.continuous() or attempt.task != null));
    if (done) {
        try tx.pin(a, dest);
        try cuts.validate(adapter);
        try tx.commit(x, dest);
    } else {
        const result = try docs.commitCoordinated(x, cuts, adapter, req, data, &.{}, dest, &.{}, tx);
        if (result.status == 202) return error.ReadUnavailable;
    }
    return replica.progress(a, if (done) "retired" else "retiring", dest.state.sequence, dest.state.sequence, keys.len);
}

pub fn sameGroup(plan: control.Request, other: control.Request) bool {
    if (plan.generation != other.generation or plan.mode != other.mode or
        !eq(u8, plan.worker, other.worker) or plan.members.len != other.members.len) return false;
    for (plan.members, other.members) |l, r| {
        if (l.root != r.root or l.target != r.target or !eq(u8, l.source, r.source)) return false;
    }
    return true;
}

// The last ready member publishes every handoff in one transaction. The
// other workers need no rendezvous in memory and cannot publish a subset.
pub fn group(job: Access, plan: control.Request, owner: placement.Owner, source: S, tx: *docs.Control, cuts: *Adapter.TenantPolicies, adapter: *Adapter) !void {
    const a = job.a;
    const profile = job.server.tenantProfile() orelse return error.Forbidden;
    var has_exact = !job.entry.partition.?.pooled;
    for (plan.members) |member| {
        if (member.root == plan.root) {
            if (!eq(u8, member.source, source)) return error.Forbidden;
            continue;
        }
        const target = profile.partitionFor(member.root, job.tenant) orelse return error.Forbidden;
        if (target.table_id != member.target or target.partition.?.mode != .catalog) return error.Forbidden;
        const name = target.partition.?.name;
        if (!try @import("antfly_source_root").antfly_sources.http_server.tablePermissionCurrentlyAllowed(adapter.identity.*.?, name, .write)) return error.Forbidden;
        var child = try docs.bindAccess(a, adapter, .{ .op = .sync_replica, .table = name }, job.grant, job.tenant, job.bounds, name);
        if (child.table.id != target.table_id or child.filter != null) return error.Forbidden;
        var root = try replica.sourceAccess(&child, adapter, member.source, member.root);
        var origin = try Stream.open(root);
        var dest = try Stream.open(child);
        const other = try desired(child, origin, tx);
        if (!sameGroup(plan, other)) return error.VersionConflict;
        if (profile.placement.managed_workers) {
            // The publishing member already checks and updates its ticket.
            // A sibling's old checkpoint proves copy progress only. Recheck
            // its current worker and pin the ticket in this same handoff.
            const managed = @import("tenant_managed.zig");
            const id = try managed.ticketKey(a, false, member.root, job.bounds.from);
            const ticket = try Stream.read(child, dest.name, id) orelse return error.Forbidden;
            var task = try managed.parse(a, ticket);
            if (task.migration or task.generation != other.generation or task.root != member.root or
                !eq(u8, task.source, member.source)) return error.Forbidden;
            try task.check(child, id);
            try tx.observe(a, id, ticket);
        }
        const fence = try std.fmt.allocPrint(a, "{s}handoff", .{origin.prefix});
        const row = try Stream.read(child, origin.name, fence);
        var route = if (row) |r| try record_reader.parseFromSliceLeaky(placement.Owner, a, r.json, .{}) else placement.Owner{ .epoch = 0, .target = member.root, .partition = member.target, .moved_ms = 0 };
        if (row != null and route.epoch == 0) return error.Forbidden;
        const dedicated = try route.dedicated(member.root, member.target);
        if (dedicated != (owner.target == owner.partition)) return error.VersionConflict;
        try tx.observe(a, fence, row);
        var rule = target.partition.?;
        rule.generation = other.generation;
        _ = try replica.requireIntent(child, dest, fence, rule, other, tx);
        if (dedicated) {
            std.mem.swap(Access, &child, &root);
            std.mem.swap(Stream, &origin, &dest);
        }
        has_exact = has_exact or !rule.pooled;
        const key = try std.fmt.allocPrint(a, "{s}partition/{d}", .{ dest.prefix, route.epoch });
        const checkpoint = try Stream.read(child, dest.name, key) orelse return error.ReadUnavailable;
        const pos = try record_reader.parseFromSliceLeaky(replica.Position, a, checkpoint.json, .{});
        if (!eq(u8, pos.principal, job.grant.grant_key) or !ready(cuts, root, child, origin, dest, pos)) return error.ReadUnavailable;
        try tx.observe(a, key, checkpoint);
        try tx.pin(a, origin);
        try tx.pin(a, dest);
        tx.deletes = try std.mem.concat(a, S, &.{ tx.deletes, &.{key} });
        route.epoch = try std.math.add(u64, route.epoch, 1);
        route.target = child.table.id;
        route.moved_ms = now(job);
        try tx.put(a, fence, route);
    }
    // A tenant has one voter pool covering all its exact targets. Qualify
    // the entire family on one fresh cut, after every checkpoint is ready.
    if (has_exact and owner.target != owner.partition) try replica.checkPool(job);
}

fn ready(cuts: *Adapter.TenantPolicies, root: Access, child: Access, origin: Stream, dest: Stream, pos: replica.Position) bool {
    const from = cuts.cuts.get(root.table.id) orelse return false;
    const to = cuts.cuts.get(child.table.id) orelse return false;
    return from.portable and to.portable and pos.copied and pos.source == root.table.id and
        pos.source_generation == from.generation and pos.target_generation == to.generation and
        pos.source_epoch == from.epoch and pos.target_epoch == to.epoch and
        pos.source_schema == from.schema and pos.target_schema == to.schema and
        origin.state.sequence == pos.sequence and dest.state.sequence == pos.applied;
}

// Advisory counters only. Bounded coalescing prevents one private write
// per search. A conflict may lose a sample, never a grant or a quota.
pub fn record(x: Access, work: control.Work) !void {
    const pin = x.owner_pin orelse return;
    if (pin.active != x.table.id) return;
    const profile = x.server.tenantProfile().?;
    const root = x.entry.replica_source orelse x.entry.table_id;
    const target = profile.partitionFor(root, x.tenant) orelse return;
    if (target.partition.?.mode != .catalog) return;
    const delta = x.server.tenant_work.record(x.table.id, x.tenant, now(x), work) orelse return;
    const plan_key = try std.fmt.allocPrint(x.a, "c1/{d}/{s}placement", .{ root, x.bounds.from });
    const plan = try Stream.read(x, pin.control, plan_key) orelse return;
    const request = try routing.parseRequest(x.a, plan.json, target);
    if (!request.promote.needsReads() and request.mode != .observe) return;
    const stream = try Stream.open(x);
    const key = try std.fmt.allocPrint(x.a, "{s}work", .{stream.prefix});
    const row = try Stream.read(x, stream.name, key);
    var stats = if (row) |value| try record_reader.parseFromSliceLeaky(control.Work, x.a, value.json, .{}) else control.Work{};
    stats.add(delta);
    var tx = try docs.Control.init(x);
    try tx.observe(x.a, key, row);
    try tx.observe(x.a, plan_key, plan);
    try tx.put(x.a, key, stats);
    try tx.commit(x, stream);
}

pub fn workload(x: Access, stream: Stream, r: control.Request) !control.Work {
    var work = control.Work{};
    if (r.promote.needsReads() or r.mode == .observe) {
        const key = try std.fmt.allocPrint(x.a, "{s}work", .{stream.prefix});
        if (try Stream.read(x, stream.name, key)) |row| work = try record_reader.parseFromSliceLeaky(control.Work, x.a, row.json, .{});
    }
    work.write_bytes = stream.state.write_bytes orelse 0;
    return work;
}

// Read only candidate IDs from an up-to-date secondary. Hydration and
// scoring always use the authorized primary table at the pinned head.
pub const Secondary = struct {
    access: Access,
    stream: Stream,
    request: routing.Pin,
    intent: routing.Pin,
    pub fn recheck(self: Secondary, adapter: *Adapter) !void {
        try @import("tenant_postings.zig").recheck(self.access, self.stream);
        try self.request.validate(self.access.a, adapter);
        try self.intent.validate(self.access.a, adapter);
    }
};

pub fn secondary(x: Access, adapter: *Adapter, origin: Stream, text: bool) !?Secondary {
    if (!x.entry.partitioned or x.filter != null) return null;
    const a = x.a;
    const pin = x.owner_pin orelse return error.Forbidden;
    const target = x.server.tenantProfile().?.partitionFor(x.table.id, x.tenant) orelse return null;
    const p = target.partition.?;
    if (p.mode != .catalog) return null;
    const key = try std.fmt.allocPrint(a, "{s}placement", .{origin.prefix});
    const row = try Stream.read(x, origin.name, key) orelse return null;
    const r = try routing.parseRequest(a, row.json, target);
    if (r.mode != .indexes or !(if (text) r.text else r.vector)) return null;
    const cuts = adapter.tenant_policies orelse return error.Forbidden;
    adapter.binding_partition = target.table_id;
    defer adapter.binding_partition = null;
    if (x.caller.gateway_policy != null) adapter.partition_resource = (x.table.scope orelse return error.Forbidden).name;
    defer adapter.partition_resource = null;
    const child = try docs.bindAccess(a, adapter, .{ .op = .query, .table = p.name }, x.grant, x.tenant, x.bounds, p.name);
    if (target.table_id != child.table.id or child.filter != null or !eq(u8, x.table.schema_json, child.table.schema_json)) return error.Forbidden;
    const dest = try Stream.open(child);
    // A control-plane edit is not effective until a worker has pinned
    // the same generation and request. Recheck that pin after hydration.
    var rule = p;
    rule.generation = r.generation;
    const intent = replica.requireIntent(child, dest, pin.key, rule, r, null) catch |err| switch (err) {
        error.VersionConflict, error.ReadUnavailable => {
            if (text and x.entry.native_text_index == null) return error.VersionConflict;
            return null;
        },
        else => return err,
    };
    const position = try std.fmt.allocPrint(a, "{s}partition/{d}", .{ dest.prefix, pin.epoch });
    const checkpoint = try Stream.read(x, origin.name, position) orelse {
        if (text and x.entry.native_text_index == null) return error.VersionConflict;
        return null;
    };
    const pos = try record_reader.parseFromSliceLeaky(replica.Position, a, checkpoint.json, .{});
    const worker = try @import("tenant_grant.zig").keyAlloc(a, x.tenant, r.worker);
    if (!eq(u8, pos.principal, worker) or !ready(cuts, x, child, origin, dest, pos)) {
        if (text and x.entry.native_text_index == null) return error.VersionConflict;
        return null;
    }
    if (row.version == 0 or row.expected_content_digest == null) return error.Forbidden;
    return .{ .access = child, .stream = dest, .request = .{ .control = origin.name, .key = key, .version = row.version, .digest = row.expected_content_digest, .active = x.table.id }, .intent = intent };
}
