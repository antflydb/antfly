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

fn fenceKey(x: Access, id: u64) !S {
    return std.fmt.allocPrint(x.a, "c1/{d}/{s}handoff", .{ id, x.bounds.from });
}

// Even a writer that began before the handoff must predicate its commit
// on the same fence. A sealed source never becomes writable on restart.
pub fn admit(x: Access, stream: Stream, tx: *Control) !void {
    const key = try fenceKey(x, x.entry.replica_source orelse x.table.id);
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
    const tables = try adapter.resolveMany(x.a, &.{.{ .database = "default", .namespace = "public", .table = source }}, .read);
    // Resolution can install aliases and replace the permissions array.
    x.caller = adapter.identity.* orelse return error.Forbidden;
    if (tables.len != 1 or tables[0].id != id or tables[0].storage_mode != .document) return error.Forbidden;
    var src = x.*;
    src.table = tables[0];
    src.entry = try x.server.tenantProfile().?.lookup(id);
    if (!src.entry.durable_changes or src.entry.replica_source != null or !eq(src.entry.tenant_column, x.entry.tenant_column)) return error.Forbidden;
    if (try http.resolveEffectiveRowFilterJson(x.a, x.caller, src.table.physical_name) != null) return error.Forbidden;
    try adapter.verify(x.a, src.table);
    src.proof = try x.server.rowPolicyReadProof(x.a, &x.caller, x.context, id, src.table.physical_name, "default", src.table.schema_version) orelse return error.Forbidden;
    return src;
}

pub fn advance(access: Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, req: docs.Route, body: S) !docs.Response {
    var x = access;
    const a = x.a;
    const id = x.entry.replica_source orelse return error.Forbidden;
    const input = std.json.parseFromSliceLeaky(struct { source: S, limit: u8 = 64 }, a, body, .{}) catch return error.InvalidQueryRequest;
    if (input.limit == 0 or input.limit > 128) return error.InvalidQueryRequest;
    const source = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = input.source });
    const src = try sourceAccess(&x, adapter, source, id);
    if (req.attempt) |attempt| if (attempt.record.sources.len != 1 or attempt.record.sources[0] != id) return error.Forbidden;
    const origin = try Stream.open(src);
    const dest = try Stream.open(x);
    var tx = try Control.init(x);
    const fence = try fenceKey(x, id);
    const sealed = try Stream.read(x, dest.name, fence);
    if (sealed) |row| {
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
    try tx.observe(a, fence, null);
    const key = try std.fmt.allocPrint(a, "{s}replica", .{dest.prefix});
    const prior = try Stream.read(x, dest.name, key);
    try tx.observe(a, key, prior);
    const from = cuts.cuts.get(id) orelse return error.Forbidden;
    const to = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    if (!from.whole_tenant or !to.whole_tenant) return error.Forbidden;
    var pos = if (prior) |row| try std.json.parseFromSliceLeaky(Position, a, row.json, .{}) else Position{
        .source = id,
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
    if (pos.source != id or !eq(pos.principal, x.grant.grant_key) or pos.source_generation != from.generation or pos.target_generation != to.generation or
        pos.source_epoch != from.epoch or pos.target_epoch != to.epoch or pos.source_schema != from.schema or pos.target_schema != to.schema) return error.Forbidden;
    if (pos.applied != dest.state.sequence or pos.sequence > origin.state.sequence) return error.VersionConflict;
    const previous = pos;
    const keys = if (!pos.copied) try baseline(x, src, &pos, input.limit) else try replay(x, origin, &pos);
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
    const handoff = req.op == .cutover and caught_up;
    if (handoff) {
        try tx.pin(a, origin);
        try tx.put(a, fence, Handoff{ .target = x.table.id });
    }
    const finish_job = if (req.attempt) |attempt| caught_up and !attempt.continuous() else false;
    if (finish_job or handoff or prior == null or !std.meta.eql(previous, pos)) {
        if (req.attempt) |attempt| try attempt.advance(x, &tx, n, finish_job);
        try tx.put(a, key, pos);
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
    return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .status = status, .sequence = pos.sequence, .head = origin.state.sequence, .rows_affected = n }, .{}) };
}
