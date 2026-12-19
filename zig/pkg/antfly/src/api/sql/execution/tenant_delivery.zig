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

//! Tenant-only snapshot and logical log delivery. Cursors locate pages.
//! The enclosing dispatcher verifies the live grant on every request.
const std = @import("std");
const http = @import("../../http_server.zig");
const docs = @import("tenant_documents.zig");
const Policies = @import("execution.zig").Adapter.TenantPolicies;
const S = []const u8;
const Json = std.json.Value;

fn eq(left: S, right: S) bool {
    return std.mem.eql(u8, left, right);
}

// The scope identifies the exact publication, grant incarnation, caller
// and table. It is not an authorization token.
fn scope(x: docs.Access, cuts: *Policies) !S {
    const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    const material = try std.json.Stringify.valueAlloc(x.a, .{
        .table = x.table.id,
        .tenant = x.tenant,
        .policy = cut,
        .filter = x.filter,
        .credential = x.grant.grant_key,
        .version = x.grant.version,
        .digest = x.grant.grant_digest orelse return error.Forbidden,
        .instance = x.caller.user_instance_id,
        .metadata = x.caller.metadata_json,
        .roles = x.caller.roles,
        .policy_roles = x.caller.bound_policy_roles,
    }, .{});
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(material, &digest, .{});
    return std.fmt.allocPrint(x.a, "{x}", .{&digest});
}

pub fn authorizeReplication(x: docs.Access, cuts: *Policies) !void {
    const name = (x.table.scope orelse return error.Forbidden).name;
    const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    if (!x.entry.raw_changes or !x.grant.raw_changes or !cut.whole_tenant or
        x.caller.gateway_policy != null or x.filter != null or
        !try http.tablePermissionCurrentlyAllowed(x.caller, name, .replicate)) return error.Forbidden;
}

const Record = struct {
    sequence: u64,
    first: u64,
    last: u64,
    inserts: Json = .{ .object = .empty },
    deletes: []const S = &.{},
    generation: u64,
    epoch: u64,
    schema: u32,
};
fn logKey(x: docs.Access, s: docs.Stream, seq: u64) !S {
    return std.fmt.allocPrint(x.a, "{s}raw/{d}", .{ s.prefix, seq });
}

// Never hydrate a log entry from today's primary. Keep exact committed
// inputs and private tombstones in the same transaction as the mutations.
pub fn append(x: docs.Access, cuts: *Policies, s: docs.Stream, tx: *docs.Control, op: docs.Operation, event: docs.Stream.Event, first: u64, last: u64, data: docs.Batch) !void {
    const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    var record: Record = .{ .sequence = event.sequence, .first = first, .last = last, .generation = cut.generation, .epoch = cut.epoch, .schema = cut.schema, .deletes = event.deleted orelse &.{} };
    // Backfill changes postings only. Emit an empty log position.
    if (op != .reindex) for (event.keys) |id| {
        try record.inserts.object.put(x.a, id, data.inserts.object.get(id) orelse return error.InvalidSqlBackendResponse);
    };
    const bytes = try std.json.Stringify.valueAlloc(x.a, record, .{});
    if (bytes.len > 4 << 20) return error.SqlProgramLimitExceeded;
    try tx.writes.append(x.a, .{ .key = try logKey(x, s, event.sequence), .value = bytes });
}

pub fn read(x: docs.Access, cuts: *Policies, op: docs.Operation, body: S) !docs.Response {
    if (op == .raw_changes) try authorizeReplication(x, cuts) else if (!x.entry.export_rows or !x.grant.export_rows) return error.Forbidden;
    const stamp = try scope(x, cuts);
    const s = try docs.Stream.open(x);
    if (op == .export_page) return snapshot(x, s, stamp, body);
    const input = std.json.parseFromSliceLeaky(struct { after: ?u64 = null, scope: ?S = null }, x.a, body, .{}) catch return error.InvalidQueryRequest;
    const first = s.state.raw_from orelse return error.Forbidden;
    if ((input.after == null) != (input.scope == null)) return error.InvalidQueryRequest;
    if (input.scope) |value| if (!eq(value, stamp)) return error.CursorExpired;
    var pos = input.after orelse s.state.sequence;
    if (pos < first - 1 or pos > s.state.sequence) return error.CursorExpired;
    var entry: ?Record = null;
    if (pos < s.state.sequence) {
        pos += 1;
        const row = (try docs.Stream.read(x, s.name, try logKey(x, s, pos))) orelse return error.CursorExpired;
        const item = try std.json.parseFromSliceLeaky(Record, x.a, row.json, .{ .parse_numbers = false });
        const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
        if (item.sequence != pos or item.first < first or item.first > pos or item.last < pos or item.last > s.state.sequence or
            item.generation != cut.generation or item.epoch != cut.epoch or item.schema != cut.schema or item.inserts != .object or
            item.inserts.object.count() + item.deletes.len > 128) return error.CursorExpired;
        for (item.inserts.object.keys(), item.inserts.object.values()) |id, doc| {
            try x.key(id);
            if (doc != .object) return error.Forbidden;
            const owner = doc.object.get(x.entry.tenant_column) orelse return error.Forbidden;
            if (owner != .string or !eq(x.tenant, owner.string)) return error.Forbidden;
        }
        for (item.deletes) |id| try x.key(id);
        entry = item;
    }
    return .{ .body = try std.json.Stringify.valueAlloc(x.a, .{ .scope = stamp, .cursor = pos, .head = s.state.sequence, .available_from = first, .entry = entry }, .{}) };
}

fn snapshot(x: docs.Access, s: docs.Stream, stamp: S, body: S) !docs.Response {
    const input = std.json.parseFromSliceLeaky(struct { limit: u16 = 64, after: S = "", scope: ?S = null, head: ?u64 = null }, x.a, body, .{}) catch return error.InvalidQueryRequest;
    if (input.limit == 0 or input.limit > 128) return error.InvalidQueryRequest;
    if (input.after.len != 0) {
        try x.key(input.after);
        if (!eq(input.scope orelse return error.InvalidQueryRequest, stamp) or input.head != s.state.sequence) return error.CursorExpired;
    } else if (input.scope != null or input.head != null) return error.InvalidQueryRequest;
    const scan = try std.json.Stringify.valueAlloc(x.a, .{ .from = input.after, .limit = input.limit, .inclusive_from = false }, .{});
    const page = try x.scan(scan, false);
    var lines = std.mem.tokenizeScalar(u8, page, '\n');
    var last = input.after;
    var rows: Json = .{ .object = .empty };
    while (lines.next()) |line| {
        const id = (try std.json.parseFromSliceLeaky(struct { _id: S }, x.a, line, .{ .ignore_unknown_fields = true }))._id;
        try x.key(id);
        if (rows.object.count() >= input.limit or !std.mem.lessThan(u8, last, id)) return error.InvalidSqlBackendResponse;
        const image = try x.lookup(id, "");
        if (image.status != 200) return error.CursorExpired;
        var doc = try std.json.parseFromSliceLeaky(Json, x.a, image.body, .{ .parse_numbers = false });
        if (doc != .object) return error.InvalidSqlBackendResponse;
        _ = doc.object.orderedRemove("_id");
        const owner = doc.object.get(x.entry.tenant_column) orelse return error.Forbidden;
        if (owner != .string or !eq(owner.string, x.tenant)) return error.Forbidden;
        try rows.object.put(x.a, id, doc);
        last = id;
    }
    // Short pages can occur at shard boundaries. Only an empty page
    // terminates the export. Reject concurrent dispatcher mutations.
    const current = try docs.Stream.open(x);
    if (s.version != current.version or !std.meta.eql(s.digest, current.digest)) return error.CursorExpired;
    return .{ .body = try std.json.Stringify.valueAlloc(x.a, .{ .scope = stamp, .head = s.state.sequence, .rows = rows, .next = if (rows.object.count() == 0) @as(S, "") else last }, .{}) };
}
