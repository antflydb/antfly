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

//! Online conversion of a native SQL relation. Each legacy row is exchanged
//! for one scoped row in a single integrity-checked commit. The serving route
//! remains a mixed scan until an independent pass sees no legacy identity.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const Adapter = @import("execution.zig").Adapter;
const docs = @import("tenant_documents.zig");
const jobs = @import("tenant_jobs.zig");
const managed = @import("tenant_managed.zig");
const grants = @import("tenant_grant.zig");
const native = @import("tenant_set.zig");
const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
const http = @import("antfly_source_root").antfly_sources.http_server;
const A = std.mem.Allocator;
const S = []const u8;
const batch_size = 32;

pub fn ready(a: A, adapter: *Adapter, table: catalog.Table) !bool {
    const who = adapter.identity.* orelse return error.Forbidden;
    const tenant = try scope.selected(a, who.metadata_json) orelse return error.Forbidden;
    const prefix = (try scope.Range.init(a, tenant, null)).from;
    const id = try managed.ticketKey(a, true, table.id, prefix);
    const profile = adapter.server.tenantProfile() orelse return error.Forbidden;
    const name = try grants.controlTable(a, adapter.server, adapter.context, profile.grants_table_id orelse return error.Forbidden);
    const row = try @import("tenant_routing.zig").Pin.read(a, adapter, name, id) orelse return false;
    const task = try managed.parse(a, row);
    if (!task.migration or task.root != table.id or task.target != table.id) return error.Forbidden;
    return task.writer_version == 1 and task.phase == .ready and task.schema == table.schema_version;
}

fn insertion(x: docs.Access, row: catalog.Row, key: S) !catalog.Mutation {
    const a = x.a;
    var image = std.json.Value{ .object = .empty };
    var nulls: std.ArrayList(S) = .empty;
    if (x.table.storage_mode == .document) {
        const original = row.document orelse return error.InvalidSqlBackendResponse;
        if (original != .object) return error.InvalidSqlBackendResponse;
        var it = original.object.iterator();
        while (it.next()) |member| {
            const name = member.key_ptr.*;
            if (std.mem.eql(u8, name, "_id")) continue;
            if (x.table.column(name)) |c| {
                if (c.generated) continue;
            } else |_| {}
            try image.object.put(a, name, member.value_ptr.*);
        }
    } else {
        for (x.table.columns) |column| {
            if (column.generated or !try row.hasField(column.path)) continue;
            const cell = try row.cell(column.path);
            if (column.type == .json and cell.value == .null and !cell.sql_null) try nulls.append(a, column.path);
            try image.object.put(a, column.path, try local.sql_runtime.encodeStorageDatumTyped(a, cell, column, column.element_type, 8 << 20));
        }
    }
    const owner = image.object.get(x.entry.tenant_column) orelse return error.Forbidden;
    if (owner != .string or !std.mem.eql(u8, owner.string, x.tenant)) return error.Forbidden;
    return .{ .key = key, .row = image, .json_null_fields = nulls.items, .unique_absence = true, .expected_version = 0, .row_policy_requirement = .insert_select };
}

pub fn advance(x: docs.Access, cuts: *Adapter.TenantPolicies, adapter: *Adapter, attempt: jobs.Attempt) !docs.Response {
    const task = attempt.task orelse return error.Forbidden;
    const a = x.a;
    const cut = cuts.cuts.get(x.table.id) orelse return error.Forbidden;
    if (!task.migration or task.writer_version != 1 or cut.writer_version != task.writer_version or !cut.portable or !cut.whole_tenant or !try http.tablePermissionCurrentlyAllowed(x.caller.*, task.source, .write)) return error.Forbidden;
    if (task.schema != 0 and (task.schema != cut.schema or task.policy != cut.generation or task.epoch != cut.epoch)) return error.CatalogGenerationChanged;
    task.schema = cut.schema;
    task.policy = cut.generation;
    task.epoch = cut.epoch;
    var slot = try x.server.acquireSqlExecution(true);
    defer slot.release();
    defer adapter.releaseExecutionOwners();
    task.stage = .schema;
    var state = try native.State.open(x, cuts, adapter, .{ .table = task.source, .op = .insert });
    try native.authorizeNative(adapter, x, .delete);
    const fields = try a.alloc(S, x.table.columns.len);
    for (x.table.columns, fields) |column, *out| out.* = column.name;
    const backend = state.native;
    task.stage = .scan;
    const limit = if (x.server.tenantProfile().?.placement.transfers) |b| @min(batch_size, b.page_rows, attempt.page_rows) else batch_size;
    const cursor = try backend.vtable.open_scan.?(backend.ptr, a, x.table, .{
        .fields = fields,
        .primary_order = true,
        .limit = limit,
        .include_primary_digest = true,
        .include_document = x.table.storage_mode == .document,
        .after = if (task.after.len == 0) null else task.after,
    }) orelse return error.SqlStatementReadUnavailable;
    defer cursor.close(cursor.ptr);
    const page = try cursor.next(cursor.ptr, a, limit);
    defer page.deinit();
    task.stage = .rewrite;
    // The SQL generator supplies the same opaque scoped identity as an
    // ordinary insert. Encoding a legacy key could collide with an existing
    // scoped row or exceed the physical key bound. Absence is still checked
    // in the data transaction, independently of identity generation.
    const writer = state.backend();
    var mutations: std.ArrayList(catalog.Mutation) = .empty;
    var tx = try docs.Control.init(x);
    const inspecting = task.phase == .inspecting;
    var last = task.after;
    for (page.rows) |row| {
        if (!std.mem.lessThan(u8, last, row.id) or row.id.len > managed.max_legacy_key_bytes or row.stale_frozen_birth) return error.InvalidSqlBackendResponse;
        last = row.id;
        if (inspecting) task.scanned = try std.math.add(u64, task.scanned, 1);
        if (x.key(row.id)) |_| continue else |_| {}
        if (task.phase == .validating) return error.VersionConflict;
        if (row.version == 0 or row.expected_content_digest == null) return error.InvalidSqlBackendResponse;
        const key = try writer.vtable.generate_row_id.?(writer.ptr, a);
        const image = try insertion(x, row, key);
        try x.key(key);
        if (inspecting) {
            if (task.mapped) _ = try managed.mappingKey(a, x.table.id, x.bounds.from, row.id);
            task.legacy = try std.math.add(u64, task.legacy, 1);
            continue;
        }
        if (!task.logical_pk and !task.mapped) return error.Forbidden;
        if (task.mapped) {
            const id = try managed.mappingKey(a, x.table.id, x.bounds.from, row.id);
            try tx.observe(a, id, null);
            try tx.put(a, id, managed.Mapping{ .old = row.id, .new = key });
            local.storage_write_amplification_trace.Process.record(.mapped_bytes, id.len + tx.writes.items[tx.writes.items.len - 1].value.len);
            if (task.retention == null) task.retention = .{ .bytes = if (task.rows == 0) 0 else null };
            if (task.retention.?.bytes) |n| {
                task.retention.?.bytes = try std.math.add(u64, n, id.len + tx.writes.items[tx.writes.items.len - 1].value.len);
            }
        }
        try mutations.append(a, .{ .key = row.id, .row = null, .expected_version = row.version, .expected_content_digest = row.expected_content_digest, .expected_mutation_revision = row.expected_mutation_revision, .row_policy_requirement = .delete_select });
        try mutations.append(a, image);
    }
    // A filtered page can be empty without being the end of the scan.
    const done = page.after == null and (task.phase == .validating or (inspecting and task.preflight));
    if (page.after) |after| {
        if (!std.mem.lessThan(u8, task.after, after) or std.mem.lessThan(u8, after, last) or after.len > managed.max_legacy_key_bytes) return error.InvalidSqlBackendResponse;
        task.after = after;
    } else {
        task.after = "";
        if (!done) task.phase = if (inspecting) .copying else .validating;
    }
    task.stage = .checkpoint;
    const profile = x.server.tenantProfile().?;
    const table = try grants.controlTable(a, x.server, x.context, profile.grants_table_id orelse return error.Forbidden);
    try attempt.advance(x, &tx, mutations.items.len / 2, done);
    task.stage = .prepare;
    var batch = docs.Batch{};
    var deletes: std.ArrayList(S) = .empty;
    const prepared = if (mutations.items.len == 0) mutations.items else try adapter.prepareTenantMutations(a, x.table, mutations.items);
    if (prepared.len != mutations.items.len) return error.InvalidSqlBackendResponse;
    const predicates = try a.alloc(docs.Predicate, prepared.len);
    for (prepared, predicates, mutations.items) |item, *guard, original| {
        if (!std.mem.eql(u8, item.key, original.key) or (item.row == null) != (original.row == null)) return error.Forbidden;
        guard.* = .{ .key = item.key, .unique_absence = original.unique_absence, .expected_version = original.expected_version, .expected_content_digest = original.expected_content_digest, .expected_mutation_revision = original.expected_mutation_revision, .row_policy_requirement = original.row_policy_requirement };
        if (item.row) |doc| try batch.inserts.object.put(a, item.key, doc) else try deletes.append(a, item.key);
    }
    batch.deletes = deletes.items;
    if (profile.placement.transfers != null) try @import("tenant_controller.zig").chargeTable(x, table, &tx, attempt.id, batch, done or task.phase == .validating);
    task.stage = .publish;
    if (prepared.len != 0) {
        _ = try state.publishNative(a, prepared, batch, predicates, tx);
    } else {
        try cuts.validate(adapter);
        try x.grant.recheck(try grants.capture(a, x.server, x.caller.*, x.context));
        try tx.commitControl(a, x.server, x.context, table);
    }
    return .{ .body = "{}" };
}
