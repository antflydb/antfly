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

//! Durable tenant work. Submission, recovery and status can start
//! an attempt. Workers only retain private row keys and reload all authority.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const http = @import("antfly_source_root").antfly_sources.http_server;
const docs = @import("tenant_documents.zig");
const grants = @import("tenant_grant.zig");
const dml = @import("tenant_dml.zig");
const A = std.mem.Allocator;
const S = []const u8;
const Server = http.ApiHttpServer;
const Context = local.api_operation.RequestContext;
const Row = local.api_table_read_source.LookupResponse;
const Adapter = @import("execution.zig").Adapter;
const managed = @import("tenant_managed.zig");
const Kind = enum { sql, index, wasm, sync, replicate, cutover };
// Keep SQL parameters in their original decimal representation through
// submission, status changes, and the worker's reload of a pending record.
const job_json: std.json.ParseOptions = .{ .parse_numbers = false };
const Input = struct { id: S, task: Kind = .sql, statement: S = "", parameters: []const std.json.Value = &.{}, read_tables: []const S = &.{}, keys: []const S = &.{}, source: S = "", module: S = "" };
// Decode only a scheduling hint. Work reloads the record and rederives
// the entire key from the live credential and grant before committing.
const Marker = struct {
    job_id: S,
    tenant: S,

    fn parse(a: A, raw: S) !Marker {
        // jq/j1/<table-id>/v1/<encoded tenant>/<principal>/...
        if (!std.mem.startsWith(u8, raw, "jq/")) return error.InvalidQueryRequest;
        const controller = managed.managed(raw[3..]);
        if (!controller and !std.mem.startsWith(u8, raw, "jq/j1/")) return error.InvalidQueryRequest;
        var parts = std.mem.splitScalar(u8, raw[6..], '/');
        _ = try std.fmt.parseInt(u64, parts.next() orelse return error.InvalidQueryRequest, 10);
        if (!std.mem.eql(u8, parts.next() orelse return error.InvalidQueryRequest, if (controller) "t" else "v1")) return error.InvalidQueryRequest;
        const tenant = parts.next() orelse return error.InvalidQueryRequest;
        if (tenant.len == 0 or (controller and tenant.len > 342) or parts.next() == null) return error.InvalidQueryRequest;
        const codec = std.base64.url_safe_no_pad.Decoder;
        const decoded = try a.alloc(u8, try codec.calcSizeForSlice(tenant));
        try codec.decode(decoded, tenant);
        return .{ .job_id = raw[3..], .tenant = decoded };
    }
};
fn marker(a: A, id: S) !S {
    return std.fmt.allocPrint(a, "jq/{s}", .{id});
}
fn clearMarker(a: A, id: S) ![]const S {
    return a.dupe(S, &.{try marker(a, id)});
}
const Status = enum { pending, completed, canceled, failed };
const Record = struct {
    input: Input,
    table: S,
    username: S,
    principal: S,
    instance: S,
    status: Status,
    affected: usize = 0,
    sources: []const u64 = &.{},
    queued: bool = false,

    fn plan(self: Record, program: *const local.sql_compiler.Compiled) !docs.Route {
        if (program.parameter_count != self.input.parameters.len) return error.InvalidSqlParameters;
        const parsed = try dml.general(program, self.input.parameters);
        if (!std.mem.eql(u8, parsed.route.table, self.table)) return error.Forbidden;
        return parsed.route;
    }
    fn response(self: Record, a: A) !docs.Response {
        return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .id = self.input.id, .status = self.status, .rows_affected = self.affected, .task = self.input.task }, .{}) };
    }
};

fn key(x: docs.Access, id: S) !S {
    if (!x.entry.server_jobs or id.len == 0 or id.len > 64) return error.Forbidden;
    for (id) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '-' and byte != '_') return error.InvalidQueryRequest;
    const digest = x.grant.grant_digest orelse return error.Forbidden;
    return std.fmt.allocPrint(x.a, "j1/{d}/{s}/{d}/{x}/{x}/{s}", .{ x.table.id, x.grant.grant_key, x.grant.version, &digest, &(x.caller.user_instance_id orelse return error.Forbidden), id });
}

pub const Attempt = struct {
    id: S,
    row: Row,
    record: Record,
    task: ?*managed.Task = null,
    page_rows: u8 = 128,

    pub fn controller(id: S, row: Row, task: *managed.Task, table: S) Attempt {
        return .{ .id = id, .row = row, .task = task, .record = .{ .table = table, .input = .{ .id = id, .task = .replicate, .source = task.source }, .username = "", .principal = task.worker, .instance = task.instance, .status = .pending, .sources = (&task.root)[0..1] } };
    }

    // Return the page's entire allocation to the same tenant budget before
    // attempting a failure CAS. A backing allocator failure remains retryable.
    pub fn executePage(self: Attempt, budget: *local.sql_memory_budget, server: *Server, identity: *?http.AuthenticatedIdentity, ctx: Context) !void {
        var page = std.heap.ArenaAllocator.init(budget.allocator());
        defer page.deinit();
        self.execute(page.allocator(), server, identity, ctx) catch |err| {
            if (err == error.OutOfMemory and budget.allocationFailureIsLocal()) return error.SqlProgramLimitExceeded;
            return err;
        };
    }

    fn execute(self: Attempt, a: A, server: *Server, identity: *?http.AuthenticatedIdentity, ctx: Context) !void {
        const record = self.record;
        const input = record.input;
        var program = if (input.task == .sql) try local.sql_compiler.compile(a, input.statement, .{}) else null;
        defer if (program) |*compiled| compiled.deinit();
        var route: docs.Route = switch (input.task) {
            .sql => try record.plan(&program.?),
            .sync, .replicate => .{ .table = record.table, .op = if (self.task != null and self.task.?.migration) .native_job else .sync_replica },
            .cutover => .{ .table = record.table, .op = .cutover },
            .index => .{ .table = record.table, .op = .reindex },
            .wasm => .{ .table = record.table, .op = .transform },
        };
        route.attempt = self;
        const body = switch (input.task) {
            .sql, .wasm => "",
            .index => try std.json.Stringify.valueAlloc(a, .{ .keys = input.keys }, .{}),
            else => try std.json.Stringify.valueAlloc(a, .{ .source = input.source }, .{}),
        };
        _ = try docs.execute(a, server, identity, ctx, route, "", body);
    }

    pub fn check(self: Attempt, x: docs.Access) !void {
        if (self.task) |task| return task.check(x, self.id);
        if (self.record.status != .pending or !std.mem.eql(u8, self.id, try key(x, self.record.input.id))) return error.Forbidden;
    }
    pub fn source(self: Attempt, name: S, id: ?u64) !void {
        if (self.record.input.read_tables.len != self.record.sources.len) return error.Forbidden;
        for (self.record.input.read_tables, self.record.sources) |table, bound| {
            if (std.mem.eql(u8, name, table) and (id == null or id.? == bound)) return;
        }
        return error.Forbidden;
    }
    pub fn done(self: Attempt, x: docs.Access, tx: *docs.Control, n: usize) !void {
        try self.advance(x, tx, n, true);
    }
    pub fn continuous(self: Attempt) bool {
        return self.record.input.task == .replicate;
    }
    pub fn advance(self: Attempt, x: docs.Access, tx: *docs.Control, n: usize, finish: bool) !void {
        try self.check(x);
        if (self.task) |task| {
            task.rows = try std.math.add(u64, task.rows, n);
            task.reason = .none;
            task.stage = .checkpoint;
            if (finish) task.phase = if (task.preflight) .checked else .ready else if (task.phase == .queued) task.phase = .copying;
            try tx.observe(x.a, self.id, self.row);
            var checkpoint = task.*;
            checkpoint.stage = .none;
            try checkpoint.store(x.a, tx, self.id, false);
            task.stage = .publish;
            return;
        }
        var record = self.record;
        if (finish) {
            record.status = .completed;
            if (record.queued) tx.deletes = try std.mem.concat(x.a, S, &.{ tx.deletes, try clearMarker(x.a, self.id) });
        }
        record.affected = std.math.add(usize, record.affected, n) catch return error.SqlProgramLimitExceeded;
        try tx.observe(x.a, self.id, self.row);
        // A checkpoint still loses to cancellation. It must not change
        // the job version when only the replica state changed.
        if (!finish and n == 0) return;
        try tx.put(x.a, self.id, record);
    }
};

test "mounted SQL original joins tenant job progress preserves cancellation predicates" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const user = http.AuthenticatedIdentity{ .username = @constCast("worker"), .user_instance_id = @splat(7) };
    const x = docs.Access{
        .a = a,
        .server = undefined,
        .caller = &user,
        .context = .{},
        .tenant = "a",
        .bounds = .{ .from = "t/YQ/", .to = "t/YQ0", .inclusive = true },
        .table = .{ .id = 45, .physical_name = "replica", .schema_version = 1, .columns = &.{}, .storage_mode = .document },
        .entry = .{ .table_id = 45, .server_jobs = true },
        .proof = "",
        .grant = .{ .grant_key = "v1/YQ/dw", .grant_digest = @splat(3), .version = 1, .revision = 1, .audience_id = "" },
        .filter = null,
    };
    const id = try key(x, "balance");
    const attempt = Attempt{
        .id = id,
        .row = .{ .json = &.{}, .version = 78, .expected_content_digest = @splat(5) },
        .record = .{
            .input = .{ .id = "balance", .task = .replicate },
            .status = .pending,
            .table = "replica",
            .username = "worker",
            .principal = "w",
            .instance = "",
            .queued = true,
            .affected = 9,
        },
    };
    for ([_]usize{ 0, 2, 0 }, [_]bool{ false, false, true }) |n, finish| {
        var tx = try docs.Control.init(x);
        try attempt.advance(x, &tx, n, finish);
        try std.testing.expectEqual(2, tx.guards.items.len);
        const guard = tx.guards.items[1];
        try std.testing.expectEqualStrings(id, guard.key);
        try std.testing.expectEqual(attempt.row.version, guard.expected_version);
        try std.testing.expectEqual(attempt.row.expected_content_digest, guard.expected_content_digest);
        try std.testing.expectEqual(@intFromBool(finish), tx.deletes.len);
        if (n == 0 and !finish) {
            try std.testing.expectEqual(0, tx.writes.items.len);
        } else {
            try std.testing.expectEqual(1, tx.writes.items.len);
            const record = try std.json.parseFromSliceLeaky(Record, a, tx.writes.items[0].value, job_json);
            try std.testing.expectEqual(9 + n, record.affected);
            try std.testing.expectEqual(if (finish) Status.completed else Status.pending, record.status);
        }
    }
    var revoked = x;
    revoked.grant.version += 1;
    var stale = try docs.Control.init(revoked);
    try std.testing.expectError(error.Forbidden, attempt.advance(revoked, &stale, 0, false));
}

fn authorize(x: *const docs.Access, adapter: *Adapter, record: *Record) !void {
    const input = record.input;
    if (input.task != .sql and (input.statement.len != 0 or input.parameters.len != 0 or input.read_tables.len != 0)) return error.InvalidQueryRequest;
    if (input.task != .index and input.task != .wasm and input.keys.len != 0) return error.InvalidQueryRequest;
    if (input.task != .wasm and input.module.len != 0) return error.InvalidQueryRequest;
    switch (input.task) {
        .sql => {
            if (!x.entry.sql_set_writes) return error.Forbidden;
            if (input.statement.len == 0 or input.statement.len > 32768 or input.read_tables.len > 8 or input.source.len != 0) return error.InvalidQueryRequest;
            var program = local.sql_compiler.compile(x.a, input.statement, .{}) catch return error.InvalidQueryRequest;
            defer program.deinit();
            _ = try record.plan(&program);
            const ids = try x.a.alloc(u64, input.read_tables.len);
            for (input.read_tables, 0..) |table, i| {
                _ = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = table });
                if (!try http.tablePermissionCurrentlyAllowed(x.caller.*, table, .read)) return error.Forbidden;
                const resolved = try adapter.resolveMany(x.a, &.{.{ .database = "default", .namespace = "public", .table = table }}, .read);
                if (resolved.len != 1 or resolved[0].storage_mode != .document or resolved[0].id == x.table.id or
                    std.mem.indexOfScalar(u64, ids[0..i], resolved[0].id) != null) return error.Forbidden;
                const entry = try x.server.tenantProfile().?.lookup(resolved[0].id);
                if (!entry.document_writes or entry.shared_reference or entry.audience_scoped) return error.Forbidden;
                try adapter.verify(x.a, resolved[0]);
                ids[i] = resolved[0].id;
            }
            record.sources = ids;
        },
        .wasm => {
            if (!x.entry.wasm_jobs or !x.grant.wasm_jobs) return error.Forbidden;
            if (input.source.len != 0 or input.keys.len == 0 or input.keys.len > 16) return error.InvalidQueryRequest;
            _ = try transformCode(x.a, input.module);
            for (input.keys, 0..) |doc, i| {
                try x.key(doc);
                for (input.keys[0..i]) |previous| if (std.mem.eql(u8, doc, previous)) return error.InvalidQueryRequest;
            }
        },
        .index => {
            if (!x.entry.search_index) return error.Forbidden;
            if (input.source.len != 0 or input.keys.len == 0 or input.keys.len > 128) return error.InvalidQueryRequest;
            for (input.keys) |doc| try x.key(doc);
        },
        .sync, .replicate, .cutover => {
            const table = try @import("../catalog/tenant_policy.zig").identifier(.{ .string = input.source });
            const id = x.entry.replica_source orelse return error.Forbidden;
            const replica = @import("tenant_replica.zig");
            try replica.requireDispatch(x, false);
            _ = try replica.sourceAccess(x, adapter, table, id);
            record.sources = try x.a.dupe(u64, &.{id});
        },
    }
}

fn transformCode(a: A, encoded: S) !S {
    const codec = std.base64.standard.Decoder;
    const len = codec.calcSizeForSlice(encoded) catch return error.InvalidQueryRequest;
    if (len < 8 or len > 32768) return error.InvalidQueryRequest;
    const bytes = try a.alloc(u8, len);
    codec.decode(bytes, encoded) catch return error.InvalidQueryRequest;
    if (!std.mem.startsWith(u8, bytes, "\x00asm\x01\x00\x00\x00")) return error.InvalidQueryRequest;
    return bytes;
}

/// One fresh, fuel-limited store per attempt. Only authorized current
/// images enter the guest. Its response has no control over keys or routes.
pub fn transform(x: docs.Access, attempt: Attempt, data: *docs.Batch) !void {
    const input = attempt.record.input;
    if (input.task != .wasm or !x.grant.wasm_jobs or !x.entry.wasm_jobs or data.inserts.object.count() != input.keys.len or input.keys.len == 0 or input.keys.len > 16) return error.Forbidden;
    const runtime = @import("../../../extensions/wasmtime_runtime.zig").PreparedSql;
    const code = try transformCode(x.a, input.module);
    const payload = try std.json.Stringify.valueAlloc(x.a, .{ .documents = data.inserts.object.values() }, .{});
    if (payload.len > runtime.max_json_bytes) return error.SqlProgramLimitExceeded;
    try x.context.ensureActive();
    var instance = runtime.prepareTransform(x.a, x.server.sharedApiIo() orelse return error.ReadUnavailable, code) catch |err| switch (err) {
        error.WasmtimeUnavailable => return error.ReadUnavailable,
        else => return error.InvalidQueryRequest,
    };
    defer instance.deinit();
    const raw = instance.invoke(x.a, payload) catch return error.InvalidQueryRequest;
    try x.context.ensureActive();
    const result = record_reader.parseFromSliceLeaky(struct { patches: []const std.json.Value }, x.a, raw, .{ .parse_numbers = false }) catch return error.InvalidQueryRequest;
    try applyPatches(x, data, result.patches);
}

pub fn applyPatches(x: docs.Access, data: *docs.Batch, patches: []const std.json.Value) !void {
    if (patches.len != data.inserts.object.count()) return error.InvalidQueryRequest;
    for (patches, data.inserts.object.values()) |patch, *doc| {
        if (patch != .object or patch.object.count() == 0) return error.InvalidQueryRequest;
        for (patch.object.keys(), patch.object.values()) |field, value| {
            if (field.len == 0 or field[0] == '_' or std.mem.eql(u8, field, x.entry.tenant_column)) return error.Forbidden;
            if (value == .array or value == .object) return error.InvalidQueryRequest;
            try doc.object.put(x.a, field, value);
        }
    }
}

pub fn command(x: docs.Access, adapter: *Adapter, req: docs.Route, body: S) !docs.Response {
    const input = record_reader.parseFromSliceLeaky(Input, x.a, body, job_json) catch return error.InvalidQueryRequest;
    const id = try key(x, input.id);
    const stream = try docs.Stream.open(x);
    if (req.op != .submit_job) {
        if (input.task != .sql or input.module.len != 0 or input.read_tables.len != 0 or input.keys.len != 0 or input.source.len != 0 or input.statement.len != 0 or input.parameters.len != 0) return error.InvalidQueryRequest;
        return existing(x, stream, id, req.op == .cancel_job);
    }
    const prior = try docs.Stream.read(x, stream.name, id);
    var tx = try docs.Control.init(x);
    try tx.observe(x.a, id, prior);
    if (prior != null) return error.VersionConflict;
    if (id.len > 4000) return error.SqlProgramLimitExceeded;
    var record: Record = .{ .input = input, .table = req.table, .username = x.caller.username, .principal = x.caller.credential_principal, .instance = try std.fmt.allocPrint(x.a, "{x}", .{&x.caller.user_instance_id.?}), .status = .pending };
    try authorize(&x, adapter, &record);
    try adapter.tenant_policies.?.validate(adapter);
    record.queued = true;
    try tx.put(x.a, try marker(x.a, id), .{ .pending = true });
    try tx.put(x.a, id, record);
    try tx.commit(x, stream);
    var result = try record.response(x.a);
    result.pending_job = id;
    return result;
}

fn existing(x: docs.Access, stream: docs.Stream, id: S, cancel: bool) !docs.Response {
    // A worker may commit a page between read and cancel. Retry only a
    // definite predicate conflict, under the original grant, deadline and
    // memory budget. A completed job wins and keeps its affected row count.
    for (0..4) |_| {
        var scratch = std.heap.ArenaAllocator.init(x.scratchAllocator());
        defer scratch.deinit();
        var page = x;
        if (cancel) page.a = scratch.allocator();
        const prior = (try docs.Stream.read(page, stream.name, id)) orelse return error.Forbidden;
        var tx = try docs.Control.init(page);
        try tx.observe(page.a, id, prior);
        var record = try record_reader.parseFromSliceLeaky(Record, page.a, prior.json, job_json);
        if (cancel and record.status == .pending) {
            record.status = .canceled;
            if (record.queued) tx.deletes = try clearMarker(page.a, id);
            try tx.put(page.a, id, record);
            if (!try tx.commitIfCurrent(page, stream)) continue;
        }
        var result = try record.response(x.a);
        if (record.status == .pending) result.pending_job = id;
        return result;
    }
    return error.VersionConflict;
}

pub fn schedule(x: docs.Access, id: S) !void {
    return dispatch(x.server, id, x.tenant);
}
fn dispatch(server: *Server, id: S, tenant_id: S) !void {
    if (server.cfg.backend_runtime == null or server.cfg.backend_runtime.?.threaded_jobs == null) {
        var work: Work = .{ .server = server, .id = id, .tenant = tenant_id, .slot = 0 };
        return Work.run(&work);
    }
    const runtime = server.cfg.backend_runtime.?;
    const lock = &server.agent_job_mutex;
    @import("antfly_platform").sync.lockYielding(lock);
    defer lock.unlock();
    const slot = try server.reserveBackgroundPass(runtime, id, tenant_id) orelse return;
    const a = server.alloc;
    const work = try a.create(Work);
    errdefer a.destroy(work);
    const job_id = try a.dupe(u8, id);
    errdefer a.free(job_id);
    const tenant = try a.dupe(u8, tenant_id);
    errdefer a.free(tenant);
    work.* = .{ .server = server, .slot = slot, .id = job_id, .tenant = tenant };
    server.scheduled_agent_jobs[slot] = .{ .job_id = job_id, .tenant = tenant };
    errdefer server.scheduled_agent_jobs[slot] = null;
    try runtime.durable_jobs.submit(.{ .owner_id = server.agent_job_owner_id.load(.acquire), .class = .maintenance, .ptr = work, .run = Work.run, .deinit = Work.deinit });
}

// Queue entries contain no SQL. They are written with pending jobs and
// removed by the same CAS as completion or cancellation. A bounded sweep
// resumes after its previous page, including when a credential is offline.
// Different ingresses can race, but at most one attempt can publish.
pub const Recovery = struct {
    governor: local.common_config.TenantProfile.placement_types.control.Governor = .{},
    running: std.atomic.Value(bool) = .init(false),
    next_ns: u64 = 0,
    sweep: usize = 0,
    cursor: [4096]u8 = undefined,
    len: usize = 0,
    pub fn step(self: *Recovery, server: *Server) !void {
        const profile = server.tenantProfile() orelse return;
        if (server.cfg.user_manager == null or server.agent_jobs_closing.load(.acquire)) return;
        const runtime = server.cfg.backend_runtime orelse return;
        if (runtime.threaded_jobs == null) return;
        if (self.running.swap(true, .acq_rel)) return;
        defer self.running.store(false, .release);
        const now = @import("antfly_platform").time.monotonicNs();
        if (now < self.next_ns) return;
        const interval: u64 = if (profile.placement.transfers) |b| if (b.target_page_ms != 0) std.math.clamp(b.target_page_ms, 100, 1000) else 1000 else 1000;
        self.next_ns = now +| interval * std.time.ns_per_ms;
        for (profile.tables) |entry| {
            if (entry.server_jobs or entry.online_rekey) break;
        } else return;
        var budget: local.sql_memory_budget = .{ .backing = std.heap.page_allocator, .limit = 4 << 20 };
        var region = std.heap.ArenaAllocator.init(budget.allocator());
        defer region.deinit();
        const a = region.allocator();
        const ctx: Context = .{ .deadline_ns = now +| 500 * std.time.ns_per_ms };
        const table = try grants.controlTable(a, server, ctx, profile.grants_table_id orelse return);
        const reads = server.table_reads orelse return;
        const page = (try reads.scan(a, table, if (self.len == 0) "jq/" else self.cursor[0..self.len], "jq0", .{
            .limit = 8,
            .include_documents = false,
            .inclusive_from = false,
            .exclusive_to = true,
            .execution_deadline_ns = ctx.deadline_ns,
        }, .read_index)) orelse return error.ReadUnavailable;
        var lines = std.mem.tokenizeScalar(u8, page.ndjson, '\n');
        var batch: [8]Marker = undefined;
        var count: usize = 0;
        while (lines.next()) |line| {
            const row = try record_reader.parseFromSliceLeaky(struct { _id: S }, a, line, .{ .ignore_unknown_fields = true });
            if (row._id.len > self.cursor.len or count >= batch.len or !std.mem.lessThan(u8, self.cursor[0..self.len], row._id)) return error.InvalidSqlBackendResponse;
            self.len = row._id.len;
            @memcpy(self.cursor[0..self.len], row._id);
            batch[count] = Marker.parse(a, row._id) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => continue,
            };
            count += 1;
        }
        if (page.ndjson.len == 0) {
            self.len = 0;
            self.sweep +%= 1;
            return;
        }
        // Rotate first choice so continuous jobs cannot monopolize the
        // per-tenant worker slots at the front of a stable page.
        // Give each tenant a first opportunity before filling spare
        // capacity with more work for the same tenant.
        var first: [8]S = undefined;
        var distinct: usize = 0;
        var repeats: [8]Marker = undefined;
        var deferred: usize = 0;
        for (0..count) |i| {
            const item = batch[(self.sweep % count + i) % count];
            for (first[0..distinct]) |tenant| {
                if (std.mem.eql(u8, tenant, item.tenant)) {
                    repeats[deferred] = item;
                    deferred += 1;
                    break;
                }
            } else {
                first[distinct] = item.tenant;
                distinct += 1;
                try dispatch(server, item.job_id, item.tenant);
            }
        }
        for (repeats[0..deferred]) |item| try dispatch(server, item.job_id, item.tenant);
    }
};

const Work = struct {
    server: *Server,
    slot: usize,
    id: S,
    tenant: S,

    fn deinit(ptr: *anyopaque) void {
        const self: *Work = @ptrCast(@alignCast(ptr));
        const server = self.server;
        @import("antfly_platform").sync.lockYielding(&server.agent_job_mutex);
        server.scheduled_agent_jobs[self.slot] = null;
        server.agent_job_mutex.unlock();
        server.alloc.free(self.tenant);
        server.alloc.free(self.id);
        server.alloc.destroy(self);
    }
    fn run(ptr: *anyopaque) anyerror!void {
        const self: *Work = @ptrCast(@alignCast(ptr));
        const profile = self.server.tenantProfile() orelse return;
        const limit = profile.placement.forTenant(self.tenant).limits.documentMemory();
        var budget: local.sql_memory_budget = .{ .backing = std.heap.page_allocator, .limit = limit };
        var arena = std.heap.ArenaAllocator.init(budget.allocator());
        defer arena.deinit();
        self.perform(arena.allocator(), &budget) catch |err| {
            std.log.warn("tenant job attempt deferred err={s}", .{@errorName(err)});
        };
    }
    fn perform(self: *Work, a: A, budget: *local.sql_memory_budget) !void {
        const server = self.server;
        const profile = server.tenantProfile() orelse return error.Forbidden;
        const manager = server.cfg.user_manager orelse return error.Forbidden;
        var ctx: Context = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s };
        const name = try grants.controlTable(a, server, ctx, profile.grants_table_id orelse return error.Forbidden);
        const row = (try (server.table_reads orelse return error.ReadUnavailable).lookup(a, name, self.id, .{ .include_primary_digest = true, .preserve_json_numbers = true, .retry_remote_read_index = true, .execution_deadline_ns = ctx.deadline_ns }, .read_index)) orelse return error.ReadUnavailable;
        if (managed.managed(self.id)) return managed.perform(a, server, ctx, name, self.id, self.tenant, row, budget);
        var record = try record_reader.parseFromSliceLeaky(Record, a, row.json, job_json);
        if (record.status != .pending) return;
        const revision = manager.authorization_revision.load(.acquire);
        var identity = try server.delegatedAgentIdentity(.{ .principal = record.principal, .username = record.username, .instance = record.instance });
        defer if (identity) |*user| user.deinit(server.alloc);
        const user = if (identity) |*who| who else return error.Forbidden;
        user.admitted_authorization_revision = revision;
        try user.bindTenantSession(server.alloc);
        ctx.row_policy_credential = &identity;
        ctx.principal = .{ .kind = .user, .subject = user.username };
        const attempt = Attempt{ .id = self.id, .row = row, .record = record };
        attempt.executePage(budget, server, &identity, ctx) catch |err| switch (err) {
            error.InvalidQueryRequest, error.InvalidSqlParameters, error.SqlTypeMismatch, error.UnsupportedSqlExecution, error.UnsupportedSqlShape, error.UndefinedColumn, error.SqlProgramLimitExceeded, error.Forbidden, error.RowPolicyDenied => {
                // Only transition the original pending record. A committed attempt
                // that lost its reply or a concurrent cancellation wins the CAS.
                record.status = .failed;
                const writer = server.table_writes orelse return error.ReadUnavailable;
                _ = try writer.commitTransactionWithCancellation(a, &.{.{
                    .source_producer = .ordinary,
                    .table_name = name,
                    .deletes = if (record.queued) try clearMarker(a, self.id) else &.{},
                    .writes = &.{.{ .key = self.id, .value = try std.json.Stringify.valueAlloc(a, record, .{}) }},
                    .predicates = &.{.{ .key = self.id, .expected_version = row.version, .expected_content_digest = row.expected_content_digest orelse return error.Forbidden }},
                }}, .write, ctx.cancellation);
                return;
            },
            else => return err,
        };
    }
};
