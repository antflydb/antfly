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

//! Durable, single-statement tenant work. Submission and status can start
//! an attempt. Workers only retain private row keys and reload all authority.
const std = @import("std");
const local = @import("antfly_local_sources");
const http = @import("../../http_server.zig");
const docs = @import("tenant_documents.zig");
const grants = @import("tenant_grant.zig");
const dml = @import("tenant_dml.zig");
const A = std.mem.Allocator;
const S = []const u8;
const Server = http.ApiHttpServer;
const Context = local.api_operation.RequestContext;
const Row = local.api_table_read_source.LookupResponse;
const Input = struct { id: S, statement: S = "", parameters: []const std.json.Value = &.{} };
const Status = enum { pending, completed, canceled, failed };
const Record = struct {
    input: Input,
    table: S,
    username: S,
    principal: S,
    instance: S,
    status: Status,
    affected: usize = 0,

    fn plan(self: Record, program: *const local.sql_compiler.Compiled) !docs.Route {
        if (program.parameter_count != self.input.parameters.len) return error.InvalidSqlParameters;
        const parsed = try dml.general(program, self.input.parameters);
        if (!std.mem.eql(u8, parsed.route.table, self.table)) return error.Forbidden;
        return parsed.route;
    }
    fn response(self: Record, a: A) !docs.Response {
        return .{ .body = try std.json.Stringify.valueAlloc(a, .{ .id = self.input.id, .status = self.status, .rows_affected = self.affected }, .{}) };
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

    pub fn check(self: Attempt, x: docs.Access) !void {
        if (self.record.status != .pending or !std.mem.eql(u8, self.id, try key(x, self.record.input.id))) return error.Forbidden;
    }
    pub fn done(self: Attempt, x: docs.Access, tx: *docs.Control, n: usize) !void {
        try self.check(x);
        var record = self.record;
        record.status = .completed;
        record.affected = n;
        try tx.observe(x.a, self.id, self.row);
        try tx.put(x.a, self.id, record);
    }
};

pub fn command(x: docs.Access, req: docs.Route, body: S) !docs.Response {
    const input = std.json.parseFromSliceLeaky(Input, x.a, body, .{}) catch return error.InvalidQueryRequest;
    const id = try key(x, input.id);
    const stream = try docs.Stream.open(x);
    const prior = try docs.Stream.read(x, stream.name, id);
    var tx = try docs.Control.init(x);
    try tx.observe(x.a, id, prior);
    var record: Record = undefined;
    if (req.op == .submit_job) {
        if (prior != null) return error.VersionConflict;
        if (input.statement.len == 0 or input.statement.len > 32768) return error.InvalidQueryRequest;
        record = .{ .input = input, .table = req.table, .username = x.caller.username, .principal = x.caller.credential_principal, .instance = try std.fmt.allocPrint(x.a, "{x}", .{&x.caller.user_instance_id.?}), .status = .pending };
        var program = local.sql_compiler.compile(x.a, input.statement, .{}) catch return error.InvalidQueryRequest;
        defer program.deinit();
        _ = try record.plan(&program);
        try tx.put(x.a, id, record);
        try tx.commit(x, stream);
    } else {
        if (input.statement.len != 0 or input.parameters.len != 0) return error.InvalidQueryRequest;
        record = try std.json.parseFromSliceLeaky(Record, x.a, (prior orelse return error.Forbidden).json, .{});
        if (req.op == .cancel_job and record.status == .pending) {
            record.status = .canceled;
            try tx.put(x.a, id, record);
            try tx.commit(x, stream);
        }
    }
    var result = try record.response(x.a);
    if (record.status == .pending) result.pending_job = id;
    return result;
}

pub fn schedule(x: docs.Access, id: S) !void {
    const server = x.server;
    if (server.cfg.backend_runtime == null or server.cfg.backend_runtime.?.threaded_jobs == null) {
        var work: Work = .{ .server = server, .id = id, .tenant = x.tenant, .slot = 0 };
        return Work.run(&work);
    }
    const runtime = server.cfg.backend_runtime.?;
    const lock = &server.agent_job_mutex;
    @import("antfly_platform").sync.lockYielding(lock);
    defer lock.unlock();
    const slot = try server.reserveBackgroundPass(runtime, id, x.tenant) orelse return;
    const a = server.alloc;
    const work = try a.create(Work);
    errdefer a.destroy(work);
    const job_id = try a.dupe(u8, id);
    errdefer a.free(job_id);
    const tenant = try a.dupe(u8, x.tenant);
    errdefer a.free(tenant);
    work.* = .{ .server = server, .slot = slot, .id = job_id, .tenant = tenant };
    server.scheduled_agent_jobs[slot] = .{ .job_id = job_id, .tenant = tenant };
    errdefer server.scheduled_agent_jobs[slot] = null;
    try runtime.durable_jobs.submit(.{ .owner_id = server.agent_job_owner_id.load(.acquire), .class = .maintenance, .ptr = work, .run = Work.run, .deinit = Work.deinit });
}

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
        var budget: local.sql_memory_budget = .{ .backing = std.heap.page_allocator, .limit = 128 << 20 };
        var arena = std.heap.ArenaAllocator.init(budget.allocator());
        defer arena.deinit();
        self.perform(arena.allocator()) catch |err| {
            std.log.warn("tenant job attempt deferred err={s}", .{@errorName(err)});
        };
    }
    fn perform(self: *Work, a: A) !void {
        const server = self.server;
        const profile = server.tenantProfile() orelse return error.Forbidden;
        const manager = server.cfg.user_manager orelse return error.Forbidden;
        var ctx: Context = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s };
        const name = try grants.controlTable(a, server, ctx, profile.grants_table_id orelse return error.Forbidden);
        const row = (try (server.table_reads orelse return error.ReadUnavailable).lookup(a, name, self.id, .{ .include_primary_digest = true, .retry_remote_read_index = true, .execution_deadline_ns = ctx.deadline_ns }, .read_index)) orelse return error.ReadUnavailable;
        var record = try std.json.parseFromSliceLeaky(Record, a, row.json, .{});
        if (record.status != .pending) return;
        const revision = manager.authorization_revision.load(.acquire);
        var identity = try server.delegatedAgentIdentity(.{ .principal = record.principal, .username = record.username, .instance = record.instance });
        defer if (identity) |*user| user.deinit(server.alloc);
        const user = if (identity) |*who| who else return error.Forbidden;
        user.admitted_authorization_revision = revision;
        try user.bindTenantSession(server.alloc);
        ctx.row_policy_credential = &identity;
        ctx.principal = .{ .kind = .user, .subject = user.username };
        var program = try local.sql_compiler.compile(a, record.input.statement, .{});
        defer program.deinit();
        var route = try record.plan(&program);
        route.attempt = .{ .id = self.id, .row = row, .record = record };
        _ = docs.execute(a, server, &identity, ctx, route, "", "") catch |err| switch (err) {
            error.InvalidQueryRequest, error.InvalidSqlParameters, error.SqlTypeMismatch, error.UnsupportedSqlExecution, error.UnsupportedSqlShape, error.UndefinedColumn, error.SqlProgramLimitExceeded, error.Forbidden, error.RowPolicyDenied => {
                // Only transition the original pending record. A committed attempt
                // that lost its reply or a concurrent cancellation wins the CAS.
                record.status = .failed;
                const writer = server.table_writes orelse return error.ReadUnavailable;
                _ = try writer.commitTransactionWithCancellation(a, &.{.{
                    .table_name = name,
                    .writes = &.{.{ .key = self.id, .value = try std.json.Stringify.valueAlloc(a, record, .{}) }},
                    .predicates = &.{.{ .key = self.id, .expected_version = row.version, .expected_content_digest = row.expected_content_digest orelse return error.Forbidden }},
                }}, .write, ctx.cancellation);
                return;
            },
            else => return err,
        };
    }
};
