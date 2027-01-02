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

const std = @import("std");
const probe = @import("antfly_sql_grammar");

pub const antfly_sources = @import("source_owner_control.zig");
pub const consumer_tests_only = true;
pub const linked_owner_fixture = @import("api/linked_owner_test_fixture.zig");
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");
pub const local_test_sources = @import("local_test_sources.zig");

const http = @import("api/http_server.zig");
const fixture = @import("api/sql/testing/owner_test_fixture.zig");
const mounted = @import("api/sql/testing/owner_test_client.zig");

fn expectOk(status: usize, body: []const u8) !void {
    if (status == 200 or status == 202) return;
    std.debug.print("SQL status {d} {s}\n", .{ status, body });
    return error.QueryFailed;
}

const Local = struct {
    counter: *probe.Counter,
    server: *http.ApiHttpServer,

    pub fn query(self: Local, statement: []const u8) !void {
        const a = self.counter.allocator();
        const body = try std.json.Stringify.valueAlloc(a, .{ .statement = statement }, .{});
        defer a.free(body);
        var reply = try http.RestoreWorkerTestDriver.request(self.server, .{ .method = .POST, .uri = "/sql", .content_type = "application/json", .body = body });
        defer reply.deinit(a);
        try expectOk(reply.status, reply.body);
        if (std.mem.startsWith(u8, statement, "SELECT")) try probe.check(a, reply.body);
    }
};

const Standalone = struct {
    counter: *probe.Counter,
    pub fn run(self: Standalone, server: *http.ApiHttpServer) !void {
        const client: Local = .{ .counter = self.counter, .server = server };
        try client.query(probe.create);
        try client.query(probe.insert);
        try probe.measure("standalone", probe.selected, self.counter, client);
    }
};

test "operation SQL request standalone" {
    var counter: probe.Counter = .{ .child = std.testing.allocator };
    try @import("standalone/runtime.zig").withOperationSql(counter.allocator(), Standalone{ .counter = &counter });
}

const Distributed = struct {
    ctx: *fixture.Context,

    pub fn query(self: Distributed, statement: []const u8) !void {
        const ctx = self.ctx;
        var response = try fixture.sql(ctx.alloc, ctx.transport, ctx.headers, ctx.base, statement);
        defer response.deinit(ctx.alloc);
        try expectOk(response.status, response.body);
        try probe.check(ctx.alloc, response.body);
    }
};

const Campaign = struct {
    counter: *probe.Counter,
    pub fn fixtureAllocator(self: Campaign) std.mem.Allocator {
        return self.counter.allocator();
    }
    pub fn whileMounted(self: *Campaign, ctx: *fixture.Context) !void {
        for ([_][]const u8{ probe.create, probe.insert }) |statement| {
            var reply = try mounted.execute(ctx, statement, .write_admission);
            defer reply.deinit(ctx.alloc);
            try expectOk(reply.status, reply.body);
        }
        try probe.measure("distributed", probe.selected, self.counter, Distributed{ .ctx = ctx });
    }
};

test "operation SQL request distributed" {
    var counter: probe.Counter = .{ .child = std.testing.allocator };
    try fixture.runWithState(Campaign, .{ .counter = &counter });
}
