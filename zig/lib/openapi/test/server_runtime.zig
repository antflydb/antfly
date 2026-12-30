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
const server = @import("server");
const httpx = @import("httpx");

const Impl = struct {
    calls: usize = 0,

    pub fn same(self: *@This(), ctx: *httpx.Context) !httpx.Response {
        self.calls += 1;
        return httpx.Response.init(ctx.allocator, 202);
    }

    pub const single = same;
    pub const wildcard = same;
    pub const patchSchema = same;

    pub fn readItem(self: *@This(), ctx: *httpx.Context, id: []const u8, params: anytype) !httpx.Response {
        try std.testing.expectEqualStrings("a", id);
        try std.testing.expectEqualStrings("x+y", params.q);
        try std.testing.expectEqual(null, params.after);
        return self.same(ctx);
    }
};

const Routes = struct {
    plain: ?httpx.Handler = null,
    item: ?httpx.Handler = null,

    pub fn get(self: *@This(), path: []const u8, handler: httpx.Handler) !void {
        if (std.mem.eql(u8, path, "/same")) self.plain = handler;
        if (std.mem.startsWith(u8, path, "/items/")) self.item = handler;
    }

    pub const patch = get;
};

test "router binds plain methods and validates path and query before calling the implementation" {
    var impl = Impl{};
    var routes = Routes{};
    const router = server.ServerRouter(Impl).init(&impl);
    try router.register(&routes);
    const a = std.testing.allocator;
    var request = try httpx.Request.init(a, .GET, "/same");
    defer request.deinit();
    var context = httpx.Context.init(a, std.testing.io, &request);
    defer context.deinit();
    var response = try routes.plain.?.invoke(&context);
    defer response.deinit();
    try std.testing.expectEqual(202, response.status.code);
    for ([_][]const u8{ "/items/", "/items/a", "/items/a?q=x%2By" }, 0..) |path, i| {
        var req = try httpx.Request.init(a, .GET, path);
        defer req.deinit();
        var ctx = httpx.Context.init(a, std.testing.io, &req);
        defer ctx.deinit();
        if (i != 0) ctx.params = &.{.{ .name = "itemId", .value = "a" }};
        var result = try routes.item.?.invoke(&ctx);
        defer result.deinit();
        if (i == 2) {
            try std.testing.expectEqual(202, result.status.code);
        } else {
            try std.testing.expectEqual(400, result.status.code);
            try std.testing.expect(std.mem.indexOf(u8, result.body.?, if (i == 0) "missing_path_param" else "missing_query_param") != null);
        }
    }
    try std.testing.expectEqual(2, impl.calls);
}
