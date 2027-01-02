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

pub const antfly_sources = @import("source_owner_storage.zig");
pub const local_test_sources = @import("local_test_sources.zig");
pub const runtime_impl = @import("antfly_local_sources").capi_embedded_root;
pub const capi = @import("antfly_local_sources").capi_db;

const Client = struct {
    id: *anyopaque,

    pub fn query(self: Client, statement: []const u8) !void {
        const a = std.testing.allocator;
        const body = try std.json.Stringify.valueAlloc(a, .{ .statement = statement }, .{});
        defer a.free(body);
        var output: capi.capi.Buffer = .{};
        defer capi.antfly_buffer_free(&output);
        const code = capi.antfly_db_sql_json(self.id, .fromSlice(body), &output);
        if (code != .ok) {
            std.debug.print("Lite SQL {s} {s} {s}\n", .{ statement, @tagName(code), std.mem.span(capi.capi.lastErrorDetail()) });
            return error.LiteSqlFailed;
        }
        if (std.mem.startsWith(u8, statement, "SELECT")) try probe.check(a, statement, output.ptr.?[0..output.len]);
    }
};

test "operation SQL request Lite" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/db.aflite", .{tmp.sub_path}, 0);
    defer a.free(path);
    var counters: probe.Counters = undefined;
    const handle = try capi.openLiteHandleAlloc(path, .{ .no_sync = true, .profile = .hosted, .busy_timeout_ms = 5000 }, true);
    const client: Client = .{ .id = try capi.publishHandle(handle) };
    defer capi.antfly_db_close(client.id);
    try client.query(probe.create);
    try client.query(probe.insert);
    try probe.measure("lite", .scratch, &counters, client);
}
