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

//! Convenience methods that can be implemented solely in terms of the
//! application contract. Bind after routing so even a follower uses the
//! same signed RPC as an ordinary catalog operation.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const Lease = @import("table_manager.zig").ShuffleJoinLeaseRecord;

pub fn complete(comptime methods: anytype) @TypeOf(methods) {
    const catalog = methods.system_catalog orelse @compileError("catalog transport missing");
    const schema = methods.mutate_schema orelse @compileError("schema mutation missing");
    const Client = struct {
        fn lookup(ptr: *anyopaque, job: u64) !?Lease {
            const a = std.heap.page_allocator;
            const body = try catalog(ptr, a, .{}, .{ .shuffle_join_lease_read = job });
            defer a.free(body);
            var decoded = try record_reader.parseFromSlice(?Lease, a, body, .{});
            defer decoded.deinit();
            if (decoded.value) |record| if (record.job_id != job) return error.InvalidCatalogRecord;
            return decoded.value;
        }

        fn put(ptr: *anyopaque, lease: Lease) !void {
            const a = std.heap.page_allocator;
            a.free(try catalog(ptr, a, .{ .setting_admin = true }, .{ .shuffle_join_lease_upsert = lease }));
        }

        fn remove(ptr: *anyopaque, job: u64) !void {
            const a = std.heap.page_allocator;
            a.free(try catalog(ptr, a, .{ .setting_admin = true }, .{ .shuffle_join_lease_remove = job }));
        }

        fn replace(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8) !u32 {
            return compareAndReplace(ptr, a, table, body, null);
        }

        fn compareAndReplace(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8, expected: ?u32) !u32 {
            var committed = try schema(ptr, a, table, .replace, body, expected);
            defer committed.deinit(a);
            return committed.version;
        }
    };
    var result = methods;
    result.get_join_shuffle_lease = Client.lookup;
    result.upsert_join_shuffle_lease = Client.put;
    result.remove_join_shuffle_lease = Client.remove;
    result.update_schema_versioned = Client.replace;
    result.update_schema_versioned_expected = Client.compareAndReplace;
    return result;
}

test "catalog client binds schema and lease conveniences to the final transport" {
    const tables = @import("../api/tables.zig");
    const Surface = @import("../api/status_source.zig").StatusSource;
    const Fixture = struct {
        lease: ?Lease = null,
        writes: u8 = 0,

        fn status(_: *anyopaque) !@import("api.zig").MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn call(ptr: *anyopaque, a: std.mem.Allocator, request: @import("antfly_local_sources").api_operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(input.requiresAdministrativeGrant(), request.setting_admin);
            switch (input) {
                .shuffle_join_lease_read => return std.json.Stringify.valueAlloc(a, self.lease, .{}),
                .shuffle_join_lease_upsert => |record| self.lease = record,
                .shuffle_join_lease_remove => |job| {
                    try std.testing.expectEqual(self.lease.?.job_id, job);
                    self.lease = null;
                },
                else => return error.TestUnexpectedResult,
            }
            self.writes += 1;
            return a.dupe(u8, "{}");
        }

        fn schema(_: *anyopaque, a: std.mem.Allocator, name: []const u8, mode: tables.SchemaMutationMode, body: []const u8, expected: ?u32) !tables.SchemaMutationResult {
            try std.testing.expectEqualStrings("docs", name);
            try std.testing.expectEqual(.replace, mode);
            if (expected != null and expected != 8) return error.SchemaVersionConflict;
            return .{ .version = 9, .schema_json = try a.dupe(u8, body) };
        }
    };
    var fixture: Fixture = .{};
    const source: Surface = .{ .ptr = &fixture, .vtable = &comptime complete(Surface.VTable{
        .status = Fixture.status,
        .system_catalog = Fixture.call,
        .mutate_schema = Fixture.schema,
    }) };
    try std.testing.expectEqual(null, try source.getJoinShuffleLease(1));
    const record: Lease = .{ .job_id = 1, .owner_group_id = 3, .expires_at_ms = 7 };
    try std.testing.expect(try source.upsertJoinShuffleLease(record));
    try std.testing.expectEqualDeep(record, (try source.getJoinShuffleLease(1)).?);
    try std.testing.expectError(error.InvalidCatalogRecord, source.getJoinShuffleLease(2));
    try std.testing.expect(try source.removeJoinShuffleLease(1));
    try std.testing.expectEqual(null, try source.getJoinShuffleLease(1));
    try std.testing.expectEqual(@as(u8, 2), fixture.writes);
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u32, 9), try source.updateSchema(a, "docs", "{}"));
    try std.testing.expectEqual(@as(?u32, 9), try source.updateSchemaExpected(a, "docs", "{}", 8));
    try std.testing.expectError(error.SchemaVersionConflict, source.updateSchemaExpected(a, "docs", "{}", 7));
}
