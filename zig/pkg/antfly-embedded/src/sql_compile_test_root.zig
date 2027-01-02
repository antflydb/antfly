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
const compiler = @import("sql/compiler.zig");
comptime {
    if (!@import("sql/native_compile.zig").enabled) @compileError("native compiler client required");
}

test "native SQL client owns statements and scalars after source release" {
    const a = std.testing.allocator;
    var text = "SELECT id FROM records WHERE id = $1".*;
    var statement = try compiler.compile(a, &text, .{});
    defer statement.deinit();
    @memset(&text, 'x');
    try std.testing.expectEqual(1, statement.parameter_count);
    try std.testing.expect(statement.statement == .select);
    try std.testing.expectEqualStrings("records", statement.statement.select.table.?.table);
    try std.testing.expect(!statement.requiresWriteAdmission());
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const placement = (try compiler.tenantPlacement(arena.allocator(), "SHOW TENANT WRITER ON docs")).?;
    try std.testing.expect(placement.writer_check);
    var expression = try compiler.compileScalar(a, "a + $1", .{});
    defer expression.deinit();
    try std.testing.expect(expression.expression.* == .binary);
    try std.testing.expectEqual(1, expression.parameter_count);
}

test "native SQL client receives diagnostics, allocation failures and interruption" {
    const a = std.testing.allocator;
    var diagnostic: compiler.Diagnostic = .{};
    try std.testing.expectError(error.SqlLimitExceeded, compiler.compileDiagnostic(a, "SELECT 1", .{ .max_bytes = 1 }, &diagnostic));
    try std.testing.expectEqualStrings("SQL statement byte budget exceeded", diagnostic.message);
    try std.testing.expectError(error.OutOfMemory, compiler.compile(std.testing.failing_allocator, "SELECT 1", .{}));
    try std.testing.expectError(error.InvalidSqlSyntax, compiler.compileScalar(a, "a +", .{}));
    const Cancel = struct {
        fn stop(ptr: *anyopaque) @import("sql_parser").lexer.Interrupted!void {
            const query: *bool = @ptrCast(@alignCast(ptr));
            if (query.*) return error.QueryCanceled;
            return error.Canceled;
        }
    };
    var query = true;
    const control: compiler.WorkControl = .{ .ptr = &query, .checkpoint = Cancel.stop };
    try std.testing.expectError(error.QueryCanceled, compiler.compileDiagnosticControlled(a, "SELECT 1", .{}, &diagnostic, control));
    query = false;
    try std.testing.expectError(error.Canceled, compiler.compileScalarControlled(a, "a + 1", .{}, control));
}

test "native SQL client frees overflow and partial syntax on every allocation failure" {
    const Probe = struct {
        fn compileWide(a: std.mem.Allocator) !void {
            const expr = "amount * $1 + 2, ";
            const four = expr ++ expr ++ expr ++ expr;
            var text = ("SELECT " ++ four ++ four ++ four ++ four ++ "id FROM records WHERE status = 'open'").*;
            var wide = try compiler.compile(a, &text, .{});
            defer wide.deinit();
            @memset(&text, 'x');
            try std.testing.expectEqual(17, wide.statement.select.columns.len);
            try std.testing.expectEqualStrings("records", wide.statement.select.table.?.table);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Probe.compileWide, .{});
}
