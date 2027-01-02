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
const native = @import("sql/native_compile.zig");

const Parse = struct {
    sql: []const u8,
    scalar: bool = false,

    pub fn run(self: Parse, alloc: std.mem.Allocator, comptime linked: bool) !u64 {
        var diagnostic: compiler.Diagnostic = .{};
        if (self.scalar) {
            var result = if (linked)
                try native.invoke(compiler.CompiledScalar, alloc, self.sql, .{}, &diagnostic, null)
            else
                try compiler.compileScalar(alloc, self.sql, .{});
            defer result.deinit();
            std.mem.doNotOptimizeAway(&result);
            return @as(u64, result.parameter_count) << 32 | @backingInt(result.expression.*);
        }
        var result = if (linked)
            try native.invoke(compiler.Compiled, alloc, self.sql, .{}, &diagnostic, null)
        else
            try compiler.compileDiagnostic(alloc, self.sql, .{}, &diagnostic);
        defer result.deinit();
        std.mem.doNotOptimizeAway(&result);
        const select = result.statement.select;
        return std.hash.Wyhash.hash(result.parameter_count, select.table.?.table) +% select.columns.len;
    }
};

test "paired SQL frontend" {
    const pairs = @import("operation_pairs");
    try pairs.measure("scalar", 800, Parse{ .sql = "price * $1 + tax", .scalar = true });
    try pairs.measure("point", 600, Parse{ .sql = "SELECT id FROM records WHERE id = $1" });
    try pairs.measure("group", 200, Parse{
        .sql = "SELECT category, sum(amount) FROM invoices WHERE amount > $1 GROUP BY category ORDER BY category LIMIT 50",
    });
}
