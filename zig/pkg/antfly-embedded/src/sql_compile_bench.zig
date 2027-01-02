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
const lexer = @import("sql_parser").lexer;

// Both parsers use the scratch lexer. Compare it separately against the
// previous arena-only call, including token lifetime and arena release.
const Lex = struct {
    sql: []const u8,

    pub fn run(self: Lex, alloc: std.mem.Allocator, comptime scratch: bool) !u64 {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var buf: [40]lexer.Token = undefined;
        const limit = (compiler.Limits{}).max_tokens;
        const tokens = if (scratch)
            (try lexer.tokenizeScratch(&arena, &buf, self.sql, limit, null)).tokens
        else
            (try lexer.tokenizeBoundedDiagnosticControlledAlloc(arena.allocator(), self.sql, limit, null)).tokens.items;
        var checksum: u64 = tokens.len;
        for (tokens) |token| {
            checksum = checksum *% 31 +% @backingInt(token.kind);
            checksum = checksum *% 31 +% token.source_start +% token.source_end;
            for (token.text) |byte| checksum = checksum *% 31 +% byte;
        }
        return checksum;
    }
};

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
    try pairs.measure("lex-point", 800, Lex{ .sql = "SELECT id FROM records WHERE id = $1" });
    try pairs.measure("lex-spill", 200, Lex{
        .sql = "SELECT 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,'a''b'",
    });
}
