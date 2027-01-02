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

//! Schema-independent statement grammar. The owner supplies its AST and
//! lowering modules once per target. Native clients import only the result types.
pub const linked = false;
const std = @import("std");

/// The lexer validates separators. Skip the one allowed after a radix prefix
/// without copying the token.
fn parseIntegerToken(comptime T: type, text: []const u8) std.fmt.ParseIntError!T {
    const radix: u8 = if (text.len > 2 and text[0] == '0') switch (text[1]) {
        'x', 'X' => 16,
        'o', 'O' => 8,
        'b', 'B' => 2,
        else => 0,
    } else 0;
    if (radix == 0) return std.fmt.parseInt(T, text, 10);
    const start: usize = if (text[2] == '_') 3 else 2;
    return std.fmt.parseInt(T, text[start..], radix);
}

pub fn StatementParser(comptime Dialect: type) type {
    const lexer = Dialect.tokens.lexer;
    const token = Dialect.tokens.token;
    const ast = Dialect.types.ast;
    const WorkControl = Dialect.types.WorkControl;
    const Limits = Dialect.types.Limits;
    const Diagnostic = Dialect.types.Diagnostic;
    const Error = Dialect.types.Error;
    const PostgresInputProcedure = Dialect.types.PostgresInputProcedure;
    const PostgresCatalogRelation = Dialect.types.PostgresCatalogRelation;
    return struct {
        const Parser = @This();
        control: ?WorkControl = null,
        alloc: std.mem.Allocator,
        tokens: []const token.Token,
        source: []const u8,
        limits: Limits,
        diagnostic: *Diagnostic,
        pos: usize = 0,
        node_count: usize = 0,
        parameter_count: u32 = 0,
        uses_current_setting: bool = false,
        uses_sequences: bool = false,
        uses_advisory: bool = false,
        uses_row_locks: bool = false,
        uses_current_schemas: bool = false,
        uses_pg_column_info: bool = false,
        uses_namespace_usage: bool = false,
        uses_snapshot_lsn: bool = false,
        uses_transaction_xid: bool = false,
        relation_depth: usize = 0,
        into_target: ?*?ast.RelationPopulation = null,

        pub fn fail(self: *Parser, err: Error, message: []const u8) Error {
            const current = if (self.pos < self.tokens.len) self.tokens[self.pos] else null;
            self.diagnostic.* = .{
                .start = if (current) |t| t.source_start else self.source.len,
                .end = if (current) |t| t.source_end else self.source.len,
                .message = message,
            };
            return err;
        }

        /// Inspect the whole unsupported ALTER before returning a feature error.
        /// An earlier supported action cannot hide invalid later grammar or execute
        /// a prefix. Keywords are lexer tokens: quoted identifiers/text do not match.
        pub fn validateUnsupportedDdlGrammar(self: *Parser) Error!void {
            if (self.tokens.len < 3 or !self.tokens[0].isKeyword(.alter) or !self.tokens[1].isKeyword(.table)) return;
            var depth: usize = 0;
            for (self.tokens, 0..) |current, index| {
                if (current.kind == .lparen) depth += 1;
                if (current.kind == .rparen) depth -|= 1;
                if (depth == 0 and index + 2 < self.tokens.len and current.isKeyword(.add) and
                    self.tokens[index + 1].isKeyword(.period) and self.tokens[index + 2].isKeyword(.@"for"))
                {
                    self.pos = index + 1;
                    return self.fail(error.InvalidSqlSyntax, "PostgreSQL does not accept ADD PERIOD FOR; use a range column");
                }
            }
        }

        pub fn validateReservedNamedArguments(self: *Parser) Error!void {
            for (self.tokens, 0..) |current, i| {
                if (current.owned or current.keyword == null or token.keywordClass(current.keyword.?) != .reserved or i + 2 >= self.tokens.len) continue;
                if (self.tokens[i + 1].kind == .eq and self.tokens[i + 2].kind == .gt) {
                    self.pos = i;
                    return self.fail(error.InvalidSqlSyntax, "reserved named arguments must be quoted");
                }
            }
        }

        fn node(self: *Parser) Error!void {
            if (self.node_count >= self.limits.max_nodes) return self.fail(error.SqlLimitExceeded, "SQL AST node budget exceeded");
            self.node_count += 1;
            if (self.node_count % 128 == 0) if (self.control) |c| try c.checkpoint(c.ptr);
        }

        pub fn peek(self: *Parser, kind: token.TokenKind) bool {
            return self.pos < self.tokens.len and self.tokens[self.pos].kind == kind;
        }

        pub fn take(self: *Parser, kind: token.TokenKind) bool {
            if (!self.peek(kind)) return false;
            self.pos += 1;
            return true;
        }

        pub fn keyword(self: *Parser, word: token.TokenKeyword) bool {
            if (self.pos >= self.tokens.len or !self.tokens[self.pos].isKeyword(word)) return false;
            self.pos += 1;
            return true;
        }

        pub fn expect(self: *Parser, kind: token.TokenKind) Error!void {
            if (!self.take(kind)) return self.fail(error.InvalidSqlSyntax, "expected SQL punctuation");
        }

        fn expectKeyword(self: *Parser, word: token.TokenKeyword) Error!void {
            if (!self.keyword(word)) return self.fail(error.InvalidSqlSyntax, "expected SQL keyword");
        }

        pub fn identifier(self: *Parser) Error![]const u8 {
            if (!self.peek(.identifier)) return self.fail(error.InvalidSqlSyntax, "expected SQL identifier");
            const t = self.tokens[self.pos];
            if (std.mem.indexOfScalar(u8, t.text, 0) != null) return self.fail(error.InvalidSqlSyntax, "SQL identifiers cannot contain NUL bytes");
            if (t.keyword) |word| {
                if (token.keywordClass(word) == .reserved) return self.fail(error.InvalidSqlSyntax, "reserved keyword must be quoted when used as an identifier");
            }
            self.pos += 1;
            // Quoted identifiers preserve case; ordinary identifiers follow SQL's
            // ASCII folding rule. The lexer owns already-unescaped quoted strings.
            if (t.owned) return try self.alloc.dupe(u8, t.text);
            const folded = try self.alloc.dupe(u8, t.text);
            _ = std.ascii.lowerString(folded, folded);
            return folded;
        }

        pub fn name(self: *Parser) Error!ast.Name {
            const first = try self.identifier();
            if (!self.take(.dot)) return .{ .table = first };
            const second = try self.identifier();
            if (!self.take(.dot)) return .{ .namespace = first, .table = second };
            return .{ .database = first, .namespace = second, .table = try self.identifier() };
        }

        fn tableReferenceName(self: *Parser) Error!ast.Name {
            // Inheritance is not a catalog capability: every table reference is
            // already limited to its exact table. Accept ONLY at that boundary,
            // not in generic object names such as a new table declaration.
            _ = self.keyword(.only);
            return self.name();
        }

        fn field(self: *Parser) Error![]const u8 {
            var result = try self.identifier();
            // Internal separator preserves the distinction between t.column and
            // the single quoted identifier "t.column" without reparsing names.
            var parts: usize = 1;
            while (self.take(.dot)) {
                if (parts == 4) return self.fail(error.InvalidSqlSyntax, "column references have at most four identifiers");
                result = try std.fmt.allocPrint(self.alloc, "{s}\x00{s}", .{ result, try self.identifier() });
                parts += 1;
            }
            return result;
        }

        /// Assignment indirection is a column root plus field selectors, not a
        /// relation-qualified read reference. Retain every selector for typed
        /// binding; concatenate once and charge each selector to the parser budget.
        fn assignmentField(self: *Parser) Error![]const u8 {
            const first = try self.identifier();
            if (!self.peek(.dot)) return first;
            var bytes: std.ArrayList(u8) = .empty;
            try bytes.appendSlice(self.alloc, first);
            var depth: usize = 1;
            while (self.take(.dot)) {
                try self.node();
                if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "assignment field nesting exceeds configured bound");
                try bytes.append(self.alloc, 0);
                try bytes.appendSlice(self.alloc, try self.identifier());
                depth += 1;
            }
            return bytes.toOwnedSlice(self.alloc);
        }

        pub fn value(self: *Parser) Error!ast.Value {
            try self.node();
            if (self.keyword(.null)) return .null;
            if (self.keyword(.true)) return .{ .boolean = true };
            if (self.keyword(.false)) return .{ .boolean = false };
            if (self.peek(.placeholder)) {
                const t = self.tokens[self.pos];
                self.pos += 1;
                const index = std.fmt.parseInt(u32, t.text[1..], 10) catch return self.fail(error.InvalidSqlParameter, "invalid positional parameter");
                if (index == 0 or index > self.limits.max_parameters) return self.fail(error.InvalidSqlParameter, "parameter index exceeds configured bound");
                self.parameter_count = @max(self.parameter_count, index);
                return .{ .parameter = index };
            }
            if (self.peek(.string)) {
                const t = self.tokens[self.pos];
                self.pos += 1;
                return .{ .string = try self.alloc.dupe(u8, t.text) };
            }
            const negative = self.take(.minus);
            if (!negative) _ = self.take(.plus);
            if (!self.peek(.number)) return self.fail(if (self.pos == self.tokens.len or self.peek(.semicolon) or self.peek(.rparen)) error.InvalidSqlSyntax else error.UnsupportedSqlShape, "expected a literal or positional parameter; expression is not supported");
            const t = self.tokens[self.pos];
            self.pos += 1;
            const radix = t.text.len > 2 and t.text[0] == '0' and std.mem.indexOfScalar(u8, "xXoObB", t.text[1]) != null;
            if (!radix and std.mem.indexOfAny(u8, t.text, ".eE") != null) return self.numericLiteral(t.text, negative);
            const magnitude = parseIntegerToken(u64, t.text) catch return self.numericLiteral(t.text, negative);
            if (negative) {
                if (magnitude > @as(u64, std.math.maxInt(i64)) + 1) return self.numericLiteral(t.text, negative);
                if (magnitude == @as(u64, std.math.maxInt(i64)) + 1) return .{ .integer = std.math.minInt(i64) };
                return .{ .integer = -@as(i64, @intCast(magnitude)) };
            }
            if (magnitude > std.math.maxInt(i64)) return self.numericLiteral(t.text, negative);
            return .{ .integer = @intCast(magnitude) };
        }

        fn numericLiteral(self: *Parser, text: []const u8, negative: bool) Error!ast.Value {
            return .{ .numeric = if (negative) try std.fmt.allocPrint(self.alloc, "-{s}", .{text}) else try self.alloc.dupe(u8, text) };
        }

        fn scalarNode(self: *Parser, expression: ast.Scalar) Error!*const ast.Scalar {
            try self.node();
            const node_value = try self.alloc.create(ast.Scalar);
            node_value.* = expression;
            return node_value;
        }

        fn singleColumnSubquery(self: *Parser, query: ast.Select) Error!void {
            // Explicit projection arity is known before catalog binding. Reject
            // invalid scalar/IN/quantified subqueries even inside mutations, whose
            // source relation must not be opened just to discover this error.
            // SELECT * remains a binder check because its width is schema-bound.
            if (query.set_operation) |set| {
                try self.singleColumnSubquery(set.left.*);
                try self.singleColumnSubquery(set.right.*);
                return;
            }
            if (query.columns.len > 1) return self.fail(error.InvalidSqlSyntax, "subquery must return one column in this expression");
        }

        fn rowSubqueryWidth(self: *Parser, query: ast.Select, width: usize) Error!void {
            if (query.set_operation) |set| {
                try self.rowSubqueryWidth(set.left.*, width);
                try self.rowSubqueryWidth(set.right.*, width);
                return;
            }
            // Wildcards have a schema-bound width. Preserve an exact output
            // contract for the binder instead of guessing from AST item count.
            if (!query.count_all) {
                if (query.columns.len == 0) return;
                for (query.columns) |projection| if (projection.wildcard) return;
            }
            if ((if (query.count_all) @as(usize, 1) else query.columns.len) != width)
                return self.fail(error.InvalidSqlSyntax, "row subquery column count differs from assignment targets");
        }

        fn rowSubqueryAssignments(self: *Parser, targets: []const []const u8, assignments: *std.ArrayList(ast.Assignment)) Error!void {
            self.relation_depth += 1;
            defer self.relation_depth -= 1;
            if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
            const nested = try self.statement();
            if (nested != .select) return self.fail(error.InvalidSqlSyntax, "row assignment requires SELECT");
            try self.expect(.rparen);
            const query = try self.alloc.create(ast.Select);
            query.* = nested.select;
            try self.rowSubqueryWidth(query.*, targets.len);
            query.required_output_columns = targets.len;
            // Every member points at one producer identity. Lowering attaches that
            // producer once in the target's lexical frame, preserving correlation
            // and positional typing without inventing an independent CTE scope.
            for (targets, 0..) |target, index| {
                const slot = try self.scalarNode(.{ .literal = .{ .integer = @intCast(index) } });
                const expression = try self.scalarNode(.{ .call = .{ .name = "$row_scalar", .args = try self.alloc.dupe(*const ast.Scalar, &.{slot}), .subquery = query } });
                try assignments.append(self.alloc, .{ .field = target, .expression = expression });
            }
        }

        fn qualifiedCatalogFunction(self: *const Parser) bool {
            if (self.pos + 3 >= self.tokens.len) return false;
            const schema = self.tokens[self.pos];
            const function = self.tokens[self.pos + 2];
            if (schema.kind != .identifier or self.tokens[self.pos + 1].kind != .dot or
                function.kind != .identifier or self.tokens[self.pos + 3].kind != .lparen) return false;
            const matches = struct {
                fn name(t: token.Token, expected: []const u8) bool {
                    return if (t.owned) std.mem.eql(u8, t.text, expected) else std.ascii.eqlIgnoreCase(t.text, expected);
                }
            }.name;
            if (matches(schema, "information_schema")) return matches(function, "_pg_expandarray");
            return matches(schema, "pg_catalog") and (matches(function, "current_schemas") or matches(function, "pg_is_in_recovery") or matches(function, "pg_current_wal_lsn") or matches(function, "pg_last_wal_receive_lsn") or matches(function, "pg_current_xact_id") or matches(function, "quote_ident") or matches(function, "col_description") or matches(function, "pg_get_serial_sequence") or matches(function, "has_schema_privilege") or matches(function, "pg_get_expr"));
        }

        pub fn scalar(self: *Parser, depth: usize, minimum: u8) Error!*const ast.Scalar {
            if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL scalar nesting budget exceeded");
            if (self.peek(.lbracket)) return self.fail(error.InvalidSqlSyntax, "bare array brackets require ARRAY constructor context");
            const parenthesized_base = self.peek(.lparen);
            var left: *const ast.Scalar = undefined;
            if (self.keyword(.not)) {
                left = try self.scalarNode(.{ .unary = .{ .op = .not, .operand = try self.scalar(depth + 1, 3) } });
            } else if (self.keyword(.exists)) {
                self.relation_depth += 1;
                defer self.relation_depth -= 1;
                if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
                try self.expect(.lparen);
                const query = try self.alloc.create(ast.Select);
                const nested = try self.statement();
                if (nested != .select) return self.fail(error.InvalidSqlSyntax, "subquery requires SELECT");
                query.* = nested.select;
                try self.expect(.rparen);
                left = try self.scalarNode(.{ .call = .{ .name = "$exists", .args = &.{}, .subquery = query } });
            } else if (self.take(.lparen)) {
                if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.select) or self.tokens[self.pos].isKeyword(.with))) {
                    self.relation_depth += 1;
                    defer self.relation_depth -= 1;
                    if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
                    const query = try self.alloc.create(ast.Select);
                    const nested = try self.statement();
                    if (nested != .select) return self.fail(error.InvalidSqlSyntax, "subquery requires SELECT");
                    query.* = nested.select;
                    try self.singleColumnSubquery(query.*);
                    left = try self.scalarNode(.{ .call = .{ .name = "$scalar", .args = &.{}, .subquery = query } });
                } else {
                    left = try self.scalar(depth + 1, 0);
                    if (self.take(.comma)) {
                        var fields: std.ArrayList(*const ast.Scalar) = .empty;
                        try fields.append(self.alloc, left);
                        while (true) {
                            if (fields.items.len == 256) return self.fail(error.SqlLimitExceeded, "row expression exceeds column limit");
                            try fields.append(self.alloc, try self.scalar(depth + 1, 0));
                            if (!self.take(.comma)) break;
                        }
                        left = try self.scalarNode(.{ .call = .{ .name = "$row", .args = try fields.toOwnedSlice(self.alloc) } });
                    }
                }
                try self.expect(.rparen);
            } else if (self.keyword(.cast)) {
                try self.expect(.lparen);
                const operand = try self.scalar(depth + 1, 0);
                try self.expectKeyword(.as);
                left = try self.explicitCast(operand);
                try self.expect(.rparen);
            } else if (self.peek(.identifier) and !self.tokens[self.pos].owned and std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "array") and self.pos + 2 < self.tokens.len and self.tokens[self.pos + 1].kind == .lparen and (self.tokens[self.pos + 2].isKeyword(.select) or self.tokens[self.pos + 2].isKeyword(.with))) {
                self.pos += 2;
                self.relation_depth += 1;
                defer self.relation_depth -= 1;
                if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
                const nested = try self.statement();
                if (nested != .select) return self.fail(error.InvalidSqlSyntax, "ARRAY subquery requires SELECT");
                const query = try self.alloc.create(ast.Select);
                query.* = nested.select;
                try self.singleColumnSubquery(query.*);
                query.required_output_columns = 1;
                try self.expect(.rparen);
                left = try self.scalarNode(.{ .call = .{ .name = "$array_subquery", .args = &.{}, .subquery = query } });
            } else if (self.peek(.identifier) and !self.tokens[self.pos].owned and std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "array") and self.pos + 1 < self.tokens.len and self.tokens[self.pos + 1].kind == .lbracket) {
                self.pos += 1;
                left = try self.arrayConstructor(depth + 1);
            } else if (self.peek(.identifier) and !self.tokens[self.pos].owned and (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "timestamptz") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "interval") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "date") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "timestamp") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "time") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "timetz")) and self.pos + 1 < self.tokens.len and self.tokens[self.pos + 1].kind == .string) {
                // Typed literals use the same validating/canonicalizing cast as
                // CAST(text AS timestamptz), including offset normalization.
                const temporal_kind: ?Dialect.temporal.Kind = if (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "interval")) .interval else if (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "date")) .date else if (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "timestamp")) .timestamp else if (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "time")) .time else if (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "timetz")) .time_tz else null;
                self.pos += 1;
                const literal = try self.scalarNode(.{ .literal = try self.value() });
                left = try self.scalarNode(.{ .cast = .{ .operand = literal, .type = .datetime, .temporal_kind = temporal_kind } });
            } else if (self.peek(.identifier) and !self.tokens[self.pos].owned and std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "current_user")) {
                self.pos += 1;
                if (self.peek(.lparen)) return self.fail(error.InvalidSqlSyntax, "CURRENT_USER does not take parentheses");
                self.uses_current_setting = true;
                left = try self.scalarNode(.{ .call = .{ .name = "$current_user", .args = &.{} } });
            } else if (self.keyword(.current_date)) {
                if (self.peek(.lparen)) return self.fail(error.InvalidSqlSyntax, "CURRENT_DATE does not take parentheses");
                left = try self.scalarNode(.{ .call = .{ .name = "$current_date", .args = &.{} } });
            } else if (self.keyword(.current_timestamp)) {
                var precision: i64 = 6;
                if (self.take(.lparen)) {
                    if (!self.peek(.number)) return self.fail(error.InvalidSqlSyntax, "CURRENT_TIMESTAMP precision requires an integer literal");
                    const text = self.tokens[self.pos].text;
                    const radix = text.len > 2 and text[0] == '0' and std.mem.indexOfScalar(u8, "xXoObB", text[1]) != null;
                    if (!radix and std.mem.indexOfAny(u8, text, ".eE") != null) return self.fail(error.InvalidSqlSyntax, "CURRENT_TIMESTAMP precision requires an integer literal");
                    precision = parseIntegerToken(i64, text) catch return self.fail(error.UnsupportedSqlShape, "CURRENT_TIMESTAMP precision is outside the supported domain");
                    self.pos += 1;
                    try self.expect(.rparen);
                    // PostgreSQL clamps >6 with a WARNING. Do not silently omit
                    // that observable contract until notice delivery is wired.
                    if (precision > 6) return self.fail(error.UnsupportedSqlShape, "CURRENT_TIMESTAMP precision warnings are not yet supported");
                }
                const arg = try self.scalarNode(.{ .literal = .{ .integer = precision } });
                left = try self.scalarNode(.{ .call = .{ .name = "$current_timestamp", .args = try self.alloc.dupe(*const ast.Scalar, &.{arg}) } });
            } else if (self.keyword(.case)) {
                const base = if (self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.when)) null else try self.scalar(depth + 1, 0);
                var branches: std.ArrayList(ast.Scalar.Branch) = .empty;
                while (self.keyword(.when)) {
                    var condition = try self.scalar(depth + 1, 0);
                    if (base) |base_expression| condition = try self.scalarNode(.{ .binary = .{ .op = .eq, .left = base_expression, .right = condition } });
                    try self.expectKeyword(.then);
                    try branches.append(self.alloc, .{ .condition = condition, .value = try self.scalar(depth + 1, 0) });
                }
                if (branches.items.len == 0) return self.fail(error.InvalidSqlSyntax, "CASE requires WHEN");
                const otherwise = if (self.keyword(.@"else")) try self.scalar(depth + 1, 0) else null;
                try self.expectKeyword(.end);
                left = try self.scalarNode(.{ .case_when = .{ .branches = try branches.toOwnedSlice(self.alloc), .otherwise = otherwise } });
            } else if ((self.peek(.minus) or self.peek(.plus)) and !(self.pos + 1 < self.tokens.len and self.tokens[self.pos + 1].kind == .number and
                (self.pos + 2 >= self.tokens.len or self.tokens[self.pos + 2].kind != .colon_colon)))
            {
                // A postfix cast binds before unary sign. Folding a signed token
                // first would admit overflowing positive casts and erase -0.0.
                // Plain signed literals still use value() for exact int64 minima.
                const negative = self.take(.minus);
                if (!negative) try self.expect(.plus);
                left = try self.scalarNode(.{ .unary = .{ .op = if (negative) .negative else .positive, .operand = try self.scalar(depth + 1, 7) } });
            } else if (self.peek(.identifier) and self.pos + 1 < self.tokens.len and (self.tokens[self.pos + 1].kind == .lparen or
                (self.pos + 3 < self.tokens.len and self.tokens[self.pos + 1].kind == .dot and self.tokens[self.pos + 2].kind == .identifier and self.tokens[self.pos + 3].kind == .lparen)))
            {
                const compatibility_catalog_function = self.qualifiedCatalogFunction();
                const namespace = if (self.tokens[self.pos + 1].kind == .dot) blk: {
                    const scope_name = try self.identifier();
                    try self.expect(.dot);
                    break :blk scope_name;
                } else null;
                const function = self.tokens[self.pos];
                self.pos += 2;
                const function_name = try self.alloc.dupe(u8, function.text);
                if (!function.owned) _ = std.ascii.lowerString(function_name, function_name);
                if (std.mem.startsWith(u8, function_name, "$")) return self.fail(error.UnsupportedSqlShape, "compiler-owned helper functions cannot be called from SQL");
                // Preserve namespace identity: a quoted single identifier containing
                // a dot must never impersonate a schema-qualified builtin.
                const name_value = if (namespace != null and !compatibility_catalog_function)
                    try std.fmt.allocPrint(self.alloc, "{s}\x00{s}", .{ namespace.?, function_name })
                else
                    function_name;
                if ((namespace == null or std.mem.eql(u8, namespace.?, "pg_catalog")) and std.mem.eql(u8, function_name, "current_setting")) self.uses_current_setting = true;
                if (namespace == null or std.mem.eql(u8, namespace.?, "pg_catalog")) {
                    if (Dialect.advisory_effects.function(function_name) != null) self.uses_advisory = true;
                    inline for (.{ "nextval", "currval", "lastval", "setval" }) |sequence_function| {
                        if (std.mem.eql(u8, function_name, sequence_function)) self.uses_sequences = true;
                    }
                    if (std.mem.eql(u8, function_name, "current_database") or std.mem.eql(u8, function_name, "pg_has_role")) self.uses_current_setting = true;
                    if (std.mem.eql(u8, function_name, "has_schema_privilege")) {
                        self.uses_current_setting = true;
                        self.uses_namespace_usage = true;
                    }
                    if (std.mem.eql(u8, function_name, "col_description") or std.mem.eql(u8, function_name, "pg_get_serial_sequence")) {
                        self.uses_current_setting = true;
                        self.uses_pg_column_info = true;
                    }
                    if (std.mem.eql(u8, function_name, "current_schemas") or std.mem.eql(u8, function_name, "pg_get_serial_sequence")) {
                        self.uses_current_setting = true;
                        self.uses_current_schemas = true;
                    }
                    if (std.mem.eql(u8, function_name, "pg_current_wal_lsn")) {
                        self.uses_current_setting = true;
                        self.uses_snapshot_lsn = true;
                    }
                    if (std.mem.eql(u8, function_name, "pg_current_xact_id")) {
                        self.uses_current_setting = true;
                        self.uses_transaction_xid = true;
                    }
                }
                var args: std.ArrayList(*const ast.Scalar) = .empty;
                var within_group: ?*const ast.Scalar.WithinGroup = null;
                const distinct = self.keyword(.distinct);
                const explicit_all = !distinct and self.keyword(.all);
                if (explicit_all and !function.owned and namespace == null) inline for (.{ "coalesce", "greatest", "least", "nullif", "row" }) |special| {
                    if (std.mem.eql(u8, name_value, special)) return self.fail(error.InvalidSqlSyntax, "ALL is not valid in this SQL construct");
                };
                const star = self.take(.star);
                if (star) {
                    if (!std.mem.eql(u8, name_value, "count")) return self.fail(error.InvalidSqlSyntax, "only COUNT accepts a star argument");
                    try self.expect(.rparen);
                } else if (!function.owned and std.mem.eql(u8, name_value, "extract")) {
                    const unit = if (self.peek(.string)) try self.value() else blk: {
                        if (!self.peek(.identifier)) return self.fail(error.InvalidSqlSyntax, "EXTRACT requires a field name");
                        const unit_text = self.tokens[self.pos].text;
                        self.pos += 1;
                        break :blk ast.Value{ .string = unit_text };
                    };
                    try self.expectKeyword(.from);
                    try args.append(self.alloc, try self.scalarNode(.{ .literal = unit }));
                    try args.append(self.alloc, try self.scalar(depth + 1, 0));
                    try self.expect(.rparen);
                } else if (!function.owned and std.mem.eql(u8, name_value, "position")) {
                    // IN is otherwise a comparison operator. Parse its first
                    // operand above comparison precedence, then swap SQL's order
                    // into the shared strpos(text, needle) bound instruction.
                    const needle = try self.scalar(depth + 1, 4);
                    try self.expectKeyword(.in);
                    const haystack = try self.scalar(depth + 1, 0);
                    try args.appendSlice(self.alloc, &.{ haystack, needle });
                    try self.expect(.rparen);
                } else if (!self.take(.rparen)) {
                    const first = try self.scalar(depth + 1, 0);
                    try args.append(self.alloc, first);
                    if (!function.owned and std.mem.eql(u8, name_value, "substring") and (self.keyword(.from) or (self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.@"for")))) {
                        if (self.keyword(.@"for")) {
                            try args.append(self.alloc, try self.scalarNode(.{ .literal = .{ .integer = 1 } }));
                            try args.append(self.alloc, try self.scalar(depth + 1, 0));
                        } else {
                            try args.append(self.alloc, try self.scalar(depth + 1, 0));
                            if (self.keyword(.@"for")) try args.append(self.alloc, try self.scalar(depth + 1, 0));
                        }
                    } else if (!function.owned and std.mem.eql(u8, name_value, "overlay") and self.ddlWord("placing")) {
                        try args.append(self.alloc, try self.scalar(depth + 1, 0));
                        try self.expectKeyword(.from);
                        try args.append(self.alloc, try self.scalar(depth + 1, 0));
                        if (self.keyword(.@"for")) try args.append(self.alloc, try self.scalar(depth + 1, 0));
                    } else while (self.take(.comma)) {
                        try args.append(self.alloc, try self.scalar(depth + 1, 0));
                    }
                    if (self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.order)) {
                        const orders = try self.orderExpressionsDepth(false, depth + 1);
                        const ordering = try self.alloc.alloc(ast.Scalar.Ordering, orders.len);
                        for (orders, ordering) |order, *out| {
                            out.* = .{ .descending = order.descending, .nulls_first = order.nulls_first };
                            try args.append(self.alloc, order.expression orelse try self.scalarNode(.{ .column = order.field }));
                        }
                        const descriptor = try self.alloc.create(ast.Scalar.WithinGroup);
                        descriptor.* = .{ .orders = ordering, .ordinary = true };
                        within_group = descriptor;
                    }
                    try self.expect(.rparen);
                }
                if (self.ddlWord("within")) {
                    if (within_group != null) return self.fail(error.InvalidSqlSyntax, "aggregate ORDER BY and WITHIN GROUP cannot be combined");
                    try self.expectKeyword(.group);
                    try self.expect(.lparen);
                    const orders = try self.orderExpressionsDepth(false, depth + 1);
                    if (orders.len == 0) return self.fail(error.InvalidSqlSyntax, "WITHIN GROUP requires ORDER BY");
                    try self.expect(.rparen);
                    const ordering = try self.alloc.alloc(ast.Scalar.Ordering, orders.len);
                    for (orders, ordering) |order, *out| {
                        out.* = .{ .descending = order.descending, .nulls_first = order.nulls_first };
                        try args.append(self.alloc, order.expression orelse try self.scalarNode(.{ .column = order.field }));
                    }
                    const descriptor = try self.alloc.create(ast.Scalar.WithinGroup);
                    descriptor.* = .{ .orders = ordering };
                    within_group = descriptor;
                }
                var filter: ?*const ast.Scalar = null;
                if (self.keyword(.filter)) {
                    try self.expect(.lparen);
                    try self.expectKeyword(.where);
                    filter = try self.scalar(depth + 1, 0);
                    try self.expect(.rparen);
                }
                const window_spec = if (self.keyword(.over)) try self.window(depth + 1) else null;
                const row = !function.owned and std.mem.eql(u8, name_value, "row");
                if (row and (distinct or star or filter != null or window_spec != null or within_group != null)) return self.fail(error.InvalidSqlSyntax, "ROW constructor does not accept aggregate modifiers");
                if (row and args.items.len > 256) return self.fail(error.SqlLimitExceeded, "row expression exceeds column limit");
                left = try self.scalarNode(.{ .call = .{ .name = if (row) "$row" else if (std.mem.eql(u8, name_value, "_pg_expandarray")) "$pg_expandarray" else name_value, .args = try args.toOwnedSlice(self.alloc), .star = star, .distinct = distinct, .filter = filter, .window = window_spec, .within_group = within_group } });
            } else if (self.ddlWord("current_user")) {
                self.uses_current_setting = true;
                left = try self.scalarNode(.{ .call = .{ .name = "$current_user", .args = &.{} } });
            } else if (self.ddlWord("current_catalog")) {
                self.uses_current_setting = true;
                left = try self.scalarNode(.{ .call = .{ .name = "$current_catalog", .args = &.{} } });
            } else if (self.peek(.identifier) and !self.tokens[self.pos].isKeyword(.null) and !self.tokens[self.pos].isKeyword(.true) and !self.tokens[self.pos].isKeyword(.false)) {
                left = try self.scalarNode(.{ .column = try self.field() });
            } else left = try self.scalarNode(.{ .literal = try self.value() });

            var subscript_allowed = parenthesized_base or left.* == .column;
            while (self.pos < self.tokens.len) {
                if (self.peek(.lbracket)) {
                    if (!subscript_allowed) return self.fail(error.InvalidSqlSyntax, "array expression subscripting requires parentheses");
                    var arguments: std.ArrayList(*const ast.Scalar) = .empty;
                    try arguments.append(self.alloc, left);
                    while (self.take(.lbracket)) {
                        if (arguments.items.len >= 7) return self.fail(error.SqlLimitExceeded, "array subscript rank exceeds configured bound");
                        if (self.peek(.colon)) return self.fail(error.UnsupportedSqlShape, "array slicing requires a slice execution layout");
                        try arguments.append(self.alloc, try self.scalar(depth + 1, 0));
                        if (self.peek(.colon)) return self.fail(error.UnsupportedSqlShape, "array slicing requires a slice execution layout");
                        try self.expect(.rbracket);
                    }
                    left = try self.scalarNode(.{ .call = .{ .name = "$array_subscript", .args = try arguments.toOwnedSlice(self.alloc) } });
                    subscript_allowed = true;
                    continue;
                }
                if (minimum <= 3) {
                    const negated = self.tokens[self.pos].isKeyword(.not) and self.pos + 1 < self.tokens.len and (self.tokens[self.pos + 1].isKeyword(.in) or self.tokens[self.pos + 1].isKeyword(.between) or self.tokens[self.pos + 1].isKeyword(.like) or self.tokens[self.pos + 1].isKeyword(.ilike));
                    if (negated) self.pos += 1;
                    if (self.keyword(.between)) {
                        const symmetric = self.ddlWord("symmetric");
                        if (!symmetric) _ = self.ddlWord("asymmetric");
                        const low = try self.scalar(depth + 1, 4);
                        try self.expectKeyword(.@"and");
                        const high = try self.scalar(depth + 1, 4);
                        const operand = left;
                        left = try self.scalarNode(.{ .binary = .{ .op = .@"and", .left = try self.scalarNode(.{ .binary = .{ .op = .gte, .left = operand, .right = low } }), .right = try self.scalarNode(.{ .binary = .{ .op = .lte, .left = operand, .right = high } }) } });
                        // Preserve PostgreSQL's comparison/three-valued-logic
                        // expansion. LEAST/GREATEST would discard NULL bounds.
                        if (symmetric) {
                            const reversed = try self.scalarNode(.{ .binary = .{ .op = .@"and", .left = try self.scalarNode(.{ .binary = .{ .op = .gte, .left = operand, .right = high } }), .right = try self.scalarNode(.{ .binary = .{ .op = .lte, .left = operand, .right = low } }) } });
                            left = try self.scalarNode(.{ .binary = .{ .op = .@"or", .left = left, .right = reversed } });
                        }
                        if (negated) left = try self.scalarNode(.{ .unary = .{ .op = .not, .operand = left } });
                        continue;
                    }
                    if (self.keyword(.in)) {
                        try self.expect(.lparen);
                        if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.select) or self.tokens[self.pos].isKeyword(.with))) {
                            if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
                            self.relation_depth += 1;
                            const query = try self.alloc.create(ast.Select);
                            const nested = try self.statement();
                            if (nested != .select) return self.fail(error.InvalidSqlSyntax, "subquery requires SELECT");
                            query.* = nested.select;
                            const tuple = left.* == .call and std.mem.eql(u8, left.call.name, "$row");
                            if (!tuple) try self.singleColumnSubquery(query.*);
                            self.relation_depth -= 1;
                            try self.expect(.rparen);
                            left = try self.scalarNode(.{ .call = .{ .name = "$in_subquery", .args = try self.alloc.dupe(*const ast.Scalar, &.{left}), .subquery = query } });
                            if (negated) left = try self.scalarNode(.{ .unary = .{ .op = .not, .operand = left } });
                            continue;
                        }
                        var values: std.ArrayList(*const ast.Scalar) = .empty;
                        while (true) {
                            try values.append(self.alloc, try self.scalar(depth + 1, 0));
                            if (!self.take(.comma)) break;
                        }
                        try self.expect(.rparen);
                        left = try self.scalarNode(.{ .in_list = .{ .operand = left, .values = try values.toOwnedSlice(self.alloc), .negated = negated } });
                        continue;
                    }
                    if (negated) {
                        const insensitive = self.keyword(.ilike);
                        if (!insensitive) try self.expectKeyword(.like);
                        const every = self.keyword(.all);
                        if (every or self.keyword(.any) or self.keyword(.some)) {
                            try self.expect(.lparen);
                            if (self.pos < self.tokens.len and !self.tokens[self.pos].isKeyword(.select) and !self.tokens[self.pos].isKeyword(.with)) {
                                const input = try self.scalar(depth + 1, 0);
                                try self.expect(.rparen);
                                left = try self.patternArray(left, input, every, insensitive, true);
                                continue;
                            }
                            if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
                            self.relation_depth += 1;
                            const query = try self.alloc.create(ast.Select);
                            const nested = try self.statement();
                            if (nested != .select) return self.fail(error.InvalidSqlSyntax, "subquery requires SELECT");
                            query.* = nested.select;
                            try self.singleColumnSubquery(query.*);
                            self.relation_depth -= 1;
                            try self.expect(.rparen);
                            left = try self.scalarNode(.{ .call = .{
                                .name = if (every) (if (insensitive) "$all_not_ilike" else "$all_not_like") else (if (insensitive) "$any_not_ilike" else "$any_not_like"),
                                .args = try self.alloc.dupe(*const ast.Scalar, &.{left}),
                                .subquery = query,
                            } });
                            continue;
                        }
                        const pattern = try self.scalar(depth + 1, 4);
                        left = try self.scalarNode(.{ .unary = .{ .op = .not, .operand = try self.likeExpression(left, pattern, insensitive, depth) } });
                        continue;
                    }
                }
                if (self.take(.dot)) {
                    const label = try self.identifier();
                    if (!std.mem.eql(u8, label, "x") and !std.mem.eql(u8, label, "n"))
                        return self.fail(error.UnsupportedSqlShape, "unsupported expanded-array record field");
                    const key = try self.scalarNode(.{ .literal = .{ .string = label } });
                    const field_value = try self.scalarNode(.{ .binary = .{ .op = .json_text, .left = left, .right = key } });
                    left = try self.scalarNode(.{ .cast = .{ .operand = field_value, .type = .integer, .element_type = .int64 } });
                    continue;
                }
                if (self.take(.lbracket)) {
                    var args: std.ArrayList(*const ast.Scalar) = .empty;
                    try args.append(self.alloc, left);
                    while (true) {
                        if (args.items.len > Dialect.arrays.max_rank) return self.fail(error.SqlLimitExceeded, "array subscript rank exceeds supported limit");
                        try args.append(self.alloc, try self.scalar(depth + 1, 0));
                        try self.expect(.rbracket);
                        if (!self.take(.lbracket)) break;
                    }
                    left = try self.scalarNode(.{ .call = .{ .name = "$array_subscript", .args = try args.toOwnedSlice(self.alloc) } });
                    continue;
                }
                if (self.peek(.colon_colon)) {
                    if (minimum > 8) break;
                    self.pos += 1;
                    left = try self.explicitCast(left);
                    continue;
                }
                // PostgreSQL's postfix spellings share the ordinary IS NULL
                // precedence. Quoted identifiers are never consumed as operators.
                if (minimum <= 3 and self.peek(.identifier) and !self.tokens[self.pos].owned) {
                    const spelling = self.tokens[self.pos].text;
                    if (std.ascii.eqlIgnoreCase(spelling, "isnull") or std.ascii.eqlIgnoreCase(spelling, "notnull")) {
                        self.pos += 1;
                        left = try self.scalarNode(.{ .unary = .{ .op = if (std.ascii.eqlIgnoreCase(spelling, "isnull")) .is_null else .is_not_null, .operand = left } });
                        continue;
                    }
                }
                if (minimum <= 3 and self.keyword(.is)) {
                    const negated = self.keyword(.not);
                    if (self.keyword(.distinct)) {
                        try self.expectKeyword(.from);
                        left = try self.scalarNode(.{ .binary = .{ .op = if (negated) .is_not_distinct else .is_distinct, .left = left, .right = try self.scalar(depth + 1, 4) } });
                    } else {
                        const op: ast.Scalar.Unary = if (self.keyword(.null)) (if (negated) .is_not_null else .is_null) else if (self.keyword(.true)) (if (negated) .is_not_true else .is_true) else if (self.keyword(.false)) (if (negated) .is_not_false else .is_false) else if (self.ddlWord("unknown")) (if (negated) .is_not_unknown else .is_unknown) else return self.fail(error.InvalidSqlSyntax, "expected NULL, TRUE, FALSE, UNKNOWN or DISTINCT");
                        left = try self.scalarNode(.{ .unary = .{ .op = op, .operand = left } });
                    }
                    continue;
                }
                if (self.peek(.custom_operator) or (self.peek(.identifier) and !self.tokens[self.pos].owned and std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "OPERATOR"))) {
                    if (minimum > 4) break;
                    const operator_name = if (self.peek(.custom_operator)) try self.operatorName() else qualified: {
                        self.pos += 1;
                        try self.expect(.lparen);
                        const reference = try self.operatorName();
                        try self.expect(.rparen);
                        break :qualified reference;
                    };
                    const encoded = if (operator_name.namespace) |namespace| try std.mem.concat(self.alloc, u8, &.{ namespace, "\x00", operator_name.table }) else operator_name.table;
                    const right = try self.scalar(depth + 1, 5);
                    left = try self.scalarNode(.{ .call = .{ .name = encoded, .operator = true, .args = try self.alloc.dupe(*const ast.Scalar, &.{ left, right }) } });
                    continue;
                }
                const current = self.tokens[self.pos];
                if (minimum <= 4 and (current.kind == .regex_match or current.kind == .regex_imatch or current.kind == .regex_not_match or current.kind == .regex_not_imatch)) {
                    self.pos += 1;
                    const right = try self.scalar(depth + 1, 5);
                    const insensitive = current.kind == .regex_imatch or current.kind == .regex_not_imatch;
                    const flags = try self.scalarNode(.{ .literal = .{ .string = if (insensitive) "i" else "c" } });
                    const matched = try self.scalarNode(.{ .call = .{ .name = "$regex_operator", .args = try self.alloc.dupe(*const ast.Scalar, &.{ left, right, flags }) } });
                    // Ordinary PostgreSQL regex operators share the prepared ARE
                    // session and admission of regexp_like, rather than a second
                    // regex implementation or per-row parser. NOT preserves NULL.
                    left = if (current.kind == .regex_not_match or current.kind == .regex_not_imatch)
                        try self.scalarNode(.{ .unary = .{ .op = .not, .operand = matched } })
                    else
                        matched;
                    continue;
                }
                if ((current.kind == .at_contains or current.kind == .range_overlap or current.kind == .question or current.kind == .question_any or current.kind == .question_all) and minimum <= 4) {
                    self.pos += 1;
                    const right = try self.scalar(depth + 1, 5);
                    left = try self.scalarNode(.{ .call = .{ .name = switch (current.kind) {
                        .at_contains => "$contains",
                        .range_overlap => "$overlaps",
                        .question_any => "jsonb_exists_any",
                        .question_all => "jsonb_exists_all",
                        else => "jsonb_exists",
                    }, .args = try self.alloc.dupe(*const ast.Scalar, &.{ left, right }) } });
                    continue;
                }
                if ((current.kind == .path_arrow_json or current.kind == .path_arrow_text) and minimum <= 4) {
                    self.pos += 1;
                    var path = try self.scalar(depth + 1, 5);
                    if (path.* == .literal and (path.literal == .string or path.literal == .null))
                        path = try self.scalarNode(.{ .cast = .{ .operand = path, .type = .array, .element_type = .text } });
                    left = try self.scalarNode(.{ .call = .{
                        .name = if (current.kind == .path_arrow_json) "$json_path" else "$json_path_text",
                        .args = try self.alloc.dupe(*const ast.Scalar, &.{ left, path }),
                    } });
                    continue;
                }
                const op: ast.Scalar.Binary = switch (current.kind) {
                    .plus => .add,
                    .minus => .subtract,
                    .star => .multiply,
                    .slash => .divide,
                    .percent => .modulo,
                    .pipe_concat => .concat,
                    .arrow_json => .json_get,
                    .arrow_text => .json_text,
                    .eq => .eq,
                    .neq => .neq,
                    .lt => .lt,
                    .lte => .lte,
                    .gt => .gt,
                    .gte => .gte,
                    else => if (current.isKeyword(.@"and")) .@"and" else if (current.isKeyword(.@"or")) .@"or" else if (current.isKeyword(.like)) .like else if (current.isKeyword(.ilike)) .ilike else break,
                };
                const precedence: u8 = switch (op) {
                    .@"or" => 1,
                    .@"and" => 2,
                    .eq, .neq, .lt, .lte, .gt, .gte, .like, .ilike, .is_distinct, .is_not_distinct => 3,
                    .concat => 4,
                    .add, .subtract => 5,
                    .multiply, .divide, .modulo => 6,
                    .json_get, .json_text => 4,
                };
                if (precedence < minimum) break;
                self.pos += 1;
                if (op == .eq or op == .neq or op == .lt or op == .lte or op == .gt or op == .gte or op == .like or op == .ilike) {
                    const every = self.keyword(.all);
                    if (every or self.keyword(.any) or self.keyword(.some)) {
                        try self.expect(.lparen);
                        if (self.pos < self.tokens.len and !self.tokens[self.pos].isKeyword(.select) and !self.tokens[self.pos].isKeyword(.with)) {
                            const input = try self.scalar(depth + 1, 0);
                            try self.expect(.rparen);
                            if (op == .like or op == .ilike) {
                                left = try self.patternArray(left, input, every, op == .ilike, false);
                                continue;
                            }
                            const comparison_value: Dialect.arrays.Comparison = switch (op) {
                                .eq => .eq,
                                .neq => .ne,
                                .lt => .lt,
                                .lte => .le,
                                .gt => .gt,
                                .gte => .ge,
                                else => unreachable,
                            };
                            const comparison_node = try self.scalarNode(.{ .literal = .{ .integer = @backingInt(comparison_value) } });
                            const all_node = try self.scalarNode(.{ .literal = .{ .boolean = every } });
                            left = try self.scalarNode(.{ .call = .{ .name = "$array_quantified", .args = try self.alloc.dupe(*const ast.Scalar, &.{ left, input, comparison_node, all_node }) } });
                            continue;
                        }
                        if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL subquery nesting limit exceeded");
                        self.relation_depth += 1;
                        const query = try self.alloc.create(ast.Select);
                        const nested = try self.statement();
                        if (nested != .select) return self.fail(error.InvalidSqlSyntax, "subquery requires SELECT");
                        query.* = nested.select;
                        try self.singleColumnSubquery(query.*);
                        self.relation_depth -= 1;
                        try self.expect(.rparen);
                        left = try self.scalarNode(.{ .call = .{
                            .name = try std.fmt.allocPrint(self.alloc, "${s}_{s}", .{ if (every) "all" else "any", @tagName(op) }),
                            .args = try self.alloc.dupe(*const ast.Scalar, &.{left}),
                            .subquery = query,
                        } });
                        continue;
                    }
                }
                const right = try self.scalar(depth + 1, precedence + 1);
                left = if (op == .like or op == .ilike) try self.likeExpression(left, right, op == .ilike, depth) else try self.scalarNode(.{ .binary = .{ .op = op, .left = left, .right = right } });
            }
            return left;
        }

        fn likeExpression(self: *Parser, operand: *const ast.Scalar, pattern: *const ast.Scalar, insensitive: bool, depth: usize) Error!*const ast.Scalar {
            if (!self.keyword(.escape)) return self.scalarNode(.{ .binary = .{ .op = if (insensitive) .ilike else .like, .left = operand, .right = pattern } });
            const escape = try self.scalar(depth + 1, 4);
            const mode = try self.scalarNode(.{ .literal = .{ .boolean = insensitive } });
            return self.scalarNode(.{ .call = .{ .name = "$like_escape", .args = try self.alloc.dupe(*const ast.Scalar, &.{ operand, pattern, escape, mode }) } });
        }

        /// Bare nested brackets are array grammar, not a new scalar expression.
        fn arrayConstructor(self: *Parser, depth: usize) Error!*const ast.Scalar {
            if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL array nesting budget exceeded");
            try self.expect(.lbracket);
            var elements: std.ArrayList(*const ast.Scalar) = .empty;
            if (!self.take(.rbracket)) {
                const nested_brackets = self.peek(.lbracket);
                while (true) {
                    if (self.peek(.lbracket) != nested_brackets) return self.fail(error.InvalidSqlSyntax, "nested array bracket lists cannot mix with scalar expressions");
                    const element = if (nested_brackets) try self.arrayConstructor(depth + 1) else try self.scalar(depth + 1, 0);
                    try elements.append(self.alloc, element);
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rbracket);
            }
            return self.scalarNode(.{ .call = .{ .name = "$array", .args = try elements.toOwnedSlice(self.alloc) } });
        }

        pub fn checkScalarDepth(self: *Parser, expression: *const ast.Scalar, depth: usize) Error!void {
            if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL scalar tree depth budget exceeded");
            switch (expression.*) {
                .unary => |part| try self.checkScalarDepth(part.operand, depth + 1),
                .binary => |part| {
                    try self.checkScalarDepth(part.left, depth + 1);
                    try self.checkScalarDepth(part.right, depth + 1);
                },
                .cast => |part| try self.checkScalarDepth(part.operand, depth + 1),
                .call => |part| {
                    for (part.args) |arg| try self.checkScalarDepth(arg, depth + 1);
                    if (part.filter) |filter| try self.checkScalarDepth(filter, depth + 1);
                    if (part.window) |spec| {
                        for (spec.partition) |item| try self.checkScalarDepth(item, depth + 1);
                        for (spec.order) |item| if (item.expression) |expression_| try self.checkScalarDepth(expression_, depth + 1);
                    }
                },
                .case_when => |part| {
                    for (part.branches) |branch| {
                        try self.checkScalarDepth(branch.condition, depth + 1);
                        try self.checkScalarDepth(branch.value, depth + 1);
                    }
                    if (part.otherwise) |other| try self.checkScalarDepth(other, depth + 1);
                },
                .in_list => |part| {
                    try self.checkScalarDepth(part.operand, depth + 1);
                    for (part.values) |item| try self.checkScalarDepth(item, depth + 1);
                },
                .literal, .column => {},
            }
        }

        fn predicateNode(self: *Parser, expression: ast.Predicate) Error!*const ast.Predicate {
            try self.node();
            const result = try self.alloc.create(ast.Predicate);
            result.* = expression;
            return result;
        }

        fn predicate(self: *Parser, depth: usize, minimum: u8) Error!*const ast.Predicate {
            if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL expression nesting budget exceeded");
            if (minimum <= 2) {
                const conjunction = minimum == 2;
                const next: u8 = if (conjunction) 3 else 2;
                const first = try self.predicate(depth, next);
                const operator: token.TokenKeyword = if (conjunction) .@"and" else .@"or";
                if (!self.keyword(operator)) return first;
                // Preserve precedence while balancing associative boolean chains.
                // This keeps downstream binding/evaluation logarithmic in stack
                // depth even for thousands of AND/OR terms.
                var operands = std.ArrayList(*const ast.Predicate).empty;
                try operands.append(self.alloc, first);
                while (true) {
                    try operands.append(self.alloc, try self.predicate(depth, next));
                    if (!self.keyword(operator)) break;
                }
                return self.balancedPredicate(operands.items, conjunction);
            }
            var left: *const ast.Predicate = undefined;
            if (self.keyword(.not)) {
                left = try self.predicateNode(.{ .negation = try self.predicate(depth + 1, 3) });
            } else if (self.take(.lparen)) {
                left = try self.predicate(depth + 1, 0);
                try self.expect(.rparen);
            } else {
                const column = try self.field();
                if (self.keyword(.is)) {
                    const negated = self.keyword(.not);
                    try self.expectKeyword(.null);
                    left = try self.predicateNode(.{ .is_null = .{ .field = column, .negated = negated } });
                } else {
                    if (self.pos >= self.tokens.len) return self.fail(error.InvalidSqlSyntax, "expected comparison operator");
                    const op: ast.Comparison = switch (self.tokens[self.pos].kind) {
                        .eq => .eq,
                        .neq => .neq,
                        .lt => .lt,
                        .lte => .lte,
                        .gt => .gt,
                        .gte => .gte,
                        else => return self.fail(error.UnsupportedSqlShape, "unsupported SQL predicate operator"),
                    };
                    self.pos += 1;
                    left = try self.predicateNode(.{ .comparison = .{ .field = column, .op = op, .value = try self.value() } });
                }
            }
            return left;
        }

        fn balancedPredicate(self: *Parser, operands: []const *const ast.Predicate, conjunction: bool) Error!*const ast.Predicate {
            if (operands.len == 1) return operands[0];
            const middle = operands.len / 2;
            const left = try self.balancedPredicate(operands[0..middle], conjunction);
            const right = try self.balancedPredicate(operands[middle..], conjunction);
            return self.predicateNode(if (conjunction) .{ .conjunction = .{ .left = left, .right = right } } else .{ .disjunction = .{ .left = left, .right = right } });
        }

        fn checkPredicateDepth(self: *Parser, expression: *const ast.Predicate, depth: usize) Error!void {
            if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL expression tree depth budget exceeded");
            switch (expression.*) {
                .conjunction, .disjunction => |binary| {
                    try self.checkPredicateDepth(binary.left, depth + 1);
                    try self.checkPredicateDepth(binary.right, depth + 1);
                },
                .negation => |operand| try self.checkPredicateDepth(operand, depth + 1),
                .scalar => |expression_node| try self.checkScalarDepth(expression_node, depth + 1),
                .comparison, .is_null => {},
            }
        }

        fn where(self: *Parser) Error!?*const ast.Predicate {
            if (!self.keyword(.where)) return null;
            const start = self.pos;
            const result = self.predicate(0, 0) catch |err| switch (err) {
                error.InvalidSqlSyntax, error.UnsupportedSqlShape => {
                    self.pos = start;
                    const expression = try self.scalar(0, 0);
                    try self.checkScalarDepth(expression, 0);
                    return self.predicateNode(.{ .scalar = expression });
                },
                else => return err,
            };
            if (self.pos < self.tokens.len and self.tokens[self.pos].kind != .semicolon and !self.tokens[self.pos].isKeyword(.group) and !self.tokens[self.pos].isKeyword(.order) and !self.tokens[self.pos].isKeyword(.limit) and !self.tokens[self.pos].isKeyword(.offset) and !self.tokens[self.pos].isKeyword(.fetch) and !self.tokens[self.pos].isKeyword(.returning) and !self.tokens[self.pos].isKeyword(.@"for")) {
                self.pos = start;
                const expression = try self.scalar(0, 0);
                try self.checkScalarDepth(expression, 0);
                return self.predicateNode(.{ .scalar = expression });
            }
            try self.checkPredicateDepth(result, 0);
            return result;
        }

        fn select(self: *Parser) Error!ast.Select {
            return self.selectFinish(try self.selectCore());
        }

        // VALUES shares the flat, bounded row-source representation used by
        // INSERT sources; it is not a chain of pairwise UNION coercions.
        fn valuesCore(self: *Parser) Error!ast.Select {
            var arms: std.ArrayList(*const ast.Select) = .empty;
            var width: ?usize = null;
            while (true) {
                if (arms.items.len >= self.limits.max_insert_rows) return self.fail(error.SqlLimitExceeded, "VALUES row budget exceeded");
                try self.expect(.lparen);
                var projections: std.ArrayList(ast.Projection) = .empty;
                while (true) {
                    try self.node();
                    const expression = try self.scalar(0, 0);
                    try self.checkScalarDepth(expression, 0);
                    try projections.append(self.alloc, .{ .alias = try std.fmt.allocPrint(self.alloc, "column{d}", .{projections.items.len + 1}), .expression = expression });
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
                if (width) |expected| {
                    if (projections.items.len != expected) return self.fail(error.InvalidSqlSyntax, "VALUES rows must have equal width");
                } else width = projections.items.len;
                const leaf = try self.alloc.create(ast.Select);
                leaf.* = .{ .columns = try projections.toOwnedSlice(self.alloc), .generated_values = true };
                try arms.append(self.alloc, leaf);
                if (!self.take(.comma)) break;
            }
            return .{ .values_arms = try arms.toOwnedSlice(self.alloc), .generated_values = true };
        }

        fn rowLockClause(self: *Parser) Error!ast.RowLockClause {
            self.uses_row_locks = true;
            const mode: @FieldType(ast.RowLockClause, "mode") = if (self.keyword(.update)) .update else if (self.ddlWord("NO")) mode: {
                if (!self.ddlWord("KEY")) return self.fail(error.InvalidSqlSyntax, "FOR NO requires KEY UPDATE");
                try self.expectKeyword(.update);
                break :mode .no_key_update;
            } else if (self.ddlWord("KEY")) mode: {
                if (!self.ddlWord("SHARE")) return self.fail(error.InvalidSqlSyntax, "FOR KEY requires SHARE");
                break :mode .key_share;
            } else if (self.ddlWord("SHARE")) .share else return self.fail(error.InvalidSqlSyntax, "expected UPDATE, NO KEY UPDATE, SHARE or KEY SHARE");
            var relations: std.ArrayList([]const u8) = .empty;
            if (self.ddlWord("OF")) while (true) {
                try self.node();
                try relations.append(self.alloc, try self.identifier());
                if (self.peek(.dot)) return self.fail(error.InvalidSqlSyntax, "locking OF requires unqualified relation aliases");
                if (!self.take(.comma)) break;
            };
            const wait: ast.LockWait = if (self.ddlWord("NOWAIT")) .nowait else if (self.ddlWord("SKIP")) wait: {
                if (!self.ddlWord("LOCKED")) return self.fail(error.InvalidSqlSyntax, "SKIP requires LOCKED");
                break :wait .skip_locked;
            } else .block;
            if (self.pos < self.tokens.len and !self.tokens[self.pos].owned and
                (std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "NOWAIT") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "SKIP") or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "LOCKED")))
                return self.fail(error.InvalidSqlSyntax, "duplicate or conflicting row lock wait policy");
            return .{ .mode = mode, .relations = try relations.toOwnedSlice(self.alloc), .wait = wait };
        }

        fn tableLock(self: *Parser) Error!ast.TableLock {
            _ = self.keyword(.table);
            var targets: std.ArrayList(ast.TableLock.Target) = .empty;
            while (true) {
                try self.node();
                const only = self.keyword(.only);
                const target_name = try self.tableReferenceName();
                if (self.take(.star) and only) return self.fail(error.InvalidSqlSyntax, "ONLY and descendant expansion cannot be combined");
                try targets.append(self.alloc, .{ .name = target_name, .only = only });
                if (targets.items.len > 128) return self.fail(error.SqlLimitExceeded, "LOCK TABLE target limit exceeded");
                if (!self.take(.comma)) break;
            }
            var mode: @FieldType(ast.TableLock, "mode") = .access_exclusive;
            if (self.keyword(.in)) {
                mode = if (self.ddlWord("ACCESS")) mode: {
                    if (self.ddlWord("SHARE")) break :mode .access_share;
                    if (!self.ddlWord("EXCLUSIVE")) return self.fail(error.InvalidSqlSyntax, "invalid ACCESS lock mode");
                    break :mode .access_exclusive;
                } else if (self.keyword(.row)) mode: {
                    if (self.ddlWord("SHARE")) break :mode .row_share;
                    if (!self.ddlWord("EXCLUSIVE")) return self.fail(error.InvalidSqlSyntax, "invalid ROW lock mode");
                    break :mode .row_exclusive;
                } else if (self.ddlWord("SHARE")) mode: {
                    if (self.keyword(.update)) {
                        if (!self.ddlWord("EXCLUSIVE")) return self.fail(error.InvalidSqlSyntax, "SHARE UPDATE requires EXCLUSIVE");
                        break :mode .share_update_exclusive;
                    }
                    if (self.keyword(.row)) {
                        if (!self.ddlWord("EXCLUSIVE")) return self.fail(error.InvalidSqlSyntax, "SHARE ROW requires EXCLUSIVE");
                        break :mode .share_row_exclusive;
                    }
                    break :mode .share;
                } else if (self.ddlWord("EXCLUSIVE")) .exclusive else return self.fail(error.InvalidSqlSyntax, "invalid table lock mode");
                if (!self.ddlWord("MODE")) return self.fail(error.InvalidSqlSyntax, "table lock mode requires MODE");
            }
            return .{ .targets = try targets.toOwnedSlice(self.alloc), .mode = mode, .wait = if (self.ddlWord("NOWAIT")) .nowait else .block };
        }

        fn selectFinish(self: *Parser, first: ast.Select) Error!ast.Select {
            var result = try self.setTail(first, 1, 0);
            result.order_by = try self.selectOrder();
            try Dialect.window_names.resolveOrder(self.alloc, result, self.limits.max_depth);
            // PostgreSQL admits either pagination-clause order. Normalize FETCH
            // into the same bound as LIMIT, retaining explicit NULL/ALL as an
            // unbounded request rather than a configured-result truncation.
            var lock_clauses: std.ArrayList(ast.RowLockClause) = .empty;
            var has_limit = false;
            var has_offset = false;
            while (true) {
                if (self.keyword(.limit)) {
                    if (has_limit) return self.fail(error.InvalidSqlSyntax, "duplicate row limit");
                    has_limit = true;
                    result.limit = if (self.keyword(.all)) .null else try self.rowBound();
                } else if (self.keyword(.offset)) {
                    if (has_offset) return self.fail(error.InvalidSqlSyntax, "duplicate row offset");
                    has_offset = true;
                    result.offset = try self.rowBound();
                    if (!self.keyword(.row)) _ = self.keyword(.rows);
                } else if (self.keyword(.fetch)) {
                    if (has_limit) return self.fail(error.InvalidSqlSyntax, "duplicate row limit");
                    has_limit = true;
                    if (!self.keyword(.first)) try self.expectKeyword(.next);
                    result.limit = if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.row) or self.tokens[self.pos].isKeyword(.rows))) .{ .integer = 1 } else try self.rowBound();
                    if (!self.keyword(.row)) try self.expectKeyword(.rows);
                    if (self.keyword(.with)) return self.fail(error.UnsupportedSqlShape, "FETCH WITH TIES requires peer-aware result admission");
                    try self.expectKeyword(.only);
                } else if (self.keyword(.@"for")) {
                    try self.node();
                    try lock_clauses.append(self.alloc, try self.rowLockClause());
                } else break;
            }
            if (lock_clauses.items.len != 0) {
                const locking = try self.alloc.create(ast.RowLocking);
                locking.* = .{ .clauses = try lock_clauses.toOwnedSlice(self.alloc) };
                result.locking = locking;
            }
            if (result.distinct == null and result.columns.len == 1 and result.group_by.len == 0 and result.having == null and result.order_by.len == 0) {
                if (result.columns[0].expression) |expression| if (expression.* == .call and expression.call.window == null and expression.call.within_group == null and expression.call.star and !expression.call.distinct and expression.call.filter == null and std.mem.eql(u8, expression.call.name, "count")) {
                    result.count_all = true;
                    result.count_alias = result.columns[0].alias;
                    result.columns = &.{};
                };
            }
            return result;
        }

        fn setTail(self: *Parser, first: ast.Select, minimum: u8, depth: usize) Error!ast.Select {
            if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL set nesting limit exceeded");
            var left = first;
            while (self.pos < self.tokens.len) {
                const next_token = self.tokens[self.pos];
                const kind: ast.SetKind = if (next_token.isKeyword(.@"union")) .@"union" else if (next_token.isKeyword(.intersect)) .intersect else if (next_token.isKeyword(.except)) .except else break;
                const precedence: u8 = if (kind == .intersect) 2 else 1;
                if (precedence < minimum) break;
                self.pos += 1;
                const all = self.keyword(.all);
                if (!all) _ = self.keyword(.distinct);
                var right: ast.Select = undefined;
                if (self.take(.lparen)) {
                    self.relation_depth += 1;
                    defer self.relation_depth -= 1;
                    if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL set nesting limit exceeded");
                    const statement_value = try self.statement();
                    if (statement_value != .select) return self.fail(error.InvalidSqlSyntax, "set operands require SELECT");
                    right = statement_value.select;
                    try self.expect(.rparen);
                } else {
                    if (self.keyword(.values)) {
                        right = try self.valuesCore();
                    } else {
                        try self.expectKeyword(.select);
                        right = try self.selectCore();
                    }
                }
                right = try self.setTail(right, precedence + 1, depth + 1);
                try self.node();
                const left_ptr = try self.alloc.create(ast.Select);
                left_ptr.* = left;
                const right_ptr = try self.alloc.create(ast.Select);
                right_ptr.* = right;
                left = .{ .set_operation = .{ .kind = kind, .all = all, .left = left_ptr, .right = right_ptr } };
            }
            return left;
        }

        fn expandArrayProjection(self: *Parser, columns: []ast.Projection, source: *const ast.Relation, filter: ?*const ast.Predicate) Error!?*const ast.Relation {
            const same = Dialect.aggregate_binding.same;
            var input: ?*const ast.Scalar = null;
            const alias = "$expanded_array";
            const ordinal_name = alias ++ "\x00n";
            var bound_ordinal: ?*const ast.Scalar = null;
            for (columns) |*projection| {
                const expression = projection.expression orelse continue;
                // The parser lowers a parenthesized .x/.n selection to a
                // typed JSON field read. A whole record remains JSON.
                const selector = if (expression.* == .cast and expression.cast.type == .integer and
                    expression.cast.operand.* == .binary and expression.cast.operand.binary.op == .json_text)
                    expression.cast.operand.binary
                else
                    null;
                const call = if (selector) |selection| selection.left else expression;
                if (call.* != .call or !std.mem.eql(u8, call.call.name, "$pg_expandarray")) continue;
                if (call.call.args.len != 1 or call.call.window != null or call.call.distinct or call.call.star or call.call.filter != null or call.call.within_group != null)
                    return self.fail(error.UnsupportedSqlShape, "expected one array argument");
                const array = call.call.args[0];
                if (input) |prior| if (!same(prior, array))
                    return self.fail(error.UnsupportedSqlShape, "independent expanded arrays in one projection are unsupported");
                input = array;
                const ordinal = if (bound_ordinal) |bound| bound else create: {
                    const bound = try self.scalarNode(.{ .column = ordinal_name });
                    bound_ordinal = bound;
                    break :create bound;
                };
                const field_name = if (selector) |selection| label: {
                    if (selection.right.* != .literal or selection.right.literal != .string)
                        return self.fail(error.UnsupportedSqlShape, "expected a named expanded-array field");
                    break :label selection.right.literal.string;
                } else null;
                if (field_name != null and std.mem.eql(u8, field_name.?, "n")) {
                    projection.expression = ordinal;
                    continue;
                }
                const one = try self.scalarNode(.{ .literal = .{ .integer = 1 } });
                const lower = try self.scalarNode(.{ .call = .{ .name = "array_lower", .args = try self.alloc.dupe(*const ast.Scalar, &.{ array, one }) } });
                const offset = try self.scalarNode(.{ .binary = .{ .op = .subtract, .left = ordinal, .right = one } });
                const index = try self.scalarNode(.{ .binary = .{ .op = .add, .left = lower, .right = offset } });
                const cell = try self.scalarNode(.{ .call = .{ .name = "$array_subscript", .args = try self.alloc.dupe(*const ast.Scalar, &.{ array, index }) } });
                if (field_name != null) {
                    projection.expression = cell;
                } else {
                    const x = try self.scalarNode(.{ .literal = .{ .string = "x" } });
                    const n = try self.scalarNode(.{ .literal = .{ .string = "n" } });
                    projection.expression = try self.scalarNode(.{ .call = .{ .name = "jsonb_build_object", .args = try self.alloc.dupe(*const ast.Scalar, &.{ x, cell, n, ordinal }) } });
                }
            }
            const array = input orelse return null;
            // Filter the input before opening a per-row array producer.
            const base = if (filter) |predicate_| blk: {
                const selected = try self.alloc.create(ast.Select);
                selected.* = .{ .source = source, .predicate = predicate_ };
                break :blk try self.relationNode(.{ .derived = .{ .query = selected, .alias = "$expanded_input", .preserve_scope = true } });
            } else source;
            const one = try self.scalarNode(.{ .literal = .{ .integer = 1 } });
            const count = try self.scalarNode(.{ .call = .{ .name = "cardinality", .args = try self.alloc.dupe(*const ast.Scalar, &.{array}) } });
            const series = try self.seriesRelation(one, count, one, alias, "n", true);
            return try self.relationNode(.{ .join = .{ .kind = .cross, .left = base, .right = series } });
        }

        fn selectCore(self: *Parser) Error!ast.Select {
            // Only the outer SELECT may own INTO. Nested expressions and set
            // arms must never convert a read producer into a catalog mutation.
            const into_target = self.into_target;
            self.into_target = null;
            const distinct: ?[]const *const ast.Scalar = if (self.keyword(.distinct)) blk: {
                if (!self.keyword(.on)) break :blk &.{};
                try self.expect(.lparen);
                var keys: std.ArrayList(*const ast.Scalar) = .empty;
                while (true) {
                    try keys.append(self.alloc, try self.scalar(0, 0));
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
                break :blk try keys.toOwnedSlice(self.alloc);
            } else blk: {
                _ = self.keyword(.all);
                break :blk null;
            };
            var columns = std.ArrayList(ast.Projection).empty;
            while (true) {
                try columns.append(self.alloc, try self.parseProjection(true));
                if (!self.take(.comma)) break;
            }
            if (self.keyword(.into)) {
                const destination = into_target orelse return self.fail(error.InvalidSqlSyntax, "INTO is not allowed in this query producer");
                const persistence = if (self.ddlWord("TEMP") or self.ddlWord("TEMPORARY")) ast.RelationPopulation.Persistence.temporary else if (self.ddlWord("UNLOGGED")) ast.RelationPopulation.Persistence.unlogged else ast.RelationPopulation.Persistence.permanent;
                _ = self.keyword(.table);
                destination.* = .{ .operation = .select_into, .name = try self.name(), .persistence = persistence };
            }
            const source = if (self.keyword(.from)) try self.relation() else null;
            if (source == null) for (columns.items) |projection| if (projection.wildcard and projection.field.len == 0) return self.fail(error.InvalidSqlSyntax, "wildcard projection requires a FROM source");
            // Preserve the established compact representation of a lone * only
            // after validating its source; an empty projection loses that marker.
            if (columns.items.len == 1 and columns.items[0].wildcard and columns.items[0].field.len == 0) columns.clearRetainingCapacity();
            const simple = source != null and source.?.* == .table and source.?.table.alias == null and source.?.table.search == null;
            const table = if (simple) source.?.table.name else null;
            const filter = try self.where();
            const expanded = if (source) |relation_source| try self.expandArrayProjection(columns.items, relation_source, filter) else null;
            var group_by: std.ArrayList(*const ast.Scalar) = .empty;
            if (self.keyword(.group)) {
                try self.expectKeyword(.by);
                while (true) {
                    try group_by.append(self.alloc, try self.scalar(0, 0));
                    if (!self.take(.comma)) break;
                }
            }
            const having = if (self.keyword(.having)) try self.scalar(0, 0) else null;
            var windows: std.ArrayList(ast.NamedWindow) = .empty;
            if (self.keyword(.window)) while (true) {
                try self.node();
                const window_name = try self.identifier();
                try self.expectKeyword(.as);
                if (!self.peek(.lparen)) return self.fail(error.InvalidSqlSyntax, "window definition requires parentheses");
                try windows.append(self.alloc, .{ .name = window_name, .window = try self.window(0) });
                if (!self.take(.comma)) break;
            };
            if (expanded != null and (group_by.items.len != 0 or having != null or windows.items.len != 0 or columns.items.len == 0))
                return self.fail(error.UnsupportedSqlShape, "expanded arrays require explicit ungrouped projections");
            var result = ast.Select{ .distinct = distinct, .table = if (expanded == null) table else null, .source = expanded orelse (if (simple) null else source), .columns = try columns.toOwnedSlice(self.alloc), .predicate = if (expanded == null) filter else null, .group_by = try group_by.toOwnedSlice(self.alloc), .having = having, .windows = try windows.toOwnedSlice(self.alloc) };
            try Dialect.window_names.resolveCore(self.alloc, &result, self.limits.max_depth);
            return result;
        }

        fn window(self: *Parser, depth: usize) Error!ast.Window {
            if (!self.peek(.lparen)) return .{ .reference = try self.identifier() };
            try self.expect(.lparen);
            const reference = if (self.peek(.identifier) and !self.tokens[self.pos].isKeyword(.partition) and !self.tokens[self.pos].isKeyword(.order) and !self.tokens[self.pos].isKeyword(.rows) and !self.tokens[self.pos].isKeyword(.range) and (self.tokens[self.pos].owned or !std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "groups"))) try self.identifier() else null;
            var partitions: std.ArrayList(*const ast.Scalar) = .empty;
            if (self.keyword(.partition)) {
                try self.expectKeyword(.by);
                while (true) {
                    try partitions.append(self.alloc, try self.scalar(depth, 0));
                    if (!self.take(.comma)) break;
                }
            }
            const orders = try self.orderExpressions(false);
            var frame: ?ast.Window.Frame = null;
            const mode: ?@FieldType(ast.Window.Frame, "mode") = if (self.keyword(.rows)) .rows else if (self.keyword(.range)) .range else if (self.ddlWord("groups")) .groups else null;
            if (mode) |kind| {
                const between = self.keyword(.between);
                const first = try self.windowBound();
                const last = if (between) blk: {
                    try self.expectKeyword(.@"and");
                    break :blk try self.windowBound();
                } else ast.Window.Bound.current;
                if (first == .unbounded_following or last == .unbounded_preceding) return self.fail(error.InvalidSqlSyntax, "invalid window frame boundary");
                if ((first == .following and (last == .current or last == .preceding)) or (first == .current and last == .preceding)) return self.fail(error.InvalidSqlSyntax, "window frame end cannot precede its start category");
                frame = .{ .mode = kind, .start = first, .end = last };
                if (self.ddlWord("exclude")) {
                    frame.?.exclusion = if (self.keyword(.current)) blk: {
                        try self.expectKeyword(.row);
                        break :blk .current;
                    } else if (self.keyword(.group)) .group else if (self.ddlWord("ties")) .ties else blk: {
                        if (!self.ddlWord("no") or !self.ddlWord("others")) return self.fail(error.InvalidSqlSyntax, "invalid window exclusion");
                        break :blk .no_others;
                    };
                }
            }
            try self.expect(.rparen);
            return .{ .reference = reference, .copy_reference = reference != null, .partition = try partitions.toOwnedSlice(self.alloc), .order = orders, .frame = frame };
        }

        fn windowBound(self: *Parser) Error!ast.Window.Bound {
            if (self.keyword(.unbounded)) {
                if (self.keyword(.preceding)) return .unbounded_preceding;
                try self.expectKeyword(.following);
                return .unbounded_following;
            }
            if (self.keyword(.current)) {
                try self.expectKeyword(.row);
                return .current;
            }
            const offset = try self.value();
            if (offset != .parameter and (offset != .integer or offset.integer < 0)) return self.fail(error.InvalidSqlSyntax, "window frame offset must be a nonnegative integer or parameter");
            if (self.keyword(.preceding)) return .{ .preceding = offset };
            try self.expectKeyword(.following);
            return .{ .following = offset };
        }

        fn selectOrder(self: *Parser) Error![]const ast.Order {
            return self.orderExpressions(true);
        }

        fn orderExpressions(self: *Parser, positions: bool) Error![]const ast.Order {
            return self.orderExpressionsDepth(positions, 0);
        }
        fn orderExpressionsDepth(self: *Parser, positions: bool, depth: usize) Error![]const ast.Order {
            var order_by = std.ArrayList(ast.Order).empty;
            if (self.keyword(.order)) {
                try self.expectKeyword(.by);
                while (true) {
                    try self.node();
                    const expression = try self.scalar(depth, 0);
                    try self.checkScalarDepth(expression, 0);
                    var descending = self.keyword(.desc);
                    const explicit_direction = descending or self.keyword(.asc);
                    if (!explicit_direction and self.keyword(.using)) {
                        if (self.take(.gt)) descending = true else if (!self.take(.lt)) return self.fail(error.UnsupportedSqlShape, "ORDER BY USING requires a supported ordering operator (< or >)");
                    }
                    var order: ast.Order = .{ .descending = descending };
                    if (expression.* == .column) order.field = expression.column else if (positions and expression.* == .literal and expression.literal == .integer) {
                        order.position = std.math.cast(u32, expression.literal.integer) orelse return self.fail(error.InvalidSqlSyntax, "ORDER BY position must be a positive integer");
                        if (order.position.? == 0) return self.fail(error.InvalidSqlSyntax, "ORDER BY position must be a positive integer");
                    } else order.expression = expression;
                    if (self.keyword(.nulls)) {
                        if (self.keyword(.first)) order.nulls_first = true else {
                            try self.expectKeyword(.last);
                            order.nulls_first = false;
                        }
                    }
                    try order_by.append(self.alloc, order);
                    if (!self.take(.comma)) break;
                }
            }
            return order_by.toOwnedSlice(self.alloc);
        }

        /// Keep graph identity/depth in the relational domain. The graph producer
        /// enumerates the complete bounded relation before ordinary ORDER/LIMIT.
        fn graphMatch(self: *Parser) Error!ast.Select {
            var aliases: std.ArrayList([]const u8) = .empty;
            var types: std.ArrayList([]const u8) = .empty;
            try self.expect(.lparen);
            try aliases.append(self.alloc, try self.identifier());
            try self.expect(.rparen);
            while (self.take(.minus)) {
                try self.node();
                if (types.items.len >= 63) return self.fail(error.SqlLimitExceeded, "graph pattern has too many edges");
                try self.expect(.lbracket);
                try self.expect(.colon);
                try types.append(self.alloc, try self.identifier());
                try self.expect(.rbracket);
                try self.expect(.arrow_json);
                try self.expect(.lparen);
                const alias = try self.identifier();
                for (aliases.items) |existing| if (std.mem.eql(u8, existing, alias)) return self.fail(error.UnsupportedSqlShape, "linear MATCH aliases must be distinct");
                try aliases.append(self.alloc, alias);
                try self.expect(.rparen);
            }
            if (types.items.len == 0) return self.fail(error.UnsupportedSqlShape, "MATCH requires a supported directed edge pattern");
            if (!self.keyword(.with)) return self.fail(error.UnsupportedSqlShape, "MATCH requires a WITH GRAPH source");
            if (!self.ddlWord("GRAPH")) return self.fail(error.InvalidSqlSyntax, "MATCH requires WITH GRAPH");
            const index = try self.identifier();
            try self.expectKeyword(.on);
            const table_name = try self.tableReferenceName();
            if (!self.ddlWord("START")) return self.fail(error.InvalidSqlSyntax, "MATCH requires START");
            const start = try self.value();
            if (start != .string and start != .parameter) return self.fail(error.InvalidSqlSyntax, "MATCH START requires a string or parameter");
            if (!self.ddlWord("RETURN")) return self.fail(error.InvalidSqlSyntax, "MATCH requires RETURN");
            var columns: std.ArrayList(ast.Projection) = .empty;
            while (true) {
                try self.node();
                try columns.append(self.alloc, try self.parseProjection(true));
                if (!self.take(.comma)) break;
            }
            const graph = try self.alloc.create(ast.Graph);
            graph.* = .{ .index = index, .start = start, .aliases = try aliases.toOwnedSlice(self.alloc), .edge_types = try types.toOwnedSlice(self.alloc) };
            const source = try self.relationNode(.{ .table = .{ .name = table_name, .graph_search = graph } });
            return self.selectFinish(.{ .source = source, .columns = try columns.toOwnedSlice(self.alloc) });
        }

        fn relationNode(self: *Parser, relation_value: ast.Relation) Error!*const ast.Relation {
            try self.node();
            const result = try self.alloc.create(ast.Relation);
            result.* = relation_value;
            return result;
        }

        fn sourceAlias(self: *Parser) Error!?[]const u8 {
            if (self.keyword(.as)) return try self.identifier();
            if (!self.peek(.identifier)) return null;
            const next = self.tokens[self.pos];
            // MATCHED has grammar significance only after WHEN [NOT] in
            // MERGE. Existing unquoted relation aliases can use it.
            if (next.keyword == null or next.owned or next.isKeyword(.matched)) return try self.identifier();
            return null;
        }

        fn seriesSelect(self: *Parser, values: [3]*const ast.Scalar, source: ?*const ast.Relation) Error!*const ast.Select {
            const zero = try self.scalarNode(.{ .literal = .{ .integer = 0 } });
            const positive = try self.scalarNode(.{ .binary = .{ .op = .gt, .left = values[2], .right = zero } });
            const negative = try self.scalarNode(.{ .binary = .{ .op = .lt, .left = values[2], .right = zero } });
            const below = try self.scalarNode(.{ .binary = .{ .op = .lte, .left = values[0], .right = values[1] } });
            const above = try self.scalarNode(.{ .binary = .{ .op = .gte, .left = values[0], .right = values[1] } });
            const ascending = try self.scalarNode(.{ .binary = .{ .op = .@"and", .left = positive, .right = below } });
            const descending = try self.scalarNode(.{ .binary = .{ .op = .@"and", .left = negative, .right = above } });
            const bound = try self.scalarNode(.{ .binary = .{ .op = .@"or", .left = ascending, .right = descending } });
            try self.checkScalarDepth(bound, 0);
            const columns = try self.alloc.alloc(ast.Projection, values.len);
            for (columns, values) |*column, expression| column.* = .{ .expression = expression };
            const result = try self.alloc.create(ast.Select);
            result.* = .{ .columns = columns, .source = source, .predicate = try self.predicateNode(.{ .scalar = bound }) };
            return result;
        }

        fn integerSeries(self: *Parser, lateral: bool) Error!*const ast.Relation {
            const start = try self.scalar(0, 0);
            try self.expect(.comma);
            const stop = try self.scalar(0, 0);
            const step = if (self.take(.comma)) try self.scalar(0, 0) else try self.scalarNode(.{ .literal = .{ .integer = 1 } });
            try self.expect(.rparen);
            const alias = (try self.sourceAlias()) orelse "generate_series";
            const label = if (self.take(.lparen)) blk: {
                const name_value = try self.identifier();
                try self.expect(.rparen);
                break :blk name_value;
            } else alias;

            return self.seriesRelation(start, stop, step, alias, label, lateral);
        }

        fn seriesRelation(self: *Parser, start: *const ast.Scalar, stop: *const ast.Scalar, step: *const ast.Scalar, alias: []const u8, label: []const u8, lateral: bool) Error!*const ast.Relation {
            const columns: []const []const u8 = &.{ "$series_value", "$series_stop", "$series_step" };
            const relation_value = try self.relationNode(.{ .table = .{ .name = .{ .table = "$integer_series" } } });
            var inputs: [3]*const ast.Scalar = undefined;
            for (&inputs, [_]*const ast.Scalar{ start, stop, step }) |*input, arg| {
                input.* = try self.scalarNode(.{ .cast = .{ .operand = arg, .type = .integer, .element_type = .int64 } });
            }
            inputs[2] = try self.scalarNode(.{ .call = .{ .name = "$series_step", .args = try self.alloc.dupe(*const ast.Scalar, &inputs) } });
            var seed_values: [3]*const ast.Scalar = undefined;
            var current: [3]*const ast.Scalar = undefined;
            for (&seed_values, &current, columns, inputs) |*seed_value, *cell, column, input| {
                seed_value.* = try self.scalarNode(.{ .cast = .{ .operand = input, .type = .number, .element_type = .numeric } });
                cell.* = try self.scalarNode(.{ .column = column });
            }
            // Exact arithmetic allows the terminating candidate to exceed bigint
            // without overflow. Only candidates within the bigint bounds emit.
            const next = try self.scalarNode(.{ .binary = .{ .op = .add, .left = current[0], .right = current[2] } });
            const recursive = try self.alloc.create(ast.Select);
            recursive.* = .{ .set_operation = .{
                .kind = .@"union",
                .all = true,
                .left = try self.seriesSelect(seed_values, null),
                .right = try self.seriesSelect(.{ next, current[1], current[2] }, relation_value),
            } };
            const query = try self.alloc.create(ast.Select);
            const output = try self.scalarNode(.{ .cast = .{ .operand = current[0], .type = .integer, .element_type = .int64 } });
            query.* = .{
                .source = relation_value,
                .columns = try self.alloc.dupe(ast.Projection, &.{.{ .alias = label, .expression = output }}),
                .ctes = try self.alloc.dupe(ast.Cte, &.{.{ .name = "$integer_series", .columns = columns, .query = recursive, .recursive = true }}),
            };
            return self.relationNode(.{ .derived = .{ .query = query, .alias = alias, .lateral = lateral } });
        }

        fn relationAtom(self: *Parser) Error!*const ast.Relation {
            const lateral = self.keyword(.lateral);
            if (self.take(.lparen)) {
                self.relation_depth += 1;
                defer self.relation_depth -= 1;
                if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL relation nesting limit exceeded");
                const statement_value = try self.statement();
                if (statement_value != .select) return self.fail(error.InvalidSqlSyntax, "derived relation requires SELECT");
                try self.expect(.rparen);
                const alias = try self.sourceAlias() orelse return self.fail(error.InvalidSqlSyntax, "derived relation requires an alias");
                var names: std.ArrayList([]const u8) = .empty;
                if (self.take(.lparen)) {
                    while (true) {
                        try self.node();
                        try names.append(self.alloc, try self.identifier());
                        if (!self.take(.comma)) break;
                    }
                    try self.expect(.rparen);
                }
                const query = try self.alloc.create(ast.Select);
                query.* = statement_value.select;
                return self.relationNode(.{ .derived = .{ .query = query, .alias = alias, .columns = try names.toOwnedSlice(self.alloc), .lateral = lateral } });
            }
            const name_value = try self.tableReferenceName();
            if (name_value.database == null and (name_value.namespace == null or std.mem.eql(u8, name_value.namespace.?, "pg_catalog")) and std.mem.eql(u8, name_value.table, "jsonb_to_record") and self.take(.lparen)) {
                var input = try self.scalar(0, 0);
                try self.expect(.rparen);
                // Only unknown literals acquire the function's JSONB input type.
                // A typed TEXT/integer argument must not become an implicit cast.
                if (input.* == .literal and input.literal == .string)
                    input = try self.scalarNode(.{ .cast = .{ .operand = input, .type = .json, .element_type = .jsonb } });
                const alias = try self.sourceAlias() orelse "jsonb_to_record";
                try self.expect(.lparen);
                var output: std.ArrayList(ast.Projection) = .empty;
                const document = try self.scalarNode(.{ .column = "$record_input\x00$document" });
                while (true) {
                    if (output.items.len == 1024) return self.fail(error.SqlLimitExceeded, "JSON record has too many columns");
                    const column = try self.identifier();
                    for (output.items) |prior| if (std.mem.eql(u8, prior.alias.?, column)) return self.fail(error.DuplicateSqlColumn, "JSON record column names must be unique");
                    const kind = try self.castType();
                    const hint = try self.scalarNode(.{ .cast = .{ .operand = try self.scalarNode(.{ .literal = .null }), .type = kind.type, .element_type = kind.element_type, .numeric_modifier = kind.numeric_modifier, .temporal_kind = kind.temporal_kind } });
                    const args = try self.alloc.dupe(*const ast.Scalar, &.{ document, try self.scalarNode(.{ .literal = .{ .string = column } }), hint });
                    try output.append(self.alloc, .{ .alias = column, .expression = try self.scalarNode(.{ .call = .{ .name = "$record_field", .args = args } }) });
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
                const producer = try self.alloc.create(ast.Select);
                producer.* = .{ .columns = try self.alloc.dupe(ast.Projection, &.{.{ .alias = "$document", .expression = input }}) };
                const query = try self.alloc.create(ast.Select);
                const valid = try self.scalarNode(.{ .call = .{ .name = "$record_validate", .args = try self.alloc.dupe(*const ast.Scalar, &.{document}) } });
                const validation = try self.alloc.create(ast.Predicate);
                validation.* = .{ .scalar = valid };
                query.* = .{
                    .source = try self.relationNode(.{ .derived = .{ .query = producer, .alias = "$record_input", .lateral = true } }),
                    .columns = try output.toOwnedSlice(self.alloc),
                    // Validate even when the consumer only counts rows. This is
                    // a table function, not a discardable SELECT-list cast.
                    .predicate = validation,
                };
                // A table function constructs every declared field, including
                // invalid fields discarded by COUNT(*) or an outer projection.
                // Reuse the complete-row materialization boundary so conversion
                // happens once, not once for validation and again for projection.
                const materialized = try self.alloc.create(ast.Select);
                materialized.* = .{
                    .source = try self.relationNode(.{ .table = .{ .name = .{ .table = "$record_output\x00" } } }),
                    // The required (name type, ...) declaration above fixes the
                    // output list. A caller's wildcard still binds outside it.
                    .forward_bound_outputs = true,
                    .ctes = try self.alloc.dupe(ast.Cte, &.{.{
                        .name = "$record_output\x00",
                        .query = query,
                        .materialization = .materialized,
                        .construct_all_fields = true,
                    }}),
                };
                return self.relationNode(.{ .derived = .{ .query = materialized, .alias = alias, .lateral = true } });
            }
            const armor_headers = std.mem.eql(u8, name_value.table, "pgp_armor_headers");
            if (name_value.database == null and (name_value.namespace == null or std.mem.eql(u8, name_value.namespace.?, "pg_catalog")) and (armor_headers or std.mem.eql(u8, name_value.table, "unnest")) and self.take(.lparen)) {
                var args: std.ArrayList(*const ast.Scalar) = .empty;
                // Parse extension calls even when no overload will match. The
                // binder owns the signature and namespace diagnostic.
                if (!armor_headers or !self.peek(.rparen)) {
                    while (true) {
                        try args.append(self.alloc, try self.scalar(0, 0));
                        if (!self.take(.comma)) break;
                    }
                }
                try self.expect(.rparen);
                const ordinality = if (self.keyword(.with)) blk: {
                    if (!self.ddlWord("ordinality")) return self.fail(error.InvalidSqlSyntax, "expected WITH ORDINALITY");
                    break :blk true;
                } else false;
                const alias = try self.sourceAlias();
                var columns: std.ArrayList([]const u8) = .empty;
                if (alias != null and self.take(.lparen)) {
                    while (true) {
                        try columns.append(self.alloc, try self.identifier());
                        if (!self.take(.comma)) break;
                    }
                    try self.expect(.rparen);
                }
                return self.relationNode(.{ .unnest = .{ .armor_headers = armor_headers, .args = try args.toOwnedSlice(self.alloc), .alias = alias orelse if (armor_headers) "pgp_armor_headers" else null, .columns = try columns.toOwnedSlice(self.alloc), .ordinality = ordinality, .qualified = name_value.namespace != null } });
            }
            if (name_value.database == null and (name_value.namespace == null or std.mem.eql(u8, name_value.namespace.?, "pg_catalog")) and std.mem.eql(u8, name_value.table, "generate_series") and self.take(.lparen))
                return self.integerSeries(lateral);
            if (lateral) return self.fail(error.InvalidSqlSyntax, "LATERAL requires a derived query");
            if (name_value.database == null and name_value.namespace == null and std.mem.eql(u8, name_value.table, "graph_table") and self.take(.lparen)) {
                const graph_name = try self.tableReferenceName();
                try self.expectKeyword(.match);
                const pattern_start = self.pos;
                var nesting: usize = 0;
                while (self.pos < self.tokens.len) : (self.pos += 1) {
                    const t = self.tokens[self.pos];
                    if (nesting == 0 and t.kind == .identifier and !t.owned and std.ascii.eqlIgnoreCase(t.text, "COLUMNS")) break;
                    if (t.kind == .lparen) nesting += 1;
                    if (t.kind == .rparen) {
                        if (nesting == 0) return self.fail(error.InvalidSqlSyntax, "GRAPH_TABLE requires COLUMNS");
                        nesting -= 1;
                    }
                }
                const pattern_end = self.pos;
                if (self.pos == self.tokens.len) return self.fail(error.InvalidSqlSyntax, "GRAPH_TABLE requires COLUMNS");
                self.pos += 1;
                try self.expect(.lparen);
                const columns_start = self.pos;
                nesting = 1;
                while (self.pos < self.tokens.len) : (self.pos += 1) {
                    const t = self.tokens[self.pos];
                    if (t.kind == .lparen) nesting += 1;
                    if (t.kind == .rparen) {
                        nesting -= 1;
                        if (nesting == 0) break;
                    }
                }
                const columns_end = self.pos;
                try self.expect(.rparen);
                try self.expect(.rparen);
                const graph = try self.alloc.create(ast.GraphTable);
                var graph_diagnostic: Dialect.cypher.compiler.Diagnostic = .{};
                graph.* = Dialect.graph_table.lower(self.alloc, graph_name, self.tokens[pattern_start..pattern_end], self.tokens[columns_start..columns_end], &graph_diagnostic) catch |err| {
                    if (err == error.OutOfMemory) return error.OutOfMemory;
                    return self.fail(error.InvalidSqlSyntax, if (graph_diagnostic.message.len != 0) graph_diagnostic.message else "invalid GRAPH_TABLE pattern or columns");
                };
                for (graph.parameters) |parameter| {
                    const index = std.fmt.parseInt(u32, parameter, 10) catch return self.fail(error.InvalidSqlParameter, "GRAPH_TABLE requires SQL positional parameters");
                    if (index == 0 or index > self.limits.max_parameters) return self.fail(error.InvalidSqlParameter, "GRAPH_TABLE parameter exceeds configured bound");
                    self.parameter_count = @max(self.parameter_count, index);
                }
                return self.relationNode(.{ .table = .{ .name = graph_name, .graph = graph, .alias = (try self.sourceAlias()) orelse "graph_table" } });
            }
            if (lateral) return self.fail(error.InvalidSqlSyntax, "LATERAL requires a derived query or table function");
            if (name_value.database == null and name_value.namespace == null and std.ascii.eqlIgnoreCase(name_value.table, "antfly_search") and self.take(.lparen)) {
                const table_value = try self.value();
                if (table_value != .string or table_value.string.len == 0) return self.fail(error.InvalidSqlSyntax, "antfly_search requires a literal table name");
                try self.expect(.comma);
                const request = try self.value();
                if (request != .string and request != .parameter) return self.fail(error.InvalidSqlSyntax, "antfly_search requires query text or a text parameter");
                const limit = if (self.take(.comma)) limit: {
                    if (self.keyword(.limit)) {
                        try self.expect(.eq);
                        try self.expect(.gt);
                    }
                    break :limit try self.value();
                } else null;
                try self.expect(.rparen);
                const search = try self.alloc.create(ast.Search);
                search.* = .{ .request = request, .limit = limit };
                return self.relationNode(.{ .table = .{ .name = .{ .table = table_value.string }, .search = search, .alias = (try self.sourceAlias()) orelse "antfly_search" } });
            }
            if (name_value.database == null and name_value.namespace != null and std.mem.eql(u8, name_value.namespace.?, "antfly") and std.mem.eql(u8, name_value.table, "graph_match") and self.take(.lparen)) {
                return self.graphTableFunction();
            }
            return self.relationNode(.{ .table = .{ .name = name_value, .alias = try self.sourceAlias() } });
        }

        // Native pattern literals are not SQL identifiers: graph edge labels and
        // bindings retain their case, including words that SQL reserves.
        fn nativeGraphIdentifier(self: *Parser) Error![]const u8 {
            if (!self.peek(.identifier)) return self.fail(error.InvalidSqlSyntax, "expected native graph identifier");
            const item = self.tokens[self.pos];
            if (std.mem.indexOfScalar(u8, item.text, 0) != null) return self.fail(error.InvalidSqlSyntax, "graph identifiers cannot contain NUL bytes");
            self.pos += 1;
            return self.alloc.dupe(u8, item.text);
        }

        fn graphTableFunction(self: *Parser) Error!*const ast.Relation {
            var arguments: [5]?ast.Value = @splat(null);
            while (true) {
                const slot: usize = if (self.ddlWord("table_name")) 0 else if (self.ddlWord("index")) 1 else if (self.ddlWord("start")) 2 else if (self.ddlWord("pattern")) 3 else if (self.ddlWord("return")) 4 else return self.fail(error.InvalidSqlSyntax, "unknown graph_match argument");
                if (arguments[slot] != null) return self.fail(error.InvalidSqlSyntax, "duplicate graph_match argument");
                try self.expect(.eq);
                try self.expect(.gt);
                const argument_value = try self.value();
                if (argument_value != .string and !(slot == 2 and argument_value == .parameter)) return self.fail(error.InvalidSqlSyntax, "graph_match requires text arguments");
                if (argument_value == .string and argument_value.string.len == 0) return self.fail(error.InvalidSqlSyntax, "graph_match arguments cannot be empty");
                arguments[slot] = argument_value;
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            for (arguments) |argument| if (argument == null) return self.fail(error.InvalidSqlSyntax, "graph_match requires table_name, index, start, pattern and return");
            const pattern = arguments[3].?.string;
            const tokenized = lexer.tokenizeBoundedDiagnosticControlledAlloc(self.alloc, pattern, self.limits.max_tokens, self.control) catch |err| switch (err) {
                error.Canceled, error.QueryCanceled, error.OutOfMemory => |e| return e,
                else => return error.InvalidSqlSyntax,
            };
            const pattern_tokens = switch (tokenized) {
                .tokens => |tokens| tokens.items,
                .diagnostic => return self.fail(error.InvalidSqlSyntax, "invalid graph_match pattern"),
            };
            var parser: Parser = .{ .alloc = self.alloc, .tokens = pattern_tokens, .source = pattern, .limits = self.limits, .diagnostic = self.diagnostic, .control = self.control };
            var aliases: std.ArrayList([]const u8) = .empty;
            var edges: std.ArrayList([]const u8) = .empty;
            try parser.expect(.lparen);
            try aliases.append(self.alloc, try parser.nativeGraphIdentifier());
            try parser.expect(.rparen);
            while (parser.take(.minus)) {
                try self.node();
                if (edges.items.len >= 63) return self.fail(error.SqlLimitExceeded, "graph pattern has too many edges");
                try parser.expect(.lbracket);
                try parser.expect(.colon);
                try edges.append(self.alloc, try parser.nativeGraphIdentifier());
                try parser.expect(.rbracket);
                try parser.expect(.arrow_json);
                try parser.expect(.lparen);
                const alias = try parser.nativeGraphIdentifier();
                for (aliases.items) |prior| if (std.mem.eql(u8, prior, alias)) return self.fail(error.UnsupportedSqlShape, "linear MATCH aliases must be distinct");
                try aliases.append(self.alloc, alias);
                try parser.expect(.rparen);
            }
            if (edges.items.len == 0 or parser.pos != pattern_tokens.len) return self.fail(error.InvalidSqlSyntax, "graph_match requires a complete outgoing linear pattern");
            const hit_alias = arguments[4].?.string;
            _ = for (aliases.items) |alias| {
                if (std.mem.eql(u8, alias, hit_alias)) break alias;
            } else return self.fail(error.InvalidSqlSyntax, "graph_match return binding is absent from its pattern");
            const graph = try self.alloc.create(ast.Graph);
            graph.* = .{ .index = arguments[1].?.string, .start = arguments[2].?, .aliases = try aliases.toOwnedSlice(self.alloc), .edge_types = try edges.toOwnedSlice(self.alloc), .hit_alias = hit_alias };
            return self.relationNode(.{ .table = .{ .name = .{ .table = arguments[0].?.string }, .graph_search = graph, .alias = (try self.sourceAlias()) orelse "graph_match" } });
        }

        fn relation(self: *Parser) Error!*const ast.Relation {
            return self.relationTail(try self.relationAtom());
        }

        fn relationTail(self: *Parser, first: *const ast.Relation) Error!*const ast.Relation {
            var left = first;
            var depth: usize = 1;
            while (true) {
                var kind: ast.JoinKind = .inner;
                const natural = self.keyword(.natural);
                if (self.take(.comma)) kind = .cross else if (self.keyword(.join)) {} else {
                    if (self.keyword(.inner)) kind = .inner else if (self.keyword(.left)) kind = .left else if (self.keyword(.right)) kind = .right else if (self.keyword(.full)) kind = .full else if (self.keyword(.cross)) kind = .cross else {
                        if (natural) return self.fail(error.InvalidSqlSyntax, "NATURAL requires JOIN");
                        break;
                    }
                    _ = self.keyword(.outer);
                    try self.expectKeyword(.join);
                }
                if (natural and kind == .cross) return self.fail(error.InvalidSqlSyntax, "NATURAL CROSS JOIN is not allowed");
                depth += 1;
                if (depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL join nesting limit exceeded");
                const right = try self.relationAtom();
                var keys: @FieldType(@FieldType(ast.Relation, "join"), "keys") = if (natural) .natural else .none;
                var using_alias: ?[]const u8 = null;
                const condition = if (kind == .cross or natural) null else if (self.keyword(.using)) blk: {
                    try self.expect(.lparen);
                    var names: std.ArrayList([]const u8) = .empty;
                    while (true) {
                        try names.append(self.alloc, try self.identifier());
                        if (!self.take(.comma)) break;
                    }
                    try self.expect(.rparen);
                    keys = .{ .using = try names.toOwnedSlice(self.alloc) };
                    if (self.keyword(.as)) using_alias = try self.identifier();
                    break :blk null;
                } else blk: {
                    try self.expectKeyword(.on);
                    break :blk try self.scalar(0, 0);
                };
                left = try self.relationNode(.{ .join = .{ .kind = kind, .left = left, .right = right, .condition = condition, .keys = keys, .using_alias = using_alias } });
            }
            return left;
        }

        fn rowBound(self: *Parser) Error!ast.Value {
            const result = try self.value();
            switch (result) {
                .integer => {},
                .parameter, .null => {},
                else => return self.fail(error.InvalidSqlSyntax, "row bound must be an integer, NULL or parameter"),
            }
            return result;
        }

        fn insert(self: *Parser) Error!ast.Insert {
            try self.expectKeyword(.into);
            const table = try self.tableReferenceName();
            const alias = if (self.keyword(.as)) try self.identifier() else null;
            if (self.keyword(.default)) {
                try self.expectKeyword(.values);
                const rows = try self.alloc.alloc([]const ast.Value, 1);
                rows[0] = &.{};
                return .{ .table = table, .alias = alias, .columns = &.{}, .rows = rows, .conflict = try self.conflict(), .returning = try self.returning() };
            }
            const implicit_columns = !self.take(.lparen);
            var columns = std.ArrayList([]const u8).empty;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            if (!implicit_columns) {
                while (true) {
                    try self.node();
                    const column = try self.assignmentField();
                    const entry = try seen.getOrPut(self.alloc, column);
                    if (entry.found_existing) return self.fail(error.DuplicateSqlColumn, "duplicate INSERT column");
                    try columns.append(self.alloc, column);
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
            }
            var overriding: @FieldType(ast.Insert, "overriding") = .none;
            if (self.keyword(.overriding)) {
                overriding = if (self.keyword(.system)) .system else if (self.keyword(.user)) .user else return self.fail(error.InvalidSqlSyntax, "expected SYSTEM or USER after OVERRIDING");
                try self.expectKeyword(.value);
            }
            if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.select) or self.tokens[self.pos].isKeyword(.with))) {
                const source = try self.alloc.create(ast.Select);
                const statement_ = try self.statement();
                if (statement_ != .select) return self.fail(error.InvalidSqlSyntax, "INSERT source must be SELECT");
                source.* = statement_.select;
                var conflict_clause = try self.conflict();
                if (conflict_clause) |*clause| {
                    const captures = try self.conflictCaptures(clause);
                    if (captures.len != 0) {
                        if (source.columns.len == 0 or source.set_operation != null or source.values_arms.len != 0) return self.fail(error.UnsupportedSqlShape, "conflict assignment subquery requires an explicit INSERT source projection");
                        const projected = try self.alloc.alloc(ast.Projection, source.columns.len + captures.len);
                        @memcpy(projected[0..source.columns.len], source.columns);
                        for (captures, projected[source.columns.len..], 0..) |expression, *projection, ordinal| {
                            projection.* = .{ .alias = try std.fmt.allocPrint(self.alloc, "$conflict_capture_{d}", .{ordinal}), .expression = expression };
                        }
                        source.columns = projected;
                    }
                }
                return .{ .implicit_columns = implicit_columns, .overriding = overriding, .table = table, .alias = alias, .columns = try columns.toOwnedSlice(self.alloc), .source = source, .conflict = conflict_clause, .returning = try self.returning() };
            }
            try self.expectKeyword(.values);
            var rows = std.ArrayList([]const ast.Value).empty;
            var expressions = std.ArrayList([]const ?*const ast.Scalar).empty;
            var defaults = std.ArrayList([]const bool).empty;
            while (true) {
                if (rows.items.len >= self.limits.max_insert_rows) return self.fail(error.SqlLimitExceeded, "INSERT row budget exceeded");
                try self.expect(.lparen);
                var row = std.ArrayList(ast.Value).empty;
                var row_expressions = std.ArrayList(?*const ast.Scalar).empty;
                var row_defaults = std.ArrayList(bool).empty;
                while (true) {
                    if (self.keyword(.default)) {
                        try self.node();
                        try row.append(self.alloc, .null);
                        try row_expressions.append(self.alloc, null);
                        try row_defaults.append(self.alloc, true);
                    } else {
                        const expression = try self.scalar(0, 0);
                        try self.checkScalarDepth(expression, 0);
                        try row.append(self.alloc, if (expression.* == .literal) expression.literal else .null);
                        try row_expressions.append(self.alloc, if (expression.* == .literal) null else expression);
                        try row_defaults.append(self.alloc, false);
                    }
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
                if (implicit_columns and rows.items.len == 0) for (0..row.items.len) |ordinal| {
                    // These private labels only give lowered VALUES a fixed width.
                    // Binding replaces the target names from the schema; source
                    // outputs are consumed by ordinal, never by these labels.
                    try columns.append(self.alloc, try std.fmt.allocPrint(self.alloc, "$insert_value_{d}", .{ordinal}));
                };
                if (row.items.len != columns.items.len) return self.fail(error.InvalidSqlSyntax, "INSERT values count does not match columns");
                try rows.append(self.alloc, try row.toOwnedSlice(self.alloc));
                try expressions.append(self.alloc, try row_expressions.toOwnedSlice(self.alloc));
                try defaults.append(self.alloc, try row_defaults.toOwnedSlice(self.alloc));
                if (!self.take(.comma)) break;
            }
            const names = try columns.toOwnedSlice(self.alloc);
            const values = try rows.toOwnedSlice(self.alloc);
            const cells = try expressions.toOwnedSlice(self.alloc);
            const default_cells = try defaults.toOwnedSlice(self.alloc);
            var conflict_clause = try self.conflict();
            const returning_columns = try self.returning();
            const captures = if (conflict_clause) |*clause| try self.conflictCaptures(clause) else &.{};
            var contains_subquery = false;
            for (cells) |row| for (row) |cell| if (cell) |expression| {
                contains_subquery = contains_subquery or Dialect.subquery_lowering.has(expression);
            };
            if (!contains_subquery and captures.len == 0) return .{ .implicit_columns = implicit_columns, .overriding = overriding, .table = table, .alias = alias, .columns = names, .rows = values, .expressions = cells, .defaults = default_cells, .conflict = conflict_clause, .returning = returning_columns };

            // VALUES with scalar subqueries is one source relation, not a collection
            // of independent expression evaluations. Keep source arms flat and in
            // input order; binding infers their shared output types as one unit.
            // INSERT ... SELECT then captures every source before preparing any
            // target image, including when the source reads the target itself.
            var arms: std.ArrayList(*const ast.Select) = .empty;
            for (values, cells) |row, row_cells| {
                const projections = try self.alloc.alloc(ast.Projection, names.len + captures.len);
                for (names, row, row_cells, projections[0..names.len]) |column_name, literal_value, expression, *projection| {
                    const scalar_value = expression orelse blk: {
                        const literal = try self.scalarNode(.{ .literal = literal_value });
                        break :blk literal;
                    };
                    projection.* = .{ .alias = column_name, .expression = scalar_value };
                }
                for (captures, projections[names.len..], 0..) |expression, *projection, ordinal| {
                    projection.* = .{ .alias = try std.fmt.allocPrint(self.alloc, "$conflict_capture_{d}", .{ordinal}), .expression = expression };
                }
                const leaf = try self.alloc.create(ast.Select);
                leaf.* = .{ .columns = projections, .generated_values = true };
                try arms.append(self.alloc, leaf);
            }
            const source = try self.alloc.create(ast.Select);
            source.* = .{ .values_arms = try arms.toOwnedSlice(self.alloc), .generated_values = true };
            return .{ .implicit_columns = implicit_columns, .overriding = overriding, .table = table, .alias = alias, .columns = names, .source = source, .values_source_rows = values, .defaults = default_cells, .conflict = conflict_clause, .returning = returning_columns };
        }

        fn conflictCaptures(self: *Parser, clause: *ast.Conflict) Error![]const *const ast.Scalar {
            const assignments = try self.alloc.dupe(ast.Assignment, clause.assignments);
            for (assignments) |*assignment| {
                const expression = assignment.expression orelse continue;
                if (!Dialect.subquery_lowering.has(expression)) continue;
                // Direct scalar expressions are demand-masked by conflict owner
                // and DO UPDATE WHERE. Nested CASE/COALESCE branches need their
                // own row mask and remain unsupported until that vector operator
                // is bound. Never hoist either shape into the INSERT source.
                if (expression.* != .call or expression.call.subquery == null or !std.mem.eql(u8, expression.call.name, "$scalar") or expression.call.args.len != 0)
                    return self.fail(error.UnsupportedSqlShape, "conflict assignment subquery requires post-owner masked Apply");
                assignment.deferred_scalar = true;
                clause.deferred_count += 1;
            }
            clause.assignments = assignments;
            return &.{};
        }

        fn conflict(self: *Parser) Error!?ast.Conflict {
            if (!self.keyword(.on)) return null;
            try self.expectKeyword(.conflict);
            var columns: std.ArrayList([]const u8) = .empty;
            var expressions: std.ArrayList(*const ast.Scalar) = .empty;
            const constraint_name = if (self.keyword(.on)) name: {
                try self.expectKeyword(.constraint);
                break :name try self.identifier();
            } else null;
            if (self.take(.lparen)) {
                if (constraint_name != null) return self.fail(error.InvalidSqlSyntax, "named conflict target cannot include inferred keys");
                while (true) {
                    try self.node();
                    const expression = try self.scalar(0, 0);
                    if (expression.* == .column) try columns.append(self.alloc, expression.column) else try expressions.append(self.alloc, expression);
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
            }
            const arbiter_predicate = if (self.keyword(.where)) try self.scalar(0, 0) else null;
            if (constraint_name != null and arbiter_predicate != null) return self.fail(error.InvalidSqlSyntax, "named conflict target cannot include an inference predicate");
            if (arbiter_predicate != null and columns.items.len + expressions.items.len == 0) return self.fail(error.UnsupportedSqlShape, "partial conflict inference requires an explicit target");
            try self.expectKeyword(.do);
            if (self.keyword(.nothing)) return .{ .columns = try columns.toOwnedSlice(self.alloc), .constraint_name = constraint_name, .expressions = try expressions.toOwnedSlice(self.alloc), .arbiter_predicate = arbiter_predicate };
            if (constraint_name == null and columns.items.len + expressions.items.len == 0) return self.fail(error.UnsupportedSqlShape, "ON CONFLICT DO UPDATE requires an explicit conflict target");
            try self.expectKeyword(.update);
            try self.expectKeyword(.set);
            var assignments: std.ArrayList(ast.Assignment) = .empty;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            while (true) {
                const tuple = self.take(.lparen);
                try self.node();
                const first = try self.assignmentField();
                if ((try seen.getOrPut(self.alloc, first)).found_existing) return self.fail(error.DuplicateSqlAssignment, "duplicate conflict assignment");
                const targets: []const []const u8 = if (tuple) columns: {
                    var names: std.ArrayList([]const u8) = .empty;
                    try names.append(self.alloc, first);
                    while (self.take(.comma)) {
                        try self.node();
                        const column = try self.assignmentField();
                        if ((try seen.getOrPut(self.alloc, column)).found_existing) return self.fail(error.DuplicateSqlAssignment, "duplicate conflict assignment");
                        try names.append(self.alloc, column);
                    }
                    try self.expect(.rparen);
                    break :columns names.items;
                } else &.{first};
                try self.expect(.eq);
                try self.assignmentValues(targets, tuple, &assignments, true);
                if (!self.take(.comma)) break;
            }
            const filter = if (self.keyword(.where)) try self.scalar(0, 0) else null;
            if (filter) |expression| try self.checkScalarDepth(expression, 0);
            return .{ .columns = try columns.toOwnedSlice(self.alloc), .constraint_name = constraint_name, .expressions = try expressions.toOwnedSlice(self.alloc), .arbiter_predicate = arbiter_predicate, .assignments = try assignments.toOwnedSlice(self.alloc), .predicate = filter };
        }

        fn assignmentValues(self: *Parser, targets: []const []const u8, tuple: bool, assignments: *std.ArrayList(ast.Assignment), comptime literal_expression: bool) Error!void {
            if (tuple) {
                _ = self.keyword(.row);
                try self.expect(.lparen);
                if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.select) or self.tokens[self.pos].isKeyword(.with))) {
                    try self.rowSubqueryAssignments(targets, assignments);
                    return;
                }
                for (targets, 0..) |column, i| {
                    if (i != 0) try self.expect(.comma);
                    if (self.keyword(.default)) {
                        try assignments.append(self.alloc, .{ .field = column, .use_default = true });
                        continue;
                    }
                    const expression = try self.scalar(0, 0);
                    try self.checkScalarDepth(expression, 0);
                    try assignments.append(self.alloc, if (!literal_expression and expression.* == .literal) .{ .field = column, .value = expression.literal } else .{ .field = column, .expression = expression });
                }
                if (!self.take(.rparen)) return self.fail(error.InvalidSqlSyntax, "row assignment value count does not match targets");
            } else {
                if (self.keyword(.default)) {
                    try assignments.append(self.alloc, .{ .field = targets[0], .use_default = true });
                } else {
                    const expression = try self.scalar(0, 0);
                    try self.checkScalarDepth(expression, 0);
                    try assignments.append(self.alloc, if (!literal_expression and expression.* == .literal) .{ .field = targets[0], .value = expression.literal } else .{ .field = targets[0], .expression = expression });
                }
            }
        }

        fn update(self: *Parser) Error!ast.Update {
            const table = try self.tableReferenceName();
            const alias = try self.sourceAlias();
            const target = try self.relationNode(.{ .table = .{ .name = table, .alias = alias, .mutation_target = true, .mutation_document = true, .mutation_presence = true } });
            var source = try self.relationTail(target);
            try self.expectKeyword(.set);
            var assignments = std.ArrayList(ast.Assignment).empty;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            while (true) {
                const tuple = self.take(.lparen);
                var targets: std.ArrayList([]const u8) = .empty;
                while (true) {
                    try self.node();
                    const column = try self.assignmentField();
                    const entry = try seen.getOrPut(self.alloc, column);
                    if (entry.found_existing) return self.fail(error.DuplicateSqlAssignment, "duplicate UPDATE assignment");
                    try targets.append(self.alloc, column);
                    if (!tuple or !self.take(.comma)) break;
                }
                if (tuple) try self.expect(.rparen);
                try self.expect(.eq);
                try self.assignmentValues(targets.items, tuple, &assignments, false);
                if (!self.take(.comma)) break;
            }
            if (self.keyword(.from)) {
                if (source != target) return self.fail(error.InvalidSqlSyntax, "use either joined UPDATE or UPDATE FROM");
                source = try self.relationNode(.{ .join = .{ .kind = .cross, .left = target, .right = try self.relation() } });
            }
            return .{ .table = table, .alias = alias, .source = if (alias != null or source != target) source else null, .assignments = try assignments.toOwnedSlice(self.alloc), .predicate = try self.where(), .returning = try self.returning() };
        }

        fn delete(self: *Parser) Error!ast.Delete {
            try self.expectKeyword(.from);
            const table = try self.tableReferenceName();
            const alias = try self.sourceAlias();
            const target = try self.relationNode(.{ .table = .{ .name = table, .alias = alias, .mutation_target = true, .mutation_presence = true } });
            var source = try self.relationTail(target);
            if (self.keyword(.using)) {
                if (source != target) return self.fail(error.InvalidSqlSyntax, "use either joined DELETE or DELETE USING");
                source = try self.relationNode(.{ .join = .{ .kind = .cross, .left = target, .right = try self.relation() } });
            }
            return .{ .table = table, .alias = alias, .source = if (alias != null or source != target) source else null, .predicate = try self.where(), .returning = try self.returning() };
        }

        fn merge(self: *Parser) Error!ast.Merge {
            try self.expectKeyword(.into);
            const table = try self.tableReferenceName();
            const alias = try self.sourceAlias();
            try self.expectKeyword(.using);
            const source = try self.relation();
            try self.expectKeyword(.on);
            const condition = try self.scalar(0, 0);
            try self.checkScalarDepth(condition, 0);
            var arms: std.ArrayList(ast.Merge.Arm) = .empty;
            while (self.keyword(.when)) {
                if (arms.items.len >= 128) return self.fail(error.SqlLimitExceeded, "MERGE arm limit exceeded");
                const matched = !self.keyword(.not);
                try self.expectKeyword(.matched);
                const arm_filter = if (self.keyword(.@"and")) try self.scalar(0, 0) else null;
                if (arm_filter) |filter_expr| try self.checkScalarDepth(filter_expr, 0);
                try self.expectKeyword(.then);
                var action: ast.Merge.Arm.Action = undefined;
                if (self.keyword(.update)) {
                    if (!matched) return self.fail(error.InvalidSqlSyntax, "NOT MATCHED cannot UPDATE");
                    try self.expectKeyword(.set);
                    var assignments: std.ArrayList(ast.Assignment) = .empty;
                    var seen: std.StringHashMapUnmanaged(void) = .empty;
                    while (true) {
                        if (assignments.items.len >= 256) return self.fail(error.SqlLimitExceeded, "MERGE assignment limit exceeded");
                        try self.node();
                        const column = try self.assignmentField();
                        const entry = try seen.getOrPut(self.alloc, column);
                        if (entry.found_existing) return self.fail(error.DuplicateSqlAssignment, "duplicate MERGE assignment");
                        try self.expect(.eq);
                        if (self.keyword(.default)) {
                            try assignments.append(self.alloc, .{ .field = column, .use_default = true });
                            if (!self.take(.comma)) break;
                            continue;
                        }
                        const expression = try self.scalar(0, 0);
                        try self.checkScalarDepth(expression, 0);
                        try assignments.append(self.alloc, if (expression.* == .literal) .{ .field = column, .value = expression.literal } else .{ .field = column, .expression = expression });
                        if (!self.take(.comma)) break;
                    }
                    action = .{ .update = try assignments.toOwnedSlice(self.alloc) };
                } else if (self.keyword(.delete)) {
                    if (!matched) return self.fail(error.InvalidSqlSyntax, "NOT MATCHED cannot DELETE");
                    action = .delete;
                } else if (self.keyword(.insert)) {
                    if (matched) return self.fail(error.InvalidSqlSyntax, "MATCHED cannot INSERT");
                    try self.expect(.lparen);
                    var columns: std.ArrayList([]const u8) = .empty;
                    var seen: std.StringHashMapUnmanaged(void) = .empty;
                    while (true) {
                        if (columns.items.len >= 256) return self.fail(error.SqlLimitExceeded, "MERGE insert column limit exceeded");
                        const column_name = try self.assignmentField();
                        const entry = try seen.getOrPut(self.alloc, column_name);
                        if (entry.found_existing) return self.fail(error.DuplicateSqlColumn, "duplicate MERGE insert column");
                        try columns.append(self.alloc, column_name);
                        if (!self.take(.comma)) break;
                    }
                    try self.expect(.rparen);
                    try self.expectKeyword(.values);
                    try self.expect(.lparen);
                    var values: std.ArrayList(?*const ast.Scalar) = .empty;
                    while (true) {
                        if (values.items.len >= columns.items.len) return self.fail(error.InvalidSqlSyntax, "MERGE insert value count exceeds columns");
                        const expression = if (self.keyword(.default)) null else try self.scalar(0, 0);
                        if (expression) |expr| try self.checkScalarDepth(expr, 0);
                        try values.append(self.alloc, expression);
                        if (!self.take(.comma)) break;
                    }
                    try self.expect(.rparen);
                    if (values.items.len != columns.items.len) return self.fail(error.InvalidSqlSyntax, "MERGE insert value count differs from columns");
                    action = .{ .insert = .{ .columns = try columns.toOwnedSlice(self.alloc), .values = try values.toOwnedSlice(self.alloc) } };
                } else if (self.keyword(.do)) {
                    try self.expectKeyword(.nothing);
                    action = .nothing;
                } else return self.fail(error.InvalidSqlSyntax, "expected MERGE action");
                try arms.append(self.alloc, .{ .matched = matched, .predicate = arm_filter, .action = action });
            }
            if (arms.items.len == 0) return self.fail(error.InvalidSqlSyntax, "MERGE requires a WHEN arm");
            return .{ .table = table, .alias = alias, .source = source, .condition = condition, .arms = try arms.toOwnedSlice(self.alloc), .returning = try self.returning() };
        }

        fn returning(self: *Parser) Error!?[]const ast.Projection {
            if (!self.keyword(.returning)) return null;
            var columns: std.ArrayList(ast.Projection) = .empty;
            while (true) {
                try columns.append(self.alloc, try self.parseProjection(true));
                if (!self.take(.comma)) break;
            }
            if (columns.items.len == 1 and columns.items[0].wildcard and columns.items[0].field.len == 0) columns.clearRetainingCapacity();
            return try columns.toOwnedSlice(self.alloc);
        }

        fn parseProjection(self: *Parser, implicit_alias: bool) Error!ast.Projection {
            try self.node();
            if (self.take(.star)) return .{ .wildcard = true };
            if (self.peek(.identifier)) {
                var end = self.pos;
                var parts: usize = 0;
                while (end + 2 < self.tokens.len and self.tokens[end].kind == .identifier and self.tokens[end + 1].kind == .dot) {
                    parts += 1;
                    if (self.tokens[end + 2].kind == .star) {
                        if (parts > 3) return self.fail(error.InvalidSqlSyntax, "wildcard qualification has at most three identifiers");
                        var qualifier = try self.identifier();
                        while (self.pos < end + 1) {
                            try self.expect(.dot);
                            qualifier = try std.fmt.allocPrint(self.alloc, "{s}\x00{s}", .{ qualifier, try self.identifier() });
                        }
                        try self.expect(.dot);
                        try self.expect(.star);
                        return .{ .field = qualifier, .wildcard = true };
                    }
                    end += 2;
                }
            }
            const expression = try self.scalar(0, 0);
            try self.checkScalarDepth(expression, 0);
            const alias = if (self.keyword(.as)) try self.identifier() else if (implicit_alias and self.peek(.identifier) and (self.tokens[self.pos].owned or self.tokens[self.pos].keyword == null or token.keywordClass(self.tokens[self.pos].keyword.?) == .unreserved)) try self.identifier() else null;
            // Keep the original PostgreSQL function/CASE label before lowering
            // replaces expressions with internal columns or aggregate slots.
            const label = alias orelse projectionLabel(expression);
            return if (expression.* == .column) .{ .field = expression.column, .alias = alias } else .{ .expression = expression, .alias = label };
        }

        // Type casts preserve a named operand's PostgreSQL output label. Capture
        // it before relational lowering substitutes internal expression columns.
        fn projectionLabel(expression: *const ast.Scalar) ?[]const u8 {
            return switch (expression.*) {
                .call => |call| if (call.operator) "?column?" else if (std.mem.eql(u8, call.name, "$current_timestamp")) "current_timestamp" else if (std.mem.eql(u8, call.name, "$current_catalog")) "current_catalog" else if (std.mem.eql(u8, call.name, "$current_date")) "current_date" else if (std.mem.eql(u8, call.name, "$current_user")) "current_user" else if (std.mem.eql(u8, call.name, "$regex_operator")) "?column?" else if (std.mem.startsWith(u8, call.name, "$")) null else if (std.mem.lastIndexOfScalar(u8, call.name, 0)) |at| call.name[at + 1 ..] else call.name,
                .case_when => "case",
                .column => |column| if (std.mem.lastIndexOfScalar(u8, column, 0)) |at| column[at + 1 ..] else column,
                .cast => |cast| switch (cast.operand.*) {
                    .column, .call, .cast => projectionLabel(cast.operand),
                    else => null,
                },
                else => null,
            };
        }

        fn patternArray(self: *Parser, operand: *const ast.Scalar, input: *const ast.Scalar, every: bool, insensitive: bool, negated: bool) Error!*const ast.Scalar {
            const all_node = try self.scalarNode(.{ .literal = .{ .boolean = every } });
            const insensitive_node = try self.scalarNode(.{ .literal = .{ .boolean = insensitive } });
            const negated_node = try self.scalarNode(.{ .literal = .{ .boolean = negated } });
            return self.scalarNode(.{ .call = .{ .name = "$array_pattern_quantified", .args = try self.alloc.dupe(*const ast.Scalar, &.{ operand, input, all_node, insensitive_node, negated_node }) } });
        }

        const CastType = struct { named_type: ?ast.Name = null, type: ast.ColumnType, temporal_kind: ?Dialect.temporal.Kind = null, element_type: ?Dialect.arrays.ElementType = null, numeric_modifier: ?Dialect.sql_builtin_type.NumericModifier = null };

        fn numericModifier(self: *Parser) Error!?Dialect.sql_builtin_type.NumericModifier {
            if (!self.take(.lparen)) return null;
            var arguments: [2][]const u8 = undefined;
            var count: usize = 0;
            while (true) {
                const negative = self.take(.minus);
                if (negative and !self.peek(.number)) return self.fail(error.InvalidSqlSyntax, "expected numeric type modifier");
                const text = if (self.peek(.number) or self.peek(.string)) text: {
                    const current = self.tokens[self.pos];
                    self.pos += 1;
                    break :text current.text;
                } else if (self.peek(.identifier)) try self.identifier() else return self.fail(error.InvalidSqlSyntax, "expected numeric type modifier");
                if (count < arguments.len) arguments[count] = if (negative) try std.fmt.allocPrint(self.alloc, "-{s}", .{text}) else text;
                count += 1;
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            if (count == 0 or count > 2) return self.fail(error.SqlInvalidParameterValue, "NUMERIC requires precision and optional scale");
            const casts = Dialect.builtin_cast;
            const precision = casts.integerText(arguments[0], .int32) catch |err| return self.fail(if (err == error.SqlNumericOutOfRange) error.SqlNumericOutOfRange else error.SqlInvalidTextRepresentation, "invalid NUMERIC precision");
            const scale = if (count == 2) casts.integerText(arguments[1], .int32) catch |err| return self.fail(if (err == error.SqlNumericOutOfRange) error.SqlNumericOutOfRange else error.SqlInvalidTextRepresentation, "invalid NUMERIC scale") else 0;
            if (precision < 1 or precision > 1000 or scale < -1000 or scale > 1000) return self.fail(error.SqlInvalidParameterValue, "NUMERIC precision must be 1..1000 and scale -1000..1000");
            return .{ .precision = @intCast(precision), .scale = @intCast(scale) };
        }

        fn explicitCast(self: *Parser, operand: *const ast.Scalar) Error!*const ast.Scalar {
            const start = self.pos;
            const qualified = self.ddlWord("pg_catalog");
            if ((!qualified or self.take(.dot)) and self.ddlWord("regproc")) {
                // pg_type exposes input procedures by name. Resolve the same
                // known symbols here so clients can compare typinput to regproc.
                if (operand.* != .literal) return self.fail(error.UnsupportedSqlShape, "expected a literal input procedure name");
                if (operand.literal == .null) return self.scalarNode(.{ .cast = .{ .operand = operand, .type = .string } });
                if (operand.literal != .string) return self.fail(error.UnsupportedSqlShape, "expected a literal input procedure name");
                const spelling = operand.literal.string;
                const prefix = "pg_catalog.";
                const symbol = if (std.ascii.startsWithIgnoreCase(spelling, prefix)) spelling[prefix.len..] else spelling;
                inline for (std.meta.tags(PostgresInputProcedure)) |procedure| {
                    if (std.ascii.eqlIgnoreCase(symbol, @tagName(procedure))) return self.scalarNode(.{ .literal = .{ .string = @tagName(procedure) } });
                }
                return self.fail(error.SqlInvalidTextRepresentation, "unknown built-in input procedure");
            }
            self.pos = start;
            const class_qualified = self.ddlWord("pg_catalog");
            if ((!class_qualified or self.take(.dot)) and self.ddlWord("regclass")) {
                if (operand.* != .literal) return self.fail(error.UnsupportedSqlShape, "expected a literal catalog relation name");
                if (operand.literal == .null) return self.scalarNode(.{ .cast = .{ .operand = operand, .type = .integer } });
                if (operand.literal != .string) return self.fail(error.UnsupportedSqlShape, "expected a literal catalog relation name");
                const spelling = operand.literal.string;
                const prefix = "pg_catalog.";
                const symbol = if (std.ascii.startsWithIgnoreCase(spelling, prefix)) spelling[prefix.len..] else spelling;
                inline for (std.meta.tags(PostgresCatalogRelation)) |catalog_relation| {
                    if (std.ascii.eqlIgnoreCase(symbol, @tagName(catalog_relation))) return self.scalarNode(.{ .literal = .{ .integer = @backingInt(catalog_relation) } });
                }
                return self.fail(error.SqlInvalidTextRepresentation, "unknown PostgreSQL catalog relation");
            }
            self.pos = start;
            const xid_qualified = self.ddlWord("pg_catalog");
            if ((!xid_qualified or self.take(.dot)) and self.ddlWord("xid8")) {
                if (operand.* != .literal) return self.fail(error.UnsupportedSqlShape, "expected a literal xid8");
                if (operand.literal == .null) return self.scalarNode(.{ .cast = .{ .operand = operand, .type = .number, .element_type = .numeric } });
                const spelling = switch (operand.literal) {
                    .string => |value_| std.mem.trim(u8, value_, " \t\r\n"),
                    .numeric => |value_| value_,
                    .integer => |value_| try std.fmt.allocPrint(self.alloc, "{d}", .{value_}),
                    else => return self.fail(error.UnsupportedSqlShape, "expected a literal xid8"),
                };
                const digits = if (spelling.len > 0 and spelling[0] == '+') spelling[1..] else spelling;
                if (digits.len == 0) return self.fail(error.SqlInvalidTextRepresentation, "expected an unsigned decimal transaction ID");
                for (digits) |char| if (!std.ascii.isDigit(char)) return self.fail(error.SqlInvalidTextRepresentation, "expected an unsigned decimal transaction ID");
                const xid = std.fmt.parseInt(u64, digits, 10) catch return self.fail(error.SqlNumericOutOfRange, "xid8 exceeds unsigned 64-bit range");
                return self.scalarNode(.{ .literal = .{ .numeric = try std.fmt.allocPrint(self.alloc, "{d}", .{xid}) } });
            }
            self.pos = start;
            const kind = try self.scalarCastType();
            return self.scalarNode(.{ .cast = .{ .operand = operand, .type = kind.type, .named_type = kind.named_type, .element_type = kind.element_type, .numeric_modifier = kind.numeric_modifier, .temporal_kind = kind.temporal_kind } });
        }

        fn scalarCastType(self: *Parser) Error!CastType {
            const start = self.pos;
            // Qualified or quoted names are catalog identities, not builtin aliases.
            const named = self.peek(.identifier) and (self.tokens[self.pos].owned or
                (self.pos + 1 < self.tokens.len and self.tokens[self.pos + 1].kind == .dot));
            if (!named) return self.castType() catch |err| {
                if (err != error.UnsupportedSqlShape) return err;
                self.pos = start;
                return self.namedCastType();
            };
            return self.namedCastType();
        }
        fn namedCastType(self: *Parser) Error!CastType {
            const intent = try self.name();
            if (self.peek(.lbracket)) return self.fail(error.UnsupportedSqlShape, "named type arrays require an executable array layout");
            return .{ .type = .enumeration, .named_type = intent };
        }

        fn castType(self: *Parser) Error!CastType {
            const start = self.pos;
            if (!self.peek(.identifier) or self.tokens[self.pos].owned) return .{ .type = try self.columnType() };
            const name_value = self.tokens[self.pos].text;
            self.pos += 1;
            if (std.ascii.eqlIgnoreCase(name_value, "time")) return .{ .type = .datetime, .temporal_kind = .time };
            if (std.ascii.eqlIgnoreCase(name_value, "timetz")) return .{ .type = .datetime, .temporal_kind = .time_tz };
            if (std.ascii.eqlIgnoreCase(name_value, "interval")) return .{ .type = .datetime, .temporal_kind = .interval };
            if (std.ascii.eqlIgnoreCase(name_value, "date")) return .{ .type = .datetime, .temporal_kind = .date };
            if (std.ascii.eqlIgnoreCase(name_value, "timestamp")) return .{ .type = .datetime, .temporal_kind = .timestamp };
            const pairs = .{
                .{ "text", Dialect.arrays.ElementType.text },
                .{ "uuid", Dialect.arrays.ElementType.uuid },
                .{ "smallint", Dialect.arrays.ElementType.int16 },
                .{ "int2", Dialect.arrays.ElementType.int16 },
                .{ "int", Dialect.arrays.ElementType.int32 },
                .{ "integer", Dialect.arrays.ElementType.int32 },
                .{ "int4", Dialect.arrays.ElementType.int32 },
                .{ "bigint", Dialect.arrays.ElementType.int64 },
                .{ "int8", Dialect.arrays.ElementType.int64 },
                .{ "real", Dialect.arrays.ElementType.float32 },
                .{ "float4", Dialect.arrays.ElementType.float32 },
                .{ "float8", Dialect.arrays.ElementType.float64 },
                .{ "double", Dialect.arrays.ElementType.float64 },
                .{ "bool", Dialect.arrays.ElementType.boolean },
                .{ "boolean", Dialect.arrays.ElementType.boolean },
                .{ "jsonb", Dialect.arrays.ElementType.jsonb },
                .{ "numeric", Dialect.arrays.ElementType.numeric },
                .{ "decimal", Dialect.arrays.ElementType.numeric },
            };
            var element: ?Dialect.arrays.ElementType = null;
            inline for (pairs) |pair| if (std.ascii.eqlIgnoreCase(name_value, pair[0])) {
                element = pair[1];
            };
            if (std.ascii.eqlIgnoreCase(name_value, "double")) {
                if (!self.ddlWord("precision")) return self.fail(error.InvalidSqlSyntax, "expected DOUBLE PRECISION");
            }
            const numeric_modifier = if (element == .numeric) try self.numericModifier() else null;
            if (!self.take(.lbracket)) {
                if (element) |resolved| return .{ .type = ast.scalarTypeOf(resolved), .element_type = resolved, .numeric_modifier = numeric_modifier };
                self.pos = start;
                return .{ .type = try self.columnType() };
            }
            const resolved = element orelse return self.fail(error.UnsupportedSqlShape, "unsupported SQL array element type");
            // Declared dimensions do not participate in PostgreSQL type identity
            // and do not constrain a value's actual rank or bounds.
            while (true) {
                if (self.peek(.number)) {
                    const size = try self.value();
                    if (size != .integer or size.integer < 0 or size.integer > std.math.maxInt(i32)) return self.fail(error.InvalidSqlSyntax, "invalid declared array dimension");
                }
                try self.expect(.rbracket);
                if (!self.take(.lbracket)) break;
            }
            return .{ .type = .array, .element_type = resolved, .numeric_modifier = numeric_modifier };
        }

        fn columnType(self: *Parser) Error!ast.ColumnType {
            if (!self.peek(.identifier)) return self.fail(error.InvalidSqlSyntax, "expected SQL column type");
            const t = self.tokens[self.pos];
            if (t.keyword) |word| if (token.keywordClass(word) == .reserved)
                return self.fail(error.InvalidSqlSyntax, "reserved keyword is not a column type");
            self.pos += 1;
            // Quoted type names denote user-defined types, which require catalog
            // lookup; never silently reinterpret them as builtins.
            if (t.owned) return self.fail(error.UnsupportedSqlShape, "user-defined column types are not supported");
            const pairs = .{
                .{ "text", ast.ColumnType.string },          .{ "string", ast.ColumnType.string },
                .{ "uuid", ast.ColumnType.uuid },            .{ "bigint", ast.ColumnType.integer },
                .{ "int8", ast.ColumnType.integer },         .{ "integer", ast.ColumnType.integer },
                .{ "int", ast.ColumnType.integer },          .{ "float8", ast.ColumnType.number },
                .{ "number", ast.ColumnType.number },        .{ "boolean", ast.ColumnType.boolean },
                .{ "bool", ast.ColumnType.boolean },         .{ "datetime", ast.ColumnType.datetime },
                .{ "numrange", ast.ColumnType.numrange },    .{ "daterange", ast.ColumnType.daterange },
                .{ "tsrange", ast.ColumnType.tsrange },      .{ "tstzrange", ast.ColumnType.tstzrange },
                .{ "timestamptz", ast.ColumnType.datetime }, .{ "json", ast.ColumnType.json },
                .{ "jsonb", ast.ColumnType.json },           .{ "bytea", ast.ColumnType.bytea },
                .{ "void", ast.ColumnType.void },
            };
            inline for (pairs) |pair| if (std.ascii.eqlIgnoreCase(t.text, pair[0])) return pair[1];
            if (std.ascii.eqlIgnoreCase(t.text, "double")) {
                if (!self.peek(.identifier) or self.tokens[self.pos].owned or !std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "precision")) return self.fail(error.InvalidSqlSyntax, "expected DOUBLE PRECISION");
                self.pos += 1;
                return .number;
            }
            return self.fail(error.UnsupportedSqlShape, "unsupported SQL column type");
        }

        fn columnCollation(self: *Parser, column: ast.Column) Error!void {
            const collation = try self.name();
            // Native text comparisons, key tuples and array elements have a fixed
            // binary domain. These two PostgreSQL names normalize to that same
            // domain; never accept a locale or case-folding name and discard it.
            if (collation.database != null or (collation.namespace != null and
                !std.mem.eql(u8, collation.namespace.?, "pg_catalog")) or
                (!std.mem.eql(u8, collation.table, "C") and !std.mem.eql(u8, collation.table, "POSIX")))
                return self.fail(error.UnsupportedSqlShape, "column collation requires the native binary C or POSIX domain");
            if (column.type != .string and !(column.type == .array and column.element_type == .text))
                return self.fail(error.UnsupportedSqlShape, "column type does not support a text collation");
        }

        fn columnDefinition(self: *Parser, name_value: []const u8) Error!ast.Column {
            if (self.pos < self.tokens.len and self.tokens[self.pos].kind == .identifier and !self.tokens[self.pos].owned) {
                const serial_word = self.tokens[self.pos].text;
                const integer: ?Dialect.sequences.Integer =
                    if (std.ascii.eqlIgnoreCase(serial_word, "smallserial") or std.ascii.eqlIgnoreCase(serial_word, "serial2")) .int16 else if (std.ascii.eqlIgnoreCase(serial_word, "serial") or std.ascii.eqlIgnoreCase(serial_word, "serial4")) .int32 else if (std.ascii.eqlIgnoreCase(serial_word, "bigserial") or std.ascii.eqlIgnoreCase(serial_word, "serial8")) .int64 else null;
                if (integer) |width| {
                    self.pos += 1;
                    return .{ .name = name_value, .type = .integer, .element_type = switch (width) {
                        .int16 => .int16,
                        .int32 => .int32,
                        .int64 => .int64,
                    }, .nullable = false, .sequence = .{ .column = name_value, .generation = .serial, .options = .{ .integer = width } } };
                }
            }
            const type_start = self.pos;
            const declared = self.castType() catch |err| {
                if (err != error.UnsupportedSqlShape) return err;
                self.pos = type_start;
                const unresolved = try self.name();
                if (self.peek(.lbracket)) return self.fail(error.UnsupportedSqlShape, "named array columns require an executable array domain");
                return .{ .name = name_value, .type = .enumeration, .named_type = unresolved };
            };
            if (declared.type == .void) return self.fail(error.SqlInvalidTableDefinition, "a stored column cannot have pseudo-type void");
            if (declared.temporal_kind != null) return self.fail(error.UnsupportedSqlShape, "persistent temporal subtype requires native storage support");
            return .{ .name = name_value, .type = declared.type, .element_type = declared.element_type, .numeric_modifier = declared.numeric_modifier };
        }

        pub fn createTable(self: *Parser) Error!ast.CreateTable {
            const if_not_exists = self.keyword(.@"if");
            if (if_not_exists) {
                try self.expectKeyword(.not);
                try self.expectKeyword(.exists);
            }
            const table = try self.name();
            if (self.keyword(.partition)) {
                if (!self.ddlWord("OF")) return self.fail(error.InvalidSqlSyntax, "expected PARTITION OF");
                const parent = try self.name();
                return .{ .table = table, .columns = &.{}, .if_not_exists = if_not_exists, .partition_of = .{ .parent = parent, .bounds = try self.partitionRange() } };
            }
            try self.expect(.lparen);
            var columns = std.ArrayList(ast.Column).empty;
            var constraints = std.ArrayList(ast.SchemaChange).empty;
            var like_tables = std.ArrayList(ast.LikeTable).empty;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            if (!self.peek(.rparen)) {
                while (true) {
                    try self.node();
                    if (self.pos + 1 < self.tokens.len and self.tokens[self.pos].isKeyword(.period) and self.tokens[self.pos + 1].isKeyword(.@"for"))
                        return self.fail(error.InvalidSqlSyntax, "PostgreSQL does not accept PERIOD FOR; use a range column");
                    if (self.keyword(.like)) {
                        var copied: ast.LikeTable = .{ .source = try self.name(), .column_offset = columns.items.len };
                        while (true) {
                            const include = if (self.ddlWord("INCLUDING")) true else if (self.ddlWord("EXCLUDING")) false else break;
                            if (self.ddlWord("ALL")) {
                                copied.options.setAll(include);
                                continue;
                            }
                            var matched = false;
                            inline for (comptime std.meta.tags(ast.LikeOption)) |option| {
                                if (!matched and self.ddlWord(@tagName(option))) {
                                    copied.options.set(option, include);
                                    matched = true;
                                }
                            }
                            if (!matched) return self.fail(error.InvalidSqlSyntax, "expected a LIKE INCLUDING or EXCLUDING option");
                        }
                        try like_tables.append(self.alloc, copied);
                        if (!self.take(.comma)) break;
                        continue;
                    }
                    if (self.keyword(.constraint)) {
                        try constraints.append(self.alloc, try self.tableConstraint());
                        if (!self.take(.comma)) break;
                        continue;
                    }
                    if (self.peek(.identifier) and (self.tokens[self.pos].isKeyword(.primary) or self.tokens[self.pos].isKeyword(.unique) or self.tokens[self.pos].isKeyword(.check) or self.tokens[self.pos].isKeyword(.foreign))) {
                        const constraint_name = try std.fmt.allocPrint(self.alloc, "sql_constraint_{d}", .{constraints.items.len});
                        try constraints.append(self.alloc, generatedConstraint(try self.constraintDefinition(constraint_name)));
                        if (!self.take(.comma)) break;
                        continue;
                    }
                    const column = try self.identifier();
                    if (std.mem.eql(u8, column, "_id")) return self.fail(error.UnsupportedSqlShape, "_id is reserved for row identity");
                    const entry = try seen.getOrPut(self.alloc, column);
                    if (entry.found_existing) return self.fail(error.DuplicateSqlColumn, "duplicate CREATE TABLE column");
                    var definition = try self.columnDefinition(column);
                    var collation_seen = false;
                    var null_seen = false;
                    var default_seen = false;
                    while (true) {
                        if (self.keyword(.collate)) {
                            if (collation_seen) return self.fail(error.InvalidSqlSyntax, "duplicate column collation");
                            try self.columnCollation(definition);
                            collation_seen = true;
                        } else if (self.keyword(.not)) {
                            if (null_seen) return self.fail(error.InvalidSqlSyntax, "duplicate column nullability");
                            try self.expectKeyword(.null);
                            definition.nullable = false;
                            null_seen = true;
                        } else if (self.keyword(.null)) {
                            if (null_seen) return self.fail(error.InvalidSqlSyntax, "duplicate column nullability");
                            if (definition.sequence != null) return self.fail(error.InvalidSqlSyntax, "sequence-generated columns cannot declare NULL");
                            null_seen = true;
                        } else if (self.keyword(.default)) {
                            if (default_seen or definition.generated_expression != null or definition.sequence != null) return self.fail(error.InvalidSqlSyntax, "duplicate or conflicting column default");
                            definition.default_expression = try self.schemaDefault();
                            default_seen = true;
                        } else if (self.ddlWord("generated")) {
                            if (default_seen or definition.generated_expression != null or definition.sequence != null) return self.fail(error.InvalidSqlSyntax, "duplicate or conflicting generated column");
                            try self.generatedColumn(&definition, null_seen and definition.nullable);
                        } else if (self.keyword(.primary)) {
                            try self.expectKeyword(.key);
                            definition.nullable = false;
                            try constraints.append(self.alloc, try self.uniqueTiming(.{ .add_unique = .{ .name = try std.fmt.allocPrint(self.alloc, "sql_primary_{d}", .{constraints.items.len}), .columns = try self.alloc.dupe([]const u8, &.{column}), .name_generated = true, .primary = true } }));
                        } else if (self.keyword(.unique)) {
                            const nulls_not_distinct = try self.uniqueNulls();
                            try constraints.append(self.alloc, try self.uniqueTiming(.{ .add_unique = .{ .name = try std.fmt.allocPrint(self.alloc, "sql_unique_{d}", .{constraints.items.len}), .columns = try self.alloc.dupe([]const u8, &.{column}), .name_generated = true, .nulls_not_distinct = nulls_not_distinct } }));
                        } else if (self.keyword(.constraint)) {
                            const constraint_name = try self.identifier();
                            try constraints.append(self.alloc, try self.inlineConstraint(constraint_name, column));
                        } else if (self.peek(.identifier) and !self.tokens[self.pos].owned and (self.tokens[self.pos].isKeyword(.check) or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "REFERENCES"))) {
                            const constraint_name = try std.fmt.allocPrint(self.alloc, "sql_inline_{d}", .{constraints.items.len});
                            try constraints.append(self.alloc, generatedConstraint(try self.inlineConstraint(constraint_name, column)));
                        } else break;
                    }
                    try columns.append(self.alloc, definition);
                    if (!self.take(.comma)) break;
                }
            }
            try self.expect(.rparen);
            const partition_by: ?ast.PartitionBy = if (self.keyword(.partition)) blk: {
                try self.expectKeyword(.by);
                if (!self.keyword(.range)) return self.fail(error.UnsupportedSqlShape, "only RANGE partitioning is supported");
                break :blk .{ .columns = try self.ddlColumnList() };
            } else null;
            if (partition_by) |partition| {
                for (partition.columns) |key| {
                    if (!seen.contains(key) and like_tables.items.len == 0)
                        return self.fail(error.InvalidSqlSyntax, "partition key references an unknown column");
                }
                for (constraints.items) |constraint| {
                    if (constraint != .add_unique) continue;
                    Dialect.table_partitions.requireUniqueKey(partition.columns, constraint.add_unique.columns) catch
                        return self.fail(error.SqlPartitionUniqueKeyMissing, "unique constraint on partitioned table must include all partitioning columns");
                }
            }
            const document = try self.documentTableOptions(columns.items.len, constraints.items.len);
            const on_commit = try self.onCommitClause();
            const tablespace = if (self.keyword(.tablespace)) try self.identifier() else null;
            if (document.managed != null and (if_not_exists or like_tables.items.len != 0 or partition_by != null or on_commit != null or tablespace != null))
                return self.fail(error.UnsupportedSqlShape, "protected table creation requires a fresh permanent table");
            const document_definition = try self.documentTableSchemas(document);
            var has_primary = false;
            for (constraints.items) |constraint| if (constraint == .add_unique and constraint.add_unique.primary) {
                if (has_primary) return self.fail(error.InvalidSqlSyntax, "a table can have only one primary key");
                has_primary = true;
                for (constraint.add_unique.columns) |key| {
                    for (columns.items) |*definition| {
                        if (std.mem.eql(u8, key, definition.name)) {
                            definition.nullable = false;
                            break;
                        }
                    } else if (like_tables.items.len == 0) return self.fail(error.InvalidSqlSyntax, "primary key references an unknown column");
                }
            };
            try self.normalizeUniqueConstraints(&constraints);
            try self.disambiguateGeneratedConstraintLabels(constraints.items);
            return .{ .partition_by = partition_by, .table = table, .columns = try columns.toOwnedSlice(self.alloc), .constraints = try constraints.toOwnedSlice(self.alloc), .like_tables = try like_tables.toOwnedSlice(self.alloc), .if_not_exists = if_not_exists, .tablespace = tablespace, .document = document_definition, .managed_encryption = document.managed, .on_commit = on_commit };
        }

        fn partitionBound(self: *Parser) Error!ast.PartitionBound {
            try self.expect(.lparen);
            const bound: ast.PartitionBound = if (self.ddlWord("MINVALUE")) .minvalue else if (self.ddlWord("MAXVALUE")) .maxvalue else .{ .expression = try self.scalar(0, 0) };
            if (self.peek(.comma)) return self.fail(error.UnsupportedSqlShape, "multi-column partition bounds require a matching native key comparator");
            try self.expect(.rparen);
            return bound;
        }
        fn partitionRange(self: *Parser) Error!ast.PartitionRange {
            try self.expectKeyword(.@"for");
            try self.expectKeyword(.values);
            try self.expectKeyword(.from);
            const lower = try self.partitionBound();
            if (!self.ddlWord("TO")) return self.fail(error.InvalidSqlSyntax, "expected partition upper bound TO");
            return .{ .lower = lower, .upper = try self.partitionBound() };
        }

        const DocumentOptions = struct { enabled: bool = false, default_type: ?[]const u8 = null, enforce_types: bool = false, managed: ?ast.ManagedEncryption = null };

        fn documentTableOptions(self: *Parser, columns: usize, constraints: usize) Error!DocumentOptions {
            var result: DocumentOptions = .{};
            if (!self.keyword(.with)) return result;
            try self.expect(.lparen);
            const Mode = enum { document, protected_document, protected_relational };
            var mode: ?Mode = null;
            var grants: ?[]const u8 = null;
            var primary_policy: ?[16]u8 = null;
            var enrollment_id: ?[16]u8 = null;
            var seen: u6 = 0;
            while (true) {
                try self.node();
                if (!self.ddlWord("antfly")) return self.fail(error.UnsupportedSqlShape, "unknown CREATE TABLE storage option namespace");
                try self.expect(.dot);
                const option = try self.identifier();
                const bit: u6 = if (std.mem.eql(u8, option, "storage_mode")) 1 else if (std.mem.eql(u8, option, "default_type")) 2 else if (std.mem.eql(u8, option, "enforce_types")) 4 else if (std.mem.eql(u8, option, "managed_encryption")) 8 else if (std.mem.eql(u8, option, "primary_key_policy")) 16 else if (std.mem.eql(u8, option, "enrollment_id")) 32 else return self.fail(error.UnsupportedSqlShape, "unknown Antfly table option");
                if (seen & bit != 0) return self.fail(error.SqlInvalidParameterValue, "duplicate Antfly table option");
                seen |= bit;
                try self.expect(.eq);
                if (bit == 4) {
                    result.enforce_types = if (self.keyword(.true)) true else if (self.keyword(.false)) false else return self.fail(error.InvalidSqlSyntax, "enforce_types requires TRUE or FALSE");
                } else {
                    if (!self.peek(.string)) return self.fail(error.InvalidSqlSyntax, "Antfly table option requires a string");
                    const value_ = self.tokens[self.pos].text;
                    self.pos += 1;
                    switch (bit) {
                        1 => mode = std.meta.stringToEnum(Mode, value_) orelse return self.fail(error.UnsupportedSqlShape, "unsupported Antfly table storage mode"),
                        2 => result.default_type = try self.alloc.dupe(u8, value_),
                        16 => primary_policy = try self.managedTableId(value_),
                        32 => enrollment_id = try self.managedTableId(value_),
                        8 => grants = try self.alloc.dupe(u8, value_),
                        else => unreachable,
                    }
                }
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            const selected = mode orelse return self.fail(error.InvalidSqlSyntax, "Antfly table options require an explicit storage mode");
            if (selected != .document) {
                if (seen & 6 != 0 or constraints != 0 or (selected == .protected_document and columns != 0)) return self.fail(error.UnsupportedSqlShape, "unsupported protected table definition");
                if ((primary_policy == null) != (enrollment_id == null))
                    return self.fail(error.SqlInvalidParameterValue, "cluster enrollment requires both antfly.primary_key_policy and antfly.enrollment_id");
                result.managed = .{
                    .relational = selected == .protected_relational,
                    .grants_json = grants orelse return self.fail(error.InvalidSqlSyntax, "protected tables require antfly.managed_encryption"),
                    .cluster = if (primary_policy) |policy| .{ .primary_policy = policy, .enrollment_id = enrollment_id.? } else null,
                };
                return result;
            }
            if (grants != null or primary_policy != null or enrollment_id != null) return self.fail(error.UnsupportedSqlShape, "managed encryption requires a protected table owner");
            result.enabled = true;
            if (columns != 0 or constraints != 0) return self.fail(error.UnsupportedSqlShape, "document tables declare DOCUMENT SCHEMA rather than SQL row columns or constraints");
            return result;
        }

        fn managedTableId(self: *Parser, encoded: []const u8) Error![16]u8 {
            var id: [16]u8 = undefined;
            if (encoded.len != 32) return self.fail(error.SqlInvalidParameterValue, "managed table IDs require 32 lowercase hexadecimal digits");
            for (encoded) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f'))
                return self.fail(error.SqlInvalidParameterValue, "managed table IDs require 32 lowercase hexadecimal digits");
            _ = std.fmt.hexToBytes(&id, encoded) catch return self.fail(error.SqlInvalidParameterValue, "invalid managed table ID");
            if (std.mem.allEqual(u8, &id, 0)) return self.fail(error.SqlInvalidParameterValue, "managed table IDs must be nonzero");
            return id;
        }

        fn documentTableSchemas(self: *Parser, options: DocumentOptions) Error!?*const ast.DocumentTable {
            if (!options.enabled) {
                if (self.ddlWord("DOCUMENT")) return self.fail(error.InvalidSqlSyntax, "DOCUMENT SCHEMA requires explicit document storage mode");
                return null;
            }
            var schemas = std.ArrayList(@typeInfo(@FieldType(ast.DocumentTable, "schemas")).pointer.child).empty;
            var names: std.StringHashMapUnmanaged(void) = .empty;
            while (self.ddlWord("DOCUMENT")) {
                try self.node();
                try self.expectKeyword(.schema);
                const name_ = try self.identifier();
                if (name_.len == 0 or names.contains(name_)) return self.fail(error.SqlInvalidParameterValue, "empty or duplicate document schema name");
                if (schemas.items.len == 256) return self.fail(error.SqlLimitExceeded, "too many document schemas");
                try names.put(self.alloc, name_, {});
                try self.expectKeyword(.as);
                if (!self.ddlWord("JSON") or !self.peek(.string)) return self.fail(error.InvalidSqlSyntax, "DOCUMENT SCHEMA requires AS JSON followed by a string");
                const schema_json = try self.alloc.dupe(u8, self.tokens[self.pos].text);
                self.pos += 1;
                try schemas.append(self.alloc, .{ .name = name_, .schema_json = schema_json });
            }
            // SQL declarations bind one typed document layout. Schemaless tables
            // remain available without declarations; multi-type native API tables
            // are not silently flattened into an arbitrary SQL column contract.
            if (schemas.items.len > 1) return self.fail(error.UnsupportedSqlShape, "SQL document declarations require one default document schema");
            if (schemas.items.len != 0 and (options.default_type == null or options.default_type.?.len == 0))
                return self.fail(error.SqlInvalidParameterValue, "DOCUMENT SCHEMA requires an explicit default_type");
            if (options.default_type) |name_| {
                if (name_.len != 0 and !names.contains(name_)) return self.fail(error.SqlInvalidParameterValue, "default document type has no schema declaration");
            }
            if (self.keyword(.with)) return self.fail(error.InvalidSqlSyntax, "table options must precede DOCUMENT SCHEMA; a trailing WITH clause is not valid");
            const result = try self.alloc.create(ast.DocumentTable);
            result.* = .{ .default_type = options.default_type, .enforce_types = options.enforce_types, .schemas = try schemas.toOwnedSlice(self.alloc) };
            return result;
        }

        /// Match PostgreSQL's CREATE index-constraint normalization before name
        /// selection: PRIMARY wins equivalent UNIQUE declarations; otherwise the
        /// first equivalent index wins. A named duplicate can supply an anonymous
        /// survivor's name. Policy differences and ordered keys remain distinct.
        fn normalizeUniqueConstraints(self: *Parser, constraints: *std.ArrayList(ast.SchemaChange)) Error!void {
            const Rule = @FieldType(ast.SchemaChange, "add_unique");
            const Context = struct {
                pub fn hash(_: @This(), rule: Rule) u64 {
                    var digest = std.hash.Wyhash.init(0);
                    digest.update(&.{ @intFromBool(rule.nulls_not_distinct), @intFromBool(rule.deferrable) });
                    digest.update(rule.timing);
                    digest.update(&.{@intFromBool(rule.without_overlaps_column != null)});
                    if (rule.without_overlaps_column) |column| digest.update(column);
                    var length: [8]u8 = undefined;
                    for (rule.columns) |column| {
                        std.mem.writeInt(u64, &length, column.len, .little);
                        digest.update(&length);
                        digest.update(column);
                    }
                    digest.update("include");
                    for (rule.include_columns) |column| {
                        std.mem.writeInt(u64, &length, column.len, .little);
                        digest.update(&length);
                        digest.update(column);
                    }
                    return digest.final();
                }
                pub fn eql(_: @This(), left: Rule, right: Rule) bool {
                    if (left.nulls_not_distinct != right.nulls_not_distinct or left.deferrable != right.deferrable or
                        !std.mem.eql(u8, left.timing, right.timing) or left.columns.len != right.columns.len or
                        left.include_columns.len != right.include_columns.len) return false;
                    if ((left.without_overlaps_column == null) != (right.without_overlaps_column == null)) return false;
                    if (left.without_overlaps_column) |period| if (!std.mem.eql(u8, period, right.without_overlaps_column.?)) return false;
                    for (left.columns, right.columns) |l, r| if (!std.mem.eql(u8, l, r)) return false;
                    for (left.include_columns, right.include_columns) |l, r| if (!std.mem.eql(u8, l, r)) return false;
                    return true;
                }
            };
            var count: usize = 0;
            for (constraints.items) |constraint| if (constraint == .add_unique) {
                count += 1;
            };
            if (count < 2) return;
            var indexes: std.HashMapUnmanaged(Rule, usize, Context, 80) = .empty;
            defer indexes.deinit(self.alloc);
            // Grow with distinct indexes, not redundant declarations. Thousands
            // of equivalent clauses should not preallocate thousands of entries.
            try indexes.ensureTotalCapacity(self.alloc, @intCast(@min(count, 16)));
            const keep = try self.alloc.alloc(bool, constraints.items.len);
            defer self.alloc.free(keep);
            @memset(keep, true);
            // Seed PRIMARY first even if it was declared after a UNIQUE.
            for (constraints.items, 0..) |constraint, index| if (constraint == .add_unique and constraint.add_unique.primary) {
                indexes.putAssumeCapacity(constraint.add_unique, index);
            };
            for (constraints.items, 0..) |constraint, index| {
                if (constraint != .add_unique or constraint.add_unique.primary) continue;
                const slot = try indexes.getOrPut(self.alloc, constraint.add_unique);
                if (!slot.found_existing) {
                    slot.value_ptr.* = index;
                    continue;
                }
                const survivor = &constraints.items[slot.value_ptr.*].add_unique;
                if (survivor.name_generated and !constraint.add_unique.name_generated) {
                    survivor.name = constraint.add_unique.name;
                    survivor.name_generated = false;
                }
                keep[index] = false;
            }
            var length: usize = 0;
            for (constraints.items, keep) |constraint, retained| if (retained) {
                constraints.items[length] = constraint;
                length += 1;
            };
            constraints.items.len = length;
        }

        /// These are compiler identities, not final catalog names. Reserve every
        /// explicit spelling before assigning generated identities, including
        /// declarations later in the statement. Never rename an explicit name or
        /// infer provenance from a prefix. A single increasing fallback counter
        /// bounds aggregate collision probes by the number of reserved labels.
        fn disambiguateGeneratedConstraintLabels(self: *Parser, constraints: []ast.SchemaChange) Error!void {
            var has_generated = false;
            for (constraints) |constraint| if (constraint.generatedConstraintName() != null) {
                has_generated = true;
                break;
            };
            if (!has_generated) return;
            var occupied: std.StringHashMapUnmanaged(bool) = .empty;
            defer occupied.deinit(self.alloc);
            // False reserves an original generated spelling; true means explicit
            // or already assigned. At most one fallback is added per constraint.
            try occupied.ensureTotalCapacity(self.alloc, @intCast(constraints.len * 2));
            for (constraints) |constraint| {
                if (constraint.generatedConstraintName() != null) continue;
                const label = switch (constraint) {
                    .add_unique => |rule| rule.name,
                    .add_check => |rule| rule.name,
                    .add_foreign_key => |rule| rule.name,
                    else => continue,
                };
                // Duplicate explicit names remain an admission error; this pass
                // must not hide them by changing the user's declaration.
                occupied.putAssumeCapacity(label, true);
            }
            // Reserve existing generated spellings too, so a fallback cannot
            // steal a later generated identity and cause unnecessary renaming.
            for (constraints) |constraint| if (constraint.generatedConstraintName()) |label| {
                if (!occupied.contains(label)) occupied.putAssumeCapacity(label, false);
            };
            var suffix: usize = 0;
            for (constraints) |*constraint| {
                const original = constraint.generatedConstraintName() orelse continue;
                const assigned = occupied.getPtr(original).?;
                if (!assigned.*) {
                    assigned.* = true;
                    continue;
                }
                var buffer: [48]u8 = undefined;
                const replacement = while (true) {
                    const label = std.fmt.bufPrint(&buffer, "sql_generated_{d}", .{suffix}) catch unreachable;
                    suffix += 1;
                    if (!occupied.contains(label)) break try self.alloc.dupe(u8, label);
                };
                occupied.putAssumeCapacity(replacement, true);
                switch (constraint.*) {
                    .add_unique => |*rule| rule.name = replacement,
                    .add_check => |*rule| rule.name = replacement,
                    .add_foreign_key => |*rule| rule.name = replacement,
                    else => unreachable,
                }
            }
        }

        fn tableAsAhead(self: *Parser) bool {
            // Inspect only the table header. Scanning for any top-level AS would
            // steal DOCUMENT SCHEMA ... AS JSON from ordinary CREATE TABLE.
            var position = self.pos;
            if (position < self.tokens.len and self.tokens[position].isKeyword(.@"if")) {
                position += 1;
                if (position >= self.tokens.len or !self.tokens[position].isKeyword(.not)) return false;
                position += 1;
                if (position >= self.tokens.len or !self.tokens[position].isKeyword(.exists)) return false;
                position += 1;
            }
            if (position >= self.tokens.len or self.tokens[position].kind != .identifier) return false;
            position += 1;
            while (position < self.tokens.len and self.tokens[position].kind == .dot) {
                position += 1;
                if (position >= self.tokens.len or self.tokens[position].kind != .identifier) return false;
                position += 1;
            }
            if (position < self.tokens.len and self.tokens[position].kind == .lparen) {
                var depth: usize = 1;
                position += 1;
                while (position < self.tokens.len and depth != 0) : (position += 1) {
                    switch (self.tokens[position].kind) {
                        .lparen => depth += 1,
                        .rparen => depth -= 1,
                        .semicolon => return false,
                        else => {},
                    }
                }
                if (depth != 0) return false;
            }
            if (position < self.tokens.len and self.tokens[position].isKeyword(.on)) {
                position += 1;
                if (position >= self.tokens.len or !std.ascii.eqlIgnoreCase(self.tokens[position].text, "COMMIT")) return false;
                position += 1;
                if (position >= self.tokens.len) return false;
                if (std.ascii.eqlIgnoreCase(self.tokens[position].text, "DROP")) position += 1 else {
                    if (!std.ascii.eqlIgnoreCase(self.tokens[position].text, "DELETE") and !std.ascii.eqlIgnoreCase(self.tokens[position].text, "PRESERVE")) return false;
                    position += 1;
                    if (position >= self.tokens.len or !std.ascii.eqlIgnoreCase(self.tokens[position].text, "ROWS")) return false;
                    position += 1;
                }
            }
            if (position < self.tokens.len and !self.tokens[position].owned and
                std.ascii.eqlIgnoreCase(self.tokens[position].text, "TABLESPACE"))
            {
                position += 1;
                if (position >= self.tokens.len or self.tokens[position].kind != .identifier) return false;
                position += 1;
            }
            return position < self.tokens.len and self.tokens[position].isKeyword(.as);
        }

        fn populationDdl(self: *Parser, operation: @FieldType(ast.RelationPopulation, "operation"), persistence: ast.RelationPopulation.Persistence) Error!ast.RelationPopulation {
            try self.node();
            var intent: ast.RelationPopulation = .{ .operation = operation, .name = undefined, .persistence = persistence };
            if (operation == .refresh_materialized_view) intent.concurrently = self.ddlWord("CONCURRENTLY") else if (self.keyword(.@"if")) {
                try self.expectKeyword(.not);
                try self.expectKeyword(.exists);
                intent.if_not_exists = true;
            }
            intent.name = try self.name();
            if (operation != .refresh_materialized_view) {
                intent.columns = if (self.peek(.lparen)) try self.ddlColumnList() else &.{};
                if (intent.columns.len > 1024) return self.fail(error.SqlLimitExceeded, "population output column limit exceeded");
                intent.on_commit = try self.onCommitClause();
                if (intent.on_commit != null and persistence != .temporary) return self.fail(error.SqlInvalidTableDefinition, "ON COMMIT can only be used on temporary tables");
                if (self.ddlWord("TABLESPACE")) intent.tablespace = try self.identifier();
                try self.expectKeyword(.as);
                if (self.pos >= self.tokens.len) return self.fail(error.InvalidSqlSyntax, "population requires a source query");
                const start = self.tokens[self.pos].source_start;
                self.relation_depth += 1;
                defer self.relation_depth -= 1;
                if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "population query nesting limit exceeded");
                const statement_ = try self.statement();
                if (statement_ != .select) return self.fail(error.InvalidSqlSyntax, "population requires a read query");
                const query = try self.alloc.create(ast.Select);
                query.* = statement_.select;
                intent.query = query;
                intent.query_sql = try self.alloc.dupe(u8, self.source[start..self.tokens[self.pos - 1].source_end]);
                if (operation == .create_materialized_view and self.parameter_count != 0) return self.fail(error.InvalidSqlParameter, "materialized view definitions cannot contain parameters");
            }
            if (self.keyword(.with)) {
                intent.with_data = !self.ddlWord("NO");
                if (!self.ddlWord("DATA")) return self.fail(error.InvalidSqlSyntax, "population WITH requires DATA or NO DATA");
            }
            return intent;
        }

        fn viewDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action"), replace: bool) Error!ast.CatalogDdl {
            try self.node();
            var conditional = false;
            if (action == .drop or action == .rename) {
                conditional = self.keyword(.@"if");
                if (conditional) try self.expectKeyword(.exists);
            } else if (self.keyword(.@"if")) {
                return self.fail(error.InvalidSqlSyntax, "CREATE VIEW does not support IF NOT EXISTS");
            }
            var ddl: ast.CatalogDdl = .{ .kind = .view, .action = action, .name = try self.name(), .conditional = conditional };
            if (action == .drop) {
                ddl.cascade = self.ddlWord("CASCADE");
                if (!ddl.cascade) _ = self.ddlWord("RESTRICT");
                return ddl;
            }
            if (action == .rename) {
                if (!self.keyword(.rename)) return self.fail(error.UnsupportedSqlShape, "ALTER VIEW requires RENAME TO");
                try self.expectKeyword(.to);
                ddl.new_name = try self.identifier();
                return ddl;
            }
            const columns = if (self.peek(.lparen)) try self.ddlColumnList() else &.{};
            if (columns.len > 1024) return self.fail(error.SqlLimitExceeded, "view output column limit exceeded");
            var invoker = false;
            var barrier = false;
            var seen: u2 = 0;
            if (self.keyword(.with)) {
                try self.expect(.lparen);
                while (true) {
                    const option_name = try self.identifier();
                    const bit: u2 = if (std.mem.eql(u8, option_name, "security_invoker")) 1 else if (std.mem.eql(u8, option_name, "security_barrier")) 2 else return self.fail(error.UnsupportedSqlShape, "unsupported view option");
                    if (seen & bit != 0) return self.fail(error.SqlInvalidParameterValue, "duplicate view option");
                    seen |= bit;
                    try self.expect(.eq);
                    const enabled = if (self.keyword(.true)) true else if (self.keyword(.false)) false else return self.fail(error.InvalidSqlSyntax, "view security option requires TRUE or FALSE");
                    if (bit == 1) invoker = enabled else barrier = enabled;
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
            }
            try self.expectKeyword(.as);
            if (self.pos == self.tokens.len) return self.fail(error.InvalidSqlSyntax, "view requires a SELECT query");
            const start = self.tokens[self.pos].source_start;
            const parameters = self.parameter_count;
            self.relation_depth += 1;
            defer self.relation_depth -= 1;
            if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL query nesting limit exceeded");
            const statement_ = try self.statement();
            if (statement_ != .select) return self.fail(error.InvalidSqlSyntax, "view requires a SELECT query");
            if (self.parameter_count != parameters) return self.fail(error.InvalidSqlParameter, "view query cannot contain parameters");
            const end = self.tokens[self.pos - 1].source_end;
            const query = try self.alloc.create(ast.Select);
            query.* = statement_.select;
            ddl.view_definition = .{ .query = query, .query_sql = try self.alloc.dupe(u8, self.source[start..end]), .columns = columns, .replace = replace, .security_invoker = invoker, .security_barrier = barrier };
            return ddl;
        }

        fn sequenceInteger(self: *Parser) Error!i64 {
            const negative = self.take(.minus);
            if (!negative) _ = self.take(.plus);
            if (!self.peek(.number)) return self.fail(error.InvalidSqlSyntax, "sequence options require integer constants");
            const text = self.tokens[self.pos].text;
            self.pos += 1;
            const magnitude = parseIntegerToken(u64, text) catch |err| return self.fail(if (err == error.Overflow) error.SqlNumericOutOfRange else error.SqlInvalidTextRepresentation, "sequence option is not a signed 64-bit integer");
            if (negative) {
                if (magnitude == @as(u64, std.math.maxInt(i64)) + 1) return std.math.minInt(i64);
                if (magnitude > std.math.maxInt(i64)) return self.fail(error.SqlNumericOutOfRange, "sequence integer is out of range");
                return -@as(i64, @intCast(magnitude));
            }
            return std.math.cast(i64, magnitude) orelse self.fail(error.SqlNumericOutOfRange, "sequence integer is out of range");
        }

        fn sequenceOptions(self: *Parser, mode: enum { create, alter, identity }) Error!ast.SequenceOptions {
            var options: ast.SequenceOptions = .{};
            var seen: u16 = 0;
            while (self.pos < self.tokens.len and !self.peek(.semicolon) and (mode != .identity or !self.peek(.rparen))) {
                const bit: u16 = if (self.keyword(.as)) 1 else if (self.ddlWord("INCREMENT")) 2 else if (self.ddlWord("MINVALUE")) 4 else if (self.ddlWord("MAXVALUE")) 8 else if (self.keyword(.start)) 16 else if (self.ddlWord("CACHE")) 32 else if (self.ddlWord("CYCLE")) 64 else if (self.ddlWord("OWNED")) 128 else if (self.keyword(.restart)) 256 else if (self.ddlWord("NO")) {
                    const which: u16 = if (self.ddlWord("MINVALUE")) 4 else if (self.ddlWord("MAXVALUE")) 8 else if (self.ddlWord("CYCLE")) 64 else return self.fail(error.InvalidSqlSyntax, "NO requires MINVALUE, MAXVALUE or CYCLE");
                    if (seen & which != 0) return self.fail(error.InvalidSqlSyntax, "conflicting or redundant sequence option");
                    seen |= which;
                    if (which == 4) options.values.minimum = .default else if (which == 8) options.values.maximum = .default else options.values.cycle = false;
                    continue;
                } else return self.fail(error.UnsupportedSqlShape, "unsupported sequence alteration or option");
                if (mode == .identity and (bit == 1 or bit == 128 or bit == 256)) return self.fail(error.InvalidSqlSyntax, "invalid identity sequence option");
                if (seen & bit != 0) return self.fail(error.InvalidSqlSyntax, "conflicting or redundant sequence option");
                seen |= bit;
                switch (bit) {
                    1 => {
                        options.data_type_quoted = self.pos < self.tokens.len and self.tokens[self.pos].owned;
                        options.data_type = try self.name();
                    },
                    2 => {
                        _ = self.keyword(.by);
                        options.values.increment = try self.sequenceInteger();
                    },
                    4 => options.values.minimum = .{ .value = try self.sequenceInteger() },
                    8 => options.values.maximum = .{ .value = try self.sequenceInteger() },
                    16 => {
                        _ = self.keyword(.with);
                        options.values.start = try self.sequenceInteger();
                    },
                    32 => options.cache = try self.sequenceInteger(),
                    64 => options.values.cycle = true,
                    128 => {
                        try self.expectKeyword(.by);
                        if (self.ddlWord("NONE")) {
                            options.owned_by = .none;
                        } else {
                            var parts: [4][]const u8 = undefined;
                            var count: usize = 1;
                            parts[0] = try self.identifier();
                            while (self.take(.dot)) {
                                if (count == parts.len) return self.fail(error.InvalidSqlSyntax, "OWNED BY requires table.column");
                                parts[count] = try self.identifier();
                                count += 1;
                            }
                            if (count < 2) return self.fail(error.InvalidSqlSyntax, "OWNED BY requires table.column");
                            options.owned_by = .{ .column = .{ .column = parts[count - 1], .table = .{
                                .table = parts[count - 2],
                                .namespace = if (count >= 3) parts[count - 3] else null,
                                .database = if (count == 4) parts[0] else null,
                            } } };
                        }
                    },
                    256 => {
                        const with = self.keyword(.with);
                        const has_value = self.peek(.number) or self.peek(.plus) or self.peek(.minus);
                        if (with and !has_value) return self.fail(error.InvalidSqlSyntax, "RESTART WITH requires an integer");
                        options.values.restart = .{ .value = if (has_value) try self.sequenceInteger() else null };
                    },
                    else => unreachable,
                }
            }
            if (mode == .alter and seen == 0) return self.fail(error.InvalidSqlSyntax, "ALTER SEQUENCE requires an alteration");
            return options;
        }

        fn sequenceDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            const conditional = self.keyword(.@"if");
            if (conditional) {
                if (action == .create) try self.expectKeyword(.not);
                try self.expectKeyword(.exists);
            }
            var ddl: ast.CatalogDdl = .{ .kind = .sequence, .action = action, .name = try self.name(), .conditional = conditional };
            if (action == .drop) {
                var targets: std.ArrayList(ast.Name) = .empty;
                try targets.append(self.alloc, ddl.name);
                while (self.take(.comma)) {
                    if (targets.items.len >= 256) return self.fail(error.SqlLimitExceeded, "sequence target limit exceeded");
                    try targets.append(self.alloc, try self.name());
                }
                ddl.sequence_targets = try targets.toOwnedSlice(self.alloc);
                ddl.cascade = self.keyword(.cascade);
                if (!ddl.cascade) _ = self.keyword(.restrict);
                return ddl;
            }
            if (action == .alter_sequence and self.keyword(.rename)) {
                try self.expectKeyword(.to);
                ddl.action = .rename;
                ddl.new_name = try self.identifier();
                return ddl;
            }
            ddl.sequence_options = try self.sequenceOptions(if (action == .create) .create else .alter);
            return ddl;
        }

        fn extensionVersion(self: *Parser) Error![]const u8 {
            if (self.peek(.string)) {
                const literal = try self.value();
                if (literal.string.len == 0) return self.fail(error.SqlInvalidParameterValue, "extension version must not be empty");
                return literal.string;
            }
            return self.identifier();
        }

        fn extensionDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            var ddl: ast.CatalogDdl = .{ .kind = .extension, .action = action, .name = undefined, .extension_options = .{} };
            if (action == .create or action == .drop) {
                ddl.conditional = self.keyword(.@"if");
                if (ddl.conditional) {
                    if (action == .create) try self.expectKeyword(.not);
                    try self.expectKeyword(.exists);
                }
            }
            // PostgreSQL extension names are database-wide, never schema-qualified.
            ddl.name = .{ .table = try self.identifier() };
            if (action == .drop) {
                ddl.cascade = self.ddlWord("CASCADE");
                if (!ddl.cascade) _ = self.ddlWord("RESTRICT");
                return ddl;
            }
            if (action == .alter_schema) {
                if (!self.keyword(.update)) return self.fail(error.UnsupportedSqlShape, "ALTER EXTENSION requires UPDATE");
                if (self.keyword(.to)) ddl.extension_options.?.version = try self.extensionVersion();
                return ddl;
            }
            _ = self.keyword(.with);
            while (true) {
                if (self.keyword(.schema)) {
                    if (ddl.extension_options.?.schema != null) return self.fail(error.InvalidSqlSyntax, "duplicate extension SCHEMA option");
                    ddl.extension_options.?.schema = try self.identifier();
                } else if (self.ddlWord("VERSION")) {
                    if (ddl.extension_options.?.version != null) return self.fail(error.InvalidSqlSyntax, "duplicate extension VERSION option");
                    ddl.extension_options.?.version = try self.extensionVersion();
                } else if (self.ddlWord("CASCADE")) {
                    if (ddl.cascade) return self.fail(error.InvalidSqlSyntax, "duplicate extension CASCADE option");
                    ddl.cascade = true;
                } else break;
            }
            return ddl;
        }

        fn replicationOptions(self: *Parser) Error![]const Dialect.replication_ddl.Option {
            const R = Dialect.replication_ddl;
            try self.expect(.lparen);
            var options: std.ArrayList(R.Option) = .empty;
            while (true) {
                try self.node();
                if (options.items.len == R.max_options) return self.fail(error.SqlLimitExceeded, "replication option budget exceeded");
                if (!self.peek(.identifier)) return self.fail(error.InvalidSqlSyntax, "expected replication option");
                const item = self.tokens[self.pos];
                self.pos += 1;
                const name_ = try self.alloc.dupe(u8, item.text);
                if (!item.owned) _ = std.ascii.lowerString(name_, name_);
                for (options.items) |prior| if (std.mem.eql(u8, prior.name, name_)) return self.fail(error.SqlInvalidParameterValue, "duplicate replication option");
                var value_: R.Value = .{ .boolean = true };
                if (self.take(.eq)) {
                    value_ = if (self.peek(.string)) .{ .text = (try self.value()).string } else if (self.ddlWord("TRUE")) .{ .boolean = true } else if (self.ddlWord("FALSE")) .{ .boolean = false } else if (self.ddlWord("NONE")) .none else if (self.ddlWord("ON")) .{ .text = "on" } else if (self.ddlWord("OFF")) .{ .text = "off" } else if (self.peek(.number)) number: {
                        const literal = try self.value();
                        if (literal != .integer) return self.fail(error.SqlInvalidParameterValue, "expected replication option value");
                        break :number .{ .text = try std.fmt.allocPrint(self.alloc, "{d}", .{literal.integer}) };
                    } else .{ .text = try self.identifier() };
                }
                try options.append(self.alloc, .{ .name = name_, .value = value_ });
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            return options.toOwnedSlice(self.alloc);
        }

        fn publicationTables(self: *Parser) Error![]const ast.Name {
            var tables: std.ArrayList(ast.Name) = .empty;
            while (true) {
                try self.node();
                if (tables.items.len == Dialect.replication_ddl.max_members) return self.fail(error.SqlLimitExceeded, "publication relation budget exceeded");
                try tables.append(self.alloc, try self.tableReferenceName());
                if (!self.take(.comma)) break;
            }
            return tables.toOwnedSlice(self.alloc);
        }

        fn subscriptionPublications(self: *Parser) Error![]const []const u8 {
            var names: std.ArrayList([]const u8) = .empty;
            while (true) {
                try self.node();
                if (names.items.len == Dialect.replication_ddl.max_members) return self.fail(error.SqlLimitExceeded, "subscription publication budget exceeded");
                const name_ = try self.identifier();
                for (names.items) |prior| if (std.mem.eql(u8, prior, name_)) return self.fail(error.SqlInvalidParameterValue, "duplicate subscription publication");
                try names.append(self.alloc, name_);
                if (!self.take(.comma)) break;
            }
            return names.toOwnedSlice(self.alloc);
        }

        fn replicationDdl(self: *Parser, subscription: bool, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            const R = Dialect.replication_ddl;
            var ddl: ast.CatalogDdl = .{ .kind = if (subscription) .subscription else .publication, .action = action, .name = undefined };
            if (action == .drop) {
                ddl.conditional = self.keyword(.@"if");
                if (ddl.conditional) try self.expectKeyword(.exists);
            }
            // Both names are database-wide objects, never schema-qualified.
            ddl.name = .{ .table = try self.identifier() };
            if (action == .drop) {
                ddl.cascade = self.ddlWord("CASCADE");
                if (!ddl.cascade) _ = self.ddlWord("RESTRICT");
                ddl.replication = if (subscription) .drop_subscription else .drop_publication;
                return ddl;
            }
            if (action == .create) {
                if (subscription) {
                    if (!self.ddlWord("CONNECTION") or !self.peek(.string)) return self.fail(error.InvalidSqlSyntax, "subscription requires CONNECTION string");
                    const connection = (try self.value()).string;
                    if (!self.ddlWord("PUBLICATION")) return self.fail(error.InvalidSqlSyntax, "subscription requires PUBLICATION");
                    const publications = try self.subscriptionPublications();
                    const options = if (self.keyword(.with)) try self.replicationOptions() else &.{};
                    _ = R.subscriptionOptions(ddl.name.table, options) catch return self.fail(error.SqlInvalidParameterValue, "invalid subscription options");
                    ddl.replication = .{ .create_subscription = .{ .connection = connection, .publications = publications, .options = options } };
                } else {
                    var create: R.PublicationCreate = .{};
                    if (self.keyword(.@"for")) {
                        if (self.keyword(.all)) {
                            if (!self.ddlWord("TABLES")) return self.fail(error.InvalidSqlSyntax, "FOR ALL requires TABLES");
                            create.all_tables = true;
                        } else {
                            try self.expectKeyword(.table);
                            create.tables = try self.publicationTables();
                        }
                    }
                    if (self.keyword(.with)) create.options = try self.replicationOptions();
                    _ = R.publicationOptions(create.options, .{}) catch return self.fail(error.SqlInvalidParameterValue, "invalid publication options");
                    ddl.replication = .{ .create_publication = create };
                }
                return ddl;
            }
            if (subscription) {
                if (self.ddlWord("ENABLE")) {
                    ddl.replication = .{ .set_subscription_enabled = true };
                } else if (self.ddlWord("DISABLE")) {
                    ddl.replication = .{ .set_subscription_enabled = false };
                } else if (self.ddlWord("REFRESH")) {
                    if (!self.ddlWord("PUBLICATION")) return self.fail(error.InvalidSqlSyntax, "REFRESH requires PUBLICATION");
                    const options = if (self.keyword(.with)) try self.replicationOptions() else &.{};
                    ddl.replication = .{ .refresh_subscription = Dialect.logical_replication.refreshOptions(options, false) catch return self.fail(error.SqlInvalidParameterValue, "invalid subscription refresh option") };
                } else {
                    const Mode = @FieldType(@FieldType(R.Syntax, "change_subscription_publications"), "mode");
                    const mode: Mode = if (self.keyword(.set)) .set else if (self.keyword(.add)) .add else if (self.keyword(.drop)) .drop else return self.fail(error.UnsupportedSqlShape, "unsupported ALTER SUBSCRIPTION operation");
                    if (mode == .set and self.peek(.lparen)) {
                        ddl.replication = .{ .alter_subscription_options = try self.replicationOptions() };
                    } else {
                        if (!self.ddlWord("PUBLICATION")) return self.fail(error.InvalidSqlSyntax, "subscription membership requires PUBLICATION");
                        const names = try self.subscriptionPublications();
                        const options = if (self.keyword(.with)) try self.replicationOptions() else &.{};
                        ddl.replication = .{ .change_subscription_publications = .{ .mode = mode, .names = names, .options = Dialect.logical_replication.refreshOptions(options, true) catch return self.fail(error.SqlInvalidParameterValue, "invalid subscription membership option") } };
                    }
                }
            } else {
                const mode: enum { add, set, drop } = if (self.keyword(.add)) .add else if (self.keyword(.set)) .set else if (self.keyword(.drop)) .drop else return self.fail(error.UnsupportedSqlShape, "unsupported ALTER PUBLICATION operation");
                if (mode == .set and self.peek(.lparen)) {
                    const options = try self.replicationOptions();
                    _ = R.publicationOptions(options, .{}) catch return self.fail(error.SqlInvalidParameterValue, "invalid publication options");
                    ddl.replication = .{ .alter_publication = .{ .options = options } };
                } else {
                    try self.expectKeyword(.table);
                    const tables = try self.publicationTables();
                    ddl.replication = .{ .alter_publication = switch (mode) {
                        .add => .{ .add_tables = tables },
                        .set => .{ .set_tables = tables },
                        .drop => .{ .drop_tables = tables },
                    } };
                }
            }
            return ddl;
        }

        fn catalogDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            const kind: @FieldType(ast.CatalogDdl, "kind") = if (self.keyword(.database)) .database else if (self.keyword(.schema)) .namespace else if (self.keyword(.tablespace)) .tablespace else if (self.keyword(.table)) .table else return self.fail(error.UnsupportedSqlShape, "expected a table, database, schema, or tablespace");
            var conditional = false;
            if ((action == .create and kind != .tablespace) or action == .drop or (action == .rename and kind == .table)) {
                conditional = self.keyword(.@"if");
                if (conditional) {
                    if (action == .create) try self.expectKeyword(.not);
                    try self.expectKeyword(.exists);
                }
            }
            var target_name: ast.Name = if (kind == .table) (if (action == .rename) try self.tableReferenceName() else try self.name()) else .{ .table = try self.identifier() };
            if (kind == .namespace and self.take(.dot)) {
                target_name.database = target_name.table;
                target_name.table = try self.identifier();
            }
            var ddl: ast.CatalogDdl = .{ .kind = kind, .action = action, .name = target_name, .conditional = conditional };
            if (action == .rename and kind == .database and (self.pos < self.tokens.len and ((self.tokens[self.pos].isKeyword(.set) and (self.pos + 1 >= self.tokens.len or !self.tokens[self.pos + 1].isKeyword(.tablespace))) or std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "RESET")))) return self.settingDefaultDdl(.database, target_name.table);
            if (action == .rename) {
                if (kind == .table and self.ddlWord("ATTACH")) {
                    try self.expectKeyword(.partition);
                    const child = try self.name();
                    ddl.action = .alter_schema;
                    ddl.partition = .{ .attach = .{ .child = child, .bounds = try self.partitionRange() } };
                    return ddl;
                }
                if (kind == .table and self.ddlWord("DETACH")) {
                    try self.expectKeyword(.partition);
                    ddl.action = .alter_schema;
                    ddl.partition = .{ .detach = try self.name() };
                    return ddl;
                }
                if (kind == .table and self.keyword(.add)) {
                    if (self.keyword(.constraint)) {
                        ddl.action = .alter_schema;
                        ddl.schema_change = try self.tableConstraint();
                        return ddl;
                    }
                    if (self.peek(.identifier) and (self.tokens[self.pos].isKeyword(.primary) or self.tokens[self.pos].isKeyword(.unique) or self.tokens[self.pos].isKeyword(.check) or self.tokens[self.pos].isKeyword(.foreign))) {
                        ddl.action = .alter_schema;
                        ddl.schema_change = generatedConstraint(try self.constraintDefinition("sql_constraint_0"));
                        return ddl;
                    }
                    _ = self.keyword(.column);
                    const column_name = try self.identifier();
                    var column = try self.columnDefinition(column_name);
                    var collation_seen = false;
                    var null_seen = false;
                    while (true) {
                        if (self.keyword(.collate)) {
                            if (collation_seen) return self.fail(error.InvalidSqlSyntax, "duplicate column collation");
                            try self.columnCollation(column);
                            collation_seen = true;
                        } else if (self.keyword(.not)) {
                            if (null_seen) return self.fail(error.InvalidSqlSyntax, "duplicate column nullability");
                            try self.expectKeyword(.null);
                            column.nullable = false;
                            null_seen = true;
                        } else if (self.keyword(.null)) {
                            if (null_seen) return self.fail(error.InvalidSqlSyntax, "duplicate column nullability");
                            null_seen = true;
                        } else if (self.keyword(.default)) {
                            if (column.default_expression != null or column.generated_expression != null or column.sequence != null) return self.fail(error.InvalidSqlSyntax, "duplicate or conflicting column default");
                            column.default_expression = try self.schemaDefault();
                        } else if (self.ddlWord("generated")) {
                            if (column.default_expression != null or column.generated_expression != null or column.sequence != null) return self.fail(error.InvalidSqlSyntax, "duplicate or conflicting generated column");
                            try self.generatedColumn(&column, null_seen and column.nullable);
                        } else if (self.keyword(.constraint)) {
                            if (column.references != null) return self.fail(error.InvalidSqlSyntax, "duplicate column REFERENCES clause");
                            column.references = (try self.foreignKeyDefinition(try self.identifier(), try self.alloc.dupe([]const u8, &.{column_name}))).add_foreign_key;
                        } else if (self.pos < self.tokens.len and !self.tokens[self.pos].owned and std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, "REFERENCES")) {
                            if (column.references != null) return self.fail(error.InvalidSqlSyntax, "duplicate column REFERENCES clause");
                            column.references = generatedConstraint(try self.foreignKeyDefinition("sql_constraint_0", try self.alloc.dupe([]const u8, &.{column_name}))).add_foreign_key;
                        } else break;
                    }
                    ddl.action = .alter_schema;
                    ddl.schema_change = .{ .add_column = column };
                } else if (kind == .table and self.keyword(.drop)) {
                    if (self.keyword(.constraint)) {
                        ddl.action = .alter_schema;
                        ddl.schema_change = .{ .drop_constraint = try self.identifier() };
                        return ddl;
                    }
                    _ = self.keyword(.column);
                    ddl.action = .alter_schema;
                    ddl.schema_change = .{ .drop_column = try self.identifier() };
                } else if (kind == .table and self.keyword(.alter)) {
                    _ = self.keyword(.column);
                    const column_name = try self.identifier();
                    ddl.action = .alter_schema;
                    if (self.ddlWord("TYPE")) {
                        const column = try self.columnDefinition(column_name);
                        if (!self.ddlWord("USING")) return self.fail(error.UnsupportedSqlShape, "ALTER TYPE requires an explicit USING expression");
                        const expression = try self.scalar(0, 0);
                        try self.checkScalarDepth(expression, 0);
                        ddl.schema_change = .{ .set_type = .{ .column = column, .using = expression } };
                    } else if (self.keyword(.set)) {
                        if (self.keyword(.not)) {
                            try self.expectKeyword(.null);
                            ddl.schema_change = .{ .set_nullability = .{ .column = column_name, .nullable = false } };
                        } else {
                            try self.expectKeyword(.default);
                            ddl.schema_change = .{ .set_default = .{ .column = column_name, .expression = try self.schemaDefault() } };
                        }
                    } else {
                        try self.expectKeyword(.drop);
                        if (self.keyword(.not)) {
                            try self.expectKeyword(.null);
                            ddl.schema_change = .{ .set_nullability = .{ .column = column_name, .nullable = true } };
                        } else {
                            try self.expectKeyword(.default);
                            ddl.schema_change = .{ .drop_default = column_name };
                        }
                    }
                } else if (kind == .table and self.ddlWord("REPLICA")) {
                    if (!self.ddlWord("IDENTITY")) return self.fail(error.InvalidSqlSyntax, "expected REPLICA IDENTITY");
                    const mode: @FieldType(ast.SchemaChange, "replica_identity") = if (self.keyword(.default)) .default else if (self.ddlWord("FULL")) .full else return self.fail(error.UnsupportedSqlShape, "supported replica identity modes are DEFAULT and FULL");
                    ddl.action = .alter_schema;
                    ddl.schema_change = .{ .replica_identity = mode };
                } else if (kind == .table and self.ddlWord("VALIDATE")) {
                    try self.expectKeyword(.constraint);
                    ddl.action = .alter_schema;
                    ddl.schema_change = .{ .validate_constraint = try self.identifier() };
                } else if (self.keyword(.rename)) {
                    if (kind == .table and self.keyword(.constraint)) {
                        const old_name = try self.identifier();
                        try self.expectKeyword(.to);
                        ddl.action = .alter_schema;
                        ddl.schema_change = .{ .rename_constraint = .{ .name = old_name, .new_name = try self.identifier() } };
                        return ddl;
                    }
                    if (kind == .table and !(self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.to))) {
                        _ = self.keyword(.column);
                        const old_name = try self.identifier();
                        try self.expectKeyword(.to);
                        ddl.action = .alter_schema;
                        ddl.schema_change = .{ .rename_column = .{ .name = old_name, .new_name = try self.identifier() } };
                        return ddl;
                    }
                    try self.expectKeyword(.to);
                    ddl.new_name = try self.identifier();
                } else if (self.keyword(.set)) {
                    try self.expectKeyword(.tablespace);
                    ddl.action = .set_tablespace;
                    ddl.tablespace = try self.identifier();
                } else return self.fail(error.UnsupportedSqlShape, "unsupported catalog ALTER operation");
            } else if (action == .create and kind == .tablespace) {
                try self.expectKeyword(.location);
                const location = try self.value();
                if (location != .string) return self.fail(error.InvalidSqlSyntax, "tablespace location must be a string literal");
                ddl.location = location.string;
            } else if (action == .create and self.keyword(.tablespace)) ddl.tablespace = try self.identifier();
            if (action == .drop and kind == .database and self.keyword(.with)) {
                try self.expect(.lparen);
                if (!self.ddlWord("FORCE")) return self.fail(error.InvalidSqlSyntax, "DROP DATABASE WITH requires FORCE");
                ddl.force = true;
                try self.expect(.rparen);
            }
            if (action == .drop and kind == .namespace) {
                ddl.cascade = self.keyword(.cascade);
                if (!ddl.cascade) _ = self.keyword(.restrict);
            }
            if (conditional and kind == .table and action == .rename and ddl.action != .alter_schema)
                return self.fail(error.UnsupportedSqlShape, "conditional catalog ALTER requires atomic missing-owner admission");
            return ddl;
        }

        fn policyDdl(self: *Parser, action: @FieldType(ast.PolicyDdl, "action")) Error!ast.PolicyDdl {
            var conditional = false;
            if (action == .drop) {
                conditional = self.keyword(.@"if");
                if (conditional) try self.expectKeyword(.exists);
            }
            var ddl: ast.PolicyDdl = .{ .action = action, .name = try self.identifier(), .table = undefined, .if_exists = conditional };
            try self.expectKeyword(.on);
            ddl.table = try self.name();
            if (action == .drop) return ddl;
            if (action == .create and self.keyword(.as)) {
                ddl.permissive = if (self.ddlWord("PERMISSIVE")) true else if (self.ddlWord("RESTRICTIVE")) false else return self.fail(error.InvalidSqlSyntax, "policy AS requires PERMISSIVE or RESTRICTIVE");
            }
            if (action == .create and self.ddlWord("FOR")) {
                ddl.command = if (self.keyword(.all)) .all else if (self.keyword(.select)) .select else if (self.keyword(.insert)) .insert else if (self.keyword(.update)) .update else if (self.keyword(.delete)) .delete else return self.fail(error.InvalidSqlSyntax, "policy FOR requires a supported command");
            }
            if (self.keyword(.to)) {
                ddl.roles_specified = true;
                var roles: std.ArrayList([]const u8) = .empty;
                var targets: std.ArrayList(ast.Authorization.Grantee) = .empty;
                while (true) {
                    if (roles.items.len >= 256) return self.fail(error.SqlLimitExceeded, "too many policy roles");
                    const public = self.ddlWord("PUBLIC");
                    const role = if (public) "PUBLIC" else try self.identifier();
                    try roles.append(self.alloc, role);
                    try targets.append(self.alloc, if (public) .public else .{ .role = role });
                    if (!self.take(.comma)) break;
                }
                ddl.roles = try roles.toOwnedSlice(self.alloc);
                ddl.role_targets = try targets.toOwnedSlice(self.alloc);
            }
            if (self.ddlWord("USING")) {
                ddl.using_specified = true;
                try self.expect(.lparen);
                ddl.using = try self.scalar(0, 0);
                try self.expect(.rparen);
            }
            if (self.keyword(.with)) {
                if (!self.keyword(.check)) return self.fail(error.InvalidSqlSyntax, "policy WITH requires CHECK");
                ddl.check_specified = true;
                try self.expect(.lparen);
                ddl.with_check = try self.scalar(0, 0);
                try self.expect(.rparen);
            }
            if (action == .create) {
                if (ddl.command == .insert and ddl.using_specified) return self.fail(error.InvalidSqlSyntax, "INSERT policy cannot have USING");
                if ((ddl.command == .select or ddl.command == .delete) and ddl.check_specified) return self.fail(error.InvalidSqlSyntax, "SELECT and DELETE policies cannot have WITH CHECK");
                const truth = try self.alloc.create(ast.Scalar);
                truth.* = .{ .literal = .{ .boolean = true } };
                if (ddl.command != .insert and !ddl.using_specified) ddl.using = truth;
                if ((ddl.command == .all or ddl.command == .insert or ddl.command == .update) and !ddl.check_specified)
                    ddl.with_check = ddl.using orelse truth;
            }
            return ddl;
        }

        fn nativeIndexTail(self: *Parser, index_name: []const u8, table_name: ast.Name, conditional: bool, concurrently: bool) Error!ast.CatalogDdl {
            try self.expect(.lparen);
            const column_name = try self.identifier();
            try self.expect(.rparen);
            var analyzer: []const u8 = "standard";
            var seen: u4 = 0;
            if (self.keyword(.with)) {
                try self.expect(.lparen);
                while (true) {
                    const key = try self.identifier();
                    try self.expect(.eq);
                    const option_value = try self.value();
                    const bit: u4 = if (std.ascii.eqlIgnoreCase(key, "analyzer")) 1 else if (std.ascii.eqlIgnoreCase(key, "scoring")) 2 else if (std.ascii.eqlIgnoreCase(key, "highlight")) 4 else if (std.ascii.eqlIgnoreCase(key, "snippet")) 8 else return self.fail(error.UnsupportedSqlShape, "unsupported native full-text index option");
                    if (seen & bit != 0) return self.fail(error.InvalidSqlSyntax, "duplicate native index option");
                    seen |= bit;
                    if (bit == 1) {
                        if (option_value != .string or !std.mem.eql(u8, option_value.string, "standard")) return self.fail(error.UnsupportedSqlShape, "SQL native full-text indexes currently require the standard analyzer");
                        analyzer = option_value.string;
                    } else if (bit == 2) {
                        if (option_value != .string or !std.ascii.eqlIgnoreCase(option_value.string, "bm25")) return self.fail(error.UnsupportedSqlShape, "native full-text scoring is BM25");
                    } else if (option_value != .boolean or !option_value.boolean) return self.fail(error.UnsupportedSqlShape, "native full-text positions support highlight and snippet together");
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
            }
            return .{ .kind = .index, .action = .create, .name = .{ .table = index_name }, .index_table = table_name, .conditional = conditional, .concurrently = concurrently, .native_index = .{ .field = column_name, .analyzer = analyzer } };
        }

        fn ginIndexTail(self: *Parser, index_name: []const u8, table_name: ast.Name, conditional: bool, concurrently: bool, unique: bool) Error!ast.CatalogDdl {
            if (unique) return self.fail(error.UnsupportedSqlShape, "GIN does not support unique indexes");
            try self.expect(.lparen);
            const column_name = try self.identifier();
            const class_name = try self.identifier();
            const operator_class = std.meta.stringToEnum(ast.NativeIndex.OperatorClass, class_name) orelse return self.fail(error.UnsupportedSqlShape, "unsupported GIN operator class");
            try self.expect(.rparen);
            if (self.keyword(.include)) return self.fail(error.UnsupportedSqlShape, "GIN does not support included columns");
            return .{ .kind = .index, .action = .create, .name = .{ .table = index_name }, .index_table = table_name, .conditional = conditional, .concurrently = concurrently, .native_index = .{ .field = column_name, .method = .gin, .operator_class = operator_class } };
        }

        fn indexDdl(self: *Parser, create: bool, unique: bool) Error!ast.CatalogDdl {
            const concurrently = self.ddlWord("concurrently");
            const conditional = self.keyword(.@"if");
            if (conditional) {
                if (create) try self.expectKeyword(.not);
                try self.expectKeyword(.exists);
            }
            if (!create) {
                var targets = std.ArrayList(ast.Name).empty;
                while (true) {
                    try self.node();
                    try targets.append(self.alloc, try self.name());
                    if (!self.take(.comma)) break;
                }
                // Retain the embedded API's explicit table-owner extension.
                if (self.keyword(.on)) {
                    if (concurrently or targets.items.len != 1 or targets.items[0].namespace != null or targets.items[0].database != null) return error.UnsupportedSqlShape;
                    const owner = try self.tableReferenceName();
                    return .{ .kind = .table, .action = .alter_schema, .name = owner, .conditional = conditional, .schema_change = .{ .drop_index = targets.items[0].table } };
                }
                const cascade = self.keyword(.cascade);
                if (!cascade) _ = self.keyword(.restrict);
                const first = targets.items[0];
                return .{ .kind = .index, .action = .drop, .name = first, .conditional = conditional, .concurrently = concurrently, .cascade = cascade, .index_targets = try targets.toOwnedSlice(self.alloc), .schema_change = .{ .drop_index = first.table } };
            }
            const index_name = try self.identifier();
            try self.expectKeyword(.on);
            const table_name = try self.tableReferenceName();
            if (self.ddlWord("USING")) {
                const method = try self.identifier();
                if (std.ascii.eqlIgnoreCase(method, "gin")) return self.ginIndexTail(index_name, table_name, conditional, concurrently, unique);
                if (std.ascii.eqlIgnoreCase(method, "antfly_full_text")) {
                    if (unique) return self.fail(error.UnsupportedSqlShape, "full-text indexes cannot enforce uniqueness");
                    return self.nativeIndexTail(index_name, table_name, conditional, concurrently);
                }
                if (!std.ascii.eqlIgnoreCase(method, "btree")) {
                    // Empty key lists are invalid even for unavailable methods.
                    // Other methods can have their own operator-class grammar;
                    // do not misdiagnose valid GIN syntax as malformed btree SQL.
                    try self.expect(.lparen);
                    if (self.take(.rparen)) return self.fail(error.InvalidSqlSyntax, "an index requires at least one key");
                    return self.fail(error.UnsupportedSqlShape, "unsupported index access method");
                }
            }
            try self.expect(.lparen);
            var keys = std.ArrayList(ast.Order).empty;
            while (true) {
                try self.node();
                const expression = try self.scalar(0, 0);
                try self.checkScalarDepth(expression, 0);
                const descending = self.keyword(.desc);
                if (!descending) _ = self.keyword(.asc);
                var nulls_first: ?bool = null;
                if (self.keyword(.nulls)) nulls_first = if (self.keyword(.first)) true else if (self.keyword(.last)) false else return self.fail(error.InvalidSqlSyntax, "expected NULLS FIRST or LAST");
                try keys.append(self.alloc, .{ .field = if (expression.* == .column) expression.column else "", .expression = if (expression.* == .column) null else expression, .descending = descending, .nulls_first = nulls_first });
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            var included = std.ArrayList([]const u8).empty;
            if (self.keyword(.include)) {
                try self.expect(.lparen);
                while (true) {
                    try self.node();
                    try included.append(self.alloc, try self.identifier());
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
            }
            const nulls_not_distinct = try self.uniqueNulls();
            if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.nulls) or self.tokens[self.pos].isKeyword(.include)))
                return self.fail(error.InvalidSqlSyntax, "duplicate or misplaced index NULLS/INCLUDE clause");
            const partial_predicate = if (self.keyword(.where)) try self.scalar(0, 0) else null;
            if (partial_predicate) |expression| try self.checkScalarDepth(expression, 0);
            return .{ .kind = .index, .action = .create, .name = .{ .table = index_name }, .index_table = table_name, .conditional = conditional, .concurrently = concurrently, .schema_change = .{ .create_index = .{ .name = index_name, .keys = try keys.toOwnedSlice(self.alloc), .include_columns = try included.toOwnedSlice(self.alloc), .unique = unique, .predicate = partial_predicate, .nulls_not_distinct = nulls_not_distinct } } };
        }

        fn schemaDefault(self: *Parser) Error!*const ast.Scalar {
            // Persistent defaults cannot capture a request's parameter values or
            // run a subquery. Keep CREATE and both ALTER paths consistent before
            // any catalog admission or physical schema publication.
            var probe = self.pos;
            while (probe < self.tokens.len and self.tokens[probe].kind == .lparen) probe += 1;
            if (probe > self.pos and probe < self.tokens.len and (self.tokens[probe].isKeyword(.select) or self.tokens[probe].isKeyword(.with)))
                return self.fail(error.UnsupportedSqlShape, "subqueries are not allowed in schema defaults");
            const result = try self.scalar(0, 0);
            try self.checkScalarDepth(result, 0);
            try self.persistentExpression(result, false);
            return result;
        }

        fn generatedColumn(self: *Parser, column: *ast.Column, explicit_null: bool) Error!void {
            const start = self.pos;
            const Generation = Dialect.column_sequences.Generation;
            const generation: Generation = if (self.ddlWord("always")) .always else by_default: {
                try self.expectKeyword(.by);
                try self.expectKeyword(.default);
                break :by_default .by_default;
            };
            try self.expectKeyword(.as);
            if (!self.ddlWord("identity")) {
                if (generation != .always) return self.fail(error.InvalidSqlSyntax, "BY DEFAULT requires AS IDENTITY");
                self.pos = start;
                column.generated_expression = try self.generatedExpression();
                return;
            }
            if (explicit_null) return self.fail(error.InvalidSqlSyntax, "identity columns cannot declare NULL");
            if (column.type != .integer) return self.fail(error.UnsupportedSqlShape, "identity requires a SMALLINT, INTEGER or BIGINT column");
            var options: ast.SequenceOptions = .{};
            if (self.take(.lparen)) {
                options = try self.sequenceOptions(.identity);
                try self.expect(.rparen);
            }
            var values = options.values;
            values.integer = switch (column.element_type orelse .int64) {
                .int16 => .int16,
                .int32 => .int32,
                .int64 => .int64,
                else => return self.fail(error.UnsupportedSqlShape, "identity requires an integer column"),
            };
            if (options.cache) |cache| values.cache = std.math.cast(u64, cache) orelse return self.fail(error.InvalidSqlSyntax, "CACHE must be positive");
            column.sequence = .{ .column = column.name, .generation = generation, .options = values };
            column.nullable = false;
        }

        fn generatedExpression(self: *Parser) Error!*const ast.Scalar {
            if (!self.ddlWord("always")) return self.fail(error.UnsupportedSqlShape, "only GENERATED ALWAYS AS stored expressions are supported");
            try self.expectKeyword(.as);
            if (self.ddlWord("identity")) return self.fail(error.UnsupportedSqlShape, "identity columns require a durable sequence allocator");
            try self.expect(.lparen);
            const result = try self.scalar(0, 0);
            try self.expect(.rparen);
            if (!self.ddlWord("stored")) return self.fail(error.UnsupportedSqlShape, "virtual generated columns require read-time expression evaluation");
            try self.checkScalarDepth(result, 0);
            try self.persistentExpression(result, true);
            return result;
        }

        // The bounded owned tree, not a token prefix, determines whether durable
        // state could capture request parameters, subqueries or row references.
        fn persistentExpression(self: *Parser, expression: *const ast.Scalar, generated: bool) Error!void {
            switch (expression.*) {
                .literal => |value_| if (value_ == .parameter) return self.fail(error.UnsupportedSqlShape, if (generated) "schema expressions cannot contain execution parameters" else "schema defaults cannot contain execution parameters"),
                .column => if (!generated) return self.fail(error.UnsupportedSqlShape, "column references are not allowed in schema defaults"),
                .unary => |part| try self.persistentExpression(part.operand, generated),
                .binary => |part| {
                    try self.persistentExpression(part.left, generated);
                    try self.persistentExpression(part.right, generated);
                },
                .cast => |part| try self.persistentExpression(part.operand, generated),
                .call => |part| {
                    if (std.mem.eql(u8, part.name, "current_schemas") or std.mem.eql(u8, part.name, "pg_current_wal_lsn") or std.mem.eql(u8, part.name, "pg_current_xact_id")) return self.fail(error.UnsupportedSqlShape, "schema expressions cannot capture session state");
                    if (part.subquery != null or part.star or part.distinct or part.filter != null or part.window != null or part.within_group != null)
                        return self.fail(error.UnsupportedSqlShape, "subqueries, aggregates and windows are not allowed in schema expressions");
                    for (part.args) |arg| try self.persistentExpression(arg, generated);
                },
                .case_when => |part| {
                    for (part.branches) |branch| {
                        try self.persistentExpression(branch.condition, generated);
                        try self.persistentExpression(branch.value, generated);
                    }
                    if (part.otherwise) |other| try self.persistentExpression(other, generated);
                },
                .in_list => |part| {
                    try self.persistentExpression(part.operand, generated);
                    for (part.values) |value_| try self.persistentExpression(value_, generated);
                },
            }
        }

        pub fn ddlWord(self: *Parser, word: []const u8) bool {
            if (self.pos >= self.tokens.len or self.tokens[self.pos].owned or !std.ascii.eqlIgnoreCase(self.tokens[self.pos].text, word)) return false;
            self.pos += 1;
            return true;
        }

        fn onCommitClause(self: *Parser) Error!?ast.RelationPopulation.OnCommit {
            if (!self.keyword(.on)) return null;
            if (!self.ddlWord("COMMIT")) return self.fail(error.InvalidSqlSyntax, "ON requires COMMIT");
            if (self.ddlWord("DROP")) return .drop;
            const action: ast.RelationPopulation.OnCommit = if (self.ddlWord("DELETE")) .delete_rows else if (self.ddlWord("PRESERVE")) .preserve_rows else return self.fail(error.InvalidSqlSyntax, "ON COMMIT requires PRESERVE ROWS, DELETE ROWS or DROP");
            if (!self.ddlWord("ROWS")) return self.fail(error.InvalidSqlSyntax, "ON COMMIT requires ROWS");
            return action;
        }

        fn triggerDdl(self: *Parser, create: bool, replace: bool) Error!ast.CatalogDdl {
            const trigger = Dialect.trigger_definition;
            const conditional = !create and self.keyword(.@"if");
            if (conditional) try self.expectKeyword(.exists);
            const label = try self.identifier();
            if (!create) {
                try self.expectKeyword(.on);
                const table = try self.name();
                const cascade = self.ddlWord("CASCADE");
                if (!cascade) _ = self.ddlWord("RESTRICT");
                return .{ .kind = .table, .action = .alter_schema, .name = table, .trigger = .{ .name = label, .table = table, .operation = .{ .drop = .{ .if_exists = conditional, .cascade = cascade } } } };
            }
            const timing: trigger.Timing = if (self.ddlWord("BEFORE")) .before else if (self.ddlWord("AFTER")) .after else return self.fail(error.UnsupportedSqlShape, "trigger timing requires BEFORE or AFTER");
            var events: trigger.Events = .{};
            var columns: std.ArrayList([]const u8) = .empty;
            while (true) {
                const event: trigger.Event = if (self.ddlWord("INSERT")) .insert else if (self.ddlWord("UPDATE")) .update else if (self.ddlWord("DELETE")) .delete else if (self.ddlWord("TRUNCATE")) .truncate else return self.fail(error.InvalidSqlSyntax, "expected trigger event");
                if (events.contains(event)) return self.fail(error.InvalidSqlSyntax, "trigger event is repeated");
                switch (event) {
                    .insert => events.insert = true,
                    .update => events.update = true,
                    .delete => events.delete = true,
                    .truncate => events.truncate = true,
                }
                if (event == .update and self.ddlWord("OF")) while (true) {
                    if (columns.items.len == 256) return self.fail(error.SqlLimitExceeded, "trigger column list exceeds configured bound");
                    try columns.append(self.alloc, try self.identifier());
                    if (!self.take(.comma)) break;
                };
                if (!self.keyword(.@"or")) break;
            }
            try self.expectKeyword(.on);
            const table = try self.name();
            var level: trigger.Level = .statement;
            if (self.ddlWord("FOR")) {
                _ = self.ddlWord("EACH");
                level = if (self.ddlWord("ROW")) .row else if (self.ddlWord("STATEMENT")) .statement else return self.fail(error.InvalidSqlSyntax, "expected ROW or STATEMENT");
            }
            if (events.truncate and level == .row) return self.fail(error.UnsupportedSqlShape, "TRUNCATE triggers must be FOR EACH STATEMENT");
            var when_sql: ?[]const u8 = null;
            const when_expression = if (self.ddlWord("WHEN")) when_clause: {
                try self.expect(.lparen);
                const source_start = self.tokens[self.pos].source_start;
                const expression = try self.scalar(0, 0);
                when_sql = try self.alloc.dupe(u8, self.source[source_start..self.tokens[self.pos - 1].source_end]);
                try self.expect(.rparen);
                try self.checkScalarDepth(expression, 0);
                try self.persistentExpression(expression, true);
                break :when_clause expression;
            } else null;
            if (!self.ddlWord("EXECUTE") or !(self.ddlWord("FUNCTION") or self.ddlWord("PROCEDURE"))) return self.fail(error.InvalidSqlSyntax, "trigger requires EXECUTE FUNCTION");
            const function = try self.name();
            try self.expect(.lparen);
            var arguments: std.ArrayList([]const u8) = .empty;
            var argument_bytes: usize = 0;
            if (!self.take(.rparen)) while (true) {
                if (arguments.items.len == 32) return self.fail(error.SqlLimitExceeded, "trigger argument count exceeds configured bound");
                const argument = if (self.peek(.string)) (try self.value()).string else if (self.peek(.identifier)) try self.identifier() else argument: {
                    const negative = self.take(.minus);
                    const positive = if (!negative) self.take(.plus) else false;
                    if (!self.peek(.number)) return self.fail(error.InvalidSqlSyntax, "trigger arguments must be strings, identifiers or numeric literals");
                    const text = self.tokens[self.pos].text;
                    self.pos += 1;
                    break :argument if (negative) try std.fmt.allocPrint(self.alloc, "-{s}", .{text}) else if (positive) try std.fmt.allocPrint(self.alloc, "+{s}", .{text}) else try self.alloc.dupe(u8, text);
                };
                argument_bytes = std.math.add(usize, argument_bytes, argument.len) catch return self.fail(error.SqlLimitExceeded, "trigger arguments exceed configured bound");
                if (argument_bytes > 64 * 1024) return self.fail(error.SqlLimitExceeded, "trigger arguments exceed configured bound");
                try arguments.append(self.alloc, argument);
                if (self.take(.rparen)) break;
                try self.expect(.comma);
            };
            const syntax: trigger.Syntax = .{ .name = label, .table = table, .operation = .{ .create = .{ .replace = replace, .timing = timing, .events = events, .level = level, .update_columns = try columns.toOwnedSlice(self.alloc), .function = function, .arguments = try arguments.toOwnedSlice(self.alloc), .predicate = when_expression, .predicate_sql = when_sql } } };
            syntax.validate() catch |err| return self.fail(switch (err) {
                error.SqlProgramLimitExceeded => error.SqlLimitExceeded,
                error.DuplicateSqlColumn => error.DuplicateSqlColumn,
                else => error.InvalidSqlTriggerDefinition,
            }, "invalid trigger definition");
            return .{ .kind = .table, .action = .alter_schema, .name = table, .trigger = syntax };
        }

        /// Definition admission is deliberately separate from routine activation.
        /// Validate the supported declaration grammar to its end before reporting
        /// a missing body. Never publish a definition or execute a valid prefix.
        fn operatorName(self: *Parser) Error!ast.Name {
            var namespace: ?[]const u8 = null;
            if (self.peek(.identifier)) {
                namespace = try self.identifier();
                try self.expect(.dot);
            }
            if (self.pos >= self.tokens.len) return self.fail(error.InvalidSqlSyntax, "expected operator name");
            const symbol_token = self.tokens[self.pos];
            if (symbol_token.kind != .custom_operator and symbol_token.kind != .eq and symbol_token.kind != .neq and symbol_token.kind != .gt and symbol_token.kind != .gte and symbol_token.kind != .lt and symbol_token.kind != .lte and symbol_token.kind != .plus and symbol_token.kind != .minus and symbol_token.kind != .star and symbol_token.kind != .slash and symbol_token.kind != .percent and symbol_token.kind != .pipe_concat and symbol_token.kind != .at_contains and symbol_token.kind != .range_overlap and symbol_token.kind != .regex_match and symbol_token.kind != .regex_imatch and symbol_token.kind != .regex_not_match and symbol_token.kind != .regex_not_imatch and symbol_token.kind != .question and symbol_token.kind != .question_all and symbol_token.kind != .question_any) return self.fail(error.InvalidSqlSyntax, "expected operator name");
            self.pos += 1;
            return .{ .namespace = namespace, .table = try self.alloc.dupe(u8, symbol_token.text) };
        }
        fn enumLabel(self: *Parser) Error![]const u8 {
            if (!self.peek(.string)) return self.fail(error.InvalidSqlSyntax, "enum labels require string literals");
            return (try self.value()).string;
        }
        fn domainCheck(self: *Parser, name_value: ?[]const u8, allow_not_valid: bool) Error!ast.DomainCheck {
            if (!self.ddlWord("CHECK")) return self.fail(error.InvalidSqlSyntax, "domain constraints require CHECK");
            try self.expect(.lparen);
            const expression = try self.scalar(0, 0);
            try self.expect(.rparen);
            try self.checkScalarDepth(expression, 0);
            try self.persistentExpression(expression, true);
            var result: ast.DomainCheck = .{ .name = name_value, .expression = expression };
            if (allow_not_valid and self.keyword(.not)) {
                if (!self.ddlWord("VALID")) return self.fail(error.InvalidSqlSyntax, "expected VALID");
                result.not_valid = true;
            }
            return result;
        }

        fn domainDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            var conditional = false;
            if (action == .drop and self.keyword(.@"if")) {
                try self.expectKeyword(.exists);
                conditional = true;
            }
            var ddl: ast.CatalogDdl = .{ .kind = .named_type, .named_type_kind = .domain, .action = action, .name = try self.name(), .conditional = conditional };
            switch (action) {
                .create => {
                    _ = self.keyword(.as);
                    const base = try self.scalarCastType();
                    var column: ast.Column = .{ .name = "value", .type = base.type, .named_type = base.named_type, .element_type = base.element_type, .numeric_modifier = base.numeric_modifier };
                    var checks: std.ArrayList(ast.DomainCheck) = .empty;
                    var has_default = false;
                    var null_clause: ?bool = null;
                    while (true) {
                        if (self.keyword(.default)) {
                            if (has_default) return self.fail(error.InvalidSqlSyntax, "multiple domain defaults");
                            has_default = true;
                            column.default_expression = try self.scalar(0, 0);
                            try self.persistentExpression(column.default_expression.?, false);
                        } else if (self.keyword(.not)) {
                            try self.expectKeyword(.null);
                            if (null_clause == true) return self.fail(error.InvalidSqlSyntax, "conflicting domain nullability");
                            null_clause = false;
                            column.nullable = false;
                        } else if (self.keyword(.null)) {
                            if (null_clause == false) return self.fail(error.InvalidSqlSyntax, "conflicting domain nullability");
                            null_clause = true;
                            column.nullable = true;
                        } else {
                            const named = self.ddlWord("CONSTRAINT");
                            const name_value = if (named) try self.identifier() else null;
                            if (!named and !self.ddlWord("CHECK")) break;
                            if (!named) self.pos -= 1;
                            if (checks.items.len >= Dialect.domain_types.max_checks) return self.fail(error.SqlLimitExceeded, "domain constraint count limit exceeded");
                            try checks.append(self.alloc, try self.domainCheck(name_value, false));
                        }
                    }
                    ddl.domain_definition = .{ .create = .{ .base = column, .checks = try checks.toOwnedSlice(self.alloc) } };
                },
                .alter_schema => {
                    if (self.keyword(.set)) {
                        if (self.keyword(.not)) {
                            try self.expectKeyword(.null);
                            ddl.domain_definition = .{ .set_not_null = true };
                        } else {
                            try self.expectKeyword(.default);
                            const expression = try self.scalar(0, 0);
                            try self.persistentExpression(expression, false);
                            ddl.domain_definition = .{ .set_default = expression };
                        }
                    } else if (self.keyword(.drop)) {
                        if (self.keyword(.not)) {
                            try self.expectKeyword(.null);
                            ddl.domain_definition = .{ .set_not_null = false };
                        } else if (self.keyword(.default)) {
                            ddl.domain_definition = .{ .set_default = null };
                        } else {
                            if (!self.ddlWord("CONSTRAINT")) return self.fail(error.InvalidSqlSyntax, "expected domain constraint");
                            const if_exists = self.keyword(.@"if");
                            if (if_exists) try self.expectKeyword(.exists);
                            const name_value = try self.identifier();
                            const cascade = self.ddlWord("CASCADE");
                            if (!cascade) _ = self.ddlWord("RESTRICT");
                            ddl.domain_definition = .{ .drop_check = .{ .name = name_value, .if_exists = if_exists, .cascade = cascade } };
                        }
                    } else if (self.keyword(.add)) {
                        const named = self.ddlWord("CONSTRAINT");
                        const name_value = if (named) try self.identifier() else null;
                        ddl.domain_definition = .{ .add_check = try self.domainCheck(name_value, true) };
                    } else if (self.ddlWord("VALIDATE")) {
                        if (!self.ddlWord("CONSTRAINT")) return self.fail(error.InvalidSqlSyntax, "expected CONSTRAINT");
                        ddl.domain_definition = .{ .validate_check = try self.identifier() };
                    } else return self.fail(error.UnsupportedSqlShape, "this domain alteration requires a catalog transformation");
                },
                .drop => {
                    ddl.cascade = self.ddlWord("CASCADE");
                    if (!ddl.cascade) _ = self.ddlWord("RESTRICT");
                },
                else => unreachable,
            }
            return ddl;
        }

        fn enumDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            var conditional = false;
            if (action == .drop and self.keyword(.@"if")) {
                try self.expectKeyword(.exists);
                conditional = true;
            }
            var ddl: ast.CatalogDdl = .{ .kind = .named_type, .action = action, .name = try self.name(), .conditional = conditional };
            switch (action) {
                .create => {
                    try self.expectKeyword(.as);
                    if (!self.ddlWord("ENUM")) return self.fail(error.UnsupportedSqlShape, "this named type definition is not supported");
                    try self.expect(.lparen);
                    var labels: std.ArrayList([]const u8) = .empty;
                    if (!self.take(.rparen)) while (true) {
                        if (labels.items.len >= Dialect.named_types.max_labels) return self.fail(error.SqlLimitExceeded, "enum label count limit exceeded");
                        try labels.append(self.alloc, try self.enumLabel());
                        if (self.take(.rparen)) break;
                        try self.expect(.comma);
                    };
                    ddl.enum_definition = .{ .create = try labels.toOwnedSlice(self.alloc) };
                },
                .alter_schema => {
                    try self.expectKeyword(.add);
                    if (!self.ddlWord("VALUE")) return self.fail(error.InvalidSqlSyntax, "expected VALUE");
                    const if_not_exists = self.keyword(.@"if");
                    if (if_not_exists) {
                        try self.expectKeyword(.not);
                        try self.expectKeyword(.exists);
                    }
                    const label = try self.enumLabel();
                    const placement: Dialect.named_types.Placement = if (self.ddlWord("BEFORE")) .{ .before = try self.enumLabel() } else if (self.ddlWord("AFTER")) .{ .after = try self.enumLabel() } else .end;
                    ddl.enum_definition = .{ .add = .{ .label = label, .placement = placement, .if_not_exists = if_not_exists } };
                },
                .drop => {
                    ddl.cascade = self.ddlWord("CASCADE");
                    if (!ddl.cascade) _ = self.ddlWord("RESTRICT");
                },
                else => unreachable,
            }
            return ddl;
        }
        fn collationDdl(self: *Parser, action: @FieldType(ast.CatalogDdl, "action")) Error!ast.CatalogDdl {
            const conditional = self.keyword(.@"if");
            if (conditional) {
                if (action == .create) try self.expectKeyword(.not);
                try self.expectKeyword(.exists);
            }
            var ddl: ast.CatalogDdl = .{ .kind = .collation, .action = action, .name = try self.name(), .conditional = conditional };
            if (action == .drop) {
                ddl.cascade = self.ddlWord("CASCADE");
                if (!ddl.cascade) _ = self.ddlWord("RESTRICT");
                return ddl;
            }
            if (action == .rename) {
                if (conditional or !self.keyword(.rename)) return self.fail(error.UnsupportedSqlShape, "ALTER COLLATION requires RENAME TO");
                try self.expectKeyword(.to);
                ddl.new_name = try self.identifier();
                return ddl;
            }
            try self.expect(.lparen);
            var locale: ?[]const u8 = null;
            var provider: bool = false;
            var deterministic_seen: bool = false;
            while (true) {
                const key = try self.identifier();
                try self.expect(.eq);
                if (std.ascii.eqlIgnoreCase(key, "provider")) {
                    if (provider) return self.fail(error.InvalidSqlSyntax, "duplicate collation provider");
                    if (!self.ddlWord("ICU")) return self.fail(error.UnsupportedSqlShape, "collation requires the native ICU provider");
                    provider = true;
                } else if (std.ascii.eqlIgnoreCase(key, "locale")) {
                    if (locale != null or !self.peek(.string)) return self.fail(error.InvalidSqlSyntax, "collation requires one locale string");
                    locale = (try self.value()).string;
                } else if (std.ascii.eqlIgnoreCase(key, "deterministic")) {
                    if (deterministic_seen) return self.fail(error.InvalidSqlSyntax, "duplicate collation determinism");
                    const deterministic = try self.value();
                    if (deterministic != .boolean) return self.fail(error.InvalidSqlSyntax, "collation determinism requires a boolean");
                    if (!deterministic.boolean) return self.fail(error.UnsupportedSqlShape, "nondeterministic SQL collation consumers require their native hashing and pattern contracts");
                    deterministic_seen = true;
                } else return self.fail(error.UnsupportedSqlShape, "collation option requires a native provider contract");
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            if (!provider or locale == null) return self.fail(error.InvalidSqlSyntax, "ICU collation requires provider and locale");
            ddl.collation_definition = .{ .locale = locale.? };
            return ddl;
        }

        fn castDdl(self: *Parser, creating: bool) Error!ast.CatalogDdl {
            const conditional = !creating and self.keyword(.@"if");
            if (conditional) try self.expectKeyword(.exists);
            try self.expect(.lparen);
            const source = try self.castType();
            try self.expectKeyword(.as);
            const target = try self.castType();
            try self.expect(.rparen);
            if (source.numeric_modifier != null or target.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "cast identities require unmodified type domains");
            var result: ast.CatalogDdl = .{ .kind = .cast, .action = if (creating) .create else .drop, .name = .{ .table = "$cast" }, .conditional = conditional, .cast_definition = .{
                .source = .{ .kind = source.type, .element_type = source.element_type, .temporal_kind = source.temporal_kind },
                .target = .{ .kind = target.type, .element_type = target.element_type, .temporal_kind = target.temporal_kind },
            } };
            if (!creating) {
                result.cascade = self.ddlWord("CASCADE");
                if (!result.cascade) _ = self.ddlWord("RESTRICT");
                return result;
            }
            if (self.ddlWord("WITHOUT")) {
                if (!self.ddlWord("FUNCTION")) return self.fail(error.InvalidSqlSyntax, "expected FUNCTION");
                result.cast_definition.?.method = .binary;
            } else {
                try self.expectKeyword(.with);
                if (self.ddlWord("INOUT")) {
                    result.cast_definition.?.method = .inout;
                } else {
                    if (!self.ddlWord("FUNCTION")) return self.fail(error.InvalidSqlSyntax, "expected FUNCTION or INOUT");
                    result.cast_definition.?.function = try self.name();
                    if (self.take(.lparen)) {
                        var signature: std.ArrayList(ast.RoutineDefinition.Type) = .empty;
                        if (!self.take(.rparen)) while (true) {
                            if (signature.items.len >= 3) return self.fail(error.InvalidSqlSyntax, "cast functions take at most three arguments");
                            const argument = try self.castType();
                            if (argument.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "cast function signature requires unmodified types");
                            try signature.append(self.alloc, .{ .kind = argument.type, .element_type = argument.element_type, .temporal_kind = argument.temporal_kind });
                            if (self.take(.rparen)) break;
                            try self.expect(.comma);
                        };
                        result.routine_signature = try signature.toOwnedSlice(self.alloc);
                    }
                }
            }
            if (self.keyword(.as)) {
                result.cast_definition.?.context = if (self.ddlWord("ASSIGNMENT")) .assignment else if (self.ddlWord("IMPLICIT")) .implicit else return self.fail(error.InvalidSqlSyntax, "expected ASSIGNMENT or IMPLICIT");
            }
            return result;
        }
        fn aggregateDdl(self: *Parser, creating: bool, replace: bool) Error!ast.CatalogDdl {
            const conditional = !creating and self.keyword(.@"if");
            if (conditional) try self.expectKeyword(.exists);
            const name_value = try self.name();
            try self.expect(.lparen);
            var arguments: std.ArrayList(ast.RoutineDefinition.Type) = .empty;
            if (!self.take(.rparen)) while (true) {
                if (arguments.items.len >= 99) return self.fail(error.SqlLimitExceeded, "aggregate input limit exceeded");
                const declared = try self.castType();
                if (declared.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "aggregate signature modifiers require declaration notices");
                try arguments.append(self.alloc, .{ .kind = declared.type, .element_type = declared.element_type, .temporal_kind = declared.temporal_kind });
                if (self.take(.rparen)) break;
                try self.expect(.comma);
            };
            var result: ast.CatalogDdl = .{ .kind = .aggregate, .action = if (creating) .create else .drop, .name = name_value, .conditional = conditional, .routine_signature = try arguments.toOwnedSlice(self.alloc) };
            if (!creating) {
                result.cascade = self.keyword(.cascade);
                if (!result.cascade) _ = self.keyword(.restrict);
                return result;
            }
            try self.expect(.lparen);
            var state: ?ast.RoutineDefinition.Type = null;
            var transition: ?ast.Name = null;
            var final: ?ast.Name = null;
            var initial: ?[]const u8 = null;
            var seen: u4 = 0;
            while (true) {
                const option = try self.identifier();
                const bit: u4 = if (std.ascii.eqlIgnoreCase(option, "SFUNC")) 1 else if (std.ascii.eqlIgnoreCase(option, "STYPE")) 2 else if (std.ascii.eqlIgnoreCase(option, "FINALFUNC")) 4 else if (std.ascii.eqlIgnoreCase(option, "INITCOND")) 8 else return self.fail(error.UnsupportedSqlShape, "aggregate option requires retained execution semantics");
                if (seen & bit != 0) return self.fail(error.InvalidSqlSyntax, "duplicate aggregate option");
                seen |= bit;
                try self.expect(.eq);
                switch (bit) {
                    1 => transition = try self.name(),
                    2 => {
                        const declared = try self.castType();
                        if (declared.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "aggregate state modifiers require declaration notices");
                        state = .{ .kind = declared.type, .element_type = declared.element_type, .temporal_kind = declared.temporal_kind };
                    },
                    4 => final = try self.name(),
                    8 => {
                        try self.expect(.string);
                        initial = try self.alloc.dupe(u8, self.tokens[self.pos - 1].text);
                    },
                    else => unreachable,
                }
                if (self.take(.rparen)) break;
                try self.expect(.comma);
            }
            if (state == null or transition == null or result.routine_signature.?.len == 0) return self.fail(error.UnsupportedSqlShape, "an ordinary aggregate requires inputs STYPE and SFUNC");
            result.aggregate_definition = .{ .state = state.?, .transition = transition.?, .final = final, .initial = initial, .replace = replace };
            return result;
        }

        fn operatorDdl(self: *Parser, creating: bool) Error!ast.CatalogDdl {
            const conditional = !creating and self.keyword(.@"if");
            if (conditional) try self.expectKeyword(.exists);
            const operator_name = try self.operatorName();
            try self.expect(.lparen);
            var types: [2]ast.RoutineDefinition.Type = undefined;
            var seen: u3 = 0;
            var implementation: ?ast.Name = null;
            if (creating) {
                while (true) {
                    const option = try self.identifier();
                    try self.expect(.eq);
                    const bit: u3 = if (std.ascii.eqlIgnoreCase(option, "FUNCTION") or std.ascii.eqlIgnoreCase(option, "PROCEDURE")) 1 else if (std.ascii.eqlIgnoreCase(option, "LEFTARG")) 2 else if (std.ascii.eqlIgnoreCase(option, "RIGHTARG")) 4 else return self.fail(error.UnsupportedSqlShape, "operator option requires native planner semantics");
                    if (seen & bit != 0) return self.fail(error.InvalidSqlSyntax, "duplicate operator option");
                    seen |= bit;
                    if (bit == 1) implementation = try self.name() else {
                        const kind = try self.castType();
                        if (kind.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "operator modifiers require declaration notices");
                        types[if (bit == 2) @as(usize, 0) else 1] = .{ .kind = kind.type, .element_type = kind.element_type, .temporal_kind = kind.temporal_kind };
                    }
                    if (self.take(.rparen)) break;
                    try self.expect(.comma);
                }
                if (seen != 7) return self.fail(error.UnsupportedSqlShape, "a binary operator requires FUNCTION LEFTARG and RIGHTARG");
            } else {
                for (&types, 0..) |*kind, ordinal| {
                    const declared = try self.castType();
                    if (declared.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "operator modifiers require declaration notices");
                    kind.* = .{ .kind = declared.type, .element_type = declared.element_type, .temporal_kind = declared.temporal_kind };
                    if (ordinal == 0) try self.expect(.comma);
                }
                try self.expect(.rparen);
            }
            const cascade = !creating and self.keyword(.cascade);
            if (!creating and !cascade) _ = self.keyword(.restrict);
            return .{ .kind = .operator, .action = if (creating) .create else .drop, .name = operator_name, .conditional = conditional, .cascade = cascade, .routine_signature = try self.alloc.dupe(ast.RoutineDefinition.Type, &types), .operator_function = implementation };
        }

        fn routineDrop(self: *Parser, procedure: bool) Error!ast.CatalogDdl {
            return self.routineReference(procedure, false);
        }

        fn routineReference(self: *Parser, procedure: bool, annotation: bool) Error!ast.CatalogDdl {
            const conditional = !annotation and self.keyword(.@"if");
            if (conditional) try self.expectKeyword(.exists);
            const name_value = try self.name();
            var signature: ?[]const ast.RoutineDefinition.Type = null;
            if (self.take(.lparen)) {
                var types: std.ArrayList(ast.RoutineDefinition.Type) = .empty;
                if (!self.take(.rparen)) while (true) {
                    if (types.items.len >= 100) return self.fail(error.SqlLimitExceeded, "function signature exceeds argument limit");
                    const declared = try self.castType();
                    if (declared.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "function signature modifiers require declaration notices");
                    try types.append(self.alloc, .{ .kind = declared.type, .element_type = declared.element_type, .temporal_kind = declared.temporal_kind });
                    if (self.take(.rparen)) break;
                    try self.expect(.comma);
                };
                signature = try types.toOwnedSlice(self.alloc);
            }
            const cascade = !annotation and self.ddlWord("CASCADE");
            if (!annotation and !cascade) _ = self.ddlWord("RESTRICT");
            return .{ .kind = if (procedure) .procedure else .function, .action = .drop, .name = name_value, .routine_signature = signature, .conditional = conditional, .cascade = cascade };
        }

        fn routineAdmission(self: *Parser, procedure: bool, replace: bool) Error!ast.Statement {
            const name_value = try self.name();
            try self.expect(.lparen);
            var arguments: std.ArrayList(ast.RoutineDefinition.Argument) = .empty;
            var names: std.StringHashMapUnmanaged(void) = .empty;
            if (!self.take(.rparen)) while (true) {
                if (arguments.items.len >= 100) return self.fail(error.SqlLimitExceeded, "functions cannot have more than 100 arguments");
                const start = self.pos;
                const diagnostic = self.diagnostic.*;
                var arg_name: ?[]const u8 = null;
                const declared = self.castType() catch |err| named: {
                    if (err != error.UnsupportedSqlShape) return err;
                    self.pos = start;
                    self.diagnostic.* = diagnostic;
                    arg_name = try self.identifier();
                    break :named try self.castType();
                };
                if (declared.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "routine type modifiers require declaration notices");
                if (arg_name) |argument_name| if ((try names.getOrPut(self.alloc, argument_name)).found_existing) return self.fail(error.InvalidSqlSyntax, "duplicate function parameter name");
                try arguments.append(self.alloc, .{ .name = arg_name, .type = .{ .kind = declared.type, .element_type = declared.element_type, .temporal_kind = declared.temporal_kind } });
                if (self.take(.rparen)) break;
                try self.expect(.comma);
            };
            var result: ?ast.RoutineDefinition.Type = null;
            var returns_trigger = false;
            if (!procedure) {
                if (!self.ddlWord("RETURNS")) return self.fail(error.InvalidSqlSyntax, "a function requires RETURNS");
                returns_trigger = self.ddlWord("TRIGGER");
                if (!returns_trigger and !self.ddlWord("VOID")) {
                    const declared = try self.castType();
                    if (declared.numeric_modifier != null) return self.fail(error.UnsupportedSqlShape, "routine type modifiers require declaration notices");
                    result = .{ .kind = declared.type, .element_type = declared.element_type, .temporal_kind = declared.temporal_kind };
                }
            }
            var language: ?[]const u8 = null;
            var body: ?[]const u8 = null;
            var planner_support: ?ast.Name = null;
            var strict = false;
            var volatility: @FieldType(ast.RoutineDefinition, "volatility") = .@"volatile";
            var supported = procedure or result != null or returns_trigger;
            var seen: u16 = 0;
            while (self.pos < self.tokens.len and !self.peek(.semicolon)) {
                var option: u4 = undefined;
                if (self.ddlWord("LANGUAGE")) {
                    option = 0;
                    language = try self.identifier();
                } else if (self.ddlWord("AS")) {
                    option = 1;
                    if (!self.peek(.string)) return self.fail(error.InvalidSqlSyntax, "AS requires a function body");
                    body = self.tokens[self.pos].text;
                    self.pos += 1;
                    if (self.take(.comma)) {
                        try self.expect(.string);
                        supported = false;
                    }
                } else if (self.ddlWord("IMMUTABLE") or self.ddlWord("STABLE") or self.ddlWord("VOLATILE")) {
                    option = 2;
                    const word = self.tokens[self.pos - 1].text;
                    volatility = if (std.ascii.eqlIgnoreCase(word, "IMMUTABLE")) .immutable else if (std.ascii.eqlIgnoreCase(word, "STABLE")) .stable else .@"volatile";
                } else if (self.ddlWord("EXTERNAL") or self.ddlWord("SECURITY")) {
                    option = 3;
                    if (std.ascii.eqlIgnoreCase(self.tokens[self.pos - 1].text, "EXTERNAL")) {
                        if (!self.ddlWord("SECURITY")) return self.fail(error.InvalidSqlSyntax, "EXTERNAL requires SECURITY");
                    }
                    if (self.ddlWord("DEFINER")) {
                        supported = false;
                    } else if (!self.ddlWord("INVOKER")) return self.fail(error.InvalidSqlSyntax, "SECURITY requires DEFINER or INVOKER");
                } else if (self.ddlWord("STRICT") or self.ddlWord("CALLED") or self.ddlWord("RETURNS")) {
                    option = 4;
                    strict = !std.ascii.eqlIgnoreCase(self.tokens[self.pos - 1].text, "CALLED");
                    if (std.ascii.eqlIgnoreCase(self.tokens[self.pos - 1].text, "CALLED")) {
                        if (!self.ddlWord("ON")) return self.fail(error.InvalidSqlSyntax, "CALLED requires ON NULL INPUT");
                        if (!self.ddlWord("NULL") or !self.ddlWord("INPUT")) return self.fail(error.InvalidSqlSyntax, "CALLED requires ON NULL INPUT");
                    } else if (std.ascii.eqlIgnoreCase(self.tokens[self.pos - 1].text, "RETURNS")) {
                        if (!self.ddlWord("NULL") or !self.ddlWord("ON") or !self.ddlWord("NULL") or !self.ddlWord("INPUT")) return self.fail(error.InvalidSqlSyntax, "RETURNS requires NULL ON NULL INPUT");
                    }
                } else if (self.ddlWord("PARALLEL")) {
                    supported = false;
                    option = 5;
                    if (!self.ddlWord("SAFE") and !self.ddlWord("RESTRICTED") and !self.ddlWord("UNSAFE")) return self.fail(error.InvalidSqlSyntax, "invalid PARALLEL option");
                } else if (self.ddlWord("COST") or self.ddlWord("ROWS")) {
                    supported = false;
                    option = if (std.ascii.eqlIgnoreCase(self.tokens[self.pos - 1].text, "COST")) 6 else 7;
                    try self.expect(.number);
                } else if (self.ddlWord("WINDOW")) {
                    option = 8;
                    supported = false;
                } else if (self.ddlWord("LEAKPROOF") or self.ddlWord("NOT")) {
                    option = 9;
                    supported = false;
                    if (self.tokens[self.pos - 1].isKeyword(.not) and !self.ddlWord("LEAKPROOF")) return self.fail(error.InvalidSqlSyntax, "NOT requires LEAKPROOF");
                } else if (self.ddlWord("SUPPORT")) {
                    option = 10;
                    planner_support = try self.name();
                    if (procedure) return self.fail(error.SqlInvalidFunctionDefinition, "invalid attribute in procedure definition");
                } else if (self.ddlWord("TRANSFORM")) {
                    option = 11;
                    supported = false;
                    while (true) {
                        if (!self.ddlWord("FOR") or !self.ddlWord("TYPE")) return self.fail(error.InvalidSqlSyntax, "each TRANSFORM entry requires FOR TYPE");
                        _ = try self.name();
                        if (!self.take(.comma)) break;
                    }
                } else if (self.ddlWord("SET")) {
                    supported = false;
                    _ = try self.name();
                    if (self.ddlWord("FROM")) {
                        if (!self.ddlWord("CURRENT")) return self.fail(error.InvalidSqlSyntax, "SET FROM requires CURRENT");
                    } else {
                        if (!self.ddlWord("TO") and !self.take(.eq)) return self.fail(error.InvalidSqlSyntax, "SET requires TO or equals");
                        while (true) {
                            if (!self.take(.string) and !self.take(.number)) _ = try self.identifier();
                            if (!self.take(.comma)) break;
                        }
                    }
                    continue;
                } else return self.fail(error.UnsupportedSqlShape, "routine option is not supported");
                const bit = @as(u16, 1) << option;
                if (seen & bit != 0) return self.fail(error.InvalidSqlSyntax, "conflicting or redundant routine options");
                seen |= bit;
            }
            _ = self.take(.semicolon);
            if (self.pos != self.tokens.len) return self.fail(error.InvalidSqlSyntax, "submit one routine definition");
            // Language lookup and validation must precede body validation. Only a
            // built-in supported language can produce this definitive diagnostic.
            if (planner_support == null) if (language) |name_| if (std.mem.eql(u8, name_, "plpgsql") or std.mem.eql(u8, name_, "sql")) {
                if (body == null) return self.fail(error.SqlInvalidFunctionDefinition, "no function body specified");
            };
            if (planner_support == null and returns_trigger and language != null) {
                if (std.mem.eql(u8, language.?, "sql")) return self.fail(error.SqlTriggerSqlLanguage, "SQL functions cannot return type trigger");
                if (std.mem.eql(u8, language.?, "plpgsql") and arguments.items.len != 0) return self.fail(error.SqlTriggerDeclaredArguments, "trigger functions cannot have declared arguments");
            }
            if (supported and language != null and (body != null or planner_support != null) and (std.mem.eql(u8, language.?, "sql") or ((procedure or returns_trigger) and std.mem.eql(u8, language.?, "plpgsql"))))
                return .{ .catalog_ddl = .{ .kind = if (procedure) .procedure else .function, .action = .create, .name = name_value, .routine = .{ .arguments = try arguments.toOwnedSlice(self.alloc), .result = result, .returns_trigger = returns_trigger, .language = if (std.mem.eql(u8, language.?, "sql")) .sql else .plpgsql, .body = if (body) |text| try self.alloc.dupe(u8, text) else null, .planner_support = planner_support, .replace = replace, .strict = strict, .volatility = volatility } } };
            return self.fail(error.UnsupportedSqlShape, "routine language or execution options are not supported");
        }

        const UniqueColumnList = struct { columns: []const []const u8, without_overlaps_column: ?[]const u8 = null };

        fn ddlColumnList(self: *Parser) Error![]const []const u8 {
            return (try self.ddlColumnListMode(false)).columns;
        }

        fn ddlUniqueColumnList(self: *Parser) Error!UniqueColumnList {
            return self.ddlColumnListMode(true);
        }

        fn ddlColumnListMode(self: *Parser, temporal_unique: bool) Error!UniqueColumnList {
            try self.expect(.lparen);
            var columns = std.ArrayList([]const u8).empty;
            var period: ?[]const u8 = null;
            while (true) {
                try self.node();
                const column = try self.identifier();
                try columns.append(self.alloc, column);
                if (temporal_unique and self.keyword(.without)) {
                    try self.expectKeyword(.overlaps);
                    period = column;
                    break;
                }
                if (!self.take(.comma)) break;
            }
            try self.expect(.rparen);
            return .{ .columns = try columns.toOwnedSlice(self.alloc), .without_overlaps_column = period };
        }

        fn foreignKeyAction(self: *Parser) Error![]const u8 {
            if (self.keyword(.cascade)) return "cascade";
            if (self.keyword(.restrict)) return "restrict";
            if (self.keyword(.set)) {
                try self.expectKeyword(.null);
                return "set_null";
            }
            if (self.ddlWord("NO") and self.ddlWord("ACTION")) return "no_action";
            return self.fail(error.UnsupportedSqlShape, "unsupported foreign key action");
        }

        fn generatedConstraint(change: ast.SchemaChange) ast.SchemaChange {
            var result = change;
            switch (result) {
                .add_unique => |*rule| rule.name_generated = true,
                .add_check => |*rule| rule.name_generated = true,
                .add_foreign_key => |*rule| rule.name_generated = true,
                else => unreachable,
            }
            return result;
        }

        fn tableConstraint(self: *Parser) Error!ast.SchemaChange {
            const constraint_name = try self.identifier();
            return self.constraintDefinition(constraint_name);
        }

        fn uniqueNulls(self: *Parser) Error!bool {
            if (!self.keyword(.nulls)) return false;
            const not_distinct = self.keyword(.not);
            try self.expectKeyword(.distinct);
            return not_distinct;
        }

        fn uniqueTiming(self: *Parser, change: ast.SchemaChange) Error!ast.SchemaChange {
            var result = change;
            if (self.ddlWord("INCLUDE")) result.add_unique.include_columns = try self.ddlColumnList();
            var timing_seen = false;
            var deferrable_seen = false;
            while (true) {
                if (self.keyword(.deferrable)) {
                    if (deferrable_seen) return self.fail(error.InvalidSqlSyntax, "duplicate DEFERRABLE clause");
                    deferrable_seen = true;
                    result.add_unique.deferrable = true;
                } else if (self.pos + 1 < self.tokens.len and self.tokens[self.pos].isKeyword(.not) and self.tokens[self.pos + 1].isKeyword(.deferrable)) {
                    if (deferrable_seen) return self.fail(error.InvalidSqlSyntax, "duplicate DEFERRABLE clause");
                    deferrable_seen = true;
                    self.pos += 2;
                } else if (self.ddlWord("INITIALLY")) {
                    if (timing_seen) return self.fail(error.InvalidSqlSyntax, "duplicate INITIALLY clause");
                    timing_seen = true;
                    result.add_unique.timing = if (self.keyword(.deferred)) "deferred" else if (self.keyword(.immediate)) "immediate" else return self.fail(error.InvalidSqlSyntax, "invalid constraint timing");
                } else break;
            }
            if (std.mem.eql(u8, result.add_unique.timing, "deferred") and !result.add_unique.deferrable) return self.fail(error.InvalidSqlSyntax, "INITIALLY DEFERRED requires DEFERRABLE");
            if (self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.nulls)) return self.fail(error.InvalidSqlSyntax, "constraint NULLS clause must follow UNIQUE");
            return result;
        }

        fn inlineConstraint(self: *Parser, constraint_name: []const u8, column: []const u8) Error!ast.SchemaChange {
            const columns = try self.alloc.dupe([]const u8, &.{column});
            if (self.keyword(.primary)) {
                try self.expectKeyword(.key);
                return self.uniqueTiming(.{ .add_unique = .{ .name = constraint_name, .columns = columns, .primary = true } });
            }
            if (self.keyword(.unique)) {
                const nulls_not_distinct = try self.uniqueNulls();
                return self.uniqueTiming(.{ .add_unique = .{ .name = constraint_name, .columns = columns, .nulls_not_distinct = nulls_not_distinct } });
            }
            if (self.peek(.identifier) and self.tokens[self.pos].isKeyword(.check)) return self.constraintDefinition(constraint_name);
            return self.foreignKeyDefinition(constraint_name, columns);
        }

        fn constraintDefinition(self: *Parser, constraint_name: []const u8) Error!ast.SchemaChange {
            if (self.keyword(.primary)) {
                try self.expectKeyword(.key);
                const list = try self.ddlUniqueColumnList();
                return self.uniqueTiming(.{ .add_unique = .{ .name = constraint_name, .columns = list.columns, .without_overlaps_column = list.without_overlaps_column, .primary = true } });
            }
            if (self.keyword(.unique)) {
                const nulls_not_distinct = try self.uniqueNulls();
                const list = try self.ddlUniqueColumnList();
                return self.uniqueTiming(.{ .add_unique = .{ .name = constraint_name, .columns = list.columns, .without_overlaps_column = list.without_overlaps_column, .nulls_not_distinct = nulls_not_distinct } });
            }
            if (self.keyword(.check)) {
                try self.expect(.lparen);
                const expression = try self.scalar(0, 0);
                try self.checkScalarDepth(expression, 0);
                try self.expect(.rparen);
                const not_valid = self.keyword(.not);
                if (not_valid and !self.ddlWord("VALID")) return self.fail(error.InvalidSqlSyntax, "expected NOT VALID after CHECK");
                return .{ .add_check = .{ .name = constraint_name, .expression = expression, .not_valid = not_valid } };
            }
            try self.expectKeyword(.foreign);
            try self.expectKeyword(.key);
            const columns = try self.ddlColumnList();
            return self.foreignKeyDefinition(constraint_name, columns);
        }

        fn foreignKeyDefinition(self: *Parser, constraint_name: []const u8, columns: []const []const u8) Error!ast.SchemaChange {
            if (!self.ddlWord("REFERENCES")) return self.fail(error.InvalidSqlSyntax, "expected REFERENCES");
            const parent = try self.name();
            var foreign: @FieldType(ast.SchemaChange, "add_foreign_key") = .{ .name = constraint_name, .columns = columns, .parent = parent, .parent_columns = try self.ddlColumnList() };
            var on_delete = false;
            var on_update = false;
            var match_seen = false;
            var deferrable_seen = false;
            var timing_seen = false;
            while (true) {
                if (self.keyword(.on)) {
                    if (self.keyword(.delete)) {
                        if (on_delete) return self.fail(error.InvalidSqlSyntax, "duplicate ON DELETE action");
                        on_delete = true;
                        foreign.on_delete = try self.foreignKeyAction();
                    } else {
                        try self.expectKeyword(.update);
                        if (on_update) return self.fail(error.InvalidSqlSyntax, "duplicate ON UPDATE action");
                        on_update = true;
                        foreign.on_update = try self.foreignKeyAction();
                    }
                } else if (self.ddlWord("MATCH")) {
                    if (match_seen) return self.fail(error.InvalidSqlSyntax, "duplicate MATCH clause");
                    match_seen = true;
                    foreign.match = if (self.ddlWord("SIMPLE")) "simple" else if (self.ddlWord("FULL")) "full" else if (self.ddlWord("PARTIAL")) "partial" else return self.fail(error.InvalidSqlSyntax, "invalid MATCH clause");
                } else if (self.keyword(.deferrable)) {
                    if (deferrable_seen) return self.fail(error.InvalidSqlSyntax, "duplicate DEFERRABLE clause");
                    deferrable_seen = true;
                    foreign.deferrable = true;
                } else if (self.ddlWord("INITIALLY")) {
                    if (timing_seen) return self.fail(error.InvalidSqlSyntax, "duplicate INITIALLY clause");
                    timing_seen = true;
                    foreign.timing = if (self.keyword(.deferred)) "deferred" else if (self.keyword(.immediate)) "immediate" else return self.fail(error.InvalidSqlSyntax, "invalid constraint timing");
                } else break;
            }
            if (self.keyword(.not)) {
                if (!self.ddlWord("VALID")) return self.fail(error.InvalidSqlSyntax, "expected NOT VALID after foreign key");
                foreign.not_valid = true;
            }
            if (std.mem.eql(u8, foreign.timing, "deferred") and !foreign.deferrable) return self.fail(error.InvalidSqlSyntax, "INITIALLY DEFERRED requires DEFERRABLE");
            return .{ .add_foreign_key = foreign };
        }

        fn preparedGid(self: *Parser) Error![]const u8 {
            const value_ = try self.value();
            if (value_ != .string) return self.fail(error.InvalidSqlSyntax, "prepared transaction requires a string GID");
            return value_.string;
        }

        fn copyString(self: *Parser) Error![]const u8 {
            const value_ = try self.value();
            if (value_ != .string) return self.fail(error.InvalidSqlSyntax, "COPY option requires a string");
            return value_.string;
        }

        fn copyByte(self: *Parser) Error!u8 {
            const text = try self.copyString();
            if (text.len != 1 or text[0] == 0 or text[0] >= 128) return self.fail(error.SqlInvalidParameterValue, "COPY option requires one ASCII byte");
            return text[0];
        }

        fn copyTo(self: *Parser) Error!ast.Statement {
            self.relation_depth += 1;
            defer self.relation_depth -= 1;
            if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "COPY nesting limit exceeded");
            const query = try self.alloc.create(ast.Select);
            var implicit_columns = false;
            const query_copy = self.peek(.lparen);
            if (self.take(.lparen)) {
                const nested = try self.statement();
                if (nested != .select) return self.fail(error.UnsupportedSqlShape, "COPY query must be a read-only SELECT");
                query.* = nested.select;
                try self.expect(.rparen);
            } else {
                const table_name = try self.tableReferenceName();
                var projections: std.ArrayList(ast.Projection) = .empty;
                var column_names: std.StringHashMapUnmanaged(void) = .empty;
                if (self.peek(.lparen)) for (try self.ddlColumnList()) |column| {
                    const entry = try column_names.getOrPut(self.alloc, column);
                    if (entry.found_existing) return self.fail(error.DuplicateSqlColumn, "duplicate COPY column");
                    try projections.append(self.alloc, .{ .field = column });
                };
                implicit_columns = projections.items.len == 0;
                query.* = .{ .table = table_name, .columns = try projections.toOwnedSlice(self.alloc) };
            }
            const input = self.ddlWord("FROM");
            if (!input and !self.ddlWord("TO")) return self.fail(error.InvalidSqlSyntax, "COPY requires TO or FROM");
            if (input and query_copy) return self.fail(error.InvalidSqlSyntax, "COPY FROM requires a table");
            // PostgreSQL's grammar accepts either stream spelling in either
            // direction; TO determines CopyOut even when the token says STDIN.
            const target: ?ast.CopyTarget = if (self.ddlWord("PROGRAM")) .{ .program = try self.copyString() } else if (self.peek(.string)) .{ .file = try self.copyString() } else if (self.ddlWord("STDOUT") or self.ddlWord("STDIN")) null else return self.fail(error.InvalidSqlSyntax, "COPY requires a stream, filename or PROGRAM");
            if (target) |value_| {
                const text = switch (value_) {
                    .file, .program => |bytes| bytes,
                };
                if (std.mem.indexOfScalar(u8, text, 0) != null) return self.fail(error.SqlInvalidParameterValue, "COPY target contains NUL");
            }
            var options: ast.CopyOptions = .{};
            var on_error_seen = false;
            const with_options = self.keyword(.with);
            if (with_options and !self.peek(.lparen)) return self.fail(error.InvalidSqlSyntax, "COPY WITH requires options");
            if (self.take(.lparen)) {
                const Option = enum { format, delimiter, null, header, quote, escape, force_quote, encoding, force_null, force_not_null, default, on_error, reject_limit, log_verbosity, oids, freeze };
                var seen: u16 = 0;
                while (true) {
                    try self.node();
                    if (!self.peek(.identifier)) return self.fail(error.InvalidSqlSyntax, "expected COPY option");
                    const option_token = self.tokens[self.pos];
                    self.pos += 1;
                    const folded = try self.alloc.dupe(u8, option_token.text);
                    if (!option_token.owned) _ = std.ascii.lowerString(folded, folded);
                    const option = std.meta.stringToEnum(Option, folded) orelse return self.fail(error.UnsupportedSqlShape, "unsupported COPY option");
                    const mask = @as(u16, 1) << @intCast(@backingInt(option));
                    if (seen & mask != 0) return self.fail(error.SqlInvalidParameterValue, "duplicate COPY option");
                    seen |= mask;
                    switch (option) {
                        .format => {
                            const format_text = if (self.peek(.string)) try self.copyString() else try self.identifier();
                            options.format = std.meta.stringToEnum(@FieldType(ast.CopyOptions, "format"), format_text) orelse return self.fail(error.SqlInvalidParameterValue, "unknown COPY format");
                        },
                        .delimiter => options.delimiter = try self.copyByte(),
                        .null => options.null_string = try self.copyString(),
                        .quote => options.quote = try self.copyByte(),
                        .escape => options.escape = try self.copyByte(),
                        .header => {
                            if (self.pos == self.tokens.len) return self.fail(error.InvalidSqlSyntax, "COPY HEADER requires a closing option list");
                            if (self.peek(.comma) or self.peek(.rparen)) {
                                options.header = true;
                            } else {
                                const boolean = self.tokens[self.pos].text;
                                self.pos += 1;
                                if (std.ascii.eqlIgnoreCase(boolean, "match")) {
                                    options.header = true;
                                    options.header_match = true;
                                } else if (std.ascii.eqlIgnoreCase(boolean, "true") or std.ascii.eqlIgnoreCase(boolean, "on") or std.mem.eql(u8, boolean, "1")) options.header = true else if (std.ascii.eqlIgnoreCase(boolean, "false") or std.ascii.eqlIgnoreCase(boolean, "off") or std.mem.eql(u8, boolean, "0")) options.header = false else return self.fail(error.SqlInvalidParameterValue, "COPY HEADER requires a boolean");
                            }
                        },
                        .freeze => {
                            if (self.peek(.comma) or self.peek(.rparen)) {
                                options.freeze = true;
                            } else {
                                if (self.pos == self.tokens.len) return self.fail(error.InvalidSqlSyntax, "expected COPY FREEZE boolean");
                                const boolean_text = if (self.peek(.string)) try self.copyString() else text_value: {
                                    const text = self.tokens[self.pos].text;
                                    self.pos += 1;
                                    break :text_value text;
                                };
                                if (std.ascii.eqlIgnoreCase(boolean_text, "true") or std.ascii.eqlIgnoreCase(boolean_text, "on") or std.mem.eql(u8, boolean_text, "1")) {
                                    options.freeze = true;
                                } else if (!std.ascii.eqlIgnoreCase(boolean_text, "false") and !std.ascii.eqlIgnoreCase(boolean_text, "off") and !std.mem.eql(u8, boolean_text, "0")) {
                                    return self.fail(error.SqlInvalidParameterValue, "COPY FREEZE requires a boolean");
                                }
                            }
                            if (!input and options.freeze) return self.fail(error.SqlInvalidParameterValue, "COPY FREEZE is only valid for COPY FROM");
                        },
                        .encoding => {
                            const text = try self.copyString();
                            if (!std.ascii.eqlIgnoreCase(text, "UTF8") and !std.ascii.eqlIgnoreCase(text, "UTF-8")) return self.fail(error.UnsupportedSqlShape, "COPY encoding must be UTF8");
                        },
                        .oids => return self.fail(error.InvalidSqlSyntax, "option oids not recognized"),
                        .default => options.default_string = try self.copyString(),
                        .on_error => {
                            const option_value = if (self.peek(.string)) try self.copyString() else try self.identifier();
                            on_error_seen = true;
                            options.on_error = if (std.ascii.eqlIgnoreCase(option_value, "ignore")) .ignore else if (std.ascii.eqlIgnoreCase(option_value, "stop")) .stop else return self.fail(error.SqlInvalidParameterValue, "COPY ON_ERROR requires STOP or IGNORE");
                        },
                        .log_verbosity => {
                            const option_value = if (self.peek(.string)) try self.copyString() else try self.identifier();
                            options.log_verbosity = if (std.ascii.eqlIgnoreCase(option_value, "default")) .default else if (std.ascii.eqlIgnoreCase(option_value, "verbose")) .verbose else if (std.ascii.eqlIgnoreCase(option_value, "silent")) .silent else return self.fail(error.SqlInvalidParameterValue, "invalid COPY LOG_VERBOSITY");
                        },
                        .reject_limit => {
                            const option_value = try self.value();
                            const limit = if (option_value == .integer) option_value.integer else if (option_value == .string) std.fmt.parseInt(i64, option_value.string, 10) catch return self.fail(error.SqlInvalidParameterValue, "invalid COPY REJECT_LIMIT") else return self.fail(error.SqlInvalidParameterValue, "COPY REJECT_LIMIT must be positive");
                            if (limit <= 0) return self.fail(error.SqlInvalidParameterValue, "COPY REJECT_LIMIT must be positive");
                            options.reject_limit = @intCast(limit);
                        },
                        .force_null, .force_not_null => {
                            const all = self.take(.star);
                            const names = if (all) &.{} else try self.ddlColumnList();
                            var unique: std.StringHashMapUnmanaged(void) = .empty;
                            for (names) |column_name| if ((try unique.getOrPut(self.alloc, column_name)).found_existing) return self.fail(error.DuplicateSqlColumn, "duplicate COPY force column");
                            if (option == .force_null) {
                                options.force_null_all = all;
                                options.force_null_columns = names;
                            } else {
                                options.force_not_null_all = all;
                                options.force_not_null_columns = names;
                            }
                        },
                        .force_quote => {
                            if (self.take(.star)) options.force_quote_all = true else options.force_quote_columns = try self.ddlColumnList();
                            var names: std.StringHashMapUnmanaged(void) = .empty;
                            for (options.force_quote_columns) |column| {
                                const entry = try names.getOrPut(self.alloc, column);
                                if (entry.found_existing) return self.fail(error.DuplicateSqlColumn, "duplicate FORCE_QUOTE column");
                            }
                        },
                    }
                    if (!self.take(.comma)) break;
                }
                try self.expect(.rparen);
            }
            options.validate() catch |err| return self.fail(switch (err) {
                error.InvalidSqlSyntax => error.InvalidSqlSyntax,
                error.UnsupportedSqlShape => error.UnsupportedSqlShape,
                else => error.SqlInvalidParameterValue,
            }, "invalid COPY format options");
            if (!input) {
                if (options.header_match or options.default_string != null) return self.fail(error.UnsupportedSqlShape, "COPY input option is not allowed with COPY TO");
                if (on_error_seen or options.force_null_all or options.force_not_null_all or options.force_null_columns.len != 0 or options.force_not_null_columns.len != 0 or options.reject_limit != null) return self.fail(error.SqlInvalidParameterValue, "COPY input option is not allowed with COPY TO");
            }
            if (input) {
                if (options.force_quote_all or options.force_quote_columns.len != 0) return self.fail(error.UnsupportedSqlShape, "FORCE_QUOTE is only valid for COPY TO");
                const columns = try self.alloc.alloc([]const u8, query.columns.len);
                for (columns, query.columns) |*out, projection| out.* = projection.field;
                return .{ .copy_from = .{ .table = query.table.?, .columns = columns, .options = options, .predicate = try self.where(), .target = target } };
            }
            return .{ .copy_to = .{ .query = query, .options = options, .implicit_columns = implicit_columns, .target = target } };
        }

        fn maintenance(self: *Parser, operation: @FieldType(ast.Maintenance, "operation")) Error!ast.CatalogDdl {
            var intent: ast.Maintenance = .{ .operation = operation };
            var kind: @FieldType(ast.CatalogDdl, "kind") = .table;
            var concurrent = false;
            if (operation == .cluster) {
                if (self.take(.lparen)) {
                    if (!self.ddlWord("VERBOSE")) return self.fail(error.UnsupportedSqlShape, "unsupported CLUSTER option");
                    intent.verbose = try self.explainBoolean();
                    try self.expect(.rparen);
                } else intent.verbose = self.ddlWord("VERBOSE");
            } else if (operation == .vacuum) {
                if (self.take(.lparen)) {
                    var seen: u8 = 0;
                    while (true) {
                        const flag: u8 = if (self.ddlWord("FULL")) 1 else if (self.ddlWord("VERBOSE")) 2 else if (self.ddlWord("ANALYZE")) 4 else return self.fail(error.UnsupportedSqlShape, "unsupported VACUUM option");
                        if (seen & flag != 0) return self.fail(error.InvalidSqlSyntax, "duplicate VACUUM option");
                        seen |= flag;
                        const enabled = try self.explainBoolean();
                        switch (flag) {
                            1 => intent.full = enabled,
                            2 => intent.verbose = enabled,
                            4 => intent.analyze = enabled,
                            else => unreachable,
                        }
                        if (self.take(.rparen)) break;
                        try self.expect(.comma);
                    }
                } else {
                    intent.full = self.ddlWord("FULL");
                    intent.verbose = self.ddlWord("VERBOSE");
                    intent.analyze = self.ddlWord("ANALYZE");
                }
            } else if (operation == .analyze) {
                intent.verbose = self.ddlWord("VERBOSE");
            } else {
                if (self.ddlWord("INDEX")) kind = .index else if (!self.ddlWord("TABLE")) return self.fail(error.UnsupportedSqlShape, "REINDEX requires TABLE or INDEX");
                concurrent = self.ddlWord("CONCURRENTLY");
            }
            const target = try self.name();
            if (operation == .cluster and self.ddlWord("USING")) intent.cluster_index = try self.identifier();
            if (operation == .analyze or intent.analyze) if (self.take(.lparen)) {
                var columns: std.ArrayList([]const u8) = .empty;
                while (true) {
                    if (columns.items.len >= 1024) return error.SqlLimitExceeded;
                    const column = try self.identifier();
                    for (columns.items) |prior| if (std.mem.eql(u8, prior, column)) return error.DuplicateSqlColumn;
                    try columns.append(self.alloc, column);
                    if (self.take(.rparen)) break;
                    try self.expect(.comma);
                }
                intent.columns = try columns.toOwnedSlice(self.alloc);
            };
            return .{ .kind = kind, .action = .maintenance, .name = target, .concurrently = concurrent, .maintenance = intent };
        }

        fn explainBoolean(self: *Parser) Error!bool {
            if (self.keyword(.on) or self.keyword(.true)) return true;
            if (self.keyword(.off) or self.keyword(.false)) return false;
            if (self.peek(.number) or self.peek(.string)) {
                const literal = try self.value();
                switch (literal) {
                    .integer => |n| if (n == 0 or n == 1) return n != 0,
                    .string => |text| {
                        inline for (.{ "true", "on" }) |word| if (std.ascii.eqlIgnoreCase(text, word)) return true;
                        inline for (.{ "false", "off" }) |word| if (std.ascii.eqlIgnoreCase(text, word)) return false;
                    },
                    else => {},
                }
                return self.fail(error.InvalidSqlSyntax, "EXPLAIN option requires a Boolean value");
            }
            return true;
        }

        fn notificationChannel(self: *Parser) Error![]const u8 {
            const channel_name = try self.identifier();
            var size = @min(channel_name.len, ast.notifications.max_channel_bytes);
            while (size != 0 and !std.unicode.utf8ValidateSlice(channel_name[0..size])) size -= 1;
            if (size == 0) return self.fail(error.InvalidSqlSyntax, "notification channel cannot be empty");
            return channel_name[0..size];
        }
        pub fn statement(self: *Parser) Error!ast.Statement {
            if (self.keyword(.listen)) return .{ .notification = .{ .listen = try self.notificationChannel() } };
            if (self.keyword(.unlisten)) return .{ .notification = if (self.take(.star)) .unlisten_all else .{ .unlisten = try self.notificationChannel() } };
            if (self.keyword(.notify)) {
                const channel = try self.notificationChannel();
                const payload = if (self.take(.comma)) blk: {
                    const payload_value = try self.value();
                    if (payload_value != .string) return self.fail(error.InvalidSqlSyntax, "NOTIFY payload requires a string literal");
                    break :blk payload_value.string;
                } else "";
                return .{ .notification = .{ .notify = .{ .channel = channel, .payload = payload } } };
            }
            if (self.ddlWord("LOCK")) return .{ .lock_table = try self.tableLock() };
            if (self.ddlWord("GRANT")) return .{ .catalog_ddl = try self.authorizationDdl(false, null) };
            if (self.ddlWord("REVOKE")) return .{ .catalog_ddl = try self.authorizationDdl(true, null) };
            if (self.ddlWord("CALL")) {
                const name_value = try self.name();
                try self.expect(.lparen);
                var arguments: std.ArrayList(*const ast.Scalar) = .empty;
                if (!self.take(.rparen)) while (true) {
                    if (arguments.items.len >= 100) return error.SqlLimitExceeded;
                    const argument = try self.scalar(0, 0);
                    try self.checkScalarDepth(argument, 0);
                    try arguments.append(self.alloc, argument);
                    if (self.take(.rparen)) break;
                    try self.expect(.comma);
                };
                return .{ .call = .{ .name = name_value, .arguments = try arguments.toOwnedSlice(self.alloc) } };
            }
            try self.node();
            if (self.ddlWord("COPY")) return self.copyTo();
            if (self.ddlWord("VACUUM")) return .{ .catalog_ddl = try self.maintenance(.vacuum) };
            if (self.ddlWord("ANALYZE")) return .{ .catalog_ddl = try self.maintenance(.analyze) };
            if (self.ddlWord("CLUSTER")) return .{ .catalog_ddl = try self.maintenance(.cluster) };
            if (self.ddlWord("REINDEX")) return .{ .catalog_ddl = try self.maintenance(.reindex) };
            if (self.keyword(.explain)) {
                const inner = try self.alloc.create(ast.Statement);
                var options: ast.Explain = .{ .statement = inner, .analyze = self.keyword(.analyze) };
                options.verbose = self.keyword(.verbose);
                if (self.take(.lparen)) {
                    while (true) {
                        if (self.keyword(.format)) {
                            if (self.keyword(.json)) {
                                options.format = .json;
                            } else if (self.ddlWord("TEXT")) {
                                options.format = .text;
                            } else {
                                const format_name = if (self.peek(.string)) (try self.value()).string else try self.identifier();
                                if (std.ascii.eqlIgnoreCase(format_name, "json")) options.format = .json else if (std.ascii.eqlIgnoreCase(format_name, "text")) options.format = .text else if (std.ascii.eqlIgnoreCase(format_name, "xml") or std.ascii.eqlIgnoreCase(format_name, "yaml")) return self.fail(error.UnsupportedSqlShape, "EXPLAIN supports TEXT and JSON formats") else return self.fail(error.SqlInvalidParameterValue, "unrecognized EXPLAIN format");
                            }
                        } else if (self.keyword(.verbose)) {
                            options.verbose = try self.explainBoolean();
                        } else if (self.keyword(.analyze)) {
                            options.analyze = try self.explainBoolean();
                        } else if (self.keyword(.costs)) {
                            options.costs = try self.explainBoolean();
                        } else if (self.ddlWord("BUFFERS")) {
                            options.buffers = try self.explainBoolean();
                        } else if (self.ddlWord("TIMING")) {
                            options.timing = try self.explainBoolean();
                        } else if (self.ddlWord("SUMMARY")) {
                            options.summary = try self.explainBoolean();
                        } else if (self.ddlWord("SETTINGS")) {
                            options.settings = try self.explainBoolean();
                        } else if (self.ddlWord("WAL")) {
                            options.wal = try self.explainBoolean();
                        } else return self.fail(error.InvalidSqlSyntax, "unrecognized EXPLAIN option");
                        if (!self.take(.comma)) break;
                    }
                    try self.expect(.rparen);
                }
                try options.validate();
                inner.* = try self.statement();
                switch (inner.*) {
                    .select, .insert, .update, .delete, .merge => {},
                    else => return self.fail(error.UnsupportedSqlShape, "EXPLAIN requires a supported query or mutation"),
                }
                return .{ .explain = options };
            }
            if (self.keyword(.truncate)) {
                _ = self.keyword(.table);
                var tables: std.ArrayList(ast.Name) = .empty;
                while (true) {
                    try tables.append(self.alloc, try self.tableReferenceName());
                    if (tables.items.len > 128) return self.fail(error.SqlLimitExceeded, "TRUNCATE table limit exceeded");
                    if (!self.take(.comma)) break;
                }
                var restart = false;
                if (self.keyword(.restart)) {
                    try self.expectKeyword(.identity);
                    restart = true;
                } else if (self.keyword(.@"continue")) try self.expectKeyword(.identity);
                const cascade = self.keyword(.cascade);
                if (!cascade) _ = self.keyword(.restrict);
                return .{ .catalog_ddl = .{ .kind = .table, .action = .truncate, .name = tables.items[0], .truncate_tables = try tables.toOwnedSlice(self.alloc), .restart_identity = restart, .cascade = cascade } };
            }
            if (self.keyword(.with)) {
                const recursive = self.keyword(.recursive);
                self.relation_depth += 1;
                defer self.relation_depth -= 1;
                if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL CTE nesting limit exceeded");
                var ctes: std.ArrayList(ast.Cte) = .empty;
                var effects: std.ArrayList(ast.StatementCte) = .empty;
                var has_effects = false;
                while (true) {
                    const cte_name = try self.identifier();
                    var column_names: std.ArrayList([]const u8) = .empty;
                    if (self.take(.lparen)) {
                        while (true) {
                            try column_names.append(self.alloc, try self.identifier());
                            if (!self.take(.comma)) break;
                        }
                        try self.expect(.rparen);
                    }
                    try self.expectKeyword(.as);
                    const materialization: ast.Cte.Materialization = if (self.keyword(.materialized)) .materialized else if (self.keyword(.not)) blk: {
                        try self.expectKeyword(.materialized);
                        break :blk .not_materialized;
                    } else .automatic;
                    try self.expect(.lparen);
                    const cte_statement = try self.statement();
                    try self.expect(.rparen);
                    const names = try column_names.toOwnedSlice(self.alloc);
                    if (cte_statement == .select) {
                        const query = try self.alloc.create(ast.Select);
                        query.* = cte_statement.select;
                        if (has_effects) {
                            try effects.append(self.alloc, .{ .name = cte_name, .columns = names, .body = .{ .query = query }, .materialization = materialization });
                        } else {
                            try ctes.append(self.alloc, .{ .name = cte_name, .columns = names, .query = query, .recursive = recursive, .materialization = materialization });
                        }
                    } else switch (cte_statement) {
                        .insert, .update, .delete, .merge => {
                            if (self.relation_depth != 1) return self.fail(error.UnsupportedSqlShape, "WITH containing a data-modifying statement must be at the top level");
                            if (!has_effects) {
                                has_effects = true;
                                for (ctes.items) |prior| try effects.append(self.alloc, .{ .name = prior.name, .columns = prior.columns, .body = .{ .query = prior.query }, .materialization = prior.materialization });
                            }
                            const mutation = try self.alloc.create(ast.Statement);
                            mutation.* = cte_statement;
                            try effects.append(self.alloc, .{ .name = cte_name, .columns = names, .body = .{ .mutation = mutation }, .materialization = materialization });
                        },
                        else => return self.fail(error.UnsupportedSqlShape, "WITH queries require SELECT, INSERT, UPDATE, DELETE or MERGE"),
                    }
                    if (effects.items.len > 64 or ctes.items.len > 64) return self.fail(error.SqlLimitExceeded, "SQL WITH definition limit exceeded");
                    if (!self.take(.comma)) break;
                }
                var result = try self.statement();
                if (has_effects) {
                    switch (result) {
                        .select, .insert, .update, .delete, .merge => {},
                        else => return self.fail(error.UnsupportedSqlShape, "data-modifying WITH requires a query or mutation"),
                    }
                    const root = try self.alloc.create(ast.Statement);
                    root.* = result;
                    return .{ .effect_block = .{ .definitions = try effects.toOwnedSlice(self.alloc), .statement = root, .recursive = recursive } };
                }
                switch (result) {
                    .update => |*mutation| {
                        try ctes.appendSlice(self.alloc, mutation.ctes);
                        mutation.ctes = try ctes.toOwnedSlice(self.alloc);
                        if (mutation.source == null) mutation.source = try self.relationNode(.{ .table = .{ .name = mutation.table, .alias = mutation.alias, .mutation_target = true, .mutation_document = true, .mutation_presence = true } });
                        return result;
                    },
                    .delete => |*mutation| {
                        mutation.ctes = try ctes.toOwnedSlice(self.alloc);
                        if (mutation.source == null) mutation.source = try self.relationNode(.{ .table = .{ .name = mutation.table, .alias = mutation.alias, .mutation_target = true, .mutation_presence = true } });
                        return result;
                    },
                    .merge => |*mutation| {
                        if (recursive) return self.fail(error.InvalidSqlSyntax, "WITH RECURSIVE is not supported for MERGE");
                        mutation.ctes = try ctes.toOwnedSlice(self.alloc);
                        return result;
                    },
                    else => {},
                }
                const source: *ast.Select = switch (result) {
                    .select => &result.select,
                    .catalog_ddl => if (result.catalog_ddl.population) |*population| pop: {
                        if (population.operation != .select_into) return self.fail(error.InvalidSqlSyntax, "WITH requires a query or mutation");
                        const copy = try self.alloc.create(ast.Select);
                        copy.* = population.query.?.*;
                        population.query = copy;
                        break :pop copy;
                    } else return self.fail(error.InvalidSqlSyntax, "WITH requires a query or mutation"),
                    .insert => blk: {
                        const original = result.insert.source orelse return self.fail(error.UnsupportedSqlShape, "WITH INSERT requires a SELECT source");
                        const copy = try self.alloc.create(ast.Select);
                        copy.* = original.*;
                        result.insert.source = copy;
                        break :blk copy;
                    },
                    else => return self.fail(error.UnsupportedSqlShape, "WITH requires a query or mutation"),
                };
                try ctes.appendSlice(self.alloc, source.ctes);
                source.ctes = try ctes.toOwnedSlice(self.alloc);
                return result;
            }
            if (self.take(.lparen)) {
                self.relation_depth += 1;
                defer self.relation_depth -= 1;
                if (self.relation_depth >= self.limits.max_depth) return self.fail(error.SqlLimitExceeded, "SQL query nesting limit exceeded");
                const nested = try self.statement();
                if (nested != .select) return self.fail(error.InvalidSqlSyntax, "parenthesized queries require SELECT");
                try self.expect(.rparen);
                const next_kind = if (self.pos < self.tokens.len) self.tokens[self.pos] else null;
                if (next_kind != null and (next_kind.?.isKeyword(.@"union") or next_kind.?.isKeyword(.intersect) or next_kind.?.isKeyword(.except)))
                    return .{ .select = try self.selectFinish(nested.select) };
                if (next_kind == null or (!next_kind.?.isKeyword(.order) and !next_kind.?.isKeyword(.limit) and !next_kind.?.isKeyword(.offset))) return nested;
                // Preserve inner ORDER/LIMIT: outer clauses apply to a derived
                // relation, never overwrite the parenthesized query's clauses.
                const query = try self.alloc.create(ast.Select);
                query.* = nested.select;
                const source = try self.alloc.create(ast.Relation);
                source.* = .{ .derived = .{ .query = query, .alias = "$parenthesized" } };
                return .{ .select = try self.selectFinish(.{ .source = source, .forward_bound_outputs = true }) };
            }
            if (self.keyword(.match)) return .{ .select = try self.graphMatch() };
            if (self.keyword(.select)) {
                var destination: ?ast.RelationPopulation = null;
                const previous_into = self.into_target;
                self.into_target = &destination;
                defer self.into_target = previous_into;
                const query = try self.select();
                if (destination) |*intent| {
                    const source = try self.alloc.create(ast.Select);
                    source.* = query;
                    intent.query = source;
                    return .{ .catalog_ddl = intent.ddl() };
                }
                return .{ .select = query };
            }
            if (self.keyword(.values)) return .{ .select = try self.selectFinish(try self.valuesCore()) };
            if (self.keyword(.insert)) return .{ .insert = try self.insert() };
            if (self.keyword(.update)) return .{ .update = try self.update() };
            if (self.keyword(.delete)) {
                return .{ .delete = try self.delete() };
            }
            if (self.keyword(.merge)) return .{ .merge = try self.merge() };
            if (self.ddlWord("SECURITY")) {
                if (!self.ddlWord("LABEL")) return self.fail(error.InvalidSqlSyntax, "SECURITY requires LABEL");
                const provider = if (self.keyword(.@"for")) try self.identifier() else null;
                try self.expectKeyword(.on);
                var ddl: ast.CatalogDdl = undefined;
                if (self.ddlWord("PROCEDURE")) {
                    ddl = try self.routineReference(true, true);
                } else {
                    const kind: @FieldType(ast.CatalogDdl, "kind") = if (self.keyword(.table)) .table else if (self.keyword(.schema)) .namespace else return self.fail(error.UnsupportedSqlShape, "this SECURITY LABEL target is not implemented");
                    const target = try self.name();
                    if (kind == .namespace and (target.namespace != null or target.database != null))
                        return self.fail(error.InvalidSqlSyntax, "schema security labels require a single identifier");
                    ddl = .{ .kind = kind, .action = .security_label, .name = target };
                }
                try self.expectKeyword(.is);
                if (!self.peek(.string) and !(self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.null)))
                    return self.fail(error.InvalidSqlSyntax, "SECURITY LABEL requires a string literal or NULL");
                const label = try self.value();
                ddl.action = .security_label;
                ddl.security_label = .{ .provider = provider, .label = if (label == .string) label.string else null };
                return .{ .catalog_ddl = ddl };
            }
            if (self.ddlWord("COMMENT")) {
                try self.expectKeyword(.on);
                if (self.ddlWord("FUNCTION") or self.ddlWord("PROCEDURE")) {
                    const procedure = std.ascii.eqlIgnoreCase(self.tokens[self.pos - 1].text, "PROCEDURE");
                    var ddl = try self.routineReference(procedure, true);
                    if (ddl.conditional or ddl.cascade) return self.fail(error.InvalidSqlSyntax, "COMMENT does not accept conditional or dependency options");
                    ddl.action = .comment;
                    try self.expectKeyword(.is);
                    if (!self.peek(.string) and !(self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.null))) return self.fail(error.InvalidSqlSyntax, "COMMENT requires a string literal or NULL");
                    const annotation_text = try self.value();
                    ddl.comment_value = if (annotation_text == .string) annotation_text.string else null;
                    return .{ .catalog_ddl = ddl };
                }
                const domain_comment = self.ddlWord("DOMAIN");
                const column_comment = self.keyword(.column);
                const constraint_comment = self.ddlWord("CONSTRAINT");
                const constraint_name = if (constraint_comment) try self.identifier() else null;
                if (constraint_comment) try self.expectKeyword(.on);
                const index_comment = !constraint_comment and self.keyword(.index);
                const kind: @FieldType(ast.CatalogDdl, "kind") = if (constraint_comment) .table else if (index_comment) .index else if (column_comment or self.keyword(.table)) .table else if (self.keyword(.schema)) .namespace else if (self.keyword(.database)) .database else if (domain_comment or self.ddlWord("TYPE")) .named_type else if (self.ddlWord("EXTENSION")) .extension else return self.fail(error.UnsupportedSqlShape, "this comment target requires catalog annotation support");
                var comment_column: ?[]const u8 = null;
                const target = if (column_comment) column_target: {
                    var parts: [4][]const u8 = undefined;
                    var count: usize = 0;
                    while (true) {
                        if (count == parts.len) return self.fail(error.InvalidSqlSyntax, "column comment name has too many qualifiers");
                        parts[count] = try self.identifier();
                        count += 1;
                        if (!self.take(.dot)) break;
                    }
                    if (count < 2) return self.fail(error.InvalidSqlSyntax, "column comment requires a table and column");
                    comment_column = parts[count - 1];
                    break :column_target ast.Name{ .database = if (count == 4) parts[0] else null, .namespace = if (count >= 3) parts[count - 3] else null, .table = parts[count - 2] };
                } else try self.name();
                if (kind != .table and kind != .index and kind != .named_type and (target.namespace != null or target.database != null))
                    return self.fail(error.InvalidSqlSyntax, "schema and database comments require a single identifier");
                try self.expectKeyword(.is);
                if (!self.peek(.string) and !(self.pos < self.tokens.len and self.tokens[self.pos].isKeyword(.null)))
                    return self.fail(error.InvalidSqlSyntax, "COMMENT requires a string literal or NULL");
                const text = try self.value();
                return .{ .catalog_ddl = .{ .kind = kind, .action = .comment, .name = target, .comment_value = if (text == .string) text.string else null, .comment_column = comment_column, .comment_object = if (constraint_name) |label| .{ .kind = .constraint, .name = label } else if (index_comment) .{ .kind = .index, .name = target.table } else null, .named_type_kind = if (domain_comment) .domain else .enumeration } };
            }
            if (self.keyword(.create)) {
                if (self.ddlWord("PUBLICATION")) return .{ .catalog_ddl = try self.replicationDdl(false, .create) };
                if (self.ddlWord("SUBSCRIPTION")) return .{ .catalog_ddl = try self.replicationDdl(true, .create) };
                if (self.ddlWord("COLLATION")) return .{ .catalog_ddl = try self.collationDdl(.create) };
                if (self.ddlWord("EXTENSION")) return .{ .catalog_ddl = try self.extensionDdl(.create) };
                if (self.ddlWord("ROLE")) return .{ .catalog_ddl = try self.roleDdl(false) };
                if (self.ddlWord("TYPE")) return .{ .catalog_ddl = try self.enumDdl(.create) };
                if (self.ddlWord("DOMAIN")) return .{ .catalog_ddl = try self.domainDdl(.create) };
                if (self.ddlWord("CAST")) return .{ .catalog_ddl = try self.castDdl(true) };
                if (self.ddlWord("AGGREGATE")) return .{ .catalog_ddl = try self.aggregateDdl(true, false) };
                if (self.ddlWord("OPERATOR")) return .{ .catalog_ddl = try self.operatorDdl(true) };
                if (self.keyword(.@"or")) {
                    if (!self.ddlWord("REPLACE")) return self.fail(error.InvalidSqlSyntax, "CREATE OR requires REPLACE");
                    if (self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.table) or self.tokens[self.pos].isKeyword(.materialized)))
                        return self.fail(error.InvalidSqlSyntax, "PostgreSQL does not permit CREATE OR REPLACE TABLE or MATERIALIZED VIEW");
                    if (self.ddlWord("AGGREGATE")) return .{ .catalog_ddl = try self.aggregateDdl(true, true) };
                    if (self.ddlWord("FUNCTION")) return self.routineAdmission(false, true);
                    if (self.ddlWord("PROCEDURE")) return self.routineAdmission(true, true);
                    if (self.ddlWord("TRIGGER")) return .{ .catalog_ddl = try self.triggerDdl(true, true) };
                    if (!self.ddlWord("VIEW")) return self.fail(error.UnsupportedSqlShape, "this CREATE OR REPLACE object is not supported");
                    return .{ .catalog_ddl = try self.viewDdl(.create, true) };
                }
                if (self.ddlWord("FUNCTION")) return self.routineAdmission(false, false);
                if (self.ddlWord("PROCEDURE")) return self.routineAdmission(true, false);
                if (self.ddlWord("TRIGGER")) return .{ .catalog_ddl = try self.triggerDdl(true, false) };
                if (self.ddlWord("SEQUENCE")) return .{ .catalog_ddl = try self.sequenceDdl(.create) };
                if (self.ddlWord("VIEW")) return .{ .catalog_ddl = try self.viewDdl(.create, false) };
                if (self.ddlWord("POLICY")) return .{ .policy_ddl = try self.policyDdl(.create) };
                if (self.keyword(.materialized)) {
                    if (!self.ddlWord("VIEW")) return self.fail(error.InvalidSqlSyntax, "MATERIALIZED requires VIEW");
                    return .{ .catalog_ddl = (try self.populationDdl(.create_materialized_view, .permanent)).ddl() };
                }
                const persistence: ast.RelationPopulation.Persistence = if (self.ddlWord("TEMP") or self.ddlWord("TEMPORARY")) .temporary else if (self.ddlWord("UNLOGGED")) .unlogged else .permanent;
                if (self.keyword(.table)) {
                    if (self.tableAsAhead()) return .{ .catalog_ddl = (try self.populationDdl(.create_table_as, persistence)).ddl() };
                    var create = try self.createTable();
                    create.persistence = persistence;
                    if (create.managed_encryption != null and persistence != .permanent) return self.fail(error.UnsupportedSqlShape, "protected table creation requires permanent storage");
                    if (create.on_commit != null and persistence != .temporary) return self.fail(error.SqlInvalidTableDefinition, "ON COMMIT can only be used on temporary tables");
                    return .{ .create_table = create };
                }
                if (persistence != .permanent) return self.fail(error.InvalidSqlSyntax, "table persistence requires TABLE");
                if (self.ddlWord("TEXT")) {
                    if (!self.ddlWord("SEARCH")) return self.fail(error.InvalidSqlSyntax, "TEXT index declaration requires SEARCH");
                    if (self.ddlWord("CONFIGURATION") or self.ddlWord("DICTIONARY") or self.ddlWord("PARSER") or self.ddlWord("TEMPLATE")) return self.fail(error.UnsupportedSqlShape, "text-search resource catalogs require their native provider lifecycle");
                    const index_name = try self.identifier();
                    try self.expectKeyword(.on);
                    const table_name = try self.tableReferenceName();
                    return .{ .catalog_ddl = try self.nativeIndexTail(index_name, table_name, false, false) };
                }
                const unique = self.keyword(.unique);
                if (self.keyword(.index)) return .{ .catalog_ddl = try self.indexDdl(true, unique) };
                if (unique) return self.fail(error.InvalidSqlSyntax, "UNIQUE requires INDEX");
                return .{ .catalog_ddl = try self.catalogDdl(.create) };
            }
            if (self.ddlWord("REFRESH")) {
                if (!self.keyword(.materialized) or !self.ddlWord("VIEW")) return self.fail(error.InvalidSqlSyntax, "REFRESH requires MATERIALIZED VIEW");
                return .{ .catalog_ddl = (try self.populationDdl(.refresh_materialized_view, .permanent)).ddl() };
            }
            if (self.keyword(.drop)) {
                if (self.ddlWord("PUBLICATION")) return .{ .catalog_ddl = try self.replicationDdl(false, .drop) };
                if (self.ddlWord("SUBSCRIPTION")) return .{ .catalog_ddl = try self.replicationDdl(true, .drop) };
                if (self.ddlWord("COLLATION")) return .{ .catalog_ddl = try self.collationDdl(.drop) };
                if (self.ddlWord("EXTENSION")) return .{ .catalog_ddl = try self.extensionDdl(.drop) };
                if (self.ddlWord("TRIGGER")) return .{ .catalog_ddl = try self.triggerDdl(false, false) };
                if (self.ddlWord("ROLE")) return .{ .catalog_ddl = try self.roleDdl(true) };
                if (self.ddlWord("TYPE")) return .{ .catalog_ddl = try self.enumDdl(.drop) };
                if (self.ddlWord("DOMAIN")) return .{ .catalog_ddl = try self.domainDdl(.drop) };
                if (self.ddlWord("CAST")) return .{ .catalog_ddl = try self.castDdl(false) };
                if (self.ddlWord("AGGREGATE")) return .{ .catalog_ddl = try self.aggregateDdl(false, false) };
                if (self.ddlWord("OPERATOR")) return .{ .catalog_ddl = try self.operatorDdl(false) };
                if (self.ddlWord("FUNCTION")) return .{ .catalog_ddl = try self.routineDrop(false) };
                if (self.ddlWord("PROCEDURE")) return .{ .catalog_ddl = try self.routineDrop(true) };
                if (self.keyword(.materialized)) {
                    if (!self.ddlWord("VIEW")) return self.fail(error.InvalidSqlSyntax, "MATERIALIZED requires VIEW");
                    var ddl = try self.viewDdl(.drop, false);
                    ddl.materialized = true;
                    return .{ .catalog_ddl = ddl };
                }
                if (self.ddlWord("SEQUENCE")) return .{ .catalog_ddl = try self.sequenceDdl(.drop) };
                if (self.ddlWord("VIEW")) return .{ .catalog_ddl = try self.viewDdl(.drop, false) };
                if (self.ddlWord("POLICY")) return .{ .policy_ddl = try self.policyDdl(.drop) };
                if (self.keyword(.index)) return .{ .catalog_ddl = try self.indexDdl(false, false) };
                if (!self.keyword(.table)) return .{ .catalog_ddl = try self.catalogDdl(.drop) };
                const if_exists = self.keyword(.@"if");
                if (if_exists) try self.expectKeyword(.exists);
                const table = try self.name();
                const cascade = self.ddlWord("CASCADE");
                if (!cascade) _ = self.ddlWord("RESTRICT");
                return .{ .drop_table = .{ .table = table, .if_exists = if_exists, .cascade = cascade } };
            }
            if (self.keyword(.alter)) {
                if (self.ddlWord("PUBLICATION")) return .{ .catalog_ddl = try self.replicationDdl(false, .alter_schema) };
                if (self.ddlWord("SUBSCRIPTION")) return .{ .catalog_ddl = try self.replicationDdl(true, .alter_schema) };
                if (self.ddlWord("COLLATION")) return .{ .catalog_ddl = try self.collationDdl(.rename) };
                if (self.ddlWord("EXTENSION")) return .{ .catalog_ddl = try self.extensionDdl(.alter_schema) };
                if (self.ddlWord("DEFAULT")) {
                    if (!self.ddlWord("PRIVILEGES")) return self.fail(error.InvalidSqlSyntax, "ALTER DEFAULT requires PRIVILEGES");
                    return .{ .catalog_ddl = try self.defaultPrivilegesDdl() };
                }
                if (self.ddlWord("TYPE")) return .{ .catalog_ddl = try self.enumDdl(.alter_schema) };
                if (self.ddlWord("DOMAIN")) return .{ .catalog_ddl = try self.domainDdl(.alter_schema) };
                if (self.ddlWord("SEQUENCE")) return .{ .catalog_ddl = try self.sequenceDdl(.alter_sequence) };
                if (self.ddlWord("ROLE")) return .{ .catalog_ddl = try self.settingDefaultDdl(.role, try self.identifier()) };
                if (self.ddlWord("VIEW")) return .{ .catalog_ddl = try self.viewDdl(.rename, false) };
                if (self.ddlWord("POLICY")) return .{ .policy_ddl = try self.policyDdl(.alter) };
                const before_table = self.pos;
                if (self.keyword(.table)) {
                    _ = self.keyword(.only);
                    const target = try self.name();
                    const after_target = self.pos;
                    if (self.keyword(.set) and self.ddlWord("TENANT")) {
                        if (!self.ddlWord("KEY")) return self.fail(error.InvalidSqlSyntax, "SET TENANT requires KEY");
                        try self.expect(.lparen);
                        const column = try self.identifier();
                        try self.expect(.rparen);
                        if (column.len == 0 or column.len > 63 or std.mem.eql(u8, column, "_id"))
                            return self.fail(error.InvalidSqlSyntax, "tenant key requires a user column");
                        for (column, 0..) |c, i| if (c != '_' and !std.ascii.isLower(c) and !(i > 0 and std.ascii.isDigit(c)))
                            return self.fail(error.InvalidSqlSyntax, "invalid tenant key column");
                        const claim = try self.scalarNode(.{ .literal = .{ .string = "tenant_id" } });
                        const tenant = try self.scalarNode(.{ .call = .{ .name = "auth_attribute", .args = try self.alloc.dupe(*const ast.Scalar, &.{claim}) } });
                        const guard = try self.scalarNode(.{ .binary = .{ .op = .eq, .left = try self.scalarNode(.{ .column = column }), .right = tenant } });
                        return .{ .policy_ddl = .{
                            .action = .create,
                            .tenant_key = column,
                            .for_migration = if (self.ddlWord("FOR")) if (self.ddlWord("MIGRATION")) true else return self.fail(error.InvalidSqlSyntax, "expected FOR MIGRATION") else false,
                            .name = "antfly_tenant_key",
                            .table = target,
                            .permissive = false,
                            .using_specified = true,
                            .using = guard,
                            .check_specified = true,
                            .with_check = guard,
                        } };
                    }
                    self.pos = after_target;
                    const change: ?@FieldType(ast.PolicyDdl, "action") = if (self.ddlWord("ENABLE")) .enable else if (self.ddlWord("DISABLE")) .disable else null;
                    if (change) |action| {
                        if (!self.ddlWord("ROW") or !self.ddlWord("LEVEL") or !self.ddlWord("SECURITY"))
                            return self.fail(error.InvalidSqlSyntax, "policy publication requires ROW LEVEL SECURITY");
                        return .{ .policy_ddl = .{ .action = action, .name = "", .table = target } };
                    }
                    self.pos = before_table;
                }
                return .{ .catalog_ddl = try self.catalogDdl(.rename) };
            }
            if (self.keyword(.set)) {
                if (self.keyword(.transaction)) {
                    if (self.ddlWord("SNAPSHOT")) {
                        const snapshot = try self.value();
                        if (snapshot != .string) return self.fail(error.InvalidSqlSyntax, "SET TRANSACTION SNAPSHOT requires a string identifier");
                        return .{ .set_transaction = .{ .snapshot = snapshot.string } };
                    }
                    const options = try self.transactionOptions();
                    if (!options.isolation_specified and !options.mode_specified and options.deferrable == null) return self.fail(error.InvalidSqlSyntax, "SET TRANSACTION requires a characteristic");
                    return .{ .set_transaction = .{
                        .isolation = if (options.isolation_specified) options.isolation else null,
                        .mode = if (options.mode_specified) options.mode else null,
                        .deferrable = options.deferrable,
                    } };
                }
                if (!self.ddlWord("CONSTRAINTS")) return self.fail(error.UnsupportedSqlShape, "SET requires CONSTRAINTS");
                var names: std.ArrayList([]const u8) = .empty;
                if (!self.keyword(.all)) while (true) {
                    if (names.items.len >= 256) return error.SqlLimitExceeded;
                    try names.append(self.alloc, try self.identifier());
                    if (!self.take(.comma)) break;
                };
                const deferred = self.ddlWord("DEFERRED");
                if (!deferred and !self.ddlWord("IMMEDIATE")) return self.fail(error.InvalidSqlSyntax, "SET CONSTRAINTS requires DEFERRED or IMMEDIATE");
                return .{ .set_constraints = .{ .names = try names.toOwnedSlice(self.alloc), .deferred = deferred } };
            }
            if (self.keyword(.prepare)) {
                try self.expectKeyword(.transaction);
                return .{ .prepared_transaction = .{ .action = .prepare, .gid = try self.preparedGid() } };
            }
            if (self.keyword(.begin)) {
                _ = self.keyword(.transaction) or self.keyword(.work);
                return .{ .begin = try self.transactionOptions() };
            }
            if (self.keyword(.start)) {
                try self.expectKeyword(.transaction);
                var options = try self.transactionOptions();
                options.syntax = .start_transaction;
                return .{ .begin = options };
            }
            if (self.keyword(.commit)) {
                if (self.keyword(.prepared)) return .{ .prepared_transaction = .{ .action = .commit, .gid = try self.preparedGid() } };
                _ = self.keyword(.transaction) or self.keyword(.work);
                return .commit;
            }
            if (self.keyword(.rollback)) {
                if (self.keyword(.prepared)) return .{ .prepared_transaction = .{ .action = .rollback, .gid = try self.preparedGid() } };
                _ = self.keyword(.transaction) or self.keyword(.work);
                if (self.keyword(.to)) {
                    _ = self.keyword(.savepoint);
                    return .{ .rollback_to_savepoint = try self.identifier() };
                }
                return .rollback;
            }
            if (self.keyword(.savepoint)) return .{ .savepoint = try self.identifier() };
            if (self.keyword(.release)) {
                _ = self.keyword(.savepoint);
                return .{ .release_savepoint = try self.identifier() };
            }
            return self.fail(error.UnsupportedSqlShape, "unsupported SQL statement");
        }

        fn authorizationNames(self: *Parser) Error![]const []const u8 {
            var names: std.ArrayList([]const u8) = .empty;
            while (true) {
                if (names.items.len >= 256) return self.fail(error.SqlLimitExceeded, "SQL authorization principal limit exceeded");
                try names.append(self.alloc, try self.identifier());
                if (!self.take(.comma)) break;
            }
            return names.toOwnedSlice(self.alloc);
        }

        fn authorizationRecipients(self: *Parser) Error![]const ast.Authorization.Grantee {
            var recipients: std.ArrayList(ast.Authorization.Grantee) = .empty;
            while (true) {
                if (recipients.items.len >= 256) return self.fail(error.SqlLimitExceeded, "SQL authorization recipient limit exceeded");
                try recipients.append(self.alloc, if (self.ddlWord("PUBLIC")) .public else .{ .role = try self.identifier() });
                if (!self.take(.comma)) break;
            }
            return recipients.toOwnedSlice(self.alloc);
        }

        fn authorizationTargets(self: *Parser) Error![]const ast.Name {
            var names: std.ArrayList(ast.Name) = .empty;
            while (true) {
                if (names.items.len >= 256) return self.fail(error.SqlLimitExceeded, "SQL authorization object limit exceeded");
                try names.append(self.alloc, try self.name());
                if (!self.take(.comma)) break;
            }
            return names.toOwnedSlice(self.alloc);
        }

        fn authorizationPrivilege(self: *Parser) ?Dialect.privileges.Privilege {
            inline for (.{ "SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN" }, .{ .select, .insert, .update, .delete, .truncate, .references, .trigger, .maintain }) |word, privilege_kind| {
                if (self.ddlWord(word)) return privilege_kind;
            }
            return null;
        }

        fn roleDdl(self: *Parser, dropping: bool) Error!ast.CatalogDdl {
            const conditional = dropping and self.ddlWord("IF");
            if (conditional and !self.ddlWord("EXISTS")) return self.fail(error.InvalidSqlSyntax, "DROP ROLE IF requires EXISTS");
            const roles = if (dropping) try self.authorizationNames() else try self.alloc.dupe([]const u8, &.{try self.identifier()});
            return .{ .kind = .role, .action = if (dropping) .drop else .create, .name = .{ .table = roles[0] }, .conditional = conditional, .authorization = .{ .operation = if (dropping) .drop_role else .create_role, .roles = roles } };
        }

        fn defaultPrivilegesDdl(self: *Parser) Error!ast.CatalogDdl {
            var defaults: ast.Authorization = .{ .operation = .grant, .scope = .defaults };
            if (self.ddlWord("FOR")) {
                if (!self.ddlWord("ROLE") and !self.ddlWord("USER")) return self.fail(error.InvalidSqlSyntax, "default privilege owner requires ROLE or USER");
                defaults.default_owners = try self.authorizationNames();
            }
            if (self.ddlWord("IN")) {
                if (!self.ddlWord("SCHEMA")) return self.fail(error.InvalidSqlSyntax, "default privilege scope requires SCHEMA");
                defaults.schemas = try self.authorizationTargets();
            }
            const revoke = self.ddlWord("REVOKE");
            if (!revoke and !self.ddlWord("GRANT")) return self.fail(error.InvalidSqlSyntax, "default privileges require GRANT or REVOKE");
            return self.authorizationDdl(revoke, defaults);
        }

        fn authorizationDdl(self: *Parser, revoke: bool, defaults: ?ast.Authorization) Error!ast.CatalogDdl {
            var intent = defaults orelse ast.Authorization{ .operation = if (revoke) .revoke else .grant };
            intent.operation = if (revoke) .revoke else .grant;
            var admin_option = false;
            if (revoke) {
                if (self.ddlWord("ADMIN")) {
                    admin_option = true;
                    intent.option_only = true;
                } else if (self.ddlWord("GRANT")) intent.option_only = true;
                if (intent.option_only and (!self.ddlWord("OPTION") or !self.ddlWord("FOR"))) return self.fail(error.InvalidSqlSyntax, "option revocation requires OPTION FOR");
            }
            intent.all_privileges = self.ddlWord("ALL");
            if (intent.all_privileges) _ = self.ddlWord("PRIVILEGES");
            var privileges: std.ArrayList(Dialect.privileges.Privilege) = .empty;
            if (!intent.all_privileges) {
                if (self.authorizationPrivilege()) |first| {
                    try privileges.append(self.alloc, first);
                    while (self.take(.comma)) {
                        if (privileges.items.len >= 256) return self.fail(error.SqlLimitExceeded, "SQL privilege limit exceeded");
                        try privileges.append(self.alloc, self.authorizationPrivilege() orelse return self.fail(error.InvalidSqlSyntax, "unrecognized table privilege"));
                    }
                } else intent.roles = try self.authorizationNames();
            }
            const objects = intent.all_privileges or privileges.items.len != 0;
            if (objects) {
                if (admin_option or !self.ddlWord("ON")) return self.fail(error.InvalidSqlSyntax, "object privileges require ON and GRANT OPTION");
                intent.privileges = try privileges.toOwnedSlice(self.alloc);
                if (defaults != null) {
                    if (!self.ddlWord("TABLES")) return self.fail(error.UnsupportedSqlShape, "default privileges currently target TABLES");
                } else if (self.ddlWord("ALL")) {
                    if (!self.ddlWord("TABLES") or !self.ddlWord("IN") or !self.ddlWord("SCHEMA")) return self.fail(error.InvalidSqlSyntax, "ALL TABLES requires IN SCHEMA");
                    intent.scope = .all_tables;
                    intent.schemas = try self.authorizationTargets();
                } else {
                    _ = self.ddlWord("TABLE");
                    intent.scope = .tables;
                    intent.tables = try self.authorizationTargets();
                }
            } else {
                if (defaults != null or (intent.option_only and !admin_option)) return self.fail(error.InvalidSqlSyntax, "role memberships require ADMIN OPTION");
                intent.scope = .roles;
            }
            if (!(if (revoke) self.ddlWord("FROM") else self.ddlWord("TO"))) return self.fail(error.InvalidSqlSyntax, "authorization requires its recipient clause");
            intent.grantees = try self.authorizationRecipients();
            if (!revoke and self.ddlWord("WITH")) {
                if (!(if (objects) self.ddlWord("GRANT") else self.ddlWord("ADMIN")) or !self.ddlWord("OPTION")) return self.fail(error.InvalidSqlSyntax, "invalid authorization option");
                intent.option = true;
            }
            if (revoke) {
                intent.cascade = self.ddlWord("CASCADE");
                if (!intent.cascade) _ = self.ddlWord("RESTRICT");
            }
            return .{ .kind = .role, .action = .alter_schema, .name = .{ .table = "" }, .authorization = intent };
        }

        fn settingDefaultDdl(self: *Parser, kind: @FieldType(ast.CatalogDdl, "kind"), target: []const u8) Error!ast.CatalogDdl {
            var database: ?[]const u8 = null;
            if (kind == .role and self.keyword(.in)) {
                try self.expectKeyword(.database);
                database = try self.identifier();
            }
            const reset = self.ddlWord("RESET");
            if (!reset) try self.expectKeyword(.set);
            const all = reset and self.keyword(.all);
            const first = if (all) "" else try self.identifier();
            var setting_name = first;
            if (setting_name.len > 128) return self.fail(error.SqlLimitExceeded, "default setting name limit exceeded");
            while (!all and self.take(.dot)) {
                const part = try self.identifier();
                if (part.len + 1 > 128 - setting_name.len) return self.fail(error.SqlLimitExceeded, "default setting name limit exceeded");
                setting_name = try std.fmt.allocPrint(self.alloc, "{s}.{s}", .{ setting_name, part });
            }
            var setting: ?ast.Value = null;
            if (!reset) {
                if (!self.take(.eq)) try self.expectKeyword(.to);
                if (!self.keyword(.default)) {
                    if (self.ddlWord("ON")) {
                        setting = .{ .string = "on" };
                    } else if (self.ddlWord("OFF")) {
                        setting = .{ .string = "off" };
                    } else if (self.peek(.identifier) and self.tokens[self.pos].keyword == null) {
                        setting = .{ .string = try self.identifier() };
                        if (self.peek(.lparen)) return self.fail(error.InvalidSqlSyntax, "setting defaults require a literal value");
                    } else {
                        if (!self.peek(.string) and !self.peek(.number) and !self.peek(.minus) and !self.peek(.plus) and !self.peek(.placeholder) and !(self.pos < self.tokens.len and (self.tokens[self.pos].isKeyword(.true) or self.tokens[self.pos].isKeyword(.false) or self.tokens[self.pos].isKeyword(.null))))
                            return self.fail(error.InvalidSqlSyntax, "setting defaults require a literal value");
                        setting = try self.value();
                        if (setting.? == .null or setting.? == .parameter) return self.fail(error.InvalidSqlSyntax, "setting defaults require a literal value");
                    }
                }
            }
            return .{ .kind = kind, .action = .setting_default, .name = .{ .table = target }, .setting_default = .{ .name = setting_name, .all = all, .database = database, .value = setting } };
        }

        fn transactionOptions(self: *Parser) Error!ast.Begin {
            var options: ast.Begin = .{};
            var deferrable = false;
            var isolation_seen = false;
            var mode_seen = false;
            while (true) {
                if (self.keyword(.isolation)) {
                    if (isolation_seen) return self.fail(error.InvalidSqlSyntax, "duplicate transaction isolation mode");
                    isolation_seen = true;
                    options.isolation_specified = true;
                    try self.expectKeyword(.level);
                    if (self.keyword(.serializable)) options.isolation = .serializable else if (self.keyword(.repeatable)) {
                        try self.expectKeyword(.read);
                        options.isolation = .repeatable_read;
                    } else {
                        try self.expectKeyword(.read);
                        try self.expectKeyword(.committed);
                        options.isolation = .read_committed;
                    }
                } else if (self.keyword(.read)) {
                    if (mode_seen) return self.fail(error.InvalidSqlSyntax, "duplicate transaction access mode");
                    mode_seen = true;
                    options.mode_specified = true;
                    if (self.keyword(.only)) options.mode = .read_only else {
                        try self.expectKeyword(.write);
                        options.mode = .read_write;
                    }
                } else if (self.keyword(.deferrable)) {
                    deferrable = true;
                    options.deferrable = true;
                } else if (self.pos + 1 < self.tokens.len and self.tokens[self.pos].isKeyword(.not) and self.tokens[self.pos + 1].isKeyword(.deferrable)) {
                    self.pos += 2;
                    deferrable = false;
                    options.deferrable = false;
                } else break;
                if (self.take(.comma) and (self.pos >= self.tokens.len or self.tokens[self.pos].kind == .semicolon)) return self.fail(error.InvalidSqlSyntax, "transaction mode required after comma");
            }
            // PostgreSQL DEFERRABLE has no effect except for SERIALIZABLE READ
            // ONLY. That stronger safe-snapshot promise needs native admission;
            // never silently label an ordinary retained snapshot as deferrable.
            if (deferrable and options.isolation == .serializable and options.mode == .read_only) return self.fail(error.UnsupportedSqlShape, "serializable read-only DEFERRABLE requires safe snapshot admission");
            return options;
        }
    };
}
