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

//! Hand-written lexer and recursive-descent parser for the rule language.

const std = @import("std");
const ast = @import("ast.zig");

const Allocator = std.mem.Allocator;

/// Where and why a program was rejected. `message` is static text meant to be
/// returned to whoever wrote the rule, including a model in a repair loop.
pub const Diagnostic = struct {
    span: ast.Span = .{ .start = 0, .end = 0 },
    message: []const u8 = "",
};

pub const Error = error{InvalidRule} || Allocator.Error;

pub const Limits = struct {
    source_bytes: usize = 64 * 1024,
    clauses: usize = 256,
    body_literals: usize = 32,
    arguments: usize = 16,
};

const Tag = enum {
    identifier,
    variable,
    wildcard,
    string,
    integer,
    float,
    left_paren,
    right_paren,
    comma,
    period,
    implies,
    eq,
    ne,
    lt,
    le,
    gt,
    ge,
    end,
};

const Token = struct {
    tag: Tag,
    span: ast.Span,
};

const Parser = struct {
    arena: Allocator,
    source: []const u8,
    limits: Limits,
    diagnostic: *Diagnostic,
    offset: usize = 0,
    token: Token = .{ .tag = .end, .span = .{ .start = 0, .end = 0 } },

    fn fail(self: *Parser, span: ast.Span, message: []const u8) Error {
        self.diagnostic.* = .{ .span = span, .message = message };
        return error.InvalidRule;
    }

    fn text(self: *const Parser, span: ast.Span) []const u8 {
        return self.source[span.start..span.end];
    }

    fn skipTrivia(self: *Parser) void {
        while (self.offset < self.source.len) {
            const c = self.source[self.offset];
            if (c == ' ' or c == '\t' or c == '\n' or c == '\r') {
                self.offset += 1;
            } else if (c == '%') {
                while (self.offset < self.source.len and self.source[self.offset] != '\n') self.offset += 1;
            } else break;
        }
    }

    fn isNameByte(c: u8) bool {
        return std.ascii.isAlphanumeric(c) or c == '_';
    }

    fn advance(self: *Parser) Error!void {
        self.skipTrivia();
        const start = self.offset;
        if (start >= self.source.len) {
            self.token = .{ .tag = .end, .span = spanOf(start, start) };
            return;
        }
        const c = self.source[start];
        const tag: Tag = switch (c) {
            '(' => self.single(.left_paren),
            ')' => self.single(.right_paren),
            ',' => self.single(.comma),
            '.' => self.single(.period),
            '=' => self.single(.eq),
            ':' => blk: {
                if (self.peek(1) != '-') return self.fail(spanOf(start, start + 1), "expected ':-'");
                self.offset += 2;
                break :blk .implies;
            },
            '!' => blk: {
                if (self.peek(1) != '=') return self.fail(spanOf(start, start + 1), "expected '!='");
                self.offset += 2;
                break :blk .ne;
            },
            '<' => blk: {
                self.offset += 1;
                if (self.peek(0) == '=') {
                    self.offset += 1;
                    break :blk .le;
                }
                if (self.peek(0) == '>') {
                    self.offset += 1;
                    break :blk .ne;
                }
                break :blk .lt;
            },
            '>' => blk: {
                self.offset += 1;
                if (self.peek(0) == '=') {
                    self.offset += 1;
                    break :blk .ge;
                }
                break :blk .gt;
            },
            '"', '\'' => blk: {
                self.offset += 1;
                while (self.offset < self.source.len and self.source[self.offset] != c) {
                    if (self.source[self.offset] == '\n') break;
                    self.offset += if (self.source[self.offset] == '\\') 2 else 1;
                }
                if (self.offset >= self.source.len or self.source[self.offset] != c)
                    return self.fail(spanOf(start, @min(self.offset, self.source.len)), "unterminated string");
                self.offset += 1;
                break :blk .string;
            },
            else => blk: {
                if (std.ascii.isDigit(c) or (c == '-' and std.ascii.isDigit(self.peek(1)))) {
                    self.offset += 1;
                    while (std.ascii.isDigit(self.peek(0))) self.offset += 1;
                    // A period ends a clause unless a digit follows it.
                    if (self.peek(0) == '.' and std.ascii.isDigit(self.peek(1))) {
                        self.offset += 1;
                        while (std.ascii.isDigit(self.peek(0))) self.offset += 1;
                        break :blk .float;
                    }
                    break :blk .integer;
                }
                if (std.ascii.isAlphabetic(c) or c == '_') {
                    while (isNameByte(self.peek(0))) self.offset += 1;
                    if (self.offset - start == 1 and c == '_') break :blk .wildcard;
                    break :blk if (std.ascii.isUpper(c) or c == '_') .variable else .identifier;
                }
                return self.fail(spanOf(start, start + 1), "unexpected character");
            },
        };
        self.token = .{ .tag = tag, .span = spanOf(start, self.offset) };
    }

    fn single(self: *Parser, tag: Tag) Tag {
        self.offset += 1;
        return tag;
    }

    fn peek(self: *const Parser, ahead: usize) u8 {
        const at = self.offset + ahead;
        return if (at < self.source.len) self.source[at] else 0;
    }

    fn expect(self: *Parser, tag: Tag, message: []const u8) Error!ast.Span {
        if (self.token.tag != tag) return self.fail(self.token.span, message);
        const found = self.token.span;
        try self.advance();
        return found;
    }

    fn program(self: *Parser) Error!ast.Program {
        var directives: std.ArrayList(ast.Directive) = .empty;
        var rules: std.ArrayList(ast.Rule) = .empty;
        try self.advance();
        while (self.token.tag != .end) {
            if (directives.items.len + rules.items.len >= self.limits.clauses)
                return self.fail(self.token.span, "too many clauses");
            if (self.token.tag == .implies) {
                try directives.append(self.arena, try self.directive());
            } else {
                try rules.append(self.arena, try self.rule());
            }
        }
        return .{
            .source = self.source,
            .directives = try directives.toOwnedSlice(self.arena),
            .rules = try rules.toOwnedSlice(self.arena),
        };
    }

    fn directive(self: *Parser) Error!ast.Directive {
        const start = self.token.span.start;
        try self.advance();
        const name_span = try self.expect(.identifier, "expected a property name after ':-'");
        const property = std.meta.stringToEnum(ast.Property, self.text(name_span)) orelse
            return self.fail(name_span, "unknown property; use transitive, symmetric, inverse or sub_predicate");
        _ = try self.expect(.left_paren, "expected '('");
        var predicates: std.ArrayList(ast.PredicateRef) = .empty;
        while (true) {
            try predicates.append(self.arena, try self.predicateName());
            if (self.token.tag != .comma) break;
            try self.advance();
        }
        _ = try self.expect(.right_paren, "expected ')'");
        const end = try self.expect(.period, "expected '.' at the end of the directive");
        if (predicates.items.len != property.arity())
            return self.fail(spanOf(start, end.end), "wrong number of predicates for this property");
        return .{
            .span = spanOf(start, end.end),
            .property = property,
            .predicates = try predicates.toOwnedSlice(self.arena),
        };
    }

    fn rule(self: *Parser) Error!ast.Rule {
        const start = self.token.span.start;
        const head = try self.atom();
        if (self.token.tag == .period)
            return self.fail(head.span, "a rule needs a body; stored facts are not written as rules");
        _ = try self.expect(.implies, "expected ':-' after the rule head");
        var body: std.ArrayList(ast.Literal) = .empty;
        while (true) {
            if (body.items.len >= self.limits.body_literals)
                return self.fail(self.token.span, "too many literals in one rule body");
            try body.append(self.arena, try self.literal());
            if (self.token.tag != .comma) break;
            try self.advance();
        }
        const end = try self.expect(.period, "expected ',' or '.' after a body literal");
        return .{ .span = spanOf(start, end.end), .head = head, .body = try body.toOwnedSlice(self.arena) };
    }

    fn literal(self: *Parser) Error!ast.Literal {
        if (self.token.tag == .identifier) {
            const word = self.text(self.token.span);
            if (std.mem.eql(u8, word, "not")) {
                const start = self.token.span.start;
                try self.advance();
                var negated = try self.atom();
                negated.span.start = start;
                return .{ .negative = negated };
            }
            // A bare word followed by '(' is an atom; otherwise it is a
            // constant on the left of a comparison.
            if (self.followedByParen()) return .{ .positive = try self.atom() };
        }
        if (self.token.tag == .string and self.followedByParen()) return .{ .positive = try self.atom() };
        const left = try self.term();
        const op: ast.CompareOp = switch (self.token.tag) {
            .eq => .eq,
            .ne => .ne,
            .lt => .lt,
            .le => .le,
            .gt => .gt,
            .ge => .ge,
            else => return self.fail(self.token.span, "expected a comparison operator"),
        };
        try self.advance();
        const right = try self.term();
        return .{ .comparison = .{
            .span = spanOf(left.span.start, right.span.end),
            .op = op,
            .left = left,
            .right = right,
        } };
    }

    fn followedByParen(self: *const Parser) bool {
        var ahead = self.offset;
        while (ahead < self.source.len and std.ascii.isWhitespace(self.source[ahead])) ahead += 1;
        return ahead < self.source.len and self.source[ahead] == '(';
    }

    /// A predicate name is a lowercase word, or any name in quotes so that
    /// stored names such as `'LEADS'` can be written.
    fn predicateName(self: *Parser) Error!ast.PredicateRef {
        const at = self.token.span;
        const name = switch (self.token.tag) {
            .identifier => self.text(at),
            .string => try self.unescape(at),
            else => return self.fail(at, "expected a predicate name"),
        };
        if (name.len == 0) return self.fail(at, "expected a predicate name");
        try self.advance();
        return .{ .span = at, .name = name };
    }

    fn atom(self: *Parser) Error!ast.Atom {
        const ref = try self.predicateName();
        const name = ref.span;
        _ = try self.expect(.left_paren, "expected '(' after the predicate name");
        var args: std.ArrayList(ast.Term) = .empty;
        while (true) {
            if (args.items.len >= self.limits.arguments) return self.fail(self.token.span, "too many arguments");
            try args.append(self.arena, try self.term());
            if (self.token.tag != .comma) break;
            try self.advance();
        }
        const end = try self.expect(.right_paren, "expected ',' or ')' after an argument");
        return .{
            .span = spanOf(name.start, end.end),
            .predicate = ref.name,
            .args = try args.toOwnedSlice(self.arena),
        };
    }

    fn term(self: *Parser) Error!ast.Term {
        const at = self.token.span;
        const raw = self.text(at);
        const value: ast.Value = switch (self.token.tag) {
            .variable => .{ .variable = raw },
            .wildcard => .wildcard,
            .identifier => if (std.mem.eql(u8, raw, "true"))
                .{ .boolean = true }
            else if (std.mem.eql(u8, raw, "false"))
                .{ .boolean = false }
            else
                .{ .string = raw },
            .string => .{ .string = try self.unescape(at) },
            .integer => .{ .integer = std.fmt.parseInt(i64, raw, 10) catch
                return self.fail(at, "integer out of range") },
            .float => .{ .float = std.fmt.parseFloat(f64, raw) catch
                return self.fail(at, "invalid number") },
            else => return self.fail(at, "expected a variable or a constant"),
        };
        try self.advance();
        return .{ .span = at, .value = value };
    }

    fn unescape(self: *Parser, at: ast.Span) Error![]const u8 {
        const inner = self.source[at.start + 1 .. at.end - 1];
        if (std.mem.indexOfScalar(u8, inner, '\\') == null) return inner;
        var out: std.ArrayList(u8) = .empty;
        var i: usize = 0;
        while (i < inner.len) : (i += 1) {
            if (inner[i] != '\\') {
                try out.append(self.arena, inner[i]);
                continue;
            }
            i += 1;
            try out.append(self.arena, switch (inner[i]) {
                'n' => '\n',
                't' => '\t',
                '\\', '"', '\'' => inner[i],
                else => return self.fail(at, "unknown escape in string"),
            });
        }
        return out.toOwnedSlice(self.arena);
    }
};

fn spanOf(start: usize, end: usize) ast.Span {
    return .{ .start = @intCast(start), .end = @intCast(end) };
}

/// Parses `source` into a program allocated in `arena`. Names and unescaped
/// strings point into `source`, which must outlive the result.
pub fn parse(arena: Allocator, source: []const u8, limits: Limits, diagnostic: *Diagnostic) Error!ast.Program {
    var parser: Parser = .{ .arena = arena, .source = source, .limits = limits, .diagnostic = diagnostic };
    if (source.len > limits.source_bytes) return parser.fail(spanOf(0, 0), "rule text is too long");
    return parser.program();
}

const testing = std.testing;

fn parseForTest(arena: Allocator, source: []const u8) Error!ast.Program {
    var diagnostic: Diagnostic = .{};
    return parse(arena, source, .{}, &diagnostic);
}

test "parses directives, rules, negation and comparisons" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const program = try parseForTest(arena_state.allocator(),
        \\% properties
        \\:- transitive(is_a).
        \\:- inverse(part_of, has_part).
        \\owner(Svc, P) :- part_of(Svc, Team), leads(P, Team), not departed(P).
        \\violation(born_after_death, P) :- born(P, D1), died(P, D2), D2 < D1.
        \\senior(P) :- level(P, L), L >= 5, name(P, "Dana \"D\" Li"), ratio(P, 0.5), flag(P, true), peer(P, _).
    );
    try testing.expectEqual(@as(usize, 2), program.directives.len);
    try testing.expectEqual(ast.Property.inverse, program.directives[1].property);
    try testing.expectEqualStrings("has_part", program.directives[1].predicates[1].name);
    try testing.expectEqual(@as(usize, 3), program.rules.len);

    const owner = program.rules[0];
    try testing.expectEqualStrings("owner", owner.head.predicate);
    try testing.expectEqual(@as(usize, 3), owner.body.len);
    try testing.expectEqualStrings("departed", owner.body[2].negative.predicate);
    try testing.expectEqualStrings("not departed(P)", program.source[owner.body[2].negative.span.start..owner.body[2].negative.span.end]);

    const violation = program.rules[1];
    try testing.expectEqualStrings("born_after_death", violation.head.args[0].value.string);
    try testing.expectEqual(ast.CompareOp.lt, violation.body[2].comparison.op);

    const senior = program.rules[2];
    try testing.expectEqual(@as(i64, 5), senior.body[1].comparison.right.value.integer);
    try testing.expectEqualStrings("Dana \"D\" Li", senior.body[2].positive.args[1].value.string);
    try testing.expectEqual(@as(f64, 0.5), senior.body[3].positive.args[1].value.float);
    try testing.expect(senior.body[4].positive.args[1].value.boolean);
    try testing.expect(senior.body[5].positive.args[1].value == .wildcard);
}

test "quoted predicate names keep their case" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const program = try parseForTest(arena_state.allocator(),
        \\:- transitive('REPORTS_TO').
        \\boss(P, B) :- 'REPORTS_TO'(P, B), not "Departed"(B), 'x' != P.
    );
    try testing.expectEqualStrings("REPORTS_TO", program.directives[0].predicates[0].name);
    try testing.expectEqualStrings("REPORTS_TO", program.rules[0].body[0].positive.predicate);
    try testing.expectEqualStrings("Departed", program.rules[0].body[1].negative.predicate);
    try testing.expectEqualStrings("x", program.rules[0].body[2].comparison.left.value.string);
}

test "reports the position of a syntax error" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const cases = [_]struct { source: []const u8, at: u32, message: []const u8 }{
        .{ .source = "owner(X, Y).", .at = 0, .message = "a rule needs a body; stored facts are not written as rules" },
        .{ .source = "owner(X) :- part_of(X, Y)", .at = 25, .message = "expected ',' or '.' after a body literal" },
        .{ .source = "owner(X) :- part_of(X, Y), X ~ Y.", .at = 29, .message = "unexpected character" },
        .{ .source = ":- reflexive(p).", .at = 3, .message = "unknown property; use transitive, symmetric, inverse or sub_predicate" },
        .{ .source = ":- inverse(p).", .at = 0, .message = "wrong number of predicates for this property" },
        .{ .source = "owner(X) :- name(X, \"open).", .at = 20, .message = "unterminated string" },
        .{ .source = "Owner(X) :- p(X, Y).", .at = 0, .message = "expected a predicate name" },
    };
    for (cases) |case| {
        var diagnostic: Diagnostic = .{};
        try testing.expectError(error.InvalidRule, parse(arena_state.allocator(), case.source, .{}, &diagnostic));
        try testing.expectEqual(case.at, diagnostic.span.start);
        try testing.expectEqualStrings(case.message, diagnostic.message);
    }
}

test "enforces size limits" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    var diagnostic: Diagnostic = .{};
    try testing.expectError(error.InvalidRule, parse(arena_state.allocator(), "a(X) :- b(X, Y), c(X, Y).", .{ .body_literals = 1 }, &diagnostic));
    try testing.expectEqualStrings("too many literals in one rule body", diagnostic.message);
    try testing.expectError(error.InvalidRule, parse(arena_state.allocator(), "a(X) :- b(X, Y).", .{ .source_bytes = 4 }, &diagnostic));
    try testing.expectEqualStrings("rule text is too long", diagnostic.message);
}
