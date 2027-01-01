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

//! Scanner and syntax tree builder for the rule language. The grammar is
//! `grammar/datalog.y`, compiled by `lib/yacc` into `grammar/generated`.

const std = @import("std");
const ast = @import("ast.zig");
const generated = @import("grammar/generated/root.zig");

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
    not,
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
                    if (std.ascii.isUpper(c) or c == '_') break :blk .variable;
                    break :blk if (std.mem.eql(u8, self.source[start..self.offset], "not")) .not else .identifier;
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

/// Terminal of the generated grammar for a scanned token.
fn terminal(tag: Tag) u16 {
    return generated.tokenId(switch (tag) {
        .identifier => .IDENT,
        .variable => .VARIABLE,
        .wildcard => .WILDCARD,
        .string => .STRING,
        .integer => .INTEGER,
        .float => .FLOAT,
        .not => .NOT,
        .left_paren => .LPAREN,
        .right_paren => .RPAREN,
        .comma => .COMMA,
        .period => .PERIOD,
        .implies => .IMPLIES,
        .eq => .EQ,
        .ne => .NE,
        .lt => .LT,
        .le => .LE,
        .gt => .GT,
        .ge => .GE,
        .end => unreachable,
    });
}

/// Static text for a token the grammar rejected, chosen from the terminals it
/// would have accepted there.
fn syntaxMessage(expected: []const []const u8, found: Tag, in: struct { body: bool, arguments: bool, compared: bool }) []const u8 {
    const Set = struct {
        names: []const []const u8,
        fn has(self: @This(), name: []const u8) bool {
            for (self.names) |item| if (std.mem.eql(u8, item, name)) return true;
            return false;
        }
    };
    const set: Set = .{ .names = expected };
    if (set.has("IMPLIES")) {
        if (set.has("IDENT")) return "expected a predicate name or a ':-' directive";
        // The tables accept any token that can follow an atom anywhere, so
        // the clause read so far says which of them fit here.
        if (set.has("COMMA")) return if (in.body) "expected ',' or '.' after a body literal" else "expected ':-' after the rule head";
        if (found == .period) return "a rule needs a body; stored facts are not written as rules";
        return "expected ':-' after the rule head";
    }
    if (set.has("LPAREN") and set.has("EQ")) return "expected '(' or a comparison operator";
    if (set.has("COMMA") and set.has("RPAREN") and set.has("PERIOD")) return if (in.arguments) "expected ',' or ')'" else if (in.compared) "expected ',' or '.' after a body literal" else "expected a comparison operator";
    if (set.has("COMMA") and set.has("RPAREN")) return "expected ',' or ')'";
    if (set.has("COMMA") and set.has("PERIOD")) return "expected ',' or '.' after a body literal";
    if (set.has("LPAREN")) return "expected '('";
    if (set.has("EQ")) return "expected a comparison operator";
    if (set.has("NOT")) return "expected a body literal";
    if (set.has("VARIABLE")) return "expected a variable or a constant";
    if (set.has("STRING")) return "expected a predicate name";
    if (set.has("IDENT")) return "expected a property name after ':-'";
    if (set.has("PERIOD")) return "expected '.'";
    if (set.has("RPAREN")) return "expected ')'";
    return "unexpected token";
}

/// Builds the syntax tree from the generated parser's shifts and reductions.
/// The value stack mirrors the parser's symbol stack.
const Builder = struct {
    lexer: *Parser,
    tokens: []const Token,
    limits: Limits,
    stack: std.ArrayList(Node) = .empty,
    directives: std.ArrayList(ast.Directive) = .empty,
    rules: std.ArrayList(ast.Rule) = .empty,

    const Node = union(enum) {
        token: u32,
        none,
        name: ast.PredicateRef,
        names: std.ArrayList(ast.PredicateRef),
        term: ast.Term,
        terms: std.ArrayList(ast.Term),
        atom: ast.Atom,
        literal: ast.Literal,
        body: std.ArrayList(ast.Literal),
        compare: ast.CompareOp,
        directive: ast.Directive,
        rule: ast.Rule,
    };

    pub fn shift(self: *Builder, event: generated.Shift) Error!void {
        try self.stack.append(self.lexer.arena, .{ .token = @intCast(event.token_index) });
    }

    pub fn accept(_: *Builder, _: generated.Accept) Error!void {}

    pub fn reduce(self: *Builder, event: generated.Reduction) Error!void {
        const arena = self.lexer.arena;
        const args = self.stack.items[self.stack.items.len - event.rhs_len ..];
        const info = generated.productionInfo(event.production).?;
        const rule = info.rule orelse return;
        const node: Node = switch (rule) {
            .program => node: {
                if (args.len == 2) switch (args[1]) {
                    .directive => |item| {
                        if (self.directives.items.len + self.rules.items.len >= self.limits.clauses) return self.lexer.fail(item.span, "too many clauses");
                        try self.directives.append(arena, item);
                    },
                    .rule => |item| {
                        if (self.directives.items.len + self.rules.items.len >= self.limits.clauses) return self.lexer.fail(item.span, "too many clauses");
                        try self.rules.append(arena, item);
                    },
                    else => unreachable,
                };
                break :node .none;
            },
            .clause => args[0],
            .directive => node: {
                const name_span = self.at(args[1]);
                const property = std.meta.stringToEnum(ast.Property, self.lexer.text(name_span)) orelse
                    return self.lexer.fail(name_span, "unknown property; use transitive, symmetric, inverse or sub_predicate");
                const span = spanOf(self.at(args[0]).start, self.at(args[5]).end);
                var predicates = args[3].names;
                if (predicates.items.len != property.arity()) return self.lexer.fail(span, "wrong number of predicates for this property");
                break :node .{ .directive = .{ .span = span, .property = property, .predicates = try predicates.toOwnedSlice(arena) } };
            },
            .names => node: {
                var list: std.ArrayList(ast.PredicateRef) = if (args.len == 1) .empty else args[0].names;
                try list.append(arena, args[args.len - 1].name);
                break :node .{ .names = list };
            },
            .name => .{ .name = try self.predicateName(args[0]) },
            .rule => node: {
                var body = args[2].body;
                const head = args[0].atom;
                break :node .{ .rule = .{ .span = spanOf(head.span.start, self.at(args[3]).end), .head = head, .body = try body.toOwnedSlice(arena) } };
            },
            .body => node: {
                var list: std.ArrayList(ast.Literal) = if (args.len == 1) .empty else args[0].body;
                const literal = args[args.len - 1].literal;
                if (list.items.len >= self.limits.body_literals) return self.lexer.fail(literalSpan(literal), "too many literals in one rule body");
                try list.append(arena, literal);
                break :node .{ .body = list };
            },
            .literal => switch (args.len) {
                1 => .{ .literal = .{ .positive = args[0].atom } },
                2 => node: {
                    var negated = args[1].atom;
                    negated.span.start = self.at(args[0]).start;
                    break :node .{ .literal = .{ .negative = negated } };
                },
                else => .{ .literal = .{ .comparison = .{
                    .span = spanOf(args[0].term.span.start, args[2].term.span.end),
                    .op = args[1].compare,
                    .left = args[0].term,
                    .right = args[2].term,
                } } },
            },
            .atom => node: {
                const ref = try self.predicateName(args[0]);
                var terms = args[2].terms;
                break :node .{ .atom = .{ .span = spanOf(ref.span.start, self.at(args[3]).end), .predicate = ref.name, .args = try terms.toOwnedSlice(arena) } };
            },
            .terms => node: {
                var list: std.ArrayList(ast.Term) = if (args.len == 1) .empty else args[0].terms;
                const argument = args[args.len - 1].term;
                if (list.items.len >= self.limits.arguments) return self.lexer.fail(argument.span, "too many arguments");
                try list.append(arena, argument);
                break :node .{ .terms = list };
            },
            .term => .{ .term = try self.term(args[0]) },
            .compare => .{ .compare = switch (self.tokens[args[0].token].tag) {
                .eq => .eq,
                .ne => .ne,
                .lt => .lt,
                .le => .le,
                .gt => .gt,
                .ge => .ge,
                else => unreachable,
            } },
        };
        self.stack.items.len -= event.rhs_len;
        try self.stack.append(arena, node);
    }

    fn at(self: *const Builder, node: Node) ast.Span {
        return self.tokens[node.token].span;
    }

    fn literalSpan(literal: ast.Literal) ast.Span {
        return switch (literal) {
            .positive, .negative => |atom| atom.span,
            .comparison => |comparison| comparison.span,
        };
    }

    /// A predicate name is a lowercase word, or any name in quotes so that
    /// stored names such as `'LEADS'` can be written.
    fn predicateName(self: *Builder, node: Node) Error!ast.PredicateRef {
        const token = self.tokens[node.token];
        const name = if (token.tag == .string) try self.lexer.unescape(token.span) else self.lexer.text(token.span);
        if (name.len == 0) return self.lexer.fail(token.span, "expected a predicate name");
        return .{ .span = token.span, .name = name };
    }

    fn term(self: *Builder, node: Node) Error!ast.Term {
        const token = self.tokens[node.token];
        const raw = self.lexer.text(token.span);
        const value: ast.Value = switch (token.tag) {
            .variable => .{ .variable = raw },
            .wildcard => .wildcard,
            .identifier => if (std.mem.eql(u8, raw, "true"))
                .{ .boolean = true }
            else if (std.mem.eql(u8, raw, "false"))
                .{ .boolean = false }
            else
                .{ .string = raw },
            .string => .{ .string = try self.lexer.unescape(token.span) },
            .integer => .{ .integer = std.fmt.parseInt(i64, raw, 10) catch
                return self.lexer.fail(token.span, "integer out of range") },
            .float => .{ .float = std.fmt.parseFloat(f64, raw) catch
                return self.lexer.fail(token.span, "invalid number") },
            else => unreachable,
        };
        return .{ .span = token.span, .value = value };
    }
};

/// Parses `source` into a program allocated in `arena`. Names and unescaped
/// strings point into `source`, which must outlive the result.
///
/// The generated grammar in `grammar/datalog.y` decides what is accepted. The
/// scanner above produces its terminals and `Builder` gives each production
/// its meaning.
pub fn parse(arena: Allocator, source: []const u8, limits: Limits, diagnostic: *Diagnostic) Error!ast.Program {
    var lexer: Parser = .{ .arena = arena, .source = source, .limits = limits, .diagnostic = diagnostic };
    if (source.len > limits.source_bytes) return lexer.fail(spanOf(0, 0), "rule text is too long");
    var tokens: std.ArrayList(Token) = .empty;
    var ids: std.ArrayList(u16) = .empty;
    while (true) {
        try lexer.advance();
        if (lexer.token.tag == .end) break;
        try tokens.append(arena, lexer.token);
        try ids.append(arena, terminal(lexer.token.tag));
    }
    const end = lexer.token;

    if (try generated.parseDiagnostic(arena, ids.items)) |failure| {
        const found = if (failure.token_index < tokens.items.len) tokens.items[failure.token_index] else end;
        // A term outside an argument list is the right side of a comparison
        // when an operator sits two tokens back.
        const compared = failure.token_index >= 2 and failure.token_index <= tokens.items.len and switch (tokens.items[failure.token_index - 2].tag) {
            .eq, .ne, .lt, .le, .gt, .ge => true,
            else => false,
        };
        var in_body = false;
        var open: isize = 0;
        var back = @min(failure.token_index, tokens.items.len);
        while (back > 0 and tokens.items[back - 1].tag != .period) : (back -= 1) {
            switch (tokens.items[back - 1].tag) {
                .implies => in_body = true,
                .left_paren => open += 1,
                .right_paren => open -= 1,
                else => {},
            }
        }
        return lexer.fail(found.span, syntaxMessage(failure.expected, found.tag, .{ .body = in_body, .arguments = open > 0, .compared = compared }));
    }

    var builder: Builder = .{ .lexer = &lexer, .tokens = tokens.items, .limits = limits };
    // One state per symbol on the parser's stack, which never holds more
    // symbols than tokens read, plus the start state and the empty program.
    const states = try arena.alloc(u16, tokens.items.len + 4);
    generated.parseWithEvents(ids.items, states, &builder) catch |err| switch (err) {
        error.OutOfMemory, error.InvalidRule => |known| return known,
        else => return lexer.fail(end.span, "rule text could not be parsed"),
    };
    return .{
        .source = source,
        .directives = try builder.directives.toOwnedSlice(arena),
        .rules = try builder.rules.toOwnedSlice(arena),
    };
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
        .{ .source = "owner(X, Y).", .at = 11, .message = "a rule needs a body; stored facts are not written as rules" },
        .{ .source = "owner(X) :- part_of(X, Y)", .at = 25, .message = "expected ',' or '.' after a body literal" },
        .{ .source = "owner(X) :- part_of(X, Y), X ~ Y.", .at = 29, .message = "unexpected character" },
        .{ .source = ":- reflexive(p).", .at = 3, .message = "unknown property; use transitive, symmetric, inverse or sub_predicate" },
        .{ .source = ":- inverse(p).", .at = 0, .message = "wrong number of predicates for this property" },
        .{ .source = "owner(X) :- name(X, \"open).", .at = 20, .message = "unterminated string" },
        .{ .source = "Owner(X) :- p(X, Y).", .at = 0, .message = "expected a predicate name or a ':-' directive" },
        .{ .source = "owner(X) :- part_of(X Y).", .at = 22, .message = "expected ',' or ')'" },
        .{ .source = "owner(X) :- p(X), X Y.", .at = 20, .message = "expected a comparison operator" },
        .{ .source = "owner(X) :- p(X), X < Y Z.", .at = 24, .message = "expected ',' or '.' after a body literal" },
        .{ .source = "owner(X) :- part_of X.", .at = 20, .message = "expected '(' or a comparison operator" },
        .{ .source = "owner(X) :- not X.", .at = 16, .message = "expected a predicate name" },
        .{ .source = "owner(X) :- p(X), .", .at = 18, .message = "expected a body literal" },
        .{ .source = "owner(X) :- p(X) q(X).", .at = 17, .message = "expected ',' or '.' after a body literal" },
        .{ .source = "owner(X) p(X).", .at = 9, .message = "expected ':-' after the rule head" },
        .{ .source = ":- transitive p.", .at = 14, .message = "expected '('" },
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
