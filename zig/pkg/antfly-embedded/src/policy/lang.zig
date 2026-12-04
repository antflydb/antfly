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

//! Policy expression language: lexer, parser, type checker, and evaluators.
//!
//! A policy is one loop-free expression over a hook's read-only input fields.
//! Every value is an `i64`: booleans are 0 or 1 and enumeration values are
//! their declaration index. Arithmetic saturates and division by zero yields
//! zero, so evaluation is total and deterministic on every platform. See
//! `zig/POLICY_HOOKS.md`.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Value = i64;

pub const max_nodes = 512;
pub const max_depth = 48;
pub const max_source_bytes = 8 * 1024;
pub const max_fields = 48;
pub const max_enum_values = 64;

const min_value = std.math.minInt(i64);
const max_value = std.math.maxInt(i64);

pub const Kind = enum(u8) { int, boolean, enumeration };

pub const Type = struct {
    kind: Kind,
    /// Index into `Schema.enums` when `kind == .enumeration`.
    enum_id: u8 = 0,

    pub const int: Type = .{ .kind = .int };
    pub const boolean: Type = .{ .kind = .boolean };
    pub fn enumeration(id: u8) Type {
        return .{ .kind = .enumeration, .enum_id = id };
    }
    pub fn eql(a: Type, b: Type) bool {
        return a.kind == b.kind and (a.kind != .enumeration or a.enum_id == b.enum_id);
    }
};

pub const EnumType = struct {
    name: []const u8,
    values: []const []const u8,
};

pub const Field = struct {
    /// Prefix used to reference the field, for example `s` in `s.ctx_tokens`.
    scope: []const u8 = "s",
    name: []const u8,
    ty: Type,
    /// Inclusive range of an integer field. The mechanism guarantees it.
    min: Value = 0,
    max: Value = 0,

    pub fn lo(f: Field) Value {
        return if (f.ty.kind == .int) f.min else 0;
    }
    pub fn hi(f: Field, schema: *const Schema) Value {
        return switch (f.ty.kind) {
            .int => f.max,
            .boolean => 1,
            .enumeration => @as(Value, @intCast(schema.enums[f.ty.enum_id].values.len)) - 1,
        };
    }
};

pub const Schema = struct {
    enums: []const EnumType = &.{},
    fields: []const Field,
    output: Type,
    /// Inclusive range of an integer output.
    output_min: Value = 0,
    output_max: Value = 0,

    pub fn outputLo(s: *const Schema) Value {
        return switch (s.output.kind) {
            .int => s.output_min,
            else => 0,
        };
    }
    pub fn outputHi(s: *const Schema) Value {
        return switch (s.output.kind) {
            .int => s.output_max,
            .boolean => 1,
            .enumeration => @as(Value, @intCast(s.enums[s.output.enum_id].values.len)) - 1,
        };
    }

    pub fn fieldIndex(s: *const Schema, scope: []const u8, name: []const u8) ?u16 {
        for (s.fields, 0..) |f, i| {
            if (std.mem.eql(u8, f.scope, scope) and std.mem.eql(u8, f.name, name)) return @intCast(i);
        }
        return null;
    }

    pub fn enumIndex(s: *const Schema, id: u8, name: []const u8) ?u8 {
        for (s.enums[id].values, 0..) |v, i| {
            if (std.mem.eql(u8, v, name)) return @intCast(i);
        }
        return null;
    }

    /// Returns an error description if the schema itself is unusable.
    pub fn validate(s: *const Schema) ?[]const u8 {
        if (s.fields.len > max_fields) return "too many fields";
        if (s.enums.len > 255) return "too many enumerations";
        for (s.enums) |e| {
            if (e.values.len == 0) return "empty enumeration";
            if (e.values.len > max_enum_values) return "enumeration has too many values";
        }
        for (s.fields) |f| {
            if (f.ty.kind == .int and f.min > f.max) return "integer field has min > max";
            if (f.ty.kind == .enumeration and f.ty.enum_id >= s.enums.len) return "field references an unknown enumeration";
        }
        if (s.output.kind == .int and s.output_min > s.output_max) return "integer output has min > max";
        if (s.output.kind == .enumeration and s.output.enum_id >= s.enums.len) return "output references an unknown enumeration";
        return null;
    }
};

pub const Op = enum(u8) {
    literal,
    enum_literal,
    field,
    out,
    neg,
    not,
    add,
    sub,
    mul,
    div,
    eq,
    ne,
    lt,
    le,
    gt,
    ge,
    @"and",
    @"or",
    implies,
    cond,
    min,
    max,
    abs,
    clamp,
};

pub const Node = struct {
    op: Op,
    ty: Type = Type.int,
    a: u16 = 0,
    b: u16 = 0,
    c: u16 = 0,
    /// Literal value, field index, or resolved enum index.
    value: Value = 0,
    /// Source span, for diagnostics and unresolved enum literals.
    start: u32 = 0,
    len: u16 = 0,
};

pub const Diagnostic = struct {
    offset: u32 = 0,
    buf: [192]u8 = undefined,
    len: u8 = 0,

    pub fn message(d: *const Diagnostic) []const u8 {
        return d.buf[0..d.len];
    }

    pub fn set(d: *Diagnostic, offset: u32, comptime fmt: []const u8, args: anytype) void {
        d.offset = offset;
        const written = std.fmt.bufPrint(&d.buf, fmt, args) catch d.buf[0..];
        d.len = @intCast(written.len);
    }
};

pub const CompileError = error{ PolicySyntax, PolicyType, PolicyTooLarge } || Allocator.Error;

pub const Mode = enum {
    /// A policy: produces the hook output and cannot read `out`.
    policy,
    /// A rule: a boolean over inputs and `out`.
    rule,
};

/// A compiled, type-checked expression. Immutable after compile.
pub const Program = struct {
    schema: *const Schema,
    mode: Mode,
    nodes: []Node,
    root: u16,
    source: []u8,
    /// Bit i set when field i is read.
    reads: u64,

    pub fn deinit(p: *Program, gpa: Allocator) void {
        gpa.free(p.nodes);
        gpa.free(p.source);
        p.* = undefined;
    }

    /// Evaluates with concrete inputs. `out` is only read by rules.
    pub fn eval(p: *const Program, input: []const Value, out: Value) Value {
        std.debug.assert(input.len == p.schema.fields.len);
        return evalNode(p.nodes, p.root, input, out);
    }

    /// Evaluates over abstract inputs.
    pub fn evalAbstract(p: *const Program, input: []const Abs, out: Abs) Abs {
        return absNode(p.nodes, p.root, input, out);
    }
};

pub fn compile(gpa: Allocator, schema: *const Schema, mode: Mode, source: []const u8, diag: *Diagnostic) CompileError!Program {
    if (schema.validate()) |reason| {
        diag.set(0, "invalid hook schema: {s}", .{reason});
        return error.PolicyType;
    }
    if (source.len > max_source_bytes) {
        diag.set(0, "policy source exceeds {d} bytes", .{max_source_bytes});
        return error.PolicyTooLarge;
    }
    const owned = try gpa.dupe(u8, source);
    errdefer gpa.free(owned);

    var parser: Parser = .{ .gpa = gpa, .source = owned, .schema = schema, .mode = mode, .diag = diag };
    defer parser.nodes.deinit(gpa);
    try parser.advance();
    const root = try parser.parseExpr(0);
    if (parser.tok.kind != .eof) return parser.fail(parser.tok.start, "unexpected '{s}' after expression", .{parser.tok.text(owned)});

    var checker: TypeChecker = .{ .nodes = parser.nodes.items, .schema = schema, .source = owned, .diag = diag, .mode = mode };
    const expected: Type = switch (mode) {
        .policy => schema.output,
        .rule => Type.boolean,
    };
    const got = try checker.check(root, expected, 0);
    if (!got.eql(expected)) {
        diag.set(parser.nodes.items[root].start, "expression has type {s}, hook expects {s}", .{ typeName(schema, got), typeName(schema, expected) });
        return error.PolicyType;
    }
    return .{
        .schema = schema,
        .mode = mode,
        .nodes = try parser.nodes.toOwnedSlice(gpa),
        .root = root,
        .source = owned,
        .reads = checker.reads,
    };
}

pub fn typeName(schema: *const Schema, t: Type) []const u8 {
    return switch (t.kind) {
        .int => "int",
        .boolean => "bool",
        .enumeration => schema.enums[t.enum_id].name,
    };
}

// ---------------------------------------------------------------- lexer

const TokKind = enum {
    eof,
    int,
    ident,
    lparen,
    rparen,
    comma,
    dot,
    plus,
    minus,
    star,
    slash,
    eq,
    ne,
    lt,
    le,
    gt,
    ge,
    arrow,
    kw_if,
    kw_then,
    kw_else,
    kw_and,
    kw_or,
    kw_not,
    kw_true,
    kw_false,
};

const Token = struct {
    kind: TokKind,
    start: u32,
    len: u32,
    value: Value = 0,

    fn text(t: Token, source: []const u8) []const u8 {
        if (t.kind == .eof) return "end of input";
        return source[t.start..][0..t.len];
    }
};

const keywords = [_]struct { []const u8, TokKind }{
    .{ "if", .kw_if },     .{ "then", .kw_then },   .{ "else", .kw_else },
    .{ "and", .kw_and },   .{ "or", .kw_or },       .{ "not", .kw_not },
    .{ "true", .kw_true }, .{ "false", .kw_false },
};

// ---------------------------------------------------------------- parser

const Parser = struct {
    gpa: Allocator,
    source: []const u8,
    schema: *const Schema,
    mode: Mode,
    diag: *Diagnostic,
    pos: u32 = 0,
    tok: Token = .{ .kind = .eof, .start = 0, .len = 0 },
    nodes: std.ArrayList(Node) = .empty,

    fn fail(p: *Parser, offset: u32, comptime fmt: []const u8, args: anytype) CompileError {
        p.diag.set(offset, fmt, args);
        return error.PolicySyntax;
    }

    fn advance(p: *Parser) CompileError!void {
        const s = p.source;
        while (p.pos < s.len) {
            const c = s[p.pos];
            if (c == ' ' or c == '\t' or c == '\n' or c == '\r') {
                p.pos += 1;
            } else if (c == '#') {
                while (p.pos < s.len and s[p.pos] != '\n') p.pos += 1;
            } else break;
        }
        const start = p.pos;
        if (start >= s.len) {
            p.tok = .{ .kind = .eof, .start = start, .len = 0 };
            return;
        }
        const c = s[start];
        if (std.ascii.isDigit(c)) {
            var v: Value = 0;
            while (p.pos < s.len and (std.ascii.isDigit(s[p.pos]) or s[p.pos] == '_')) : (p.pos += 1) {
                if (s[p.pos] == '_') continue;
                v = std.math.mul(Value, v, 10) catch return p.fail(start, "integer literal overflows", .{});
                v = std.math.add(Value, v, s[p.pos] - '0') catch return p.fail(start, "integer literal overflows", .{});
            }
            if (p.pos < s.len and (std.ascii.isAlphabetic(s[p.pos]) or s[p.pos] == '.'))
                return p.fail(start, "malformed number; only integers are supported", .{});
            p.tok = .{ .kind = .int, .start = start, .len = p.pos - start, .value = v };
            return;
        }
        if (std.ascii.isAlphabetic(c) or c == '_') {
            while (p.pos < s.len and (std.ascii.isAlphanumeric(s[p.pos]) or s[p.pos] == '_')) p.pos += 1;
            const word = s[start..p.pos];
            var kind: TokKind = .ident;
            for (keywords) |kw| if (std.mem.eql(u8, kw[0], word)) {
                kind = kw[1];
            };
            p.tok = .{ .kind = kind, .start = start, .len = p.pos - start };
            return;
        }
        const two: []const u8 = if (start + 1 < s.len) s[start .. start + 2] else "";
        const pairs = [_]struct { []const u8, TokKind }{
            .{ "==", .eq }, .{ "!=", .ne }, .{ "<=", .le }, .{ ">=", .ge }, .{ "=>", .arrow },
        };
        for (pairs) |pair| if (std.mem.eql(u8, two, pair[0])) {
            p.pos += 2;
            p.tok = .{ .kind = pair[1], .start = start, .len = 2 };
            return;
        };
        const kind: TokKind = switch (c) {
            '(' => .lparen,
            ')' => .rparen,
            ',' => .comma,
            '.' => .dot,
            '+' => .plus,
            '-' => .minus,
            '*' => .star,
            '/' => .slash,
            '<' => .lt,
            '>' => .gt,
            else => return p.fail(start, "unexpected character '{c}'", .{c}),
        };
        p.pos += 1;
        p.tok = .{ .kind = kind, .start = start, .len = 1 };
    }

    fn expect(p: *Parser, kind: TokKind, what: []const u8) CompileError!Token {
        if (p.tok.kind != kind) return p.fail(p.tok.start, "expected {s}, found '{s}'", .{ what, p.tok.text(p.source) });
        const t = p.tok;
        try p.advance();
        return t;
    }

    fn add(p: *Parser, node: Node) CompileError!u16 {
        if (p.nodes.items.len >= max_nodes) {
            p.diag.set(node.start, "policy exceeds {d} nodes", .{max_nodes});
            return error.PolicyTooLarge;
        }
        try p.nodes.append(p.gpa, node);
        return @intCast(p.nodes.items.len - 1);
    }

    fn checkDepth(p: *Parser, depth: u32) CompileError!void {
        if (depth > max_depth) {
            p.diag.set(p.tok.start, "policy nesting exceeds depth {d}", .{max_depth});
            return error.PolicyTooLarge;
        }
    }

    // expr := implication ; 'if' expressions bind loosest.
    fn parseExpr(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        if (p.tok.kind == .kw_if) {
            const start = p.tok.start;
            try p.advance();
            const c = try p.parseExpr(depth + 1);
            _ = try p.expect(.kw_then, "'then'");
            const t = try p.parseExpr(depth + 1);
            _ = try p.expect(.kw_else, "'else' (every 'if' needs one)");
            const e = try p.parseExpr(depth + 1);
            return p.add(.{ .op = .cond, .a = c, .b = t, .c = e, .start = start });
        }
        return p.parseImplies(depth + 1);
    }

    fn parseImplies(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        const lhs = try p.parseOr(depth + 1);
        if (p.tok.kind == .arrow) {
            const start = p.tok.start;
            try p.advance();
            // Right-associative: a => b => c is a => (b => c).
            const rhs = try p.parseImplies(depth + 1);
            return p.add(.{ .op = .implies, .a = lhs, .b = rhs, .start = start });
        }
        return lhs;
    }

    fn parseOr(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        var lhs = try p.parseAnd(depth + 1);
        while (p.tok.kind == .kw_or) {
            const start = p.tok.start;
            try p.advance();
            const rhs = try p.parseAnd(depth + 1);
            lhs = try p.add(.{ .op = .@"or", .a = lhs, .b = rhs, .start = start });
        }
        return lhs;
    }

    fn parseAnd(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        var lhs = try p.parseNot(depth + 1);
        while (p.tok.kind == .kw_and) {
            const start = p.tok.start;
            try p.advance();
            const rhs = try p.parseNot(depth + 1);
            lhs = try p.add(.{ .op = .@"and", .a = lhs, .b = rhs, .start = start });
        }
        return lhs;
    }

    fn parseNot(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        if (p.tok.kind == .kw_not) {
            const start = p.tok.start;
            try p.advance();
            const operand = try p.parseNot(depth + 1);
            return p.add(.{ .op = .not, .a = operand, .start = start });
        }
        return p.parseCompare(depth + 1);
    }

    fn parseCompare(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        const lhs = try p.parseSum(depth + 1);
        const op: Op = switch (p.tok.kind) {
            .eq => .eq,
            .ne => .ne,
            .lt => .lt,
            .le => .le,
            .gt => .gt,
            .ge => .ge,
            else => return lhs,
        };
        const start = p.tok.start;
        try p.advance();
        const rhs = try p.parseSum(depth + 1);
        switch (p.tok.kind) {
            .eq, .ne, .lt, .le, .gt, .ge => return p.fail(p.tok.start, "comparisons do not chain; use 'and'", .{}),
            else => {},
        }
        return p.add(.{ .op = op, .a = lhs, .b = rhs, .start = start });
    }

    fn parseSum(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        var lhs = try p.parseTerm(depth + 1);
        while (p.tok.kind == .plus or p.tok.kind == .minus) {
            const op: Op = if (p.tok.kind == .plus) .add else .sub;
            const start = p.tok.start;
            try p.advance();
            const rhs = try p.parseTerm(depth + 1);
            lhs = try p.add(.{ .op = op, .a = lhs, .b = rhs, .start = start });
        }
        return lhs;
    }

    fn parseTerm(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        var lhs = try p.parseUnary(depth + 1);
        while (p.tok.kind == .star or p.tok.kind == .slash) {
            const op: Op = if (p.tok.kind == .star) .mul else .div;
            const start = p.tok.start;
            try p.advance();
            const rhs = try p.parseUnary(depth + 1);
            lhs = try p.add(.{ .op = op, .a = lhs, .b = rhs, .start = start });
        }
        return lhs;
    }

    fn parseUnary(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        if (p.tok.kind == .minus) {
            const start = p.tok.start;
            try p.advance();
            const operand = try p.parseUnary(depth + 1);
            return p.add(.{ .op = .neg, .a = operand, .start = start });
        }
        return p.parsePrimary(depth + 1);
    }

    fn parsePrimary(p: *Parser, depth: u32) CompileError!u16 {
        try p.checkDepth(depth);
        const t = p.tok;
        switch (t.kind) {
            .int => {
                try p.advance();
                return p.add(.{ .op = .literal, .value = t.value, .start = t.start, .len = @intCast(t.len) });
            },
            .kw_true, .kw_false => {
                try p.advance();
                return p.add(.{ .op = .literal, .ty = Type.boolean, .value = @intFromBool(t.kind == .kw_true), .start = t.start, .len = @intCast(t.len) });
            },
            .lparen => {
                try p.advance();
                const inner = try p.parseExpr(depth + 1);
                _ = try p.expect(.rparen, "')'");
                return inner;
            },
            .ident => {
                try p.advance();
                const name = t.text(p.source);
                if (p.tok.kind == .dot) {
                    try p.advance();
                    const member = try p.expect(.ident, "field name");
                    const member_name = member.text(p.source);
                    const index = p.schema.fieldIndex(name, member_name) orelse
                        return p.fail(t.start, "unknown field '{s}.{s}'", .{ name, member_name });
                    return p.add(.{ .op = .field, .value = index, .start = t.start, .len = @intCast(member.start + member.len - t.start) });
                }
                if (p.tok.kind == .lparen) return p.parseCall(t, depth + 1);
                if (std.mem.eql(u8, name, "out")) {
                    if (p.mode != .rule) return p.fail(t.start, "'out' is only available in rules", .{});
                    return p.add(.{ .op = .out, .start = t.start, .len = @intCast(t.len) });
                }
                return p.add(.{ .op = .enum_literal, .start = t.start, .len = @intCast(t.len) });
            },
            else => return p.fail(t.start, "expected a value, found '{s}'", .{t.text(p.source)}),
        }
    }

    fn parseCall(p: *Parser, name_tok: Token, depth: u32) CompileError!u16 {
        const name = name_tok.text(p.source);
        const functions = [_]struct { []const u8, Op, u8 }{
            .{ "min", .min, 2 }, .{ "max", .max, 2 }, .{ "abs", .abs, 1 }, .{ "clamp", .clamp, 3 },
        };
        const spec = for (functions) |f| {
            if (std.mem.eql(u8, f[0], name)) break f;
        } else return p.fail(name_tok.start, "unknown function '{s}'; available: min, max, abs, clamp", .{name});
        _ = try p.expect(.lparen, "'('");
        var args: [3]u16 = .{ 0, 0, 0 };
        var count: u8 = 0;
        while (true) {
            if (count == spec[2]) return p.fail(p.tok.start, "{s} takes {d} arguments", .{ name, spec[2] });
            args[count] = try p.parseExpr(depth + 1);
            count += 1;
            if (p.tok.kind == .comma) {
                try p.advance();
                continue;
            }
            break;
        }
        _ = try p.expect(.rparen, "')'");
        if (count != spec[2]) return p.fail(name_tok.start, "{s} takes {d} arguments, got {d}", .{ name, spec[2], count });
        return p.add(.{ .op = spec[1], .a = args[0], .b = args[1], .c = args[2], .start = name_tok.start, .len = @intCast(name_tok.len) });
    }
};

// ---------------------------------------------------------------- type checker

const TypeChecker = struct {
    nodes: []Node,
    schema: *const Schema,
    source: []const u8,
    diag: *Diagnostic,
    mode: Mode,
    reads: u64 = 0,

    fn fail(c: *TypeChecker, node: u16, comptime fmt: []const u8, args: anytype) CompileError {
        c.diag.set(c.nodes[node].start, fmt, args);
        return error.PolicyType;
    }

    fn want(c: *TypeChecker, node: u16, got: Type, expected: Type) CompileError!void {
        if (!got.eql(expected))
            return c.fail(node, "expected {s}, found {s}", .{ typeName(c.schema, expected), typeName(c.schema, got) });
    }

    fn check(c: *TypeChecker, index: u16, expected: ?Type, depth: u32) CompileError!Type {
        if (depth > max_depth * 2) return c.fail(index, "policy nesting is too deep", .{});
        const n = &c.nodes[index];
        const t: Type = switch (n.op) {
            .literal => n.ty,
            .enum_literal => blk: {
                const name = c.source[n.start..][0..n.len];
                if (expected) |e| if (e.kind == .enumeration) {
                    const v = c.schema.enumIndex(e.enum_id, name) orelse
                        return c.fail(index, "'{s}' is not a value of {s}", .{ name, c.schema.enums[e.enum_id].name });
                    n.value = v;
                    break :blk e;
                };
                var found: ?Type = null;
                for (c.schema.enums, 0..) |_, id| {
                    if (c.schema.enumIndex(@intCast(id), name)) |v| {
                        if (found != null) return c.fail(index, "'{s}' is ambiguous; compare it with a typed field", .{name});
                        found = Type.enumeration(@intCast(id));
                        n.value = v;
                    }
                }
                break :blk found orelse return c.fail(index, "unknown name '{s}'", .{name});
            },
            .field => blk: {
                const i: u6 = @intCast(n.value);
                c.reads |= @as(u64, 1) << i;
                break :blk c.schema.fields[@intCast(n.value)].ty;
            },
            .out => c.schema.output,
            .neg, .abs => blk: {
                try c.want(n.a, try c.check(n.a, Type.int, depth + 1), Type.int);
                break :blk Type.int;
            },
            .add, .sub, .mul, .div, .min, .max => blk: {
                try c.want(n.a, try c.check(n.a, Type.int, depth + 1), Type.int);
                try c.want(n.b, try c.check(n.b, Type.int, depth + 1), Type.int);
                break :blk Type.int;
            },
            .clamp => blk: {
                try c.want(n.a, try c.check(n.a, Type.int, depth + 1), Type.int);
                try c.want(n.b, try c.check(n.b, Type.int, depth + 1), Type.int);
                try c.want(n.c, try c.check(n.c, Type.int, depth + 1), Type.int);
                break :blk Type.int;
            },
            .not => blk: {
                try c.want(n.a, try c.check(n.a, Type.boolean, depth + 1), Type.boolean);
                break :blk Type.boolean;
            },
            .@"and", .@"or", .implies => blk: {
                try c.want(n.a, try c.check(n.a, Type.boolean, depth + 1), Type.boolean);
                try c.want(n.b, try c.check(n.b, Type.boolean, depth + 1), Type.boolean);
                break :blk Type.boolean;
            },
            .eq, .ne => blk: {
                // Resolve a bare enum literal against the other operand's type.
                var lhs: Type = undefined;
                var rhs: Type = undefined;
                if (c.nodes[n.a].op == .enum_literal and c.nodes[n.b].op != .enum_literal) {
                    rhs = try c.check(n.b, null, depth + 1);
                    lhs = try c.check(n.a, rhs, depth + 1);
                } else {
                    lhs = try c.check(n.a, null, depth + 1);
                    rhs = try c.check(n.b, lhs, depth + 1);
                }
                if (!lhs.eql(rhs))
                    return c.fail(index, "cannot compare {s} with {s}", .{ typeName(c.schema, lhs), typeName(c.schema, rhs) });
                break :blk Type.boolean;
            },
            .lt, .le, .gt, .ge => blk: {
                try c.want(n.a, try c.check(n.a, Type.int, depth + 1), Type.int);
                try c.want(n.b, try c.check(n.b, Type.int, depth + 1), Type.int);
                break :blk Type.boolean;
            },
            .cond => blk: {
                try c.want(n.a, try c.check(n.a, Type.boolean, depth + 1), Type.boolean);
                const then_t = try c.check(n.b, expected, depth + 1);
                const else_t = try c.check(n.c, then_t, depth + 1);
                if (!then_t.eql(else_t))
                    return c.fail(n.c, "branches have different types: {s} and {s}", .{ typeName(c.schema, then_t), typeName(c.schema, else_t) });
                break :blk then_t;
            },
        };
        n.ty = t;
        return t;
    }
};

// ---------------------------------------------------------------- concrete evaluation

fn divTotal(a: Value, b: Value) Value {
    if (b == 0) return 0;
    if (a == min_value and b == -1) return max_value;
    return @divTrunc(a, b);
}

fn negSat(a: Value) Value {
    return 0 -| a;
}

fn absSat(a: Value) Value {
    return if (a < 0) 0 -| a else a;
}

fn clampTotal(x: Value, lo: Value, hi: Value) Value {
    return @min(@max(x, lo), hi);
}

fn evalNode(nodes: []const Node, index: u16, input: []const Value, out: Value) Value {
    const n = nodes[index];
    return switch (n.op) {
        .literal, .enum_literal => n.value,
        .field => input[@intCast(n.value)],
        .out => out,
        .neg => negSat(evalNode(nodes, n.a, input, out)),
        .abs => absSat(evalNode(nodes, n.a, input, out)),
        .not => 1 - evalNode(nodes, n.a, input, out),
        .add => evalNode(nodes, n.a, input, out) +| evalNode(nodes, n.b, input, out),
        .sub => evalNode(nodes, n.a, input, out) -| evalNode(nodes, n.b, input, out),
        .mul => evalNode(nodes, n.a, input, out) *| evalNode(nodes, n.b, input, out),
        .div => divTotal(evalNode(nodes, n.a, input, out), evalNode(nodes, n.b, input, out)),
        .min => @min(evalNode(nodes, n.a, input, out), evalNode(nodes, n.b, input, out)),
        .max => @max(evalNode(nodes, n.a, input, out), evalNode(nodes, n.b, input, out)),
        .clamp => clampTotal(evalNode(nodes, n.a, input, out), evalNode(nodes, n.b, input, out), evalNode(nodes, n.c, input, out)),
        .eq => @intFromBool(evalNode(nodes, n.a, input, out) == evalNode(nodes, n.b, input, out)),
        .ne => @intFromBool(evalNode(nodes, n.a, input, out) != evalNode(nodes, n.b, input, out)),
        .lt => @intFromBool(evalNode(nodes, n.a, input, out) < evalNode(nodes, n.b, input, out)),
        .le => @intFromBool(evalNode(nodes, n.a, input, out) <= evalNode(nodes, n.b, input, out)),
        .gt => @intFromBool(evalNode(nodes, n.a, input, out) > evalNode(nodes, n.b, input, out)),
        .ge => @intFromBool(evalNode(nodes, n.a, input, out) >= evalNode(nodes, n.b, input, out)),
        .@"and" => if (evalNode(nodes, n.a, input, out) == 0) 0 else evalNode(nodes, n.b, input, out),
        .@"or" => if (evalNode(nodes, n.a, input, out) != 0) 1 else evalNode(nodes, n.b, input, out),
        .implies => if (evalNode(nodes, n.a, input, out) == 0) 1 else evalNode(nodes, n.b, input, out),
        .cond => if (evalNode(nodes, n.a, input, out) != 0) evalNode(nodes, n.b, input, out) else evalNode(nodes, n.c, input, out),
    };
}

// ---------------------------------------------------------------- abstract evaluation

/// An abstract value: an inclusive interval for int and bool, and a set of
/// possible values for enumerations. Every concrete evaluation over inputs
/// inside the abstract inputs produces a value inside the abstract result.
pub const Abs = struct {
    lo: Value,
    hi: Value,
    /// Possible enumeration indices; unused for int and bool.
    mask: u64 = 0,

    pub fn point(v: Value) Abs {
        return .{ .lo = v, .hi = v };
    }
    pub fn enumPoint(v: Value) Abs {
        return .{ .lo = v, .hi = v, .mask = @as(u64, 1) << @intCast(v) };
    }
    pub fn range(lo: Value, hi: Value) Abs {
        return .{ .lo = lo, .hi = hi };
    }
    pub fn enumMask(mask: u64) Abs {
        return .{ .lo = @ctz(mask), .hi = 63 - @as(Value, @clz(mask)), .mask = mask };
    }
    pub const true_: Abs = .{ .lo = 1, .hi = 1 };
    pub const false_: Abs = .{ .lo = 0, .hi = 0 };
    pub const unknown_bool: Abs = .{ .lo = 0, .hi = 1 };

    pub fn isTrue(a: Abs) bool {
        return a.lo == 1;
    }
    pub fn isFalse(a: Abs) bool {
        return a.hi == 0;
    }

    pub fn join(a: Abs, b: Abs) Abs {
        return .{ .lo = @min(a.lo, b.lo), .hi = @max(a.hi, b.hi), .mask = a.mask | b.mask };
    }

    pub fn contains(a: Abs, t: Type, v: Value) bool {
        if (t.kind == .enumeration) return v >= 0 and v < 64 and (a.mask >> @intCast(v)) & 1 == 1;
        return v >= a.lo and v <= a.hi;
    }
};

fn boolAbs(t: bool, f: bool) Abs {
    // t: can be true; f: can be false
    return .{ .lo = if (f) 0 else 1, .hi = if (t) 1 else 0 };
}

fn mulCorners(a: Abs, b: Abs) Abs {
    const c = [4]Value{ a.lo *| b.lo, a.lo *| b.hi, a.hi *| b.lo, a.hi *| b.hi };
    return .{ .lo = @min(@min(c[0], c[1]), @min(c[2], c[3])), .hi = @max(@max(c[0], c[1]), @max(c[2], c[3])) };
}

fn divAbs(a: Abs, b: Abs) Abs {
    var result: ?Abs = null;
    // Division by any zero in the divisor range yields zero.
    if (b.lo <= 0 and b.hi >= 0) result = Abs.point(0);
    // Truncating division is monotone in each argument on a sign-constant
    // divisor range, so the extremes are at the corners.
    const parts = [2]?Abs{
        if (b.lo < 0) Abs.range(b.lo, @min(b.hi, -1)) else null,
        if (b.hi > 0) Abs.range(@max(b.lo, 1), b.hi) else null,
    };
    for (parts) |maybe| if (maybe) |d| {
        const c = [4]Value{ divTotal(a.lo, d.lo), divTotal(a.lo, d.hi), divTotal(a.hi, d.lo), divTotal(a.hi, d.hi) };
        const part: Abs = .{ .lo = @min(@min(c[0], c[1]), @min(c[2], c[3])), .hi = @max(@max(c[0], c[1]), @max(c[2], c[3])) };
        // When the dividend spans zero, x/d also takes 0.
        const with_zero = if (a.lo <= 0 and a.hi >= 0) part.join(Abs.point(0)) else part;
        result = if (result) |r| r.join(with_zero) else with_zero;
    };
    return result.?;
}

fn absNode(nodes: []const Node, index: u16, input: []const Abs, out: Abs) Abs {
    const n = nodes[index];
    switch (n.op) {
        .literal => return Abs.point(n.value),
        .enum_literal => return Abs.enumPoint(n.value),
        .field => return input[@intCast(n.value)],
        .out => return out,
        .neg => {
            const a = absNode(nodes, n.a, input, out);
            return .{ .lo = negSat(a.hi), .hi = negSat(a.lo) };
        },
        .abs => {
            const a = absNode(nodes, n.a, input, out);
            if (a.lo >= 0) return a;
            if (a.hi <= 0) return .{ .lo = negSat(a.hi), .hi = negSat(a.lo) };
            return .{ .lo = 0, .hi = @max(negSat(a.lo), a.hi) };
        },
        .not => {
            const a = absNode(nodes, n.a, input, out);
            return .{ .lo = 1 - a.hi, .hi = 1 - a.lo };
        },
        .add => {
            const a = absNode(nodes, n.a, input, out);
            const b = absNode(nodes, n.b, input, out);
            return .{ .lo = a.lo +| b.lo, .hi = a.hi +| b.hi };
        },
        .sub => {
            const a = absNode(nodes, n.a, input, out);
            const b = absNode(nodes, n.b, input, out);
            return .{ .lo = a.lo -| b.hi, .hi = a.hi -| b.lo };
        },
        .mul => return mulCorners(absNode(nodes, n.a, input, out), absNode(nodes, n.b, input, out)),
        .div => return divAbs(absNode(nodes, n.a, input, out), absNode(nodes, n.b, input, out)),
        .min => {
            const a = absNode(nodes, n.a, input, out);
            const b = absNode(nodes, n.b, input, out);
            return .{ .lo = @min(a.lo, b.lo), .hi = @min(a.hi, b.hi) };
        },
        .max => {
            const a = absNode(nodes, n.a, input, out);
            const b = absNode(nodes, n.b, input, out);
            return .{ .lo = @max(a.lo, b.lo), .hi = @max(a.hi, b.hi) };
        },
        .clamp => {
            const x = absNode(nodes, n.a, input, out);
            const lo = absNode(nodes, n.b, input, out);
            const hi = absNode(nodes, n.c, input, out);
            return .{ .lo = clampTotal(x.lo, lo.lo, hi.lo), .hi = clampTotal(x.hi, lo.hi, hi.hi) };
        },
        .eq, .ne => {
            const a = absNode(nodes, n.a, input, out);
            const b = absNode(nodes, n.b, input, out);
            var can_eq: bool = undefined;
            var can_ne: bool = undefined;
            if (nodes[n.a].ty.kind == .enumeration) {
                can_eq = a.mask & b.mask != 0;
                can_ne = !(@popCount(a.mask) == 1 and a.mask == b.mask);
            } else {
                can_eq = a.lo <= b.hi and b.lo <= a.hi;
                can_ne = !(a.lo == a.hi and b.lo == b.hi and a.lo == b.lo);
            }
            return if (n.op == .eq) boolAbs(can_eq, can_ne) else boolAbs(can_ne, can_eq);
        },
        .lt, .le, .gt, .ge => {
            var a = absNode(nodes, n.a, input, out);
            var b = absNode(nodes, n.b, input, out);
            // Normalize to a < b or a <= b.
            var strict = n.op == .lt or n.op == .gt;
            if (n.op == .gt or n.op == .ge) std.mem.swap(Abs, &a, &b);
            _ = &strict;
            if (strict) return boolAbs(a.lo < b.hi, a.hi >= b.lo);
            return boolAbs(a.lo <= b.hi, a.hi > b.lo);
        },
        .@"and" => {
            const a = absNode(nodes, n.a, input, out);
            if (a.isFalse()) return Abs.false_;
            const b = absNode(nodes, n.b, input, out);
            if (a.isTrue()) return b;
            return .{ .lo = @min(a.lo, b.lo), .hi = @min(a.hi, b.hi) };
        },
        .@"or" => {
            const a = absNode(nodes, n.a, input, out);
            if (a.isTrue()) return Abs.true_;
            const b = absNode(nodes, n.b, input, out);
            if (a.isFalse()) return b;
            return .{ .lo = @max(a.lo, b.lo), .hi = @max(a.hi, b.hi) };
        },
        .implies => {
            const a = absNode(nodes, n.a, input, out);
            if (a.isFalse()) return Abs.true_;
            const b = absNode(nodes, n.b, input, out);
            if (a.isTrue()) return b;
            return .{ .lo = @max(1 - a.hi, b.lo), .hi = @max(1 - a.lo, b.hi) };
        },
        .cond => {
            const c = absNode(nodes, n.a, input, out);
            if (c.isTrue()) return absNode(nodes, n.b, input, out);
            if (c.isFalse()) return absNode(nodes, n.c, input, out);
            return absNode(nodes, n.b, input, out).join(absNode(nodes, n.c, input, out));
        },
    }
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

const test_enums = [_]EnumType{
    .{ .name = "Decision", .values = &.{ "defer", "compact" } },
    .{ .name = "Action", .values = &.{ "keep", "mask", "summarize", "drop" } },
};

const test_schema: Schema = .{
    .enums = &test_enums,
    .fields = &.{
        .{ .name = "ctx_tokens", .ty = Type.int, .min = 0, .max = 1_000_000 },
        .{ .name = "target", .ty = Type.int, .min = 1, .max = 1_000_000 },
        .{ .name = "boundary", .ty = Type.boolean },
        .{ .scope = "item", .name = "action_hint", .ty = Type.enumeration(1) },
    },
    .output = Type.enumeration(0),
};

test "policy lang compiles and evaluates a compaction policy" {
    var diag: Diagnostic = .{};
    var p = try compile(testing.allocator, &test_schema, .policy,
        \\# compact near the budget, or early at a boundary
        \\if s.ctx_tokens * 100 >= s.target * 95 then compact
        \\else if s.boundary and s.ctx_tokens * 2 >= s.target then compact
        \\else defer
    , &diag);
    defer p.deinit(testing.allocator);
    try testing.expectEqual(@as(Value, 1), p.eval(&.{ 950, 1000, 0, 0 }, 0));
    try testing.expectEqual(@as(Value, 0), p.eval(&.{ 949, 1000, 0, 0 }, 0));
    try testing.expectEqual(@as(Value, 1), p.eval(&.{ 500, 1000, 1, 0 }, 0));
    try testing.expectEqual(@as(u64, 0b0111), p.reads);
}

test "policy lang reports syntax and type errors with offsets" {
    const cases = [_]struct { []const u8, CompileError, []const u8 }{
        .{ "if s.boundary then compact", error.PolicySyntax, "'else'" },
        .{ "s.nope", error.PolicySyntax, "unknown field" },
        .{ "s.ctx_tokens", error.PolicyType, "expects Decision" },
        .{ "if s.ctx_tokens then compact else defer", error.PolicyType, "expected bool" },
        .{ "if s.item == 1 then compact else defer", error.PolicySyntax, "unknown field" },
        .{ "if item.action_hint == compact then compact else defer", error.PolicyType, "not a value of Action" },
        .{ "if 1 < 2 < 3 then compact else defer", error.PolicySyntax, "do not chain" },
        .{ "if out == compact then compact else defer", error.PolicySyntax, "only available in rules" },
        .{ "pow(1, 2)", error.PolicySyntax, "unknown function" },
        .{ "1.5", error.PolicySyntax, "only integers" },
        .{ "99999999999999999999", error.PolicySyntax, "overflows" },
    };
    for (cases) |case| {
        var diag: Diagnostic = .{};
        try testing.expectError(case[1], compile(testing.allocator, &test_schema, .policy, case[0], &diag));
        if (std.mem.indexOf(u8, diag.message(), case[2]) == null) {
            std.debug.print("source: {s}\nmessage: {s}\n", .{ case[0], diag.message() });
            return error.TestUnexpectedResult;
        }
    }
}

test "policy lang rejects oversized and deeply nested programs" {
    var diag: Diagnostic = .{};
    var deep: [400]u8 = undefined;
    @memset(deep[0..200], '(');
    @memset(deep[200..], ')');
    deep[199] = '1';
    try testing.expectError(error.PolicyTooLarge, compile(testing.allocator, &Schema{ .fields = &.{}, .output = Type.int, .output_max = 1 }, .policy, deep[0..], &diag));
}

test "policy lang rules read out and resolve enum literals" {
    var diag: Diagnostic = .{};
    var r = try compile(testing.allocator, &test_schema, .rule, "s.ctx_tokens >= s.target => out == compact", &diag);
    defer r.deinit(testing.allocator);
    try testing.expectEqual(@as(Value, 1), r.eval(&.{ 10, 5, 0, 0 }, 1));
    try testing.expectEqual(@as(Value, 0), r.eval(&.{ 10, 5, 0, 0 }, 0));
    try testing.expectEqual(@as(Value, 1), r.eval(&.{ 1, 5, 0, 0 }, 0));
}

test "policy lang arithmetic is total and saturating" {
    const schema: Schema = .{ .fields = &.{.{ .name = "x", .ty = Type.int, .min = min_value, .max = max_value }}, .output = Type.int, .output_min = min_value, .output_max = max_value };
    var diag: Diagnostic = .{};
    var p = try compile(testing.allocator, &schema, .policy, "s.x / 0 + s.x * s.x - -s.x + abs(s.x)", &diag);
    defer p.deinit(testing.allocator);
    _ = p.eval(&.{min_value}, 0);
    _ = p.eval(&.{max_value}, 0);
    try testing.expectEqual(@as(Value, 0), divTotal(5, 0));
    try testing.expectEqual(max_value, divTotal(min_value, -1));
}

test "policy lang abstract evaluation contains every concrete result" {
    const schema: Schema = .{
        .fields = &.{
            .{ .name = "a", .ty = Type.int, .min = -20, .max = 20 },
            .{ .name = "b", .ty = Type.int, .min = -7, .max = 9 },
        },
        .output = Type.int,
        .output_min = -1000,
        .output_max = 1000,
    };
    const sources = [_][]const u8{
        "s.a / s.b",
        "s.a * s.b - s.b",
        "clamp(s.a, s.b, 5)",
        "abs(s.a - s.b) + min(s.a, 3) - max(s.b, -2)",
        "if s.a < s.b then s.a else -s.b",
        "if s.a / 3 >= s.b and not (s.b == 0) then 1 else 0",
    };
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const random = prng.random();
    for (sources) |source| {
        var diag: Diagnostic = .{};
        var p = try compile(testing.allocator, &schema, .policy, source, &diag);
        defer p.deinit(testing.allocator);
        for (0..200) |_| {
            const a_lo = random.intRangeAtMost(Value, -20, 20);
            const a_hi = random.intRangeAtMost(Value, a_lo, 20);
            const b_lo = random.intRangeAtMost(Value, -7, 9);
            const b_hi = random.intRangeAtMost(Value, b_lo, 9);
            const abs_in = [_]Abs{ Abs.range(a_lo, a_hi), Abs.range(b_lo, b_hi) };
            const result = p.evalAbstract(&abs_in, Abs.point(0));
            var a = a_lo;
            while (a <= a_hi) : (a += 1) {
                var b = b_lo;
                while (b <= b_hi) : (b += 1) {
                    const v = p.eval(&.{ a, b }, 0);
                    if (v < result.lo or v > result.hi) {
                        std.debug.print("{s}: a={d} b={d} v={d} not in [{d},{d}]\n", .{ source, a, b, v, result.lo, result.hi });
                        return error.TestUnexpectedResult;
                    }
                }
            }
        }
    }
}
