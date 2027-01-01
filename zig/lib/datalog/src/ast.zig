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

//! Syntax tree for the rule language described in `zig/REASONING.md`.
//!
//! The language is Datalog with stratified negation: no function symbols, no
//! cut and no clause-order semantics. A program is a list of directives, which
//! declare predicate properties, and rules. Stored facts are never written in
//! this language, so a clause without a body is rejected by the parser.

/// Byte range in the program source. `end` is exclusive.
pub const Span = struct {
    start: u32,
    end: u32,
};

pub const Value = union(enum) {
    /// Uppercase or underscore-led name. Bound by a positive body atom.
    variable: []const u8,
    /// `_`. Matches anything and binds nothing.
    wildcard,
    /// Quoted text or a lowercase bare word such as `payments`.
    string: []const u8,
    integer: i64,
    float: f64,
    boolean: bool,
};

pub const Term = struct {
    span: Span,
    value: Value,
};

pub const Atom = struct {
    span: Span,
    predicate: []const u8,
    args: []const Term,
};

pub const CompareOp = enum {
    eq,
    ne,
    lt,
    le,
    gt,
    ge,

    pub fn symbol(self: CompareOp) []const u8 {
        return switch (self) {
            .eq => "=",
            .ne => "<>",
            .lt => "<",
            .le => "<=",
            .gt => ">",
            .ge => ">=",
        };
    }
};

pub const Comparison = struct {
    span: Span,
    op: CompareOp,
    left: Term,
    right: Term,
};

pub const Literal = union(enum) {
    positive: Atom,
    negative: Atom,
    comparison: Comparison,

    pub fn span(self: Literal) Span {
        return switch (self) {
            .positive, .negative => |atom| atom.span,
            .comparison => |comparison| comparison.span,
        };
    }
};

pub const Rule = struct {
    span: Span,
    head: Atom,
    body: []const Literal,
};

pub const Property = enum {
    /// `:- transitive(p).` p(X, Z) holds when a chain of p links X to Z.
    transitive,
    /// `:- symmetric(p).` p(X, Y) holds when p(Y, X) does.
    symmetric,
    /// `:- inverse(p, q).` q(X, Y) holds when p(Y, X) does.
    inverse,
    /// `:- sub_predicate(p, q).` q(X, Y) holds when p(X, Y) does.
    sub_predicate,

    pub fn arity(self: Property) usize {
        return switch (self) {
            .transitive, .symmetric => 1,
            .inverse, .sub_predicate => 2,
        };
    }
};

pub const PredicateRef = struct {
    span: Span,
    name: []const u8,
};

pub const Directive = struct {
    span: Span,
    property: Property,
    /// One name for `transitive` and `symmetric`, two for the others.
    predicates: []const PredicateRef,
};

pub const Program = struct {
    source: []const u8,
    directives: []const Directive,
    rules: []const Rule,
};
