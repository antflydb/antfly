//! The rule language of `zig/REASONING.md`: Datalog with stratified negation.
//!
//! `parse` reads rule text, `analyze` decides whether a program can be
//! admitted and how each predicate can be evaluated, and `lower` rewrites a
//! derived predicate into one Cypher statement when that is possible.

pub const ast = @import("ast.zig");
pub const parser = @import("parser.zig");
pub const analysis = @import("analysis.zig");
pub const lowering = @import("lower.zig");

pub const Diagnostic = parser.Diagnostic;
pub const Limits = parser.Limits;
pub const Program = ast.Program;
pub const Analysis = analysis.Analysis;
pub const BasePredicate = analysis.BasePredicate;
pub const Plan = lowering.Plan;

pub const parse = parser.parse;
pub const analyze = analysis.analyze;
pub const lower = lowering.lower;

test {
    _ = parser;
    _ = analysis;
    _ = lowering;
}
