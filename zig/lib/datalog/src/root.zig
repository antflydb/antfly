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

//! The rule language of `zig/REASONING.md`: Datalog with stratified negation.
//!
//! `parse` reads rule text, `analyze` decides whether a program can be
//! admitted and how each predicate can be evaluated, and `lower` rewrites a
//! derived predicate into one Cypher statement when that is possible.
//! `evaluate` computes every derived fact over facts held in memory.

pub const ast = @import("ast.zig");
pub const parser = @import("parser.zig");
pub const analysis = @import("analysis.zig");
pub const lowering = @import("lower.zig");
pub const eval = @import("eval.zig");

pub const Diagnostic = parser.Diagnostic;
pub const Limits = parser.Limits;
pub const Program = ast.Program;
pub const Analysis = analysis.Analysis;
pub const BasePredicate = analysis.BasePredicate;
pub const Plan = lowering.Plan;

pub const parse = parser.parse;
pub const analyze = analysis.analyze;
pub const lower = lowering.lower;
pub const lowerCondition = lowering.lowerCondition;
pub const lowerGenerator = lowering.lowerGenerator;
pub const LowerOptions = lowering.Options;
pub const evaluate = eval.evaluate;

test {
    _ = parser;
    _ = analysis;
    _ = lowering;
    _ = eval;
}
