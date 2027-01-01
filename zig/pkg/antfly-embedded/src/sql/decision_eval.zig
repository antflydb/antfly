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

//! Demand-driven batch operator. Scalar evaluation only requests missing
//! decision columns; provider I/O happens here, outside the scalar evaluator.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const scalar = @import("scalar.zig");
const decisions = @import("../functions/decisions.zig");
pub fn limitsFor(backend: @import("catalog.zig").Backend) scalar.EvalLimits {
    const checkpoint = if (backend.scalar_control) |control| control.checkpoint else null;
    const context = if (backend.scalar_control) |control| control.ptr else null;
    return .{ .sequence_provider = backend.sequence_provider, .advisory_provider = backend.advisory_provider, .execution_io = backend.execution_io, .clock_values = backend.clock_values, .regex_execution = backend.regex_execution, .regex_checkpoint = checkpoint, .regex_context = context, .checkpoint = checkpoint, .checkpoint_context = context };
}
/// Single-source reads route by their bound physical identity. Mutations route
/// by the target. Multi-source reads use the provider's general routing policy;
/// synthetic relation tables inherit the enclosing query's selected scope.
pub fn scopedBackend(backend: @import("catalog.zig").Backend, bound: @import("describe.zig").BoundStatement) @import("catalog.zig").Backend {
    var scoped = backend;
    if (backend.decision_provider) |provider| scoped.decision_provider = provider.withSourceTable(sourceTable(bound, provider.source_table));
    return scoped;
}
fn sourceTable(bound: @import("describe.zig").BoundStatement, inherited: []const u8) []const u8 {
    if (bound.action != .read) if (bound.table) |table| return table.physical_name;
    if (bound.window) |window| return sourceTable(window.input.*, inherited);
    if (bound.relation) |relation| {
        if (relation.scans.len == 0) return "";
        const table = relation.scans[0].table.physical_name;
        for (relation.scans[1..]) |scan| if (!std.mem.eql(u8, table, scan.table.physical_name)) return "";
        return table;
    }
    if (bound.table) |table| {
        if (!std.mem.eql(u8, table.physical_name, @import("relation_binding.zig").virtual_table_name)) return table.physical_name;
        return inherited;
    }
    return "";
}

pub fn validateStatement(a: std.mem.Allocator, inherited_provider: ?decisions.DecisionProvider, bound: @import("describe.zig").BoundStatement, parameters: []const std.json.Value) anyerror!void {
    // Nested statements can select a different physical table from their
    // enclosing statement. Preflight must bind the same route as execution.
    const provider = if (inherited_provider) |active| active.withSourceTable(sourceTable(bound, active.source_table)) else null;
    if (bound.effect_graph) |graph| {
        for (graph.steps, graph.scope.definitions) |step, definition| {
            if (!step.mutation and (!step.demanded or definition.inline_read)) continue;
            try validateStatement(a, provider, step.binding, parameters);
        }
        try validateStatement(a, provider, graph.root.binding, parameters);
    }
    try bound.scalars.validateDecisions(a, parameters, provider);
    if (bound.insert_source) |source| try validateStatement(a, provider, source.*, parameters);
    if (bound.returning) |returning| try validateStatement(a, provider, returning.*, parameters);
    if (bound.conflict) |conflict| {
        if (conflict.predicate) |*program| try validate(a, provider, program, parameters);
        for (conflict.assignments) |optional| if (optional) |*program| try validate(a, provider, program, parameters);
        for (conflict.deferred) |optional| if (optional) |deferred| try validateStatement(a, provider, deferred.binding.*, parameters);
    }
    if (bound.joined_mutation) |mutation| try validateStatement(a, provider, mutation.input.*, parameters);
    if (bound.merge_mutation) |mutation| {
        try validateStatement(a, provider, mutation.input.*, parameters);
        for (mutation.arms) |arm| {
            if (arm.predicate) |*program| try validate(a, provider, program, parameters);
            switch (arm.action) {
                .update, .insert => |assignments| for (assignments) |assignment| {
                    if (assignment.program) |*program| try validate(a, provider, program, parameters);
                },
                .delete, .nothing => {},
            }
        }
        if (mutation.returning_plan) |returning| for (returning.programs) |*program| try validate(a, provider, program, parameters);
    }
    if (bound.relation) |relation| try validateRelation(a, provider, relation.root, parameters);
    if (bound.window) |window| {
        try validateStatement(a, provider, window.input.*, parameters);
        for (window.outputs) |*program| try validate(a, provider, program, parameters);
        for (window.orders) |*program| try validate(a, provider, program, parameters);
    }
    if (bound.aggregate) |aggregate| {
        try aggregate.input.validateDecisions(a, parameters, provider);
        for (aggregate.ordered) |plan| if (plan.direct) |*program| try validate(a, provider, program, parameters);
        for (aggregate.outputs) |*program| try validate(a, provider, program, parameters);
        for (aggregate.orders) |*program| try validate(a, provider, program, parameters);
        if (aggregate.having) |*program| try validate(a, provider, program, parameters);
    }
}
fn validateRelation(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, node: *const @import("relation_binding.zig").Node, parameters: []const std.json.Value) anyerror!void {
    switch (node.operation) {
        .unnest => |function| {
            try validateRelation(a, provider, function.source, parameters);
            for (function.arrays) |*program| try validate(a, provider, program, parameters);
        },
        .recursive => |part| {
            try validateRelation(a, provider, part.seed, parameters);
            try validateRelation(a, provider, part.step, parameters);
        },
        .materialized_ref => |source| try validateRelation(a, provider, source, parameters),
        .query => |part| {
            try validateRelation(a, provider, part.source, parameters);
            try validateStatement(a, provider, part.binding, parameters);
        },
        .join => |part| {
            try validateRelation(a, provider, part.left, parameters);
            try validateRelation(a, provider, part.right, parameters);
            if (part.condition) |*program| try validate(a, provider, program, parameters);
            for (part.left_keys) |*program| try validate(a, provider, program, parameters);
            for (part.right_keys) |*program| try validate(a, provider, program, parameters);
        },
        .apply => |part| {
            try validateRelation(a, provider, part.left, parameters);
            try validateRelation(a, provider, part.right, parameters);
            if (part.condition) |*program| try validate(a, provider, program, parameters);
            if (part.demand) |*program| try validate(a, provider, program, parameters);
        },
        .set => |part| {
            try validateRelation(a, provider, part.left, parameters);
            try validateRelation(a, provider, part.right, parameters);
        },
        .values => |parts| for (parts) |part| try validateRelation(a, provider, part, parameters),
        else => {},
    }
}
pub fn validate(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, program: *const scalar.Program, parameters: []const std.json.Value) !void {
    return validateCore(a, provider, program, parameters, null);
}

pub fn validatePrepared(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, prepared: scalar.PreparedEvaluation) !void {
    return validateCore(a, provider, prepared.program, &.{}, prepared);
}

fn validateCore(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, program: *const scalar.Program, parameters: []const std.json.Value, prepared: ?scalar.PreparedEvaluation) !void {
    for (program.instructions) |instruction| {
        if (instruction.operation != .call) continue;
        const call = instruction.operation.call;
        const descriptor = decisions.descriptor(@tagName(call.function)) orelse continue;
        const args = try a.alloc(decisions.Json, call.args.len);
        args[0] = .null;
        var nullable = false;
        for (call.args[1..], args[1..]) |index, *arg| {
            const value = if (prepared) |bound| try bound.evaluateInstruction(a, index) else try program.evaluateInstruction(a, index, parameters);
            arg.* = value.value;
            nullable = nullable or value.sql_null;
        }
        if (nullable) continue;
        const questions = try decisions.questionsFor(a, descriptor.function, args);
        try decisions.validateQuestions(questions, decisions.capabilities(.antfly));
        const active = provider orelse return error.DecisionProviderUnavailable;
        try active.validate(try decisions.text(args[args.len - 1]), questions);
    }
}

pub fn evaluateBatch(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, program: *const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value) ![]const scalar.Datum {
    return evaluateBatchWithLimits(a, provider, program, rows, parameters, .{});
}
pub fn evaluateBatchWithLimits(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, program: *const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value, limits: scalar.EvalLimits) ![]const scalar.Datum {
    if (!hasExternal(program)) {
        if (try @import("vector_eval.zig").evaluate(a, program, rows, parameters)) |output| return output;
        const output = try a.alloc(scalar.Datum, rows.len);
        for (rows, output) |cells, *value| value.* = try program.evaluate(a, cells, parameters, limits);
        return output;
    }
    const programs = try a.alloc(*const scalar.Program, rows.len);
    @memset(programs, program);
    return evaluateInvocationsWithLimits(a, provider, programs, rows, parameters, limits);
}

/// A VALUES page can contain different programs/configurations for every cell.
/// Resolve its conditional decision demands together without retaining provider
/// payloads in the owned mutation arena.
pub fn evaluateInvocations(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, programs: []const *const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value) ![]const scalar.Datum {
    return evaluateInvocationsWithLimits(a, provider, programs, rows, parameters, .{});
}
pub fn evaluateInvocationsWithLimits(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, programs: []const *const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value, limits: scalar.EvalLimits) ![]const scalar.Datum {
    return evaluateInvocationsCore(a, provider, programs, rows, parameters, null, limits);
}

fn evaluateInvocationsCore(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, programs: []const *const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value, prepared: ?[]const scalar.PreparedEvaluation, base_limits: scalar.EvalLimits) ![]const scalar.Datum {
    if (programs.len != rows.len) return error.InvalidSqlProgram;
    // SQL sequence effects are ordered per row, not by demand wave or output
    // column. Keep AI batching for ordinary programs and use the same lazy VM
    // for the smaller effect-bearing subset.
    if (rows.len > 1) for (programs) |program| if (hasOrderedEffects(program)) {
        const result = try a.alloc(scalar.Datum, rows.len);
        for (rows, programs, result, 0..) |cells, item, *out, ordinal|
            out.* = (try evaluateInvocationsCore(a, provider, &.{item}, &.{cells}, parameters, if (prepared) |bound| bound[ordinal..][0..1] else null, base_limits))[0];
        return result;
    };
    const output = try a.alloc(scalar.Datum, rows.len);
    const ready = try a.alloc(bool, rows.len);
    @memset(ready, false);
    const values = try a.alloc([]?scalar.Datum, rows.len);
    for (values, programs) |*row, program| {
        row.* = try a.alloc(?scalar.Datum, program.instructions.len);
        @memset(row.*, null);
    }
    const nested = for (programs) |program| {
        if (program.uses_nested_effects) break true;
    } else false;
    const frames: []scalar.CallFrames = if (nested) try a.alloc(scalar.CallFrames, rows.len) else &.{};
    for (frames) |*frame| frame.* = .{};
    const work = try a.alloc(@import("numeric/value.zig").Context, rows.len);
    const bytes = try a.alloc(usize, rows.len);
    @memset(bytes, 0);
    for (work) |*owner| owner.* = .{ .alloc = a, .remaining = base_limits.steps, .checkpoint = base_limits.checkpoint, .ptr = base_limits.checkpoint_context, .parent = base_limits.effect_work };
    var remaining = rows.len;
    while (remaining > 0) {
        var requests: std.ArrayList(decisions.Request) = .empty;
        var demands: std.ArrayList(struct { row: usize, demand: scalar.DecisionDemand }) = .empty;
        var effect_progress = false;
        for (rows, programs, 0..) |cells, program, i| {
            if (ready[i]) continue;
            var sequence_demand: ?@import("sequence_effects.zig").Demand = null;
            var advisory_demand: ?@import("advisory_effects.zig").Demand = null;
            var demand: ?scalar.DecisionDemand = null;
            var limits = base_limits;
            limits.effect_work = &work[i];
            if (nested) limits.call_frames = &frames[i];
            limits.effect_bytes = &bytes[i];
            limits.sequence_demand = &sequence_demand;
            limits.sequence_values = values[i];
            limits.advisory_demand = &advisory_demand;
            limits.advisory_values = values[i];
            limits.volatile_values = values[i];
            limits.decision_values = values[i];
            limits.decision_demand = &demand;
            const evaluated = if (prepared) |bound| bound[i].evaluate(a, cells, limits) else program.evaluate(a, cells, parameters, limits);
            const value = evaluated catch |err| {
                if (err == error.AdvisoryNotEvaluated) {
                    const pending = advisory_demand orelse return error.InvalidSqlProgram;
                    const active = limits.advisory_provider orelse return error.AdvisoryProviderUnavailable;
                    try work[i].poll();
                    const issued = try active.invoke(active.ptr, a, pending.function, pending.args);
                    issued.validateTemporal() catch return error.InvalidSqlBackendResponse;
                    if (issued.sql_null or issued.missing or (if (pending.function.booleanResult()) issued.extension_kind != .none or issued.numeric != null or issued.array != null or issued.value != .bool else !issued.isVoid())) return error.InvalidSqlBackendResponse;
                    (pending.destination orelse &values[i][pending.instruction]).* = issued;
                    effect_progress = true;
                    continue;
                }
                if (err == error.SequenceNotEvaluated) {
                    const pending = sequence_demand orelse return error.InvalidSqlProgram;
                    const active = limits.sequence_provider orelse return error.SequenceProviderUnavailable;
                    try work[i].poll();
                    const issued = try active.invoke(active.ptr, a, pending.function, pending.reference, pending.args);
                    (pending.destination orelse &values[i][pending.instruction]).* = scalar.Datum.json(.{ .integer = issued });
                    effect_progress = true;
                    continue;
                }
                if (err != error.DecisionNotEvaluated) return err;
                const pending = demand orelse return error.InvalidSqlProgram;
                const questions = try decisions.questionsFor(a, pending.function, pending.args);
                const name = try decisions.text(pending.args[pending.args.len - 1]);
                const active = provider orelse return error.DecisionProviderUnavailable;
                try active.validate(name, questions);
                try requests.append(a, .{ .decider = name, .questions = questions, .input = try decisions.Input.fromJson(pending.args[0]) });
                try demands.append(a, .{ .row = i, .demand = pending });
                continue;
            };
            output[i] = value;
            ready[i] = true;
            remaining -= 1;
        }
        if (requests.items.len == 0) {
            if (remaining != 0 and effect_progress) continue;
            if (remaining != 0) return error.InvalidSqlProgram;
            break;
        }
        for (demands.items) |pending| try work[pending.row].poll();
        const results = try evaluateGrouped(a, provider.?, requests.items);
        for (demands.items, results) |pending, result| (pending.demand.destination orelse &values[pending.row][pending.demand.instruction]).* = scalar.Datum.json(try decisions.selectResult(pending.demand.function, result));
    }
    return output;
}
/// One wave can mix calls with different deciders and questions (two `ai_*`
/// calls in one expression). Providers batch a homogeneous run in one model
/// call, so send each (decider, questions) group as its own batch and return
/// results in request order.
fn evaluateGrouped(a: std.mem.Allocator, provider: decisions.DecisionProvider, requests: []const decisions.Request) ![]const std.json.Value {
    if (requests.len <= 1) return provider.evaluateBatch(a, requests);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const s = scratch.allocator();
    var groups: std.StringArrayHashMapUnmanaged(std.ArrayList(usize)) = .empty;
    for (requests, 0..) |request, index| {
        const key = try std.fmt.allocPrint(s, "{s}\x00{f}", .{ request.decider, std.json.fmt(request.questions, .{}) });
        const entry = try groups.getOrPut(s, key);
        if (!entry.found_existing) entry.value_ptr.* = .empty;
        try entry.value_ptr.append(s, index);
    }
    if (groups.count() == 1) return provider.evaluateBatch(a, requests);
    // Repeated question sets go as homogeneous batches; one-off requests
    // stay together, since splitting them would only add provider calls.
    var batches: std.ArrayList(std.ArrayList(usize)) = .empty;
    var singles: std.ArrayList(usize) = .empty;
    for (groups.values()) |members| {
        if (members.items.len > 1) try batches.append(s, members) else try singles.append(s, members.items[0]);
    }
    if (singles.items.len > 0) try batches.append(s, singles);
    if (batches.items.len == 1) return provider.evaluateBatch(a, requests);
    const results = try a.alloc(std.json.Value, requests.len);
    for (batches.items) |members| {
        const batch = try s.alloc(decisions.Request, members.items.len);
        for (members.items, batch) |index, *request| request.* = requests[index];
        const answered = try provider.evaluateBatch(a, batch);
        if (answered.len != batch.len) return error.InvalidSqlBackendResponse;
        for (members.items, answered) |index, value| results[index] = value;
    }
    return results;
}

/// Evaluate a bounded relation page against several independent scalar programs.
/// Each program retains its own conditional demand and per-occurrence results.
pub fn evaluateProgramsBatch(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, programs: []const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value) ![]const []const scalar.Datum {
    return evaluateProgramsBatchWithLimits(a, provider, programs, rows, parameters, .{});
}
pub fn evaluateProgramsBatchWithLimits(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, programs: []const scalar.Program, rows: []const []const scalar.Datum, parameters: []const std.json.Value, limits: scalar.EvalLimits) ![]const []const scalar.Datum {
    const output = try a.alloc([]scalar.Datum, rows.len);
    for (output) |*row| row.* = try a.alloc(scalar.Datum, programs.len);
    if (hasOrderedEffectPrograms(programs)) {
        for (rows, output) |cells, result| for (programs, result) |*program, *value| {
            value.* = try evaluateWithLimits(a, provider, program, cells, parameters, limits);
        };
    } else for (programs, 0..) |*program, column| {
        const values = try evaluateBatchWithLimits(a, provider, program, rows, parameters, limits);
        for (output, values) |row, value| row[column] = value;
    }
    return output;
}
pub fn hasOrderedEffectPrograms(programs: []const scalar.Program) bool {
    for (programs) |*program| if (hasOrderedEffects(program)) return true;
    return false;
}
pub fn hasExternalPrograms(programs: []const scalar.Program) bool {
    for (programs) |*program| if (hasExternal(program)) return true;
    return false;
}

pub fn evaluate(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, program: *const scalar.Program, cells: []const scalar.Datum, parameters: []const std.json.Value) !scalar.Datum {
    return evaluateWithLimits(a, provider, program, cells, parameters, .{});
}
pub fn evaluateWithLimits(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, program: *const scalar.Program, cells: []const scalar.Datum, parameters: []const std.json.Value, limits: scalar.EvalLimits) !scalar.Datum {
    if (!hasExternal(program)) return program.evaluate(a, cells, parameters, limits);
    return (try evaluateBatchWithLimits(a, provider, program, &.{cells}, parameters, limits))[0];
}

/// Prepared invocations use the same lazy demand/provider machinery as legacy
/// execution. Pure scalar calls neither allocate provider state nor rebind.
pub fn evaluatePrepared(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, prepared: scalar.PreparedEvaluation, cells: []const scalar.Datum) !scalar.Datum {
    return evaluatePreparedWithLimits(a, provider, prepared, cells, .{});
}
pub fn evaluatePreparedWithLimits(a: std.mem.Allocator, provider: ?decisions.DecisionProvider, prepared: scalar.PreparedEvaluation, cells: []const scalar.Datum, limits: scalar.EvalLimits) !scalar.Datum {
    if (!hasExternal(prepared.program)) return prepared.evaluate(a, cells, limits);
    return (try evaluateInvocationsCore(a, provider, &.{prepared.program}, &.{cells}, &.{}, &.{prepared}, limits))[0];
}

pub fn hasOrderedEffects(program: *const scalar.Program) bool {
    return program.orderedEffects();
}

pub fn hasExternal(program: *const scalar.Program) bool {
    return program.externalEffects();
}

const Mock = struct {
    expected_source: ?[]const u8 = null,
    calls: usize = 0,
    batches: usize = 0,
    max_batch: usize = 0,
    fail: bool = false,
    fail_after: ?usize = null,
    expect_messages: bool = false,
    fn capabilities(ptr: *anyopaque, _: []const u8, source_table: []const u8) !decisions.Capabilities {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.expected_source) |table| try std.testing.expectEqualStrings(table, source_table);
        return decisions.capabilities(if (self.expect_messages) .openai else .antfly);
    }
    fn validate(ptr: *anyopaque, _: []const u8, questions: decisions.Json, source_table: []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.expected_source) |table| try std.testing.expectEqualStrings(table, source_table);
        try decisions.validateQuestions(questions, decisions.capabilities(.antfly));
    }
    fn batch(ptr: *anyopaque, a: std.mem.Allocator, requests: []const decisions.Request) ![]const decisions.Json {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.fail or (self.fail_after != null and self.calls >= self.fail_after.?)) return error.DecisionProviderUnavailable;
        self.calls += requests.len;
        self.batches += 1;
        self.max_batch = @max(self.max_batch, requests.len);
        const results = try a.alloc(decisions.Json, requests.len);
        for (requests, results) |request, *result| {
            if (self.expect_messages) {
                try std.testing.expect(request.input == .messages);
                const parts = request.input.messages[0].object.get("content").?.array.items;
                try std.testing.expectEqualStrings("input_image", parts[0].object.get("type").?.string);
                try std.testing.expectEqualStrings("data:image/png;base64,iVBORw0KGgo=", parts[0].object.get("image_url").?.string);
            }
            if (self.expected_source) |table| try std.testing.expectEqualStrings(table, request.source_table);
            const kind = request.questions.object.get("answer").?.object.get("type").?.string;
            const bytes = if (std.mem.eql(u8, kind, "choice"))
                "{\"model\":\"mock\",\"answers\":[{\"name\":\"answer\",\"type\":\"choice\",\"decision_method\":\"typed\",\"choice\":\"yes\",\"probabilities\":[{\"value\":\"yes\",\"probability\":0.8},{\"value\":\"no\",\"probability\":0.2}]}],\"usage\":{\"input_tokens\":2,\"output_tokens\":0}}"
            else if (std.mem.eql(u8, kind, "score"))
                "{\"model\":\"mock\",\"answers\":[{\"name\":\"answer\",\"type\":\"score\",\"decision_method\":\"typed\",\"score\":99,\"probabilities\":[{\"value\":0,\"label\":\"low\",\"probability\":0.2},{\"value\":1,\"label\":\"high\",\"probability\":0.8}]}],\"usage\":{\"input_tokens\":2,\"output_tokens\":0}}"
            else
                "{\"model\":\"mock\",\"answers\":[{\"name\":\"answer\",\"type\":\"predicate\",\"decision_method\":\"typed\",\"probability\":0.9}],\"usage\":{\"input_tokens\":2,\"output_tokens\":0}}";
            result.* = try record_reader.parseFromSliceLeaky(decisions.Json, a, bytes, .{});
        }
        return results;
    }
    pub fn provider(self: *@This()) decisions.DecisionProvider {
        return .{ .ptr = self, .validate_fn = Mock.validate, .evaluate_batch_fn = batch, .capabilities_fn = Mock.capabilities };
    }
};

pub const testing = if (@import("builtin").is_test) struct {
    pub const Provider = Mock;
} else struct {};

test "SQL ordered-set direct arguments validate providers before input execution" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "SELECT percentile_cont(ai_probability('refund','Refund?','local')) WITHIN GROUP(ORDER BY 1)", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aggregate = try @import("aggregate_binding.zig").bind(arena.allocator(), null, compiled.statement.select, &.{});
    const bound: @import("describe.zig").BoundStatement = .{ .table = null, .action = .read, .columns = &.{}, .parameter_types = &.{}, .json_literals = .empty, .aggregate = &aggregate, .scalars = aggregate.input };
    try std.testing.expectError(error.DecisionProviderUnavailable, validateStatement(arena.allocator(), null, bound, &.{}));
    var mock: Mock = .{};
    try validateStatement(arena.allocator(), mock.provider(), bound, &.{});
    try std.testing.expectEqual(@as(usize, 0), mock.calls);
}

test "SQL prepared statement frames preserve provider validation and lazy decisions" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compile(a, "SELECT CASE WHEN $1 THEN ai_probability('refund', $2, $3) ELSE 0 END", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var types: [3]scalar.Type = .{ .{}, .{}, .{} };
    const bound = try @import("bound_scalars.zig").bindTyped(arena.allocator(), null, compiled.statement, &types, null, &.{});
    var prepared = try bound.prepareParameters(a, &.{ .{ .text = "true" }, .{ .text = "Refund?" }, .{ .text = "local" } }, .{});
    defer prepared.deinit();
    var mock: Mock = .{};
    try std.testing.expectError(error.DecisionProviderUnavailable, prepared.validateDecisions(arena.allocator(), null));
    try prepared.validateDecisions(arena.allocator(), mock.provider());
    try std.testing.expectEqual(@as(usize, 0), mock.calls);
    try std.testing.expectApproxEqAbs(@as(f64, 0.9), (try evaluatePrepared(arena.allocator(), mock.provider(), prepared.projections[0].?, &.{})).value.float, 0.001);
    try std.testing.expectEqual(@as(usize, 1), mock.calls);
    var inactive = try bound.prepareParameters(a, &.{ .{ .text = "false" }, .{ .text = "Refund?" }, .{ .text = "local" } }, .{});
    defer inactive.deinit();
    try std.testing.expectEqual(@as(f64, 0), (try evaluatePrepared(arena.allocator(), null, inactive.projections[0].?, &.{})).value.float);
    try std.testing.expectEqual(@as(usize, 1), mock.calls);
}

test "SQL decisions batch requested rows and preserve NULL and conditional evaluation" {
    const compiler = @import("compiler.zig");
    const a = std.testing.allocator;
    var compiled = try compiler.compile(a, "SELECT CASE WHEN enabled THEN ai_probability(body, 'Refund?', 'local') ELSE 0 END", .{});
    defer compiled.deinit();
    var program = try scalar.bind(a, compiled.statement.select.columns[0].expression.?, &.{ .{ .name = "enabled", .type = .boolean }, .{ .name = "body", .type = .string } }, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var mock: Mock = .{};
    const rows = [_][]const scalar.Datum{
        &.{ scalar.Datum.json(.{ .bool = true }), scalar.Datum.json(.{ .string = "charged twice" }) },
        &.{ scalar.Datum.json(.{ .bool = false }), scalar.Datum.json(.{ .string = "unused" }) },
        &.{ scalar.Datum.json(.{ .bool = true }), .{} },
        &.{ scalar.Datum.json(.{ .bool = true }), scalar.Datum.json(.{ .string = "refund" }) },
    };
    const results = try evaluateBatch(arena.allocator(), mock.provider(), &program, &rows, &.{});
    try std.testing.expectEqual(@as(usize, 2), mock.calls);
    try std.testing.expectEqual(@as(usize, 2), mock.max_batch);
    try std.testing.expectApproxEqAbs(@as(f64, 0.9), results[0].value.float, 0.001);
    try std.testing.expectEqual(@as(f64, 0), results[1].value.float);
    try std.testing.expect(results[2].sql_null);
}

test "SQL decision waves batch each decider and question set separately" {
    const compiler = @import("compiler.zig");
    const a = std.testing.allocator;
    var compiled = try compiler.compile(a, "SELECT CASE WHEN enabled THEN ai_probability(body, 'Refund?', 'local') ELSE ai_probability(body, 'Angry?', 'local') END", .{});
    defer compiled.deinit();
    var program = try scalar.bind(a, compiled.statement.select.columns[0].expression.?, &.{ .{ .name = "enabled", .type = .boolean }, .{ .name = "body", .type = .string } }, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var mock: Mock = .{};
    const rows = [_][]const scalar.Datum{
        &.{ scalar.Datum.json(.{ .bool = true }), scalar.Datum.json(.{ .string = "a" }) },
        &.{ scalar.Datum.json(.{ .bool = false }), scalar.Datum.json(.{ .string = "b" }) },
        &.{ scalar.Datum.json(.{ .bool = true }), scalar.Datum.json(.{ .string = "c" }) },
        &.{ scalar.Datum.json(.{ .bool = false }), scalar.Datum.json(.{ .string = "d" }) },
    };
    const results = try evaluateBatch(arena.allocator(), mock.provider(), &program, &rows, &.{});
    // One wave, two homogeneous batches of two.
    try std.testing.expectEqual(@as(usize, 4), mock.calls);
    try std.testing.expectEqual(@as(usize, 2), mock.batches);
    try std.testing.expectEqual(@as(usize, 2), mock.max_batch);
    for (results) |result| try std.testing.expectApproxEqAbs(@as(f64, 0.9), result.value.float, 0.001);
}

test "SQL decisions bind all builtins and validate prepared question parameters without inference" {
    const compiler = @import("compiler.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var mock: Mock = .{};
    const cases = [_][]const u8{
        "SELECT ai_choice('refund', 'Classify', '{\"yes\":\"Refund\",\"no\":\"Other\"}', 'local')",
        "SELECT ai_score('refund', 'Severity', '[\"low\",\"high\"]', 'local')",
        "SELECT ai_decide('refund', $1::jsonb, 'local')",
    };
    const questions = try std.json.parseFromSliceLeaky(decisions.Json, arena.allocator(), "[{\"name\":\"answer\",\"type\":\"predicate\",\"instructions\":\"Refund?\"}]", .{});
    for (cases, 0..) |query, i| {
        var compiled = try compiler.compile(a, query, .{});
        defer compiled.deinit();
        var program = try scalar.bind(a, compiled.statement.select.columns[0].expression.?, &.{}, &.{}, .{});
        defer program.deinit();
        const parameters: []const decisions.Json = if (i == 2) &.{questions} else &.{};
        const calls = mock.calls;
        try validate(arena.allocator(), mock.provider(), &program, parameters);
        try std.testing.expectEqual(calls, mock.calls);
        const value = try evaluate(arena.allocator(), mock.provider(), &program, &.{}, parameters);
        switch (i) {
            0 => try std.testing.expectEqualStrings("yes", value.value.string),
            1 => try std.testing.expectApproxEqAbs(@as(f64, 0.8), value.value.float, 0.001),
            else => {
                try std.testing.expectEqualStrings("mock", value.value.object.get("model").?.string);
                try std.testing.expectError(error.InvalidDecisionSpecification, validate(arena.allocator(), mock.provider(), &program, &.{decisions.jsonObject()}));
            },
        }
    }
}

/// Native cursor pages and inference pages have independent lifetimes.
pub fn rowPage(a: std.mem.Allocator, bound: @import("bound_scalars.zig").Bound, rows: []const @import("catalog.zig").Row, row_limit: usize, byte_limit: usize) ![]const []const scalar.Datum {
    var cells: std.ArrayList([]const scalar.Datum) = .empty;
    var ordered = if (bound.predicate) |*program| hasOrderedEffects(program) else false;
    inline for (.{ bound.projections, bound.orders, bound.assignments }) |programs| {
        for (programs) |optional| if (optional) |*program| {
            ordered = ordered or hasOrderedEffects(program);
        };
    }
    // Stateful effects cannot be evaluated column-major across relation rows.
    // Native scans stay paged; only the expression page becomes one row.
    var budget: PageBudget = .{ .row_limit = if (ordered) 1 else row_limit, .byte_limit = byte_limit };
    for (rows) |row| {
        const values = try bound.cells(a, row);
        try cells.append(a, values);
        if (try budget.add(values)) break;
    }
    return cells.items;
}

/// Shared row/byte accounting for inference pages. One oversized row makes
/// progress, but no subsequent row shares that page.
pub const PageBudget = struct {
    row_limit: usize,
    byte_limit: usize,
    rows: usize = 0,
    bytes: usize = 0,
    pub fn add(self: *@This(), cells: []const scalar.Datum) !bool {
        var bytes: usize = 0;
        for (cells) |cell| bytes +|= try @import("operators.zig").datumBytes(cell);
        return self.addBytes(bytes);
    }
    pub fn addBytes(self: *@This(), bytes: usize) bool {
        self.rows += 1;
        self.bytes +|= bytes;
        return self.rows >= self.row_limit or self.bytes >= self.byte_limit;
    }
};

/// Preserve sort-dependent outputs once, and retain deferred input cells in
/// Top-K's owned, budgeted rows until final pagination selects their consumers.
pub const SortedProjection = struct {
    outputs: []const scalar.Program,
    orders: []const scalar.Program,
    order_outputs: []const ?usize,
    deferred: []bool,
    has_deferred: bool,
    pub fn init(a: std.mem.Allocator, outputs: []const scalar.Program, orders: []const scalar.Program, order_outputs: []const ?usize) !@This() {
        const deferred = try a.alloc(bool, outputs.len);
        for (outputs, deferred) |*program, *flag| flag.* = hasExternal(program);
        for (order_outputs) |optional| if (optional) |index| {
            deferred[index] = false;
        };
        return .{ .outputs = outputs, .orders = orders, .order_outputs = order_outputs, .deferred = deferred, .has_deferred = std.mem.indexOfScalar(bool, deferred, true) != null };
    }
    pub fn add(self: @This(), context: anytype, a: std.mem.Allocator, top: *@import("operators.zig").TopK, inputs: []const []const scalar.Datum, ordinals: []const u64) !void {
        const values = try a.alloc([]scalar.Datum, inputs.len);
        for (inputs, values) |input, *row| {
            row.* = try a.alloc(scalar.Datum, self.outputs.len + if (self.has_deferred) input.len else @as(usize, 0));
            @memset(row.*, .{});
            if (self.has_deferred) @memcpy(row.*[self.outputs.len..], input);
        }
        for (self.outputs, self.deferred, 0..) |*program, deferred, column| if (!deferred) {
            const output = try evaluateBatchWithLimits(a, context.backend.decision_provider, program, inputs, context.parameters, limitsFor(context.backend));
            for (values, output) |row, value| row[column] = value;
        };
        const keys = try a.alloc([]scalar.Datum, inputs.len);
        for (keys) |*row| row.* = try a.alloc(scalar.Datum, self.orders.len);
        for (self.orders, 0..) |*program, column| {
            if (column < self.order_outputs.len and self.order_outputs[column] != null) {
                for (keys, values) |row, value| row[column] = value[self.order_outputs[column].?];
            } else {
                const output = try evaluateBatchWithLimits(a, context.backend.decision_provider, program, inputs, context.parameters, limitsFor(context.backend));
                for (keys, output) |row, value| row[column] = value;
            }
        }
        for (values, keys, ordinals) |row, key, ordinal| try top.add(.{ .values = row, .keys = key, .ordinal = ordinal });
    }
    pub fn finish(self: @This(), context: anytype, top: *@import("operators.zig").TopK, offset: usize, limit: usize, implicit_limit: bool) !@import("runtime.zig").Output {
        const ordered = try top.finishPage(context.arena, offset, limit + @intFromBool(implicit_limit));
        const remaining = ordered.len;
        if (implicit_limit and remaining > limit) return error.SqlResultTooLarge;
        const start = top.released;
        const selected = ordered[0..@min(remaining, limit)];
        const rows = try context.arena.alloc([]const std.json.Value, if (context.sink == null) selected.len else 0);
        const flags = try context.arena.alloc([]const bool, if (context.sink == null) selected.len else 0);
        var first: usize = 0;
        while (first < selected.len) {
            try context.checkpoint();
            var arena = std.heap.ArenaAllocator.init(context.alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var inputs: std.ArrayList([]const scalar.Datum) = .empty;
            var budget: PageBudget = .{ .row_limit = context.limits.page_rows, .byte_limit = context.limits.page_bytes };
            for (selected[first..]) |row| {
                const input = row.values[self.outputs.len..];
                try inputs.append(a, input);
                if (try budget.add(input)) break;
            }
            const values = try a.alloc([]scalar.Datum, inputs.items.len);
            for (selected[first..][0..inputs.items.len], values) |row, *out| out.* = try a.dupe(scalar.Datum, row.values[0..self.outputs.len]);
            if (hasOrderedEffectPrograms(self.outputs)) {
                for (inputs.items, values) |input, row| for (self.outputs, self.deferred, 0..) |*program, deferred, column| {
                    if (deferred) row[column] = try evaluateWithLimits(a, context.backend.decision_provider, program, input, context.parameters, limitsFor(context.backend));
                };
            } else for (self.outputs, self.deferred, 0..) |*program, deferred, column| if (deferred) {
                const output = try evaluateBatchWithLimits(a, context.backend.decision_provider, program, inputs.items, context.parameters, limitsFor(context.backend));
                for (values, output) |row, value| row[column] = value;
            };
            for (values, first..) |row, index| {
                if (context.sink) |sink| {
                    try sink.append(sink.ptr, row);
                    top.releaseFinishedRow(start + index);
                    continue;
                }
                const output = try context.arena.alloc(std.json.Value, self.outputs.len);
                const nulls = try context.arena.alloc(bool, self.outputs.len);
                for (row, output, nulls, self.outputs) |value, *out, *flag, program| {
                    out.* = try context.outputDatum(value, program.output_type.kind, program.output_type.element_type);
                    flag.* = value.sql_null;
                }
                rows[index] = output;
                flags[index] = nulls;
                top.releaseFinishedRow(start + index);
            }
            first += inputs.items.len;
        }
        return .{ .columns = context.binding.columns, .rows = rows, .sql_nulls = flags, .command_tag = "SELECT" };
    }
};

test "SQL decision routing selects catalog identity and clears ambiguous relation scopes" {
    const catalog = @import("catalog.zig");
    const bound_type = @import("describe.zig").BoundStatement;
    const table: catalog.Table = .{ .id = 7, .physical_name = "private-physical", .schema_version = 1, .columns = &.{} };
    var provider: Mock = .{};
    const backend: catalog.Backend = .{ .ptr = &provider, .decision_provider = provider.provider().withSourceTable("enclosing"), .vtable = undefined };
    var bound: bound_type = .{ .table = table, .action = .read, .columns = &.{}, .parameter_types = &.{}, .json_literals = .empty };
    try std.testing.expectEqualStrings("private-physical", scopedBackend(backend, bound).decision_provider.?.source_table);
    bound.table = .{ .id = 0, .schema_version = 0, .physical_name = @import("relation_binding.zig").virtual_table_name, .columns = &.{} };
    try std.testing.expectEqualStrings("enclosing", scopedBackend(backend, bound).decision_provider.?.source_table);
    bound.table = null;
    try std.testing.expectEqualStrings("", scopedBackend(backend, bound).decision_provider.?.source_table);
    const scans = [_]catalog.StatementScan{
        .{ .table = table, .request = .{ .fields = &.{}, .limit = 1 } },
        .{ .table = .{ .id = 8, .physical_name = "other-physical", .schema_version = 1, .columns = &.{} }, .request = .{ .fields = &.{}, .limit = 1 } },
    };
    const node: @import("relation_binding.zig").Node = .{ .columns = &.{}, .operation = .singleton };
    var relation: @import("relation_binding.zig").Bound = .{ .root = &node, .scans = scans[0..1], .table = table, .statement = .{ .columns = &.{}, .table = null } };
    bound.relation = &relation;
    try std.testing.expectEqualStrings("private-physical", scopedBackend(backend, bound).decision_provider.?.source_table);
    relation.scans = &scans;
    try std.testing.expectEqualStrings("", scopedBackend(backend, bound).decision_provider.?.source_table);
    bound.table = table;
    bound.action = .write;
    try std.testing.expectEqualStrings("private-physical", scopedBackend(backend, bound).decision_provider.?.source_table);
}

test "decision functions SQL JSONB input preserves multimodal evidence" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compile(a, "SELECT ai_probability($1::jsonb, 'Damaged?', 'vision')", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    var types: [1]scalar.Type = .{.{}};
    const bound = try @import("bound_scalars.zig").bindTyped(alloc, null, compiled.statement, &types, null, &.{});
    var prepared = try bound.prepareParameters(a, &.{.{ .text = "[{\"role\":\"user\",\"content\":[{\"type\":\"input_image\",\"image_url\":\"data:image/png;base64,iVBORw0KGgo=\"}]}]" }}, .{});
    defer prepared.deinit();
    var mock: Mock = .{ .expect_messages = true, .expected_source = "photos" };
    const provider = mock.provider().withSourceTable("photos");
    try prepared.validateDecisions(alloc, provider);
    try std.testing.expectApproxEqAbs(@as(f64, 0.9), (try evaluatePrepared(alloc, provider, prepared.projections[0].?, &.{})).value.float, 0.001);
    try std.testing.expectEqual(@as(usize, 1), mock.calls);
}

test "SQL decision preflight binds each nested statement to its physical table" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compile(a, "SELECT ai_probability('input', 'Damaged?', 'vision')", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const scalars = try @import("bound_scalars.zig").bind(alloc, null, compiled.statement, &.{});
    const Bound = @import("describe.zig").BoundStatement;
    const inner: Bound = .{
        .table = .{ .id = 2, .physical_name = "photos", .schema_version = 1, .columns = &.{} },
        .action = .read,
        .columns = &.{},
        .parameter_types = &.{},
        .json_literals = .empty,
        .scalars = scalars,
    };
    const outer: Bound = .{
        .table = .{ .id = 1, .physical_name = "destination", .schema_version = 1, .columns = &.{} },
        .action = .write,
        .columns = &.{},
        .parameter_types = &.{},
        .json_literals = .empty,
        .insert_source = &inner,
    };
    var mock: Mock = .{ .expected_source = "photos" };
    try validateStatement(alloc, mock.provider().withSourceTable("destination"), outer, &.{});
    try std.testing.expectEqual(@as(usize, 0), mock.calls);
}

const SequenceTestOwner = struct {
    calls: usize = 0,
    binds: usize = 0,
    value: i64 = 0,
    entropy_calls: usize = 0,
    fn resolve(raw: *anyopaque, _: std.mem.Allocator, name: []const u8) !@import("sequence_effects.zig").Reference {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try std.testing.expectEqualStrings("numbers", name);
        self.binds += 1;
        return .{ .identity = .{ .incarnation = @splat(1), .id = 7 }, .namespace_id = 2, .target = .{ .table = "numbers" } };
    }
    fn invoke(raw: *anyopaque, _: std.mem.Allocator, function: @import("sequence_effects.zig").Function, reference: ?@import("sequence_effects.zig").Reference, args: []const scalar.Datum) !i64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.calls += 1;
        if (reference) |bound| try std.testing.expectEqual(@as(u64, 7), bound.identity.id);
        switch (function) {
            .nextval => {
                self.value += 1;
                return self.value;
            },
            .setval => {
                self.value = args[1].value.integer;
                return self.value;
            },
            .currval, .lastval => return if (self.value == 0) error.SqlSequenceValueNotDefined else self.value,
        }
    }
    fn flush(_: *anyopaque) !void {}
    fn entropy(raw: ?*anyopaque, bytes: []u8) std.Io.RandomSecureError!void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        self.entropy_calls += 1;
        @memset(bytes, 0);
        bytes[15] = @intCast(self.entropy_calls);
    }
    fn provider(self: *@This()) @import("sequence_effects.zig").Provider {
        return .{ .ptr = self, .invoke = invoke, .flush = flush };
    }
};

test "SQL sequence demands run outside scalar callbacks and preserve volatile siblings on resume" {
    const a = std.testing.allocator;
    var owner: SequenceTestOwner = .{};
    var binding = try @import("parameter_binding.zig").Invocation.initLeaky(a, 0);
    defer {
        a.free(binding.descriptors);
        a.destroy(binding);
    }
    defer binding.contracts.deinit(a);
    binding.sequence_resolver = .{ .ptr = &owner, .resolve = SequenceTestOwner.resolve };
    var compiled = try @import("compiler.zig").compileScalar(a, "concat(gen_random_uuid()::text,':',nextval('numbers')::text,':',nextval('numbers')::text)", .{});
    defer compiled.deinit();
    var program = try scalar.bind(a, compiled.expression, &.{}, &.{}, .{ .invocation = binding });
    defer program.deinit();
    try std.testing.expectEqual(@as(usize, 2), owner.binds);
    var vtable = std.testing.io.vtable.*;
    vtable.randomSecure = SequenceTestOwner.entropy;
    const io: std.Io = .{ .userdata = &owner, .vtable = &vtable };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.testing.expectError(error.SequenceNotEvaluated, program.evaluate(scratch, &.{}, &.{}, .{ .execution_io = io, .sequence_provider = owner.provider() }));
    try std.testing.expectEqual(@as(usize, 0), owner.calls);
    owner.entropy_calls = 0;
    const result = try evaluateWithLimits(scratch, null, &program, &.{}, &.{}, .{ .execution_io = io, .sequence_provider = owner.provider() });
    try std.testing.expectEqualStrings("00000000-0000-4000-8000-000000000001:1:2", result.value.string);
    try std.testing.expectEqual(@as(usize, 2), owner.calls);
    try std.testing.expectEqual(@as(usize, 1), owner.entropy_calls);
}

test "SQL sequence demand waves preserve row order strict arguments laziness and one resource budget" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var owner: SequenceTestOwner = .{};
    const binding = try @import("parameter_binding.zig").Invocation.initLeaky(scratch, 0);
    binding.sequence_resolver = .{ .ptr = &owner, .resolve = SequenceTestOwner.resolve };
    var compiled = try @import("compiler.zig").compileScalar(a, "nextval('numbers')*10+nextval('numbers')", .{});
    defer compiled.deinit();
    var program = try scalar.bind(a, compiled.expression, &.{}, &.{}, .{ .invocation = binding });
    defer program.deinit();
    const rows = try evaluateBatchWithLimits(scratch, null, &program, &.{ &.{}, &.{} }, &.{}, .{ .sequence_provider = owner.provider() });
    try std.testing.expectEqual(@as(i64, 12), rows[0].value.integer);
    try std.testing.expectEqual(@as(i64, 34), rows[1].value.integer);
    for ([_][]const u8{ "CASE WHEN false THEN nextval('numbers') ELSE 9 END", "coalesce(9,nextval('numbers'))", "CASE WHEN false THEN lastval() ELSE 9 END" }) |sql| {
        var lazy = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer lazy.deinit();
        var bound = try scalar.bind(a, lazy.expression, &.{}, &.{}, .{ .invocation = binding });
        defer bound.deinit();
        const before = owner.calls;
        try std.testing.expectEqual(@as(i64, 9), (try evaluateWithLimits(scratch, null, &bound, &.{}, &.{}, .{ .sequence_provider = owner.provider() })).value.integer);
        try std.testing.expectEqual(before, owner.calls);
    }
    var strict = try @import("compiler.zig").compileScalar(a, "setval(NULL,nextval('numbers'),true)", .{});
    defer strict.deinit();
    var strict_program = try scalar.bind(a, strict.expression, &.{}, &.{}, .{ .invocation = binding });
    defer strict_program.deinit();
    const before = owner.calls;
    try std.testing.expect((try evaluateWithLimits(scratch, null, &strict_program, &.{}, &.{}, .{ .sequence_provider = owner.provider() })).sql_null);
    try std.testing.expectEqual(before, owner.calls);
    var runtime_null = try @import("compiler.zig").compileScalar(a, "setval(source,nextval('numbers'),true)", .{});
    defer runtime_null.deinit();
    var runtime_program = try scalar.bind(a, runtime_null.expression, &.{.{ .name = "source", .type = .string, .element_type = .text, .nullable = true }}, &.{}, .{ .invocation = binding });
    defer runtime_program.deinit();
    try std.testing.expect((try evaluateWithLimits(scratch, null, &runtime_program, &.{.{}}, &.{}, .{ .sequence_provider = owner.provider() })).sql_null);
    try std.testing.expectEqual(before + 1, owner.calls);
    try std.testing.expectError(error.SqlProgramLimitExceeded, evaluateWithLimits(scratch, null, &program, &.{}, &.{}, .{ .sequence_provider = owner.provider(), .steps = 1 }));
    _ = @import("sequence_session.zig");
    _ = @import("object_name.zig");
}

test "SQL sequence output programs evaluate rows before advancing columns" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var owner: SequenceTestOwner = .{};
    const binding = try @import("parameter_binding.zig").Invocation.initLeaky(scratch, 0);
    binding.sequence_resolver = .{ .ptr = &owner, .resolve = SequenceTestOwner.resolve };
    var parsed = try @import("compiler.zig").compileScalar(a, "nextval('numbers')", .{});
    defer parsed.deinit();
    var next = try scalar.bind(a, parsed.expression, &.{}, &.{}, .{ .invocation = binding });
    defer next.deinit();
    var current_parsed = try @import("compiler.zig").compileScalar(a, "currval('numbers')", .{});
    defer current_parsed.deinit();
    var current = try scalar.bind(a, current_parsed.expression, &.{}, &.{}, .{ .invocation = binding });
    defer current.deinit();
    const output = try evaluateProgramsBatchWithLimits(scratch, null, &.{ next, current, next }, &.{ &.{}, &.{} }, &.{}, .{ .sequence_provider = owner.provider() });
    for (output, [_][3]i64{ .{ 1, 1, 2 }, .{ 3, 3, 4 } }) |row, expected| for (row, expected) |value, number| {
        try std.testing.expectEqual(number, value.value.integer);
    };
}

test "SQL sequence statement binding retains authority without parameters" {
    const a = std.testing.allocator;
    var owner: SequenceTestOwner = .{};
    const catalog = @import("catalog.zig");
    const NoRows = struct {
        fn checkpoint(_: *anyopaque) !void {}
    };
    const backend: catalog.Backend = .{
        .ptr = &owner,
        .sequence_resolver = .{ .ptr = &owner, .resolve = SequenceTestOwner.resolve },
        .sequence_provider = owner.provider(),
        .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = NoRows.checkpoint },
    };
    var pure = try @import("compiler.zig").compile(a, "SELECT 1", .{});
    defer pure.deinit();
    var binding_arena = std.heap.ArenaAllocator.init(a);
    defer binding_arena.deinit();
    const pure_bound = try @import("describe.zig").bindInternal(binding_arena.allocator(), backend, &pure, &.{});
    try std.testing.expect(pure_bound.parameter_invocation == null);
    try std.testing.expect(!pure.uses_sequences);
    try std.testing.expectEqual(@as(usize, 0), owner.binds);
    var missing = try @import("compiler.zig").compile(a, "SELECT currval('numbers')", .{});
    defer missing.deinit();
    try std.testing.expectError(error.SqlSequenceValueNotDefined, @import("runtime.zig").execute(a, backend, &missing, &.{}, .{}));
    var compiled = try @import("compiler.zig").compile(a, "SELECT nextval('numbers'),currval('numbers')", .{});
    defer compiled.deinit();
    var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
    try std.testing.expectEqualStrings("1", result.output.rows[0][0].string);
    try std.testing.expectEqualStrings("1", result.output.rows[0][1].string);
}

test "SQL advisory effects retain void identity strict NULLs lazy demand and row ordering" {
    const a = std.testing.allocator;
    const Effects = @import("advisory_effects.zig");
    const Owner = struct {
        calls: std.ArrayList(i64) = .empty,
        fn invoke(raw: *anyopaque, alloc: std.mem.Allocator, function: Effects.Function, args: []const scalar.Datum) !scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.calls.append(alloc, if (args.len == 0) 0 else args[0].value.integer);
            return if (function.booleanResult()) scalar.Datum.json(.{ .bool = true }) else scalar.Datum.voidValue();
        }
    };
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const scratch = region.allocator();
    var owner: Owner = .{};
    const limits: scalar.EvalLimits = .{ .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke } };
    for ([_][]const u8{ "pg_advisory_lock(1)", "coalesce(pg_advisory_lock(2), NULL)", "CASE WHEN false THEN pg_advisory_lock(99) ELSE pg_advisory_lock(3) END", "pg_advisory_unlock_all()" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        var program = try scalar.bind(a, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(.void, program.output_type.kind.?);
        try std.testing.expect(program.orderedEffects());
        const result = try evaluateWithLimits(scratch, null, &program, &.{}, &.{}, limits);
        try std.testing.expect(result.isVoid() and !result.sql_null);
        try std.testing.expectEqualStrings("", result.value.string);
    }
    try std.testing.expectEqualSlices(i64, &.{ 1, 2, 3, 0 }, owner.calls.items);
    for ([_][]const u8{ "pg_advisory_lock(NULL::bigint)", "CASE WHEN true THEN NULL ELSE pg_advisory_lock(99) END" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        var program = try scalar.bind(a, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expect((try evaluateWithLimits(scratch, null, &program, &.{}, &.{}, limits)).sql_null);
    }
    try std.testing.expectEqual(@as(usize, 4), owner.calls.items.len);
    var parsed = try @import("compiler.zig").compileScalar(a, "pg_try_advisory_lock(v)", .{});
    defer parsed.deinit();
    var program = try scalar.bind(a, parsed.expression, &.{.{ .name = "v", .type = .integer }}, &.{}, .{});
    defer program.deinit();
    const rows = try evaluateBatchWithLimits(scratch, null, &program, &.{ &.{scalar.Datum.json(.{ .integer = 10 })}, &.{scalar.Datum.json(.{ .integer = 20 })} }, &.{}, limits);
    try std.testing.expect(rows[0].value.bool and rows[1].value.bool);
    try std.testing.expectEqualSlices(i64, &.{ 1, 2, 3, 0, 10, 20 }, owner.calls.items);
    try std.testing.expectError(error.AdvisoryProviderUnavailable, evaluateWithLimits(scratch, null, &program, &.{scalar.Datum.json(.{ .integer = 30 })}, &.{}, .{}));
}

test "SQL advisory void is a logical pseudotype with PostgreSQL operator array and storage rejection" {
    const a = std.testing.allocator;
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    for ([_][]const u8{ "'ignored'::void", "coalesce(NULL::void, 'ignored'::void)" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        var program = try scalar.bind(a, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expect((try program.evaluate(region.allocator(), &.{}, &.{}, .{})).isVoid());
    }
    for ([_][]const u8{ "pg_advisory_lock(1) = pg_advisory_lock(1)", "pg_advisory_lock(1) < pg_advisory_lock(1)", "pg_advisory_lock(1.5)", "pg_advisory_lock(1::bigint, 2)" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, scalar.bind(a, parsed.expression, &.{}, &.{}, .{}));
    }
    var array = try @import("compiler.zig").compileScalar(a, "ARRAY[pg_advisory_lock(1)]", .{});
    defer array.deinit();
    try std.testing.expectError(error.SqlArrayTypeNotFound, scalar.bind(a, array.expression, &.{}, &.{}, .{}));
    try std.testing.expectError(error.SqlInvalidTableDefinition, @import("compiler.zig").compile(a, "CREATE TABLE void_probe(v void)", .{}));
}

test "SQL advisory nested routine invocations isolate suspended advisory and sequence effects" {
    const a = std.testing.allocator;
    const Routine = @import("routine_bindings.zig");
    const Effects = @import("advisory_effects.zig");
    var body = try @import("compiler.zig").compileScalar(a, "pg_try_advisory_lock(v) AND pg_try_advisory_lock(v+1) AND lastval() > 0", .{});
    defer body.deinit();
    var callee = try scalar.bind(a, body.expression, &.{.{ .name = "v", .type = .integer }}, &.{}, .{});
    defer callee.deinit();
    var routine: Routine.Resolved = .{ .id = 9, .generation = 1, .arguments = &.{.{ .kind = .integer, .element_type = .int64 }}, .output = callee.output_type, .program = &callee };
    const Owner = struct {
        routine: *const Routine.Resolved,
        calls: std.ArrayList(i64) = .empty,
        sequences: usize = 0,
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, name: []const u8, args: []const Routine.Argument) !*const Routine.Resolved {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("wrapped", name);
            try std.testing.expectEqual(@as(usize, 1), args.len);
            return self.routine;
        }
        fn invoke(raw: *anyopaque, alloc: std.mem.Allocator, _: Effects.Function, args: []const scalar.Datum) !scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.calls.append(alloc, args[0].value.integer);
            return scalar.Datum.json(.{ .bool = true });
        }
        fn sequence(raw: *anyopaque, _: std.mem.Allocator, _: @import("sequence_effects.zig").Function, _: ?@import("sequence_effects.zig").Reference, _: []const scalar.Datum) !i64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.sequences += 1;
            return @intCast(self.sequences);
        }
        fn flush(_: *anyopaque) !void {}
    };
    var owner: Owner = .{ .routine = &routine };
    var parsed = try @import("compiler.zig").compileScalar(a, "wrapped(10) AND pg_try_advisory_lock(20) AND wrapped(30)", .{});
    defer parsed.deinit();
    var program = try scalar.bind(a, parsed.expression, &.{}, &.{}, .{ .routines = .{ .ptr = &owner, .resolve = Owner.resolve } });
    defer program.deinit();
    try std.testing.expect(program.uses_nested_effects and program.orderedEffects());
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const result = try evaluateWithLimits(region.allocator(), null, &program, &.{}, &.{}, .{ .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke }, .sequence_provider = .{ .ptr = &owner, .invoke = Owner.sequence, .flush = Owner.flush } });
    try std.testing.expect(result.value.bool);
    try std.testing.expectEqualSlices(i64, &.{ 10, 11, 20, 30, 31 }, owner.calls.items);
    try std.testing.expectEqual(@as(usize, 2), owner.sequences);
}

test "SQL advisory public binding rejects void comparison domains before demanding effects" {
    const compiler = @import("compiler.zig");
    const runtime = @import("runtime.zig");
    const Backend = @import("catalog.zig").Backend;
    const Owner = struct {
        calls: usize = 0,
        fn checkpoint(_: *anyopaque) !void {}
        fn invoke(raw: *anyopaque, _: std.mem.Allocator, _: @import("advisory_effects.zig").Function, _: []const scalar.Datum) !scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return .voidValue();
        }
    };
    const a = std.testing.allocator;
    var owner: Owner = .{};
    const backend: Backend = .{ .ptr = &owner, .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke }, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Owner.checkpoint } };
    for ([_][]const u8{
        "SELECT pg_advisory_lock(1) AS v ORDER BY 1",
        "SELECT pg_advisory_lock(1) AS v ORDER BY v",
        "SELECT 1 ORDER BY pg_advisory_lock(1)",
        "SELECT pg_advisory_lock(1) GROUP BY 1",
        "SELECT count(DISTINCT pg_advisory_lock(1))",
        "SELECT min(pg_advisory_lock(1))",
        "SELECT pg_advisory_lock(1) UNION SELECT pg_advisory_lock(2)",
        "SELECT pg_advisory_lock(1) IN (NULL)",
        "SELECT nullif(pg_advisory_lock(1), NULL)",
        "SELECT greatest(pg_advisory_lock(1))",
        "SELECT least(pg_advisory_lock(1), pg_advisory_lock(2))",
        "SELECT row_number() OVER (PARTITION BY pg_advisory_lock(1))",
        "SELECT row_number() OVER (ORDER BY pg_advisory_lock(1))",
        "SELECT min(pg_advisory_lock(1)) OVER ()",
        "WITH RECURSIVE r(v) AS (SELECT pg_advisory_lock(1) UNION SELECT v FROM r) SELECT v FROM r",
    }) |sql| {
        var compiled = try compiler.compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(compiled.uses_advisory and !compiled.uses_sequences);
        try std.testing.expectError(error.SqlUndefinedFunction, runtime.execute(a, backend, &compiled, &.{}, .{}));
        try std.testing.expectEqual(@as(usize, 0), owner.calls);
    }
    var compiled = try compiler.compile(a, "SELECT count(pg_advisory_lock(1))", .{});
    defer compiled.deinit();
    var result = try runtime.execute(a, backend, &compiled, &.{}, .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), owner.calls);
    try std.testing.expectEqualStrings("1", result.output.rows[0][0].string);
}

test "SQL advisory nested call frames keep ordinary AI batches concurrent and invocation owned" {
    const Routine = @import("routine_bindings.zig");
    const compiler = @import("compiler.zig");
    const a = std.testing.allocator;
    var parsed_body = try compiler.compileScalar(a, "ai_probability(v, 'first', 'local') > 0.5 AND ai_probability(v, 'second', 'local') > 0.5", .{});
    defer parsed_body.deinit();
    var body = try scalar.bind(a, parsed_body.expression, &.{.{ .name = "v", .type = .string, .element_type = .text }}, &.{}, .{});
    defer body.deinit();
    const routine: Routine.Resolved = .{ .id = 7, .generation = 1, .arguments = &.{.{ .kind = .string, .element_type = .text }}, .output = body.output_type, .program = &body };
    const Resolver = struct {
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const Routine.Argument) !*const Routine.Resolved {
            return @ptrCast(@alignCast(raw));
        }
    };
    var parsed = try compiler.compileScalar(a, "wrapped(v) AND ai_probability(v, 'outer', 'local') > 0.5", .{});
    defer parsed.deinit();
    var program = try scalar.bind(a, parsed.expression, &.{.{ .name = "v", .type = .string, .element_type = .text }}, &.{}, .{ .routines = .{ .ptr = @constCast(&routine), .resolve = Resolver.resolve } });
    defer program.deinit();
    try std.testing.expect(program.uses_nested_effects and program.externalEffects());
    try std.testing.expect(!program.orderedEffects());
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const rows = [_][]const scalar.Datum{ &.{.json(.{ .string = "one" })}, &.{.json(.{ .string = "two" })}, &.{.json(.{ .string = "three" })}, &.{.json(.{ .string = "four" })} };
    var provider: Mock = .{};
    for (0..2) |_| {
        const results = try evaluateBatch(arena.allocator(), provider.provider(), &program, &rows, &.{});
        for (results) |result| try std.testing.expect(result.value.bool);
    }
    try std.testing.expectEqual(@as(usize, 24), provider.calls);
    try std.testing.expectEqual(@as(usize, 4), provider.max_batch);
}

test "SQL advisory effects stop at cancellation unknown delivery and malformed receipts" {
    const Owner = struct {
        calls: usize = 0,
        mode: enum { cancel, unknown, malformed } = .cancel,
        fn checkpoint(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.mode == .cancel and self.calls != 0) return error.Canceled;
        }
        fn invoke(raw: *anyopaque, _: std.mem.Allocator, _: @import("advisory_effects.zig").Function, _: []const scalar.Datum) !scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return switch (self.mode) {
                .cancel => .json(.{ .bool = true }),
                .unknown => error.MetadataMutationOutcomeUnknown,
                .malformed => .voidValue(),
            };
        }
    };
    const a = std.testing.allocator;
    var parsed = try @import("compiler.zig").compileScalar(a, "pg_try_advisory_lock(1) AND pg_try_advisory_lock(2)", .{});
    defer parsed.deinit();
    var program = try scalar.bind(a, parsed.expression, &.{}, &.{}, .{});
    defer program.deinit();
    for ([_]@FieldType(Owner, "mode"){ .cancel, .unknown, .malformed }) |mode| {
        var owner: Owner = .{ .mode = mode };
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        try std.testing.expectError(switch (mode) {
            .cancel => error.Canceled,
            .unknown => error.MetadataMutationOutcomeUnknown,
            .malformed => error.InvalidSqlBackendResponse,
        }, evaluateWithLimits(arena.allocator(), null, &program, &.{}, &.{}, .{ .checkpoint = Owner.checkpoint, .checkpoint_context = &owner, .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke } }));
        try std.testing.expectEqual(@as(usize, 1), owner.calls);
    }
}

test "SQL advisory all builtin overloads retain namespace coercion nullness and result contracts" {
    const compiler = @import("compiler.zig");
    const runtime = @import("runtime.zig");
    const Effects = @import("advisory_effects.zig");
    const Backend = @import("catalog.zig").Backend;
    const Owner = struct {
        expected: Effects.Function,
        count: usize,
        calls: usize = 0,
        fn checkpoint(_: *anyopaque) !void {}
        fn invoke(raw: *anyopaque, _: std.mem.Allocator, function: Effects.Function, args: []const scalar.Datum) !scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.expected, function);
            try std.testing.expectEqual(self.count, args.len);
            self.calls += 1;
            if (args.len == 1) try std.testing.expectEqual(@as(i64, -42), args[0].value.integer);
            if (args.len == 2) {
                try std.testing.expectEqual(@as(i64, std.math.minInt(i32)), args[0].value.integer);
                try std.testing.expectEqual(@as(i64, std.math.maxInt(i32)), args[1].value.integer);
            }
            return if (function.booleanResult()) .json(.{ .bool = true }) else .voidValue();
        }
    };
    const a = std.testing.allocator;
    for (std.enums.values(Effects.Function)) |function| for ([_][]const u8{ "", "pg_catalog." }) |namespace| {
        for ([_][]const u8{ "-42", "-2147483648,2147483647" }, 1..) |input, arity| {
            if (function == .pg_advisory_unlock_all and arity != 1) continue;
            var owner: Owner = .{ .expected = function, .count = if (function == .pg_advisory_unlock_all) 0 else arity };
            const backend: Backend = .{ .ptr = &owner, .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke }, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Owner.checkpoint } };
            const sql = try std.fmt.allocPrint(a, "SELECT {s}{s}({s})", .{ namespace, @tagName(function), if (function == .pg_advisory_unlock_all) "" else input });
            defer a.free(sql);
            var compiled = try compiler.compile(a, sql, .{});
            defer compiled.deinit();
            var result = try runtime.execute(a, backend, &compiled, &.{}, .{ .native_result = true });
            defer result.deinit();
            try std.testing.expect(compiled.uses_advisory and !compiled.uses_sequences);
            try std.testing.expectEqual(@as(usize, 1), owner.calls);
            try std.testing.expectEqual(if (function.booleanResult()) @import("ast.zig").ColumnType.boolean else .void, result.output.columns[0].type);
            const cell = result.output.native_rows.?[0][0];
            try std.testing.expect(!cell.sql_null);
            if (function.booleanResult()) try std.testing.expect(cell.value.bool) else try std.testing.expect(cell.isVoid());
        }
        if (function == .pg_advisory_unlock_all) continue;
        for ([_][]const u8{ "NULL::bigint", "NULL::integer,7", "7,NULL::integer" }) |input| {
            var owner: Owner = .{ .expected = function, .count = 0 };
            const backend: Backend = .{ .ptr = &owner, .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke }, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Owner.checkpoint } };
            const sql = try std.fmt.allocPrint(a, "SELECT {s}{s}({s})", .{ namespace, @tagName(function), input });
            defer a.free(sql);
            var compiled = try compiler.compile(a, sql, .{});
            defer compiled.deinit();
            var result = try runtime.execute(a, backend, &compiled, &.{}, .{ .native_result = true });
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 0), owner.calls);
            try std.testing.expect(result.output.native_rows.?[0][0].sql_null);
        }
    };
}

test "SQL advisory typed void crosses derived materialized recursive window and ordered result paths" {
    const runtime = @import("runtime.zig");
    const compiler = @import("compiler.zig");
    const Backend = @import("catalog.zig").Backend;
    const Owner = struct {
        calls: usize = 0,
        fn checkpoint(_: *anyopaque) !void {}
        fn invoke(raw: *anyopaque, _: std.mem.Allocator, _: @import("advisory_effects.zig").Function, _: []const scalar.Datum) !scalar.Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return .voidValue();
        }
    };
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, rows: usize, calls: usize }{
        .{ .sql = "SELECT pg_advisory_lock(1) AS v UNION ALL SELECT pg_advisory_lock(2)", .rows = 2, .calls = 2 },
        .{ .sql = "WITH r AS MATERIALIZED (SELECT pg_advisory_lock(1) AS v) SELECT v FROM r", .rows = 1, .calls = 1 },
        .{ .sql = "SELECT first_value(pg_advisory_lock(1)) OVER () AS v", .rows = 1, .calls = 1 },
        .{ .sql = "SELECT 'x'::void AS v FROM (VALUES (2), (1)) AS r(id) ORDER BY id", .rows = 2, .calls = 0 },
        .{ .sql = "WITH RECURSIVE r(n,v) AS (SELECT 1, 'x'::void UNION ALL SELECT n+1,v FROM r WHERE n<3) SELECT v FROM r ORDER BY n", .rows = 3, .calls = 0 },
    }) |case| {
        var owner: Owner = .{};
        const backend: Backend = .{ .ptr = &owner, .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke }, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Owner.checkpoint } };
        var compiled = try compiler.compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try runtime.execute(a, backend, &compiled, &.{}, .{ .native_result = true });
        defer result.deinit();
        try std.testing.expectEqual(case.calls, owner.calls);
        try std.testing.expectEqual(case.rows, result.output.rowCount());
        try std.testing.expectEqual(@import("ast.zig").ColumnType.void, result.output.columns[0].type);
        for (result.output.native_rows.?) |row| try std.testing.expect(row[0].isVoid() and !row[0].sql_null);
    }
    var owner: Owner = .{};
    const backend: Backend = .{ .ptr = &owner, .advisory_provider = .{ .ptr = &owner, .invoke = Owner.invoke }, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Owner.checkpoint } };
    var explanation = try compiler.compile(a, "EXPLAIN SELECT pg_advisory_lock(1)", .{});
    defer explanation.deinit();
    var plan = try runtime.execute(a, backend, &explanation, &.{}, .{});
    defer plan.deinit();
    try std.testing.expectEqual(@as(usize, 0), owner.calls);
}
