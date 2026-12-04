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

//! The hook catalog: every attach point, its typed input and output, its
//! default policy (today's behavior), and its built-in rules.
//!
//! Integer inputs are bounded so the checker can cover them; mechanisms clamp
//! raw values into these ranges and expose percentages instead of raw token
//! counts wherever a rule compares two quantities.
const std = @import("std");
const runtime = @import("runtime.zig");
const Typed = runtime.Typed;
const Definition = runtime.Definition;

pub const pct_cap = 1000;

// ---------------------------------------------------------------- agent context

/// `agent.compaction_target`: called before each model call by the context
/// mechanism. Returns the percentage of `target_input_tokens` to compact down
/// to. 100 compacts only when over the target, as before; a smaller value
/// compacts early. Over the target the mechanism always reduces to at most the
/// target, whatever the policy returns.
pub const CompactionTarget = struct {
    pub const Input = struct {
        /// Prompt size as a percentage of target_input_tokens.
        utilization_pct: u32,
        /// Growth since the size right after the last compaction; 1000 when
        /// this run has not compacted yet.
        growth_pct: u32,
        /// Messages appended since the last compaction.
        messages_since_compaction: u32,
        /// Completed exchanges eligible for reduction.
        compactable_units: u32,

        pub const ranges = .{
            .utilization_pct = .{ 0, pct_cap },
            .growth_pct = .{ 0, pct_cap },
            .messages_since_compaction = .{ 0, 4096 },
            .compactable_units = .{ 0, 4096 },
        };
    };
    pub const T = Typed(Input, i64, .{ 25, 100 });
    pub const definition: Definition = .{
        .name = "agent.compaction_target",
        .description = "Percentage of target_input_tokens to compact down to before a model call (25-100). 100 keeps the default: compact only when over the target.",
        .schema = &T.schema,
        .default_policy = "100",
        .rules = &.{
            .{
                .name = "no_thrashing",
                .source = "s.utilization_pct < 75 and s.growth_pct < 34 => out == 100",
                .description = "Below 75% utilization, compact early only after the prompt grew by a third since the last compaction.",
            },
            .{
                .name = "no_back_to_back",
                .source = "s.messages_since_compaction < 2 => out == 100",
                .description = "At least two new messages between early compactions.",
            },
        },
    };
};

pub const ContextMode = enum { window, compact };
pub const UnitAction = enum { reduce, skip };

/// `agent.unit_action`: called for each eligible exchange, oldest first,
/// while the prompt is above its goal. `reduce` summarizes it (compact mode)
/// or drops it (window mode); `skip` keeps it verbatim. Pinned exchanges,
/// open tool calls, the question and instructions are never offered. When
/// skipping leaves the prompt over target_input_tokens, the mechanism
/// reduces the skipped exchanges anyway.
pub const ContextUnitAction = struct {
    pub const Input = struct {
        mode: ContextMode,
        utilization_pct: u32,
        unit: struct {
            /// Eligible exchanges newer than this one; 0 is the newest.
            age: u32,
            messages: u32,
            kbytes: u32,
            is_turn: bool,
            has_tool_results: bool,

            pub const ranges = .{
                .age = .{ 0, 4096 },
                .messages = .{ 1, 4096 },
                .kbytes = .{ 0, 1_000_000 },
            };
        },

        pub const ranges = .{ .utilization_pct = .{ 0, pct_cap } };
    };
    pub const T = Typed(Input, UnitAction, .{ 0, 0 });
    pub const definition: Definition = .{
        .name = "agent.unit_action",
        .description = "Whether to reduce (summarize or drop) or keep one eligible exchange while the prompt is above its goal.",
        .schema = &T.schema,
        .default_policy = "reduce",
    };
};

// ---------------------------------------------------------------- catalog

pub const Id = enum(u8) {
    agent_compaction_target,
    agent_unit_action,
};

pub fn definition(id: Id) Definition {
    return switch (id) {
        .agent_compaction_target => CompactionTarget.definition,
        .agent_unit_action => ContextUnitAction.definition,
    };
}

pub const count = @typeInfo(Id).@"enum".field_names.len;

pub fn byName(name: []const u8) ?Id {
    inline for (comptime std.enums.values(Id)) |id| {
        if (std.mem.eql(u8, definition(id).name, name)) return id;
    }
    return null;
}

// ---------------------------------------------------------------- tests

const testing = std.testing;
const lang = @import("lang.zig");
const checker = @import("checker.zig");

test "every catalog default policy is proven against its own rules" {
    inline for (comptime std.enums.values(Id)) |id| {
        var diag: lang.Diagnostic = .{};
        var hook = runtime.Hook.init(testing.allocator, definition(id), &diag) catch |err| {
            std.debug.print("{s}: {s}\n", .{ definition(id).name, diag.message() });
            return err;
        };
        defer hook.deinit(testing.allocator);
        const result = try hook.check(testing.allocator, &hook.default, &.{}, .{});
        if (!result.ok()) {
            std.debug.print("{s}: {any}\n", .{ definition(id).name, result.outcome });
            return error.TestUnexpectedResult;
        }
        try testing.expectEqual(id, byName(definition(id).name).?);
    }
}

test "compaction target rules accept early compaction and reject thrashing" {
    var diag: lang.Diagnostic = .{};
    var hook = try runtime.Hook.init(testing.allocator, CompactionTarget.definition, &diag);
    defer hook.deinit(testing.allocator);
    var early = try hook.compilePolicy(testing.allocator,
        \\if s.utilization_pct >= 85 and s.messages_since_compaction >= 2
        \\   and s.compactable_units > 0 then 60 else 100
    , &diag);
    defer early.deinit(testing.allocator);
    try testing.expect((try hook.check(testing.allocator, &early, &.{}, .{})).ok());

    var thrash = try hook.compilePolicy(testing.allocator, "if s.utilization_pct >= 50 and s.messages_since_compaction >= 2 then 40 else 100", &diag);
    defer thrash.deinit(testing.allocator);
    const r = try hook.check(testing.allocator, &thrash, &.{}, .{});
    try testing.expect(r.outcome == .violated);
    try testing.expectEqualStrings("no_thrashing", hook.ruleName(r.outcome.violated.rule, &.{}));

    var too_low = try hook.compilePolicy(testing.allocator, "if s.utilization_pct >= 90 and s.messages_since_compaction >= 2 then 10 else 100", &diag);
    defer too_low.deinit(testing.allocator);
    const r2 = try hook.check(testing.allocator, &too_low, &.{}, .{});
    try testing.expectEqualStrings("output_range", hook.ruleName(r2.outcome.violated.rule, &.{}));
}
