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

// ---------------------------------------------------------------- agent loop

pub const ToolKind = enum { search, web_search, fetch };

/// `agent.tool_output`: called before a tool result enters the model-directed
/// retrieval history. Returns the percentage of the remaining tool context
/// the result may use. The mechanism shrinks the result (fewer hits, shorter
/// page text) to fit, but always keeps at least one hit, and never lets a
/// result exceed the remaining context whatever the policy returns. 100 is
/// today's behavior.
pub const ToolOutput = struct {
    pub const Input = struct {
        tool: ToolKind,
        /// Unshaped result size as a percentage of the remaining tool context.
        size_pct: u32,
        /// Tool context already used, as a percentage of the limit.
        context_used_pct: u32,
        /// Model rounds completed.
        round: u32,
        /// Remaining usage budget, 0-100; 100 without a budget.
        spend_room_pct: u32,

        pub const ranges = .{
            .size_pct = .{ 0, pct_cap },
            .context_used_pct = .{ 0, 100 },
            .round = .{ 0, 64 },
            .spend_room_pct = .{ 0, 100 },
        };
    };
    pub const T = Typed(Input, i64, .{ 10, 100 });
    pub const definition: Definition = .{
        .name = "agent.tool_output",
        .description = "Percentage of the remaining tool context (10-100) one tool result may use; the result is shrunk to fit, keeping at least one hit.",
        .schema = &T.schema,
        .default_policy = "100",
        .rules = &.{.{
            .name = "keep_first_result",
            .source = "s.context_used_pct == 0 => out >= 50",
            .description = "The first result of a run may use at least half of the tool context.",
        }},
    };
};

pub const StopAction = enum { proceed, stop };

/// `agent.stop_check`: called before each model round of the model-directed
/// retrieval loop after the first. `stop` ends the loop with the evidence
/// gathered so far (status incomplete); `proceed` is today's behavior.
pub const StopCheck = struct {
    pub const Input = struct {
        round: u32,
        rounds_left: u32,
        /// Successful searches, web searches and fetches so far.
        searches: u32,
        hits: u32,
        /// Hits gained in the previous round.
        new_hits: u32,
        spend_room_pct: u32,

        pub const ranges = .{
            .round = .{ 0, 64 },
            .rounds_left = .{ 0, 64 },
            .searches = .{ 0, 64 },
            .hits = .{ 0, 10_000 },
            .new_hits = .{ 0, 10_000 },
            .spend_room_pct = .{ 0, 100 },
        };
    };
    pub const T = Typed(Input, StopAction, .{ 0, 0 });
    pub const definition: Definition = .{
        .name = "agent.stop_check",
        .description = "Whether the model-directed retrieval loop proceeds to another model round or stops with the evidence it has.",
        .schema = &T.schema,
        .default_policy = "proceed",
        .rules = &.{.{
            .name = "search_first",
            .source = "s.searches == 0 => out == proceed",
            .description = "Never stop before one successful search.",
        }},
    };
};

/// Mirrors the usage roles a model call is recorded under.
pub const ModelRole = enum { generation, tool_loop, summary, classification, planner, reflection, writer, verifier, query_builder, other };

/// `agent.model_tier`: called before each agent model call whose chain has
/// more than one link. Returns the index of the first link to try; the links
/// before it are skipped and the rest stay as fallbacks. 0 is today's
/// behavior. Use cheaper models later in the chain.
pub const ModelTier = struct {
    pub const Input = struct {
        role: ModelRole,
        chain_links: u32,
        /// Model calls already made by this request.
        calls: u32,
        spend_room_pct: u32,

        pub const ranges = .{
            .chain_links = .{ 1, 8 },
            .calls = .{ 0, 1000 },
            .spend_room_pct = .{ 0, 100 },
        };
    };
    pub const T = Typed(Input, i64, .{ 0, 7 });
    pub const definition: Definition = .{
        .name = "agent.model_tier",
        .description = "Index of the first chain link to try for an agent model call (0-7); earlier links are skipped.",
        .schema = &T.schema,
        .default_policy = "0",
        .rules = &.{.{
            .name = "in_chain",
            .source = "out < s.chain_links",
            .description = "The chosen link exists.",
        }},
    };
};

// ---------------------------------------------------------------- research

/// `research.allocate_budget`: called once per research round. Returns the
/// percentage of the equal per-researcher share of remaining model calls each
/// researcher gets this round; the rest stays for later rounds (reflection may
/// add sub-questions). Researchers always get at least two calls. 100 is
/// today's behavior.
pub const ResearchShare = struct {
    pub const Input = struct {
        round: u32,
        rounds_left: u32,
        researchers: u32,
        /// The equal share of remaining model calls per researcher.
        share_calls: u32,
        spend_room_pct: u32,

        pub const ranges = .{
            .round = .{ 0, 8 },
            .rounds_left = .{ 0, 8 },
            .researchers = .{ 1, 8 },
            .share_calls = .{ 0, 400 },
            .spend_room_pct = .{ 0, 100 },
        };
    };
    pub const T = Typed(Input, i64, .{ 25, 100 });
    pub const definition: Definition = .{
        .name = "research.allocate_budget",
        .description = "Percentage (25-100) of the equal per-researcher share of remaining model calls each researcher gets this round.",
        .schema = &T.schema,
        .default_policy = "100",
        .rules = &.{.{
            .name = "spend_on_last_round",
            .source = "s.rounds_left == 0 => out == 100",
            .description = "The last round funds researchers fully.",
        }},
    };
};

pub const VerifyAction = enum { verify, skip };

/// `research.verify_focus`: called for each report section before the
/// verifier runs. Skipped sections are not sent to the verifier; with every
/// section skipped the verifier call is not made. `verify` is today's
/// behavior.
pub const VerifyFocus = struct {
    pub const Input = struct {
        sections: u32,
        /// Citation markers in the whole report that did not resolve.
        unresolved_markers: u32,
        section: struct {
            index: u32,
            /// Resolved citation markers in the section.
            citations: u32,
            /// The section cites no evidence.
            uncited: bool,
            kbytes: u32,

            pub const ranges = .{
                .index = .{ 0, 63 },
                .citations = .{ 0, 1000 },
                .kbytes = .{ 0, 1000 },
            };
        },

        pub const ranges = .{ .sections = .{ 1, 64 }, .unresolved_markers = .{ 0, 1000 } };
    };
    pub const T = Typed(Input, VerifyAction, .{ 0, 0 });
    pub const definition: Definition = .{
        .name = "research.verify_focus",
        .description = "Whether the verifier checks one report section.",
        .schema = &T.schema,
        .default_policy = "verify",
        .rules = &.{.{
            .name = "verify_uncited",
            .source = "section.uncited => out == verify",
            .description = "Sections that cite no evidence are always verified.",
        }},
    };
};

// ---------------------------------------------------------------- storage (shadow)

pub const SplitAction = enum { keep, split };

/// `storage.split_shard`: evaluated by the leader's shard reconciler for each
/// shard that passed every safety check (fresh stats, healthy placement, no
/// cooldown, below the table's shard cap). The default mirrors the reconciler:
/// split once the shard is over `max_shard_size_bytes`. Shadow only: the
/// reconciler still decides, and disagreements are counted.
pub const SplitShard = struct {
    pub const Input = struct {
        /// Shard size as a percentage of max_shard_size_bytes: at least 101
        /// when over the maximum, at most 100 otherwise.
        size_pct: u32,
        /// Shards the table has, counting splits planned this pass.
        shards: u32,
        /// Splits left before the table reaches its shard cap.
        shards_left: u32,
        /// Documents in the shard, in thousands.
        kdocs: u32,

        pub const ranges = .{
            .size_pct = .{ 0, pct_cap },
            .shards = .{ 1, 1024 },
            .shards_left = .{ 0, 1024 },
            .kdocs = .{ 0, 1_000_000 },
        };
    };
    pub const T = Typed(Input, SplitAction, .{ 0, 0 });
    pub const definition: Definition = .{
        .name = "storage.split_shard",
        .description = "Whether the shard reconciler splits a shard that passed its safety checks. Shadow only.",
        .schema = &T.schema,
        .default_policy = "if s.size_pct > 100 and s.shards_left > 0 then split else keep",
        .shadow_only = true,
        .rules = &.{
            .{
                .name = "no_small_splits",
                .source = "s.size_pct <= 50 => out == keep",
                .description = "Never split a shard under half the maximum size.",
            },
            .{
                .name = "shard_cap",
                .source = "s.shards_left == 0 => out == keep",
                .description = "Never exceed the table's shard cap.",
            },
        },
    };
};

pub const MaterializeAction = enum { observe, recommend };

/// `storage.materialize`: evaluated when the algebraic index records another
/// observation of a query shape that is not yet materialized. `recommend`
/// moves the shape to the recommended lifecycle (and, for lazy indexes, makes
/// it eligible for backfill). The default mirrors the adaptive policy's
/// observation threshold. Shadow only.
///
/// Not yet reported: the algebraic index runs in the storage-engine archive,
/// which has no channel to the API kernel's registry. Policies can be checked
/// and shadow-installed now; counters stay at zero until that channel exists.
pub const Materialize = struct {
    pub const Input = struct {
        observations: u32,
        /// observations as a percentage of the configured minimum.
        progress_pct: u32,
        lazy: bool,

        pub const ranges = .{
            .observations = .{ 0, 1_000_000 },
            .progress_pct = .{ 0, pct_cap },
        };
    };
    pub const T = Typed(Input, MaterializeAction, .{ 0, 0 });
    pub const definition: Definition = .{
        .name = "storage.materialize",
        .description = "Whether an observed algebraic query shape is recommended for materialization. Shadow only; the storage engine does not report observations yet, so counters stay at zero.",
        .schema = &T.schema,
        .default_policy = "if s.progress_pct >= 100 then recommend else observe",
        .shadow_only = true,
        .rules = &.{.{
            .name = "min_evidence",
            .source = "s.progress_pct < 50 => out == observe",
            .description = "Recommend no earlier than half the configured observation threshold.",
        }},
    };
};

// ---------------------------------------------------------------- catalog

pub const Id = enum(u8) {
    agent_compaction_target,
    agent_unit_action,
    agent_tool_output,
    agent_stop_check,
    agent_model_tier,
    research_allocate_budget,
    research_verify_focus,
    storage_split_shard,
    storage_materialize,
};

pub fn definition(id: Id) Definition {
    return switch (id) {
        .agent_compaction_target => CompactionTarget.definition,
        .agent_unit_action => ContextUnitAction.definition,
        .agent_tool_output => ToolOutput.definition,
        .agent_stop_check => StopCheck.definition,
        .agent_model_tier => ModelTier.definition,
        .research_allocate_budget => ResearchShare.definition,
        .research_verify_focus => VerifyFocus.definition,
        .storage_split_shard => SplitShard.definition,
        .storage_materialize => Materialize.definition,
    };
}

pub const count = @typeInfo(Id).@"enum".field_names.len;

/// Metadata job-state key holding a hook's replicated policies and rules.
pub const replication_key_prefix = "policies/";

/// One replicated row, as read from a metadata replica.
pub const ReplicatedRow = struct { key: []const u8, value: []const u8 };

pub fn replicationKey(buf: []u8, id: Id) []const u8 {
    return std.fmt.bufPrint(buf, replication_key_prefix ++ "{s}", .{@tagName(id)}) catch unreachable;
}

pub fn idForReplicationKey(key: []const u8) ?Id {
    if (!std.mem.startsWith(u8, key, replication_key_prefix)) return null;
    return std.meta.stringToEnum(Id, key[replication_key_prefix.len..]);
}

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

test "agent loop and storage hooks reject policies that break their rules" {
    const cases = [_]struct { id: Id, source: []const u8, rule: []const u8 }{
        .{ .id = .agent_tool_output, .source = "if s.size_pct > 50 then 20 else 100", .rule = "keep_first_result" },
        .{ .id = .agent_stop_check, .source = "if s.new_hits == 0 then stop else proceed", .rule = "search_first" },
        .{ .id = .agent_model_tier, .source = "if s.spend_room_pct < 50 then 1 else 0", .rule = "in_chain" },
        .{ .id = .research_allocate_budget, .source = "if s.researchers > 2 then 50 else 100", .rule = "spend_on_last_round" },
        .{ .id = .research_verify_focus, .source = "if section.citations < 2 then skip else verify", .rule = "verify_uncited" },
        .{ .id = .storage_split_shard, .source = "if s.size_pct > 40 and s.shards_left > 0 then split else keep", .rule = "no_small_splits" },
        .{ .id = .storage_split_shard, .source = "if s.size_pct > 100 then split else keep", .rule = "shard_cap" },
        .{ .id = .storage_materialize, .source = "if s.observations >= 1 then recommend else observe", .rule = "min_evidence" },
    };
    const good = [_]struct { id: Id, source: []const u8 }{
        .{ .id = .agent_tool_output, .source = "if s.context_used_pct > 0 and s.size_pct > 50 then 40 else 100" },
        .{ .id = .agent_stop_check, .source = "if s.searches > 0 and s.round >= 2 and s.new_hits == 0 then stop else proceed" },
        .{ .id = .agent_model_tier, .source = "if s.spend_room_pct < 50 then s.chain_links - 1 else 0" },
        .{ .id = .research_allocate_budget, .source = "if s.rounds_left > 0 and s.researchers > 2 then 50 else 100" },
        .{ .id = .research_verify_focus, .source = "if not section.uncited and section.citations >= 4 and s.unresolved_markers == 0 then skip else verify" },
        .{ .id = .storage_split_shard, .source = "if s.size_pct > 80 and s.kdocs > 100 and s.shards_left > 0 then split else keep" },
        .{ .id = .storage_materialize, .source = "if s.lazy and s.progress_pct >= 50 and s.observations >= 4 then recommend else if s.progress_pct >= 100 then recommend else observe" },
    };
    for (cases) |c| {
        var diag: lang.Diagnostic = .{};
        var hook = try runtime.Hook.init(testing.allocator, definition(c.id), &diag);
        defer hook.deinit(testing.allocator);
        var p = hook.compilePolicy(testing.allocator, c.source, &diag) catch |err| {
            std.debug.print("{s}: {s}\n", .{ c.source, diag.message() });
            return err;
        };
        defer p.deinit(testing.allocator);
        const r = try hook.check(testing.allocator, &p, &.{}, .{});
        try testing.expect(r.outcome == .violated);
        try testing.expectEqualStrings(c.rule, hook.ruleName(r.outcome.violated.rule, &.{}));
    }
    for (good) |c| {
        var diag: lang.Diagnostic = .{};
        var hook = try runtime.Hook.init(testing.allocator, definition(c.id), &diag);
        defer hook.deinit(testing.allocator);
        var p = hook.compilePolicy(testing.allocator, c.source, &diag) catch |err| {
            std.debug.print("{s}: {s}\n", .{ c.source, diag.message() });
            return err;
        };
        defer p.deinit(testing.allocator);
        const r = try hook.check(testing.allocator, &p, &.{}, .{});
        if (!r.ok()) std.debug.print("{s}: {any}\n", .{ c.source, r.outcome });
        try testing.expect(r.ok());
    }
}
