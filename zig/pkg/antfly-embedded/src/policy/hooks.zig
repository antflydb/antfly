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
        .canary = true,
        .scopes = .{ .agent = true },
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
        .canary = true,
        .scopes = .{ .agent = true },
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
        .canary = true,
        .scopes = .{ .agent = true },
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
        .canary = true,
        .scopes = .{ .agent = true },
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
        .canary = true,
        .scopes = .{ .agent = true },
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
        .canary = true,
        .scopes = .{ .agent = true },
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
        .canary = true,
        .scopes = .{ .agent = true },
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
/// split once the shard is over `max_shard_size_bytes`. An active policy
/// decides; without one the reconciler does. Only the metadata leader's
/// reconciler evaluates it.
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
        .scopes = .{ .table = true },
        .description = "Whether the shard reconciler splits a shard that passed its safety checks.",
        .schema = &T.schema,
        .default_policy = "if s.size_pct > 100 and s.shards_left > 0 then split else keep",
        .automatic_promotion = false,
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
/// observation threshold. An active policy decides when a shape that is still
/// observed becomes recommended; without one the adaptive policy does.
///
/// Reported through `observer.zig` after each persisted observation (see
/// `adaptive.materializeHookInput`), from whichever process hosts the index.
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
        .description = "Whether an observed algebraic query shape is recommended for materialization. Evaluated by each node that hosts the algebraic index, so counters are per node.",
        .schema = &T.schema,
        .default_policy = "if s.progress_pct >= 100 then recommend else observe",
        .automatic_promotion = false,
        .sample_every = 4,
        .rules = &.{.{
            .name = "min_evidence",
            .source = "s.progress_pct < 50 => out == observe",
            .description = "Recommend no earlier than half the configured observation threshold.",
        }},
    };
};

pub const MergeAction = enum { keep, merge };

/// `storage.merge_shards`: evaluated by the leader's shard reconciler for each
/// adjacent pair of shards that passed every safety check (fresh stats,
/// healthy placement, age, compatible identity namespaces). The default
/// mirrors the reconciler: merge when either shard is under the minimum size
/// and the result stays under the maximum. An active policy decides; the
/// reconciler still never merges into a shard at or over the maximum.
pub const MergeShards = struct {
    pub const Input = struct {
        /// The smaller shard as a percentage of the minimum shard size: at
        /// most 99 when under the minimum, at least 100 otherwise.
        small_pct: u32,
        /// The merged size as a percentage of the maximum shard size: at
        /// least 100 when at or over the maximum, at most 99 otherwise.
        combined_pct: u32,
        /// Documents in both shards, in thousands.
        kdocs: u32,

        pub const ranges = .{
            .small_pct = .{ 0, pct_cap },
            .combined_pct = .{ 0, pct_cap },
            .kdocs = .{ 0, 1_000_000 },
        };
    };
    pub const T = Typed(Input, MergeAction, .{ 0, 0 });
    pub const definition: Definition = .{
        .name = "storage.merge_shards",
        .scopes = .{ .table = true },
        .description = "Whether the shard reconciler merges two adjacent shards that passed its safety checks.",
        .schema = &T.schema,
        .default_policy = "if s.small_pct < 100 and s.combined_pct < 100 then merge else keep",
        .automatic_promotion = false,
        .rules = &.{.{
            .name = "no_oversized_merges",
            .source = "s.combined_pct >= 100 => out == keep",
            .description = "Never merge into a shard at or over the maximum size.",
        }},
    };
};

pub const CompactAction = enum { wait, compact };

/// `storage.l0_compaction`: evaluated once per LSM maintenance step. The
/// default mirrors the level-0 part of the maintenance score: compact over
/// the hard limit, over the leveled limit, or over the soft limit when a
/// leveled limit or a tier is due. Shadow only: the compaction planner picks
/// work from its own limits, not from this score, so a decision here could
/// not steer compaction.
pub const L0Compaction = struct {
    pub const Input = struct {
        /// Level-0 runs.
        l0_runs: u32,
        /// Runs over the soft limit, over the hard limit (0 when there is
        /// none) and over the leveled limit (0 when there is none).
        over_soft: u32,
        over_hard: u32,
        over_leveled: u32,
        /// A leveled level-0 limit applies.
        leveled: bool,
        /// A tiered level-0 compaction is due.
        tier_due: bool,

        pub const ranges = .{
            .l0_runs = .{ 0, 4096 },
            .over_soft = .{ 0, 4096 },
            .over_hard = .{ 0, 4096 },
            .over_leveled = .{ 0, 4096 },
        };
    };
    pub const T = Typed(Input, CompactAction, .{ 0, 0 });

    /// `hard_limit` 0 means none; `leveled_limit` null means none.
    pub fn input(l0_runs: usize, soft_limit: usize, hard_limit: usize, leveled_limit: ?usize, tier_due: bool) Input {
        return .{
            .l0_runs = runs(l0_runs),
            .over_soft = runs(l0_runs -| soft_limit),
            .over_hard = if (hard_limit == 0) 0 else runs(l0_runs -| hard_limit),
            .over_leveled = if (leveled_limit) |limit| runs(l0_runs -| limit) else 0,
            .leveled = leveled_limit != null,
            .tier_due = tier_due,
        };
    }

    fn runs(n: usize) u32 {
        return @intCast(@min(n, 4096));
    }

    pub const definition: Definition = .{
        .name = "storage.l0_compaction",
        .description = "Whether an LSM maintenance step treats level 0 as due for compaction. Shadow only.",
        .schema = &T.schema,
        .default_policy = "if s.over_hard > 0 or s.over_leveled > 0 or (s.over_soft > 0 and (s.leveled or s.tier_due)) then compact else wait",
        .shadow_only = true,
        .automatic_promotion = false,
        .rules = &.{.{
            .name = "hard_limit",
            .source = "s.over_hard > 0 => out == compact",
            .description = "Always compact over the hard level-0 limit.",
        }},
    };
};

/// `storage.hbc_search_width`: evaluated for each approximate HBC dense
/// search. Output is the beam width as a percentage of the width the search
/// uses (25-400). The default keeps it. An active policy, or a canary, sets
/// the width; each search is an experiment unit that reports its latency and
/// the distance of its k-th result.
pub const HbcSearchWidth = struct {
    pub const Input = struct {
        /// The width the search uses (the request's, else the index's).
        width: u32,
        /// The request set the width explicitly.
        explicit: bool,
        k: u32,
        /// Active vectors, in thousands.
        kvectors: u32,
        /// The search has an id, prefix or distance filter.
        filtered: bool,

        pub const ranges = .{
            .width = .{ 1, 65_535 },
            .k = .{ 1, 100_000 },
            .kvectors = .{ 0, 1_000_000 },
        };
    };
    pub const T = Typed(Input, i64, .{ 25, 400 });

    /// The input for one HBC search request (`SearchRequest` or anything
    /// with its fields), given the index's configured width and its
    /// published vector count. A search is filtered when anything besides
    /// the query restricts its candidates.
    pub fn fromRequest(req: anytype, default_width: u64, active_vectors: u64) Input {
        const filtered = req.filter_prefix.len != 0 or req.filter_ids.len != 0 or req.exclude_ids.len != 0 or
            req.distance_over != null or req.distance_under != null or req.key_predicate != null;
        return input(
            req.search_width orelse default_width,
            req.search_width != null or req.search_effort != null,
            req.k,
            active_vectors,
            filtered,
        );
    }

    pub fn input(width: u64, explicit: bool, k: u64, active_vectors: u64, filtered: bool) Input {
        return .{
            .width = @intCast(std.math.clamp(width, 1, 65_535)),
            .explicit = explicit,
            .k = @intCast(std.math.clamp(k, 1, 100_000)),
            .kvectors = @intCast(@min(active_vectors / 1000, 1_000_000)),
            .filtered = filtered,
        };
    }

    pub const definition: Definition = .{
        .name = "storage.hbc_search_width",
        .description = "Beam width for an approximate HBC dense search, as a percentage of the width it uses (25-400).",
        .schema = &T.schema,
        .default_policy = "100",
        .automatic_promotion = false,
        .canary = true,
        .sample_every = 16,
        .rules = &.{
            .{
                .name = "respect_explicit_width",
                .source = "s.explicit => out == 100",
                .description = "Keep a width the request set.",
            },
            .{
                .name = "filtered_no_narrowing",
                .source = "s.filtered => out >= 100",
                .description = "Never narrow a filtered search: filters already discard candidates.",
            },
        },
    };
};

pub const LakeAction = enum { run, skip };

/// `storage.lake_maintenance`: evaluated when the lake maintenance scheduler
/// is about to plan a stage (0 compact, 1 WAL GC, 2 vacuum). `skip` would wait
/// another interval. The default runs. An active policy decides.
pub const LakeMaintenance = struct {
    pub const Input = struct {
        stage: u32,
        /// Time past the scheduled start as a percentage of the interval.
        overdue_pct: u32,
        /// Consecutive failures of the current request.
        failures: u32,
        /// The configured interval, in hours.
        interval_hours: u32,

        pub const ranges = .{
            .stage = .{ 0, 2 },
            .overdue_pct = .{ 0, pct_cap },
            .failures = .{ 0, 64 },
            .interval_hours = .{ 0, 720 },
        };
    };
    pub const T = Typed(Input, LakeAction, .{ 0, 0 });

    /// Times in milliseconds; `scheduled_ms` is when the stage became due.
    pub fn input(stage: u8, now_ms: u64, scheduled_ms: u64, interval_ms: u64, failures: u32) Input {
        const overdue: u64 = @intCast(@min(std.math.mulWide(u64, now_ms -| scheduled_ms, 100) / @max(interval_ms, 1), pct_cap));
        return .{
            .stage = @min(stage, 2),
            .overdue_pct = @intCast(overdue),
            .failures = @min(failures, 64),
            .interval_hours = @intCast(@min(interval_ms / std.time.ms_per_hour, 720)),
        };
    }

    pub const definition: Definition = .{
        .name = "storage.lake_maintenance",
        .scopes = .{ .table = true },
        .description = "Whether scheduled lake maintenance runs a stage now.",
        .schema = &T.schema,
        .default_policy = "run",
        .automatic_promotion = false,
        .rules = &.{.{
            .name = "no_starvation",
            .source = "s.overdue_pct >= 100 => out == run",
            .description = "Never skip maintenance a full interval past due.",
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
    storage_merge_shards,
    storage_l0_compaction,
    storage_hbc_search_width,
    storage_lake_maintenance,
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
        .storage_merge_shards => MergeShards.definition,
        .storage_l0_compaction => L0Compaction.definition,
        .storage_hbc_search_width => HbcSearchWidth.definition,
        .storage_lake_maintenance => LakeMaintenance.definition,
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

test "storage hook inputs clamp to their schema ranges" {
    const l0 = L0Compaction.input(13, 8, 0, 4, true);
    try testing.expectEqual(@as(u32, 5), l0.over_soft);
    try testing.expectEqual(@as(u32, 0), l0.over_hard);
    try testing.expectEqual(@as(u32, 9), l0.over_leveled);
    try testing.expect(l0.leveled and l0.tier_due);
    try testing.expectEqual(@as(u32, 4096), L0Compaction.input(1 << 40, 0, 1, null, false).over_hard);
    const width = HbcSearchWidth.input(0, false, 0, 12_345_678, true);
    try testing.expectEqual(@as(u32, 1), width.width);
    try testing.expectEqual(@as(u32, 1), width.k);
    try testing.expectEqual(@as(u32, 12_345), width.kvectors);
    const lake = LakeMaintenance.input(1, 90 * std.time.ms_per_min, 0, std.time.ms_per_hour, 3);
    try testing.expectEqual(@as(u32, 150), lake.overdue_pct);
    try testing.expectEqual(@as(u32, 1), lake.interval_hours);
    try testing.expectEqual(@as(u32, pct_cap), LakeMaintenance.input(0, std.math.maxInt(u64), 0, 1, 0).overdue_pct);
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
        .{ .id = .storage_merge_shards, .source = "if s.small_pct < 50 then merge else keep", .rule = "no_oversized_merges" },
        .{ .id = .storage_l0_compaction, .source = "if s.over_soft > 4 then compact else wait", .rule = "hard_limit" },
        .{ .id = .storage_hbc_search_width, .source = "if s.k <= 10 and not s.filtered then 50 else 100", .rule = "respect_explicit_width" },
        .{ .id = .storage_hbc_search_width, .source = "if s.explicit then 100 else if s.kvectors > 1000 then 75 else 100", .rule = "filtered_no_narrowing" },
        .{ .id = .storage_lake_maintenance, .source = "if s.failures > 2 then skip else run", .rule = "no_starvation" },
    };
    const good = [_]struct { id: Id, source: []const u8 }{
        .{ .id = .agent_tool_output, .source = "if s.context_used_pct > 0 and s.size_pct > 50 then 40 else 100" },
        .{ .id = .agent_stop_check, .source = "if s.searches > 0 and s.round >= 2 and s.new_hits == 0 then stop else proceed" },
        .{ .id = .agent_model_tier, .source = "if s.spend_room_pct < 50 then s.chain_links - 1 else 0" },
        .{ .id = .research_allocate_budget, .source = "if s.rounds_left > 0 and s.researchers > 2 then 50 else 100" },
        .{ .id = .research_verify_focus, .source = "if not section.uncited and section.citations >= 4 and s.unresolved_markers == 0 then skip else verify" },
        .{ .id = .storage_split_shard, .source = "if s.size_pct > 80 and s.kdocs > 100 and s.shards_left > 0 then split else keep" },
        .{ .id = .storage_materialize, .source = "if s.lazy and s.progress_pct >= 50 and s.observations >= 4 then recommend else if s.progress_pct >= 100 then recommend else observe" },
        .{ .id = .storage_merge_shards, .source = "if s.small_pct < 50 and s.combined_pct < 80 then merge else keep" },
        .{ .id = .storage_l0_compaction, .source = "if s.over_hard > 0 or s.over_soft > 2 then compact else wait" },
        .{ .id = .storage_hbc_search_width, .source = "if s.explicit or s.filtered then 100 else if s.kvectors > 1000 and s.k <= 10 then 75 else 100" },
        .{ .id = .storage_lake_maintenance, .source = "if s.failures > 2 and s.overdue_pct < 100 then skip else run" },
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

test "hbc search width input from a request" {
    const Req = struct {
        k: usize = 10,
        search_width: ?usize = null,
        search_effort: ?f32 = null,
        filter_prefix: []const u8 = "",
        filter_ids: []const u64 = &.{},
        exclude_ids: []const u64 = &.{},
        distance_over: ?f32 = null,
        distance_under: ?f32 = null,
        key_predicate: ?*const anyopaque = null,
    };
    const plain = HbcSearchWidth.fromRequest(Req{}, 64, 250_000);
    try std.testing.expectEqual(@as(u32, 64), plain.width);
    try std.testing.expect(!plain.explicit and !plain.filtered);
    try std.testing.expectEqual(@as(u32, 10), plain.k);
    try std.testing.expectEqual(@as(u32, 250), plain.kvectors);

    const explicit = HbcSearchWidth.fromRequest(Req{ .search_width = 200 }, 64, 0);
    try std.testing.expectEqual(@as(u32, 200), explicit.width);
    try std.testing.expect(explicit.explicit);
    try std.testing.expect(HbcSearchWidth.fromRequest(Req{ .search_effort = 0.5 }, 64, 0).explicit);

    inline for (.{ Req{ .filter_prefix = "a" }, Req{ .filter_ids = &.{1} }, Req{ .exclude_ids = &.{2} }, Req{ .distance_over = 0.1 }, Req{ .distance_under = 0.9 }, Req{ .key_predicate = @ptrFromInt(8) } }) |req| {
        try std.testing.expect(HbcSearchWidth.fromRequest(req, 64, 0).filtered);
    }
    // A filtered search is one the built-in rule never lets a policy narrow.
    const T = HbcSearchWidth.T;
    const encoded = T.encode(HbcSearchWidth.fromRequest(Req{ .filter_prefix = "a" }, 64, 0));
    try std.testing.expectEqual(@as(i64, 1), encoded[T.field_count - 1]);
}
