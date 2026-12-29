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

//! `gpt generate --model <dir> <prompt>`: decoder generation through the
//! architecture session, with the model's chat template unless `--raw`.
//! Speculative decoding takes `--draft-model <dir>` (`--speculative-k N`,
//! `--speculation-policy auto|force|off`, and the measurement flags
//! `--speculation-plain-first` and `--speculation-unpipelined`).

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const generation = @import("../pipelines/generation.zig");
const runtime = @import("../runtime/root.zig");
const native_generate = @import("../native_generate.zig");
const graph_mod = @import("../graph/root.zig");

/// `gpt generate`'s own flags; the rest go to `direct.Common`.
const Options = struct {
    prompt_file: ?[]const u8 = null,
    draft_model: ?[]const u8 = null,
    speculative_k: u32 = 4,
    speculation_policy: generation.SpeculationPolicy = .auto,
    speculation_plain_first: bool = false,
    speculation_unpipelined: bool = false,
    ignore_eos: bool = false,
    print_token_ids: bool = false,
    /// The arguments left for `direct.Common`.
    rest: [64][]const u8 = undefined,
    rest_count: usize = 0,

    fn parse(args: []const []const u8) !Options {
        var result: Options = .{};
        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            const arg = args[i];
            if (std.mem.eql(u8, arg, "--speculation-plain-first")) {
                result.speculation_plain_first = true;
            } else if (std.mem.eql(u8, arg, "--speculation-unpipelined")) {
                result.speculation_unpipelined = true;
            } else if (std.mem.eql(u8, arg, "--ignore-eos")) {
                result.ignore_eos = true;
            } else if (std.mem.eql(u8, arg, "--print-token-ids")) {
                result.print_token_ids = true;
            } else if (std.mem.eql(u8, arg, "--prompt-file") or std.mem.eql(u8, arg, "--draft-model") or
                std.mem.eql(u8, arg, "--speculative-k") or std.mem.eql(u8, arg, "--speculation-policy"))
            {
                i += 1;
                if (i >= args.len) return error.MissingArgument;
                const value = args[i];
                if (std.mem.eql(u8, arg, "--prompt-file")) {
                    result.prompt_file = value;
                } else if (std.mem.eql(u8, arg, "--draft-model")) {
                    result.draft_model = value;
                } else if (std.mem.eql(u8, arg, "--speculative-k")) {
                    result.speculative_k = try std.fmt.parseInt(u32, value, 10);
                    if (result.speculative_k == 0 or result.speculative_k > runtime.tier.memory.generation_max_speculative_k) return error.InvalidSpeculativeK;
                } else {
                    result.speculation_policy = generation.parseSpeculationPolicy(value) orelse return error.InvalidArguments;
                }
            } else {
                if (result.rest_count == result.rest.len) return error.TooManyArguments;
                result.rest[result.rest_count] = arg;
                result.rest_count += 1;
            }
        }
        return result;
    }
};

pub fn generate(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    const opts = try Options.parse(args.rest);
    var common = try direct.Common.parse(opts.rest[0..opts.rest_count]);
    const positional = common.positionals();
    if (positional.len != @intFromBool(opts.prompt_file == null)) {
        std.debug.print("gpt generate needs <prompt> or --prompt-file <path>\n", .{});
        return error.InvalidArguments;
    }
    const file_prompt = if (opts.prompt_file) |path| try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(16 * 1024 * 1024)) else null;
    defer if (file_prompt) |bytes| allocator.free(bytes);
    const prompt = file_prompt orelse positional[0];
    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    const config = session_factory.getGptConfig(model.session) orelse return error.MissingDecoderConfig;
    const kind: runtime.kv.pool.BackendKind = switch (model.session.backend()) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        else => return error.UnsupportedBackend,
    };
    const man = &model.manifest;
    var template: ?generation.ChatTemplate = if (common.raw) null else if (man.chat_template) |source|
        try generation.ChatTemplate.init(allocator, source, man.bos_token, man.eos_token, man.unk_token, man.pad_token)
    else
        null;
    defer if (template) |*value| value.deinit();

    // The run budget `antfly inference generate` admits a request under
    // (the automatic limits for the backend class, resolved for the session):
    // a backend made without one sizes its scratch with no bound.
    const budget_class: runtime.tier.memory.BackendClass = if (kind == .native) .cpu else .gpu;
    const limits = try session_factory.resolveBudgetLimitsForSessions(&.{model.session}, runtime.tier.memory.defaultLimitsForBackend(budget_class), .{});
    var run_budget = runtime.tier.memory.RunBudget.init(limits);
    var cb = try session_factory.getComputeBackendWithBudget(model.session, allocator, &run_budget);
    defer cb.deinit();
    cb.execution_control = .{ .native_call_policy = .in_process, .io = io };
    var kv = runtime.kv.manager.KvManager.init(allocator);
    defer kv.deinit();
    const kv_dtype = session_factory.recommendedKvDTypeForSession(model.session, kind);
    // The route, decoder-runtime prewarm, KV pool and storage `antfly
    // inference generate` decodes with (native_generate.GenerationRoute):
    // on Metal the prepared whole-model runtime with its weight slots bound,
    // planned steps reading the sequence's paged KV through the storage.
    const route = native_generate.GenerationRoute.select(model.session, config, .{ .backend = switch (kind) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
    } });
    route.prewarm(allocator, model.session, config, args.model, .{});
    var graph_cache = graph_mod.cache.GraphCache.init(allocator);
    defer graph_cache.deinit();
    const pool_config = route.poolPlan(kind, kv_dtype, &config);
    const pool = try kv.addPool(pool_config);
    var kv_storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(allocator, pool_config);
    defer kv_storage.deinit();

    // The drafter: its own session on the same backend, and a KV pool where
    // it keeps one (a Gemma 4 assistant reads the target's).
    const speculating = opts.draft_model != null and opts.speculation_policy != .off;
    const draft = if (speculating) try direct.Model.open(allocator, io, opts.draft_model.?, common.backend) else null;
    defer if (draft) |loaded| loaded.deinit();
    const draft_config: ?@TypeOf(config) = if (draft) |loaded| session_factory.getGptConfig(loaded.session) orelse return error.MissingDecoderConfig else null;
    var draft_cb: ?@TypeOf(cb) = if (draft) |loaded| try session_factory.getComputeBackendWithBudget(loaded.session, allocator, &run_budget) else null;
    defer if (draft_cb) |*backend| backend.deinit();
    if (draft_cb) |*backend| backend.execution_control = .{ .native_call_policy = .in_process, .io = io };
    var draft_kv = runtime.kv.manager.KvManager.init(allocator);
    defer draft_kv.deinit();
    const draft_pool: ?@TypeOf(pool) = if (draft_config) |draft_cfg| blk: {
        const draft_dtype = session_factory.recommendedKvDTypeForSession(draft.?.session, kind);
        break :blk try draft_kv.addPool(route.poolPlan(kind, draft_dtype, &draft_cfg));
    } else null;
    var gen_config = generation.GenerationConfig{
        .max_tokens = @intCast(common.max_tokens),
        .draft_model = if (speculating) opts.draft_model else null,
        .speculative_k = opts.speculative_k,
        .speculation_requested = speculating,
        .speculation_policy = opts.speculation_policy,
        .speculation_plain_first = opts.speculation_plain_first,
        .speculation_unpipelined = opts.speculation_unpipelined,
        .ignore_eos = opts.ignore_eos,
    };
    gen_config.planned_speculation = generation.plannedSpeculationRequested(switch (kind) {
        .cuda => .cuda,
        .metal => .metal,
        .native => .native,
    }, config, draft_config, gen_config);
    std.debug.print("gpt: backend={s} load_ms={d:.1}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms });
    const messages = [_]generation.Message{.{ .role = "user", .content = prompt }};
    for (0..common.repeat) |pass| {
        var state = generation.NativeDecodeState.initPaged(allocator, &kv, pool, null);
        state.kv_storage = &kv_storage;
        defer state.deinit();
        var draft_state: ?generation.NativeDecodeState = if (draft_pool) |id| generation.NativeDecodeState.initPaged(allocator, &draft_kv, id, null) else null;
        defer if (draft_state) |*value| value.deinit();
        var pipeline = generation.NativeGenerationPipeline{
            .allocator = allocator,
            .io = io,
            .cb = cb,
            .session = model.session,
            .gpt_config = config,
            .kv_dtype = kv_dtype,
            .tokenizer = model.tokenizer(),
            .add_bos_token = man.add_bos_token,
            .bos_token = man.bos_token,
            .chat_template = if (template) |*value| value else null,
            .model_dir = args.model,
            .decode_state = &state,
            .execution_control = cb.execution_control,
            .graph_cache = if (route.graph_mode) &graph_cache else null,
            .compiled_partition_backend = route.explicit_partition_backend,
            .compiled_attachment_target = route.compiled_attachment_target,
            .return_raw_token_ids = opts.print_token_ids,
            .draft_cb = draft_cb,
            .draft_diagnostics_binding = if (draft) |loaded| loaded.session.invocation_diagnostics else null,
            .draft_gpt_config = draft_config,
            .draft_decode_state = if (draft_state) |*value| value else null,
        };
        defer pipeline.deinit();
        const started = std.Io.Clock.awake.now(io);
        var result = try pipeline.generate(&messages, gen_config);
        defer result.deinit();
        const ms = direct.elapsedMs(io, started);
        const timing = result.timing_ms orelse generation.GenerationTimingMs{};
        const decode_tokens = @max(result.tokens_used, 1) - 1;
        std.debug.print("gpt: pass={d} total_ms={d:.1} prompt_tokens={d} tokens={d} prefill_ms={d} decode_ms={d} decode_tok_s={d:.2} finish={s}\n", .{
            pass,
            ms,
            result.prompt_tokens,
            result.tokens_used,
            timing.prefill,
            timing.decode,
            if (timing.decode == 0) 0 else @as(f64, @floatFromInt(decode_tokens)) * 1000.0 / @as(f64, @floatFromInt(timing.decode)),
            result.finish_reason,
        });
        if (pass == 0) std.debug.print("text: {s}\n", .{result.text});
        if (pass == 0 and opts.print_token_ids) if (result.token_ids) |ids| {
            std.debug.print("token_ids:", .{});
            for (ids) |id| std.debug.print(" {d}", .{id});
            std.debug.print("\n", .{});
        };
        if (result.speculative) |stats| std.debug.print("speculative: pass={d} rounds={d} drafted={d} matched={d} accepted={d} planned_plain={d} planned_pipeline={d}/{d} acceptance_permille={d}\n", .{
            pass,
            stats.rounds,
            stats.drafted_tokens,
            stats.matched_draft_tokens,
            stats.accepted_tokens,
            stats.planned_plain_tokens,
            stats.planned_pipeline_hits,
            stats.planned_pipeline_hits + stats.planned_pipeline_misses,
            stats.acceptancePermille(),
        });
    }
}

test "gpt generate's own flags leave the session flags to direct.Common" {
    try built_architectures.skipUnless(.gpt);
    const opts = try Options.parse(&.{ "--prompt-file", "p.txt", "--max-tokens", "8", "--draft-model", "d", "--speculative-k", "3", "--speculation-unpipelined", "--ignore-eos" });
    try std.testing.expectEqualStrings("p.txt", opts.prompt_file.?);
    try std.testing.expectEqualStrings("d", opts.draft_model.?);
    try std.testing.expectEqual(@as(u32, 3), opts.speculative_k);
    try std.testing.expect(opts.speculation_unpipelined and opts.ignore_eos and !opts.speculation_plain_first);
    try std.testing.expectEqual(@as(usize, 2), opts.rest_count);
}

const built_architectures = @import("../architectures/built.zig");
