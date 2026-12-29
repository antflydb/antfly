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

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const generation = @import("../pipelines/generation.zig");
const runtime = @import("../runtime/root.zig");
const native_generate = @import("../native_generate.zig");
const graph_mod = @import("../graph/root.zig");

pub fn generate(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var common = try direct.Common.parse(args.rest);
    const positional = common.positionals();
    if (positional.len != 1) {
        std.debug.print("gpt generate needs <prompt>\n", .{});
        return error.InvalidArguments;
    }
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
    std.debug.print("gpt: backend={s} load_ms={d:.1}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms });
    const messages = [_]generation.Message{.{ .role = "user", .content = positional[0] }};
    for (0..common.repeat) |pass| {
        var state = generation.NativeDecodeState.initPaged(allocator, &kv, pool, null);
        state.kv_storage = &kv_storage;
        defer state.deinit();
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
        };
        defer pipeline.deinit();
        const started = std.Io.Clock.awake.now(io);
        var result = try pipeline.generate(&messages, .{ .max_tokens = @intCast(common.max_tokens) });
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
    }
}
