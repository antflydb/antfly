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

//! `gpt generate --model <dir> <prompt>`: decoder generation through
//! `antfly inference generate` in this process (its model manager, scheduler
//! lease and load options), with the model's chat template unless `--raw`.
//! `--repeat N` runs the command N times. `--image`, `--audio` and `--video`
//! PATH attach media to the prompt.
//! `--prefill-chunk-size N` caps prompt chunks at N rows.
//! `--host-budget-mb`, `--backend-budget-mb`, `--combined-budget-mb`,
//! `--kv-budget-mb` and `--scratch-budget-mb` N set the request's memory
//! budget, as on `antfly inference generate`.
//! Speculative decoding takes `--draft-model <dir>` (`--speculative-k N`,
//! `--speculation-policy auto|force|off`, and the measurement flags
//! `--speculation-plain-first`, `--speculation-unpipelined` and
//! `--planned-rounds`), prompt-lookup speculation `--prompt-lookup`.

const std = @import("std");
const direct = @import("direct.zig");
const generation = @import("../pipelines/generation.zig");
const runtime = @import("../runtime/root.zig");
const native_generate = @import("../native_generate.zig");

/// `gpt generate`'s own flags; the rest go to `direct.Common`.
const Options = struct {
    prompt_file: ?[]const u8 = null,
    draft_model: ?[]const u8 = null,
    speculative_k: u32 = 4,
    speculation_policy: generation.SpeculationPolicy = .auto,
    speculation_plain_first: bool = false,
    speculation_unpipelined: bool = false,
    planned_rounds: bool = false,
    /// `--prompt-lookup`: prompt-lookup speculation (drafts from the
    /// prompt and output so far), with `--speculative-k` and
    /// `--speculation-policy`.
    prompt_lookup: bool = false,
    ignore_eos: bool = false,
    /// `--prefill-chunk-size N`: prompt chunks of at most N rows.
    prefill_chunk_size: ?[]const u8 = null,
    /// `--prefill-logits-f32le PATH`: the first generated token's logits.
    prefill_logits_path: ?[]const u8 = null,
    print_token_ids: bool = false,
    print_prompt_token_ids: bool = false,
    /// `--raw-prompt`: the prompt is the model's input text as given, with
    /// no chat template or message formatting.
    raw_prompt: bool = false,
    /// `--f32-activations`: native quantized projections keep F32
    /// activation rows (the reference arm for activation quantization).
    f32_activations: bool = false,
    /// `--cache-dtype NAME`: the KV cache storage type.
    cache_dtype: ?[]const u8 = null,
    /// Budget flags (`--*-budget-mb N`) with their values, in order.
    budgets: [10][]const u8 = undefined,
    budget_count: usize = 0,
    /// `--image`, `--audio` and `--video` flags with their paths, in order.
    media: [16][]const u8 = undefined,
    media_count: usize = 0,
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
            } else if (std.mem.eql(u8, arg, "--planned-rounds")) {
                result.planned_rounds = true;
            } else if (std.mem.eql(u8, arg, "--ignore-eos")) {
                result.ignore_eos = true;
            } else if (std.mem.eql(u8, arg, "--prompt-lookup")) {
                result.prompt_lookup = true;
            } else if (std.mem.eql(u8, arg, "--print-token-ids")) {
                result.print_token_ids = true;
            } else if (std.mem.eql(u8, arg, "--f32-activations")) {
                result.f32_activations = true;
            } else if (std.mem.eql(u8, arg, "--cache-dtype")) {
                i += 1;
                if (i >= args.len) return error.InvalidArguments;
                result.cache_dtype = args[i];
            } else if (std.mem.eql(u8, arg, "--print-prompt-token-ids")) {
                result.print_prompt_token_ids = true;
            } else if (std.mem.eql(u8, arg, "--raw-prompt")) {
                result.raw_prompt = true;
            } else if (std.mem.eql(u8, arg, "--image") or std.mem.eql(u8, arg, "--audio") or std.mem.eql(u8, arg, "--video")) {
                i += 1;
                if (i >= args.len) return error.MissingArgument;
                if (result.media_count + 2 > result.media.len) return error.TooManyArguments;
                result.media[result.media_count] = arg;
                result.media[result.media_count + 1] = args[i];
                result.media_count += 2;
            } else if (isBudgetFlag(arg)) {
                i += 1;
                if (i >= args.len) return error.MissingArgument;
                _ = try std.fmt.parseInt(usize, args[i], 10);
                if (result.budget_count + 2 > result.budgets.len) return error.TooManyArguments;
                result.budgets[result.budget_count] = arg;
                result.budgets[result.budget_count + 1] = args[i];
                result.budget_count += 2;
            } else if (std.mem.eql(u8, arg, "--prefill-logits-f32le")) {
                i += 1;
                if (i >= args.len) return error.MissingArgument;
                result.prefill_logits_path = args[i];
            } else if (std.mem.eql(u8, arg, "--prefill-chunk-size")) {
                i += 1;
                if (i >= args.len) return error.MissingArgument;
                _ = try std.fmt.parseInt(usize, args[i], 10);
                result.prefill_chunk_size = args[i];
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

fn isBudgetFlag(arg: []const u8) bool {
    for ([_][]const u8{ "--host-budget-mb", "--backend-budget-mb", "--combined-budget-mb", "--kv-budget-mb", "--scratch-budget-mb" }) |flag| {
        if (std.mem.eql(u8, arg, flag)) return true;
    }
    return false;
}

pub fn generate(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    const opts = try Options.parse(args.rest);
    const common = try direct.Common.parse(opts.rest[0..opts.rest_count]);
    const positional = common.positionals();
    if (positional.len != @intFromBool(opts.prompt_file == null)) {
        std.debug.print("gpt generate needs <prompt> or --prompt-file <path>\n", .{});
        return error.InvalidArguments;
    }
    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(allocator);
    var number_buffers: [2][24]u8 = undefined;
    try servedArguments(allocator, &argv, args.model, if (opts.prompt_file == null) positional[0] else null, opts, common, &number_buffers);
    // Each pass is one `antfly inference generate` run in this process: the
    // model loads through the model manager, the request takes the native
    // generate scheduler's lease and prefill chunk plan, and the session
    // carries the load options the served command gives it.
    for (0..common.repeat) |pass| {
        std.debug.print("gpt: pass={d}\n", .{pass});
        try native_generate.main(allocator, io, argv.items);
    }
}

/// The `antfly inference generate` arguments for a `gpt generate` request.
/// `--raw` drops the chat template; the timing, finish reason and token
/// count lines are always printed.
fn servedArguments(
    allocator: std.mem.Allocator,
    argv: *std.ArrayListUnmanaged([]const u8),
    model: []const u8,
    prompt: ?[]const u8,
    opts: Options,
    common: direct.Common,
    number_buffers: *[2][24]u8,
) !void {
    try argv.append(allocator, model);
    if (prompt) |text| try argv.append(allocator, text) else try argv.appendSlice(allocator, &.{ "--prompt-file", opts.prompt_file.? });
    try argv.appendSlice(allocator, &.{ "--backend", if (common.backend == .wasm) "webgpu" else @tagName(common.backend) });
    try argv.appendSlice(allocator, &.{ "--max-tokens", try std.fmt.bufPrint(&number_buffers[0], "{d}", .{common.max_tokens}) });
    try argv.appendSlice(allocator, opts.media[0..opts.media_count]);
    try argv.appendSlice(allocator, opts.budgets[0..opts.budget_count]);
    try argv.appendSlice(allocator, &.{ "--print-timing", "--print-finish-reason", "--print-token-count" });
    if (common.raw) try argv.append(allocator, "--no-chat-template");
    if (opts.raw_prompt) try argv.append(allocator, "--raw-prompt");
    if (opts.ignore_eos) try argv.append(allocator, "--ignore-eos");
    if (opts.prefill_chunk_size) |rows| try argv.appendSlice(allocator, &.{ "--prefill-chunk-size", rows });
    if (opts.prefill_logits_path) |path| try argv.appendSlice(allocator, &.{ "--prefill-logits-f32le", path });
    if (opts.print_token_ids) try argv.append(allocator, "--print-token-ids");
    if (opts.print_prompt_token_ids) try argv.append(allocator, "--print-prompt-token-ids");
    if (opts.f32_activations) try argv.append(allocator, "--native-f32-activations");
    if (opts.cache_dtype) |name| try argv.appendSlice(allocator, &.{ "--cache-dtype", name });
    if (opts.prompt_lookup) {
        try argv.append(allocator, "--prompt-lookup");
        try argv.appendSlice(allocator, &.{ "--speculative-k", try std.fmt.bufPrint(&number_buffers[1], "{d}", .{opts.speculative_k}) });
        try argv.appendSlice(allocator, &.{ "--speculation-policy", @tagName(opts.speculation_policy) });
    }
    if (opts.draft_model) |draft| {
        try argv.appendSlice(allocator, &.{ "--draft-model", draft });
        try argv.appendSlice(allocator, &.{ "--speculative-k", try std.fmt.bufPrint(&number_buffers[1], "{d}", .{opts.speculative_k}) });
        try argv.appendSlice(allocator, &.{ "--speculation-policy", @tagName(opts.speculation_policy) });
        if (opts.speculation_plain_first) try argv.append(allocator, "--speculation-plain-first");
        if (opts.speculation_unpipelined) try argv.append(allocator, "--speculation-unpipelined");
        if (opts.planned_rounds) try argv.append(allocator, "--planned-rounds");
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

test "gpt generate runs the served generate command with its flags mapped" {
    try built_architectures.skipUnless(.gpt);
    const opts = try Options.parse(&.{ "--raw", "--max-tokens", "8", "--backend", "cuda", "--draft-model", "d", "--speculative-k", "3", "--speculation-policy", "force", "--ignore-eos", "hi" });
    const common = try direct.Common.parse(opts.rest[0..opts.rest_count]);
    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(std.testing.allocator);
    var buffers: [2][24]u8 = undefined;
    try servedArguments(std.testing.allocator, &argv, "m", common.positionals()[0], opts, common, &buffers);
    const expected = [_][]const u8{ "m", "hi", "--backend", "cuda", "--max-tokens", "8", "--print-timing", "--print-finish-reason", "--print-token-count", "--no-chat-template", "--ignore-eos", "--draft-model", "d", "--speculative-k", "3", "--speculation-policy", "force" };
    try std.testing.expectEqual(expected.len, argv.items.len);
    for (expected, argv.items) |want, got| try std.testing.expectEqualStrings(want, got);
}

const built_architectures = @import("../architectures/built.zig");
