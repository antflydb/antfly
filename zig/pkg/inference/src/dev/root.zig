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

//! Development CLI: `antfly-inference-dev <architecture> <subcommand> --model <dir> ...`.
//!
//! Architectures are the families in `architectures/built.zig`; the model is a
//! flag. Subcommands share names across architectures where they apply
//! (generate, check-rows, extract, transcribe, ...). Every subcommand opens the
//! architecture's session directly, never through the server's model manager
//! or loaded runtime, so `-Ddev-architectures=<families>` builds only those
//! families; `gpt generate` is the exception and runs `antfly inference
//! generate` in-process. None of this is reachable from the `antfly` CLI or the serving
//! library: only antfly-inference-dev's main dispatches here.

const std = @import("std");
const builtin = @import("builtin");
const built = @import("../architectures/built.zig");
const direct = @import("direct.zig");

pub const Family = built.Family;
/// False in a `-Ddev-architectures` build: only architecture subcommands exist.
pub const all_architectures = built.all;

const Run = *const fn (std.mem.Allocator, std.Io, direct.Args) anyerror!void;
const Subcommand = struct { name: []const u8, summary: []const u8, run: Run };

fn forward(comptime cli: type, comptime inject: []const []const u8) Run {
    return struct {
        fn run(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
            // The ops tools take the model directory first, then their own flags.
            var argv: std.ArrayListUnmanaged([]const u8) = .empty;
            defer argv.deinit(allocator);
            try argv.append(allocator, args.model);
            try argv.appendSlice(allocator, args.rest);
            try argv.appendSlice(allocator, inject);
            try cli.main(allocator, io, argv.items);
        }
    }.run;
}

fn checkRows(comptime cli: type) Run {
    return struct {
        fn run(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
            // `check-rows --model M <prompt> <rows> [flags]`.
            if (args.rest.len < 2) return usageError("check-rows needs <prompt> <rows>");
            var argv: std.ArrayListUnmanaged([]const u8) = .empty;
            defer argv.deinit(allocator);
            try argv.appendSlice(allocator, &.{ args.model, args.rest[0], "--check-rows", args.rest[1] });
            try argv.appendSlice(allocator, args.rest[2..]);
            try cli.main(allocator, io, argv.items);
        }
    }.run;
}

fn subcommands(comptime family: Family) []const Subcommand {
    return switch (family) {
        .inkling2 => &.{
            .{ .name = "generate", .summary = "<prompt> [--backend metal|cuda] [--max-tokens N] [--plan] [--dspark] [--image PATH]... [--repeat N] [--check-ops N]: ops-path greedy decode", .run = forward(@import("../native_inkling2_ops.zig"), &.{}) },
            .{ .name = "check-rows", .summary = "<prompt> <rows> [flags]: compare a multi-row step with row-by-row steps", .run = checkRows(@import("../native_inkling2_ops.zig")) },
        },
        .qwen4 => &.{
            .{ .name = "generate", .summary = "<prompt> [--backend native|metal|cuda] [--max-tokens N] [--prefill-chunk N] [--image PATH]: ops-path decode with load/prefill/decode timing", .run = forward(@import("../native_qwen4_ops.zig"), &.{}) },
        },
        .diffusion_gemma => &.{
            .{ .name = "generate", .summary = "<prompt | @file> [--backend cuda] [--seed N] [--repeat N] [--full-generate] [--max-tokens N]: planned prefill and refinement timing, or the full block loop", .run = forward(@import("../native_diffusiongemma_ops.zig"), &.{}) },
        },
        .gpt => &.{
            .{ .name = "train-gemmarilla-span", .summary = "<train.jsonl> <calibration.jsonl> <output-dir> --encoder DIR [--full-head] [--top-k K] [--neural-reranker] [--rank-epochs N] [--rank-lr F] [--epochs N] [--lr F]: CUDA span tuning, candidate reranking and verifier fitting (--model HEAD)", .run = @import("gemmarilla_span.zig").tune },
            .{ .name = "train-gemmarilla-verifier", .summary = "<train.jsonl> <calibration.jsonl> <output-dir> --encoder DIR [--min-support P]: fit contextual CUDA verifier (--model RANKED_HEAD)", .run = @import("gemmarilla_span.zig").tuneVerifier },
            .{ .name = "eval-gemmarilla-span", .summary = "<train.jsonl> <calibration.jsonl> <heldout.jsonl> --encoder DIR [--verified] [--top-k K] [--warmup N]: CUDA extraction, oracle recall and abstention (--model HEAD)", .run = @import("gemmarilla_span.zig").evaluate },
            .{ .name = "eval-gemmarilla", .summary = "<train.jsonl> <heldout.jsonl> [--projection FILE] [--full-reader FILE] [--control-reader FILE] [--decoder DIR] [--max-tokens N] [--counterfactuals] [--span-head DIR --encoder DIR --prompts FILE --task NAME]: paired CUDA reader evaluation (--model reader.safetensors)", .run = @import("gemmarilla_eval.zig").evaluate },
            .{ .name = "train-gemmarilla", .summary = "<examples.jsonl> <output> [--epochs N] [--lr F] [--decoder DIR] [--resume FILE] [--full-reader] [--counterfactual-weight F]: CUDA reader tuning (--model reader.safetensors)", .run = @import("gemmarilla.zig").train },
            .{ .name = "generate", .summary = "<prompt> | --prompt-file PATH [--image|--audio|--video PATH]... [--backend native|metal|cuda] [--max-tokens N] [--raw] [--raw-prompt] [--repeat N] [--ignore-eos] [--print-token-ids] [--print-prompt-token-ids] [--prefill-logits-f32le PATH] [--draft-model DIR [--speculative-k N] [--speculation-policy auto|force|off] [--speculation-plain-first] [--speculation-unpipelined]]: decode through antfly inference generate in this process", .run = @import("gpt.zig").generate },
            .{ .name = "rerank", .summary = "--input <file.json> [--batch B] [--repeat N] [--vary] [--eager|--compare] [--backend native|metal|cuda]: one query (--input repeats) against N documents through a Qwen3 generative reranker", .run = @import("gpt_rerank.zig").rerank },
            .{ .name = "pack", .summary = "[--output DIR] [--shards 1..8] [--verify]: create or verify a pre-sharded Gemma 4 A4B CUDA expert pack", .run = forward(@import("../native_a4b_pack.zig"), &.{}) },
            .{ .name = "attention-match-fit", .summary = "[--backend host|cuda] <fixture>...: fit dumped attention-matching heads with one FP64 backend and write <fixture>.<backend>.fit (--model is unused)", .run = @import("attention_match_fit.zig").run },
            .{ .name = "mtp-pair", .summary = "<draft-model-dir>: GGUF coverage of both models and the Gemma 4 MTP target/assistant compatibility verdict", .run = mtpPair },
            .{ .name = "vision", .summary = "--image PATH [--mmproj PATH] [--max-tokens N] [--evidence] [--repeat N] [--backend native|metal|cuda]: the Qwen3-VL vision tower on one image, timed, with row hashes", .run = @import("gpt_vision.zig").vision },
            .{ .name = "gemma4-vision", .summary = "--mmproj PATH --image PATH [--batch N] [--max-tokens N] [--tower source|sandwich] [--repeat N] [--backend native|metal|cuda]: the Gemma 4 vision tower on N copies of one image, timed, with row hashes", .run = @import("gemma4_vision.zig").vision },
        },
        .gliner => &.{
            .{ .name = "extract", .summary = "<text> <label>... | --request <file.json> [--unqualified] [--backend native|metal|cuda] [--repeat N]: span extraction, or one extraction v2 request on a GLiNER2.5 boundary model", .run = @import("gliner.zig").extract },
        },
        .embedding_gemma2 => &.{
            .{ .name = "embed", .summary = "[<text>] [--tokens N] [--batch B] [--uniform] [--dimensions D] [--eager] [--compare] [--image PATH] [--repeat N] [--backend native|metal|cuda]: pooled text embeddings, planned or eager, or one image's", .run = @import("embedding_gemma2.zig").embed },
        },
        .whisper => &.{
            .{ .name = "transcribe", .summary = "<audio> [--backend native|metal|cuda] [--language CODE] [--repeat N]: transcription through the architecture session", .run = @import("whisper.zig").transcribe },
        },
        .parakeet => &.{
            .{ .name = "transcribe", .summary = "<audio> [flags]: Parakeet transcription", .run = parakeetTranscribe },
            .{ .name = "export", .summary = "<f16|q8_0|q4_0|q4_k> [--output PATH]: write model.<FORMAT>.gguf beside the checkpoint", .run = parakeetExport },
            .{ .name = "diarize", .summary = "<audio>... [--backend native|metal|cuda] [--profile NAME] [--format rttm|json|probs] [--output PATH]: Nemotron 3 or Sortformer speaker diarization", .run = parakeetDiarize },
        },
        else => &.{},
    };
}

fn mtpPair(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(allocator);
    try argv.append(allocator, args.model);
    try argv.appendSlice(allocator, args.rest);
    try @import("mtp_pair.zig").main(allocator, io, argv.items);
}

fn parakeetTranscribe(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(allocator);
    try argv.append(allocator, args.model);
    try argv.appendSlice(allocator, args.rest);
    try @import("../native_parakeet.zig").transcribeMain(allocator, io, argv.items);
}

fn parakeetExport(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    const native_parakeet = @import("../native_parakeet.zig");
    if (args.rest.len != 1 and !(args.rest.len == 3 and std.mem.eql(u8, args.rest[1], "--output")))
        return usageError("export needs <f16|q8_0|q4_0|q4_k> [--output PATH]");
    const precision = native_parakeet.Precision.parse(args.rest[0]) orelse return usageError("unknown precision");
    if (precision == .f32) return usageError("f32 is the checkpoint itself");
    const written = try native_parakeet.exportVariant(allocator, io, args.model, precision, if (args.rest.len == 3) args.rest[2] else null);
    allocator.free(written);
}

/// The diarizers share the FastConformer and its front end, so they build
/// with this family.
fn parakeetDiarize(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var argv: std.ArrayListUnmanaged([]const u8) = .empty;
    defer argv.deinit(allocator);
    try argv.appendSlice(allocator, &.{ "--model", args.model });
    try argv.appendSlice(allocator, args.rest);
    try @import("../native_nemotron3_diarization.zig").diarizeMain(allocator, io, argv.items);
}

fn usageError(message: []const u8) error{InvalidArguments} {
    std.debug.print("{s}\n", .{message});
    return error.InvalidArguments;
}

/// A trap (`brk`, e.g. a pruned build reaching an excluded family's `noreturn`
/// payload) prints where it happened, as a segfault does, instead of ending
/// the process with no message.
fn reportTraps() void {
    const posix = std.posix;
    if (comptime !std.debug.have_segfault_handling_support or builtin.os.tag == .windows) return;
    const Handler = struct {
        fn handle(_: posix.SIG, info: *const posix.siginfo_t, ctx_ptr: ?*anyopaque) callconv(.c) noreturn {
            _ = info;
            const context = std.debug.cpu_context.fromPosixSignalContext(ctx_ptr);
            std.debug.defaultHandleSegfault(null, "Trap (a pruned build's excluded architecture payload, or @trap)", if (context) |*value| value else null);
        }
    };
    const action: posix.Sigaction = .{
        .handler = .{ .sigaction = Handler.handle },
        .mask = posix.sigemptyset(),
        .flags = posix.SA.SIGINFO | posix.SA.RESETHAND,
    };
    posix.sigaction(.TRAP, &action, null);
}

/// Runs `args` when it names an architecture family; false otherwise.
pub fn run(allocator: std.mem.Allocator, io: std.Io, usage_name: []const u8, args: []const []const u8) !bool {
    if (args.len == 0) return false;
    const family = std.meta.stringToEnum(Family, args[0]) orelse return false;
    reportTraps();
    inline for (comptime std.enums.values(Family)) |known| {
        if (family == known) {
            if (comptime !built.has(known)) return built.notBuilt(known);
            const table = comptime subcommands(known);
            if (args.len < 2 or isHelp(args[1])) {
                printFamilyUsage(usage_name, known, table);
                return true;
            }
            inline for (table) |subcommand| {
                if (std.mem.eql(u8, args[1], subcommand.name)) {
                    const parsed = direct.Args.parse(allocator, args[2..]) catch |err| {
                        printFamilyUsage(usage_name, known, table);
                        return err;
                    };
                    defer parsed.deinit(allocator);
                    try subcommand.run(allocator, io, parsed);
                    return true;
                }
            }
            std.debug.print("unknown {s} subcommand: {s}\n", .{ @tagName(known), args[1] });
            printFamilyUsage(usage_name, known, table);
            return error.InvalidArguments;
        }
    }
    unreachable;
}

fn isHelp(arg: []const u8) bool {
    return std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h") or std.mem.eql(u8, arg, "help");
}

fn printFamilyUsage(usage_name: []const u8, comptime family: Family, table: []const Subcommand) void {
    std.debug.print("Usage: {s} {s} <subcommand> --model <dir> ...\n\nSubcommands:\n", .{ usage_name, @tagName(family) });
    if (table.len == 0) std.debug.print("  (none yet)\n", .{});
    for (table) |subcommand| std.debug.print("  {s} {s}\n", .{ subcommand.name, subcommand.summary });
}

/// One help line per built family that has subcommands.
pub fn printUsage(usage_name: []const u8) void {
    std.debug.print("Architecture commands ({s} <architecture> <subcommand> --model <dir> ...):\n", .{usage_name});
    inline for (comptime std.enums.values(Family)) |family| {
        if (comptime built.has(family) and subcommands(family).len != 0) {
            std.debug.print("  {s}:", .{@tagName(family)});
            inline for (comptime subcommands(family)) |subcommand| std.debug.print(" {s}", .{subcommand.name});
            std.debug.print("\n", .{});
        }
    }
    if (!built.all) std.debug.print("This build includes only the architectures above (-Ddev-architectures).\n", .{});
}

test {
    _ = @import("gpt.zig");
}
