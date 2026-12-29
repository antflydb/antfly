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

//! Teacher-forced next-token logits from the resident Inkling 2 decoder,
//! for KL divergence and perplexity against other storage modes and
//! runtimes. The whole text is tokenized without special tokens and cut
//! the way llama.cpp's `llama-perplexity` cuts it (Inkling's vocabulary adds
//! no BOS): chunk `c` is tokens `[c * context, (c + 1) * context)`. Each
//! chunk starts from an empty cache and steps its tokens one at a time
//! through the serving decode path; position `i` writes the softcapped
//! logits after token `i`, which predict token `i + 1`, so a chunk writes
//! `context - 1` rows.
//!
//! Output (little endian): `INK2LGT1`, then u32 context, vocabulary
//! (unpadded), chunks and rows per chunk, then the i32 tokens of every
//! chunk, then `chunks * rows` rows of `vocabulary` f32 logits. `-` writes
//! to stdout so a remote run can stream to the host doing the analysis.
//!
//! The attention storage follows serving: `ANTFLY_INKLING2_LOSSLESS_ATTENTION=1`
//! keeps the checkpoint's BF16 projections, and on Metal
//! `ANTFLY_INKLING2_METAL_BF16_HEAD=1` keeps the BF16 vocabulary head.
const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const checkpoint = @import("architectures/inkling2_checkpoint.zig");

pub const magic = "INK2LGT1";

pub const Header = struct {
    context: u32,
    vocab: u32,
    chunks: u32,

    pub fn rows(self: Header) u32 {
        return self.context - 1;
    }

    pub fn encode(self: Header) [24]u8 {
        var out: [24]u8 = undefined;
        @memcpy(out[0..8], magic);
        std.mem.writeInt(u32, out[8..12], self.context, .little);
        std.mem.writeInt(u32, out[12..16], self.vocab, .little);
        std.mem.writeInt(u32, out[16..20], self.chunks, .little);
        std.mem.writeInt(u32, out[20..24], self.rows(), .little);
        return out;
    }

    pub fn decode(bytes: *const [24]u8) !Header {
        if (!std.mem.eql(u8, bytes[0..8], magic)) return error.InvalidLogitsFile;
        const header: Header = .{
            .context = std.mem.readInt(u32, bytes[8..12], .little),
            .vocab = std.mem.readInt(u32, bytes[12..16], .little),
            .chunks = std.mem.readInt(u32, bytes[16..20], .little),
        };
        if (header.context < 2 or std.mem.readInt(u32, bytes[20..24], .little) != header.rows()) return error.InvalidLogitsFile;
        return header;
    }
};

/// The chunks llama.cpp evaluates: `min(requested, tokens / context)` whole
/// windows from the start of the text, the remainder dropped.
pub fn chunkCount(tokens: usize, context: u32, requested: u32) u32 {
    const available: u32 = @intCast(@min(tokens / context, std.math.maxInt(u32)));
    return @min(available, requested);
}

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.c_allocator;
    const io = init.io;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const model_dir = args.next() orelse return usage();
    if (std.mem.eql(u8, model_dir, "--help")) return usage();
    const text_path = args.next() orelse return usage();
    const output_path = args.next() orelse return usage();
    var context: u32 = 512;
    var requested: u32 = 40;
    var first_chunk: u32 = 0;
    var quantized_experts = false;
    while (args.next()) |option| {
        if (std.mem.eql(u8, option, "--quantized-experts")) {
            quantized_experts = true;
            continue;
        }
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, option, "--context")) {
            context = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, option, "--chunks")) {
            requested = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, option, "--first-chunk")) {
            first_chunk = try std.fmt.parseInt(u32, value, 10);
        } else return error.InvalidArguments;
    }
    if (context < 2 or requested == 0) return error.InvalidArguments;

    const tokenizer_path = try std.fs.path.join(allocator, &.{ model_dir, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    const tokenizer_bytes = try std.Io.Dir.cwd().readFileAlloc(io, tokenizer_path, allocator, .limited(64 * 1024 * 1024));
    defer allocator.free(tokenizer_bytes);
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(allocator, tokenizer_bytes);
    defer hf.deinitSelf();
    const text = try std.Io.Dir.cwd().readFileAlloc(io, text_path, allocator, .limited(256 * 1024 * 1024));
    defer allocator.free(text);
    const ids = try hf.tokenizer().encode(allocator, text);
    defer allocator.free(ids);
    const total = chunkCount(ids.len, context, first_chunk + requested);
    if (total <= first_chunk) return error.TextTooShort;
    const chunks = total - first_chunk;

    var source = try checkpoint.Checkpoint.open(allocator, model_dir);
    defer source.deinit();
    const vocab = source.config.value.text_config.unpadded_vocab_size;
    const header: Header = .{ .context = context, .vocab = vocab, .chunks = chunks };
    const tokens = ids[first_chunk * context ..][0 .. chunks * context];
    for (tokens) |id| if (id < 0 or id >= vocab) return error.InvalidInkling2Token;

    var file: ?std.Io.File = null;
    defer if (file) |f| f.close(io);
    const out = if (std.mem.eql(u8, output_path, "-")) std.Io.File.stdout() else blk: {
        file = try std.Io.Dir.cwd().createFile(io, output_path, .{ .truncate = true });
        break :blk file.?;
    };
    const encoded = header.encode();
    try out.writeStreamingAll(io, &encoded);
    try out.writeStreamingAll(io, std.mem.sliceAsBytes(tokens));
    std.debug.print("text_tokens={d} chunks={d} first_chunk={d} context={d} vocab={d} lossless_attention={} metal_bf16_head={}\n", .{
        ids.len,                                                                             chunks,                                                                   first_chunk, context, vocab,
        @import("architectures/inkling2_attention_weights.zig").servingKeepsBf16Attention(), platform.env.getenvBoolDefault("ANTFLY_INKLING2_METAL_BF16_HEAD", false),
    });

    const start = platform.time.monotonicNs();
    if (comptime build_options.enable_cuda) {
        try runCuda(allocator, io, &source, header, tokens, out, quantized_experts);
    } else if (comptime build_options.enable_metal) {
        if (quantized_experts) return error.InvalidArguments;
        try runMetal(allocator, io, &source, header, tokens, out);
    } else return error.NoGpuBackend;
    std.debug.print("rows={d} seconds={d:.1}\n", .{ @as(u64, chunks) * header.rows(), @as(f64, @floatFromInt(platform.time.monotonicNs() - start)) / 1e9 });
}

fn writeRow(io: std.Io, out: std.Io.File, logits: []const f32, vocab: u32) !void {
    if (logits.len < vocab) return error.InvalidShape;
    try out.writeStreamingAll(io, std.mem.sliceAsBytes(logits[0..vocab]));
}

fn runCuda(allocator: std.mem.Allocator, io: std.Io, source: *const checkpoint.Checkpoint, header: Header, tokens: []const i32, out: std.Io.File, quantized_experts: bool) !void {
    const decoder = @import("architectures/inkling2_decoder_cuda.zig");
    var ctx = try @import("ops/cuda/context.zig").CudaContext.initDefault();
    defer ctx.deinit();
    const fast_matvec = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
    // The serving session's load options (`inkling2_session.zig`).
    var model = try decoder.Decoder.load(allocator, &ctx, source, .{
        .pack_attention_weights = fast_matvec,
        .attention_pack_mode = decoder.Decoder.servingAttentionPackMode(),
        .prepare_greedy = true,
        // Serving decode keeps BF16 expert activations on the GB10; this
        // takes the block-scaled activations batched prefill uses.
        .quantized_expert_activations = quantized_experts,
    });
    defer model.deinit();
    const start = loaded();
    for (0..header.chunks) |chunk| {
        var request: decoder.Request = undefined;
        try request.init(allocator, &model, header.context);
        defer request.deinit() catch @panic("unable to drain the Inkling CUDA stream");
        request.use_dense = fast_matvec;
        const window = tokens[chunk * header.context ..][0 .. header.context - 1];
        for (window) |id| try writeRow(io, out, try request.step(@intCast(id)), header.vocab);
        progress(chunk, header.chunks, start);
    }
}

fn runMetal(allocator: std.mem.Allocator, io: std.Io, source: *const checkpoint.Checkpoint, header: Header, tokens: []const i32, out: std.Io.File) !void {
    const decoder = @import("architectures/inkling2_decoder_metal.zig");
    var provider = try @import("backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime orelse return error.MetalUnavailable;
    // The serving session's load (`inkling2_session_metal.zig`).
    var model = try decoder.Decoder.loadServing(allocator, runtime, source, !@import("architectures/inkling2_attention_weights.zig").servingKeepsBf16Attention());
    defer model.deinit();
    const start = loaded();
    for (0..header.chunks) |chunk| {
        var request: decoder.Request = undefined;
        try request.init(allocator, &model, header.context);
        defer request.deinit();
        const window = tokens[chunk * header.context ..][0 .. header.context - 1];
        for (window) |id| try writeRow(io, out, try request.step(@intCast(id)), header.vocab);
        progress(chunk, header.chunks, start);
    }
}

fn loaded() u64 {
    const now = platform.time.monotonicNs();
    std.debug.print("model loaded\n", .{});
    return now;
}

fn progress(chunk: usize, chunks: u32, start: u64) void {
    const seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - start)) / 1e9;
    std.debug.print("chunk {d}/{d} steps_seconds={d:.1}\n", .{ chunk + 1, chunks, seconds });
}

fn usage() !void {
    std.debug.print("usage: antfly-inference-inkling2-logits MODEL_DIR TEXT_FILE OUTPUT|- [--context 512] [--chunks 40] [--first-chunk 0] [--quantized-experts (CUDA)]\n", .{});
    return error.InvalidArguments;
}

test "Inkling logits file header round-trips and counts rows per chunk" {
    try built_architectures.skipUnless(.inkling2);
    const header: Header = .{ .context = 512, .vocab = 200058, .chunks = 40 };
    const bytes = header.encode();
    try std.testing.expectEqualStrings(magic, bytes[0..8]);
    const decoded = try Header.decode(&bytes);
    try std.testing.expectEqual(header, decoded);
    try std.testing.expectEqual(@as(u32, 511), decoded.rows());
    var corrupt = bytes;
    std.mem.writeInt(u32, corrupt[20..24], 512, .little);
    try std.testing.expectError(error.InvalidLogitsFile, Header.decode(&corrupt));
    corrupt = bytes;
    corrupt[0] = 'X';
    try std.testing.expectError(error.InvalidLogitsFile, Header.decode(&corrupt));
}

test "Inkling logits chunks are whole windows from the start like llama-perplexity" {
    try built_architectures.skipUnless(.inkling2);
    try std.testing.expectEqual(@as(u32, 40), chunkCount(300_000, 512, 40));
    try std.testing.expectEqual(@as(u32, 3), chunkCount(2047, 512, 40));
    try std.testing.expectEqual(@as(u32, 4), chunkCount(2048, 512, 40));
    try std.testing.expectEqual(@as(u32, 0), chunkCount(511, 512, 40));
}

const built_architectures = @import("architectures/built.zig");
