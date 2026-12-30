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

//! Teacher-forced next-token logits from a Gemma 4 GGUF through the Metal
//! prefill path, for KL divergence against a higher-precision reference and
//! between prefill arithmetic choices. The token ids come from a file of
//! little-endian i32 (`kl_divergence.py tokens` writes llama.cpp's, read back
//! from its base-logits file, so the chunks are its own). Chunk `c` is
//! ids `[c * context, (c + 1) * context)`; each chunk is one paged prefill on
//! a reset runtime, and position `i` of the chunk writes the softcapped
//! logits after token `i`, which predict token `i + 1`.
//!
//! `--bos ID` puts ID in place of each chunk's first token for the prefill,
//! as `llama-perplexity` does when the vocabulary adds BOS (its saved ids,
//! and this dump's, keep the text's token there).
//!
//! `--first-row R` (default context/2, llama.cpp's `--kl-divergence` set)
//! writes rows `R .. context - 2` of each chunk; `--first-row 0` writes all
//! `context - 1`.
//!
//! Output (little endian): `G4LOGIT1`, then u32 context, vocabulary, chunks,
//! rows per chunk and first row, then the i32 ids of every chunk, then
//! `chunks * rows` rows of `vocabulary` f32 logits.
//!
//! The prefill takes what the environment selects, so the arithmetic arms are
//! run as separate processes (`ANTFLY_INFERENCE_METAL_Q4_PAIR_F32_TILE`,
//! which A4B's runtime takes by default, so `=0` gives the ordered pair;
//! `ANTFLY_INFERENCE_METAL_Q4_PAIR_SIMDGROUP`). `--grouped-flash` turns on
//! the CLI long-prefill lane's runtime configuration, which the F16 pair
//! tile requires.
const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const backends = @import("backends/backends.zig");
const native_backend_choice = @import("native_backend_choice.zig");
const model_manager_mod = @import("server/model_manager.zig");
const session_factory = @import("architectures/session_factory.zig");
const graph_mod = @import("graph/root.zig");

pub const magic = "G4LOGIT1";

pub const Header = struct {
    context: u32,
    vocab: u32,
    chunks: u32,
    first_row: u32,

    pub fn rows(self: Header) u32 {
        return self.context - 1 - self.first_row;
    }

    pub fn encode(self: Header) [28]u8 {
        var out: [28]u8 = undefined;
        @memcpy(out[0..8], magic);
        std.mem.writeInt(u32, out[8..12], self.context, .little);
        std.mem.writeInt(u32, out[12..16], self.vocab, .little);
        std.mem.writeInt(u32, out[16..20], self.chunks, .little);
        std.mem.writeInt(u32, out[20..24], self.rows(), .little);
        std.mem.writeInt(u32, out[24..28], self.first_row, .little);
        return out;
    }

    pub fn decode(bytes: *const [28]u8) !Header {
        if (!std.mem.eql(u8, bytes[0..8], magic)) return error.InvalidLogitsFile;
        const header: Header = .{
            .context = std.mem.readInt(u32, bytes[8..12], .little),
            .vocab = std.mem.readInt(u32, bytes[12..16], .little),
            .chunks = std.mem.readInt(u32, bytes[16..20], .little),
            .first_row = std.mem.readInt(u32, bytes[24..28], .little),
        };
        if (header.context < 2 or header.first_row >= header.context - 1 or
            std.mem.readInt(u32, bytes[20..24], .little) != header.rows()) return error.InvalidLogitsFile;
        return header;
    }
};

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.c_allocator;
    const io = init.io;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const model_dir = args.next() orelse return usage();
    if (std.mem.eql(u8, model_dir, "--help")) return usage();
    const tokens_path = args.next() orelse return usage();
    const output_path = args.next() orelse return usage();
    var context: u32 = 512;
    var requested: u32 = 40;
    var first_chunk: u32 = 0;
    var first_row: ?u32 = null;
    var grouped_flash = false;
    var bos: ?i32 = null;
    while (args.next()) |option| {
        if (std.mem.eql(u8, option, "--grouped-flash")) {
            grouped_flash = true;
            continue;
        }
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, option, "--context")) {
            context = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, option, "--chunks")) {
            requested = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, option, "--first-chunk")) {
            first_chunk = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, option, "--first-row")) {
            first_row = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, option, "--bos")) {
            bos = try std.fmt.parseInt(i32, value, 10);
        } else return error.InvalidArguments;
    }
    if (context < 2 or requested == 0) return error.InvalidArguments;
    const row0 = first_row orelse context / 2;
    if (row0 >= context - 1) return error.InvalidArguments;

    const token_bytes = try std.Io.Dir.cwd().readFileAlloc(io, tokens_path, allocator, .limited(64 * 1024 * 1024));
    defer allocator.free(token_bytes);
    if (token_bytes.len % 4 != 0) return error.InvalidTokensFile;
    const all_ids = try allocator.alloc(i32, token_bytes.len / 4);
    defer allocator.free(all_ids);
    for (all_ids, 0..) |*id, i| id.* = std.mem.readInt(i32, token_bytes[i * 4 ..][0..4], .little);
    const available: u32 = @intCast(@min(all_ids.len / context, std.math.maxInt(u32)));
    const total = @min(available, first_chunk + requested);
    if (total <= first_chunk) return error.TextTooShort;
    const chunks = total - first_chunk;
    const ids = all_ids[first_chunk * context ..][0 .. chunks * context];

    var sessions = backends.SessionManager.initWithIo(allocator, io);
    sessions.native_call_policy = .in_process;
    sessions.process_termination_available = false;
    native_backend_choice.configureSessionPreference(&sessions, .metal);
    var manager = model_manager_mod.ModelManager.init(allocator, sessions);
    defer manager.deinit();
    const model = try manager.loadFromDir(model_dir);
    const config = session_factory.getGptConfig(model.session) orelse return error.MissingDecoderConfig;
    const vocab: u32 = @intCast(config.vocab_size);
    for (ids) |id| if (id < 0 or id >= vocab) return error.InvalidToken;
    if (bos) |id| if (id < 0 or id >= vocab) return error.InvalidToken;

    if (comptime !build_options.enable_metal) return error.NoGpuBackend;
    const metal_runtime = @import("backends/metal_runtime.zig");
    const resident = @import("util/resident_experts.zig");
    // The CLI's resident A4B request, which selects the serving prefill
    // frames for qualified checkpoints (`native_generate.zig`).
    const previous_resident = resident.resident_decode_request;
    resident.resident_decode_request = true;
    const previous_metal = metal_runtime.antfly_metal_set_resident_decode_request(true);
    defer {
        _ = metal_runtime.antfly_metal_set_resident_decode_request(previous_metal);
        resident.resident_decode_request = previous_resident;
    }

    var executor = (try model.wholeModelExecutor(allocator, .f16)) orelse return error.UnsupportedModelRuntime;
    defer executor.deinit();

    const header: Header = .{ .context = context, .vocab = vocab, .chunks = chunks, .first_row = row0 };
    var file: ?std.Io.File = null;
    defer if (file) |f| f.close(io);
    const out = if (std.mem.eql(u8, output_path, "-")) std.Io.File.stdout() else blk: {
        file = try std.Io.Dir.cwd().createFile(io, output_path, .{ .truncate = true });
        break :blk file.?;
    };
    const encoded = header.encode();
    try out.writeStreamingAll(io, &encoded);
    try out.writeStreamingAll(io, std.mem.sliceAsBytes(ids));
    std.debug.print("tokens={d} chunks={d} first_chunk={d} context={d} vocab={d} first_row={d} grouped_flash={} f32_tile={s} simdgroup_pair={s}\n", .{
        all_ids.len,                                                                   chunks,                                                                         first_chunk, context, vocab, row0, grouped_flash,
        platform.env.getenv("ANTFLY_INFERENCE_METAL_Q4_PAIR_F32_TILE") orelse "unset", platform.env.getenv("ANTFLY_INFERENCE_METAL_Q4_PAIR_SIMDGROUP") orelse "unset",
    });

    const query = try allocator.alloc(i64, context);
    defer allocator.free(query);
    // One runtime, reset between chunks, as the serving session reuses its
    // runtime. A chunk's rows do not depend on the chunks before it.
    var runtime = try executor.createRuntime(allocator);
    defer runtime.deinit();
    _ = try runtime.prepare(allocator, .{ .kv_tokens_hint = context });
    if (grouped_flash and !graph_mod.metal_executor.setGroupedFlashPrefill(&runtime, true)) return error.GroupedFlashUnavailable;
    defer if (grouped_flash) {
        _ = graph_mod.metal_executor.setGroupedFlashPrefill(&runtime, false);
    };
    const start = platform.time.monotonicNs();
    for (0..chunks) |chunk| {
        try runtime.reset();
        for (query, ids[chunk * context ..][0..context]) |*q, id| q.* = id;
        // llama-perplexity evaluates each chunk with BOS in place of its first
        // token and saves the text's token there; the dump keeps the saved ids.
        if (bos) |id| query[0] = id;
        var output = try runtime.prefill(allocator, .{
            .input_ids = query,
            .seq_len = context,
            .query_seq_len = context,
            .attention_mode = .paged_prefill,
            .all_row_logits = true,
        });
        defer output.deinit(allocator);
        const logits = output.logits orelse return error.UnsupportedAllRowLogits;
        if (logits.len != @as(usize, context) * vocab) return error.UnsupportedAllRowLogits;
        try out.writeStreamingAll(io, std.mem.sliceAsBytes(logits[@as(usize, row0) * vocab .. @as(usize, context - 1) * vocab]));
        const seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - start)) / 1e9;
        std.debug.print("chunk {d}/{d} seconds={d:.1}\n", .{ chunk + 1, chunks, seconds });
    }
}

fn usage() !void {
    std.debug.print("usage: antfly-inference-gemma4-logits MODEL_DIR TOKENS.i32 OUTPUT|- [--context 512] [--chunks 40] [--first-chunk 0] [--first-row context/2] [--bos ID] [--grouped-flash]\n", .{});
    return error.InvalidArguments;
}

test "Gemma 4 logits file header round-trips and counts the scored rows" {
    try built_architectures.skipUnless(.gpt);
    const header: Header = .{ .context = 512, .vocab = 262144, .chunks = 40, .first_row = 256 };
    const bytes = header.encode();
    try std.testing.expectEqualStrings(magic, bytes[0..8]);
    const decoded = try Header.decode(&bytes);
    try std.testing.expectEqual(header, decoded);
    try std.testing.expectEqual(@as(u32, 255), decoded.rows());
    try std.testing.expectEqual(@as(u32, 511), (Header{ .context = 512, .vocab = 8, .chunks = 1, .first_row = 0 }).rows());
    var corrupt = bytes;
    std.mem.writeInt(u32, corrupt[20..24], 256, .little);
    try std.testing.expectError(error.InvalidLogitsFile, Header.decode(&corrupt));
    corrupt = bytes;
    std.mem.writeInt(u32, corrupt[24..28], 511, .little);
    try std.testing.expectError(error.InvalidLogitsFile, Header.decode(&corrupt));
}

const built_architectures = @import("architectures/built.zig");
