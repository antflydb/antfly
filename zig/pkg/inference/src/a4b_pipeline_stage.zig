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

//! One request, contiguous A4B layers, and one paged KV state per process.
//! The benchmark coordinator connects the workers' stdio over SSH. Log output
//! remains on stderr. Framing checks the logical KV position before each stage.
const std = @import("std");
const wire = @import("activation_wire.zig");
const gpt = @import("architectures/gpt.zig");
const model = @import("models/gpt.zig");
const ops = @import("ops/ops.zig");
const generation = @import("pipelines/generation.zig");

fn prepareStageWeightRange(cb: *const ops.ComputeBackend, cfg: model.Config, layers: [2]u16) !void {
    const MetalCompute = @import("ops/metal_compute.zig").MetalCompute;
    const metal: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    const runtime = metal.data.a4b_inference orelse return;
    if (runtime.residency_mode != .resident) return;
    var source: ?[]const u8 = null;
    var start: usize = std.math.maxInt(usize);
    var end: usize = 0;
    var name_buf: [256]u8 = undefined;
    for (layers[0]..layers[1]) |layer| {
        try cb.checkExecutionControl();
        // Gate and up may share a bank or use separate banks.
        for ([_][]const u8{ "w1", "w2", "w3" }) |projection| {
            const name = try std.fmt.bufPrint(&name_buf, "model.layers.{d}.block_sparse_moe.packed.{s}.weight", .{ layer, projection });
            const weight = gpt.getModelWeight(cb, cfg, name) catch |err| switch (err) {
                error.MissingWeight, error.WeightNotFound => return,
                else => return err,
            };
            defer cb.free(weight);
            const storage = MetalCompute.getQuantizedStorage(cb, weight) orelse return;
            if (storage.raw_owned or !storage.raw_mmap_backed or storage.packed_expert == null or
                !storage.tensor_type.eql(.{ .known = .Q4_0 }) or storage.raw_bytes.len == 0) return;
            const mapped = storage.raw_mmap_source_bytes orelse return;
            if (source) |previous| {
                if (previous.ptr != mapped.ptr or previous.len != mapped.len) return;
            } else {
                source = mapped;
            }
            const offset = std.math.sub(usize, @intFromPtr(storage.raw_bytes.ptr), @intFromPtr(mapped.ptr)) catch return;
            if (offset > mapped.len or storage.raw_bytes.len > mapped.len - offset) return;
            start = @min(start, offset);
            end = @max(end, offset + storage.raw_bytes.len);
        }
    }
    const bytes = metal.prepareResidentWeightRange(source orelse return, start, end);
    if (bytes != 0) std.log.info("a4b_stage_weight_range: layers={d}:{d} mapped_bytes={d}", .{ layers[0], layers[1], bytes });
}

pub fn usesDeviceKv(stage: ?[2]u16, media: bool, f16_kv: bool, layer_count: usize, visual_suffix_enabled: bool) bool {
    const layers = stage orelse return true;
    return layers[0] == 0 or (visual_suffix_enabled and media and f16_kv and layer_count == 30 and layers[0] == 1 and layers[1] == layer_count);
}

test "device KV stays scoped to the qualified visual suffix" {
    try std.testing.expect(usesDeviceKv(null, false, false, 30, false));
    try std.testing.expect(!usesDeviceKv(.{ 1, 30 }, true, true, 30, false));
    try std.testing.expect(usesDeviceKv(.{ 0, 1 }, false, true, 30, true));
    try std.testing.expect(usesDeviceKv(.{ 1, 30 }, true, true, 30, true));
    try std.testing.expect(!usesDeviceKv(.{ 1, 30 }, false, true, 30, true));
    try std.testing.expect(!usesDeviceKv(.{ 1, 30 }, true, false, 30, true));
    try std.testing.expect(!usesDeviceKv(.{ 1, 29 }, true, true, 30, true));
    try std.testing.expect(!usesDeviceKv(.{ 29, 30 }, true, true, 30, true));
}

pub const ForwardedPrompt = struct {
    count: u32,
    digest: [32]u8,

    pub fn read(r: *std.Io.Reader, limit: usize) !ForwardedPrompt {
        if (!std.mem.eql(u8, try r.take(4), "PFX1")) return error.InvalidArguments;
        const count = try r.takeInt(u32, .little);
        if (count == 0 or count > limit) return error.PromptTooLong;
        var digest: [32]u8 = undefined;
        try r.readSliceAll(&digest);
        return .{ .count = count, .digest = digest };
    }
};

test "forwarded media descriptor is bounded before KV admission" {
    const encoded = "PFX1" ++ "\x03\x00\x00\x00" ++ "0123456789abcdef0123456789abcdef";
    var valid = std.Io.Reader.fixed(encoded);
    const prompt = try ForwardedPrompt.read(&valid, 3);
    try std.testing.expectEqual(3, prompt.count);
    try std.testing.expectEqualSlices(u8, "0123456789abcdef0123456789abcdef", &prompt.digest);
    var oversized = std.Io.Reader.fixed(encoded);
    try std.testing.expectError(error.PromptTooLong, ForwardedPrompt.read(&oversized, 2));
    var truncated = std.Io.Reader.fixed(encoded[0..39]);
    try std.testing.expectError(error.EndOfStream, ForwardedPrompt.read(&truncated, 3));
}

pub fn run(
    allocator: std.mem.Allocator,
    io: std.Io,
    cb: *const ops.ComputeBackend,
    cfg: model.Config,
    layers: [2]u16,
    prompt: []const i32,
    prepared_embeddings: ?ops.CT,
    forwarded_prompt: ?ForwardedPrompt,
    tokens: usize,
    prefill_chunk: usize,
    state: *generation.NativeDecodeState,
    tokenizer: @import("inference_tokenizer").Tokenizer,
) !void {
    if (@import("builtin").target.cpu.arch.endian() != .little or
        !@import("architectures/gemma4_runtime.zig").isQualifiedA4bArchitecture(cfg) or
        cfg.ple_hidden_size != 0 or cfg.num_kv_shared_layers != 0 or layers[0] >= layers[1] or
        layers[1] > cfg.num_hidden_layers or tokens == 0) return error.UnsupportedShape;
    const first = layers[0] == 0;
    const MetalCompute = @import("ops/metal_compute.zig").MetalCompute;
    const upload_scope: ?struct { metal: *MetalCompute, previous: bool } = if (comptime @import("build_options").enable_metal) blk: {
        if (first or cb.kind() != .metal or
            !@import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_METAL_RESIDENT_STAGE_INPUTS")) break :blk null;
        const metal: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
        const runtime = metal.data.a4b_inference orelse break :blk null;
        if (runtime.residency_mode != .resident) break :blk null;
        const previous = metal.upload_f32_inputs;
        metal.upload_f32_inputs = true;
        std.log.info("a4b_stage_resident_inputs: layers={d}:{d}", .{ layers[0], layers[1] });
        break :blk .{ .metal = metal, .previous = previous };
    } else null;
    defer if (upload_scope) |scope| {
        scope.metal.upload_f32_inputs = scope.previous;
    };
    if (comptime @import("build_options").enable_metal) {
        if (cb.kind() == .metal and (layers[0] != 0 or layers[1] != cfg.num_hidden_layers) and
            @import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_METAL_STAGE_WEIGHT_RANGE"))
        {
            try prepareStageWeightRange(cb, cfg, layers);
        }
    }
    var in_buf: [8192]u8 = undefined;
    // A complete A4B decode frame fits in one aligned writer buffer.
    var out_buf: [8 + 2816 * @sizeOf(f32)]u8 align(@alignOf(f32)) = undefined;
    var input = std.Io.File.stdin().readerStreaming(io, &in_buf);
    var output = std.Io.File.stdout().writerStreaming(io, &out_buf);
    const r = &input.interface;
    const w = &output.interface;
    var digest: [32]u8 = undefined;
    const prompt_len: usize = if (forwarded_prompt) |descriptor| received: {
        if (first or prompt.len != 0) return error.InvalidArguments;
        digest = descriptor.digest;
        break :received descriptor.count;
    } else local: {
        if (prompt.len == 0) return error.UnsupportedShape;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(prompt), &digest, .{});
        break :local prompt.len;
    };
    const chunk = if (prefill_chunk == 0) prompt_len else @min(prompt_len, prefill_chunk);
    const last = layers[1] == cfg.num_hidden_layers;
    const ids = try allocator.alloc(i64, if (first) prompt.len else 0);
    defer allocator.free(ids);
    if (first) for (prompt, ids) |token, *id| {
        id.* = token;
    };
    const incoming = try allocator.alloc(f32, if (first) 0 else try std.math.mul(usize, chunk, cfg.hidden_size));
    defer allocator.free(incoming);
    const embedding = if (first) try gpt.getEmbeddingWeight(cb, cfg) else null;
    defer if (embedding) |weight| cb.free(weight);
    try w.writeAll("AFS1");
    for ([_]usize{ layers[0], layers[1], cfg.num_hidden_layers, cfg.hidden_size, prompt_len, chunk, tokens }) |n|
        try w.writeInt(u32, std.math.cast(u32, n) orelse return error.UnsupportedShape, .little);
    try w.writeAll(&digest);
    try w.flush();
    const run_mode = try r.take(4);
    const compressed = std.mem.eql(u8, run_mode, "RUNZ") or std.mem.eql(u8, run_mode, "GEZ1") or std.mem.eql(u8, run_mode, "GEZF");
    const stop_at_eos = std.mem.eql(u8, run_mode, "GEN1") or std.mem.eql(u8, run_mode, "GEZ1");
    const return_text = stop_at_eos or std.mem.eql(u8, run_mode, "GENF") or std.mem.eql(u8, run_mode, "GEZF");
    if (!return_text and !compressed and !std.mem.eql(u8, run_mode, "RUN1")) return error.InvalidArguments;
    var output_ids: std.ArrayList(i32) = .empty;
    defer output_ids.deinit(allocator);
    const stop_word = std.math.maxInt(u32);
    const scratch = if (compressed) try allocator.create(wire.Scratch) else null;
    defer if (scratch) |buffer| allocator.destroy(buffer);

    const clock = @import("antfly_platform").time.monotonicNs;
    const trace_boundaries = @import("antfly_platform").env.getenvBool("ANTFLY_A4B_TRACE_BOUNDARIES");
    const direct_readback = !last and @import("antfly_platform").env.getenvBool("ANTFLY_A4B_REUSE_DECODE_READBACK");
    var generated: usize = 0;
    var consumed: usize = 0;
    var previous: i64 = 0;
    while (generated < tokens) {
        const prefill = consumed < prompt_len;
        const rows = if (prefill) @min(chunk, prompt_len - consumed) else 1;
        if (prefill) try state.appendPrefillChunk(rows) else try state.appendGeneratedToken();
        const seq = state.total_tokens;
        var context = state.gptDecodeContext(seq, rows);
        const begin_ns = if (trace_boundaries) clock() else 0;
        var input_ready_ns = begin_ns;
        const hidden = if (embedding) |weight| blk: {
            if (prefill) {
                if (prepared_embeddings) |prepared| break :blk try cb.sliceRows2D(allocator, prepared, consumed, rows, cfg.hidden_size);
            }
            if (!prefill and !last) {
                previous = try r.takeInt(u32, .little);
                if (return_text and previous == stop_word) return;
            }
            if (trace_boundaries) input_ready_ns = clock();
            if (!prefill and previous >= cfg.vocab_size) return error.InvalidTokenId;
            const step_ids: []const i64 = if (prefill) ids[consumed..][0..rows] else &.{previous};
            break :blk try gpt.lookupScaledTokenEmbeddings(cb, allocator, cfg, weight, step_ids, rows, cfg.hidden_size);
        } else blk: {
            const position = try r.takeInt(u32, .little);
            if (return_text and !prefill and position == stop_word) return;
            if (position != seq or try r.takeInt(u32, .little) != rows) return error.InvalidArguments;
            const values = incoming[0 .. rows * cfg.hidden_size];
            if (prefill and rows > 1 and scratch != null) {
                try scratch.?.read(r, std.mem.sliceAsBytes(values));
            } else try r.readSliceAll(std.mem.sliceAsBytes(values));
            if (trace_boundaries) input_ready_ns = clock();
            break :blk try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(cfg.hidden_size) });
        };
        const result = try gpt.forwardA4bStage(cb, allocator, cfg, hidden, layers[0], layers[1], &context);
        defer cb.free(result);
        if (prefill) consumed += rows;
        try w.writeInt(u32, @intCast(seq), .little);
        try w.writeInt(u32, @intCast(rows), .little);
        var output_ready_ns: u64 = 0;
        defer if (trace_boundaries and output_ready_ns != 0) {
            std.log.info("a4b_boundary seq={d} rows={d} prefill={d} input_wait_ns={d} compute_readback_ns={d} write_ns={d}", .{ seq, rows, @intFromBool(prefill), input_ready_ns - begin_ns, output_ready_ns - input_ready_ns, clock() - output_ready_ns });
        };
        if (!last) {
            // The header occupies eight bytes in the freshly flushed writer.
            // Download directly after it so the relay receives one framed row.
            const direct = if (!prefill and direct_readback and w.end == 8 and cfg.hidden_size == 2816) blk: {
                const bytes = w.unusedCapacitySlice();
                const values = std.mem.bytesAsSlice(f32, @as([]align(@alignOf(f32)) u8, @alignCast(bytes)));
                if (!try cb.readFloat32Into(result, values)) break :blk false;
                w.advance(bytes.len);
                break :blk true;
            } else false;
            if (direct) {
                if (trace_boundaries) output_ready_ns = clock();
            } else {
                const output_rows = try cb.toFloat32(result, allocator);
                defer allocator.free(output_rows);
                if (trace_boundaries) output_ready_ns = clock();
                if (output_rows.len != rows * cfg.hidden_size) return error.InvalidShape;
                if (prefill and rows > 1 and scratch != null) {
                    try scratch.?.write(w, std.mem.sliceAsBytes(output_rows));
                } else try w.writeAll(std.mem.sliceAsBytes(output_rows));
            }
        } else if (consumed == prompt_len) {
            const normalized = try gpt.applyFinalNorm(cb, allocator, cfg, result);
            defer if (normalized != result) cb.free(normalized);
            const token = try gpt.greedyLastTokenTensorFromFinalHiddenRetain(cb, allocator, cfg, .{ .hidden = normalized, .total_rows = rows });
            defer if (token.token_tensor) |t| cb.free(t);
            if (trace_boundaries) output_ready_ns = clock();
            previous = @intCast(token.token_id);
            if (stop_at_eos and cfg.isEosToken(@intCast(token.token_id))) {
                try w.writeInt(u32, stop_word, .little);
                break;
            }
            try w.writeInt(u32, @intCast(token.token_id), .little);
            if (return_text) try output_ids.append(allocator, @intCast(token.token_id));
        }
        if (trace_boundaries and output_ready_ns == 0) {
            try cb.synchronize();
            output_ready_ns = clock();
        }
        try w.flush();
        if (consumed == prompt_len) generated += 1;
    }
    if (last and return_text) {
        // Decode the complete token sequence so byte-fallback pieces can form
        // one Unicode scalar across multiple tokens.
        const text = try tokenizer.decode(allocator, output_ids.items);
        defer allocator.free(text);
        try w.writeInt(u64, @intCast(text.len), .little);
        try w.writeAll(text);
        try w.flush();
    }
}
