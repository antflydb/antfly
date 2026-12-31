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

//! Pooled reader inference for the four Gemmarilla releases and the original
//! split Stage 3 Memorilla bundle. Keep the server's Qwen qualification and
//! release checks separate. Here the file digest pins every tensor and shape.
const std = @import("std");
const model = @import("../models/memorilla.zig");
const safe = @import("../models/safetensors.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const native = @import("../ops/native_compute.zig");
const ops = @import("../ops/ops.zig");
const pipeline = @import("memorilla.zig");
const A = std.mem.Allocator;

pub const Reader = enum {
    general,
    qa,
    pv4,
    pmv2,
    qwen,

    pub fn identify(bytes: []const u8) !Reader {
        const hash = model.digest(bytes);
        for (std.enums.values(Reader)) |variant| {
            if (std.mem.eql(u8, &hash, &variant.checkpointDigest())) return variant;
        }
        return error.UnrecognizedReader;
    }

    pub fn checkpointDigest(self: Reader) [64]u8 {
        const hashes = std.enums.EnumArray(Reader, []const u8).init(.{
            .general = "cbb1dc04720766a67ea1e009dd00012c2308d90290ce5ce7b7e530aade72092f",
            .qa = "6684d2a65c3dbc4be1414ccfb5db4061fbaff24b8145ee8efcdf38055be73ccf",
            .pv4 = "aba5476b026f2cf84c667bdf134fa66b4c20ebc7e06ef066bca6f0795e33f6fa",
            .pmv2 = "e10af1a94b685b69e8ae5f52f25ce3f1b3fc85c24f0638790ca7eefd585f27b4",
            .qwen = "3a7ec610dc29818c2aa29c3867d3be3e69908a191a94d0d6f0f416d564d3470e",
        });
        return hashes.get(self)[0..64].*;
    }

    pub fn config(self: Reader) model.Config {
        return .{
            .embedding_dim = if (self == .qwen) 2560 else 768,
            .output_dim = if (self == .qwen) 4096 else 2560,
            .num_heads = 8,
            .num_memories = 16,
            .num_cross_attn_layers = 2,
            .num_self_attn_layers = 0,
            .retrieval_init = false,
            .dropout = 0.1,
        };
    }

    /// Single unpadded query. Inputs and result are row-major F32.
    pub fn readTensor(self: Reader, cache: *@import("../plan/root.zig").Cache, cb: *const ops.ComputeBackend, a: A, docs: []const f32, question: []const f32) !ops.CT {
        const cfg = self.config();
        const d = cfg.embedding_dim;
        const n = docs.len / d;
        if (n == 0 or n > 4096 or docs.len % d != 0 or question.len != d) return error.InvalidMemorillaInput;
        for ([_][]const f32{ docs, question }) |rows| {
            for (rows) |value| if (!std.math.isFinite(value)) return error.InvalidMemorillaInput;
        }
        const x = try cb.fromFloat32Shape(docs, &.{ @intCast(n), @intCast(d) });
        defer cb.free(x);
        const q = try cb.fromFloat32Shape(question, &.{ 1, @intCast(d) });
        defer cb.free(q);
        const mask = try a.alloc(bool, n);
        defer a.free(mask);
        @memset(mask, false);
        return pipeline.read(cache, cb, a, cfg, .{
            .documents = x,
            .question = q,
            .padding_mask = mask,
            .batch = 1,
            .num_documents = n,
        });
    }

    pub fn read(self: Reader, cache: *@import("../plan/root.zig").Cache, cb: *const ops.ComputeBackend, a: A, docs: []const f32, question: []const f32) ![]f32 {
        const cfg = self.config();
        const y = try self.readTensor(cache, cb, a, docs, question);
        defer cb.free(y);
        const result = try cb.toFloat32(y, a);
        errdefer a.free(result);
        if (result.len != cfg.num_memories * cfg.output_dim) return error.InvalidMemorillaOutput;
        for (result) |value| if (!std.math.isFinite(value)) return error.NonfiniteMemorillaOutput;
        return result;
    }
};

/// Accept only known complete snapshots before parsing or allocating weights.
/// PyTorch stores Q, K, V consecutively along the output axis, biases included.
/// A sink takes ownership of the expanded F32 allocation on success.
pub fn load(a: A, bytes: []const u8, sink: anytype) !Reader {
    return loadWithCheckpoint(a, bytes, null, sink);
}

pub fn loadWithCheckpoint(a: A, bytes: []const u8, checkpoint: ?[]const u8, sink: anytype) !Reader {
    const reader = try Reader.identify(bytes);
    if (checkpoint != null and reader == .qwen) return error.ExpectedGemmarilla;
    const parsed = try safe.parseHeader(a, bytes);
    var header = parsed.header;
    defer header.deinit();
    const offset: usize = @intCast(parsed.data_offset);
    const payload = if (checkpoint) |data| try @import("../models/gemmarilla_checkpoint.zig").verify(data, reader.checkpointDigest(), bytes[0..offset], bytes.len - offset) else bytes[offset..];
    var it = header.tensors.iterator();
    while (it.next()) |entry| {
        const name = entry.key_ptr.*;
        const t = entry.value_ptr.*;
        const raw = payload[@intCast(t.data_start)..@intCast(t.data_end)];
        const split = std.mem.indexOf(u8, name, ".in_proj_");
        const parts: usize = if (split != null) 3 else 1;
        var shape: [3]i64 = undefined;
        const dims = shape[0..t.shape.len];
        @memcpy(dims, t.shape);
        dims[0] = @divExact(dims[0], @as(i64, @intCast(parts)));
        const stride = @divExact(raw.len, parts);
        for (0..parts) |i| {
            var buf: [128]u8 = undefined;
            const key = if (split) |pos|
                try std.fmt.bufPrint(&buf, "{s}.{c}_proj.{s}", .{ name[0..pos], "qkv"[i], name[pos + ".in_proj_".len ..] })
            else
                name;
            // Saving uses the same Q/K/V boundaries in reverse.
            if (comptime @hasDecl(@TypeOf(sink), "writeRange")) {
                try sink.writeRange(key, offset + @as(usize, @intCast(t.data_start)) + i * stride, stride);
                continue;
            }
            const chunk = raw[i * stride ..][0..stride];
            const values = try a.alloc(f32, stride / @as(usize, if (t.dtype == .bf16) 2 else 4));
            errdefer a.free(values);
            if (t.dtype == .bf16) {
                for (values, 0..) |*v, j| v.* = @bitCast(@as(u32, std.mem.readInt(u16, chunk[2 * j ..][0..2], .little)) << 16);
            } else {
                @memcpy(std.mem.sliceAsBytes(values), chunk);
            }
            if (checkpoint != null) for (values) |v| {
                if (!std.math.isFinite(v)) return error.NonfiniteReaderWeight;
            };
            try sink.put(key, dims, values);
        }
    }
    return reader;
}

pub const NativeSink = struct {
    store: *native.WeightStore,
    projection: ?@import("../models/gemmarilla_projection.zig").Adapter = null,

    pub fn put(self: NativeSink, name: []const u8, shape: []const i64, values: []f32) !void {
        if (self.projection) |adapter| try adapter.apply(name, values);
        const a = self.store.allocator;
        const key = try a.dupe(u8, name);
        errdefer a.free(key);
        try self.store.resident_weights.ensureUnusedCapacity(a, 1);
        const tensor = try Tensor.initFloat32Owned(a, key, shape, values);
        self.store.resident_weights.putAssumeCapacity(key, .{ .tensor = tensor });
    }
};

const gpt = @import("../architectures/gpt.zig");

/// Replace exactly one run of image placeholders in a Gemmarilla prompt.
/// Gemma's per-layer token lookup sees pad identities at these positions.
/// The projection branch sees the actual, already-scaled memory embeddings.
pub fn promptIdentities(a: A, ids: []const i64) ![]i64 {
    const start = std.mem.indexOfScalar(i64, ids, 258880) orelse return error.InvalidMemoryMarkers;
    if (ids.len - start < 16 or !std.mem.allEqual(i64, ids[start..][0..16], 258880) or
        std.mem.indexOfScalar(i64, ids[start + 16 ..], 258880) != null) return error.InvalidMemoryMarkers;
    const result = try a.dupe(i64, ids);
    @memset(result[start..][0..16], 0);
    return result;
}

/// Full, fresh Gemma 4 E4B text prefill. Decoder and KV lifetime belong to
/// the caller. This never goes through the Qwen-only soft prompt boundary.
pub fn prefill(cb: *const ops.ComputeBackend, a: A, cfg: gpt.Config, ids: []const i64, memory: []const f32, ctx: *const gpt.DecodeContext) ![]f32 {
    if (cfg.family != .gemma or !cfg.hasPle() or cfg.hidden_size != 2560 or cfg.vocab_size != 262144 or
        cfg.usesMoe() or cfg.gemma4_mtp_assistant) return error.UnsupportedGemmarillaDecoder;
    if (ids.len > cfg.max_position_embeddings or memory.len != 16 * 2560 or
        ctx.total_sequence_len != ids.len or ctx.query_sequence_len != ids.len or ctx.kv_sequence_len != ids.len or
        ctx.attention_mode == .paged_decode or ctx.kv_position_offset != 0 or ctx.attn_or_mask != null)
        return error.InvalidSoftPromptContext;
    for (ids) |id| if (id < 0 or id >= cfg.vocab_size) return error.InvalidSoftPromptToken;
    for (memory) |v| if (!std.math.isFinite(v)) return error.NonFiniteSoftPrompt;
    const identity = try promptIdentities(a, ids);
    defer a.free(identity);
    const start = std.mem.indexOfScalar(i64, ids, 258880).?;
    const weights = try gpt.getEmbeddingWeight(cb, cfg);
    defer cb.free(weights);
    const text = try gpt.lookupScaledTokenEmbeddings(cb, a, cfg, weights, identity, ids.len, cfg.hidden_size);
    defer cb.free(text);
    const memory_rows = try cb.fromFloat32Shape(memory, &.{ 16, 2560 });
    defer cb.free(memory_rows);
    const combined = try @import("memorilla_generation.zig").spliceRows(cb, a, text, memory_rows, ids.len, start, 16, cfg.hidden_size);
    const hidden = try cb.ensureDeviceResidentOwned(combined);
    const ple = gpt.computePleVectors(cb, a, cfg, identity, hidden, ids.len) catch |err| {
        cb.free(hidden);
        return err;
    } orelse {
        cb.free(hidden);
        return error.MissingPleVectors;
    };
    defer cb.free(ple);
    return gpt.forwardLastLogitsLastRowFromEmbeddingsWithLayer0Overrides(cb, a, cfg, hidden, .{}, 1, ids.len, ctx, ple);
}

test "Gemmarilla plan splices memory while preserving text and PLE pad identities" {
    const a = std.testing.allocator;
    const plans = @import("../plan/root.zig");
    var cpu = try plans.TestBackend.init(a);
    defer cpu.deinit(a);
    const plan = try plans.PlanCompute.create(a, cpu.cb, .{ .regions = .hidden });
    defer plan.destroy();
    const cb = plan.backend();
    for ([_]usize{ 0, 1, 2 }) |start| {
        var ids: [18]i64 = @splat(7);
        @memset(ids[start..][0..16], 258880);
        const identities = try promptIdentities(a, &ids);
        defer a.free(identities);
        plan.begin(plans.key("gemma-test-splice", &.{start}));
        {
            const base = try cb.fromFloat32Shape(&@as([36]f32, @splat(1.5)), &.{ 18, 2 });
            defer cb.free(base);
            const memory = try cb.fromFloat32Shape(&@as([32]f32, @splat(-0.25)), &.{ 16, 2 });
            defer cb.free(memory);
            const hidden = try @import("memorilla_generation.zig").spliceRows(&cb, a, base, memory, 18, start, 16, 2);
            defer cb.free(hidden);
            const rows = try cb.toFloat32(hidden, a);
            defer a.free(rows);
            for (identities, 0..) |id, i| {
                const replaced = i >= start and i < start + 16;
                try std.testing.expectEqual(@as(i64, if (replaced) 0 else 7), id);
                try std.testing.expect(std.mem.allEqual(f32, rows[2 * i ..][0..2], if (replaced) -0.25 else 1.5));
            }
        }
        try plan.end();
    }
}
