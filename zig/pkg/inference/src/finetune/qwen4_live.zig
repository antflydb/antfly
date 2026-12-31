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

//! Checkpoint and prompt bindings. VJPs belong to the shared native tape.
const std = @import("std");
const native = @import("../ops/cuda/training_tape.zig");
const A = std.mem.Allocator;
const Tape = native.Tape;
const Row = native.Row;
const Bank = @import("adapter_bindings.zig").Bank;
const decoder_ops = @import("../architectures/qwen4_ops.zig");
const tokens = @import("../architectures/qwen4_graph.zig");
const session = @import("../architectures/qwen4_session.zig");
const vision = @import("../architectures/qwen4_vision.zig");
const projector = @import("../architectures/qwen3vl_projector.zig");
const Message = @import("../pipelines/generation.zig").Message;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const plans = @import("qwen4_plan.zig");
const Record = struct { messages: []const struct { role: []const u8, content: []const u8 }, image: ?[]const u8 = null };
fn readImage(a: A, io: std.Io, manifest: []const u8, name: []const u8) ![]const u8 {
    if (name.len == 0 or std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..") or !std.mem.eql(u8, std.fs.path.basename(name), name)) return error.InvalidImagePath;
    const path = try std.fs.path.join(a, &.{ std.fs.path.dirname(manifest) orelse ".", name });
    defer a.free(path);
    var f = try Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
    defer f.close(io);
    if ((try f.stat(io)).kind != .file) return error.InvalidImagePath;
    var reader = f.reader(io, &.{});
    return reader.interface.allocRemaining(a, .limited(16 << 20)) catch |err| switch (err) {
        error.ReadFailed => return reader.err.?,
        else => return err,
    };
}

const Example = struct {
    ids: []const i32,
    labels: []const i32,
    angles: []const f32,
    visual: ?vision.PromptWithImage,

    fn fingerprint(ex: Example) state.Digest {
        var hash = state.Hasher.init(.{});
        state.hashInt(&hash, u64, ex.ids.len);
        hash.update(std.mem.sliceAsBytes(ex.ids));
        state.hashInt(&hash, u64, ex.labels.len);
        hash.update(std.mem.sliceAsBytes(ex.labels));
        if (ex.visual) |v| hash.update(v.image_bytes);
        return state.finish(hash);
    }

    fn prepare(a: A, io: std.Io, tok: Tokenizer, line: []const u8, path: []const u8, images: bool, generating: bool) !Example {
        const r = try std.json.parseFromSliceLeaky(Record, a, line, .{});
        if (r.messages.len < @as(usize, if (generating) 1 else 2) or images != (r.image != null)) return error.InvalidTrainingConversation;
        const reply = r.messages[r.messages.len - 1];
        const text = try @import("jinja").Eval.trimWhitespace(reply.content);
        if (!std.mem.eql(u8, reply.role, if (generating) "user" else "assistant") or text.len == 0 or std.mem.indexOf(u8, text, "<|") != null) return error.InvalidTrainingConversation;
        const turns = try a.alloc(Message, r.messages.len - @as(usize, @intFromBool(!generating)));
        for (turns, r.messages[0..turns.len]) |*msg, m| {
            if (std.mem.indexOf(u8, m.content, "<|") != null) return error.UnsupportedControlToken;
            msg.* = .{ .role = m.role, .content = m.content };
        }
        var visual: ?vision.PromptWithImage = null;
        const prompt = if (r.image) |name| blk: {
            const last = &turns[turns.len - 1];
            if (!std.mem.eql(u8, last.role, "user")) return error.InvalidTrainingConversation;
            const bytes = try readImage(a, io, path, name);
            const parts = try a.alloc(Message.ContentPart, 2);
            parts[0] = .{ .image = 0 };
            parts[1] = .{ .text = last.content };
            const imgs = try a.alloc([]const u8, 1);
            imgs[0] = bytes;
            last.content_parts = parts;
            last.image_bytes = imgs;
            last.content = "";
            visual = try vision.buildPrompt(a, tok, turns, .off, tokens.max_ctx);
            break :blk visual.?.ids;
        } else try session.prompt(a, tok, turns, .off, tokens.max_ctx);
        if (prompt.len == 0 or prompt.len > 256) return error.TrainingPrefixTooLong;
        if (generating) return withPositions(a, prompt, &.{}, visual);
        var list: std.ArrayList(i32) = .empty;
        try list.appendSlice(a, prompt);
        try session.appendTextIds(a, tok, &list, text);
        try list.append(a, tokens.turn_end);
        const n = list.items.len - 1;
        if (n > 256 or n - prompt.len >= 32) return error.TrainingPrefixTooLong;
        for (list.items[prompt.len..n]) |id| if (id < 0 or id >= tokens.end_of_text) return error.UnsupportedControlToken;
        return withPositions(a, list.items[0..n], list.items[prompt.len..], visual);
    }

    fn withPositions(a: A, ids: []const i32, labels: []const i32, visual: ?vision.PromptWithImage) !Example {
        const n = ids.len;
        const angles = try a.alloc(f32, n * 32);
        for (0..n) |i| for (0..32) |j| {
            const axis = if (j % 3 == 2 and j >= 30) 0 else j % 3;
            const pos: usize = if (visual) |v| if (i < v.ids.len) v.plan.mrope_positions[axis * v.ids.len + i] else @intCast(@as(i64, @intCast(i)) + v.plan.mrope_position_delta) else i;
            angles[i * 32 + j] = @as(f32, @floatFromInt(pos)) / std.math.pow(f32, 1e7, @as(f32, @floatFromInt(j)) / 32);
        };
        return .{ .ids = ids, .labels = labels, .visual = visual, .angles = angles };
    }
};

/// Keep only the bounded manifest and a digest per row. Patch data, images,
/// tokenization scratch and rotary tables belong to one invocation. Preflight
/// both splits before the first update, then reject changed inputs on use.
const Dataset = struct {
    const Entry = struct { line: []const u8, digest: state.Digest };
    io: std.Io,
    tok: Tokenizer,
    path: []const u8,
    images: bool,
    generating: bool,
    entries: []const Entry,

    fn open(a: A, scratch: A, io: std.Io, tok: Tokenizer, path: []const u8, images: bool, generating: bool) !Dataset {
        const data = try Dir.cwd().readFileAlloc(io, path, a, .limited(64 << 20));
        var lines = std.mem.tokenizeScalar(u8, data, '\n');
        var count: usize = 0;
        while (lines.next() != null) count += 1;
        const entries = try a.alloc(Entry, count);
        lines.reset();
        for (entries) |*entry| {
            var arena = std.heap.ArenaAllocator.init(scratch);
            defer arena.deinit();
            const line = lines.next().?;
            const ex = try Example.prepare(arena.allocator(), io, tok, line, path, images, generating);
            entry.* = .{ .line = line, .digest = ex.fingerprint() };
        }
        return .{ .io = io, .tok = tok, .path = path, .images = images, .generating = generating, .entries = entries };
    }

    fn get(ds: Dataset, a: A, index: usize) !Example {
        const entry = ds.entries[index];
        const ex = try Example.prepare(a, ds.io, ds.tok, entry.line, ds.path, ds.images, ds.generating);
        if (!std.mem.eql(u8, &entry.digest, &ex.fingerprint())) return error.TrainingInputChanged;
        return ex;
    }
};

test "CUDA frozen vocabulary LoRA input identity covers same-size image and label edits" {
    try @import("../architectures/built.zig").skipUnless(.qwen4);
    var ex = Example{
        .ids = &.{ 1, 2 },
        .labels = &.{3},
        .angles = &.{},
        .visual = .{ .ids = &.{}, .image_bytes = "abc", .plan = undefined, .grid = undefined },
    };
    const before = ex.fingerprint();
    ex.visual.?.image_bytes = "abd";
    try std.testing.expect(!std.mem.eql(u8, &before, &ex.fingerprint()));
    ex.visual.?.image_bytes = "abc";
    try std.testing.expectEqual(before, ex.fingerprint());
    ex.labels = &.{4};
    try std.testing.expect(!std.mem.eql(u8, &before, &ex.fingerprint()));
}

const Block = struct {
    t: *Tape,
    bank: *Bank,
    base: []const u8,
    fn child(m: Block, s: []const u8) !Block {
        return .{ .t = m.t, .bank = m.bank, .base = try std.mem.concat(m.t.a, u8, &.{ m.base, s }) };
    }
    fn raw(m: Block, s: []const u8, n: usize) ![]const u8 {
        return m.bank.raw((try m.child(s)).base, n);
    }
    fn f(m: Block, s: []const u8, n: usize) ![]f32 {
        return m.bank.floats(m.t.a, (try m.child(s)).base, n);
    }
    fn proj(m: Block, s: []const u8, x: Row, k: usize, n: usize) !Row {
        const name = (try m.child(s)).base;
        const y = try m.t.linear(x, try m.bank.matrix(m.t.a, name, k, n), m.bank.params.get(name));
        if (std.mem.startsWith(u8, name, "model.visual.")) {
            const bias = try (try m.child(s)).f(".bias", n);
            try m.t.addBias(y, bias);
        }
        return y;
    }
    fn norm(m: Block, s: []const u8, x: Row) !Row {
        const layer = try m.child(s);
        return m.t.norm(x, try layer.f(".weight", 1152), try layer.f(".bias", 1152), 1152, 0);
    }
    const VisionLayer = struct {
        base: []const u8,
        bank: *Bank,
        angles: []const f32,
        pub fn forward(op: @This(), t: *Tape, input: Row) !Row {
            const b = Block{ .t = t, .bank = op.bank, .base = op.base };
            const count = input.n / 1152;
            const angles = op.angles;
            var h = input;
            const quantized = try b.proj("attn.qkv", try b.norm("norm1", h), 1152, 3456);
            const q = try t.rotate(try t.slice(quantized, 3456, 0, 1152), angles, count, 72);
            const k = try t.rotate(try t.slice(quantized, 3456, 1152, 1152), angles, count, 72);
            const att = try t.attention(q, k, try t.slice(quantized, 3456, 2304, 1152), count, 72, false);
            h = try t.sum(h, try b.proj("attn.proj", att, 1152, 1152));
            const up = try b.proj("mlp.linear_fc1", try b.norm("norm2", h), 1152, 4304);
            return t.sum(h, try b.proj("mlp.linear_fc2", try t.act(up, .gelu_tanh, 1), 4304, 1152));
        }
    };
    const DecoderLayer = struct {
        base: []const u8,
        bank: *Bank,
        ex: Example,
        layer: decoder_ops.DecoderLayer,
        pub fn forward(op: @This(), t: *Tape, input: Row) !Row {
            const layer = Block{ .t = t, .bank = op.bank, .base = op.base };
            return op.layer.forward(LayerOps{
                .layer = layer,
                .att = try layer.child("attn_hyper_connection."),
                .ffn = try layer.child("mlp_hyper_connection."),
                .ex = op.ex,
            }, input);
        }
    };

    const LayerOps = struct {
        layer: Block,
        att: Block,
        ffn: Block,
        ex: Example,

        pub fn retire(_: LayerOps, _: Row) void {}
        pub fn mixStreams(b: LayerOps, res: Row, comptime ffn: bool) !struct { Row, Row } {
            return (if (ffn) b.ffn else b.att).mix(res);
        }
        pub fn attend(b: LayerOps, x: Row) !Row {
            return (try b.layer.child("self_attn.")).attention(x, b.ex);
        }
        pub fn recur(b: LayerOps, x: Row) !Row {
            return (try b.layer.child("linear_attn.")).recurrent(x);
        }
        pub fn feedForward(b: LayerOps, x: Row) !Row {
            return (try b.layer.child("mlp.")).moe(x);
        }
        pub fn addUpdate(b: LayerOps, res: Row, normalized: Row, update: Row, comptime ffn: bool) !Row {
            return (if (ffn) b.ffn else b.att).inject(res, normalized, update);
        }
    };

    const Stack = struct {
        root: Block,
        ex: Example,

        pub fn retire(_: Stack, _: Row) void {}
        fn layer(s: Stack, index: usize) !Block {
            return s.root.child(try std.fmt.allocPrint(s.root.t.a, "layers.{d}.", .{index}));
        }
        pub fn addPle(s: Stack, spec: decoder_ops.DecoderLayer, res: Row) !Row {
            return (try (try s.layer(spec.index)).child("ple.")).ple(res, s.ex.ids);
        }
        pub fn block(s: Stack, spec: decoder_ops.DecoderLayer, res: Row) !Row {
            const b = try s.layer(spec.index);
            return b.t.region(res, DecoderLayer{ .base = b.base, .bank = b.bank, .ex = s.ex, .layer = spec });
        }
    };

    fn patchInput(m: Block, bytes: []const u8) !struct { Row, []const f32 } {
        const t = m.t;
        const a = t.a;
        const mod = @import("../pipelines/image.zig");
        const geo = try vision.imageGeometry(bytes);
        const count = geo.patchCount();
        if (count > 768) return error.TrainingImageTooLarge;
        const pixels = try mod.decodeRgba(a, bytes);
        defer pixels.deinit(a);
        const patches = try t.zeros(count * 768);
        var wr = projector.PatchRowWriter{ .output = patches, .normalization = projector.patchNormalization(false, @splat(0.5), @splat(0.5)), .geometry = geo, .patch = 16, .merge = 2, .profile = false };
        try mod.resizePillowRgb8RowsBanded(a, pixels, geo.width, geo.height, &wr, 1);
        const input = try t.zeros(count * 1536);
        for (0..count * 3) |i| for (0..2) |j| {
            @memcpy(input[(i * 2 + j) * 256 ..][0..256], patches[i * 256 ..][0..256]);
        };
        const h = try m.proj("patch_embed.proj", try t.input(input), 1536, 1152);
        const positions = try t.zeros(h.n);
        try projector.addPositionTable(try m.f("pos_embed.weight", 2304 * 1152), positions, 1152, 2, geo);
        try t.addBias(h, positions);
        const pos = try projector.visionPositions(a, geo, 2);
        const angles = try t.zeros(count * 36);
        for (0..count) |i| for (0..36) |j| {
            angles[i * 36 + j] = @as(f32, @floatFromInt(pos[(j / 18) * count + i])) / std.math.pow(f32, 10000, @as(f32, @floatFromInt(j % 18)) / 18);
        };
        return .{ h, angles };
    }
    fn merge(m: Block, h: Row) !Row {
        const t = m.t;
        const merged = try m.proj("merger.linear_fc1", try m.norm("merger.norm", h), 4608, 4608);
        return m.proj("merger.linear_fc2", try t.act(merged, .gelu, 1), 4608, 2048);
    }
    fn ple(m: Block, x: Row, ids: []const i32) !Row {
        const t = m.t;
        const prefix = "ple_embedding.";
        var cfg: [35]u64 = undefined;
        var start: usize = 0;
        inline for (.{ "layer_multipliers", "ngram_heads_offsets", "ngram_heads_vocab_sizes" }, .{ 3, 16, 16 }) |name, num| {
            const bytes = try m.raw(prefix ++ name, 8 * num);
            for (0..num) |i| cfg[start + i] = std.mem.readInt(u64, bytes[i * 8 ..][0..8], .little);
            start += num;
        }
        const scale: f32 = @bitCast(std.mem.readInt(u32, (try m.raw(prefix ++ "ngram_embedding.weight_scale", 4))[0..4], .little));
        const embedding = try t.zeros(ids.len * 2048);
        for (ids, 0..) |id, i| {
            const prev: u64 = if (i > 0) @intCast(ids[i - 1]) else tokens.end_of_text;
            const prev2: u64 = if (i > 1 and prev != tokens.end_of_text) @intCast(ids[i - 2]) else tokens.end_of_text;
            for (0..16) |j| {
                if (cfg[19 + j] == 0) return error.InvalidNgramTable;
                const hash = @as(u64, @intCast(id)) *% cfg[0] ^ prev *% cfg[1] ^ (if (j >= 8) prev2 *% cfg[2] else 0);
                const index = hash % cfg[19 + j] + cfg[3 + j];
                const rows = tokens.nvfp4.rows_per_shard;
                const raw_table = try m.raw(try std.fmt.allocPrint(t.a, prefix ++ "ngram_embedding.shard_{d}.weight", .{index / rows}), rows * 128);
                for (raw_table[index % rows * 128 ..][0..128], embedding[i * 2048 + j * 128 ..][0..128]) |c, *v| v.* = @import("../runtime/kv/pool.zig").fp8E4M3ToF32(c) * scale;
            }
        }
        const e = try t.input(embedding);
        const key = try t.norm(try m.proj("key_proj", e, 2048, 8192), try m.f("norm_key.weight", 8192), null, 2048, 1);
        const q = try t.norm(x, try m.f("norm_query.weight", 8192), null, 2048, 1);
        const score = try t.reduce(try t.product(q, key, 8192, 1), 8192, 4, 2048, 1.0 / @sqrt(2048.0));
        const gates = try t.act(try t.act(score, .root, 1), .sigmoid, 1);
        const v = try m.proj("value_proj", e, 2048, 2048);
        const gated = try t.product(try t.repeat(v, 8192, 2048), gates, 8192, 2048);
        const input = try t.norm(gated, try m.f("norm_conv.weight", 8192), null, 2048, 1);
        return t.sum(x, try t.sum(gated, try t.act(try t.causalConv(input, try m.f("conv1d.weight", 8192 * 4), 8192, 3), .silu, 1)));
    }
    fn recurrent(m: Block, x: Row) !Row {
        const t = m.t;
        const core = try t.delta(try m.proj("in_proj_qkv", x, 2048, 8192), try m.proj("in_proj_a", x, 2048, 32), try m.proj("in_proj_b", x, 2048, 32), try m.f("conv1d.weight", 8192 * 4), try m.f("A_log", 32), try m.f("dt_bias", 32));
        const h = try t.norm(core, try m.f("norm.weight", 128), null, 128, 0);
        const z = try t.act(try m.proj("in_proj_z", x, 2048, 4096), .sigmoid, 1);
        return m.proj("out_proj", try t.product(h, z, 4096, 1), 4096, 2048);
    }
    fn attention(m: Block, x: Row, ex: Example) !Row {
        const t = m.t;
        const raw_q = try m.proj("q_proj", x, 2048, 8192);
        const q = try t.norm(try t.slice(raw_q, 512, 0, 256), try m.f("q_norm.weight", 256), null, 256, 1);
        const k = try t.norm(try m.proj("k_proj", x, 2048, 512), try m.f("k_norm.weight", 256), null, 256, 1);
        const v = try m.proj("v_proj", x, 2048, 512);
        const count = ex.ids.len;
        const out = try t.attention(try t.rotate(q, ex.angles, count, 256), try t.rotate(k, ex.angles, count, 256), v, count, 256, true);
        const g = try t.act(try t.slice(raw_q, 512, 256, 256), .sigmoid, 1);
        return m.proj("o_proj", try t.product(out, g, 4096, 1), 4096, 2048);
    }

    fn expert(m: Block, x: Row) !Row {
        const t = m.t;
        const up = try m.proj("up_proj", x, 2048, 512);
        const gate = try t.act(try m.proj("gate_proj", x, 2048, 512), .silu, 1);
        return m.proj("down_proj", try t.product(gate, up, 512, 1), 512, 2048);
    }
    fn expertBank(m: Block) !native.ExpertBank {
        if (m.bank.banks.get(m.base)) |bank| return bank;
        const t = m.t;
        const descriptor_arena = if (t.e.expert_schedule != .grouped) t.a else m.bank.a;
        const experts = try descriptor_arena.alloc(native.Expert, 256);
        const pieces = try t.a.alloc(Bank.Upload, experts.len * 9);
        for (experts, 0..) |*weights, id| {
            const block = try m.child(try std.fmt.allocPrint(t.a, "experts.{d}.", .{id}));
            const parts = pieces[id * 9 ..][0..9];
            try m.bank.packedMatrix(t.a, parts[0..3], &weights.up, (try block.child("up_proj")).base, 2048, 512);
            try m.bank.packedMatrix(t.a, parts[3..6], &weights.gate, (try block.child("gate_proj")).base, 2048, 512);
            try m.bank.packedMatrix(t.a, parts[6..9], &weights.down, (try block.child("down_proj")).base, 512, 2048);
        }
        try m.bank.upload(pieces);
        const bank = try native.ExpertBank.init(t.a, t.e, experts);
        try m.bank.banks.put(m.bank.a, try m.bank.a.dupe(u8, m.base), bank);
        return bank;
    }
    fn moe(m: Block, x: Row) !Row {
        const t = m.t;
        const router = try m.proj("gate", x, 2048, 256);
        const routed = try t.routedBank(x, try t.select(router, 256, 8), try m.expertBank());
        const shared = try (try m.child("shared_expert.")).expert(x);
        const gate = try t.act(try m.proj("shared_expert_gate", x, 2048, 1), .sigmoid, 1);
        return t.sum(routed, try t.product(shared, gate, 2048, 2048));
    }
    fn mix(m: Block, res: Row) !struct { Row, Row } {
        const t = m.t;
        const normalized = try t.norm(res, try m.f("hc_norm.weight", 8192), null, 2048, 1);
        const low = try t.act(try m.proj("input_mix_weight_down", normalized, 8192, 256), .silu, 0.25);
        const gate = try t.act(try m.proj("input_mix_weight_up", low, 256, 8192), .sigmoid, 1);
        return .{ try t.reduce(try t.product(normalized, gate, 8192, 1), 8192, 2048, 1, 0.25), normalized };
    }
    fn inject(m: Block, res: Row, x: Row, update: Row) !Row {
        const t = m.t;
        const gate = try t.act(try m.proj("block_inject_weight", x, 8192, 4), .sigmoid, 0.25);
        const expanded = try t.repeat(update, 8192, 2048);
        return t.sum(res, try t.product(expanded, try t.act(gate, .identity, 2), 8192, 2048));
    }
    fn spliceInput(m: Block, ex: Example, visual: ?Row) !Row {
        const t = m.t;
        const embeds = try m.raw("embed_tokens.weight", 248320 * 2048 * 2);
        const inputs = try t.zeros(ex.ids.len * 2048);
        for (ex.ids, 0..) |token, i| {
            if (token < 0 or token >= 248320) return error.InvalidToken;
            const start = @as(usize, @intCast(token)) * 4096;
            for (inputs[i * 2048 ..][0..2048], 0..) |*p, j| p.* = native.widen(std.mem.readInt(u16, embeds[start + 2 * j ..][0..2], .little));
        }
        const x = try t.input(inputs);
        if (visual) |img| {
            const span = ex.visual.?.plan.visual_spans[0];
            if (span.token_count * 2048 != img.n) return error.InvalidImageShape;
            try t.splice(img, x, span.token_offset * 2048);
        }
        return t.repeat(x, decoder_ops.residual_width, decoder_ops.hidden);
    }
    fn final(m: Block, ex: Example, res: Row) !Row {
        const rows = @max(1, ex.labels.len);
        const last = res.sub((ex.ids.len - rows) * 8192, rows * 8192);
        return (try (try m.child("hyper_connection_mixer.")).mix(last))[0];
    }
};
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const Metrics = struct { single_token: usize = 0, trimmed_first: usize = 0, nll: f64 = 0, correct: usize = 0, exact: usize = 0, labels: usize = 0, records: usize = 0 };
const blocks = @import("ml").graph.training.blocks;
const resident = @import("../plan/resident_blocks.zig");

/// Primitive CUDA adjoints are recorded on one shared timeline. The graph
/// gives each stage its own range, including the splice into the decoder.
const Lowering = struct {
    tape: Tape,
    bank: *Bank,
    ex: Example,
    losses: ?*Buffer,
    tok: ?Tokenizer,
    next: ?*i32,
    stats: Metrics,
    value: Row = undefined,
    angles: []const f32 = &.{},

    pub const Saved = native.ActivationLease;
    pub fn retire(self: *Lowering, _: blocks.Block, saved: *Saved) void {
        saved.release(self.tape.e);
    }
    pub fn forward(self: *Lowering, node: blocks.Block, saved: *Saved, mode: Graph.ActivationPolicy.Schedule) !void {
        const t = &self.tape;
        t.planned = mode;
        const save = mode != .discard;
        if (save) saved.begin(t.e);
        t.record = save or (node.op == .readout and self.losses != null);
        const visual = Block{ .t = t, .bank = self.bank, .base = "model.visual." };
        const decoder = Block{ .t = t, .bank = self.bank, .base = "model.language_model." };
        self.value = switch (node.op) {
            .patches => blk: {
                const h, const angles = try visual.patchInput(self.ex.visual.?.image_bytes);
                self.angles = angles;
                break :blk h;
            },
            .vision => blk: {
                const b = try visual.child(try std.fmt.allocPrint(t.a, "blocks.{d}.", .{node.layer}));
                break :blk try t.region(self.value, Block.VisionLayer{ .base = b.base, .bank = self.bank, .angles = self.angles });
            },
            .merge => try visual.merge(self.value),
            .embedding => try decoder.spliceInput(self.ex, if (self.ex.visual != null) self.value else null),
            .decoder => try decoder_ops.decoderBlock(Block.Stack{ .root = decoder, .ex = self.ex }, decoder_ops.decoder_layers[node.layer], self.value),
            .final => try decoder.final(self.ex, self.value),
            .readout => return self.readout(),
        };
        if (save) saved.seal(t.e);
    }

    fn readout(self: *Lowering) !void {
        const a = self.tape.a;
        const bank = self.bank;
        const head = &self.tape;
        const ex = self.ex;
        const losses = self.losses;
        const training = losses != null;
        const stats = &self.stats;
        const next = self.next;
        const tok = self.tok;
        const matrix = try bank.matrix(a, "lm_head", 2048, tokens.vocab_size);
        if (training) {
            if (next != null) return error.InvalidTrainingGraph;
            losses.?.* = try head.seedReadoutDevice(self.value, matrix, ex.labels);
            return;
        }
        const logits = try head.read((try head.linear(self.value, matrix, null)).v);
        if (next) |out| {
            if (training or ex.labels.len != 0) return error.InvalidArguments;
            var best: usize = 0;
            for (logits, 0..) |v, j| {
                if (!std.math.isFinite(v)) return error.NonfiniteLoss;
                if (v > logits[best]) best = j;
            }
            out.* = @intCast(best);
            return;
        }
        for (ex.labels, 0..) |label, i| {
            const row = logits[i * tokens.vocab_size ..][0..tokens.vocab_size];
            var best: usize = 0;
            for (row, 0..) |v, j| {
                if (v > row[best]) best = j;
            }
            const target: usize = @intCast(label);
            if (i == 0 and ex.labels.len == 2) if (tok) |tokenizer| {
                const actual = try tokenizer.decode(a, &.{@intCast(best)});
                const wanted = try tokenizer.decode(a, &.{label});
                stats.single_token = 1;
                stats.trimmed_first = @intFromBool(std.mem.eql(u8, std.mem.trim(u8, actual, " \t\r\n"), std.mem.trim(u8, wanted, " \t\r\n")));
            };
            stats.correct += @intFromBool(best == target);
            const gap = row[best] - row[target];
            var sum: f64 = 0;
            for (row) |z| sum += @exp(z - row[best]);
            stats.nll += gap + @log(sum);
        }
        if (!std.math.isFinite(stats.nll)) return error.NonfiniteLoss;
        stats.exact = @intFromBool(stats.correct == stats.labels);
    }
};

fn execute(a: A, bank: *Bank, bound: plans.Bound, ex: Example, losses: ?*Buffer, tok: ?Tokenizer, next: ?*i32) !Metrics {
    const training = losses != null;
    defer if (!training) bank.engine.finishInvocation();
    if (bound.plan.readout != .features or (ex.visual != null) != (bound.plan.input == .multimodal)) return error.InvalidTrainingGraph;
    const grid = if (ex.visual) |img| img.grid else null;
    const key = @import("../plan/root.zig").key("live-adapter", &.{
        ex.ids.len,                               ex.labels.len,                        @intFromBool(training),                                            @intFromBool(next != null),
        if (grid) |g| g.height else 0,            if (grid) |g| g.width else 0,         if (ex.visual) |img| img.plan.visual_spans[0].token_offset else 0, @intFromBool(bound.plan.targets.vision),
        @intFromBool(bound.plan.targets.decoder), @backingInt(bank.engine.activations), @backingInt(bank.engine.expert_schedule),                          bound.rank,
    });
    const program = try bank.programs.blockProgram(a, &bound.plan, .{
        .key = key,
        .images = @intFromBool(ex.visual != null),
        .vision_depth = 27,
        .decoder_depth = decoder_ops.layers,
        .backward = training,
        .activations = bank.engine.activations,
    });
    defer program.deinit(a);
    var binding = Lowering{ .tape = .{ .a = a, .e = bank.engine }, .bank = bank, .ex = ex, .losses = losses, .tok = tok, .next = next, .stats = .{ .labels = ex.labels.len, .records = 1 } };
    var execution = try blocks.Execution(Lowering).init(a, program, &binding, &binding.tape.reverse_plan);
    defer execution.deinit(a);
    try resident.run(&bank.programs, bank.compute, key, program.nodes.len, &execution);
    return binding.stats;
}

const Graph = @import("ml").graph.training;
const Step = struct {
    a: A,
    bank: *Bank,
    bound: plans.Bound,
    ex: Example,
    step: usize,
    lr: f32,
    pub fn lossAndVjp(d: *Step, _: usize) !Buffer {
        try d.bank.zero();
        var losses: Buffer = .{};
        _ = try execute(d.a, d.bank, d.bound, d.ex, &losses, null, null);
        return losses;
    }
    pub fn reduceAndClip(d: *Step, _: Graph.Reduction, losses: Buffer) !Buffer {
        return d.bank.reduceAndClip(losses);
    }
    pub fn applyGuarded(d: *Step, token: Buffer) !void {
        try d.bank.update(d.step, d.lr, token);
    }
    pub fn report(d: *Step, token: Buffer) !Graph.Update.Result {
        return d.bank.reportUpdate(token);
    }
};
const Dir = std.Io.Dir;
const writer = @import("safetensors_checkpoint.zig");
// Initializing weights never executes the model or mutates the optimizer.
// Join both workers before checkpoint validation or releasing the mappings.
fn loadIdentity(io: std.Io, a: A, bank: *Bank, base: @import("qwen4_head.zig").Head, bound: plans.Bound) !struct { [64]u8, [64]u8 } {
    const input = try bound.resolveDigest(a, base);
    defer a.free(input.parts);
    const Head = @TypeOf(base);
    var head: ?std.Io.Future([64]u8) = io.concurrent(Head.digest, .{base}) catch null;
    errdefer if (head) |*f| {
        _ = f.cancel(io);
    };
    var targets: ?std.Io.Future([64]u8) = io.concurrent(plans.Bound.DigestInput.compute, .{input}) catch null;
    errdefer if (targets) |*f| {
        _ = f.cancel(io);
    };
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        defer bank.engine.finishInvocation();
        var tape = Tape{ .a = arena.allocator(), .e = bank.engine, .record = false };
        for (decoder_ops.decoder_layers) |spec| {
            const i = spec.index;
            const block = Block{ .t = &tape, .bank = bank, .base = try std.fmt.allocPrint(tape.a, "model.language_model.layers.{d}.mlp.", .{i}) };
            _ = try block.expertBank();
        }
    }
    return .{ if (head) |*f| f.await(io) else base.digest(), if (targets) |*f| f.await(io) else input.compute() };
}
pub fn run(init: std.process.Init, args: []const [:0]const u8) !void {
    if (args.len < 6) return error.InvalidArguments;
    const path = args[2];
    const scope = args[3];
    const data_path = args[4];
    const output = args[5];
    const a = init.arena.allocator();
    const io = init.io;
    var rank: u32 = 4;
    var steps: usize = 1;
    var expert_schedule: Graph.RoutedFeedForward.Schedule = .auto;
    var activations: Graph.ActivationPolicy = .retained;
    const generating = std.mem.eql(u8, args[1], "generate-live");
    var limit: usize = 8;
    const scoring = std.mem.eql(u8, args[1], "score-live");
    var eval_path: ?[]const u8 = null;
    var restart: ?[]const u8 = null;
    var rate: f32 = 1e-4;
    var i: usize = 6;
    while (i < args.len) : (i += 2) {
        if (i + 1 == args.len) return error.InvalidArguments;
        const val = args[i + 1];
        const option = args[i];
        if (std.mem.eql(u8, option, "--rank")) {
            rank = try std.fmt.parseInt(u32, val, 10);
        } else if (std.mem.eql(u8, option, "--expert-schedule")) {
            expert_schedule = std.meta.stringToEnum(Graph.RoutedFeedForward.Schedule, val) orelse return error.InvalidArguments;
        } else if (generating and std.mem.eql(u8, option, "--max-tokens")) {
            limit = try std.fmt.parseInt(usize, val, 10);
        } else if (scoring or generating) {
            return error.InvalidArguments;
        } else if (std.mem.eql(u8, option, "--activations")) {
            activations = std.meta.stringToEnum(Graph.ActivationPolicy, val) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, option, "--eval-dataset")) {
            eval_path = val;
        } else if (std.mem.eql(u8, option, "--resume-state")) {
            restart = val;
        } else if (std.mem.eql(u8, option, "--steps")) {
            steps = try std.fmt.parseInt(usize, val, 10);
        } else if (std.mem.eql(u8, option, "--learning-rate")) {
            rate = try std.fmt.parseFloat(f32, val);
        } else return error.InvalidArguments;
    }
    if (limit == 0 or limit > 32 or steps == 0 or steps > 1000000 or !(rate > 0 and rate < 1) or rank == 0 or rank > 64) return error.InvalidArguments;
    const base = try @import("qwen4_head.zig").Head.open(init.gpa, path);
    defer base.shards.deinit();
    const bound = try plans.bind(a, base, scope, rank);
    if (bound.plan.input == .features) return error.DetachedTrainingInput;
    var man = try @import("../models/manifest.zig").loadFromDir(init.gpa, path);
    defer man.deinit();
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromDir(init.gpa, .cwd(), io, man.tokenizer_json_path orelse return error.MissingTokenizer);
    defer hf.deinitSelf();
    const tok = hf.tokenizer();
    const examples = try Dataset.open(a, init.gpa, io, tok, data_path, bound.plan.targets.vision, generating);
    if (examples.entries.len == 0) return error.EmptyTrainingBatch;
    const validation = if (eval_path) |file| blk: {
        const ds = try Dataset.open(a, init.gpa, io, tok, file, bound.plan.targets.vision, false);
        if (ds.entries.len == 0) return error.EmptyEvaluationBatch;
        break :blk ds;
    } else null;
    const compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(init.gpa);
    var backend = compute.computeBackend();
    defer backend.deinit();
    const ctx = &compute.ctx;
    var blas = try @import("../ops/cuda/cublaslt.zig").CublasLt.open(ctx);
    defer blas.deinit();
    // loadIdentity preloads every expert bank. Select the arithmetic and
    // descriptor lifetime before initializing the engine or binding weights.
    const adapter = if (scoring or (generating and !std.mem.eql(u8, output, "-")))
        try readAdapterMetadata(a, io, output, bound)
    else
        null;
    if (adapter) |meta| {
        expert_schedule = try expert_schedule.forAdapter(meta.expert_schedule, native.ExpertBank.support(ctx));
    }
    var e = native.Engine{ .expert_schedule = expert_schedule, .activations = activations, .a = init.gpa, .ctx = ctx, .blas = &blas };
    defer e.deinit();
    try e.init();
    var bank = try Bank.init(a, base.shards, &e, compute, bound.projections, rank, 7);
    defer bank.deinit();
    if (generating and std.mem.eql(u8, output, "-")) {
        bank.params.clearRetainingCapacity();
        return generate(init, &bank, bound, examples, limit);
    }
    // Only optimizer state requires the complete frozen base. Resolve files on
    // the reader's owning thread, then overlap hashing with expert uploads.
    const shards = if (adapter == null) try state.BaseShards.resolve(init.gpa, base.shards) else null;
    defer if (shards) |s| s.deinit(init.gpa);
    var pending: ?std.Io.Future(state.Digest) = if (shards) |s| io.concurrent(state.BaseShards.compute, .{ s, io }) catch null else null;
    defer if (pending) |*task| {
        _ = task.await(io);
    };
    // Materialize the identity before running a forward or mutating any optimizer state.
    const digest, const projections = try loadIdentity(io, init.gpa, &bank, base, bound);
    if (adapter) |meta| {
        if (!std.mem.eql(u8, meta.base_head_sha256, &digest)) return error.BaseHeadMismatch;
        if (!std.mem.eql(u8, meta.base_projection_sha256, &projections)) return error.BaseProjectionMismatch;
        try bank.read(io, output, false);
        if (generating) return generate(init, &bank, bound, examples, limit);
        const report = try evaluate(init.gpa, &bank, bound, examples);
        const result = try std.json.Stringify.valueAlloc(a, report, .{});
        try std.Io.File.stdout().writeStreamingAll(io, result);
        return;
    }
    var stage = try @import("checkpoint_publication.zig").OwnedStagingDir.forNewOutput(init.gpa, io, output);
    defer stage.deinit();
    const frozen = if (pending) |*task| task.await(io) else shards.?.compute(io);
    pending = null;
    var hash = state.Hasher.init(.{});
    hash.update("full-base-v1");
    hash.update(&frozen);
    // The same expert schedule can select different dense products across
    // cuBLASLt versions. A changed reduction order alters the next update.
    const math = state.CudaMath.init(ctx.info, blas.version);
    math.bind(&hash);
    hash.update(switch (e.expert_schedule) {
        .auto => unreachable,
        .ordered_tiles => "adapter-adamw-clip-1-ordered-v7",
        .packed_tiles => "adapter-adamw-clip-1-resident-v6",
        .grouped => "adapter-adamw-clip-1-cublas-v6",
    });
    hash.update(&digest);
    hash.update(&projections);
    hash.update(bound.json);
    state.hashInt(&hash, u32, @bitCast(rate));
    for (examples.entries) |entry| hash.update(&entry.digest);
    const identity = state.finish(hash);
    const completed = if (restart) |file| try bank.checkpoint(io, file, @intCast(steps), identity, true) else 0;
    const before = try evaluate(init.gpa, &bank, bound, validation);
    const update_window = try @import("cuda_training_window.zig").Window.begin(ctx);
    for (completed..steps) |step| {
        var arena = std.heap.ArenaAllocator.init(init.gpa);
        defer arena.deinit();
        const ex = try examples.get(arena.allocator(), step % examples.entries.len);
        var d = Step{ .a = arena.allocator(), .ex = ex, .bank = &bank, .bound = bound, .step = step + 1, .lr = rate };
        // Success drains the stream with the post-update metrics.
        errdefer bank.engine.finishInvocation();
        const r = try (Graph.Update{}).executeResident(&d);
        std.debug.print("step={d} loss={d} norm={d} active={d}/{d}\n", .{ step + 1, r.loss, r.gradient_norm, bank.active_b, bound.projections.len });
    }

    try update_window.finish(ctx, steps - completed);
    const after = try evaluate(init.gpa, &bank, bound, validation);
    const out = stage.path;
    try bank.download();
    try writer.save(a, try std.fs.path.join(a, &.{ out, "adapter_model.safetensors" }), bank.tensors);
    try bank.read(io, out, true);
    _ = try bank.checkpoint(io, out, @intCast(steps), identity, false);
    const modules = try a.alloc([]const u8, bound.projections.len);
    for (modules, bound.projections) |*dest, p| dest.* = p.module;
    const config = try std.json.Stringify.valueAlloc(a, .{ .base_model_name_or_path = path, .peft_type = "LORA", .task_type = "CAUSAL_LM", .r = rank, .lora_alpha = rank, .bias = "none", .lora_dropout = 0, .inference_mode = true, .target_modules = modules }, .{});
    inline for (.{ "adapter_config.json", "plan.json" }, .{ config, bound.json }) |file, bytes| try Dir.cwd().writeFile(io, .{ .sub_path = try std.fs.path.join(a, &.{ out, file }), .data = bytes });
    try @import("cuda_lora_checkpoint.zig").writeResult(a, io, out, .{ .scope = scope, .rank = rank, .base_head_sha256 = &digest, .base_projection_sha256 = &projections, .base_shards_blake3 = &std.fmt.bytesToHex(frozen, .lower), .cuda_math = math, .steps = steps, .resumed_from = completed, .activations = activations, .expert_schedule = e.expert_schedule, .learning_rate = rate, .parameters = bank.values.len, .active = bank.active_b, .active_a = bank.active_a, .cuda = e.metrics, .device_peak_bytes = ctx.device_allocations.snapshot().physical_peak, .before = before, .after = after, .reload_exact = true });
    try stage.publish(output);
}
const state = @import("cuda_lora_state.zig");
test "CUDA frozen vocabulary LoRA Qwen4 live updates, evaluation and generation rebind images by grid" {
    const path = @import("antfly_platform").env.getenv("ANTFLY_QWEN4_CHECKPOINT") orelse return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const base = try @import("qwen4_head.zig").Head.open(gpa, path);
    defer base.shards.deinit();
    const bound = try plans.bind(a, base, "joint", 4);
    var man = try @import("../models/manifest.zig").loadFromDir(gpa, path);
    defer man.deinit();
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromDir(gpa, .cwd(), std.testing.io, man.tokenizer_json_path orelse return error.MissingTokenizer);
    defer hf.deinitSelf();
    const compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.create(gpa);
    var backend = compute.computeBackend();
    defer backend.deinit();
    var blas = try @import("../ops/cuda/cublaslt.zig").CublasLt.open(&compute.ctx);
    defer blas.deinit();
    var engine = native.Engine{ .expert_schedule = .ordered_tiles, .a = gpa, .ctx = &compute.ctx, .blas = &blas };
    defer engine.deinit();
    try engine.init();
    var bank = try Bank.init(a, base.shards, &engine, compute, bound.projections, bound.rank, 7);
    defer bank.deinit();
    const parts = [_]Message.ContentPart{ .{ .image = 0 }, .{ .text = "Color?" } };
    var inputs: [3]Example = undefined;
    for (&inputs, 0..) |*ex, i| {
        const pixels = try a.alloc(u8, 64 * 96 * 4);
        for (0..64 * 96) |j| @memcpy(pixels[4 * j ..][0..4], if (i == 0) &[_]u8{ 255, 0, 0, 255 } else &[_]u8{ 0, 0, 255, 255 });
        const bytes = try @import("antfly_image").png.encodeRgba(a, if (i == 2) 96 else 64, if (i == 2) 64 else 96, pixels);
        const messages = [_]Message{.{ .role = "user", .content = "", .content_parts = &parts, .image_bytes = &.{bytes} }};
        const prompt = try vision.buildPrompt(a, hf.tokenizer(), &messages, .off, tokens.max_ctx);
        ex.* = try Example.withPositions(a, prompt.ids, &.{123}, prompt);
        try std.testing.expectEqualSlices(i32, inputs[0].ids, ex.ids);
    }
    for (inputs, 1..) |ex, step| {
        var d = Step{ .a = a, .ex = ex, .bank = &bank, .bound = bound, .step = step, .lr = 1e-4 };
        errdefer engine.finishInvocation();
        const metrics = try (Graph.Update{}).executeResident(&d);
        try std.testing.expect(metrics.gradient_norm > 0);
    }
    var losses: [3]f64 = undefined;
    for (inputs, &losses) |ex, *loss| loss.* = (try execute(a, &bank, bound, ex, null, null, null)).nll;
    try std.testing.expect(losses[0] != losses[1]);
    for (inputs) |ex| {
        var token: i32 = undefined;
        _ = try execute(a, &bank, bound, try Example.withPositions(a, ex.ids, &.{}, ex.visual), null, null, &token);
        try std.testing.expect(token >= 0 and token < tokens.vocab_size);
    }
    const stats = bank.programs.snapshot();
    try std.testing.expectEqual(6, stats.misses);
    try std.testing.expectEqual(3, stats.hits);
    const blocks_cache = bank.programs.blocks orelse return error.MissingTrainingGraph;
    try std.testing.expectEqual(stats.hits, blocks_cache.hits);
    try std.testing.expectEqual(stats.misses, blocks_cache.misses);
}

fn evaluate(a: A, bank: *Bank, bound: plans.Bound, dataset: ?Dataset) !?Metrics {
    const examples = dataset orelse return null;
    var total = Metrics{};
    for (0..examples.entries.len) |i| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const ex = try examples.get(arena.allocator(), i);
        const r = try execute(arena.allocator(), bank, bound, ex, null, examples.tok, null);
        inline for (@typeInfo(Metrics).@"struct".field_names) |field| @field(total, field) += @field(r, field);
    }
    total.nll /= @as(f64, @floatFromInt(total.labels));
    std.debug.print("evaluation nll={d} exact={d}/{d} trimmed first label={d}/{d}\n", .{ total.nll, total.exact, total.records, total.trimmed_first, total.single_token });
    return total;
}
const AdapterMetadata = struct {
    base_head_sha256: []const u8,
    base_projection_sha256: []const u8,
    expert_schedule: Graph.RoutedFeedForward.Schedule = .auto,
};

fn readAdapterMetadata(a: A, io: std.Io, dir: []const u8, bound: plans.Bound) !AdapterMetadata {
    var folder = try Dir.cwd().openDir(io, dir, .{});
    defer folder.close(io);
    const plan = try folder.readFileAlloc(io, "plan.json", a, .limited(1 << 20));
    const config = try folder.readFileAlloc(io, "adapter_config.json", a, .limited(1 << 20));
    try bound.validate(try std.json.parseFromSliceLeaky(plans.Config, a, config, .{}), plan);
    const report = try folder.readFileAlloc(io, "result.json", a, .limited(1 << 20));
    return std.json.parseFromSliceLeaky(AdapterMetadata, a, report, .{ .ignore_unknown_fields = true });
}

// Greedy qualification path. Re-prefill each step so generation exercises
// exactly the same plan, visual splice and position IDs as the loss.
fn generate(init: std.process.Init, bank: *Bank, bound: plans.Bound, examples: Dataset, limit: usize) !void {
    for (0..examples.entries.len) |i| {
        var row = std.heap.ArenaAllocator.init(init.gpa);
        defer row.deinit();
        const prompt = try examples.get(row.allocator(), i);
        if (prompt.ids.len + limit - 1 > 256) return error.TrainingPrefixTooLong;
        var ids: [257]i32 = undefined;
        @memcpy(ids[0..prompt.ids.len], prompt.ids);
        var n = prompt.ids.len;
        var stop: ?i32 = null;
        for (0..limit) |_| {
            var arena = std.heap.ArenaAllocator.init(init.gpa);
            defer arena.deinit();
            const a = arena.allocator();
            const ex = try Example.withPositions(a, ids[0..n], &.{}, prompt.visual);
            var next: i32 = undefined;
            _ = try execute(a, bank, bound, ex, null, null, &next);
            if (next == tokens.turn_end or next == tokens.end_of_text) {
                stop = next;
                break;
            }
            ids[n] = next;
            n += 1;
        }
        const reply = ids[prompt.ids.len..n];
        var result = std.heap.ArenaAllocator.init(init.gpa);
        defer result.deinit();
        const a = result.allocator();
        const content = if (reply.len == 0) "" else try examples.tok.decode(a, reply);
        const json = try std.json.Stringify.valueAlloc(a, .{ .ids = reply, .text = content, .stop = stop }, .{});
        try std.Io.File.stdout().writeStreamingAll(init.io, json);
        try std.Io.File.stdout().writeStreamingAll(init.io, "\n");
    }
}
