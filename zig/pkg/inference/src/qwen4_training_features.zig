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

//! Teacher-force the final assistant turn through the deployed ModelOpt decoder.
const std = @import("std");
const manifest = @import("models/manifest.zig");
const qwen = @import("architectures/qwen4_session.zig");
const core = @import("architectures/qwen4_graph.zig");
const Device = @import("ops/cuda/hybrid_decode.zig").Device;
const Buffer = @import("ops/cuda/buffer.zig").DeviceBuffer;
const HF = @import("inference_hf_tokenizer").HfTokenizer;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Message = @import("pipelines/generation.zig").Message;
const Decode = core.Graph(Device);
const width = 2048;

fn capture(a: std.mem.Allocator, io: std.Io, gpu: *Device, model: *core.Model, tok: Tokenizer, line: []const u8, out: std.Io.File) !void {
    const record = try std.json.parseFromSlice(struct { messages: []const struct { role: []const u8, content: []const u8 } }, a, line, .{});
    defer record.deinit();
    const turns = record.value.messages;
    if (turns.len < 2) return error.InvalidTrainingConversation;
    const reply = turns[turns.len - 1];
    const content = try @import("jinja").Eval.trimWhitespace(reply.content);
    if (!std.mem.eql(u8, reply.role, "assistant") or content.len == 0) return error.InvalidTrainingConversation;
    const messages = try a.alloc(Message, turns.len - 1);
    defer a.free(messages);
    for (messages, turns[0..messages.len]) |*dest, turn| dest.* = .{ .role = turn.role, .content = turn.content };
    const prompt = try qwen.prompt(a, tok, messages, .off, core.max_ctx);
    defer a.free(prompt);
    var tokens: std.ArrayList(i32) = .empty;
    defer tokens.deinit(a);
    try tokens.appendSlice(a, prompt);
    try qwen.appendTextIds(a, tok, &tokens, content);
    try tokens.append(a, core.turn_end);
    const capacity = tokens.items.len - 1;
    if (capacity > core.max_ctx) return error.InferenceInputTokensExceeded;
    const layout = try Decode.Layout.init(@intCast(prompt.len), @intCast(capacity));
    const labels = tokens.items[prompt.len..];
    const hidden = try a.alloc([width]f32, labels.len);
    defer a.free(hidden);
    var captured = try Buffer.allocWithPurpose(&gpu.ctx, std.mem.sliceAsBytes(hidden).len, .command_workspace);
    defer captured.free(&gpu.ctx);
    const slab = try gpu.allocateWithPurpose(layout.total(), .command_workspace);
    defer gpu.free(slab);
    var graph = layout.bind(gpu, model, slab, true);
    graph.dense_staging = gpu.dense_staging;
    defer gpu.sync() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    try gpu.clear(graph.states, layout.state);
    try gpu.clear(graph.pos, 4);
    try gpu.upload(graph.tokens, std.mem.sliceAsBytes(prompt));
    try gpu.upload(graph.reference, std.mem.sliceAsBytes(tokens.items));
    try graph.forward(@intCast(prompt.len));

    const decode = if (labels.len > 1) try graph.capture(1) else null;
    defer if (decode) |exec| gpu.ctx.destroyGraphExec(exec);
    const vector = Buffer{ .ptr = graph.headInput(), .len = width * 4, .borrowed = true };
    for (0..labels.len) |index| {
        if (index != 0) try gpu.ctx.launchGraph(decode.?);
        const row = try captured.borrowRange(index * vector.len, vector.len);
        try row.copyFromDevice(&gpu.ctx, vector, vector.len);
    }
    try captured.copyToHost(&gpu.ctx, std.mem.sliceAsBytes(hidden));
    try gpu.sync();
    // One little-endian i32 target followed by its preceding F32 hidden row.
    for (labels, hidden) |label, *row| {
        try out.writeStreamingAll(io, std.mem.asBytes(&label));
        try out.writeStreamingAll(io, std.mem.asBytes(row));
    }
}

pub const Dataset = struct {
    input: []const u8,
    output: []const u8,
    durable: bool = false,
    world: @import("ops/cuda/data_parallel.zig").World = .{},
};

pub fn writeDatasets(a: std.mem.Allocator, io: std.Io, model_dir: []const u8, datasets: []const Dataset) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var man = try manifest.loadFromDir(a, model_dir);
    defer man.deinit();
    if (!core.nvfp4.matchesRelease(a, &man)) return error.UnsupportedRelease;
    const hf = try HF.loadFromDir(a, .cwd(), io, man.tokenizer_json_path orelse return error.MissingTokenizer);
    defer hf.deinitSelf();
    var gpu: Device = undefined;
    try gpu.initWithNvfp4(a, true);
    defer gpu.deinit();
    var model = core.Model{ .modelopt = try core.nvfp4.load(a, arena.allocator(), &man, &gpu) };
    if (model.modelopt.needs_dense_staging) gpu.dense_staging = try gpu.allocateWithPurpose(core.nvfp4.dense_staging_bytes, .command_workspace);

    var completed: usize = 0;
    errdefer for (datasets[0..completed]) |dataset| std.Io.Dir.cwd().deleteFile(io, dataset.output) catch {};
    for (datasets) |dataset| {
        const data = try std.Io.Dir.cwd().readFileAlloc(io, dataset.input, a, .limited(64 << 20));
        defer a.free(data);
        const out = try std.Io.Dir.cwd().createFile(io, dataset.output, .{ .exclusive = true });
        errdefer std.Io.Dir.cwd().deleteFile(io, dataset.output) catch {};
        defer out.close(io);
        var lines = std.mem.splitScalar(u8, data, '\n');
        // Consecutive records preserve the original token order when each
        // worker maps the shards in rank order, even for variable replies.
        var total: usize = 0;
        while (lines.next()) |line| {
            if (std.mem.trim(u8, line, " \r\t").len != 0) total += 1;
        }
        lines.reset();
        const w = dataset.world;
        const begin = (total * w.rank + w.size - 1) / w.size;
        const end = (total * (w.rank + 1) + w.size - 1) / w.size;
        var count: usize = 0;
        var line_no: usize = 0;
        while (lines.next()) |line| {
            line_no += 1;
            if (std.mem.trim(u8, line, " \r\t").len == 0) continue;
            count += 1;
            if (count <= begin or count > end) continue;
            capture(a, io, &gpu, &model, hf.tokenizer(), line, out) catch |err| {
                std.log.err("{s}:{d}: {s}", .{ dataset.input, line_no, @errorName(err) });
                return err;
            };
        }
        if (count == 0) return error.EmptyTrainingDataset;
        if (dataset.durable) try out.sync(io);
        completed += 1;
    }
}

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    if (args.len < 4 or args.len % 2 != 0) {
        std.debug.print("usage: {s} MODEL_DIR INPUT.jsonl FEATURES.bin [INPUT.jsonl FEATURES.bin ...]\n", .{args[0]});
        return error.InvalidArguments;
    }
    const datasets = try arena.alloc(Dataset, (args.len - 2) / 2);
    for (datasets, 0..) |*dataset, index| {
        dataset.* = .{ .input = args[2 + index * 2], .output = args[3 + index * 2] };
    }
    try writeDatasets(init.gpa, init.io, args[1], datasets);
}
