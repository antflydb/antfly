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

const std = @import("std");
const internal = @import("inference_internal");
const service = internal.server.gemmarilla;
const file = internal.util.c_file;
const Serving = enum { single, jsonl };
const a = std.heap.c_allocator;

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    var weights = args.next() orelse return error.MissingWeights;
    var cuda = false;
    var serve: Serving = .single;
    while (true) {
        if (std.mem.eql(u8, weights, "--cuda")) {
            cuda = true;
        } else if (std.mem.eql(u8, weights, "--serve")) {
            if (serve != .single) return error.InvalidArgument;
            serve = .jsonl;
        } else break;
        weights = args.next() orelse return error.MissingWeights;
    }
    const input = args.next() orelse return error.MissingVectors;
    const option = args.next();
    if (std.mem.eql(u8, weights, "--extract-verified")) {
        const head = option orelse return error.MissingSpanHead;
        return dispatch(init.io, .{ .encoder = input, .head = head, .policy = .verified, .cuda = cuda }, serve, &args);
    }
    const lengths = if (option) |flag| std.mem.eql(u8, flag, "--counts") else false;
    const policy: service.Policy = if (std.mem.eql(u8, input, "--ask-required")) .required else if (std.mem.eql(u8, input, "--ask-gain")) .gain else if (std.mem.eql(u8, input, "--ask-window")) .always else .learned;
    const hybrid = policy != .learned or std.mem.eql(u8, input, "--ask-copy");
    const ask = hybrid or std.mem.eql(u8, input, "--ask");
    const generate = if (option) |flag| std.mem.eql(u8, flag, "--decode") else false;
    if (!ask and option != null and !lengths and !generate) return error.InvalidArgument;
    if (ask) {
        const encoder = option orelse return error.MissingEncoder;
        const head = if (hybrid) args.next() orelse return error.MissingSpanHead else null;
        return dispatch(init.io, .{
            .encoder = encoder,
            .head = head,
            .policy = policy,
            .cuda = cuda,
            .generation = .{
                .weights = weights,
                .decoder = args.next() orelse return error.MissingDecoder,
                .prompts = args.next() orelse return error.MissingPromptFile,
                .task = args.next() orelse return error.MissingTask,
            },
        }, serve, &args);
    }
    const pooled = try service.Weights.create(init.io, weights, cuda);
    defer pooled.destroy();
    const reader = pooled.reader;
    if (serve != .single) return error.InvalidArgument;
    const d = reader.config().embedding_dim;
    const data = try file.readFileMax(a, input, 512 * 1024 * 1024);
    defer a.free(data);
    if (data.len == 0 or data.len % (d * 4) != 0) return error.BadRowSize;
    const rows = std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(data)));
    var counts = std.ArrayList(usize).empty;
    defer counts.deinit(a);
    if (lengths) {
        while (args.next()) |count| try counts.append(a, try std.fmt.parseInt(usize, count, 10));
    } else try counts.append(a, rows.len / d - 1);
    var total: usize = 0;
    for (counts.items) |count| {
        if (count == 0 or count > 4096) return error.BadDocumentCount;
        total = try std.math.add(usize, total, count + 1);
    }
    if (total != rows.len / d) return error.BadDocumentCount;
    const stdout = std.Io.File.stdout();
    var start: usize = 0;
    for (counts.items) |count| {
        const end = start + (count + 1) * d;
        const memory = try reader.read(&pooled.plan_cache, &pooled.cb, a, rows[start + d .. end], rows[start..][0..d]);
        defer a.free(memory);
        start = end;
        if (generate) {
            if (reader == .qwen) return error.ExpectedGemmarilla;
            const decoder = args.next() orelse return error.MissingDecoder;
            const prompt = args.next() orelse return error.MissingPrompt;
            const limit = try std.fmt.parseInt(usize, args.next() orelse return error.MissingTokenLimit, 10);
            if (args.next() != null or limit == 0 or limit > 512) return error.InvalidArgument;
            const bytes = try file.readFileMax(a, prompt, 128 * 1024);
            defer a.free(bytes);
            var parsed = try std.json.parseFromSlice([]const i64, a, bytes, .{});
            defer parsed.deinit();
            const ids = try pooled.decodeRows(decoder, parsed.value, memory, limit);
            defer a.free(ids);
            const json = try std.json.Stringify.valueAlloc(a, ids, .{});
            defer a.free(json);
            try stdout.writeStreamingAll(init.io, json);
            try stdout.writeStreamingAll(init.io, "\n");
        } else try stdout.writeStreamingAll(init.io, std.mem.sliceAsBytes(memory));
    }
}

fn dispatch(io: std.Io, config: service.Config, serve: Serving, args: *std.process.Args.Iterator) !void {
    const model = try service.Service.create(io, config);
    defer model.destroy();
    const runner = Runner{ .io = io, .model = model };
    if (serve == .single) {
        const question = args.next() orelse return error.MissingQuestion;
        var docs = std.ArrayList([]const u8).empty;
        defer docs.deinit(a);
        while (args.next()) |doc| try docs.append(a, doc);
        return runner.answer(.{ .question = question, .documents = docs.items });
    }
    if (args.next() != null) return error.InvalidArgument;
    const buf = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(buf);
    var stdin = std.Io.File.stdin().readerStreaming(io, buf);
    while (try stdin.interface.takeDelimiter('\n')) |line| {
        runner.handle(line) catch |err| {
            if (err == error.WriteFailed) return err;
            const msg = try std.json.Stringify.valueAlloc(a, .{ .@"error" = @errorName(err) }, .{});
            defer a.free(msg);
            try writeLine(io, msg);
        };
    }
}

fn writeLine(io: std.Io, output: []const u8) !void {
    try std.Io.File.stdout().writeStreamingAll(io, output);
    try std.Io.File.stdout().writeStreamingAll(io, "\n");
}

const Runner = struct {
    io: std.Io,
    model: *service.Service,
    fn handle(self: Runner, line: []const u8) !void {
        var parsed = try std.json.parseFromSlice(service.Request, a, line, .{});
        defer parsed.deinit();
        try self.answer(parsed.value);
    }

    fn answer(self: Runner, request: service.Request) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const result = try self.model.infer(self.io, tmp, request, null, .{}, .{ .io = self.io, .native_call_policy = .in_process }, null);
        try writeLine(self.io, try std.json.Stringify.valueAlloc(tmp, result, .{ .emit_null_optional_fields = false }));
    }
};
