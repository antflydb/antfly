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

//! Local Qwen Memorilla inference. One managed model pair per JSONL stream.
const std = @import("std");
const inference = @import("inference_internal");
const common = inference.server.memorilla;
const dispatch = inference.server.memorilla_dispatch;
const Manager = inference.server.model_manager.ModelManager;
const Limits = inference.runtime.tier.memory.Limits;
const a = std.heap.c_allocator;

const usage =
    \\antfly-memorilla --cuda|--metal BUDGET_GIB MODE ENCODER DECODER READER [RELEASED_READER] [--playground]
    \\  --released   Read stored document embeddings with the released reader (CUDA).
    \\  --copy       Read text with a merged encoder and copy head (CUDA).
    \\  --hybrid     Compose a copy or span bundle with RELEASED_READER (CUDA or Metal).
    \\Read one JSON request per line from stdin. See scripts/memorilla/README.md.
    \\
;

fn emit(io: std.Io, value: anytype) !void {
    const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(bytes);
    const stdout = std.Io.File.stdout();
    try stdout.writeStreamingAll(io, bytes);
    try stdout.writeStreamingAll(io, "\n");
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const flag = args.next() orelse "--help";
    if (std.mem.eql(u8, flag, "--help")) return std.Io.File.stdout().writeStreamingAll(io, usage);
    const backend: inference.backends.BackendType = if (std.mem.eql(u8, flag, "--cuda")) .cuda else if (std.mem.eql(u8, flag, "--metal")) .metal else return error.InvalidArgument;
    const gib = 1024 * 1024 * 1024;
    const cap = try std.math.mul(usize, try std.fmt.parseInt(usize, args.next() orelse return error.MissingMemoryBudget, 10), gib);
    if (cap == 0) return error.InvalidMemoryBudget;
    const mode = args.next() orelse return error.MissingReaderKind;
    const kind: common.Profile.ReaderKind = if (std.mem.eql(u8, mode, "--released")) .released else if (std.mem.eql(u8, mode, "--copy")) .encoder_lora_research else if (std.mem.eql(u8, mode, "--hybrid")) .hybrid_research else return error.InvalidArgument;
    if (backend == .metal and kind != .hybrid_research) return error.UnsupportedMemorillaBackend;
    const profile = common.Profile{
        .name = @tagName(kind),
        .reader_kind = kind,
        .encoder = args.next() orelse return error.MissingEncoder,
        .decoder = args.next() orelse return error.MissingDecoder,
        .memory_module_path = args.next() orelse return error.MissingReader,
        .released_memory_module_path = if (kind == .hybrid_research) args.next() orelse return error.MissingReleasedReader else null,
    };
    const playground = if (args.next()) |option| blk: {
        if (kind != .hybrid_research or !std.mem.eql(u8, option, "--playground") or args.next() != null) return error.InvalidArgument;
        break :blk true;
    } else false;
    const reader = try dispatch.Reader.open(a, io, profile, backend);
    defer reader.close();
    const limits = Limits{
        .host_limit_bytes = cap,
        .backend_limit_bytes = cap,
        .combined_limit_bytes = cap,
        .kv_limit_bytes = @min(cap, 2 * gib),
        .scratch_limit_bytes = @min(cap, 16 * gib),
    };
    var sessions = inference.backends.SessionManager.initWithIo(a, io);
    sessions.preferred_backends = if (backend == .metal) &.{.metal} else &.{.cuda};
    sessions.required_backend = backend;
    sessions.native_call_policy = .in_process;
    var manager = Manager.init(a, sessions);
    defer manager.deinit();
    manager.configureServingPolicy(.{});
    manager.configureAdmissionLimits(limits);
    manager.configureProcessMemoryLimit(cap, .explicit);
    manager.configureModelCache(600_000, 4);
    try manager.ensureResourceOwnerReady();
    const control = inference.InferenceExecutionControl{ .io = io, .native_call_policy = .in_process };
    const buf = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(buf);
    var stdin = std.Io.File.stdin().readerStreaming(io, buf);
    while (try stdin.interface.takeDelimiter('\n')) |line| {
        if (playground) {
            playgroundRequest(io, reader, &manager, line, limits, control) catch |err|
                try emit(io, .{ .@"error" = @errorName(err) });
            continue;
        }
        const parsed = std.json.parseFromSlice(dispatch.Request, a, line, .{}) catch |err| {
            try emit(io, .{ .@"error" = @errorName(err) });
            continue;
        };
        defer parsed.deinit();
        var response = reader.generate(io, &manager, parsed.value, limits, .{}, control) catch |err| {
            try emit(io, .{ .@"error" = @errorName(err) });
            continue;
        };
        defer response.deinit();
        switch (response) {
            .released => |result| try emit(io, .{ .answer = result.generation.text, .token_ids = result.generation.token_ids }),
            .copied => |result| try emit(io, .{ .answer = result.generation.text, .token_ids = result.generation.token_ids, .citations = result.citations.items }),
            .hybrid => |result| try emit(io, .{ .answer = result.generation.text, .token_ids = result.generation.token_ids, .citations = result.citations.items, .record_gate = result.record_gate, .context_source = result.context_source }),
        }
    }
}

// A private, tagged JSONL protocol keeps vector production and diagnostics
// out of the public generate endpoint and the ordinary runner's requests.
const PlaygroundRequest = union(enum) {
    embed: struct { question: []const u8, documents: []const []const u8 = &.{} },
    generate: dispatch.Request,
};

fn playgroundRequest(io: std.Io, reader: dispatch.Reader, manager: *Manager, line: []const u8, limits: Limits, control: inference.InferenceExecutionControl) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    switch (try std.json.parseFromSliceLeaky(PlaygroundRequest, tmp, line, .{})) {
        .embed => |req| {
            var features = try reader.embed(io, manager, req.question, req.documents, limits, control);
            defer features.deinit();
            const width = features.question_fp16.len;
            const rows = try tmp.alloc([]f32, features.document_count + 1);
            for (rows, 0..) |*row, i| {
                const source = if (i == 0) features.question_fp16 else features.documents_fp16[(i - 1) * width ..][0..width];
                row.* = try tmp.alloc(f32, width);
                for (row.*, source) |*dst, value| dst.* = value;
            }
            try emit(io, .{ .model_identity = @as([]const u8, &features.producer.identity), .question = rows[0], .embeddings = rows[1..] });
        },
        .generate => |req| {
            var trace = dispatch.Trace{ .arena = tmp };
            var traced = reader;
            traced.trace = &trace;
            var response = try traced.generate(io, manager, req, limits, .{}, control);
            defer response.deinit();
            const r = response.hybrid;
            try emit(io, .{
                .text = r.generation.text,
                .token_ids = r.generation.token_ids,
                .finish_reason = r.generation.finish_reason,
                .usage = .{ .prompt_tokens = r.generation.prompt_tokens, .completion_tokens = r.generation.tokens_used },
                .context_source = r.context_source,
                .memory_tokens = r.memory_tokens,
                .record_gate = r.record_gate,
                .answer_guard = r.answer_guard,
                .canonicalized = r.canonicalized,
                .citations = r.citations.items,
                .diagnostics = trace.data,
            });
        },
    }
}
