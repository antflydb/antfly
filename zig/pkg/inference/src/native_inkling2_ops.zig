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

//! `inkling2-ops <model dir> <prompt> [--backend metal|cuda] [--max-tokens N]`:
//! greedy Inkling 2 decode through `architectures/inkling2_ops.zig`, one
//! token per step (the prompt too). It prints the generated ids and text,
//! so a run can be checked token for token against the resident session's
//! `chat` with thinking off.

const std = @import("std");
const build_options = @import("build_options");
const ops = @import("ops/ops.zig");
const compute_factory = @import("backends/compute_factory.zig");
const native = @import("ops/native_compute.zig");
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const inkling2 = @import("architectures/inkling2_ops.zig");
const chat = @import("architectures/inkling2_chat.zig");
const generation = @import("pipelines/generation.zig");
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;
const MetalWeights = if (build_options.enable_metal) @import("ops/gpu_hosted_store.zig").WeightStore else void;

const Backend = enum { metal, cuda };

const Opened = struct {
    cb: ops.ComputeBackend,
    native_store: ?*native.WeightStore = null,
    cuda_compute: if (build_options.enable_cuda) ?*CudaCompute else void = if (build_options.enable_cuda) null else {},
    metal_store: if (build_options.enable_metal) ?*MetalWeights else void = if (build_options.enable_metal) null else {},

    fn close(self: *Opened, allocator: std.mem.Allocator) void {
        if (comptime build_options.enable_cuda) {
            if (self.cuda_compute) |compute| compute_factory.closeCuda(allocator, compute) else self.cb.deinit();
        } else self.cb.deinit();
        if (self.native_store) |store| {
            store.deinitOwned();
            allocator.destroy(store);
        }
        if (comptime build_options.enable_metal) if (self.metal_store) |store| compute_factory.closeMetalWeights(allocator, store);
    }
};

/// A backend with no named weights: the forward uploads what it reads from
/// the mapped checkpoint itself.
fn open(allocator: std.mem.Allocator, io: std.Io, backend: Backend) !Opened {
    switch (backend) {
        .cuda => {
            if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
            const store = try allocator.create(native.WeightStore);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
            errdefer store.deinitOwned();
            const compute = try compute_factory.createCuda(allocator, .{}, .causal_transformer, .{}, .dynamic);
            errdefer compute_factory.closeCuda(allocator, compute);
            try compute.attachLazyHostStore(store);
            return .{ .cb = try compute_factory.acquireCuda(compute, null), .native_store = store, .cuda_compute = compute };
        },
        .metal => {
            if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
            const store = try allocator.create(MetalWeights);
            errdefer allocator.destroy(store);
            store.* = .{ .allocator = allocator, .prefix = "", .lazy_weights = .empty, .tensor_store = null };
            errdefer compute_factory.closeMetalWeights(allocator, store);
            const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{});
            return .{ .cb = cb, .metal_store = store };
        },
    }
}

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) {
        std.debug.print("usage: inkling2-ops <model dir> <prompt> [--backend metal|cuda] [--max-tokens N]\n", .{});
        return error.InvalidArguments;
    }
    const dir = args[0];
    const prompt_text = args[1];
    var backend: Backend = if (build_options.enable_cuda) .cuda else .metal;
    var max_tokens: usize = 32;
    var i: usize = 2;
    while (i + 1 < args.len) : (i += 2) {
        if (std.mem.eql(u8, args[i], "--backend")) {
            backend = std.meta.stringToEnum(Backend, args[i + 1]) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, args[i], "--max-tokens")) {
            max_tokens = try std.fmt.parseInt(usize, args[i + 1], 10);
        } else return error.InvalidArguments;
    }
    const tokenizer_path = try std.fs.path.join(allocator, &.{ dir, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    const tokenizer_bytes = try std.Io.Dir.cwd().readFileAlloc(io, tokenizer_path, allocator, .unlimited);
    defer allocator.free(tokenizer_bytes);
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(allocator, tokenizer_bytes);
    defer hf.deinitSelf();
    const tokenizer = hf.tokenizer();
    const messages = [_]generation.Message{.{ .role = "user", .content = prompt_text }};
    const prompt = try chat.Prompt.init(allocator, tokenizer, &messages, .{}, false);
    defer prompt.deinit(allocator);
    if (prompt.media.len != 0) return error.InvalidArguments;
    const turn_end = try chat.turnEndToken(allocator, tokenizer);

    var source = try checkpoint.Checkpoint.open(allocator, dir);
    defer source.deinit();
    var opened = try open(allocator, io, backend);
    defer opened.close(allocator);
    const cb = &opened.cb;
    var model = inkling2.Model.load(cb, allocator, &source) catch |err| {
        std.log.err("inkling2 ops: loading weights failed: {s}", .{@errorName(err)});
        return err;
    };
    defer model.deinit(cb);
    var seq = try inkling2.Sequence.init(cb, allocator, &model, @intCast(prompt.suffix.len + max_tokens + 1));
    defer seq.deinit(cb);

    const now = @import("antfly_platform").time.monotonicNs;
    const started = now();
    var next: u32 = 0;
    for (prompt.suffix) |id| {
        const logits = try inkling2.step(cb, allocator, &model, &seq, @intCast(id));
        defer cb.free(logits);
        next = try inkling2.greedy(cb, allocator, &model, logits);
    }
    const prefilled = now();
    var out: std.ArrayList(u32) = .empty;
    defer out.deinit(allocator);
    while (out.items.len < max_tokens) {
        try out.append(allocator, next);
        if (next == turn_end) break;
        const logits = try inkling2.step(cb, allocator, &model, &seq, next);
        defer cb.free(logits);
        next = try inkling2.greedy(cb, allocator, &model, logits);
    }
    const decode_ns = now() - prefilled;
    std.debug.print("inkling2-ops: backend={s} prompt_tokens={d} prefill_s={d:.2} decode_tok_per_s={d:.3}\nids:", .{
        @tagName(backend),
        prompt.suffix.len,
        @as(f64, @floatFromInt(prefilled - started)) / 1e9,
        @as(f64, @floatFromInt(out.items.len)) / (@as(f64, @floatFromInt(@max(decode_ns, 1))) / 1e9),
    });
    for (out.items) |id| std.debug.print(" {d}", .{id});
    std.debug.print("\ntext: ", .{});
    for (out.items, 0..) |id, index| {
        const piece = try tokenizer.decodeToken(allocator, @intCast(id), index == 0);
        defer allocator.free(piece);
        std.debug.print("{s}", .{piece});
    }
    std.debug.print("\n", .{});
}
