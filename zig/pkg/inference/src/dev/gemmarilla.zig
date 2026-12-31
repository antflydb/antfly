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
const direct = @import("direct.zig");
const trainer = @import("../finetune/gemmarilla.zig");
const supervision = @import("../finetune/gemmarilla_answer.zig");
const service = @import("../server/gemmarilla_service.zig");
const file = @import("../util/c_file.zig");
const A = std.mem.Allocator;
const checkpoint = @import("../models/gemmarilla_checkpoint.zig");
const projection = @import("../models/gemmarilla_projection.zig");

pub const Example = struct {
    vectors: []const u8,
    question: ?[]const u8 = null,
    documents: ?[]const []const u8 = null,
    evidence: []const usize = &.{},
    prompt_ids: []const i64 = &.{},
    answer_ids: []const i64 = &.{},

    pub fn readVectors(item: Example, temp: A) ![]const f32 {
        if (std.mem.indexOfScalar(u8, item.vectors, 0) != null) return error.InvalidVectorPath;
        const bytes = try file.readFileMax(temp, item.vectors, 4097 * projection.input * 4);
        if (bytes.len % (projection.input * 4) != 0) return error.InvalidTrainingVectors;
        return std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(bytes)));
    }
};

pub const Sample = struct {
    line: []const u8,
    item: Example,
    rows: []const f32,
    rival: ?supervision.Rival = null,
};

/// Pairs are consecutive records in the ordinary answer JSONL format.
/// Validate both records before either contributes a training update.
pub fn readGroup(tmp: A, lines: *std.mem.TokenIterator(u8, .scalar), weight: ?f32) !?[]const Sample {
    const first = lines.next() orelse return null;
    const samples = try tmp.alloc(Sample, if (weight != null) 2 else 1);
    for (samples, 0..) |*sample, i| {
        const line = if (i == 0) first else lines.next() orelse return error.IncompleteCounterfactualPair;
        const item = try std.json.parseFromSliceLeaky(Example, tmp, line, .{});
        sample.* = .{ .line = line, .item = item, .rows = try item.readVectors(tmp) };
    }
    if (weight) |w| {
        var members: [2]supervision.Member = undefined;
        for (samples, &members) |s, *m| m.* = .{ .rows = s.rows, .prompt = s.item.prompt_ids, .answer = s.item.answer_ids };
        const pair = try supervision.validatePair(tmp, members, w);
        for (samples, pair) |*s, r| s.rival = r;
    }
    return samples;
}

pub fn train(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    var full_reader = false;
    if (args.rest.len < 2) return error.MissingDatasetOrOutput;
    var lr: f32 = 1e-5;
    var epochs: usize = 1;
    var weight: ?f32 = null;
    var decoder: ?[]const u8 = null;
    var resume_path: ?[]const u8 = null;
    var i: usize = 2;
    while (i < args.rest.len) : (i += 1) {
        if (std.mem.eql(u8, args.rest[i], "--full-reader")) {
            full_reader = true;
            continue;
        }
        if (i + 1 == args.rest.len) return error.MissingArgument;
        const key = args.rest[i];
        const val = args.rest[i + 1];
        i += 1;
        if (std.mem.eql(u8, key, "--epochs")) {
            epochs = try std.fmt.parseInt(usize, val, 10);
        } else if (std.mem.eql(u8, key, "--lr")) {
            lr = try std.fmt.parseFloat(f32, val);
        } else if (std.mem.eql(u8, key, "--counterfactual-weight")) {
            weight = try std.fmt.parseFloat(f32, val);
            if (!std.math.isFinite(weight.?) or weight.? < 0) return error.InvalidCounterfactualWeight;
        } else if (std.mem.eql(u8, key, "--decoder")) {
            decoder = val;
        } else if (std.mem.eql(u8, key, "--resume")) {
            resume_path = val;
        } else return error.InvalidArguments;
    }
    if (epochs == 0 or !std.math.isFinite(lr) or lr <= 0) return error.InvalidArguments;
    if (weight != null and decoder == null) return error.MissingDecoder;
    const data = try file.readFileMax(a, args.rest[0], 128 * 1024 * 1024);
    defer a.free(data);
    const base = try service.Weights.create(io, args.model, true);
    defer base.destroy();
    if (base.reader == .qwen) return error.ExpectedGemmarilla;
    const cb = &base.cb;
    var full = if (full_reader) try @import("../finetune/gemmarilla_full.zig").Full.init(a, base) else null;
    defer if (full) |*m| m.deinit();
    var head = if (full_reader) null else try trainer.Projection.init(a, cb);
    defer if (head) |*m| m.deinit();
    const template = if (full_reader) try file.readFileMax(a, args.model, checkpoint.max_size) else null;
    defer if (template) |data_| a.free(data_);
    if (resume_path) |path| {
        const bytes = try file.readFileMax(a, path, if (full_reader) checkpoint.max_size else projection.size);
        defer a.free(bytes);
        if (full) |*m| try m.warmStart(template.?, bytes) else try head.?.warmStart(a, try projection.Adapter.parse(bytes, base.reader.checkpointDigest()));
    }
    const factory = @import("../architectures/session_factory.zig");
    const dec = if (decoder) |dir| try factory.createCudaSession(a, dir) else null;
    defer if (dec) |session| session.close();
    const backend = if (dec) |session| try factory.getComputeBackend(session, a) else null;
    defer if (backend) |d| d.deinit();
    var objective = if (backend) |*d| try supervision.Objective.init(a, d, factory.getGptConfig(dec.?) orelse return error.ExpectedGemma) else null;
    defer if (objective) |*o| o.deinit();
    for (0..epochs) |epoch| {
        var lines = std.mem.tokenizeScalar(u8, data, '\n');
        var loss: f64 = 0;
        var examples: usize = 0;
        while (true) {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const temp = arena.allocator();
            const group = try readGroup(temp, &lines, weight) orelse break;
            if (weight != null) for (group) |sample| {
                if (sample.item.evidence.len != 0) return error.InvalidTrainingExample;
            };
            for (group) |sample| {
                const line = sample.line;
                const item = sample.item;
                const rows = sample.rows;
                const x = if (head != null) try trainer.features(temp, &base.plan_cache, cb, base.reader, rows) else null;
                defer if (x) |v| cb.free(v);
                var tape = if (full) |*m| try m.forward(rows) else try head.?.forward(x.?, rows);
                defer tape.deinit();
                const y = try tape.logits(0);
                const g = if (objective) |*o| blk: {
                    if (item.evidence.len != 0) return error.InvalidTrainingExample;
                    break :blk try o.gradient(cb, y, item.prompt_ids, item.answer_ids, sample.rival);
                } else blk: {
                    if (item.prompt_ids.len != 0 or item.answer_ids.len != 0) return error.UnexpectedAnswer;
                    break :blk try trainer.distill(temp, &base.plan_cache, cb, base.reader, rows, item.evidence, y);
                };
                defer cb.free(g.dy);
                if (!std.math.isFinite(g.loss)) return error.NonfiniteLoss;
                const norm = if (full) |*m| try m.update(&tape, line, g, lr) else try head.?.update(&tape, line, g, lr);
                loss += g.loss;
                examples += 1;
                std.debug.print("step={d} loss={d:.8} grad_norm={d:.8}\n", .{ if (full) |*m| m.step else head.?.step, g.loss, norm });
            }
        }
        if (examples == 0) return error.EmptyTrainingSet;
        std.debug.print("epoch={d} examples={d} mean_loss={d:.8}\n", .{ epoch + 1, examples, loss / @as(f64, @floatFromInt(examples)) });
    }
    const bytes = if (full) |*m| try m.encode(template.?) else try head.?.encode(a, base.reader.checkpointDigest());
    defer a.free(bytes);
    const out = try std.Io.Dir.cwd().createFile(io, args.rest[1], .{ .exclusive = true });
    errdefer std.Io.Dir.cwd().deleteFile(io, args.rest[1]) catch {};
    defer out.close(io);
    try out.writeStreamingAll(io, bytes);
}
