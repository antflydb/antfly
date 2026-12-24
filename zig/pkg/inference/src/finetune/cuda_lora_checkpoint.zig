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
const Allocator = std.mem.Allocator;
const cuda = @import("../ops/cuda/buffer.zig");
const training = @import("frozen_head_lora_cuda.zig");
const full = @import("inkling2_lora_cuda.zig");
const attention = @import("../architectures/inkling2_attention_weights.zig");
const safetensors = @import("../models/safetensors.zig");
const writer = @import("safetensors_checkpoint.zig");
const head_names = [_][]const u8{
    "base_model.model.lm_head.lora_A.weight",
    "base_model.model.lm_head.lora_B.weight",
};

/// Keep the complete QAT run (including nested best checkpoints) private
/// until adapter reload, packed export, optional state and reports succeed.
pub const QatOutput = struct {
    stage: @import("checkpoint_publication.zig").OwnedStagingDir,
    destination: []const u8,

    pub fn init(a: Allocator, io: std.Io, destination: []const u8) !QatOutput {
        var stage = try @import("checkpoint_publication.zig").OwnedStagingDir.forNewOutput(a, io, destination);
        errdefer stage.deinit();
        return .{ .stage = stage, .destination = destination };
    }

    pub fn publish(self: *QatOutput, with_state: bool) !void {
        const io = self.stage.io;
        var dir = try std.Io.Dir.cwd().openDir(io, self.stage.path, .{});
        defer dir.close(io);
        for ([_][]const u8{ "adapter_model.safetensors", "adapter_config.json", @import("qat_codec.zig").Overlay.path, "result.json", "training_state.safetensors" }, 0..) |name, i| {
            if (!with_state and i == 4) break;
            const stat = try dir.statFile(io, name, .{ .follow_symlinks = false });
            if (stat.kind != .file or stat.size == 0) return error.IncompleteQatCheckpoint;
        }
        try self.stage.publish(self.destination);
    }

    pub fn deinit(self: *QatOutput) void {
        self.stage.deinit();
    }
};

test "QAT interrupted Inkling publication never exposes a partial adapter" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const a = std.testing.allocator;
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const dest = try std.fs.path.join(a, &.{ root, "checkpoint" });
    defer a.free(dest);
    {
        var output = try QatOutput.init(a, io, dest);
        defer output.deinit();
        var dir = try std.Io.Dir.cwd().openDir(io, output.stage.path, .{});
        defer dir.close(io);
        try dir.createDir(io, "qat", .default_dir);
        for ([_][]const u8{ "adapter_model.safetensors", "adapter_config.json", "qat/projections.gguf", "result.json" }) |name| {
            try dir.writeFile(io, .{ .sub_path = name, .data = "fixture" });
            try std.testing.expectError(error.FileNotFound, output.publish(true));
            try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "checkpoint", .{}));
        }
    }
    var retry = try QatOutput.init(a, io, dest);
    defer retry.deinit();
}

pub fn saveAndVerify(
    a: Allocator,
    io: std.Io,
    out: []const u8,
    model_dir: []const u8,
    trainer: *training.Trainer,
    full_trainer: ?*full.Trainer,
) !void {
    const cwd = std.Io.Dir.cwd();
    try cwd.createDir(io, out, .default_dir);
    errdefer cwd.deleteDir(io, out) catch {};
    return saveInto(a, io, out, model_dir, trainer, full_trainer);
}

fn appendFactors(scratch: Allocator, tensors: *std.ArrayList(writer.NamedTensor), module: []const u8, rank: u32, width: [2]u32, data: []const u8, offset: *usize) !void {
    for ([_]u8{ 'A', 'B' }, [_][2]usize{ .{ rank, width[0] }, .{ width[1], rank } }) |suffix, shape| {
        const len = shape[0] * shape[1] * 4;
        if (len > data.len - offset.*) return error.InvalidShape;
        const bytes = data[offset.*..][0..len];
        const values = std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(bytes)));
        for (values) |v| if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
        try tensors.append(scratch, .{
            .name = try std.fmt.allocPrint(scratch, "base_model.model.{s}.lora_{c}.weight", .{ module, suffix }),
            .data = values,
            .shape = try scratch.dupe(usize, &shape),
        });
        offset.* += len;
    }
}

/// The caller has exclusively created the output directory for this run.
pub fn saveInto(a: Allocator, io: std.Io, out: []const u8, model_dir: []const u8, trainer: *training.Trainer, full_trainer: ?*full.Trainer) !void {
    const tensor_name = "adapter_model.safetensors";
    const config_name = "adapter_config.json";
    const cwd = std.Io.Dir.cwd();
    var dir = try cwd.openDir(io, out, .{});
    defer dir.close(io);
    errdefer {
        dir.deleteFile(io, config_name) catch {};
        dir.deleteFile(io, tensor_name) catch {};
    }
    const path = try std.fs.path.join(a, &.{ out, tensor_name });
    defer a.free(path);

    const weights = trainer.weights();
    const head_bytes = weights[0].len + weights[1].len;
    const attention_bytes = if (full_trainer) |active| active.parameters.values.len else 0;
    var host = try cuda.HostBuffer.alloc(trainer.ctx, head_bytes + attention_bytes);
    defer host.free(trainer.ctx);
    errdefer trainer.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    const a_bytes = host.bytes()[0..weights[0].len];
    const b_bytes = host.bytes()[weights[0].len..head_bytes];
    try weights[0].copyToHost(trainer.ctx, a_bytes);
    try weights[1].copyToHost(trainer.ctx, b_bytes);
    const attn_bytes = host.bytes()[head_bytes..];
    if (full_trainer) |active| try active.parameters.values.copyToHost(trainer.ctx, attn_bytes);
    try trainer.ctx.synchronize();
    const a_values = std.mem.bytesAsSlice(f32, @as([]align(4) u8, @alignCast(a_bytes)));
    const b_values = std.mem.bytesAsSlice(f32, @as([]align(4) u8, @alignCast(b_bytes)));
    for ([_][]const f32{ a_values, b_values }) |values|
        for (values) |v| {
            if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
        };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var tensors: std.ArrayList(writer.NamedTensor) = .empty;
    var modules: std.ArrayList([]const u8) = .empty;
    try tensors.appendSlice(scratch, &.{
        .{ .name = head_names[0], .data = a_values, .shape = &.{ trainer.rank, trainer.hidden } },
        .{ .name = head_names[1], .data = b_values, .shape = &.{ trainer.vocab, trainer.rank } },
    });
    try modules.append(scratch, "lm_head");
    if (full_trainer) |active| {
        const text = active.model.text;
        var offset: usize = 0;
        for (active.bindings, 0..) |layer, index| {
            for (layer, attention.lora_projection_weights) |_, kind| {
                const projection = switch (kind) {
                    .q => "q_proj",
                    .k => "k_proj",
                    .v => "v_proj",
                    .out => "o_proj",
                    else => unreachable,
                };
                const module = try std.fmt.allocPrint(scratch, "model.language_model.layers.{d}.self_attn.{s}.linear", .{ index, projection });
                try modules.append(scratch, module);
                const width = full.widths(text, kind);
                try appendFactors(scratch, &tensors, module, trainer.rank, width, attn_bytes, &offset);
            }
        }
        if (active.expert != null) {
            const target = active.target.?;
            const module = try target.module(scratch);
            try modules.append(scratch, module);
            const g = try target.geometry(active.model);
            try appendFactors(scratch, &tensors, module, trainer.rank, .{ g.in_dim, g.out_dim }, attn_bytes, &offset);
        }
        if (offset != attn_bytes.len) return error.InvalidShape;
    }
    try writer.saveControlled(a, path, tensors.items, null, true);

    // The SafeTensors reader borrows the file through both uploads.
    const actual_path = try cwd.realPathFileAlloc(io, path, a);
    defer a.free(actual_path);
    var reader = try safetensors.MMapReader.openFileAbsolute(a, actual_path);
    defer reader.deinit();
    for (tensors.items) |tensor| {
        if (!std.mem.eql(u8, std.mem.sliceAsBytes(tensor.data), try reader.rawTensorBytes(tensor.name))) return error.AdapterRoundTripMismatch;
    }
    const restored_a = try reader.rawTensorBytes(head_names[0]);
    const restored_b = try reader.rawTensorBytes(head_names[1]);
    try trainer.replaceWeights(restored_a, restored_b);
    if (full_trainer) |active| {
        errdefer trainer.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        var offset: usize = 0;
        for (tensors.items[2..]) |tensor| {
            const bytes = try reader.rawTensorBytes(tensor.name);
            const destination = try active.parameters.values.borrowRange(offset, bytes.len);
            try destination.copyFromHost(trainer.ctx, bytes);
            offset += bytes.len;
        }
        try trainer.ctx.synchronize();
    }

    const config = try std.json.Stringify.valueAlloc(a, .{
        .base_model_name_or_path = model_dir,
        .peft_type = "LORA",
        .task_type = "CAUSAL_LM",
        .inference_mode = true,
        .r = trainer.rank,
        .lora_alpha = trainer.rank,
        .lora_dropout = 0.0,
        .bias = "none",
        .target_modules = modules.items,
    }, .{ .whitespace = .indent_2 });
    defer a.free(config);
    try dir.writeFile(io, .{ .sub_path = config_name, .data = config });
}

pub fn writeResult(a: Allocator, io: std.Io, path: []const u8, summary: anytype) !void {
    const result = try std.json.Stringify.valueAlloc(a, summary, .{ .whitespace = .indent_2 });
    defer a.free(result);
    var out = try std.Io.Dir.cwd().openDir(io, path, .{});
    defer out.close(io);
    try out.writeFile(io, .{ .sub_path = "result.json", .data = result });
    std.debug.print("{s}\n", .{result});
}
