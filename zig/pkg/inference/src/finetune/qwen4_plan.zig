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

//! Release bindings only. Scheduling, reverse reachability and placement
//! of the readout boundary belong to ml.graph.training.adapters.
const std = @import("std");
const adapters = @import("ml").graph.training.adapters;
const Head = @import("qwen4_head.zig").Head;

const Bindings = struct {
    arena: std.mem.Allocator,
    base: Head,
    list: std.ArrayList(adapters.Projection) = .empty,

    fn add(self: *Bindings, role: adapters.Role, prefix: []const u8, suffix: []const u8) !void {
        const module = try std.mem.concat(self.arena, u8, &.{ prefix, suffix });
        const found = try self.base.shards.findTensorMeta(try std.mem.concat(self.arena, u8, &.{ module, ".weight" }));
        const dims = found.meta.shape;
        if (found.meta.dtype != .bf16 or dims.len != 2 or dims[0] <= 0 or dims[1] <= 0) return error.InvalidTrainingProjection;
        try self.list.append(self.arena, .{ .role = role, .module = module, .inputs = std.math.cast(u32, dims[1]) orelse return error.InvalidShape, .outputs = std.math.cast(u32, dims[0]) orelse return error.InvalidShape });
    }

    fn decoder(self: *Bindings) !void {
        for (@import("../architectures/qwen4_ops.zig").decoder_layers) |spec| {
            const layer = spec.index;
            const prefix = try std.fmt.allocPrint(self.arena, "model.language_model.layers.{d}.", .{layer});
            if (spec.ple) for ([_][]const u8{ "ple.key_proj", "ple.value_proj" }) |name| try self.add(.decoder, prefix, name);
            const attention: []const []const u8 = if (spec.attention)
                &.{ "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.o_proj" }
            else
                &.{ "linear_attn.in_proj_qkv", "linear_attn.in_proj_z", "linear_attn.in_proj_a", "linear_attn.in_proj_b", "linear_attn.out_proj" };
            for (attention) |name| try self.add(.decoder, prefix, name);
            for ([_][]const u8{ "mlp.shared_expert.gate_proj", "mlp.shared_expert.up_proj", "mlp.shared_expert.down_proj", "mlp.shared_expert_gate" }) |name| try self.add(.decoder, prefix, name);
            inline for (.{ "attn_hyper_connection.", "mlp_hyper_connection." }) |block| {
                inline for (.{ "input_mix_weight_down", "input_mix_weight_up", "block_inject_weight" }) |name| try self.add(.decoder, prefix, block ++ name);
            }
        }
        for ([_][]const u8{ "input_mix_weight_down", "input_mix_weight_up" }) |name| try self.add(.decoder, "model.language_model.hyper_connection_mixer.", name);
    }

    fn vision(self: *Bindings) !void {
        for (0..27) |layer| {
            const prefix = try std.fmt.allocPrint(self.arena, "model.visual.blocks.{d}.", .{layer});
            for ([_][]const u8{ "attn.qkv", "attn.proj", "mlp.linear_fc1", "mlp.linear_fc2" }) |name| try self.add(.vision, prefix, name);
        }
        for ([_][]const u8{ "linear_fc1", "linear_fc2" }) |name| try self.add(.vision, "model.visual.merger.", name);
    }
};

pub const Config = @import("../architectures/inkling2_adapter_metal.zig").Config;

pub const Bound = struct {
    plan: adapters.Plan,
    projections: []const adapters.Projection,
    json: []const u8,
    rank: u32,

    // Bind live artifacts to the pre-merge weights as well as the readout.
    // Resolve shard lookups on the caller. The worker only reads immutable
    // slices, so the caller can open other shards and upload expert banks.
    pub const DigestInput = struct {
        const Part = struct { file: []const u8, raw: []const u8 };
        plan: []const u8,
        parts: []Part,
        pub fn compute(self: DigestInput) [64]u8 {
            var hash = @import("../util/sha256.zig").Sha256.init(.{});
            hash.update(self.plan);
            for (self.parts) |part| {
                var scan = @import("../util/c_file.zig").MmapRegion.SequentialRead.begin(part.file, part.raw);
                defer scan.deinit();
                hash.update(part.raw);
            }
            return std.fmt.bytesToHex(hash.finalResult(), .lower);
        }
    };
    pub fn resolveDigest(self: Bound, a: std.mem.Allocator, base: Head) !DigestInput {
        const parts = try a.alloc(DigestInput.Part, self.projections.len);
        errdefer a.free(parts);
        for (self.projections, parts) |p, *part| {
            const key = try std.mem.concat(a, u8, &.{ p.module, ".weight" });
            defer a.free(key);
            const found = try base.shards.findTensorMeta(key);
            part.* = .{ .file = found.reader.file_bytes, .raw = try found.reader.rawTensorBytes(key) };
        }
        return .{ .plan = self.json, .parts = parts };
    }
    // The vocabulary head alone cannot distinguish a merged checkpoint.
    pub fn projectionDigest(self: Bound, a: std.mem.Allocator, base: Head) ![64]u8 {
        const resolved = try self.resolveDigest(a, base);
        defer a.free(resolved.parts);
        return resolved.compute();
    }
    pub fn validate(self: Bound, cfg: Config, plan: []const u8) !void {
        try cfg.validateWithLimit(self.projections.len);
        if (self.plan.targets.head or cfg.r != self.rank or cfg.r > 64 or cfg.lora_alpha != @as(f32, @floatFromInt(cfg.r)) or cfg.lora_dropout != 0) return error.InvalidAdapterConfig;
        if (self.projections.len != cfg.target_modules.len or !std.mem.eql(u8, self.json, plan)) return error.AdapterPlanMismatch;
        for (self.projections, cfg.target_modules) |projection, name| {
            if (!std.mem.eql(u8, name, projection.module)) return error.AdapterPlanMismatch;
        }
    }
};
pub fn bind(a: std.mem.Allocator, base: Head, scope: []const u8, rank: u32) !Bound {
    const Scope = enum { head, decoder, vision, joint };
    const selected = std.meta.stringToEnum(Scope, scope) orelse return error.InvalidTrainingScope;
    const targets = adapters.Targets{ .head = selected == .head, .decoder = selected == .decoder or selected == .joint, .vision = selected == .vision or selected == .joint };
    const plan = try adapters.Plan.compile(a, if (targets.vision) .multimodal else if (targets.decoder) .text else .features, targets);
    var bindings = Bindings{ .arena = a, .base = base };
    if (targets.vision) try bindings.vision();
    if (targets.decoder) try bindings.decoder();
    if (targets.head) try bindings.add(.head, "", "lm_head");
    const json = try plan.exportPlan(a, rank, bindings.list.items);
    return .{ .plan = plan, .projections = bindings.list.items, .json = json, .rank = rank };
}
pub fn emit(init: std.process.Init, path: []const u8, scope: []const u8, rank: u32) !void {
    const base = try Head.open(init.gpa, path);
    defer base.shards.deinit();
    const json = (try bind(init.arena.allocator(), base, scope, rank)).json;
    try std.Io.File.stdout().writeStreamingAll(init.io, json);
}
