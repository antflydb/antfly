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
const ml = @import("ml");
const schedule = @import("../execution/region_schedule.zig");
const region = @import("../execution/region_route.zig");
const route = @import("../execution/kernel_route.zig");
const runtime = @import("../backends/metal_runtime.zig");
const CT = @import("ops.zig").CT;
const Id = ml.graph.NodeId;
const Ple = schedule.DispatchRequirement.Ple;

fn workspaceBytes(rows: usize, hidden: usize, wide: usize) !usize {
    const row_bytes = try std.math.mul(usize, rows, @sizeOf(f32));
    const left = @max(hidden, wide);
    return std.math.mul(usize, row_bytes, try std.math.add(usize, left, if (rows == 1) wide else left));
}

pub fn Owner(comptime Backend: type) type {
    return struct {
        const Self = @This();
        allocator: std.mem.Allocator,
        compute: *Backend.Compute,
        spec: Ple,
        pins: Backend.Pins,
        covered: [6]Id,
        inputs: [5]Id,
        shapes: [2]ml.graph.Shape,
        outputs: [1]region.Output,
        workspace: usize,
        pub const table: region.Owned.VTable = .{ .matches = matches, .validate = validate, .pinned_input = pinned, .dispatch = dispatch, .deinit = destroy };

        pub fn attests(ctx: *anyopaque, owner: *const region.Owned, expected: ?Ple) bool {
            if (owner.vtable != &table) return false;
            const self: *const Self = @ptrCast(@alignCast(owner.context));
            if (expected) |spec| if (!std.meta.eql(spec, self.spec)) return false;
            return ctx == @as(*anyopaque, @ptrCast(self.compute)) and owner.policy_key == 1 and owner.entry_node == self.spec.add_id and
                owner.covered_nodes.ptr == &self.covered and owner.covered_nodes.len == self.covered.len and
                owner.input_nodes.ptr == &self.inputs and owner.input_nodes.len == self.inputs.len and
                owner.requirements.outputs.ptr == &self.outputs and owner.requirements.outputs.len == 1 and
                owner.requirements.dispatch_workspace.byte_size == self.workspace and !owner.requirements.requires_execution_profile and self.pins.valid();
        }
        fn pinned(raw: *anyopaque, i: usize, fact: route.Binding) bool {
            const self: *const Self = @ptrCast(@alignCast(raw));
            return i >= 2 and i < 5 and fact == .tensor and fact.tensor.implementation.context == @as(*anyopaque, @ptrCast(self.compute)) and
                fact.tensor.value == self.pins.sources[i - 2] and self.pins.valid();
        }
        fn matches(raw: *anyopaque, v: region.Validate) bool {
            const self: *const Self = @ptrCast(@alignCast(raw));
            if (v.policy_key != 1 or v.inputs.len != 5 or !self.pins.valid()) return false;
            for (self.shapes, v.inputs[0..2]) |shape, fact| if (!Backend.accepts(self.compute, fact, v.implementation, shape, @as(usize, @intCast(shape.numElements().?)) * 4)) return false;
            for (v.inputs[2..], self.pins.sources) |fact, source| if (fact != .tensor or fact.tensor.value != source or
                fact.tensor.implementation.context != v.implementation.context or fact.tensor.implementation.table != v.implementation.table) return false;
            return true;
        }
        fn validate(_: *anyopaque, _: region.Validate) !void {}
        fn destroy(raw: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(raw));
            self.pins.release();
            self.allocator.destroy(self);
        }
        pub fn append(compute: *Backend.Compute, req: region.Prepare, positions: []const u32, owners: *std.ArrayList(region.Owned), watches: *std.ArrayList(Backend.Watch)) !void {
            var local: ?schedule.DeferralAnalysis = null;
            defer if (local) |analysis| analysis.deinit(req.allocator);
            next: for (req.dispatch_requirements) |requirement| {
                if (requirement != .ple_residual) continue;
                const s = requirement.ple_residual;
                const covered = [_]Id{ s.gate_id, s.activation_id, s.multiply_id, s.projection_id, s.post_norm_id, s.add_id };
                for (covered) |id| if (!schedule.isPartitionMember(id, req.partition_nodes, positions)) continue :next;
                if (s.rows == 0 or s.hidden_size == 0 or s.ple_hidden_size == 0 or !std.math.isFinite(s.eps) or s.eps <= 0) continue;
                for ([_]usize{ s.hidden_size, s.ple_hidden_size }) |dim| {
                    if (s.rows > std.math.maxInt(u32) / dim) continue :next;
                }
                const inputs = [_]Id{ s.hidden_id, s.ple_id, s.gate_weight_id, s.projection_weight_id, s.post_norm_weight_id };
                for (inputs, 0..) |id, i| if (std.mem.indexOfScalar(Id, inputs[0..i], id) != null) continue :next;
                var sources: [3]CT = undefined;
                for (inputs[2..], &sources) |node, *source| {
                    const binding = req.node_facts[node];
                    if (binding != .tensor or binding.tensor.implementation.context != req.implementation.context or binding.tensor.implementation.table != req.implementation.table) continue :next;
                    source.* = binding.tensor.value;
                }
                const hidden = ml.graph.Shape.init(.f32, &.{ @intCast(s.rows), @intCast(s.hidden_size) });
                const wide = ml.graph.Shape.init(.f32, &.{ @intCast(s.rows), @intCast(s.ple_hidden_size) });
                if (!req.graph.node(inputs[0]).output_shape.eq(hidden) or !req.graph.node(inputs[1]).output_shape.eq(wide)) continue;
                for (covered, 0..) |id, i| if (!req.graph.node(id).output_shape.eq(if (i < 3) wide else hidden)) continue :next;
                const uses = try schedule.DeferralAnalysis.get(req.deferral_analysis orelse &local, req.allocator, req.graph, req.reachable);
                for (covered[0..5]) |id| if (schedule.regionValueEscapes(req.graph, uses.use_counts, &covered, id)) continue :next;
                const watch = Backend.Watch.fromSources(compute, sources, s) orelse continue;
                const pins = (try Backend.Pins.prepare(compute, sources, watch, s)) orelse {
                    try watches.append(req.allocator, watch);
                    continue;
                };
                var moved = false;
                defer if (!moved) pins.release();
                const self = try req.allocator.create(Self);
                defer if (!moved) req.allocator.destroy(self);
                self.* = .{ .allocator = req.allocator, .compute = compute, .spec = s, .pins = pins, .covered = covered, .inputs = inputs, .shapes = .{ hidden, wide }, .outputs = .{.{ .node = s.add_id, .logical = hidden, .bytes = try std.math.mul(usize, s.rows * s.hidden_size, 4) }}, .workspace = try workspaceBytes(s.rows, s.hidden_size, s.ple_hidden_size) };
                var facts: [5]route.Binding = undefined;
                for (inputs, &facts) |node, *fact| fact.* = req.node_facts[node];
                if (!matches(self, .{ .implementation = req.implementation, .policy_key = req.policy_key, .inputs = &facts, .outputs = &.{} })) continue;
                try owners.append(req.allocator, .{ .context = self, .implementation = req.implementation, .key = s.add_id, .policy_key = req.policy_key, .covered_nodes = &self.covered, .input_nodes = &self.inputs, .entry_node = s.add_id, .requirements = .{ .outputs = &self.outputs, .dispatch_workspace = .{ .byte_size = self.workspace }, .requires_execution_profile = false, .uncovered = .{} }, .vtable = &table });
                moved = true;
            }
        }
        fn dispatch(raw: *anyopaque, v: region.Invocation) !region.Outcome {
            const self: *Self = @ptrCast(@alignCast(raw));
            const s = self.spec;
            const hidden = Backend.dense(v.inputs[0]) orelse return error.PreparedRegionBindingChanged;
            const wide = Backend.dense(v.inputs[1]) orelse return error.PreparedRegionBindingChanged;
            const output = Backend.dense(v.outputs[0].tensor) orelse return error.PreparedRegionOutputMismatch;
            try Backend.validateOutput(self.compute, output, v.outputs[0].authority orelse return error.InvalidPhysicalStorageAuthority);
            const arena = Backend.dense(v.workspace orelse return error.PreparedRegionWorkspaceMismatch) orelse return error.PreparedRegionWorkspaceMismatch;
            try Backend.validateWorkspace(self.compute, arena, self.workspace, &.{output});
            for (v.inputs) |input| if (Backend.dense(input)) |tensor| {
                if (Backend.overlap(output, tensor) or Backend.overlap(arena, tensor)) return error.InvalidAssignedAlias;
            };
            for (v.inputs[2..], 0..) |actual, i| if (!self.pins.matchesSource(i, actual)) return error.PreparedRegionBindingChanged;
            const provider = self.compute.provider_impl;
            for (self.pins.payloads) |maybe| if (maybe) |payload| try provider.retainLinearSlotForActiveSubmission(payload);
            const slots = self.pins.declarations;
            const status = runtime.antfly_metal_apply_quantized_ple_into(provider.raw_decode_runtime, @backingInt(self.pins.format), hidden.deviceHandle(), hidden.deviceByteOffset(), wide.deviceHandle(), wide.deviceByteOffset(), slots[0].slot, slots[1].slot, slots[2].slot, s.rows, s.hidden_size, s.ple_hidden_size, s.eps, @backingInt(s.activation), output.deviceHandle(), output.deviceByteOffset(), arena.deviceHandle(), arena.deviceByteOffset(), self.workspace);
            if (status != 0) return error.PreparedRegionDispatchFailed;
            output.noteDeviceWrite();
            return .completed;
        }
    };
}

test "quantized Metal PLE colors gate and projection separately from activation and batched normalization" {
    try std.testing.expectEqual(@as(usize, (512 + 64) * 4), try workspaceBytes(1, 512, 64));
    try std.testing.expectEqual(@as(usize, 2 * 512 * 4 * 4), try workspaceBytes(4, 512, 64));
    try std.testing.expectEqual(@as(usize, 2 * 512 * 4), try workspaceBytes(1, 64, 512));
    try std.testing.expectError(error.Overflow, workspaceBytes(std.math.maxInt(usize), 1, 1));
}
