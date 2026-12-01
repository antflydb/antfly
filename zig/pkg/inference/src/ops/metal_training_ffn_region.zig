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
const K = @import("kernel_descriptor.zig");
const route = @import("../execution/kernel_route.zig");
const region = @import("../execution/region_route.zig");
const schedule = @import("../execution/region_schedule.zig");
const runtime = @import("../backends/metal_runtime.zig");
const Tensor = @import("../backends/metal_tensor.zig").MetalTensor;
const FfnPlan = @import("../execution/metal_training_ffn.zig").Plan;
const Id = ml.graph.NodeId;

pub fn Owner(comptime A: type, comptime Plan: type) type {
    const gradient = Plan != FfnPlan;
    const max_planes = if (gradient) 6 else 5;
    const max_inputs = if (gradient) 12 else 6;
    return struct {
        const Self = @This();
        allocator: std.mem.Allocator,
        compute: *A.Compute,
        graph: *const ml.graph.Graph,
        plan: Plan,
        inputs: [max_inputs]Id = undefined,
        count: usize = 0,
        map: [max_inputs]usize = undefined,
        linears: [2]route.Owned = undefined,
        linear_count: usize = 0,
        outputs: [max_planes]region.Output = undefined,
        output_count: usize = 0,
        planes: [max_planes]union(enum) { unused, output: usize, scratch: usize } = @splat(.unused),
        scratch_bytes: usize = 0,
        compact: bool = false,

        pub const table: region.Owned.VTable = .{ .matches = matches, .validate = validate, .pinned_input = pinned, .dispatch = dispatch, .deinit = destroy };

        fn hasLinears(p: Plan) bool {
            return !gradient and p.kind != .backward;
        }
        fn ready(self: *const Self) bool {
            const p = self.plan;
            if (comptime gradient) return runtime.loraGradientReady(self.compute.provider_impl, p.rank, p.b_only, p.rhs_transposed or self.planes[3] != .unused or self.planes[4] != .unused);
            if (!runtime.antfly_metal_training_ffn_ready(self.compute.provider_impl.raw_decode_runtime, p.kind != .backward, p.first_k, p.second_k, self.compact)) return false;
            for (self.linears[0..self.linear_count]) |*linear| if (!A.ready(self.compute, linear)) return false;
            // MPS owns undisclosed working storage above the direct-dot boundary.
            return p.kind != .backward or p.rows < 8 or
                ((p.hidden < 128 or p.wide < 128) and (p.wide < 128 or (p.first_k < 128 and p.second_k < 128)));
        }

        pub fn attests(ctx: *anyopaque, owned: *const region.Owned) bool {
            if (owned.vtable != &table) return false;
            const self: *const Self = @ptrCast(@alignCast(owned.context));
            return @as(*anyopaque, @ptrCast(self.compute)) == ctx and owned.policy_key == 1 and owned.entry_node == self.plan.entry and
                owned.covered_nodes.ptr == &self.plan.covered and owned.covered_nodes.len == self.plan.count and
                owned.input_nodes.ptr == &self.inputs and owned.input_nodes.len == self.count and
                owned.requirements.outputs.ptr == &self.outputs and owned.requirements.outputs.len == self.output_count and
                owned.requirements.dispatch_workspace.byte_size == self.scratch_bytes and !owned.requirements.requires_execution_profile and self.ready();
        }

        fn pinned(raw: *anyopaque, index: usize, binding: route.Binding) bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            for (self.linears[0..self.linear_count], 0..) |linear, n| for (1..3) |i| {
                if (self.map[2 * n + i] == index and linear.vtable.pinned_input.?(linear.context, i, binding)) return true;
            };
            return false;
        }
        fn matches(raw: *anyopaque, v: region.Validate) bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (v.policy_key != 1 or v.inputs.len != self.count or !self.ready()) return false;
            for (self.linears[0..self.linear_count], 0..) |linear, n| {
                if (!A.matchesLinear(self.compute, linear, &.{ v.inputs[self.map[0]], v.inputs[self.map[n * 2 + 1]], v.inputs[self.map[n * 2 + 2]] })) return false;
            }
            for (self.inputs[0..self.count], v.inputs, 0..) |id, fact, i| {
                if (hasLinears(self.plan) and i != self.map[0]) continue;
                const shape = self.graph.node(id).output_shape;
                if (!A.accepts(self.compute, fact, v.implementation, shape, @as(usize, @intCast(shape.numElements().?)) * 4)) return false;
            }
            return true;
        }
        fn validate(raw: *anyopaque, v: region.Validate) !void {
            if (!matches(raw, v)) return error.PreparedRegionBindingChanged;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(raw));
            for (self.linears[0..self.linear_count]) |*linear| linear.deinit();
            self.allocator.destroy(self);
        }
        fn dispatch(raw: *anyopaque, v: region.Invocation) !region.Outcome {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (!matches(raw, v.validation) or v.outputs.len != self.output_count or v.inputs.len != self.count) return error.PreparedRegionBindingChanged;
            const p = self.plan;
            var src: [max_inputs]Tensor = @splat(Tensor.empty);
            for (self.map[0..p.operand_count], 0..) |n, i| {
                if (hasLinears(p) and i != 0) {
                    if (v.validation.inputs[n] != .tensor or v.validation.inputs[n].tensor.value != v.inputs[n]) return error.PreparedRegionBindingChanged;
                } else src[i] = A.tensor(v.inputs[n]) orelse return error.PreparedRegionBindingChanged;
            }
            var published: [max_planes]Tensor = undefined;
            for (v.outputs, 0..) |target, i| {
                const val = A.tensor(target.tensor) orelse return error.PreparedRegionOutputMismatch;
                try A.validateOutput(self.compute, val, target.authority orelse return error.InvalidPhysicalStorageAuthority);
                for (published[0..i]) |old| if (A.overlap(old, val)) return error.InvalidAssignedAlias;
                for (v.inputs) |ct| if (A.tensor(ct)) |source| {
                    if (A.overlap(source, val)) return error.InvalidAssignedAlias;
                };
                published[i] = val;
            }
            const scratch = if (self.scratch_bytes != 0) blk: {
                const temp = A.tensor(v.workspace orelse return error.PreparedRegionWorkspaceMismatch) orelse return error.PreparedRegionWorkspaceMismatch;
                try A.validateWorkspace(self.compute, temp, self.scratch_bytes, published[0..self.output_count]);
                for (v.inputs) |ct| if (A.tensor(ct)) |source| {
                    if (A.overlap(source, temp)) return error.InvalidAssignedAlias;
                };
                break :blk temp;
            } else Tensor.empty;
            var planes: [max_planes]Tensor = @splat(Tensor.empty);
            defer for (&planes, self.planes) |*val, plane| if (plane == .scratch) {
                val.deinit();
            };
            for (&planes, self.planes, p.planes) |*val, plane, id| switch (plane) {
                .unused => {},
                .output => |n| val.* = published[n],
                .scratch => |offset| {
                    const shape = self.graph.node(id).output_shape;
                    val.* = try scratch.retainedTypedView(offset, &.{ @intCast(shape.dim(0)), @intCast(shape.dim(1)) }, .f32);
                },
            };
            if (comptime gradient) {
                const provider = self.compute.provider_impl;
                const b_index: usize = if (p.b_only) 1 else 2;
                const weight = if (p.rhs_transposed) blk: {
                    try transposeGradient(provider, src[b_index], planes[5]);
                    break :blk planes[5];
                } else src[b_index];
                const encoded = if (p.b_only)
                    (try runtime.decoderRuntimeLoraLinearBackwardBF32DeviceInto(provider, src[0], weight, src[2], p.rows, p.rank, p.output_width, 1, .{ planes[0], planes[2] })) != null
                else
                    (try runtime.decoderRuntimeLoraLinearBackwardF32DeviceInto(provider, src[0], src[1], weight, src[3], p.rows, p.input_width, p.rank, p.output_width, 1, .{ planes[0], planes[1], planes[2] })) != null;
                if (!encoded) {
                    if (p.rhs_transposed) return error.PreparedRegionDispatchFailed;
                    return .declined_before_submission;
                }
                if (self.planes[3] != .unused) try transposeGradient(provider, planes[1], planes[3]);
                if (self.planes[4] != .unused) try transposeGradient(provider, planes[2], planes[4]);
            } else if (hasLinears(p)) {
                if (!try runtime.decoderRuntimeApplyAssignedLinearDeviceInto(self.compute.provider_impl, A.slot(self.linears[0]), src[0], p.rows, p.first_k, p.wide, planes[0])) return .declined_before_submission;
                if (p.kind == .forward) {
                    _ = (try runtime.decoderRuntimeApplyActivationDeviceInto(self.compute.provider_impl, planes[0], p.activation, p.rows, p.wide, planes[1])) orelse return error.PreparedRegionDispatchFailed;
                    if (!try runtime.decoderRuntimeApplyAssignedLinearDeviceInto(self.compute.provider_impl, A.slot(self.linears[1]), planes[1], p.rows, p.wide, p.hidden, planes[2])) return error.PreparedRegionDispatchFailed;
                }
            } else {
                const args = .{ .first_lhs = src[0], .first_rhs = src[1], .second_lhs = src[2], .second_rhs = src[3], .gelu_input = src[4], .output_rhs = src[5], .first_rhs_contract_axis = p.axes[0], .second_rhs_contract_axis = p.axes[1], .output_rhs_contract_axis = p.axes[2], .rows = p.rows, .hidden_size = p.hidden, .intermediate_size = p.wide, .first_k = p.first_k, .second_k = p.second_k, .exact = p.exact };
                if (self.compact) {
                    _ = (try runtime.decoderRuntimeFfnGeluBackwardOutputInto(self.compute.provider_impl, args, &self.compute.timing_stats, .{ planes[0], planes[3], planes[4] })) orelse return .declined_before_submission;
                } else _ = (try runtime.decoderRuntimeFfnGeluBackwardChainInto(self.compute.provider_impl, args, &self.compute.timing_stats, planes)) orelse return .declined_before_submission;
            }
            for (published[0..self.output_count]) |val| val.noteDeviceWrite();
            return .completed;
        }

        fn transposeGradient(provider: anytype, source: Tensor, destination: Tensor) !void {
            _ = (try runtime.decoderRuntimeTransposeF32DeviceInto(provider, source, &.{ source.dim(0), source.dim(1) }, &.{ 1, 0 }, destination.shape(), destination)) orelse return error.PreparedRegionDispatchFailed;
        }
        fn prepare(compute: *A.Compute, req: region.Prepare, p: Plan, positions: []const u32, uses: []const u8) !?region.Owned {
            const g = req.graph;
            const owner = try req.allocator.create(Self);
            owner.* = .{ .allocator = req.allocator, .compute = compute, .graph = g, .plan = p };
            var moved = false;
            defer if (!moved) destroy(owner);
            var escapes: [max_planes]bool = @splat(false);
            for (p.covered[0..p.count]) |id| {
                if (!schedule.isPartitionMember(id, req.partition_nodes, positions)) return null;
                if (!schedule.regionValueEscapes(g, uses, p.covered[0..p.count], id)) continue;
                const index = std.mem.indexOfScalar(Id, &p.planes, id) orelse return null;
                escapes[index] = true;
            }
            for (p.operands[0..p.operand_count], 0..) |source, i| {
                if (source >= req.node_facts.len or p.covers(source)) return null;
                if (g.node(source).op != .parameter and g.node(source).op != .constant and positions[source] >= positions[p.entry]) return null;
                const shape = g.node(source).output_shape;
                const count = std.math.cast(u32, shape.numElements() orelse return null) orelse return null;
                if (count == 0 or shape.dtype != .f32) return null;
                if (!hasLinears(p) or i == 0) if (!A.accepts(compute, req.node_facts[source], req.implementation, shape, @as(usize, count) * 4)) return null;
                if (std.mem.indexOfScalar(Id, owner.inputs[0..owner.count], source)) |n| {
                    owner.map[i] = n;
                } else {
                    owner.map[i] = owner.count;
                    owner.inputs[owner.count] = source;
                    owner.count += 1;
                }
            }
            owner.compact = !gradient and p.kind == .backward and p.first_k == 1 and !escapes[1] and !escapes[2] and !@import("antfly_platform").env.getenvBoolDefault("TERMITE_METAL_DISABLE_FFN_GELU_BACKWARD_OUTPUT_CHAIN", false);
            for (p.planes, 0..) |id, i| {
                if (id == ml.graph.null_node or (owner.compact and (i == 1 or i == 2))) continue;
                if (comptime gradient) if (!p.required(i, escapes[i])) continue;
                const shape = g.node(id).output_shape;
                const count = std.math.cast(u32, shape.numElements() orelse return null) orelse return null;
                if (comptime gradient) {
                    const expected = p.planeShape(i);
                    if (shape.dtype != .f32 or shape.rank() != 2 or shape.dim(0) != expected[0] or shape.dim(1) != expected[1]) return null;
                } else if (shape.dtype != .f32 or shape.rank() != 2 or shape.dim(0) != p.rows or shape.dim(1) != (if ((p.kind == .forward and i == 2) or (p.kind == .backward and i == 4)) p.hidden else p.wide)) return null;
                const bytes = try std.math.mul(usize, count, 4);
                if (escapes[i]) {
                    owner.planes[i] = .{ .output = owner.output_count };
                    owner.outputs[owner.output_count] = .{ .node = id, .logical = shape, .bytes = bytes };
                    owner.output_count += 1;
                } else {
                    const offset = std.mem.alignForward(usize, owner.scratch_bytes, 256);
                    owner.planes[i] = .{ .scratch = offset };
                    owner.scratch_bytes = try std.math.add(usize, offset, bytes);
                }
            }
            if (owner.output_count == 0) return null;
            if (!gradient and hasLinears(p)) {
                const projections: usize = if (p.kind == .projection) 1 else 2;
                for (0..projections) |i| {
                    const input = if (i == 0) p.operands[0] else p.planes[1];
                    const weight = p.operands[2 * i + 1];
                    const bias = p.operands[2 * i + 2];
                    const shape = g.node(p.planes[2 * i]).output_shape;
                    const desc: K.Descriptor = .{ .operation = .{ .linear = try K.Linear.init(p.rows, if (i == 0) p.first_k else p.wide, if (i == 0) p.wide else p.hidden, true) }, .input_shapes = .{ g.node(input).output_shape, g.node(weight).output_shape, g.node(bias).output_shape }, .input_count = 3, .output_shape = shape };
                    owner.linears[i] = (try A.prepareLinear(compute, .{ .allocator = req.allocator, .implementation = req.implementation, .descriptor = &desc, .inputs = &.{ req.node_facts[input], req.node_facts[weight], req.node_facts[bias] }, .output = .{ .node = p.planes[2 * i], .logical = shape, .writable_bytes = @as(usize, @intCast(shape.numElements().?)) * 4, .allocation = 0, .epoch = 0 } }, @ptrCast(@alignCast(req.implementation.table)))) orelse return null;
                    owner.linear_count += 1;
                }
            }
            if (!owner.ready()) return null;
            moved = true;
            return .{ .context = owner, .implementation = req.implementation, .key = p.entry, .policy_key = req.policy_key, .entry_node = p.entry, .covered_nodes = owner.plan.covered[0..p.count], .input_nodes = owner.inputs[0..owner.count], .requirements = .{ .outputs = owner.outputs[0..owner.output_count], .dispatch_workspace = .{ .byte_size = owner.scratch_bytes }, .requires_execution_profile = false, .uncovered = .{} }, .vtable = &table };
        }

        pub fn append(compute: *A.Compute, req: region.Prepare, positions: []const u32, owners: *std.ArrayList(region.Owned)) !void {
            var local: ?schedule.DeferralAnalysis = null;
            defer if (local) |analysis| analysis.deinit(req.allocator);
            for (req.dispatch_requirements) |need| {
                const plan = if (comptime gradient) if (need == .adapter_gradient) need.adapter_gradient else continue else if (need == .training_ffn) need.training_ffn else continue;
                if (!schedule.isPartitionMember(plan.entry, req.partition_nodes, positions)) continue;
                const analysis = try schedule.DeferralAnalysis.get(req.deferral_analysis orelse &local, req.allocator, req.graph, req.reachable);
                var owner = (try prepare(compute, req, plan, positions, analysis.use_counts)) orelse continue;
                errdefer owner.deinit();
                try owners.append(req.allocator, owner);
            }
        }
    };
}
