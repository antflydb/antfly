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

//! Applies the prepared decoder RMS plus residual kernels to bound buffers.
const std = @import("std");
const ml = @import("ml");
const runtime = @import("../backends/metal_runtime.zig");
const Tensor = @import("../backends/metal_tensor.zig").MetalTensor;
const schedule = @import("../execution/region_schedule.zig");
const region = @import("../execution/region_route.zig");
const Binding = @import("../execution/kernel_route.zig").Binding;
const Id = ml.graph.NodeId;
const Spec = schedule.DispatchRequirement.RmsResidual;

pub fn Owner(comptime Backend: type) type {
    return struct {
        const Self = @This();
        allocator: std.mem.Allocator,
        compute: *Backend.Compute,
        spec: Spec,
        covered: [2]Id,
        outputs: [1]region.Output,
        shapes: [3]ml.graph.Shape,
        pub const table: region.Owned.VTable = .{ .matches = matches, .validate = validate, .dispatch = dispatch, .deinit = destroy };

        pub fn attests(ctx: *anyopaque, owned: *const region.Owned) bool {
            if (owned.vtable != &table) return false;
            const self: *const Self = @ptrCast(@alignCast(owned.context));
            return @as(*anyopaque, @ptrCast(self.compute)) == ctx and owned.entry_node == self.spec.output and
                owned.covered_nodes.ptr == &self.covered and owned.covered_nodes.len == 2 and
                owned.input_nodes.ptr == &self.spec.operands and owned.input_nodes.len == 3 and
                owned.requirements.outputs.ptr == &self.outputs and owned.requirements.outputs.len == 1 and
                owned.requirements.dispatch_workspace.byte_size == 0 and runtime.antfly_metal_rms_residual_available(self.compute.provider_impl.raw_decode_runtime, self.spec.rows);
        }

        fn matches(raw: *anyopaque, args: region.Validate) bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (args.inputs.len != 3 or args.policy_key != 1 or !runtime.antfly_metal_rms_residual_available(self.compute.provider_impl.raw_decode_runtime, self.spec.rows)) return false;
            for (args.inputs, self.shapes) |fact, logical| {
                const count = std.math.cast(usize, logical.numElements() orelse return false) orelse return false;
                if (!Backend.accepts(self.compute, fact, args.implementation, logical, std.math.mul(usize, count, 4) catch return false)) return false;
            }
            return true;
        }
        fn validate(_: *anyopaque, _: region.Validate) !void {}
        fn destroy(raw: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(raw));
            self.allocator.destroy(self);
        }
        pub fn append(compute: *Backend.Compute, request: region.Prepare, positions: []const u32, owners: *std.ArrayList(region.Owned)) !void {
            var local: ?schedule.DeferralAnalysis = null;
            defer if (local) |analysis| analysis.deinit(request.allocator);
            next: for (request.dispatch_requirements) |r| {
                if (r != .ple_residual) continue;
                const s = r.ple_residual.norm();
                // The complete packed owner, when installed, already encodes
                // this normalization and residual inside its original kernel chain.
                for (owners.items) |owner| if (std.mem.indexOfScalar(Id, owner.covered_nodes, s.output) != null) continue :next;
                if (!schedule.isPartitionMember(s.normalized, request.partition_nodes, positions) or !schedule.isPartitionMember(s.output, request.partition_nodes, positions)) continue;
                if (s.rows == 0 or s.rows > std.math.maxInt(i32) or s.dim == 0 or s.dim > std.math.maxInt(i32) or !std.math.isFinite(s.eps)) continue;
                const graph = request.graph;
                const norm = graph.node(s.normalized);
                const add = graph.node(s.output);
                if (norm.op != .fused_rms_norm or norm.op.fused_rms_norm.dim != s.dim or norm.op.fused_rms_norm.eps != s.eps or
                    !std.mem.eql(Id, norm.getInputs(), s.operands[0..2]) or (add.op != .add and add.op != .fused_elem_add) or add.num_inputs != 2 or
                    !((add.inputs[0] == s.normalized and add.inputs[1] == s.operands[2]) or (add.inputs[1] == s.normalized and add.inputs[0] == s.operands[2]))) continue;
                const logical = add.output_shape;
                if (logical.dtype != .f32 or logical.rank() != 2 or logical.dim(0) != s.rows or logical.dim(1) != s.dim or !norm.output_shape.eq(logical)) continue;
                const analysis = try schedule.DeferralAnalysis.get(request.deferral_analysis orelse &local, request.allocator, graph, request.reachable);
                const covered = [2]Id{ s.normalized, s.output };
                if (schedule.regionValueEscapes(graph, analysis.use_counts, &covered, s.normalized)) continue;
                const size = try std.math.mul(usize, try std.math.mul(usize, s.rows, s.dim), 4);
                var facts: [3]Binding = undefined;
                var shapes: [3]ml.graph.Shape = undefined;
                for (s.operands, &shapes, &facts, 0..) |src, *shape, *fact, index| {
                    shape.* = graph.node(src).output_shape;
                    if (shape.dtype != .f32 or (if (index == 1) shape.rank() != 1 or shape.dim(0) != s.dim else !shape.eq(logical))) continue :next;
                    fact.* = request.node_facts[src];
                    if ((graph.node(src).op != .parameter or fact.* != .tensor) and positions[src] >= positions[s.output]) continue :next;
                }
                const self = try request.allocator.create(Self);
                var kept = false;
                defer if (!kept) request.allocator.destroy(self);
                self.* = .{ .allocator = request.allocator, .compute = compute, .spec = s, .covered = covered, .shapes = shapes, .outputs = .{.{ .node = s.output, .logical = logical, .bytes = size }} };
                if (!matches(self, .{ .implementation = request.implementation, .policy_key = request.policy_key, .inputs = &facts, .outputs = &.{} })) continue;
                try owners.append(request.allocator, .{ .context = self, .implementation = request.implementation, .key = s.output, .policy_key = request.policy_key, .covered_nodes = &self.covered, .entry_node = s.output, .input_nodes = &self.spec.operands, .requirements = .{ .outputs = &self.outputs, .requires_execution_profile = false, .uncovered = .{} }, .vtable = &table });
                kept = true;
            }
        }
        fn dispatch(raw: *anyopaque, args: region.Invocation) !region.Outcome {
            const self: *Self = @ptrCast(@alignCast(raw));
            const out = Backend.dense(args.outputs[0].tensor) orelse return error.PreparedRegionOutputMismatch;
            try Backend.validateOutput(self.compute, out, args.outputs[0].authority orelse return error.InvalidPhysicalStorageAuthority);
            var sources: [3]Tensor = undefined;
            for (args.inputs, &sources) |input, *tensor| {
                tensor.* = Backend.dense(input) orelse return error.PreparedRegionBindingChanged;
                if (Backend.overlap(tensor.*, out)) return error.InvalidAssignedAlias;
            }
            const x, const w, const residual = sources;
            if (runtime.antfly_metal_rms_residual_buffers(self.compute.provider_impl.raw_decode_runtime, x.deviceHandle(), x.deviceByteOffset(), w.deviceHandle(), w.deviceByteOffset(), residual.deviceHandle(), residual.deviceByteOffset(), self.spec.rows, self.spec.dim, self.spec.eps, out.deviceHandle(), out.deviceByteOffset()) != 0) return error.PreparedRegionDispatchFailed;
            out.noteDeviceWrite();
            return .completed;
        }
    };
}
