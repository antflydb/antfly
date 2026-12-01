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
const runtime = @import("../backends/metal_runtime.zig");
const Tensor = @import("../backends/metal_tensor.zig").MetalTensor;
const schedule = @import("../execution/region_schedule.zig");
const region = @import("../execution/region_route.zig");
const Binding = @import("../execution/kernel_route.zig").Binding;
const NodeId = ml.graph.NodeId;
const Spec = schedule.DispatchRequirement.Adapter;

pub fn Owner(comptime Backend: type) type {
    return struct {
        const Self = @This();
        const Plane = struct { id: NodeId, width: usize, bytes: usize, output: ?usize, offset: usize = 0 };
        allocator: std.mem.Allocator,
        compute: *Backend.Compute,
        spec: Spec,
        entry: NodeId,
        covered: [7]NodeId = undefined,
        ncovered: usize = 0,
        literal: [1]NodeId,
        sources: [5]NodeId = undefined,
        nsources: usize = 0,
        source_indices: [5]usize = undefined,
        source_shapes: [5]ml.graph.Shape = undefined,
        planes: [5]Plane = undefined,
        nplanes: usize = 0,
        outputs: [5]region.Output = undefined,
        noutputs: usize = 0,
        workspace: usize = 0,

        pub const table: region.Owned.VTable = .{ .matches = matches, .validate = validate, .dispatch = dispatch, .deinit = destroy };
        pub fn fromOwner(value: *const region.Owned) *const Self {
            return @ptrCast(@alignCast(value.context));
        }
        fn available(self: *const Self) bool {
            return runtime.antfly_metal_lora_branch_available(self.compute.provider_impl.raw_decode_runtime, self.spec.masked != null, self.nplanes != 0 and self.planes[self.nplanes - 1].id == self.spec.scaled);
        }
        pub fn attests(ctx: *anyopaque, value: *const region.Owned) bool {
            if (value.vtable != &table) return false;
            const self = fromOwner(value);
            return @as(*anyopaque, @ptrCast(self.compute)) == ctx and value.entry_node == self.entry and
                value.covered_nodes.ptr == &self.covered and value.covered_nodes.len == self.ncovered and
                value.input_nodes.ptr == &self.sources and value.input_nodes.len == self.nsources and
                value.requirements.outputs.ptr == &self.outputs and value.requirements.outputs.len == self.noutputs and
                value.requirements.dispatch_workspace.byte_size == self.workspace and self.available();
        }
        fn matches(raw: *anyopaque, args: region.Validate) bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (args.policy_key != 1 or args.inputs.len != self.nsources or !self.available()) return false;
            for (self.source_shapes[0..self.nsources], args.inputs) |shape, binding| {
                const elements = std.math.cast(usize, shape.numElements() orelse return false) orelse return false;
                if (!Backend.accepts(self.compute, binding, args.implementation, shape, std.math.mul(usize, elements, 4) catch return false)) return false;
            }
            return true;
        }
        fn validate(_: *anyopaque, _: region.Validate) !void {}
        fn destroy(raw: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(raw));
            self.allocator.destroy(self);
        }
        fn addPlane(self: *Self, graph: *const ml.graph.Graph, uses: []const u8, id: NodeId, width: usize, only_if_exported: bool) !bool {
            const exported = schedule.regionValueEscapes(graph, uses, self.covered[0..self.ncovered], id);
            if (only_if_exported and !exported) return true;
            const shape = graph.node(id).output_shape;
            const elements = try std.math.mul(usize, self.spec.rows, width);
            if (elements > std.math.maxInt(u32) or shape.dtype != .f32 or shape.numElements() != @as(i64, @intCast(elements))) return false;
            const bytes = try std.math.mul(usize, elements, @sizeOf(f32));
            var plane: Plane = .{ .id = id, .width = width, .bytes = bytes, .output = null };
            if (exported) {
                plane.output = self.noutputs;
                self.outputs[self.noutputs] = .{ .node = id, .logical = shape, .bytes = bytes };
                self.noutputs += 1;
            } else {
                plane.offset = self.workspace;
                self.workspace = try std.math.add(usize, self.workspace, bytes);
            }
            self.planes[self.nplanes] = plane;
            self.nplanes += 1;
            return true;
        }
        fn prepare(self: *Self, request: region.Prepare, positions: []const u32, uses: []const u8) !bool {
            const graph = request.graph;
            const s = self.spec;
            for ([_]usize{ s.rows, s.width, s.rank, s.columns }) |extent| if (extent == 0 or extent > std.math.maxInt(i32)) return false;
            for ([_]?NodeId{ s.masked, s.after_a, s.after_b, s.scaled, s.output, s.transposes[0], s.transposes[1] }) |maybe| if (maybe) |id| {
                if (!schedule.isPartitionMember(id, request.partition_nodes, positions) or std.mem.indexOfScalar(NodeId, self.covered[0..self.ncovered], id) != null) return false;
                self.covered[self.ncovered] = id;
                self.ncovered += 1;
            };
            // A transpose consumed by a peer must preserve its ordinary slot.
            for (s.transposes) |maybe| if (maybe) |id| if (schedule.regionValueEscapes(graph, uses, self.covered[0..self.ncovered], id)) return false;
            for ([_]?NodeId{ s.input, s.base, s.weights[0], s.weights[1], s.mask }, 0..) |maybe, i| if (maybe) |id| {
                if (id >= positions.len or s.covers(id) or id == s.literal) return false;
                const width = switch (i) {
                    0, 2, 4 => s.width,
                    1 => s.columns,
                    else => s.rank,
                };
                const rows = switch (i) {
                    2 => s.rank,
                    3 => s.columns,
                    else => s.rows,
                };
                const n = try std.math.mul(usize, rows, width);
                const shape = graph.node(id).output_shape;
                if (shape.dtype != .f32 or n > std.math.maxInt(u32) or shape.numElements() != @as(i64, @intCast(n))) return false;
                self.source_indices[i] = std.mem.indexOfScalar(NodeId, self.sources[0..self.nsources], id) orelse added: {
                    self.sources[self.nsources] = id;
                    self.source_shapes[self.nsources] = shape;
                    self.nsources += 1;
                    break :added self.nsources - 1;
                };
            };
            // Dispatch at the earliest member after every external producer.
            // Training consumers before that point would observe an unpublished plane.
            var first: u32 = 0;
            for (self.sources[0..self.nsources]) |id| if (graph.node(id).op != .parameter or request.node_facts[id] != .tensor) {
                if (positions[id] == std.math.maxInt(u32)) return false;
                first = @max(first, positions[id] + 1);
            };
            var entry_position: u32 = std.math.maxInt(u32);
            for (self.covered[0..self.ncovered]) |id| if (positions[id] >= first and positions[id] < entry_position) {
                self.entry = id;
                entry_position = positions[id];
            };
            if (entry_position == std.math.maxInt(u32)) return false;
            if (s.masked) |id| if (!try self.addPlane(graph, uses, id, s.width, false)) return false;
            if (!try self.addPlane(graph, uses, s.after_a, s.rank, false) or !try self.addPlane(graph, uses, s.after_b, s.columns, false) or
                !try self.addPlane(graph, uses, s.output, s.columns, false) or !try self.addPlane(graph, uses, s.scaled, s.columns, true)) return false;
            if (self.noutputs == 0) return false;
            for (self.outputs[0..self.noutputs]) |output| if (positions[output.node] < entry_position) return false;
            var facts: [5]Binding = undefined;
            for (self.sources[0..self.nsources], facts[0..self.nsources]) |id, *fact| fact.* = request.node_facts[id];
            return matches(self, .{ .implementation = request.implementation, .policy_key = request.policy_key, .inputs = facts[0..self.nsources], .outputs = &.{} });
        }
        pub fn append(compute: *Backend.Compute, request: region.Prepare, positions: []const u32, owners: *std.ArrayList(region.Owned)) !void {
            for (request.dispatch_requirements) |requirement| {
                if (requirement == .adapter and schedule.isPartitionMember(requirement.adapter.output, request.partition_nodes, positions)) break;
            } else return;
            var local: ?schedule.DeferralAnalysis = null;
            defer if (local) |analysis| analysis.deinit(request.allocator);
            const analysis = try schedule.DeferralAnalysis.get(request.deferral_analysis orelse &local, request.allocator, request.graph, request.reachable);
            for (request.dispatch_requirements) |requirement| {
                if (requirement != .adapter) continue;
                const self = try request.allocator.create(Self);
                var installed = false;
                defer if (!installed) request.allocator.destroy(self);
                self.* = .{ .allocator = request.allocator, .compute = compute, .spec = requirement.adapter, .literal = .{requirement.adapter.literal}, .entry = ml.graph.null_node };
                if (!try self.prepare(request, positions, analysis.use_counts)) continue;
                try owners.append(request.allocator, .{ .context = self, .implementation = request.implementation, .key = self.spec.output, .policy_key = request.policy_key, .covered_nodes = self.covered[0..self.ncovered], .input_nodes = self.sources[0..self.nsources], .literal_nodes = &self.literal, .entry_node = self.entry, .requirements = .{ .outputs = self.outputs[0..self.noutputs], .dispatch_workspace = .{ .byte_size = self.workspace }, .requires_execution_profile = false, .uncovered = .{} }, .vtable = &table });
                installed = true;
            }
        }
        fn dispatch(raw: *anyopaque, args: region.Invocation) !region.Outcome {
            const self: *Self = @ptrCast(@alignCast(raw));
            const s = self.spec;
            var inputs: [5]Tensor = undefined;
            for (args.inputs, inputs[0..args.inputs.len]) |input, *tensor| tensor.* = Backend.dense(input) orelse return error.PreparedRegionBindingChanged;
            var outputs: [5]Tensor = undefined;
            for (args.outputs, outputs[0..args.outputs.len], 0..) |output, *tensor, i| {
                tensor.* = Backend.dense(output.tensor) orelse return error.PreparedRegionOutputMismatch;
                try Backend.validateOutput(self.compute, tensor.*, output.authority orelse return error.InvalidPhysicalStorageAuthority);
                for (inputs[0..args.inputs.len]) |input| if (Backend.overlap(input, tensor.*)) return error.InvalidAssignedAlias;
                for (outputs[0..i]) |other| if (Backend.overlap(other, tensor.*)) return error.InvalidAssignedAlias;
            }
            const scratch: ?Tensor = if (self.workspace != 0) blk: {
                const tensor = Backend.dense(args.workspace orelse return error.PreparedRegionWorkspaceMismatch) orelse return error.PreparedRegionWorkspaceMismatch;
                try Backend.validateScratch(self.compute, tensor, self.workspace, outputs[0..args.outputs.len]);
                for (inputs[0..args.inputs.len]) |input| if (Backend.overlap(input, tensor)) return error.InvalidAssignedAlias;
                break :blk tensor;
            } else null;
            var destinations: [5]Tensor = undefined;
            var count: usize = 0;
            defer for (self.planes[0..count], destinations[0..count]) |plane, *view| {
                if (plane.output == null) view.deinit();
            };
            for (self.planes[0..self.nplanes], destinations[0..self.nplanes]) |plane, *view| {
                view.* = if (plane.output) |out| outputs[out] else try scratch.?.retainedTypedView(plane.offset, &.{ @intCast(s.rows), @intCast(plane.width) }, .f32);
                count += 1;
            }
            const runtime_handle = self.compute.provider_impl.raw_decode_runtime;
            var input = inputs[self.source_indices[0]];
            const base = inputs[self.source_indices[1]];
            const a = inputs[self.source_indices[2]];
            const b = inputs[self.source_indices[3]];
            const first: usize = @intFromBool(s.masked != null);
            const after_a, const after_b, const out = destinations[first..][0..3].*;
            if (s.masked != null) {
                if (!try runtime.decoderRuntimeApplyBinaryInto(self.compute.provider_impl, .multiply, input, inputs[self.source_indices[4]], destinations[0], input.elemCount())) return error.PreparedRegionDispatchFailed;
                input = destinations[0];
            }
            if (runtime.termite_metal_decode_runtime_lora_linear_f32_device(runtime_handle, input.deviceHandle(), input.deviceByteOffset(), base.deviceHandle(), base.deviceByteOffset(), a.deviceHandle(), a.deviceByteOffset(), b.deviceHandle(), b.deviceByteOffset(), s.rows, s.width, s.rank, s.columns, s.coefficient, after_a.deviceHandle(), after_a.deviceByteOffset(), after_b.deviceHandle(), after_b.deviceByteOffset(), out.deviceHandle(), out.deviceByteOffset()) != 0) return error.PreparedRegionDispatchFailed;
            if (self.nplanes > first + 3) {
                const scaled = destinations[first + 3];
                if (runtime.termite_metal_decode_runtime_apply_scale_device(runtime_handle, after_b.deviceHandle(), after_b.deviceByteOffset(), after_b.elemCount(), s.coefficient, scaled.deviceHandle(), scaled.deviceByteOffset()) != 0) return error.PreparedRegionDispatchFailed;
            }
            for (outputs[0..args.outputs.len]) |output| output.noteDeviceWrite();
            return .completed;
        }
    };
}

/// The ordinary encoder combines an internal residual with LayerNorm. Bind
/// the frame's weight and bias directly to the same two Metal schedules.
pub fn ResidualNormOwner(comptime Backend: type) type {
    return struct {
        const Self = @This();
        const Norm = schedule.DispatchRequirement.ResidualNorm;
        allocator: std.mem.Allocator,
        compute: *Backend.Compute,
        spec: Norm,
        covered: [12]NodeId,
        ncovered: usize,
        literal: [1]NodeId,
        nliteral: usize,
        publish_sum: bool,
        input_shapes: [4]ml.graph.Shape,
        outputs: [2]region.Output,
        noutputs: usize,

        fn entry(self: *const Self) NodeId {
            return if (self.publish_sum) self.spec.sum else self.spec.output;
        }

        pub const table: region.Owned.VTable = .{ .matches = matches, .validate = validate, .dispatch = dispatch, .deinit = destroy };
        pub fn fromOwner(value: *const region.Owned) *const Self {
            return @ptrCast(@alignCast(value.context));
        }
        pub fn attests(ctx: *anyopaque, value: *const region.Owned) bool {
            if (value.vtable != &table) return false;
            const self = fromOwner(value);
            return @as(*anyopaque, @ptrCast(self.compute)) == ctx and value.entry_node == self.entry() and
                value.covered_nodes.ptr == &self.covered and value.covered_nodes.len == self.ncovered and
                value.input_nodes.ptr == &self.spec.operands and value.input_nodes.len == self.spec.operands.len and
                value.requirements.outputs.ptr == &self.outputs and value.requirements.outputs.len == self.noutputs and
                value.requirements.dispatch_workspace.byte_size == 0 and runtime.antfly_metal_residual_layer_norm_available(self.compute.provider_impl.raw_decode_runtime, self.publish_sum);
        }
        fn matches(raw: *anyopaque, args: region.Validate) bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (args.inputs.len != 4 or args.policy_key != 1 or !runtime.antfly_metal_residual_layer_norm_available(self.compute.provider_impl.raw_decode_runtime, self.publish_sum)) return false;
            for (args.inputs, self.input_shapes) |fact, shape| {
                const count = std.math.cast(usize, shape.numElements() orelse return false) orelse return false;
                if (!Backend.accepts(self.compute, fact, args.implementation, shape, std.math.mul(usize, count, 4) catch return false)) return false;
            }
            return true;
        }
        fn validate(_: *anyopaque, _: region.Validate) !void {}
        fn destroy(raw: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(raw));
            self.allocator.destroy(self);
        }
        pub fn append(compute: *Backend.Compute, request: region.Prepare, positions: []const u32, owners: *std.ArrayList(region.Owned)) !void {
            for (request.dispatch_requirements) |requirement| {
                if (requirement == .adapter_norm and schedule.isPartitionMember(requirement.adapter_norm.output, request.partition_nodes, positions)) break;
            } else return;
            var local: ?schedule.DeferralAnalysis = null;
            defer if (local) |analysis| analysis.deinit(request.allocator);
            const analysis = try schedule.DeferralAnalysis.get(request.deferral_analysis orelse &local, request.allocator, request.graph, request.reachable);
            loop: for (request.dispatch_requirements) |requirement| {
                if (requirement != .adapter_norm) continue;
                const s = requirement.adapter_norm;
                if (!schedule.isPartitionMember(s.sum, request.partition_nodes, positions) or !schedule.isPartitionMember(s.output, request.partition_nodes, positions)) continue;
                const graph = request.graph;
                const shape = graph.node(s.output).output_shape;
                if (s.rows == 0 or s.dim == 0 or s.rows > std.math.maxInt(i32) or s.dim > std.math.maxInt(i32) or !std.math.isFinite(s.eps) or s.eps <= 0) continue;
                const count = try std.math.mul(usize, s.rows, s.dim);
                if (shape.dtype != .f32 or shape.rank() != 2 or shape.dim(0) != s.rows or shape.dim(1) != s.dim or
                    !graph.node(s.sum).output_shape.eq(shape)) continue;
                const self = try request.allocator.create(Self);
                var installed = false;
                defer if (!installed) request.allocator.destroy(self);
                self.* = .{ .allocator = request.allocator, .compute = compute, .spec = s, .covered = undefined, .ncovered = 2, .literal = undefined, .nliteral = 0, .publish_sum = false, .input_shapes = undefined, .outputs = undefined, .noutputs = 1 };
                self.covered[0..2].* = .{ s.sum, s.output };
                if (s.decomposition) |steps| {
                    self.covered[2..].* = steps.nodes;
                    self.ncovered = self.covered.len;
                    self.literal[0] = steps.epsilon;
                    self.nliteral = 1;
                    for (steps.nodes) |id| {
                        if (!schedule.isPartitionMember(id, request.partition_nodes, positions) or
                            schedule.regionValueEscapes(graph, analysis.use_counts, &self.covered, id)) continue :loop;
                    }
                }
                self.publish_sum = schedule.regionValueEscapes(graph, analysis.use_counts, self.covered[0..self.ncovered], s.sum);
                if (self.publish_sum) self.noutputs += 1;
                self.outputs[0] = .{ .node = s.output, .logical = shape, .bytes = try std.math.mul(usize, count, 4) };
                self.outputs[1] = .{ .node = s.sum, .logical = shape, .bytes = self.outputs[0].bytes };
                var facts: [4]Binding = undefined;
                for (s.operands, &facts, &self.input_shapes, 0..) |node, *fact, *logical, i| {
                    if (std.mem.indexOfScalar(NodeId, s.operands[0..i], node) != null) continue :loop;
                    logical.* = graph.node(node).output_shape;
                    if (logical.dtype != .f32 or (i < 2 and !logical.eq(shape)) or (i >= 2 and (logical.rank() != 1 or logical.dim(0) != s.dim))) continue :loop;
                    fact.* = request.node_facts[node];
                    if ((graph.node(node).op != .parameter or fact.* != .tensor) and positions[node] >= positions[self.entry()]) continue :loop;
                }
                if (!matches(self, .{ .implementation = request.implementation, .policy_key = request.policy_key, .inputs = &facts, .outputs = &.{} })) continue;
                try owners.append(request.allocator, .{ .context = self, .implementation = request.implementation, .key = s.output, .policy_key = request.policy_key, .covered_nodes = self.covered[0..self.ncovered], .literal_nodes = self.literal[0..self.nliteral], .entry_node = self.entry(), .input_nodes = &self.spec.operands, .requirements = .{ .outputs = self.outputs[0..self.noutputs], .requires_execution_profile = false, .uncovered = .{} }, .vtable = &table });
                installed = true;
            }
        }
        fn dispatch(raw: *anyopaque, args: region.Invocation) !region.Outcome {
            const self: *Self = @ptrCast(@alignCast(raw));
            const out = Backend.dense(args.outputs[0].tensor) orelse return error.PreparedRegionOutputMismatch;
            try Backend.validateOutput(self.compute, out, args.outputs[0].authority orelse return error.InvalidPhysicalStorageAuthority);
            var inputs: [4]Tensor = undefined;
            for (args.inputs, &inputs) |input, *tensor| {
                tensor.* = Backend.dense(input) orelse return error.PreparedRegionBindingChanged;
                if (Backend.overlap(tensor.*, out)) return error.InvalidAssignedAlias;
            }
            const a, const b, const w, const bias = inputs;
            const sum: ?Tensor = if (self.publish_sum) blk: {
                const value = Backend.dense(args.outputs[1].tensor) orelse return error.PreparedRegionOutputMismatch;
                try Backend.validateOutput(self.compute, value, args.outputs[1].authority orelse return error.InvalidPhysicalStorageAuthority);
                if (Backend.overlap(value, out)) return error.InvalidAssignedAlias;
                for (inputs) |input| if (Backend.overlap(input, value)) return error.InvalidAssignedAlias;
                break :blk value;
            } else null;
            if (runtime.antfly_metal_residual_layer_norm_buffers(self.compute.provider_impl.raw_decode_runtime, a.deviceHandle(), a.deviceByteOffset(), b.deviceHandle(), b.deviceByteOffset(), w.deviceHandle(), w.deviceByteOffset(), bias.deviceHandle(), bias.deviceByteOffset(), self.spec.rows, self.spec.dim, self.spec.eps, if (sum) |v| v.deviceHandle() else null, if (sum) |v| v.deviceByteOffset() else 0, out.deviceHandle(), out.deviceByteOffset()) != 0) return error.PreparedRegionDispatchFailed;
            if (sum) |v| v.noteDeviceWrite();
            out.noteDeviceWrite();
            return .completed;
        }
    };
}
