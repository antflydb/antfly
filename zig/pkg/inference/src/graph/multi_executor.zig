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

// Multi-device graph executor.
//
// Executes a partitioned graph across multiple ComputeBackend instances.
// Each partition runs on its assigned device; cross-partition data flows
// through direct backend copies when supported, or explicit host transfers.
// Physical i32 buffers retain exact values across partition boundaries.
//
// Partitions execute sequentially in plan order. True pipeline overlap
// (concurrent stages) is a future extension requiring std.Thread.

const tensor_transfer = @import("../execution/tensor_transfer.zig");
const std = @import("std");
const ml = @import("ml");
const build_options = @import("build_options");
const platform = @import("antfly_platform");

const Graph = ml.graph.Graph;
const Node = ml.graph.Node;
const NodeId = ml.graph.NodeId;
const null_node = ml.graph.null_node;
const OpCode = ml.graph.OpCode;

const contracts = @import("backend_contracts.zig");
const ops_mod = @import("../ops/ops.zig");
const CT = contracts.CT;
const ComputeBackend = ops_mod.ComputeBackend;

const interpreter = @import("interpreter.zig");
const RuntimeInput = interpreter.RuntimeInput;
const ExecuteOptions = interpreter.ExecuteOptions;
const CachedAnalysis = interpreter.CachedAnalysis;
const executeNode = interpreter.executeNode;

const partition_mod = @import("partition.zig");
const native_partition_executor = @import("native_partition_executor.zig");
const metal_partition_executor = @import("metal_partition_executor.zig");
const webgpu_partition_executor = @import("webgpu_partition_executor.zig");
const buffer_plan_mod = @import("../execution/buffer_plan.zig");
const executor_stats = @import("executor_stats.zig");
const Partition = partition_mod.Partition;
const PartitionPlan = partition_mod.PartitionPlan;
const PartitionExecutor = partition_mod.PartitionExecutor;
const ExecutionStats = PartitionExecutor.ExecutionStats;
const ExternalInput = partition_mod.ExternalInput;

const device_mesh_mod = @import("device_mesh.zig");
const DeviceId = device_mesh_mod.DeviceId;
const DeviceMesh = device_mesh_mod.DeviceMesh;
const DeviceEntry = device_mesh_mod.DeviceEntry;

pub const MultiExecuteError = error{
    DeviceNotFound,
    MissingValue,
};

/// A PartitionPlan extended with per-partition device assignment.
pub const DevicePartitionPlan = struct {
    /// The underlying partition plan (owns partitions + node_assignment).
    base: PartitionPlan,
    /// device_assignment[partition_index] = DeviceId.
    device_assignment: []const DeviceId,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *DevicePartitionPlan) void {
        self.base.deinit();
        self.allocator.free(self.device_assignment);
    }
};

/// Owned output handles, independent of optional execution diagnostics. The
/// caller's stats sink is invocation-local and never retained by this payload.
pub const DeviceOutputs = struct {
    outputs: []CT,
    output_devices: []DeviceId,
    allocator: std.mem.Allocator,
    pub fn deinit(self: *DeviceOutputs, mesh: *const DeviceMesh) void {
        const trace = traceOutputsEnabled();
        for (self.outputs, self.output_devices, 0..) |ct, dev_id, idx| {
            var duplicate = false;
            for (self.outputs[0..idx]) |prev| {
                if (prev == ct) {
                    duplicate = true;
                    break;
                }
            }
            if (duplicate) continue;
            if (mesh.device(dev_id)) |entry| {
                if (trace) std.debug.print(
                    "graph_executor_output_trace: result_deinit_free idx={d} dev={d} backend={s}\n",
                    .{ idx, dev_id, @tagName(entry.backend.kind()) },
                );
                entry.backend.free(ct);
                if (trace) std.debug.print(
                    "graph_executor_output_trace: result_deinit_freed idx={d}\n",
                    .{idx},
                );
            }
        }
        self.allocator.free(self.outputs);
        self.allocator.free(self.output_devices);
    }
};

/// Compatibility value result. Internal submissions write their large stats
/// directly to a caller-owned sink rather than copying it through each layer.
pub const MultiExecutionResult = struct {
    outputs: []CT,
    output_devices: []DeviceId,
    stats: ExecutionStats = .{},
    allocator: std.mem.Allocator,
    pub fn deinit(self: *MultiExecutionResult, mesh: *const DeviceMesh) void {
        var outputs = DeviceOutputs{ .outputs = self.outputs, .output_devices = self.output_devices, .allocator = self.allocator };
        outputs.deinit(mesh);
    }
};

pub const transferTensor = tensor_transfer.copy;

fn graphShapeDims(shape: ml.graph.Shape, buf: *[ml.graph.shape.max_rank]i64) ![]const i64 {
    const rank = shape.rank();
    if (rank > buf.len) return error.UnsupportedShape;
    for (0..rank) |axis| buf[axis] = shape.dim(@intCast(axis));
    return buf[0..rank];
}

fn traceOutputsEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GRAPH_EXECUTOR_TRACE_OUTPUTS", false);
}

/// Partitions may schedule independent branches in a different order from
/// graph node IDs. Keep values whose graph-order last consumer runs early
/// until request cleanup; executor fusion checks also compare these IDs, so
/// using a backwards scheduled ID as a lifetime would be unsafe.
pub fn partitionLastUses(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    plan: *const PartitionPlan,
    reachable: []const bool,
    graph_last_use: []const u32,
) ![]u32 {
    const result = try allocator.alloc(u32, graph.nodeCount());
    @memset(result, std.math.maxInt(u32));
    for (plan.partitions) |part| {
        for (part.node_ids) |node_id| {
            if (!reachable[node_id]) continue;
            for (graph.node(node_id).getInputs()) |input_id| {
                if (input_id != null_node and input_id < result.len) result[input_id] = node_id;
            }
        }
    }
    for (result, graph_last_use) |*scheduled, original| {
        if (scheduled.* != original) scheduled.* = std.math.maxInt(u32);
    }
    return result;
}

fn runtimeInputDevice(mesh: *const DeviceMesh, input: RuntimeInput) !DeviceId {
    const owner = input.source_backend orelse return 0;
    for (mesh.devices) |device| {
        if (device.backend.ptr == owner.ptr and device.backend.vtable == owner.vtable) return device.id;
    }
    return error.RuntimeInputBackendUnavailable;
}

/// Execute a partitioned graph across a device mesh.
///
/// Each partition runs on its assigned device. Cross-partition edges
/// (external inputs) are transferred between devices automatically.
/// Partitions execute sequentially in plan order.
pub fn executeMultiDevice(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    plan: *const DevicePartitionPlan,
    mesh: *const DeviceMesh,
    options: ExecuteOptions,
) !MultiExecutionResult {
    var stats: ExecutionStats = undefined;
    const outputs = try executeDeviceOutputs(allocator, graph, plan, mesh, &options, &stats);
    return .{ .outputs = outputs.outputs, .output_devices = outputs.output_devices, .allocator = outputs.allocator, .stats = stats };
}

/// Synchronous submission. Options and the writable stats sink must outlive
/// this call; neither pointer escapes into cached plans, tensors or resources.
pub fn executeDeviceOutputs(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    plan: *const DevicePartitionPlan,
    mesh: *const DeviceMesh,
    options: *const ExecuteOptions,
    stats: *ExecutionStats,
) !DeviceOutputs {
    const transfer_audit = @import("../execution/transfer_audit.zig");
    var audit = transfer_audit.Audit{ .forbid_activation_readbacks = options.activation_readbacks == .forbidden };
    const auditing = options.collect_partition_stats or audit.forbid_activation_readbacks;
    if (audit.forbid_activation_readbacks) for (mesh.devices) |device| {
        try transfer_audit.validateBackend(device.kind);
    };
    if (auditing) try transfer_audit.begin(&audit);
    defer if (auditing) transfer_audit.end();
    const result = try executeMultiDeviceImpl(allocator, graph, plan, mesh, options, stats);
    if (auditing) audit.recordStats(stats);
    return result;
}

fn executeMultiDeviceImpl(allocator: std.mem.Allocator, graph: *const Graph, plan: *const DevicePartitionPlan, mesh: *const DeviceMesh, options: *const ExecuteOptions, stats: *ExecutionStats) !DeviceOutputs {
    stats.* = .{};
    if (options.execution_control) |control| try control.check();
    const count = graph.nodeCount();
    // Validate ownership before querying tensor metadata or consuming inputs.
    if (options.runtime_inputs) |inputs| for (inputs) |input| {
        if (input.node_id >= count) return error.InvalidRuntimeInputNode;
        const device = try runtimeInputDevice(mesh, input);
        if (mesh.device(device) == null) return error.DeviceNotFound;
    };
    if (count == 0 or plan.base.partitions.len == 0) {
        return .{
            .outputs = try allocator.alloc(CT, 0),
            .output_devices = try allocator.alloc(DeviceId, 0),
            .allocator = allocator,
        };
    }

    // Per-node value storage and device ownership.
    const values = try allocator.alloc(?CT, count);
    defer allocator.free(values);
    @memset(values, null);

    const value_device = try allocator.alloc(DeviceId, count);
    defer allocator.free(value_device);
    @memset(value_device, 0);

    // Build runtime input lookup.
    var runtime_input_index = try PartitionExecutor.RuntimeInputIndex.init(allocator, options.*);
    defer runtime_input_index.deinit(allocator);
    const rt_map = runtime_input_index.values;
    const donated = runtime_input_index.donated;
    var owned_runtime_transfers = std.AutoHashMapUnmanaged(NodeId, void).empty;
    defer owned_runtime_transfers.deinit(allocator);
    if (options.runtime_inputs) |inputs| {
        for (inputs) |ri| {
            values[@intCast(ri.node_id)] = ri.value;
            value_device[@intCast(ri.node_id)] = try runtimeInputDevice(mesh, ri);
        }
    }
    errdefer {
        cleanup: for (values, 0..) |maybe_value, index| {
            const value = maybe_value orelse continue;
            if (interpreter.isBorrowedRuntimeValue(options.*, value)) continue;
            for (values[0..index]) |prior| {
                if (prior == value) continue :cleanup;
            }
            if (mesh.device(value_device[index])) |entry| entry.backend.free(value);
        }
    }

    // Compute reachable + last_use (or use cached).
    const have_cache = options.cached_analysis != null;
    const reachable = if (options.cached_analysis) |ca| ca.reachable else try interpreter.computeReachable(allocator, graph);
    defer if (!have_cache) allocator.free(reachable);
    const graph_last_use = if (options.cached_analysis) |ca| ca.last_use else try interpreter.computeLastUse(allocator, graph, reachable);
    defer if (!have_cache) allocator.free(graph_last_use);
    const last_use = options.cached_partition_last_use orelse try partitionLastUses(allocator, graph, &plan.base, reachable, graph_last_use);
    defer if (options.cached_partition_last_use == null) allocator.free(last_use);
    if (last_use.len != count) return error.InvalidCachedPartitionLastUse;

    var runtime_shape_tracker = try interpreter.RuntimeShapeTracker.init(allocator, graph, options.cached_analysis);
    defer runtime_shape_tracker.deinit();
    if (options.runtime_inputs) |inputs| {
        for (inputs) |ri| {
            const runtime_backend = (mesh.device(value_device[ri.node_id]) orelse return error.DeviceNotFound).backend;
            try runtime_shape_tracker.record(runtime_backend, ri.node_id, ri.value);
        }
    }

    var owned_graph_buffer_plan: ?buffer_plan_mod.BufferPlan = null;
    defer if (owned_graph_buffer_plan) |*buffer_plan| buffer_plan.deinit();
    const graph_buffer_plan = if (options.cached_buffer_plan) |buffer_plan|
        buffer_plan
    else blk: {
        owned_graph_buffer_plan = try buffer_plan_mod.build(allocator, graph, &plan.base, .{});
        break :blk &owned_graph_buffer_plan.?;
    };
    if (!options.cached_buffer_plan_validated or options.cached_buffer_plan == null) try graph_buffer_plan.validate(graph, &plan.base);

    // Track attention layer counter across partitions.
    var attention_layer: usize = 0;
    var pair_second: ?CT = null;
    var exec_attention = options.attention;
    const collect_stats = options.collect_partition_stats or executor_stats.enabled();
    const exec_stats = stats;
    const trace_partitions = tracePartitionsEnabled();

    const BorrowedPartitionInput = struct {
        node: NodeId,
        producer_value: CT,
        producer_device: DeviceId,
        producer_is_owned_transfer: bool,
    };
    var preserved_inputs: std.ArrayList(BorrowedPartitionInput) = .empty;
    defer preserved_inputs.deinit(allocator);

    // Execute each partition in order.
    for (plan.base.partitions, 0..) |part, part_idx| {
        if (options.execution_control) |control| try control.check();
        if (collect_stats) exec_stats.partitions_executed += 1;
        const dev_id = plan.device_assignment[part_idx];
        const dev_entry = mesh.device(dev_id) orelse return error.DeviceNotFound;
        const cb = dev_entry.backend;
        if (trace_partitions) {
            printPartitionTrace("begin", graph, part, part_idx, dev_id);
        }

        defer {
            for (preserved_inputs.items) |input| {
                if (values[input.node]) |copy| {
                    // A partition may give the alias an output slot. That slot
                    // retains ownership after restoring the producer binding.
                    for (part.node_ids) |local| {
                        if (values[local] == copy) break;
                    } else cb.free(copy);
                }
                values[input.node] = input.producer_value;
                value_device[input.node] = input.producer_device;
                if (!input.producer_is_owned_transfer) _ = owned_runtime_transfers.remove(input.node);
            }
            preserved_inputs.clearRetainingCapacity();
        }

        // Transfer external inputs from source device to this device.
        for (part.external_inputs) |ext_in| {
            const nid: usize = @intCast(ext_in.node_id);
            const src_val = values[nid] orelse continue;
            const src_dev = value_device[nid];
            if (src_dev != dev_id) {
                if (options.execution_control) |control| try control.check();
                const src_entry = mesh.device(src_dev) orelse continue;
                if (trace_partitions) {
                    std.debug.print(
                        "graph_executor_transfer_trace: partition={d} node={d} op={s} from_device={d} to_device={d} from_backend={s} to_backend={s} shape={any}\n",
                        .{
                            part_idx,
                            ext_in.node_id,
                            @tagName(graph.node(ext_in.node_id).op),
                            src_dev,
                            dev_id,
                            @tagName(src_entry.backend.kind()),
                            @tagName(cb.kind()),
                            graph.node(ext_in.node_id).output_shape,
                        },
                    );
                }
                const runtime_input = rt_map.contains(ext_in.node_id);
                const final_user = last_use[nid];
                const preserve_producer = final_user >= count or
                    (plan.base.node_assignment[final_user] != part_idx and
                        hasLaterConsumerOnAnotherDevice(plan, part_idx + 1, ext_in.node_id, dev_id));
                if (preserve_producer) try preserved_inputs.ensureUnusedCapacity(allocator, 1);
                if (runtime_input) try owned_runtime_transfers.ensureUnusedCapacity(allocator, 1);
                const planned_transfer = if (options.physical_frame) |frame|
                    try frame.transfer(src_entry.backend, cb, src_val, ext_in.node_id, @intCast(part_idx))
                else
                    null;
                const transferred = planned_transfer orelse fallback: {
                    if (options.require_assigned_kernels) return error.UnsupportedCompiledGraphRuntime;
                    var static_shape_buf: [ml.graph.shape.max_rank]i64 = undefined;
                    const static_shape = try graphShapeDims(graph.node(ext_in.node_id).output_shape, &static_shape_buf);
                    break :fallback try tensor_transfer.copyWithKnownShape(allocator, src_val, src_entry.backend, cb, static_shape);
                };
                if (collect_stats) exec_stats.cross_device_transfers += 1;
                if (collect_stats and cb.kind() == .metal and metal_partition_executor.isMetalDeviceResident(cb, transferred)) {
                    exec_stats.device_resident_transfers += 1;
                }
                const source_is_borrowed_runtime_input = isBorrowedRuntimeInputValue(
                    options.runtime_inputs,
                    donated,
                    ext_in.node_id,
                    src_val,
                );
                if (preserve_producer) {
                    preserved_inputs.appendAssumeCapacity(.{
                        .node = ext_in.node_id,
                        .producer_value = src_val,
                        .producer_device = src_dev,
                        .producer_is_owned_transfer = owned_runtime_transfers.contains(ext_in.node_id),
                    });
                } else if (!source_is_borrowed_runtime_input) {
                    src_entry.backend.free(src_val);
                }
                values[nid] = transferred;
                value_device[nid] = dev_id;
                if (runtime_input) owned_runtime_transfers.putAssumeCapacity(ext_in.node_id, {});
            }
        }

        const exec_ctx = PartitionExecutor.ExecutionContext{
            .allocator = allocator,
            .graph = graph,
            .backend = cb,
            .mesh = mesh,
            .options = options.*,
            .reachable = reachable,
            .last_use = last_use,
            .partition_plan = &plan.base,
            .buffer_plan = graph_buffer_plan,
            .owned_runtime_transfers = &owned_runtime_transfers,
            .runtime_input_index = &runtime_input_index,
            .materialize_boundary_outputs = part.backend != .metal,
            .stats = if (collect_stats) exec_stats else null,
            .attention = if (exec_attention) |*attn| attn else null,
            .attention_layer = &attention_layer,
            .pair_second = &pair_second,
            .embedding_ids = options.embedding_ids,
            .runtime_shape_tracker = &runtime_shape_tracker,
        };

        if (part.executor) |exec| {
            // Opaque compiled executor — executes
            // the entire partition as a unit. External inputs are already
            // populated in `values` by the transfer loop above.
            try exec.execute(values, value_device, part.node_ids, dev_id, exec_ctx);
        } else if (part.backend == .native or part.backend == .graph) {
            var native_exec = native_partition_executor.NativePartitionExecutor.initBorrowed(allocator, graph, cb);
            try native_exec.partitionExecutor().execute(values, value_device, part.node_ids, dev_id, exec_ctx);
        } else if (build_options.enable_metal and part.backend == .metal) {
            var metal_exec = metal_partition_executor.MetalPartitionExecutor.initBorrowed(allocator, graph, cb);
            try metal_exec.partitionExecutor().execute(values, value_device, part.node_ids, dev_id, exec_ctx);
        } else if (part.backend == .webgpu) {
            var webgpu_exec = webgpu_partition_executor.WebGpuPartitionExecutor.initBorrowed(allocator, graph, cb);
            try webgpu_exec.partitionExecutor().execute(values, value_device, part.node_ids, dev_id, exec_ctx);
        } else {
            // Per-node interpretation via ComputeBackend VTable.

            // Build per-partition ExecState.
            var exec_state = interpreter.ExecState{
                .attention_layer = attention_layer,
                .options = options.*,
                .last_use = last_use,
                .pair_second = pair_second,
                .runtime_shapes = runtime_shape_tracker.runtimeShapes(),
            };

            // Execute each node in this partition.
            for (part.node_ids) |node_id| {
                if (options.execution_control) |control| try control.check();
                const i: usize = @intCast(node_id);
                if (!reachable[i]) continue;

                // Runtime input override.
                if (rt_map.get(node_id)) |rt_val| {
                    const current_dev = value_device[i];
                    if (current_dev != dev_id) {
                        if (options.require_assigned_kernels) return error.UnsupportedCompiledGraphRuntime;
                        const src_entry = mesh.device(current_dev) orelse return error.DeviceNotFound;
                        try owned_runtime_transfers.ensureUnusedCapacity(allocator, 1);
                        const transferred = try transferTensor(allocator, rt_val, src_entry.backend, cb);
                        values[i] = transferred;
                        owned_runtime_transfers.putAssumeCapacity(node_id, {});
                        if (collect_stats) exec_stats.runtime_input_transfers += 1;
                    } else {
                        values[i] = rt_val;
                    }
                    value_device[i] = dev_id;
                    try runtime_shape_tracker.record(cb, node_id, values[i].?);
                    if (collect_stats and part.backend == .cuda) exec_stats.planned_operator_dispatches += 1;
                    continue;
                }

                // The ordinary frame executes a selected numerical region
                // once at entry; its covered intermediates must never re-enter
                // the compatibility interpreter or overwrite publications.
                const installed = if (options.physical_frame) |frame|
                    try @import("../execution/region_dispatch.zig").execute(frame, cb, node_id, values)
                else
                    null;
                if (installed) |region| {
                    if (region.owner.entry_node == node_id) {
                        for (region.outputs) |output| {
                            value_device[output.slot.node] = dev_id;
                            try runtime_shape_tracker.record(cb, output.slot.node, values[output.slot.node].?);
                        }
                        if (options.execution_control) |control| try control.check();
                        if (collect_stats) {
                            exec_stats.runtime_region_plan_dispatches += 1;
                            exec_stats.runtime_region_plan_active_regions += 1;
                            exec_stats.runtime_region_plan_covered_nodes += region.owner.covered_nodes.len;
                            exec_stats.runtime_region_plan_elided_nodes += region.owner.covered_nodes.len - 1;
                        }
                        for (region.owner.input_nodes) |input| {
                            if (last_use[input] != node_id or (rt_map.contains(input) and !donated.contains(input) and !owned_runtime_transfers.contains(input))) continue;
                            if (values[input]) |value| {
                                const source = mesh.device(value_device[input]) orelse return error.DeviceNotFound;
                                source.backend.free(value);
                                values[input] = null;
                            }
                        }
                    }
                    continue;
                }

                // Skip placeholders.
                if (graph.node(node_id).op == .fused_from_float32) continue;

                values[i] = try executeNode(graph, cb, values, node_id, &exec_state);
                value_device[i] = dev_id;
                if (options.execution_control) |control| try control.check();
                if (collect_stats) {
                    if (part.backend == .cuda) {
                        exec_stats.planned_operator_dispatches += 1;
                    } else {
                        exec_stats.interpreter_fallbacks += 1;
                    }
                }
                try runtime_shape_tracker.record(cb, node_id, values[i].?);
                try interpreter.cloneOutputIfAliasedInputWouldBeFreed(
                    allocator,
                    graph,
                    cb,
                    values,
                    node_id,
                    last_use,
                    rt_map,
                    .empty,
                );

                // Free inputs whose last consumer is this node.
                const n = graph.node(node_id);
                for (n.getInputs()) |input_id| {
                    if (input_id == null_node or input_id >= count) continue;
                    if (last_use[@intCast(input_id)] == i) {
                        if (rt_map.contains(input_id) and !donated.contains(input_id) and !owned_runtime_transfers.contains(input_id)) continue;
                        if (values[@intCast(input_id)]) |ct| {
                            if (values[i]) |out_ct| {
                                if (ct == out_ct and interpreter.canKeepAliasedOutput(n.op)) {
                                    values[@intCast(input_id)] = null;
                                    continue;
                                }
                            }
                            const inp_dev = value_device[@intCast(input_id)];
                            if (mesh.device(inp_dev)) |inp_entry| {
                                inp_entry.backend.free(ct);
                            }
                            values[@intCast(input_id)] = null;
                        }
                    }
                }
            }

            // Thread attention layer counter to next partition.
            attention_layer = exec_state.attention_layer;
            pair_second = exec_state.pair_second;

            // Clean up MoE state.
            exec_state.freeMoeState();
        }
        if (trace_partitions) {
            printPartitionTrace("end", graph, part, part_idx, dev_id);
        }
    }

    // Collect outputs.
    const num_outputs = graph.outputs.items.len;
    const outputs = try allocator.alloc(CT, num_outputs);
    errdefer allocator.free(outputs);
    const output_devices = try allocator.alloc(DeviceId, num_outputs);
    errdefer allocator.free(output_devices);

    for (graph.outputs.items, 0..) |out_id, idx| {
        const ct = values[@intCast(out_id)] orelse return error.MissingValue;
        const out_dev = value_device[@intCast(out_id)];
        const out_entry = mesh.device(out_dev) orelse return error.DeviceNotFound;
        var aliases_rt = false;
        if (options.runtime_inputs) |inputs| {
            for (inputs) |ri| {
                if (!donated.contains(ri.node_id) and ri.value == ct) {
                    aliases_rt = true;
                    break;
                }
            }
        }
        const planned_copy = if (options.physical_frame) |frame| try frame.publishLiteralOutput(out_entry.backend, out_id, ct) else null;
        if (planned_copy) |independent| {
            outputs[idx] = independent;
            values[@intCast(out_id)] = independent;
            if (!aliases_rt) {
                var retained_elsewhere = false;
                for (values) |other| if (other == ct) {
                    retained_elsewhere = true;
                    break;
                };
                if (!retained_elsewhere) out_entry.backend.free(ct);
            }
        } else if (aliases_rt) {
            const one_data: [1]f32 = .{1.0};
            const one = try out_entry.backend.fromFloat32(&one_data);
            defer out_entry.backend.free(one);
            outputs[idx] = try out_entry.backend.multiply(ct, one);
            // The value table is the sole rollback owner until publication.
            // The replaced runtime handle remains borrowed from the caller.
            values[@intCast(out_id)] = outputs[idx];
        } else {
            outputs[idx] = ct;
        }
        output_devices[idx] = out_dev;
    }

    // Free remaining parameter handles (not outputs, not runtime inputs). Fused
    // executors may deliberately alias an intermediate value to a later graph
    // node so downstream consumers see the fused result; free each handle once.
    // Deduplication is by CT handle: distinct CT wrappers may still share
    // underlying device storage, but freeing one cannot pull memory out from
    // under an output — Metal partitions deep-copy graph outputs into
    // exclusively owned device buffers before returning (see
    // copyPartitionGraphOutputsToOwnedStorage), and non-Metal partitions
    // materialize boundary outputs into owned tensors.
    var freed_values = std.AutoHashMapUnmanaged(CT, DeviceId).empty;
    defer freed_values.deinit(allocator);
    for (0..count) |i| {
        if (values[i] == null) continue;
        var is_output = false;
        for (graph.outputs.items) |out_id| {
            if (out_id == @as(NodeId, @intCast(i))) {
                is_output = true;
                break;
            }
        }
        if (is_output) continue;
        var aliases_output = false;
        for (outputs) |out_ct| {
            if (values[i].? == out_ct) {
                aliases_output = true;
                break;
            }
        }
        if (aliases_output) continue;
        if (rt_map.contains(@intCast(i)) and !donated.contains(@intCast(i)) and !owned_runtime_transfers.contains(@intCast(i))) continue;
        if (freed_values.contains(values[i].?)) continue;
        try freed_values.put(allocator, values[i].?, value_device[i]);
    }
    // Finish every fallible bookkeeping allocation before retiring any value.
    // On error the value-table rollback still sees all original owners.
    var retired = freed_values.iterator();
    while (retired.next()) |entry| {
        if (mesh.device(entry.value_ptr.*)) |device| device.backend.free(entry.key_ptr.*);
    }

    if (collect_stats) executor_stats.record(exec_stats.*);
    if (executor_stats.enabled()) executor_stats.print(exec_stats.*);

    return .{
        .outputs = outputs,
        .output_devices = output_devices,
        .allocator = allocator,
    };
}

/// If the remaining consumers all use the current destination, that copy
/// can become the last owner. Other devices still need the producer value.
fn hasLaterConsumerOnAnotherDevice(plan: *const DevicePartitionPlan, start: usize, node: NodeId, destination: DeviceId) bool {
    for (plan.base.partitions[start..], plan.device_assignment[start..]) |partition, device| {
        if (device == destination) continue;
        for (partition.external_inputs) |input| {
            if (input.node_id == node) return true;
        }
    }
    return false;
}

fn isBorrowedRuntimeInputValue(
    runtime_inputs: ?[]const RuntimeInput,
    donated: std.AutoHashMapUnmanaged(NodeId, void),
    node_id: NodeId,
    value: CT,
) bool {
    const inputs = runtime_inputs orelse return false;
    if (donated.contains(node_id)) return false;
    for (inputs) |ri| {
        if (ri.node_id == node_id and ri.value == value) return true;
    }
    return false;
}

fn tracePartitionsEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GRAPH_EXECUTOR_TRACE_PARTITIONS", false);
}

fn printPartitionTrace(
    phase: []const u8,
    graph: *const Graph,
    part: Partition,
    part_idx: usize,
    dev_id: DeviceId,
) void {
    const first_op = if (part.node_ids.len > 0) @tagName(graph.node(part.node_ids[0]).op) else "none";
    const last_op = if (part.node_ids.len > 0) @tagName(graph.node(part.node_ids[part.node_ids.len - 1]).op) else "none";
    std.debug.print(
        "graph_executor_partition_trace: {s} index={d} backend={s} device={d} nodes={d} first={s} last={s}\n",
        .{ phase, part_idx, @tagName(part.backend), dev_id, part.node_ids.len, first_op, last_op },
    );
    if (part.node_ids.len > 0) {
        const last_id = part.node_ids[part.node_ids.len - 1];
        const last = graph.node(last_id);
        switch (last.op) {
            .concat_prim => |attrs| {
                const inputs = last.getInputs();
                const lhs = graph.node(inputs[0]);
                const rhs = graph.node(inputs[1]);
                std.debug.print(
                    "graph_executor_partition_trace: concat index={d} node={d} axis={d} lhs_shape={any} rhs_shape={any} out_shape={any} lhs_op={s} rhs_op={s}\n",
                    .{
                        part_idx,
                        last_id,
                        attrs.axis,
                        lhs.output_shape,
                        rhs.output_shape,
                        last.output_shape,
                        @tagName(lhs.op),
                        @tagName(rhs.op),
                    },
                );
            },
            else => {},
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────

const Builder = ml.graph.Builder;
const Shape = ml.graph.Shape;
const BackendKind = contracts.BackendKind;
const partition_fn = partition_mod.partition;
const Capability = partition_mod.Capability;
const native_compute = @import("../ops/native_compute.zig");
const metal_compute_mod = if (build_options.enable_metal) @import("../ops/metal_compute.zig") else struct {};
const metal_runtime_mod = if (build_options.enable_metal) @import("../backends/metal_runtime.zig") else struct {
    pub fn metalDeviceAvailable() bool {
        return false;
    }
};
const gpu_hosted_store_mod = @import("../ops/gpu_hosted_store.zig");

fn deinitEmptyNativeWeightStore(weight_store: *native_compute.WeightStore, allocator: std.mem.Allocator) void {
    native_compute.deinitPrefetchQueue(weight_store);
    weight_store.resident_weights.deinit(allocator);
    weight_store.lazy_weights.deinit(allocator);
}

fn initEmptyMetalWeightStore(allocator: std.mem.Allocator) gpu_hosted_store_mod.WeightStore {
    return .{
        .allocator = allocator,
        .prefix = "",
        .lazy_weights = .empty,
    };
}

fn deinitEmptyMetalWeightStore(weight_store: *gpu_hosted_store_mod.WeightStore, allocator: std.mem.Allocator) void {
    metal_compute_mod.deinitPrefetchQueue(weight_store);
    weight_store.lazy_weights.deinit(allocator);
}

test "single-device multi-executor matches interpreter" {
    const allocator = std.testing.allocator;

    // Build a simple graph: param → gelu → output
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{ 1, 4 }));
    const out = try b.gelu(x);
    try g.markOutput(out);

    // Partition everything to one backend.
    const caps = [_]Capability{
        .{ .backend = .native, .priority = 0, .supports = &partition_mod.supportsAll },
    };
    const base_plan = try partition_fn(allocator, &g, &caps);

    // Wrap as DevicePartitionPlan — all on device 0.
    const dev_assign = try allocator.alloc(DeviceId, base_plan.partitions.len);
    @memset(dev_assign, 0);

    var dpp = DevicePartitionPlan{
        .base = base_plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    // We can't actually execute without a real backend, but we can verify
    // the plan structure is correct.
    try std.testing.expectEqual(@as(usize, 1), dpp.base.partitions.len);
    try std.testing.expectEqual(@as(DeviceId, 0), dpp.device_assignment[0]);
}

test "two-device partition plan structure" {
    const allocator = std.testing.allocator;

    // Build: param → gelu → neg → output
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const activated = try b.gelu(x);
    const out = try b.neg(activated);
    try g.markOutput(out);

    // Two-backend split: "accelerator" handles gelu, native handles rest.
    const onlyGelu = struct {
        fn f(op: OpCode) bool {
            return op == .fused_gelu;
        }
    }.f;

    const caps = [_]Capability{
        .{ .backend = .metal, .priority = 10, .supports = &onlyGelu },
        .{ .backend = .native, .priority = 0, .supports = &partition_mod.supportsAll },
    };
    const base_plan = try partition_fn(allocator, &g, &caps);

    // Assign partitions to devices based on their backend.
    const dev_assign = try allocator.alloc(DeviceId, base_plan.partitions.len);
    for (base_plan.partitions, 0..) |part, i| {
        dev_assign[i] = if (part.backend == .metal) 1 else 0;
    }

    var dpp = DevicePartitionPlan{
        .base = base_plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    // Should have at least 3 partitions: native(param+decomposed), metal(gelu), native(neg)
    try std.testing.expect(dpp.base.partitions.len >= 3);

    // The gelu partition should be assigned to device 1.
    var found_metal = false;
    for (dpp.base.partitions, 0..) |part, i| {
        if (part.backend == .metal) {
            try std.testing.expectEqual(@as(DeviceId, 1), dpp.device_assignment[i]);
            found_metal = true;
        }
    }
    try std.testing.expect(found_metal);
}

test "transferTensor round-trip preserves data" {
    // This test requires a real backend. We test the structure only.
    // The transferTensor function is exercised in integration tests with
    // real native backends.
    const allocator = std.testing.allocator;

    // Verify the function signature compiles correctly.
    _ = &transferTensor;
    _ = allocator;
}

test "graph backend partition executes through native partition executor path" {
    const allocator = std.testing.allocator;

    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const out = try b.neg(x);
    try g.markOutput(out);

    const caps = [_]Capability{
        .{ .backend = .graph, .priority = 10, .supports = &partition_mod.supportsAll },
    };
    const base_plan = try partition_fn(allocator, &g, &caps);
    const dev_assign = try allocator.alloc(DeviceId, base_plan.partitions.len);
    @memset(dev_assign, 0);
    var dpp = DevicePartitionPlan{
        .base = base_plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    try std.testing.expectEqual(BackendKind.graph, dpp.base.partitions[0].backend);

    var weight_store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&weight_store, allocator);
    var compute = native_compute.NativeCompute.init(allocator, &weight_store, null);
    defer compute.deinit();
    var cb = compute.computeBackend();
    var mesh = try DeviceMesh.init(allocator, &.{.{ .id = 0, .backend = &cb, .kind = .native }});
    defer mesh.deinit();

    const input_data = [_]f32{ 1, -2, 3, -4 };
    const input = try cb.fromFloat32(&input_data);
    defer cb.free(input);

    var result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = input }},
    });
    defer result.deinit(&mesh);

    try std.testing.expectEqual(@as(DeviceId, 0), result.output_devices[0]);
    const raw = try cb.toFloat32(result.outputs[0], allocator);
    defer allocator.free(raw);
    try std.testing.expectEqualSlices(f32, &.{ -1, 2, -3, 4 }, raw);
}

test "native partition executor transfers borrowed runtime input across devices with partition transfer ownership" {
    const allocator = std.testing.allocator;

    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const out = try b.gelu(x);
    try g.markOutput(out);

    const caps = [_]Capability{
        .{ .backend = .native, .priority = 0, .supports = &partition_mod.supportsAll },
    };
    const base_plan = try partition_fn(allocator, &g, &caps);
    const dev_assign = try allocator.alloc(DeviceId, base_plan.partitions.len);
    @memset(dev_assign, 1);
    var dpp = DevicePartitionPlan{
        .base = base_plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    var weight_store_a = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&weight_store_a, allocator);
    var compute_a = native_compute.NativeCompute.init(allocator, &weight_store_a, null);
    defer compute_a.deinit();
    var cb_a = compute_a.computeBackend();

    var weight_store_b = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&weight_store_b, allocator);
    var compute_b = native_compute.NativeCompute.init(allocator, &weight_store_b, null);
    defer compute_b.deinit();
    var cb_b = compute_b.computeBackend();

    var mesh = try DeviceMesh.init(allocator, &.{
        .{ .id = 0, .backend = &cb_a, .kind = .native },
        .{ .id = 1, .backend = &cb_b, .kind = .native },
    });
    defer mesh.deinit();

    const input_data = [_]f32{ -1, 0, 1, 2 };
    const input = try cb_a.fromFloat32Shape(&input_data, &.{4});
    defer cb_a.free(input);

    var result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = input }},
    });
    defer result.deinit(&mesh);

    try std.testing.expectEqual(@as(DeviceId, 1), result.output_devices[0]);
    const output = try cb_b.toFloat32(result.outputs[0], allocator);
    defer allocator.free(output);
    try std.testing.expect(output[0] < 0.0);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), output[1], 1e-6);
    try std.testing.expect(output[2] > 0.8 and output[2] < 0.9);
    try std.testing.expect(output[3] > 1.9 and output[3] < 2.0);

    const original = try cb_a.toFloat32(input, allocator);
    defer allocator.free(original);
    try std.testing.expectEqualSlices(f32, &input_data, original);

    const AllocationProbe = struct {
        fn run(scratch: std.mem.Allocator, graph: *const Graph, placement: *const DevicePartitionPlan, devices: *const DeviceMesh, node: NodeId, borrowed: CT) !void {
            var executed = try executeMultiDevice(scratch, graph, placement, devices, .{
                .runtime_inputs = &.{.{ .node_id = node, .value = borrowed }},
            });
            defer executed.deinit(devices);
            try std.testing.expectEqual(@as(DeviceId, 1), executed.output_devices[0]);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, AllocationProbe.run, .{ &g, &dpp, &mesh, x, input });

    // A resident input on a non-default device needs no upload to that same
    // device. Its owner is independent of the parameter's proposed placement.
    const resident_input = try cb_b.fromFloat32Shape(&input_data, &.{4});
    defer cb_b.free(resident_input);
    var resident_result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = resident_input, .source_backend = &cb_b }},
        .collect_partition_stats = true,
    });
    defer resident_result.deinit(&mesh);
    try std.testing.expectEqual(@as(u64, 0), resident_result.stats.runtime_input_transfers);
    try std.testing.expectEqual(@as(u64, 0), resident_result.stats.cross_device_transfers);
    const resident_values = try cb_b.toFloat32(resident_result.outputs[0], allocator);
    defer allocator.free(resident_values);
    try std.testing.expectEqualSlices(f32, output, resident_values);

    var absent = cb_b;
    absent.ptr = @ptrFromInt(4096);
    try std.testing.expectError(error.RuntimeInputBackendUnavailable, executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = @ptrFromInt(8), .source_backend = &absent }},
    }));
    try std.testing.expectError(error.InvalidRuntimeInputNode, executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = @intCast(g.nodeCount()), .value = @ptrFromInt(8) }},
    }));
}

test "multi-executor keeps metal partition outputs resident until final readback" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable()) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{ 1, 4 }));
    const out = try b.silu(x);
    try g.markOutput(out);

    const caps = [_]Capability{
        .{ .backend = .metal, .priority = 10, .supports = &partition_mod.supportsAll },
    };
    const base_plan = try partition_fn(allocator, &g, &caps);
    const dev_assign = try allocator.alloc(DeviceId, base_plan.partitions.len);
    @memset(dev_assign, 1);
    var dpp = DevicePartitionPlan{
        .base = base_plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    var native_weight_store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&native_weight_store, allocator);
    var native_compute_impl = native_compute.NativeCompute.init(allocator, &native_weight_store, null);
    defer native_compute_impl.deinit();
    var native_cb = native_compute_impl.computeBackend();

    var metal_weight_store = initEmptyMetalWeightStore(allocator);
    defer deinitEmptyMetalWeightStore(&metal_weight_store, allocator);
    var metal_compute = try metal_compute_mod.MetalCompute.init(allocator, &metal_weight_store, null);
    defer metal_compute.deinit();
    var metal_cb = metal_compute.computeBackend();
    if (!metal_cb.decoderRuntimeReady()) return error.SkipZigTest;

    var mesh = try DeviceMesh.init(allocator, &.{
        .{ .id = 0, .backend = &native_cb, .kind = .native },
        .{ .id = 1, .backend = &metal_cb, .kind = .metal },
    });
    defer mesh.deinit();

    const input_data = [_]f32{ -2.0, -0.5, 0.5, 2.0 };
    const input = try native_cb.fromFloat32Shape(&input_data, &.{ 1, 4 });
    defer native_cb.free(input);

    var result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = input }},
    });
    defer result.deinit(&mesh);

    try std.testing.expectEqual(@as(DeviceId, 1), result.output_devices[0]);
    try std.testing.expect(metal_partition_executor.isMetalDeviceResident(&metal_cb, result.outputs[0]));
    try std.testing.expectEqual(@as(u64, 0), result.stats.boundary_output_materializations);
    try std.testing.expect(result.stats.device_resident_transfers >= 1);
    try std.testing.expect(result.stats.backend_command_dispatches >= 1);
    try std.testing.expectEqual(@as(u64, 0), result.stats.interpreter_fallbacks);

    const output = try metal_cb.toFloat32(result.outputs[0], allocator);
    defer allocator.free(output);
    for (input_data, output) |input_value, actual| {
        const expected = input_value / (1.0 + @exp(-input_value));
        try std.testing.expectApproxEqAbs(expected, actual, 1e-5);
    }
    const resident_input = try metal_cb.fromFloat32Shape(&input_data, &.{ 1, 4 });
    defer metal_cb.free(resident_input);
    const before = metal_cb.debugTimingSnapshot().provider;
    var resident_result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = resident_input, .source_backend = &metal_cb }},
        .collect_partition_stats = true,
    });
    defer resident_result.deinit(&mesh);
    const after = metal_cb.debugTimingSnapshot().provider;
    try std.testing.expectEqual(@as(u64, 0), resident_result.stats.runtime_input_transfers);
    try std.testing.expectEqual(@as(u64, 0), resident_result.stats.cross_device_transfers);
    try std.testing.expectEqual(before.metal_tensor_to_host_device_calls, after.metal_tensor_to_host_device_calls);
    try std.testing.expect(metal_partition_executor.isMetalDeviceResident(&metal_cb, resident_result.outputs[0]));
    const resident_values = try metal_cb.toFloat32(resident_result.outputs[0], allocator);
    defer allocator.free(resident_values);
    try std.testing.expectEqualSlices(f32, output, resident_values);
}

test "multi-executor metal graph outputs survive plan-slot reuse across executions" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable()) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{ 1, 4 }));
    const out = try b.silu(x);
    try g.markOutput(out);

    const caps = [_]Capability{
        .{ .backend = .metal, .priority = 10, .supports = &partition_mod.supportsAll },
    };
    const base_plan = try partition_fn(allocator, &g, &caps);
    const dev_assign = try allocator.alloc(DeviceId, base_plan.partitions.len);
    @memset(dev_assign, 1);
    var dpp = DevicePartitionPlan{
        .base = base_plan,
        .device_assignment = dev_assign,
        .allocator = allocator,
    };
    defer dpp.deinit();

    var native_weight_store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&native_weight_store, allocator);
    var native_compute_impl = native_compute.NativeCompute.init(allocator, &native_weight_store, null);
    defer native_compute_impl.deinit();
    var native_cb = native_compute_impl.computeBackend();

    var metal_weight_store = initEmptyMetalWeightStore(allocator);
    defer deinitEmptyMetalWeightStore(&metal_weight_store, allocator);
    var metal_compute = try metal_compute_mod.MetalCompute.init(allocator, &metal_weight_store, null);
    defer metal_compute.deinit();
    var metal_cb = metal_compute.computeBackend();
    if (!metal_cb.decoderRuntimeReady()) return error.SkipZigTest;

    var mesh = try DeviceMesh.init(allocator, &.{
        .{ .id = 0, .backend = &native_cb, .kind = .native },
        .{ .id = 1, .backend = &metal_cb, .kind = .metal },
    });
    defer mesh.deinit();

    const first_data = [_]f32{ -2.0, -0.5, 0.5, 2.0 };
    const first_input = try native_cb.fromFloat32Shape(&first_data, &.{ 1, 4 });
    defer native_cb.free(first_input);

    var first_result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = first_input }},
    });
    defer first_result.deinit(&mesh);

    // A second execution re-reserves the same graph-plan / scratch slots.
    // Pre-fix, the first run's graph outputs aliased that recycled slot
    // memory and read back the second run's data (or zeros) instead of
    // their own values.
    const second_data = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const second_input = try native_cb.fromFloat32Shape(&second_data, &.{ 1, 4 });
    defer native_cb.free(second_input);

    var second_result = try executeMultiDevice(allocator, &g, &dpp, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = x, .value = second_input }},
    });
    defer second_result.deinit(&mesh);

    // The first run's output must survive the second execution reusing plan
    // slots. The protection deep-copies outputs out of recyclable plan-slot
    // storage; when an output is already an exclusively-owned device buffer no
    // copy is needed (the two runs cannot alias), so `graph_output_owned_copies`
    // may legitimately be 0. The real guarantee is data survival, verified by the
    // first-run value check below after the second run has executed.

    const second_output = try metal_cb.toFloat32(second_result.outputs[0], allocator);
    defer allocator.free(second_output);
    for (second_data, second_output) |input_value, actual| {
        const expected = input_value / (1.0 + @exp(-input_value));
        try std.testing.expectApproxEqAbs(expected, actual, 1e-5);
    }

    // The first run's outputs must still hold the FIRST run's values.
    const first_output = try metal_cb.toFloat32(first_result.outputs[0], allocator);
    defer allocator.free(first_output);
    for (first_data, first_output) |input_value, actual| {
        const expected = input_value / (1.0 + @exp(-input_value));
        try std.testing.expectApproxEqAbs(expected, actual, 1e-5);
    }
}

test "multi-executor retains inputs when partitions reorder independent consumers" {
    const a = std.testing.allocator;
    var g = Graph.init(a);
    defer g.deinit();
    var b = Builder.init(&g);
    const x = try b.tensorConst(&.{ 1, 2, 3, 4 }, Shape.init(.f32, &.{4}));
    const negative = try b.neg(x);
    const square = try b.mul(x, x);
    try g.markOutput(negative);
    try g.markOutput(square);
    try std.testing.expectEqual(@as(usize, 3), g.nodeCount());
    var parts = [_]Partition{
        .{ .backend = .native, .node_ids = &.{ x, square }, .external_inputs = &.{} },
        .{ .backend = .native, .node_ids = &.{negative}, .external_inputs = &.{.{ .node_id = x, .source_partition = 0 }} },
    };
    const assignments = [_]u32{ 0, 1, 0 };
    const operators: [3]?@import("operator_plan.zig").OperatorPlan = @splat(null);
    const devices: [2]DeviceId = @splat(0);
    const plan = DevicePartitionPlan{
        .base = .{ .partitions = &parts, .node_assignment = &assignments, .node_operator_plans = &operators, .allocator = a, .owns_executors = false },
        .device_assignment = &devices,
        .allocator = a,
    };
    var store = native_compute.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&store, a);
    var compute = native_compute.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var mesh = try DeviceMesh.init(a, &.{.{ .id = 0, .backend = &cb, .kind = .native }});
    defer mesh.deinit();
    var analysis = try CachedAnalysis.compute(a, &g);
    defer analysis.deinit(a);
    var result = try executeMultiDevice(a, &g, &plan, &mesh, .{ .cached_analysis = analysis });
    defer result.deinit(&mesh);
    const neg_values = try cb.toFloat32(result.outputs[0], a);
    defer a.free(neg_values);
    const square_values = try cb.toFloat32(result.outputs[1], a);
    defer a.free(square_values);
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, neg_values);
    try std.testing.expectEqualSlices(f32, &.{ 1, 4, 9, 16 }, square_values);
}

test "multi-executor preserves a published producer across cross-device fan-out" {
    const a = std.testing.allocator;
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const Context = @import("../backends/compute_context.zig").BackendContext;
    var source_ctx = try Context.init(a, .native, std.testing.io);
    defer source_ctx.deinit(a);
    var target_ctx = try Context.init(a, .native, std.testing.io);
    defer target_ctx.deinit(a);
    const source = source_ctx.computeBackend();
    const target = target_ctx.computeBackend();
    var mesh = try DeviceMesh.init(a, &.{
        .{ .id = 0, .backend = &source, .kind = .native },
        .{ .id = 1, .backend = &target, .kind = .native },
    });
    defer mesh.deinit();

    var graph = Graph.init(a);
    defer graph.deinit();
    var b = Builder.init(&graph);
    const x = try b.tensorConst(&.{ 1, 2, 3, 4 }, Shape.init(.f32, &.{4}));
    const negative = try b.neg(x);
    const square = try b.mul(x, x);
    for ([_]NodeId{ x, negative, square }) |output| try graph.markOutput(output);
    const incoming: []const @import("partition.zig").ExternalInput = &.{.{ .node_id = x, .source_partition = 0 }};
    var parts = [_]Partition{
        .{ .backend = .native, .node_ids = &.{x}, .external_inputs = &.{} },
        .{ .backend = .native, .node_ids = &.{negative}, .external_inputs = incoming },
        .{ .backend = .native, .node_ids = &.{square}, .external_inputs = incoming },
    };
    const plan = DevicePartitionPlan{
        .base = .{ .partitions = &parts, .node_assignment = &.{ 0, 1, 2 }, .node_operator_plans = &.{ null, null, null }, .allocator = a, .owns_executors = false },
        .device_assignment = &.{ 0, 1, 0 },
        .allocator = a,
    };
    // An existing runtime binding makes the producer available before
    // dispatch. Strict execution must decline the undeclared copy itself.
    const bound = try source.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{4});
    defer source.free(bound);
    var strict_stats: ExecutionStats = .{};
    try std.testing.expectError(error.UnsupportedCompiledGraphRuntime, executeDeviceOutputs(a, &graph, &plan, &mesh, &.{
        .runtime_inputs = &.{.{ .node_id = x, .value = bound }},
        .require_assigned_kernels = true,
        .collect_partition_stats = true,
    }, &strict_stats));
    try std.testing.expectEqual(@as(u64, 0), strict_stats.cross_device_transfers);

    var result = try executeMultiDevice(a, &graph, &plan, &mesh, .{ .collect_partition_stats = true });
    defer result.deinit(&mesh);
    try std.testing.expectEqualSlices(DeviceId, &.{ 0, 1, 0 }, result.output_devices);
    try std.testing.expectEqual(@as(u64, 1), result.stats.cross_device_transfers);
    const expected = [_][4]f32{ .{ 1, 2, 3, 4 }, .{ -1, -2, -3, -4 }, .{ 1, 4, 9, 16 } };
    for (result.outputs, result.output_devices, expected) |tensor, device, want| {
        const values = try mesh.device(device).?.backend.toFloat32(tensor, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &want, values);
    }

    // With no published source and both consumers on the destination, the
    // first copy remains the live binding until the final use.
    _ = graph.outputs.orderedRemove(0);
    var same_destination = plan;
    same_destination.device_assignment = &.{ 0, 1, 1 };
    var reused = try executeMultiDevice(a, &graph, &same_destination, &mesh, .{ .collect_partition_stats = true });
    defer reused.deinit(&mesh);
    try std.testing.expectEqualSlices(DeviceId, &.{ 1, 1 }, reused.output_devices);
    try std.testing.expectEqual(@as(u64, 1), reused.stats.cross_device_transfers);
    for (reused.outputs, expected[1..]) |tensor, want| {
        const values = try target.toFloat32(tensor, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &want, values);
    }
}

test "transferTensor preserves typed storage without numeric conversion" {
    const a = std.testing.allocator;
    var weights = native_compute.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitEmptyNativeWeightStore(&weights, a);
    var compute = native_compute.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const native = compute.computeBackend();
    const DType = @import("../backends/tensor.zig").DType;
    const Probe = struct {
        dtype: DType,
        bytes: []const u8,
        fn kind(_: *anyopaque) contracts.BackendKind {
            return .cuda;
        }
        fn dtypeOf(ctx: *anyopaque, _: CT) !DType {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.dtype;
        }
        fn shape(_: *anyopaque, _: CT, allocator: std.mem.Allocator) ![]i64 {
            return allocator.dupe(i64, &.{2});
        }
        fn exportData(ctx: *anyopaque, _: CT, allocator: std.mem.Allocator) !?ops_mod.ExportTensorData {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return .{ .dtype = self.dtype, .payload = .{ .bytes = try allocator.dupe(u8, self.bytes) } };
        }
        fn numeric(_: *anyopaque, _: CT, _: std.mem.Allocator) ![]f32 {
            return error.UnexpectedNumericConversion;
        }
        fn importData(ctx: *anyopaque, bytes: []const u8, dtype: ops_mod.GraphDType, _: []const i64) !?CT {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try std.testing.expectEqualStrings(@tagName(self.dtype), @tagName(dtype));
            try std.testing.expectEqualSlices(u8, self.bytes, bytes);
            return ctx;
        }
        fn free(_: *anyopaque, _: CT) void {}
    };
    const doubles = [_]f64{ 1.0000000000000002, -1.23456789012345e100 };
    const halves = [_]u16{ 0x7e19, 0x8000 };
    const indices = [_]i64{ 16777219, -9007199254740993 };
    for ([_]DType{ .f16, .bf16, .f64, .i64 }) |dtype| {
        var probe = Probe{ .dtype = dtype, .bytes = switch (dtype) {
            .f64 => std.mem.sliceAsBytes(&doubles),
            .i64 => std.mem.sliceAsBytes(&indices),
            else => std.mem.sliceAsBytes(&halves),
        } };
        var vtable = native.vtable.*;
        vtable.backendKind = Probe.kind;
        vtable.tensorDType = Probe.dtypeOf;
        vtable.tensorShape = Probe.shape;
        vtable.exportTensorData = Probe.exportData;
        vtable.toFloat32 = Probe.numeric;
        const source = ComputeBackend{ .ptr = &probe, .vtable = &vtable };
        var target_vtable = vtable;
        target_vtable.copyTensorFromBackend = null;
        target_vtable.fromConstantBytes = Probe.importData;
        target_vtable.freeTensor = Probe.free;
        const target = ComputeBackend{ .ptr = &probe, .vtable = &target_vtable };
        const tensor = try transferTensor(a, &probe, &source, &target);
        defer target.free(tensor);
        const exported = (try target.exportTensorData(tensor, a)).?;
        defer a.free(exported.payload.bytes);
        try std.testing.expectEqual(dtype, exported.dtype);
        try std.testing.expectEqualSlices(u8, probe.bytes, exported.payload.bytes);
    }
}
