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

//! Device program payload proof for the actual attested assigned Frame path.
//! Driver-private memory, model-owned inputs and protected request IO retain
//! their independent envelopes. Capture readiness alone grants no credit.
const std = @import("std");
const physical = @import("physical_buffers.zig");
const coverage = @import("owned_coverage.zig");
const buffers = @import("buffer_plan.zig");
const route = @import("kernel_route.zig");
const ops = @import("../ops/ops.zig");
const ml = @import("ml");
const services_type = @import("../ops/kernel_backend.zig").OwnedPayloadServices;

pub fn services(backend: ops.ComputeBackend) ?*const services_type {
    const functions = backend.vtable.kernels orelse return null;
    const value = functions.ownedPayloadServices orelse return null;
    if (!value.accepts(backend.vtable)) return null;
    if (!value.available(backend.ptr)) return null;
    return value;
}
pub fn cudaServices(backend: ops.ComputeBackend) ?*const services_type {
    if (backend.kind() != .cuda) return null;
    return services(backend);
}

fn bytes(shape: ml.graph.Shape) ?usize {
    if (shape.dtype != .f32 and shape.dtype != .i32 and shape.dtype != .i64) return null;
    const count = shape.numElements() orelse return null;
    if (count <= 0) return null;
    return std.math.mul(usize, @intCast(count), shape.dtype.byteSize()) catch null;
}
// Reduced auxiliary payload is a separate physical representation, never a
// logical graph input/output permission. The caller already attests the exact
// provider route and matches this role/shape against its declared auxiliaries.
fn auxiliaryBytes(auxiliary: ops.kernel_descriptor.Auxiliary) ?usize {
    if (auxiliary.shape.dtype != .bf16) return bytes(auxiliary.shape);
    if (auxiliary.role != .bf16_mirror) return null;
    const count = auxiliary.shape.numElements() orelse return null;
    if (count <= 0) return null;
    return std.math.mul(usize, @intCast(count), @sizeOf(u16)) catch null;
}
fn allocation(pool: *const physical.Pool, id: buffers.AllocationId, size: usize, kind: buffers.AllocationKind, host: bool) bool {
    const value = pool.plan.allocationById(id) orelse return false;
    const target = pool.coverage_backend orelse return false;
    const selected_backend: @TypeOf(value.backend) = if (host) .native else target.kind();
    return id != buffers.invalid_allocation and value.id == id and value.backend == selected_backend and value.kind == kind and value.byte_size >= size;
}
fn ingress(pool: *const physical.Pool, node: ml.graph.NodeId, logical: ml.graph.Shape, target: ops.ComputeBackend) bool {
    const selected = if (pool.selection) |*value| value else return false;
    const fact = selected.inputs.find(node) orelse return false;
    if (fact == .imported_device) {
        const device = fact.imported_device;
        if ((target.kind() != .cuda and (target.kind() != .metal or pool.mixed_frame_dispatch)) or device.implementation.context != target.ptr or device.implementation.table != @as(*const anyopaque, @ptrCast(target.vtable)) or !device.logical.eq(logical)) return false;
        var found = false;
        for (pool.device_input_plans) |plan| if (plan.node == node) {
            if (found or plan.backend_index >= pool.backends.len or plan.epoch != selected.epoch or !plan.shape.eq(logical)) return false;
            const backend = pool.backends[plan.backend_index];
            if (backend.ptr != target.ptr or backend.vtable != target.vtable or services(backend) == null) return false;
            const size = bytes(logical) orelse return false;
            if (!allocation(pool, plan.allocation, size, .input_binding, false)) return false;
            const functions = backend.vtable.kernels orelse return false;
            if (functions.copyPhysicalInput == null or functions.physicalTensorView == null) return false;
            found = true;
        };
        return found;
    }
    if (fact != .imported_host or !fact.imported_host.owned_ingress or fact.imported_host.target != target.kind() or !fact.imported_host.logical.eq(logical)) return false;
    var found = false;
    for (pool.host_input_plans) |plan| if (plan.node == node) {
        if (found or plan.borrowed or plan.backend_index >= pool.backends.len or plan.epoch != selected.epoch or !plan.shape.eq(logical)) return false;
        const backend = pool.backends[plan.backend_index];
        if (backend.ptr != target.ptr or backend.vtable != target.vtable or services(backend) == null) return false;
        const size = bytes(logical) orelse return false;
        if (plan.requirements.bytes != size or plan.requirements.host_bytes != (if (target.kind() == .cuda) size else @as(usize, 0)) or (target.kind() == .metal and (!plan.requirements.requires_managed_operation or plan.requirements.host_backing_bytes != 0)) or !allocation(pool, plan.allocation, size, .input_binding, false)) return false;
        const functions = backend.vtable.kernels.?;
        const query = functions.hostInputRequirements orelse return false;
        if (functions.createHostInput == null) return false;
        const current = (query(backend.ptr, logical) catch return false) orelse return false;
        if (!current.eql(plan.requirements)) return false;
        // Pool.collectAdmissionRequirements includes this exact host staging
        // owner separately, including SDK-private backing uncertainty.
        found = true;
    };
    return found;
}
fn literal(pool: *const physical.Pool, slot: buffers.LogicalSlot, target: ops.ComputeBackend) ?usize {
    const store = pool.literal_store orelse return null;
    const selected = if (pool.selection) |*value| value else return null;
    if (slot.node_id >= store.node_indices.len) return null;
    const index = store.node_indices[slot.node_id];
    if (index == ml.graph.null_node or index >= store.literals.len or index >= selected.literal_enabled.len or !selected.literal_enabled[index]) return null;
    const value = store.literals[index];
    const size = bytes(value.shape) orelse return null;
    if (value.node != slot.node_id or !value.shape.eq(slot.desc.shape) or value.data.len != size or value.backend_index >= pool.backends.len or value.backend_index >= store.backends.len) return null;
    const backend = pool.backends[value.backend_index];
    const owner = store.backends[value.backend_index];
    if (backend.ptr != target.ptr or backend.vtable != target.vtable or owner.ptr != backend.ptr or owner.vtable != backend.vtable or services(backend) == null or !allocation(pool, value.allocation, size, .constant_binding, false)) return null;
    if (pool.plan.allocations[value.allocation].alignment < value.shape.dtype.byteSize()) return null;
    if (target.kind() == .metal) {
        if (value.staging_bound == 0) return null;
        const functions = target.vtable.kernels.?;
        const eligible = functions.physicalLiteralBindingSupported orelse return null;
        if (!eligible(target.ptr)) return null;
        const query = functions.physicalLiteralInitializer orelse return null;
        const initializer = (query(target.ptr, value.shape.dtype, size) catch return null) orelse return null;
        if (initializer.staging.byte_size != size or initializer.staging.usage != .host_input or initializer.staging.admitted) return null;
        const bound = ops.physical_storage.reservationBytes(target, initializer.staging) catch return null;
        if (bound != value.staging_bound) return null;
    }
    return index;
}
fn publication(pool: *const physical.Pool, slot: buffers.LogicalSlot, index: usize) bool {
    const store = pool.literal_store orelse return false;
    if (slot.node_id >= store.publications.len) return false;
    const copy = store.publications[slot.node_id] orelse return false;
    const value = store.literals[index];
    const size = bytes(value.shape) orelse return false;
    return copy.node == slot.node_id and copy.literal == index and copy.shape.eq(slot.desc.shape) and copy.allocation != value.allocation and allocation(pool, copy.allocation, size, .tensor, false) and !pool.plan.allocations[copy.allocation].reusable and pool.plan.allocations[copy.allocation].alignment >= value.shape.dtype.byteSize();
}
fn resources(pool: *const physical.Pool, kernel: physical.KernelPlan, owned: route.Owned) bool {
    const needed = owned.requirements;
    if (!allocation(pool, kernel.output_allocation, needed.primary_bytes, .tensor, false)) return false;
    const device = @max(needed.workspace.byte_size, needed.probe_workspace.byte_size);
    const host = @max(needed.workspace.host_byte_size, needed.probe_workspace.host_byte_size);
    if (kernel.workspace_bytes != device or kernel.host_workspace_bytes != host) return false;
    if (device != 0 and pool.workspaceBank(kernel.backend_index, device, @max(needed.workspace.alignment, needed.probe_workspace.alignment)) == null) return false;
    if (host != 0 and (!allocation(pool, pool.host_workspace_allocation, host, .workspace, true) or pool.host_alignment.toByteUnits() < @max(needed.host_alignment, needed.probe_host_alignment))) return false;
    var count: usize = 0;
    for (kernel.auxiliaries) |maybe| if (maybe) |aux| {
        if (count >= needed.auxiliaries.count) return false;
        const declared = needed.auxiliaries.items()[count];
        const size = auxiliaryBytes(aux.requirement) orelse return false;
        if (aux.requirement.role != declared.role or !aux.requirement.shape.eq(declared.shape) or !allocation(pool, aux.allocation, size, .auxiliary, false)) return false;
        count += 1;
    };
    return count == needed.auxiliaries.count;
}
fn completeRegion(pool: *const physical.Pool, installed: *const @import("region_binding.zig").Installed, backend: ops.ComputeBackend, epoch: u64, graph: *const ml.graph.Graph, reachable: []const bool) bool {
    const owner = installed.owner;
    const need = owner.requirements;
    if (installed.epoch != epoch or installed.key != owner.key or installed.backend_index >= pool.backends.len or
        !need.replacementEligible() or need.payload_claim_required or need.literals.len != 0 or
        owner.covered_nodes.len == 0 or installed.outputs.len != need.outputs.len) return false;
    const synchronous_projection = backend.kind() == .metal and pool.metal_projection_region_candidate and
        pool.region_execution_profile == .synchronous;
    if (need.requires_execution_profile != synchronous_projection) return false;
    const target = pool.backends[installed.backend_index];
    if (target.ptr != backend.ptr or target.vtable != backend.vtable or owner.implementation.context != backend.ptr or owner.implementation.table != @as(*const anyopaque, @ptrCast(backend.vtable))) return false;
    if (pool.regionForNode(owner.entry_node) != installed) return false;
    for (owner.covered_nodes) |node| {
        if (node >= reachable.len or !reachable[node] or pool.regionForNode(node) != installed) return false;
        switch (graph.node(node).op) {
            .parameter, .constant => return false,
            else => {},
        }
    }
    for (owner.input_nodes) |node| {
        if (node >= reachable.len or !reachable[node] or pool.regionForNode(node) == installed) return false;
    }
    for (installed.outputs, need.outputs) |output, declared| {
        const slot = pool.plan.slotForNode(declared.node) orelse return false;
        if (pool.regionForNode(declared.node) != installed or slot.kind != .allocation or slot.allocation != output.slot.allocation or
            declared.alias_of != null or output.alias_index != null or output.slot.epoch != epoch or output.slot.node != declared.node or
            !output.slot.logical.eq(declared.logical) or !slot.desc.shape.eq(declared.logical) or output.slot.writable_bytes != declared.bytes or
            !allocation(pool, output.slot.allocation, declared.bytes, .tensor, false)) return false;
        if (declared.alignment > (ops.physical_storage.minimumAlignment(target) catch return false)) return false;
    }
    const scratch = @max(need.dispatch_workspace.byte_size, need.preparation_workspace.byte_size);
    if (scratch != installed.workspace_bytes) return false;
    if (scratch != 0) {
        const alignment = @max(need.dispatch_workspace.alignment, need.preparation_workspace.alignment);
        if (pool.workspaceBank(installed.backend_index, scratch, alignment) != installed.workspace_allocation) return false;
    }
    const host = @max(need.dispatch_workspace.host_byte_size, need.preparation_workspace.host_byte_size);
    if (host != installed.host_workspace_bytes) return false;
    return host == 0 or (allocation(pool, pool.host_workspace_allocation, host, .workspace, true) and
        pool.host_alignment.toByteUnits() >= @max(need.host_alignment, need.preparation_host_alignment));
}

fn inputDeclined(graph: *const ml.graph.Graph, node: ml.graph.NodeId, binding: ?route.Binding) coverage.Reason {
    if (@import("antfly_platform").env.getenvBool("TERMITE_GRAPH_PARTITION_REPORT")) {
        const parameter = graph.node(node);
        const name = if (parameter.op == .parameter) graph.parameterName(parameter) else @tagName(parameter.op);
        const representation = if (binding) |fact| @tagName(fact) else "missing";
        std.debug.print("graph-partition-report prepared input rejected node={d} name={s} dtype={s} binding={s}\n", .{ node, name, @tagName(parameter.output_shape.dtype), representation });
    }
    return .input_representation;
}

fn operationDeclined(graph: *const ml.graph.Graph, id: usize, reason: []const u8) coverage.Reason {
    if (@import("antfly_platform").env.getenvBool("TERMITE_GRAPH_PARTITION_REPORT")) {
        const node = graph.nodes.items[id];
        std.debug.print("graph-partition-report prepared operation rejected node={d} op={s} reason={s} shape={any}\n", .{
            id, @tagName(node.op), reason, node.output_shape,
        });
    }
    return .operation;
}

// Inspect every reachable use of an immutable input with no device plane.
// A view, transfer, compatibility op, or non-pinned operand defeats coverage.
fn pinnedInputsCovered(pool: *const physical.Pool, graph: *const ml.graph.Graph, reachable: []const bool, pending: *const std.DynamicBitSetUnmanaged) ?ml.graph.NodeId {
    const immutable = pool.immutable_bindings.?;
    const selected = &pool.selection.?;
    for (reachable, 0..) |active, id| {
        if (!active) continue;
        const installed = pool.regionForNode(@intCast(id));
        for (graph.nodes.items[id].getInputs(), 0..) |input, operand| {
            if (input >= reachable.len or !pending.isSet(input)) continue;
            const binding = immutable.find(input) orelse return input;
            if (installed) |region| {
                const owner = region.owner;
                const check = owner.vtable.pinned_input orelse return input;
                var found = false;
                for (owner.input_nodes, 0..) |external, index| {
                    if (external != input) continue;
                    if (!check(owner.context, index, binding)) return input;
                    found = true;
                }
                if (!found) return input;
            } else {
                const owner = selected.routes[id] orelse return input;
                const check = owner.vtable.pinned_input orelse return input;
                if (!check(owner.context, operand, binding)) return input;
            }
        }
    }
    return null;
}

pub fn assess(pool: *const physical.Pool, target: ops.ComputeBackend, metadata: ?@import("backend_operation.zig").Borrowed) coverage.Coverage {
    const service = services(target) orelse return .{ .compatibility = .execution_path };
    const authority = metadata orelse return .{ .compatibility = .execution_path };
    authority.validate(.{ .implementation = .{ .context = target.ptr, .table = target.vtable }, .program = pool.coverage_graph, .mode = .metadata }) catch return .{ .compatibility = .execution_path };
    if (target.kind() == .metal and !@import("../graph/metal_partition_executor.zig").ownedFramePolicyAvailable()) return .{ .compatibility = .execution_path };
    const selected = if (pool.selection) |*value| value else return .{ .compatibility = .no_selected_routes };
    const graph = pool.coverage_graph orelse return .{ .compatibility = .execution_path };
    const reachable = pool.coverage_reachable orelse return .{ .compatibility = .execution_path };
    if (!(switch (target.kind()) {
        .cuda => pool.cuda_frame_dispatch,
        .metal => pool.metal_frame_dispatch,
        else => false,
    }) or reachable.len != graph.nodeCount() or pool.plan.node_slots.len != graph.nodeCount() or graph.outputs.items.len == 0) return .{ .compatibility = .execution_path };
    if (target.kind() == .metal) {
        for ((pool.root_pool orelse pool).metal_dispatch_requirements) |requirement| switch (requirement) {
            .shared_region => |edge| {
                const installed = pool.regionForNode(edge.producer) orelse return .{ .compatibility = .deferred_producer };
                if (pool.regionForNode(edge.consumer) != installed) return .{ .compatibility = .deferred_producer };
            },
            .qkv => |qkv| {
                // A synchronous head is covered by its claimed profile and
                // pinned pack. These requirements describe the ordinary frame.
                if (pool.metal_projection_region_candidate and pool.region_execution_profile == .synchronous and qkv.intermediates != null) continue;
                const group = pool.regionForNode(qkv.outputs[0]) orelse return .{ .compatibility = .backend_region };
                for (qkv.outputs[1..]) |node| if (pool.regionForNode(node) != group) return .{ .compatibility = .backend_region };
                const immutable = pool.immutable_bindings orelse return .{ .compatibility = .input_representation };
                if (comptime @import("build_options").enable_metal) {
                    if (!@import("../ops/metal_compute.zig").MetalCompute.attestsFrameQkv(target, graph, group.owner, qkv, immutable)) return .{ .compatibility = .backend_region };
                } else return .{ .compatibility = .backend_region };
            },
            .standalone_linear => |id| {
                // The device node proof below also attests the prepared slot,
                // its immutable inputs, direct dispatch and writable output.
                const slot = pool.plan.slotForNode(id) orelse return .{ .compatibility = .operation };
                if (pool.regionForNode(id) != null or slot.kind != .allocation) return .{ .compatibility = .backend_region };
                if (id >= pool.kernels.len or id >= selected.routes.len) return .{ .compatibility = .operation };
                const kernel = pool.kernels[id] orelse return .{ .compatibility = .operation };
                if (kernel.descriptor.operation != .linear or kernel.descriptor.input_count != 2) return .{ .compatibility = .operation };
                const immutable = pool.immutable_bindings orelse return .{ .compatibility = .input_representation };
                const binding = immutable.find(graph.node(id).inputs[1]) orelse return .{ .compatibility = .input_representation };
                const owner = selected.routes[id] orelse return .{ .compatibility = .operation };
                if (comptime @import("build_options").enable_metal) {
                    if (!@import("../ops/metal_compute.zig").MetalCompute.attestsOrdinaryLinearSlot(target, &owner, binding)) return .{ .compatibility = .backend_region };
                } else return .{ .compatibility = .backend_region };
            },
        };
    }
    const mixed = pool.mixed_frame_dispatch;
    if (mixed) {
        if (!pool.attestsOwnedTransfers(reachable)) return .{ .compatibility = .transfer };
        // Default publication must never introduce an unplanned device copy.
        for (graph.outputs.items) |id| {
            const slot = pool.plan.slotForNode(id) orelse return .{ .compatibility = .output_publication };
            if (slot.backend != target.kind()) return .{ .compatibility = .output_publication };
        }
    } else if (pool.plan.transfers.len != 0) return .{ .compatibility = .transfer };
    var result = coverage.Complete{ .epoch = selected.epoch, .accounting_class = .device };
    if (mixed) {
        const native = for (pool.backends) |backend| {
            if (backend.kind() == .native) break backend;
        } else return .{ .compatibility = .backend_region };
        if (coverage.assessNativeNodes(pool, graph, reachable, native, .provider, &result)) |reason| return .{ .compatibility = reason };
    }
    const scope: coverage.NodeScope = if (mixed) .provider else .whole;
    if (assessDeviceNodes(pool, target, service, graph, reachable, scope, &result)) |reason| return .{ .compatibility = reason };
    if (!coverage.outputsArePublished(pool, graph, reachable)) return .{ .compatibility = .output_publication };
    return .{ .complete = result };
}

/// Device-specific node and region ownership. The caller attests the
/// operation authority and the whole schedule before composing this proof.
fn assessDeviceNodes(
    pool: *const physical.Pool,
    target: ops.ComputeBackend,
    service: *const services_type,
    graph: *const ml.graph.Graph,
    reachable: []const bool,
    scope: coverage.NodeScope,
    result: *coverage.Complete,
) ?coverage.Reason {
    const selected = if (pool.selection) |*value| value else return .no_selected_routes;
    if (pool.regions.len != 0) {
        const attestsRegion = service.region orelse return .backend_region;
        for (pool.regions) |*installed| {
            if (installed.backend_index >= pool.backends.len) return .backend_region;
            if (scope == .provider and pool.backends[installed.backend_index].kind() != target.kind()) continue;
            if (!attestsRegion(target.ptr, installed.owner) or !completeRegion(pool, installed, target, selected.epoch, graph, reachable)) return .backend_region;
        }
    }
    for (pool.host_input_plans) |plan| {
        if (plan.node >= reachable.len or !reachable[plan.node]) return .input_representation;
        const slot = pool.plan.slotForNode(plan.node) orelse return .input_representation;
        if (scope == .provider and slot.backend != target.kind()) continue;
        if (!ingress(pool, plan.node, plan.shape, target)) return .input_representation;
    }
    var pinned_inputs: ?std.DynamicBitSetUnmanaged = null;
    defer if (pinned_inputs) |*pending| pending.deinit(pool.allocator);
    for (reachable, 0..) |active, id| {
        if (!active) continue;
        const slot = (pool.plan.slotForNode(@intCast(id)) orelse return operationDeclined(graph, id, "missing slot")).*;
        if (scope == .provider and slot.backend != target.kind()) continue;
        if (pool.regionForNode(@intCast(id))) |installed| {
            if (std.mem.indexOfScalar(ml.graph.NodeId, installed.owner.covered_nodes, @intCast(id)) == null) return .backend_region;
            if (installed.owner.entry_node == id) result.operations += installed.owner.covered_nodes.len;
            continue;
        }
        const node = graph.node(@intCast(id));
        if (slot.node_id != id or slot.id >= pool.plan.slots.len or pool.plan.node_slots[id] != slot.id or slot.backend != target.kind() or !slot.desc.shape.eq(node.output_shape)) return .backend_region;
        if (target.kind() == .metal and slot.kind == .constant and pool.baked_region_literals.contains(@intCast(id))) {
            result.literals += 1;
            continue;
        }
        if (target.kind() == .cuda and slot.kind == .constant and node.op == .constant and
            slot.desc.shape.dtype == .f32 and slot.desc.shape.numElements() == 0 and node.op.constant.data_len == 0)
        {
            result.literals += 1;
            continue;
        }
        const size = bytes(slot.desc.shape) orelse return .input_representation;
        switch (slot.kind) {
            .region_internal => return .backend_region,
            .runtime_input => {
                if (node.op != .parameter or slot.roles.graph_output) return inputDeclined(graph, @intCast(id), null);
                if (selected.inputs.find(@intCast(id))) |binding| {
                    if (binding == .resident and target.kind() == .metal) {
                        if (!(service.input(target.ptr, binding, slot.desc.shape) catch false)) return inputDeclined(graph, @intCast(id), binding);
                    } else if ((binding != .imported_host and binding != .imported_device) or !ingress(pool, @intCast(id), slot.desc.shape, target)) return inputDeclined(graph, @intCast(id), binding);
                } else {
                    const immutable = pool.immutable_bindings orelse return inputDeclined(graph, @intCast(id), null);
                    const binding = immutable.find(@intCast(id)) orelse return inputDeclined(graph, @intCast(id), null);
                    if (!(service.input(target.ptr, binding, slot.desc.shape) catch false)) {
                        if (target.kind() != .metal or binding != .tensor) return inputDeclined(graph, @intCast(id), binding);
                        if (pinned_inputs == null) pinned_inputs = std.DynamicBitSetUnmanaged.initEmpty(pool.allocator, reachable.len) catch return inputDeclined(graph, @intCast(id), binding);
                        pinned_inputs.?.set(id);
                    }
                }
            },
            .constant => {
                const index = literal(pool, slot, target) orelse return .literal;
                if (target.kind() == .metal and pool.literal_store.?.literals[index].staging_bound == 0)
                    return .literal;
                if (node.op != .constant or (slot.roles.graph_output and !publication(pool, slot, index))) return .output_publication;
                result.literals += 1;
            },
            .view => {
                // Transfer proof covers the backing even when the producer
                // still requires invocation validation.
                const transfer_view = scope == .provider and slot.roles.transfer_source and
                    pool.attestsTransferView(slot, size);
                if (!transfer_view and !@import("owned_alias.zig").denseActivation(pool, slot, target)) {
                    if (@import("antfly_platform").env.getenvBool("TERMITE_GRAPH_PARTITION_REPORT")) {
                        const root = @import("metadata_alias.zig").fullSpanRoot(&pool.plan, slot.node_id, slot.backend);
                        std.debug.print("graph-partition-report alias rejected node={d} op={s} shape={any} root={s}\n", .{
                            slot.node_id, @tagName(node.op), slot.desc.shape, if (root) |value| @tagName(value.kind) else "unknown",
                        });
                    }
                    return .alias;
                }
                result.aliases += 1;
            },
            .allocation => {
                if (id >= selected.routes.len or id >= pool.kernels.len) return operationDeclined(graph, id, "slot outside route table");
                const owned = selected.routes[id] orelse return operationDeclined(graph, id, "missing route");
                const kernel = pool.kernels[id] orelse return operationDeclined(graph, id, "missing descriptor");
                if (kernel.backend_index >= pool.backends.len) return .backend_region;
                const backend = pool.backends[kernel.backend_index];
                if (backend.ptr != target.ptr or backend.vtable != target.vtable or
                    !coverage.kernelOutputMatches(kernel, owned, backend, slot, size)) return operationDeclined(graph, id, "implementation or output geometry");
                if (owned.requirements.opaque_workspace) return .opaque_workspace;
                if (!service.route(target.ptr, &owned)) return operationDeclined(graph, id, "route attestation");
                if (!coverage.kernelInputsMatch(graph, reachable, @intCast(id), kernel)) return operationDeclined(graph, id, "input binding or shape");
                if (!resources(pool, kernel, owned)) return .workspace;
                result.operations += 1;
            },
        }
    }
    if (pinned_inputs) |*pending| {
        if (pinnedInputsCovered(pool, graph, reachable, pending)) |node| return inputDeclined(graph, node, pool.immutable_bindings.?.find(node));
    }
    return null;
}
