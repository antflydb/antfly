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

//! Physical-plan storage shared by native, Metal and CUDA assigned-output kernels.
//! Frames are reusable only after their values have released every lease, and
//! device submission dependencies are established before an address is reused.
const std = @import("std");
const platform = @import("antfly_platform");
const ml = @import("ml");
const ops = @import("../ops/ops.zig");
const buffers = @import("buffer_plan.zig");
const storage = ops.physical_storage;
const accounting = @import("storage_accounting.zig");
const kernels = ops.kernel_descriptor;
const Graph = ml.graph.Graph;
const NodeId = ml.graph.NodeId;
const CT = ops.CT;
const interpreter = @import("../graph/interpreter.zig");
const Binding = @import("program.zig").Binding;
const admission = @import("storage_admission.zig");
const route = @import("kernel_route.zig");
const prepared_routes = @import("prepared_routes.zig");
const RouteSelection = @import("route_selection.zig").Selection;
pub const SharedLiteralStore = @import("immutable_literals.zig").SharedLiteralStore;
const ReplayDecision = @import("stats.zig").PhysicalReplayDecision;
const ReplayBlocker = @import("stats.zig").PhysicalReplayBlocker;

pub const Stats = struct {
    /// Cold prepared admission metadata of the actual successfully finished
    /// Frame; neither GPU completion nor newly granted ownership/quota.
    prepared_payload_coverage: ?@import("owned_coverage.zig").Coverage = null,
    storage_usage: ?accounting.Snapshot = null,
    replay_decision: ReplayDecision = .not_requested,
    replay_blocker: ?ReplayBlocker = null,
    dispatches: u64 = 0,
    region_callbacks: u64 = 0,
    region_callback_nodes: u64 = 0,
    assigned_regions: ?@import("stats.zig").AssignedRegions = null,
    transfers: u64 = 0,
    output_copies: u64 = 0,
    transfer_bytes: u64 = 0,
    transfer_declines: @import("stats.zig").AssignedTransferDeclines = .{},
    allocations: u64 = 0,
    allocated_bytes: u64 = 0,
    reused_allocations: u64 = 0,
    input_copies: u64 = 0,
    input_copy_bytes: u64 = 0,
    graph_replays: u64 = 0,
    graph_captures: u64 = 0,
    capture_failures: u64 = 0,
    capture_failure: ?[]const u8 = null,
};

const AuxiliaryPlan = struct { requirement: kernels.Auxiliary, allocation: buffers.AllocationId };

pub const KernelPlan = struct {
    descriptor: kernels.Descriptor,
    operator_plan: ?ops.OperatorPlan = null,
    inputs: [3]NodeId,
    backend_index: usize,
    output_allocation: buffers.AllocationId,
    workspace_bytes: usize,
    host_workspace_bytes: usize = 0,
    auxiliaries: [kernels.max_auxiliaries]?AuxiliaryPlan = @splat(null),
};

const host_ingress = @import("host_ingress.zig");
const DeviceInputPlan = struct {
    index_bounds: ?host_ingress.IndexBounds = null,
    node: NodeId,
    shape: ml.graph.Shape,
    backend_index: usize,
    allocation: buffers.AllocationId,
    epoch: u64,
};
const HostInputPlan = struct {
    borrowed: bool = false,
    index_bounds: ?host_ingress.IndexBounds = null,
    node: NodeId,
    shape: ml.graph.Shape,
    backend_index: usize,
    allocation: buffers.AllocationId,
    requirements: host_ingress.Requirements,
    epoch: u64,
    fn outputSlot(self: @This()) route.OutputSlot {
        return .{ .allocation = self.allocation, .node = self.node, .epoch = self.epoch, .logical = self.shape, .writable_bytes = self.requirements.bytes };
    }
};
const HostInputStorage = struct { resource: host_ingress.Upload, admission: ?*admission.Reservation, retirement_owner: ?*@import("backing_retirement.zig").BackingOwner = null, private_view: ?CT = null };

const ReplayInput = struct { node: NodeId, shape: ml.graph.Shape, allocation: ?buffers.AllocationId = null, constant_index: ?usize = null };
const ReplayOutput = struct { node: NodeId, allocation: buffers.AllocationId, shape: ml.graph.Shape, byte_offset: usize = 0 };
const ReplayBindingState = struct { weight: ?CT = null, supplied: bool = false, host_direct: bool = false };

const TransferPlan = struct {
    source_backend_index: usize,
    shape: ml.graph.Shape,
    element_count: usize,
    backend_index: usize,
    allocation: buffers.AllocationId,
    usage: storage.Usage = .ordinary,
};

/// Move-only exclusive claim. The specialization/cache owner must outlive this
/// token. Claiming performs no GPU work or admission; consuming it happens only
/// after request admission, against the exact identity whose quota was credited.
pub const FrameClaim = struct {
    frame: ?*Frame,
    identity: admission.Identity,
    credit: @import("../runtime/tier/memory.zig").AdmissionAmounts,
    /// Refine already-materialized spans to measured bytes; missing banks keep
    /// their cached cold upper bound. Null means capacity metadata is not ready.
    requirement: ?@import("../runtime/tier/memory.zig").AdmissionAmounts = null,
    nonce: u64,
    route_owner: ?*prepared_routes.PreparedRoutes = null,

    /// Exact already-owned demand, not new reservation/credit authority.
    /// The same exclusive nonce protects these bank amounts until consume.
    pub fn ownedDemand(self: *const FrameClaim, identity: admission.Identity) !@import("../runtime/tier/memory.zig").AdmissionAmounts {
        if (!self.identity.eql(identity)) return error.PhysicalStorageAdmissionMismatch;
        const frame = self.frame orelse return error.PhysicalFrameClaimConsumed;
        @import("antfly_platform").sync.lockYielding(&frame.pool.mutex);
        defer frame.pool.mutex.unlock();
        if (!frame.claimed or !frame.in_use or frame.claim_nonce != self.nonce) return error.InvalidPhysicalFrameClaim;
        return self.credit;
    }

    pub fn release(self: *FrameClaim) void {
        self.releaseWithCleanup(.{});
    }
    pub fn releaseWithCleanup(self: *FrameClaim, cleanup: @import("cleanup_context.zig").Context) void {
        const frame = self.frame orelse return;
        self.frame = null;
        const owner = self.route_owner;
        self.route_owner = null;
        defer if (owner) |value| value.releaseWithCleanup(cleanup);
        const pool = frame.pool;
        @import("antfly_platform").sync.lockYielding(&pool.mutex);
        defer pool.mutex.unlock();
        if (!frame.claimed or frame.claim_nonce != self.nonce) {
            std.debug.assert(false); // copied/stale ownership token
            return;
        }
        frame.claimed = false;
        frame.in_use = false;
    }

    fn consume(self: *FrameClaim, pool: *Pool, capability: ?admission.Capability) !*Frame {
        const frame = self.frame orelse return error.PhysicalFrameClaimConsumed;
        if (frame.pool != pool) return error.InvalidPhysicalFrameClaim;
        const cap = capability orelse return error.InvalidPhysicalFrameClaim;
        if (!self.identity.eql(cap.identity)) return error.PhysicalStorageAdmissionMismatch;
        @import("antfly_platform").sync.lockYielding(&pool.mutex);
        if (!frame.claimed or !frame.in_use or frame.claim_nonce != self.nonce) {
            pool.mutex.unlock();
            return error.InvalidPhysicalFrameClaim;
        }
        std.debug.assert(frame.owner_pin == null);
        self.frame = null;
        // Move the claim's existing route pin into its exclusively held frame.
        // No callback may invalidate the pool while preparation is unlocked.
        frame.owner_pin = self.route_owner orelse if (pool.route_owner) |owner| owner.retain() else null;
        self.route_owner = null;
        frame.claimed = false;
        pool.mutex.unlock();
        return pool.prepareAcquired(frame, cap);
    }
};

const TerminalBinding = struct { graph: *const Graph, operation: @import("backend_operation.zig").Borrowed };

pub const Pool = struct {
    // Cold immutable installed-plan legality; the actual live operation/profile
    // is still attested at every receiving boundary before any backend hook.
    managed_terminal_eligible: bool = false,
    requires_region_cleanup_epoch: bool = false,
    prepared_backings: std.atomic.Value(bool) = .init(false),
    allocator: std.mem.Allocator,
    accounting: ?*accounting.Ledger = null,
    owns_plan: bool = false,
    immutable_bindings: ?*prepared_routes.ImmutableBindings = null,
    variant_cache: ?*prepared_routes.Cache = null,
    selection: ?RouteSelection = null,
    coverage_graph: ?*const Graph = null,
    coverage_reachable: ?[]const bool = null,
    native_frame_dispatch: bool = false,
    mixed_frame_dispatch: bool = false,
    cuda_frame_dispatch: bool = false,
    metal_frame_dispatch: bool = false,
    private_decoder_program: bool = false,
    /// Only a canonical single-partition projection head can qualify through its
    /// synchronous region. The root grants no primitive Frame credit.
    metal_projection_region_candidate: bool = false,
    coverage_backend: ?ops.ComputeBackend = null,
    metal_dispatch_requirements: []const @import("region_schedule.zig").DispatchRequirement = &.{},
    cold_coverage_decline: ?@import("owned_coverage.zig").Reason = null,
    payload_coverage: @import("owned_coverage.zig").Coverage = .{ .compatibility = .no_selected_routes },
    route_owner: ?*prepared_routes.PreparedRoutes = null,
    root_pool: ?*Pool = null,
    region_policy: @import("region_route.zig").SelectionPolicy = .select_regions,
    region_execution_profile: @import("region_route.zig").ExecutionProfile = .unknown,
    region_owner: ?@import("region_preparation.zig").Selected = null,
    regions: []@import("region_binding.zig").Installed = &.{},
    region_by_node: []u32 = &.{},
    baked_region_literals: std.AutoHashMapUnmanaged(NodeId, void) = .empty,
    region_runtime_last_use: []u32 = &.{},
    host_alignment: std.mem.Alignment = .@"1",
    host_workspace_allocator: ?std.mem.Allocator = null,
    reshape_sources: []NodeId = &.{},
    metadata_aliases: []@import("metadata_alias.zig").Plan = &.{},
    /// Borrow the plan's heap-backed slices, never its movable struct address.
    plan: buffers.BufferPlan,
    kernels: []?KernelPlan,
    transfers: []?TransferPlan,
    backends: []ops.ComputeBackend,
    workspace_allocations: []buffers.AllocationId,
    host_workspace_allocation: buffers.AllocationId = buffers.invalid_allocation,
    frames: std.ArrayListUnmanaged(*Frame) = .empty,
    mutex: std.atomic.Mutex = .unlocked,
    max_frames: usize = 4,
    /// Cold constructions reserve cache slots before releasing the mutex.
    pending_frames: usize = 0,
    host_input_plans: []HostInputPlan = &.{},
    device_input_plans: []DeviceInputPlan = &.{},
    replay_inputs: []ReplayInput = &.{},
    replay_input_indices: []u32 = &.{},
    literal_store: ?*SharedLiteralStore = null,
    replay_outputs: []ReplayOutput = &.{},
    replay_kernel_count: usize = 0,
    replay_config: ?struct { graph: *const Graph, bindings: []const Binding, costs: @import("placement.zig").RegionCosts } = null,
    replay_backend: ?usize = null,
    replay_decision: ReplayDecision = .unsupported_backend,
    replay_blocker: ?ReplayBlocker = null,
    storage_requirement: ?@import("../runtime/tier/memory.zig").AdmissionAmounts = null,
    storage_requirement_bounds: []usize = &.{},

    pub fn create(allocator: std.mem.Allocator, graph: *const Graph, plan: *buffers.BufferPlan, backends: []const *const ops.ComputeBackend, operator_plans: []const ?ops.OperatorPlan) !?*Pool {
        return createWithDescriptors(allocator, graph, plan, backends, operator_plans, null);
    }
    /// Optional immutable descriptors only; actual provider support, workspace,
    /// private physical assignments and ownership are prepared for this call.
    pub fn createWithDescriptors(allocator: std.mem.Allocator, graph: *const Graph, plan: *buffers.BufferPlan, backends: []const *const ops.ComputeBackend, operator_plans: []const ?ops.OperatorPlan, descriptors: ?[]const ?kernels.Descriptor) !?*Pool {
        if (descriptors) |items| if (items.len != graph.nodeCount()) return error.InvalidProgramDescriptorCount;
        const prepared = try allocator.alloc(?KernelPlan, graph.nodeCount());
        errdefer allocator.free(prepared);
        @memset(prepared, null);
        const scratch_requirements = try allocator.alloc(kernels.WorkspaceRequirement, backends.len);
        defer allocator.free(scratch_requirements);
        @memset(scratch_requirements, .{});
        var count: usize = 0;
        var host_workspace_bytes: usize = 0;
        for (prepared, 0..) |*entry, id| {
            const slot = plan.slotForNode(@intCast(id)) orelse continue;
            if (slot.kind != .allocation or slot.allocation == buffers.invalid_allocation or (slot.backend != .native and slot.backend != .cuda and slot.backend != .metal)) continue;
            const descriptor = (if (descriptors) |items| items[id] else kernels.lower(graph, @intCast(id))) orelse continue;
            for (backends, 0..) |backend, backend_index| {
                if (backend.kind() != slot.backend) continue;
                const functions = backend.vtable.kernels orelse continue;
                if (!functions.accepts(backend.vtable)) continue;
                if (functions.runAssignedKernel == null or functions.physicalTensorView == null) continue;
                // New physical dtypes require an explicit provider contract;
                // legacy optional hooks only imply the original F32 surface.
                if (descriptor.output_shape.dtype != .f32 and functions.assignedKernelSupported == null) continue;
                if (functions.assignedKernelSupported) |supported| if (!supported(backend.ptr, &descriptor)) continue;
                const workspace = if (backend.vtable.kernels.?.assignedKernelWorkspace) |requirement| try requirement(backend.ptr, &descriptor) else kernels.WorkspaceRequirement{};
                if (workspace.byte_size % @sizeOf(f32) != 0) return error.InvalidWorkspaceSize;
                try validateAlignment(workspace.alignment);
                scratch_requirements[backend_index].byte_size = @max(scratch_requirements[backend_index].byte_size, workspace.byte_size);
                scratch_requirements[backend_index].alignment = @max(scratch_requirements[backend_index].alignment, workspace.alignment);
                host_workspace_bytes = @max(host_workspace_bytes, workspace.host_byte_size);
                var inputs: [3]NodeId = @splat(ml.graph.null_node);
                @memcpy(inputs[0..descriptor.input_count], graph.node(@intCast(id)).getInputs());
                entry.* = .{ .descriptor = descriptor, .operator_plan = if (id < operator_plans.len) operator_plans[id] else null, .inputs = inputs, .backend_index = backend_index, .output_allocation = slot.allocation, .workspace_bytes = workspace.byte_size, .host_workspace_bytes = workspace.host_byte_size };
                count += 1;
                break;
            }
        }
        // Sharing a representation plane by primary allocation preserves the
        // primary reuse schedule instead of allocating one mirror per node.
        var planes = std.AutoHashMap(u64, buffers.AllocationId).init(allocator);
        defer planes.deinit();
        for (prepared) |*maybe_kernel| {
            const kernel = if (maybe_kernel.*) |*value| value else continue;
            const backend = backends[kernel.backend_index];
            const get_auxiliaries = backend.vtable.kernels.?.assignedKernelAuxiliaries orelse continue;
            const requirements = try get_auxiliaries(backend.ptr, &kernel.descriptor);
            if (requirements.count > kernels.max_auxiliaries) return error.InvalidAuxiliaryRequirements;
            var roles: u32 = 0;
            for (requirements.items(), 0..) |requirement, auxiliary_index| {
                const role_bit = @as(u32, 1) << @intCast(@backingInt(requirement.role));
                if (roles & role_bit != 0) return error.InvalidAuxiliaryRequirements;
                roles |= role_bit;
                const elements = requirement.shape.numElements() orelse return error.InvalidAuxiliaryRequirements;
                if (elements <= 0 or elements > std.math.maxInt(i32)) return error.InvalidAuxiliaryRequirements;
                const bytes = try std.math.mul(usize, @intCast(elements), requirement.shape.dtype.byteSize());
                const key = @as(u64, kernel.output_allocation) << 32 | @backingInt(requirement.role);
                const entry = try planes.getOrPut(key);
                if (!entry.found_existing) entry.value_ptr.* = try plan.addAuxiliaryPlane(kernel.output_allocation, bytes);
                const allocation = entry.value_ptr.*;
                const padded = try std.math.add(usize, bytes, @sizeOf(f32) - 1);
                plan.allocations[allocation].byte_size = @max(plan.allocations[allocation].byte_size, padded / @sizeOf(f32) * @sizeOf(f32));
                kernel.auxiliaries[auxiliary_index] = .{ .requirement = requirement, .allocation = allocation };
            }
        }
        const transfers = try allocator.alloc(?TransferPlan, plan.transfers.len);
        errdefer allocator.free(transfers);
        @memset(transfers, null);
        for (plan.transfers, 0..) |edge, edge_index| {
            const download = edge.target_backend == .native and edge.source_backend != .native;
            const upload = edge.source_backend == .native and (edge.target_backend == .cuda or edge.target_backend == .metal);
            if (!download and !upload) continue;
            const source_index = for (backends, 0..) |backend, index| {
                if (backend.kind() == edge.source_backend) break index;
            } else continue;
            const source = backends[source_index];
            if (source.vtable.tensorDType == null or source.vtable.tensorShapeMatches == null) continue;
            if (download) {
                const functions = source.vtable.kernels orelse continue;
                if (functions.readFloat32Into == null) continue;
            } else if (source.vtable.hostFloat32Read == null) continue;
            const shape = graph.node(edge.source_node).output_shape;
            const elements = shape.numElements() orelse continue;
            if (shape.dtype != .f32 or elements <= 0 or elements > std.math.maxInt(i32)) continue;
            const element_count: usize = @intCast(elements);
            const bytes = std.math.mul(usize, element_count, @sizeOf(f32)) catch continue;
            const allocation = plan.allocationById(edge.allocation) orelse return error.InvalidPhysicalAllocation;
            if (allocation.kind != .transfer or allocation.backend != edge.target_backend or allocation.byte_size < bytes or edge.byte_size != bytes) return error.InvalidPhysicalAllocation;
            for (backends, 0..) |backend, index| {
                if (backend.kind() != edge.target_backend) continue;
                const functions = backend.vtable.kernels orelse continue;
                if (functions.physicalTensorView == null) continue;
                if (download and backend.vtable.hostFloat32Write == null) continue;
                if (upload and functions.writePhysicalFloat32 == null) continue;
                const usage: storage.Usage = if (backend.kind() == .metal) shared: {
                    if (!functions.accepts(backend.vtable)) continue;
                    const requirements = functions.hostInputRequirements orelse continue;
                    const ingress_plan = (try requirements(backend.ptr, shape)) orelse continue;
                    if (ingress_plan.bytes != bytes or ingress_plan.host_bytes != 0 or ingress_plan.host_backing_bytes != 0) continue;
                    break :shared .host_input;
                } else .ordinary;
                transfers[edge_index] = .{ .source_backend_index = source_index, .shape = shape, .element_count = element_count, .backend_index = index, .allocation = edge.allocation, .usage = usage };
                count += 1;
                break;
            }
        }
        const owned_backends = try allocator.alloc(ops.ComputeBackend, backends.len);
        errdefer allocator.free(owned_backends);
        for (backends, owned_backends) |backend, *owned| owned.* = backend.withoutSynchronousBorrows();
        const literal_store = try SharedLiteralStore.create(allocator, graph, plan, owned_backends);
        errdefer if (literal_store) |store| store.release();
        // A complete semantic head can have only fused region operations and
        // no individually assigned primitive. Keep its physical output plan
        // available to the real region provider; this grants no kernel or
        // complete-payload coverage before exact runtime region selection.
        const region_only = count == 0 and literal_store == null and (kernels.metalProjectionHead(graph) != null or kernels.metalRowProjectionHead(graph)) and blk: {
            for (owned_backends) |backend| if (backend.vtable.kernels) |functions| {
                if (functions.accepts(backend.vtable) and functions.prepareRegionRoutes != null) break :blk true;
            };
            break :blk false;
        };
        if (count == 0 and literal_store == null and !region_only) {
            allocator.free(prepared);
            allocator.free(transfers);
            allocator.free(owned_backends);
            return null;
        }
        const workspace_ids = try allocator.alloc(buffers.AllocationId, backends.len);
        errdefer allocator.free(workspace_ids);
        @memset(workspace_ids, buffers.invalid_allocation);
        for (owned_backends, scratch_requirements, 0..) |backend, requirement, index| {
            if (requirement.byte_size == 0) continue;
            try validateDeviceWorkspaceAlignment(backend, requirement.alignment);
            workspace_ids[index] = try plan.addWorkspace(backend.kind(), requirement.byte_size, requirement.alignment);
        }
        const host_workspace_allocation = if (host_workspace_bytes != 0) try plan.addHostWorkspace(host_workspace_bytes) else buffers.invalid_allocation;
        const reshape_sources = try allocator.alloc(NodeId, graph.nodeCount());
        errdefer allocator.free(reshape_sources);
        @memset(reshape_sources, ml.graph.null_node);
        for (graph.nodes.items, 0..) |node, node_id| {
            const attrs = switch (node.op) {
                .reshape => |value| value,
                else => continue,
            };
            if (attrs.runtime_shape or node.output_shape.dtype != .f32) continue;
            const source_node = node.inputs[0];
            const source_shape = graph.node(source_node).output_shape;
            const elements = source_shape.numElements() orelse continue;
            if (source_shape.dtype != .f32 or elements <= 0 or node.output_shape.numElements() != elements) continue;
            const slot = plan.slotForNode(@intCast(node_id)) orelse continue;
            const source = plan.slotForNode(source_node) orelse continue;
            if (slot.kind != .view or slot.source_slot != source.id or slot.backend != source.backend or slot.desc.quant_format != null) continue;
            reshape_sources[node_id] = source_node;
        }
        var metadata_aliases = std.array_list.Managed(@import("metadata_alias.zig").Plan).init(allocator);
        defer metadata_aliases.deinit();
        for (graph.nodes.items, 0..) |_, node_id| {
            const slot = plan.slotForNode(@intCast(node_id)) orelse continue;
            if (slot.kind != .view or slot.desc.quant_format != null) continue;
            const alias = @import("metadata_alias.zig").Plan.lower(graph, @intCast(node_id), slot.backend) orelse continue;
            const source = plan.slotForNode(alias.source) orelse continue;
            if (slot.source_slot != source.id or source.backend != slot.backend) continue;
            for (owned_backends) |backend| {
                if (backend.kind() != slot.backend) continue;
                const functions = backend.vtable.kernels orelse continue;
                if (!functions.accepts(backend.vtable) or functions.createMetadataAlias == null) continue;
                try metadata_aliases.append(alias);
                break;
            }
        }
        const owned_aliases = try metadata_aliases.toOwnedSlice();
        errdefer allocator.free(owned_aliases);
        const ledger = try accounting.Ledger.create(allocator);
        errdefer ledger.release();
        const self = try allocator.create(Pool);
        self.* = .{ .metadata_aliases = owned_aliases, .reshape_sources = reshape_sources, .literal_store = literal_store, .allocator = allocator, .accounting = ledger, .host_workspace_allocation = host_workspace_allocation, .plan = plan.*, .kernels = prepared, .transfers = transfers, .backends = owned_backends, .workspace_allocations = workspace_ids };
        return self;
    }

    /// Admit complete assigned-output CUDA graphs with explicit parameter
    /// roles. Graphs with unknown bindings, unsupported literals or partial
    /// descriptor coverage keep their existing execution path.
    fn blockReplay(self: *Pool, graph: *const Graph, node: usize, reason: ReplayBlocker.Reason) void {
        const value = graph.node(@intCast(node));
        self.replay_blocker = .{ .node = @intCast(node), .operation = std.meta.activeTag(value.op), .dtype = value.output_shape.dtype, .reason = reason };
    }

    pub fn prepareReplay(self: *Pool, graph: *const Graph, plan: *buffers.BufferPlan, bindings: []const Binding, costs: @import("placement.zig").RegionCosts) !void {
        std.debug.assert(self.frames.items.len == 0);
        if (self.root_pool == null) self.replay_config = .{ .graph = graph, .bindings = bindings, .costs = costs };
        self.storage_requirement = null;
        self.allocator.free(self.storage_requirement_bounds);
        self.storage_requirement_bounds = &.{};
        // Reuse the executable's cached reachability; dead bindings must not
        // introduce uploads, kernel costs, or capture dependencies.
        if (self.coverage_reachable) |reachable| if (reachable.len != graph.nodeCount()) return error.InvalidReachabilityTable;
        var backend_index: ?usize = null;
        for (self.backends, 0..) |backend, index| {
            const functions = backend.vtable.kernels orelse continue;
            if (backend.kind() == .cuda and functions.createPhysicalReplay != null and functions.copyPhysicalInput != null and functions.retainImmutableTensor != null and functions.physicalReplayTensorSupported != null and functions.physicalReplayKernelSupported != null) backend_index = index;
        }
        const index = backend_index orelse return;
        self.replay_decision = .unsupported_graph;
        self.replay_blocker = null;
        if (costs.transfer_bytes_per_unit == 0) return error.InvalidRegionCosts;
        var input_count: u64 = 0;
        var input_bytes: u64 = 0;
        var count: usize = 0;
        var binding_count: usize = 0;
        for (graph.nodes.items, 0..) |node, id| {
            if (self.coverage_reachable) |reachable| if (!reachable[id]) continue;
            if (node.op == .constant) {
                if (emptyReplayLiteral(&node)) continue;
                const store = self.literal_store orelse return self.blockReplay(graph, id, .literal_storage);
                const literal_index = store.node_indices[id];
                if (literal_index == ml.graph.null_node or store.literals[literal_index].backend_index != index) return self.blockReplay(graph, id, .literal_storage);
                binding_count += 1;
                continue;
            }
            if (node.op == .parameter) {
                binding_count += 1;
                if (node.output_shape.dtype != .f32) {
                    const node_id: NodeId = @intCast(id);
                    // Typed payload banks and numeric index proofs are separate.
                    // Selected gather routes declare their bounds before copies.
                    if (self.hostInputIndex(node_id) == null and self.deviceInputIndex(node_id) == null)
                        return self.blockReplay(graph, id, .typed_input);
                }
                var mutable = false;
                var immutable = false;
                for (bindings) |binding| if (binding.node_id == id) {
                    switch (binding.kind) {
                        .input, .state_input => mutable = true,
                        .weight => immutable = true,
                        else => {},
                    }
                };
                if (mutable == immutable) {
                    self.replay_decision = .incomplete_bindings;
                    return;
                }
                if (mutable) {
                    const elements = node.output_shape.numElements() orelse return;
                    if (elements <= 0) return;
                    if (self.hostInputIndex(@intCast(id)) == null) {
                        input_count += 1;
                        input_bytes = try std.math.add(u64, input_bytes, try std.math.mul(u64, @intCast(elements), node.output_shape.dtype.byteSize()));
                    }
                }
                continue;
            }
            // A frozen region owns every covered view, including views whose
            // standalone allocation was deliberately removed by recoloring.
            // Check region ownership before requiring individual reshape slots.
            if (self.regionForNode(@intCast(id))) |installed| {
                if (installed.backend_index != index or installed.owner.requirements.capture != .supported) return self.blockReplay(graph, id, .region);
                if (installed.owner.entry_node == id) count += 1;
                continue;
            }
            if (node.op == .slice and self.replaySlice(plan, @intCast(id)) != null) continue;
            if (node.op == .reshape and self.backends[index].vtable.kernels.?.physicalReplayReshapeViews) {
                const slot = plan.slotForNode(@intCast(id)) orelse return self.blockReplay(graph, id, .view);
                if (slot.backend != .cuda or node.num_inputs != 1 or node.output_shape.dtype != .f32 or
                    node.output_shape.numElements() == null or node.output_shape.numElements() != graph.node(node.inputs[0]).output_shape.numElements()) return self.blockReplay(graph, id, .view);
                continue;
            }
            const kernel = self.kernels[id] orelse return self.blockReplay(graph, id, .missing_kernel);
            if (kernel.backend_index != index) return self.blockReplay(graph, id, .foreign_partition);
            if (self.preparedKernelRoute(@intCast(id))) |owned| {
                if (owned.requirements.capture != .supported) return self.blockReplay(graph, id, .kernel_route);
            } else if (!self.backends[index].vtable.kernels.?.physicalReplayKernelSupported.?(self.backends[index].ptr, &kernel.descriptor)) return self.blockReplay(graph, id, .kernel_route);
            count += 1;
        }
        if (count == 0 or graph.outputs.items.len == 0) return;
        // Legality does not imply profitability. Charge the graph launch and
        // every bank copy (including read/write traffic), with a conservative
        // 2x margin. Single-kernel heads keep their existing direct dispatch.
        const cost = @import("../graph/cost.zig");
        const direct_cost = cost.checkedMul(@intCast(count), costs.launch);
        const copy_cost = cost.checkedAdd(cost.checkedMul(input_count, costs.transfer_latency), cost.checkedMul(input_bytes, 2) / costs.transfer_bytes_per_unit);
        if (direct_cost <= cost.checkedMul(cost.checkedAdd(costs.launch, copy_cost), 2)) {
            self.replay_decision = .unprofitable;
            return;
        }
        for (graph.outputs.items) |id| {
            const source = (self.replayOutputSource(graph, plan, id) orelse return self.blockReplay(graph, id, .output)).node;
            if (self.kernels[source] != null or self.regionForNode(source) != null or graph.node(source).op == .constant) continue;
            var mutable = false;
            for (bindings) |binding| if (binding.node_id == source and (binding.kind == .input or binding.kind == .state_input)) {
                mutable = true;
                break;
            };
            if (!mutable) return self.blockReplay(graph, id, .output);
        }
        if (self.replay_inputs.len != 0 or self.replay_outputs.len != 0 or self.replay_input_indices.len != 0) {
            // A private variant may replace primitive dispatches with regions
            // while retaining the root's exact input banks. Recheck legality
            // and cost above, then reuse that unchanged binding ABI. Rebuilding
            // the tables would orphan already-admitted ingress allocations.
            const root = self.root_pool orelse return error.InvalidReplayTemplate;
            const inherited = root.replay_config orelse return error.InvalidReplayTemplate;
            if (inherited.graph != graph or inherited.bindings.ptr != bindings.ptr or inherited.bindings.len != bindings.len or
                self.replay_inputs.len != binding_count or self.replay_outputs.len != graph.outputs.items.len or self.replay_input_indices.len != graph.nodeCount()) return error.InvalidReplayTemplate;
            for (self.replay_inputs, 0..) |input, input_index| {
                if (input.node >= graph.nodeCount() or self.replay_input_indices[input.node] != input_index or
                    !input.shape.eq(graph.node(input.node).output_shape)) return error.InvalidReplayTemplate;
                if (input.allocation) |allocation| {
                    const bank = plan.allocationById(allocation) orelse return error.InvalidReplayTemplate;
                    if (bank.backend != .cuda) return error.InvalidReplayTemplate;
                }
            }
            for (graph.outputs.items, self.replay_outputs) |id, *output| {
                if (output.node != id or !output.shape.eq(graph.node(id).output_shape)) return error.InvalidReplayTemplate;
                const resolved = self.replayOutputSource(graph, plan, id).?;
                const source = resolved.node;
                output.byte_offset = resolved.byte_offset;
                output.allocation = if (emptyReplayLiteral(graph.node(source)))
                    buffers.invalid_allocation
                else if (self.regionForNode(source) != null)
                    (plan.slotForNode(source) orelse return error.InvalidShape).allocation
                else if (self.kernels[source]) |kernel|
                    kernel.output_allocation
                else
                    self.replay_inputs[self.replay_input_indices[source]].allocation orelse return error.InvalidShape;
            }
            self.replay_kernel_count = count;
            self.replay_backend = index;
            self.replay_decision = .warming;
            return;
        }
        const inputs = try self.allocator.alloc(ReplayInput, binding_count);
        errdefer self.allocator.free(inputs);
        const outputs = try self.allocator.alloc(ReplayOutput, graph.outputs.items.len);
        errdefer self.allocator.free(outputs);
        const input_indices = try self.allocator.alloc(u32, graph.nodeCount());
        errdefer self.allocator.free(input_indices);
        @memset(input_indices, ml.graph.null_node);
        // Allocation IDs are appended before any frame borrows the plan.
        // Refresh the borrowed slice even on an allocation failure.
        defer self.plan = plan.*;
        var input_index: usize = 0;
        for (graph.nodes.items, 0..) |node, id| {
            if (self.coverage_reachable) |reachable| if (!reachable[id]) continue;
            if ((node.op != .parameter and node.op != .constant) or emptyReplayLiteral(&node)) continue;
            const input = &inputs[input_index];
            input_indices[id] = @intCast(input_index);
            input_index += 1;
            input.* = .{ .node = @intCast(id), .shape = node.output_shape };
            if (node.op == .constant) {
                const store = self.literal_store orelse return error.InvalidLiteralPlan;
                const literal_index = store.node_indices[id];
                if (literal_index == ml.graph.null_node or store.literals[literal_index].backend_index != index) return error.InvalidLiteralPlan;
                input.constant_index = literal_index;
                input.allocation = store.literals[literal_index].allocation;
                continue;
            }
            for (bindings) |binding| if (binding.node_id == id and (binding.kind == .input or binding.kind == .state_input)) {
                input.allocation = if (self.hostInputIndex(@intCast(id))) |host| self.host_input_plans[host].allocation else if (self.deviceInputAllocation(@intCast(id))) |device| device else try plan.addInputBinding(.cuda, try std.math.mul(usize, @intCast(input.shape.numElements().?), input.shape.dtype.byteSize()));
                break;
            };
        }
        for (graph.outputs.items, outputs) |id, *output| {
            const resolved = self.replayOutputSource(graph, plan, id).?;
            const source = resolved.node;
            const allocation = if (emptyReplayLiteral(graph.node(source)))
                buffers.invalid_allocation
            else if (self.regionForNode(source) != null)
                (plan.slotForNode(source) orelse return error.InvalidShape).allocation
            else if (self.kernels[source]) |kernel|
                kernel.output_allocation
            else
                inputs[input_indices[source]].allocation orelse return error.InvalidShape;
            output.* = .{ .node = id, .allocation = allocation, .shape = graph.node(id).output_shape, .byte_offset = resolved.byte_offset };
        }
        self.replay_inputs = inputs;
        self.replay_input_indices = input_indices;
        self.replay_outputs = outputs;
        self.replay_kernel_count = count;
        self.replay_backend = index;
        self.replay_decision = .warming;
    }

    fn emptyReplayLiteral(node: *const ml.graph.Node) bool {
        return node.op == .constant and node.output_shape.dtype == .f32 and
            node.op.constant.data_len == 0 and node.output_shape.numElements() == 0;
    }

    fn replaySlice(self: *const Pool, plan: *const buffers.BufferPlan, id: NodeId) ?@import("metadata_alias.zig").Plan {
        for (self.metadata_aliases, 0..) |alias, index| {
            if (alias.node != id or alias.kind != .contiguous_slice) continue;
            if (self.selection) |selection| {
                if (index >= selection.alias_enabled.len or !selection.alias_enabled[index]) return null;
            }
            const slot = plan.slotForNode(id) orelse return null;
            if (slot.backend != .cuda or slot.kind != .view) return null;
            const root = @import("metadata_alias.zig").fullSpanRoot(plan, id, .cuda) orelse return null;
            if (root.kind != .allocation or root.allocation != slot.allocation) return null;
            return alias;
        }
        return null;
    }

    const ReplayOutputRange = struct { node: NodeId, byte_offset: usize };

    fn replayOutputSource(self: *const Pool, graph: *const Graph, plan: *const buffers.BufferPlan, node_id: NodeId) ?ReplayOutputRange {
        var id = node_id;
        var byte_offset: usize = 0;
        for (0..graph.nodeCount()) |_| {
            const node = graph.node(id);
            if (self.regionForNode(id)) |installed| {
                for (installed.outputs) |output| {
                    if (output.slot.node == id) return replayOutputRange(graph, node_id, id, byte_offset);
                }
            }
            if (node.op == .slice) {
                const alias = self.replaySlice(plan, id) orelse return replayOutputRange(graph, node_id, id, byte_offset);
                byte_offset = std.math.add(usize, byte_offset, alias.byte_offset) catch return null;
            } else if (node.op != .reshape) return replayOutputRange(graph, node_id, id, byte_offset);
            if (node.num_inputs != 1 or node.inputs[0] >= graph.nodeCount()) return null;
            id = node.inputs[0];
        }
        return null;
    }

    fn replayOutputRange(graph: *const Graph, node: NodeId, allocation_node: NodeId, byte_offset: usize) ?ReplayOutputRange {
        if (byte_offset != 0) {
            const metadata = @import("metadata_alias.zig");
            const bytes = metadata.logicalBytes(graph.node(node).output_shape) orelse return null;
            const source_bytes = metadata.logicalBytes(graph.node(allocation_node).output_shape) orelse return null;
            if (byte_offset > source_bytes or bytes > source_bytes - byte_offset) return null;
        }
        return .{ .node = allocation_node, .byte_offset = byte_offset };
    }

    /// Collect only unowned spans from the frozen actual plan. The warm frame
    /// is exclusively claimed and pinned before its mutable fields are read;
    /// the program's immutable store provides its own short metadata snapshot.
    /// No source capability/SDK/producer callback runs under either mutex.
    pub fn collectAdmissionRequirements(self: *Pool, builder: *@import("prepared_storage_admission.zig").Builder, warm: ?*const FrameClaim, identity: admission.Identity) !void {
        if (self.storage_requirement == null or self.storage_requirement_bounds.len != self.plan.allocations.len) return error.MissingPreparedStorageRequirement;
        var frame: ?*Frame = null;
        if (warm) |claim| {
            const current = claim.frame orelse return error.PhysicalFrameClaimConsumed;
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            const valid = current.pool == self and current.in_use and current.claimed and current.claim_nonce == claim.nonce and claim.identity.eql(identity);
            self.mutex.unlock();
            if (!valid) return error.InvalidPhysicalFrameClaim;
            frame = current;
        }
        for (self.storage_requirement_bounds, 0..) |bound, index| {
            if (bound == 0) continue;
            const allocation = self.plan.allocationById(@intCast(index)) orelse return error.InactivePhysicalAllocation;
            if (index == self.host_workspace_allocation) {
                if (frame) |current| if (current.host_workspace_admission) |reserved| {
                    if (!reserved.identity.eql(identity)) return error.PhysicalStorageAdmissionMismatch;
                    continue;
                };
                try builder.append(.{ .backend = .native, .class = .host_workspace, .bytes = if (frame) |current| current.host_workspace.len else bound });
                continue;
            }
            if (allocation.kind == .constant_binding) {
                const store = self.literal_store orelse return error.InvalidImmutableStorageClaim;
                var found = false;
                for (store.literals, 0..) |literal, literal_index| {
                    if (literal.allocation != index) continue;
                    if (self.selection != null and !self.literalEnabled(literal_index)) return error.InvalidImmutableStorageClaim;
                    const required = try store.unadmittedSpan(literal_index, identity);
                    if (required) |value| {
                        try builder.append(.{ .backend = value.backend, .class = .constant, .bytes = value.bytes });
                        if (value.staging_bytes != 0) try builder.append(.{ .backend = value.backend, .class = .activation, .bytes = value.staging_bytes });
                    }
                    found = true;
                    break;
                }
                if (!found) return error.InvalidImmutableStorageClaim;
                continue;
            }
            var bytes = bound;
            if (frame) |current| {
                if (index >= current.storages.len) return error.InvalidPhysicalAllocation;
                if (current.storages[index]) |lease| {
                    if (lease.admission) |reserved| {
                        if (!reserved.identity.eql(identity)) return error.PhysicalStorageAdmissionMismatch;
                        continue;
                    }
                    bytes = lease.backing_byte_size orelse lease.byte_size;
                    if (bytes > bound) return error.InvalidPhysicalStorageReservation;
                }
            }
            try builder.append(.{ .backend = allocation.backend, .class = if (allocation.kind == .workspace) .workspace else .activation, .bytes = bytes });
        }
        for (self.host_input_plans, 0..) |input, index| {
            if (input.requirements.host_bytes == 0) continue;
            if (frame) |current| {
                if (index >= current.host_input_resources.len) return error.InvalidPhysicalAllocation;
                if (current.host_input_resources[index]) |resource| if (resource.admission) |reserved| {
                    if (!reserved.identity.eql(identity)) return error.PhysicalStorageAdmissionMismatch;
                    continue;
                };
            }
            try builder.append(.{ .backend = .native, .class = .host_workspace, .bytes = input.requirements.host_bytes });
        }
    }

    pub fn requiresCleanupContext(self: *Pool) bool {
        if (self.prepared_backings.load(.acquire)) return true;
        if (self.literal_store) |store| if (store.prepared_backings.load(.acquire)) return true;
        if (self.variant_cache) |cache| {
            @import("antfly_platform").sync.lockYielding(&cache.mutex);
            defer cache.mutex.unlock();
            for (cache.entries.items) |variant| {
                if (variant.pool.prepared_backings.load(.acquire)) return true;
            }
        }
        return false;
    }
    pub fn deinit(self: *Pool) void {
        self.deinitWithCleanup(.{});
    }
    pub fn deinitWithCleanup(self: *Pool, cleanup: @import("cleanup_context.zig").Context) void {
        std.debug.assert(self.pending_frames == 0);
        if (self.variant_cache) |cache| {
            cache.deinitWithCleanup(cleanup);
            self.allocator.destroy(cache);
        }
        self.allocator.free(self.metal_dispatch_requirements);
        for (self.frames.items) |frame| frame.deinitWithCleanup(cleanup);
        self.deinitRegions();
        if (self.selection) |*selected| selected.deinitWithCleanup(cleanup);
        if (self.immutable_bindings) |immutable| immutable.releaseWithCleanup(cleanup);
        if (self.literal_store) |store| store.releaseWithCleanup(cleanup);
        if (self.owns_plan) self.plan.deinit();
        self.frames.deinit(self.allocator);
        self.allocator.free(self.host_input_plans);
        self.allocator.free(self.device_input_plans);
        self.allocator.free(self.replay_inputs);
        self.allocator.free(self.replay_input_indices);
        self.allocator.free(self.replay_outputs);
        self.allocator.free(self.reshape_sources);
        self.allocator.free(self.metadata_aliases);
        self.allocator.free(self.kernels);
        self.allocator.free(self.transfers);
        self.allocator.free(self.workspace_allocations);
        self.allocator.free(self.backends);
        self.allocator.free(self.storage_requirement_bounds);
        if (self.accounting) |ledger| ledger.release();
        self.allocator.destroy(self);
    }

    /// Busy published outputs pin their frame. Bound retained storage; callers
    /// may use the observable compatibility fallback when all frames are pinned.
    /// Inspect retained quota only. No allocation, adoption, device wait or
    /// descriptor preparation may occur before the caller's admission decision.
    /// Capacity of the actual prepared output/auxiliary/workspace/input and
    /// transfer bindings. Aliased allocation IDs are counted once. This is an
    /// upper bound for selected physical storage, not a claim that legacy or
    /// input-dependent routes no longer need their compatibility workspace.
    pub fn storageRequirement(self: *Pool) !@import("../runtime/tier/memory.zig").AdmissionAmounts {
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (self.storage_requirement) |cached| return cached;
        const seen = try self.allocator.alloc(usize, self.plan.allocations.len);
        errdefer self.allocator.free(seen);
        @memset(seen, 0);
        var amounts = @import("../runtime/tier/memory.zig").AdmissionAmounts{};
        if (self.host_workspace_allocation != buffers.invalid_allocation) {
            const id = self.host_workspace_allocation;
            amounts.host_scratch_bytes = @intCast(self.plan.allocations[id].byte_size);
            seen[id] = amounts.host_scratch_bytes;
        }
        for (self.kernels) |maybe| if (maybe) |kernel| {
            try self.addStorageRequirement(seen, kernel.backend_index, kernel.output_allocation, &amounts);
            if (kernel.workspace_bytes != 0) try self.addStorageRequirement(seen, kernel.backend_index, self.workspace_allocations[kernel.backend_index], &amounts);
            for (kernel.auxiliaries) |maybe_auxiliary| if (maybe_auxiliary) |auxiliary| {
                try self.addStorageRequirement(seen, kernel.backend_index, auxiliary.allocation, &amounts);
            };
        };
        // Frozen regions may replace every primitive kernel. Their actual
        // output banks and tuned workspace still require independent backing;
        // alias views and covered primitive slots share the same allocation ID.
        for (self.regions) |installed| {
            for (installed.outputs) |output| if (output.alias_index == null) {
                try self.addStorageRequirement(seen, installed.backend_index, output.slot.allocation, &amounts);
            };
            if (installed.workspace_bytes != 0) try self.addStorageRequirement(seen, installed.backend_index, installed.workspace_allocation, &amounts);
        }
        for (self.transfers) |maybe| if (maybe) |transfer| try self.addStorageRequirementForUsage(seen, transfer.backend_index, transfer.allocation, transfer.usage, &amounts);
        if (self.literal_store) |store| {
            for (store.literals, 0..) |literal, literal_index| if (self.selection == null or self.literalEnabled(literal_index)) {
                try self.addStorageRequirement(seen, literal.backend_index, literal.allocation, &amounts);
                // Conservative additive cold prepayment, not concurrent SDK
                // high-water: stages die sequentially, but actualB seals later.
                amounts.backend_scratch_bytes = try std.math.add(usize, amounts.backend_scratch_bytes, literal.staging_bound);
            };
            for (store.publications) |maybe| if (maybe) |publication| {
                if (self.selection != null and !self.literalEnabled(publication.literal)) continue;
                const literal = store.literals[publication.literal];
                try self.addStorageRequirement(seen, literal.backend_index, publication.allocation, &amounts);
            };
        }
        if (self.replay_backend) |index| for (self.replay_inputs) |input| {
            if (input.constant_index != null) continue;
            if (input.allocation) |id| try self.addStorageRequirement(seen, index, id, &amounts);
        };
        for (self.host_input_plans) |input| {
            if (!input.borrowed) try self.addStorageRequirement(seen, input.backend_index, input.allocation, &amounts);
            amounts.host_scratch_bytes = try std.math.add(usize, amounts.host_scratch_bytes, input.requirements.host_bytes);
        }
        self.storage_requirement_bounds = seen;
        self.storage_requirement = amounts;
        return amounts;
    }

    fn addStorageRequirement(self: *Pool, seen: []usize, index: usize, id: buffers.AllocationId, amounts: *@import("../runtime/tier/memory.zig").AdmissionAmounts) !void {
        const allocation = self.plan.allocationById(id) orelse return error.InactivePhysicalAllocation;
        return self.addStorageRequirementForUsage(seen, index, id, if (allocation.kind == .input_binding) .host_input else .ordinary, amounts);
    }

    fn addStorageRequirementForUsage(self: *Pool, seen: []usize, index: usize, id: buffers.AllocationId, usage: storage.Usage, amounts: *@import("../runtime/tier/memory.zig").AdmissionAmounts) !void {
        if (id == buffers.invalid_allocation or id >= seen.len) return error.InvalidPhysicalAllocation;
        if (seen[id] != 0) return;
        const allocation = (self.plan.allocationById(id) orelse return error.InactivePhysicalAllocation).*;
        if (index >= self.backends.len) return error.InvalidPhysicalAllocation;
        const backend = self.backends[index];
        const bytes: usize = @intCast(allocation.byte_size);
        const functions = backend.vtable.kernels orelse return error.InvalidPhysicalAllocation;
        _ = functions;
        const bound = try ops.physical_storage.reservationBytes(backend, .{ .byte_size = bytes, .usage = usage, .admitted = true });
        if (bound < bytes) return error.InvalidPhysicalStorageReservation;
        seen[id] = bound;
        switch (backend.kind()) {
            .native => amounts.host_scratch_bytes = try std.math.add(usize, amounts.host_scratch_bytes, bound),
            .cuda, .metal => amounts.backend_scratch_bytes = try std.math.add(usize, amounts.backend_scratch_bytes, bound),
            else => return error.InvalidPhysicalAllocation,
        }
    }

    pub fn configureRoutes(self: *Pool, inputs: []const route.InputBinding) !void {
        std.debug.assert(self.variant_cache == null and self.immutable_bindings == null);
        const immutable = try prepared_routes.ImmutableBindings.create(self.allocator, inputs);
        errdefer immutable.release();
        const cache = try self.allocator.create(prepared_routes.Cache);
        cache.* = .{ .allocator = self.allocator };
        self.immutable_bindings = immutable;
        self.variant_cache = cache;
    }

    /// Consume only a fresh, exclusively owned canonical Native metadata Pool.
    /// Unsupported pools are untouched. On error the caller still owns the
    /// possibly partially prepared Pool and must destroy it, not retry it.
    /// Only successful PreparedRoutes publication clears the caller's pointer.
    pub fn preparePrivateNativeConsuming(owner: *?*Pool, immutable_inputs: []const route.InputBinding, inputs: []const route.InputBinding) !?*prepared_routes.PreparedRoutes {
        return preparePrivateNativeSourcesConsuming(owner, .{ .slice = immutable_inputs }, .{ .slice = inputs });
    }
    pub fn preparePrivateNativeSourcesConsuming(owner: *?*Pool, immutable_inputs: prepared_routes.InputSource, inputs: prepared_routes.InputSource) !?*prepared_routes.PreparedRoutes {
        const candidate = owner.* orelse return null;
        const backend = candidate.coverage_backend orelse return null;
        if (!@import("../ops/native_compute.zig").isCanonicalVTable(backend.vtable)) return null;
        return preparePrivateDecoderSourcesConsuming(owner, immutable_inputs, inputs);
    }
    /// The accepted decoder target supplies source and eager-program proofs;
    /// this owner still requires complete real storage coverage before use.
    pub fn preparePrivateDecoderSourcesConsuming(owner: *?*Pool, immutable_inputs: prepared_routes.InputSource, inputs: prepared_routes.InputSource) !?*prepared_routes.PreparedRoutes {
        const self = owner.* orelse return null;
        const backend = self.coverage_backend orelse return null;
        const graph = self.coverage_graph orelse return null;
        const reachable = self.coverage_reachable orelse return null;
        if (!@import("dense_decoder_backend.zig").available(&backend)) return null;
        const native = backend.kind() == .native;
        const cuda = backend.kind() == .cuda;
        const metal = backend.kind() == .metal;
        if (!self.owns_plan or self.mixed_frame_dispatch or self.accounting == null or self.payload_coverage == .complete or self.native_frame_dispatch != native or self.cuda_frame_dispatch != cuda or self.metal_frame_dispatch != metal or self.metal_projection_region_candidate or
            (!native and !cuda and !metal) or self.backends.len != 1 or self.backends[0].vtable != backend.vtable or self.backends[0].ptr != backend.ptr or
            reachable.len != graph.nodeCount() or self.kernels.len != graph.nodeCount() or
            self.private_decoder_program or self.frames.items.len != 0 or self.pending_frames != 0 or self.prepared_backings.load(.acquire) or
            self.immutable_bindings != null or self.variant_cache != null or self.selection != null or self.route_owner != null or self.root_pool != null or
            self.region_owner != null or self.regions.len != 0 or self.region_by_node.len != 0 or self.region_runtime_last_use.len != 0 or
            self.region_policy != .select_regions or self.region_execution_profile != .unknown or self.managed_terminal_eligible or
            self.replay_config != null or self.replay_backend != null or self.replay_inputs.len != 0 or self.replay_outputs.len != 0 or self.replay_input_indices.len != 0 or self.replay_kernel_count != 0 or
            self.host_input_plans.len != 0 or self.device_input_plans.len != 0 or self.storage_requirement != null or self.storage_requirement_bounds.len != 0 or self.host_workspace_allocator != null) return null;
        for (self.transfers) |transfer| if (transfer != null) return null;
        for (self.plan.allocations) |allocation| if (allocation.backend != backend.kind()) return null;
        if (self.literal_store) |store| {
            // Builder's gradient alternatives can own literal descriptors even
            // when the entire forward program has no literal operands.
            if (store.references.load(.acquire) != 1 or store.prepared_backings.load(.acquire)) return null;
            for (store.literals) |literal| if (literal.node >= reachable.len or reachable[literal.node]) return null;
            store.release();
            self.literal_store = null;
        }
        self.immutable_bindings = try prepared_routes.ImmutableBindings.createSource(self.allocator, immutable_inputs);
        const metal_enabled = @import("build_options").enable_metal;
        var metadata: if (metal_enabled) @import("../ops/metal_compute.zig").MetalCompute.DecoderMetadataScope else struct {} = .{};
        defer if (comptime metal_enabled) metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const authority = if (metal_enabled and metal) metal_selection: {
            try metadata.beginInto(&backend, graph);
            break :metal_selection metadata.token() orelse return null;
        } else null;
        const selected = (try finishPreparedVariant(self, inputs, if (metal) .select_regions else .compatibility_regions, .unknown, authority)) orelse return null;
        self.private_decoder_program = true;
        owner.* = null;
        return selected;
    }

    pub fn prepareRoutes(self: *Pool, inputs: []const route.InputBinding) !?*prepared_routes.PreparedRoutes {
        return self.prepareRoutesWithPolicy(inputs, .select_regions);
    }
    const RegionPrepareContext = struct { root: *Pool, policy: @import("region_route.zig").SelectionPolicy, profile: @import("region_route.zig").ExecutionProfile };
    const RegionFilter = struct {
        policy: @import("region_route.zig").SelectionPolicy,
        profile: @import("region_route.zig").ExecutionProfile,
        pub fn accept(self: @This(), owner: *prepared_routes.PreparedRoutes) bool {
            return owner.pool.region_policy == self.policy and owner.pool.region_execution_profile == self.profile;
        }
    };
    fn prepareRegionVariant(context: RegionPrepareContext, inputs: []const route.InputBinding) !?*prepared_routes.PreparedRoutes {
        return prepareVariant(context.root, inputs, context.policy, context.profile);
    }
    pub fn prepareRoutesWithPolicy(self: *Pool, inputs: []const route.InputBinding, policy: @import("region_route.zig").SelectionPolicy) !?*prepared_routes.PreparedRoutes {
        return self.prepareRoutesWithProfile(inputs, policy, .unknown);
    }
    pub fn prepareRoutesWithProfile(self: *Pool, inputs: []const route.InputBinding, policy: @import("region_route.zig").SelectionPolicy, profile: @import("region_route.zig").ExecutionProfile) !?*prepared_routes.PreparedRoutes {
        return self.prepareRoutesWithProfileAndCleanup(inputs, policy, profile, .{});
    }
    pub fn prepareRoutesWithProfileAndCleanup(self: *Pool, inputs: []const route.InputBinding, policy: @import("region_route.zig").SelectionPolicy, profile: @import("region_route.zig").ExecutionProfile, cleanup: @import("cleanup_context.zig").Context) !?*prepared_routes.PreparedRoutes {
        const cache = self.variant_cache orelse return null;
        return cache.prepareFilteredWithCleanup(RegionPrepareContext{ .root = self, .policy = policy, .profile = profile }, inputs, prepareRegionVariant, RegionFilter{ .policy = policy, .profile = profile }, cleanup);
    }

    pub fn validateExecutionPolicy(self: *const Pool) !void {
        if (self.requiresManagedExecution() and !@import("../graph/metal_partition_executor.zig").ownedFramePolicyAvailable()) return error.PreparedMetalFramePolicyChanged;
    }
    pub fn requiresManagedExecution(self: *const Pool) bool {
        if (!self.metal_frame_dispatch) return false;
        if (self.device_input_plans.len != 0) return true;

        if (self.region_execution_profile == .unknown and self.regions.len != 0) return true;
        for (self.host_input_plans) |plan| if (plan.requirements.requires_managed_operation) return true;
        return false;
    }

    pub fn matchesRoutes(self: *const Pool, inputs: []const route.InputBinding) bool {
        return self.matchesRoutesChecked(inputs) catch false;
    }
    pub inline fn matchesRoutesChecked(self: *const Pool, inputs: []const route.InputBinding) anyerror!bool {
        if (self.cuda_frame_dispatch or self.metal_frame_dispatch) return self.matchesDeviceRoutes(inputs);
        const selected = if (self.selection) |*value| value else return false;
        return selected.matches(self, inputs) and self.matchesRegions(inputs);
    }
    noinline fn matchesDeviceRoutes(self: *const Pool, inputs: []const route.InputBinding) anyerror!bool {
        const selected = if (self.selection) |*value| value else return false;
        const backend = self.coverage_backend orelse return false;
        var metadata: @import("backend_operation.zig").Scope = .{};
        try @import("backend_operation.zig").enterInto(&backend, self.coverage_graph, null, .metadata, &metadata);
        defer metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (metadata.token() == null) return error.PreparedMetadataAuthorityUnavailable;
        if (self.metal_frame_dispatch and !@import("../graph/metal_partition_executor.zig").ownedFramePolicyAvailable()) return false;
        return selected.matches(self, inputs) and self.matchesRegions(inputs);
    }
    pub fn validateRoutes(self: *const Pool, inputs: []const route.InputBinding) !void {
        const selected = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        try selected.validate(self, inputs);
        try self.validateRegions(inputs);
    }
    /// Numerical host scratch already has its independent reserveHost backing.
    /// Its raw allocator must not be an admitted metadata allocator, which
    /// would charge the same payload twice. The caller keeps this allocator
    /// alive through every Frame; all physical reservation/ledger rules remain.
    pub fn setDeclaredHostWorkspaceAllocator(self: *Pool, backing: std.mem.Allocator) !void {
        if (self.frames.items.len != 0 or self.pending_frames != 0 or self.backends.len != 1) return error.InvalidHostWorkspaceAllocator;
        const functions = self.backends[0].vtable.kernels orelse return error.InvalidHostWorkspaceAllocator;
        if (!functions.accepts(self.backends[0].vtable)) return error.InvalidHostWorkspaceAllocator;
        const kind = self.backends[0].kind();
        // Match the accepted target before opaque decoder-policy access.
        if ((kind != .native and kind != .cuda and kind != .metal) or self.native_frame_dispatch != (kind == .native) or self.cuda_frame_dispatch != (kind == .cuda) or self.metal_frame_dispatch != (kind == .metal)) return error.InvalidHostWorkspaceAllocator;
        if (!@import("dense_decoder_backend.zig").available(&self.backends[0])) return error.InvalidHostWorkspaceAllocator;
        if (kind == .metal) {
            if (self.host_workspace_allocation != buffers.invalid_allocation) return error.InvalidHostWorkspaceAllocator;
            return;
        }
        self.host_workspace_allocator = backing;
    }
    pub fn preparedKernelRoute(self: *const Pool, node: NodeId) ?*const route.Owned {
        const selected = if (self.selection) |*value| value else return null;
        if (node >= selected.routes.len or self.plan.slotForNode(node) == null) return null;
        return if (selected.routes[node]) |*value| value else null;
    }
    pub fn outputSlot(self: *const Pool, node: NodeId, bytes: usize) route.OutputSlot {
        if (self.selection == null or node >= self.kernels.len or self.kernels[node] == null or self.plan.slotForNode(node) == null) return .{ .node = node, .allocation = buffers.invalid_allocation, .epoch = if (self.selection) |selected| selected.epoch else 0, .logical = .{}, .writable_bytes = 0 };
        return self.selection.?.output(self, node, bytes);
    }
    /// Attest the retained bank used by admission and actual dispatch.
    pub fn workspaceBank(self: *const Pool, backend_index: usize, bytes: usize, alignment: u32) ?buffers.AllocationId {
        if (bytes == 0 or bytes % @sizeOf(f32) != 0 or backend_index >= self.workspace_allocations.len or backend_index >= self.backends.len) return null;
        const id = self.workspace_allocations[backend_index];
        const bank = self.plan.allocationById(id) orelse return null;
        if (bank.id != id or bank.kind != .workspace or bank.storage == .host_dense or bank.backend != self.backends[backend_index].kind() or bank.byte_size < bytes or bank.alignment < alignment) return null;
        return id;
    }

    fn isDenseTransferPlane(plane: @import("storage_ownership.zig").Plane, backend: ops.BackendKind, shape: ml.graph.Shape, bytes: u64, epoch: u64) bool {
        const expected_storage: @FieldType(@TypeOf(plane.descriptor), "storage") = switch (backend) {
            .native => .host_f32,
            .cuda => .cuda_buffer,
            .metal => .metal_buffer,
            else => return false,
        };
        return plane.role == .primary and plane.descriptor.current_backend == backend and
            plane.descriptor.resident_backend == backend and plane.descriptor.storage == expected_storage and
            plane.descriptor.shape.eq(shape) and plane.descriptor.quant_format == null and
            plane.descriptor.view_source == null and @import("metadata_alias.zig").dense(shape, plane.descriptor.strides) and plane.logical_bytes == bytes and
            plane.readable_bytes == bytes and plane.byte_offset == 0 and plane.storage_epoch == epoch;
    }

    pub fn attestsTransferView(self: *const Pool, slot: buffers.LogicalSlot, bytes: u64) bool {
        const selected = if (self.selection) |*value| value else return false;
        if (slot.kind != .view or slot.roles.graph_output) return false;
        const aliases = @import("metadata_alias.zig");
        var view = slot;
        var depth: usize = 0;
        while (view.kind == .view) : (depth += 1) {
            if (depth >= self.plan.slots.len or view.node_id >= selected.plane_counts.len or
                selected.plane_counts[view.node_id] != 1 or view.backend != slot.backend) return false;
            const index = selected.enabledAliasIndex(view.node_id) orelse return false;
            if (index >= self.metadata_aliases.len) return false;
            const alias = self.metadata_aliases[index];
            const parent_id = view.source_slot orelse return false;
            if (parent_id >= self.plan.slots.len) return false;
            const parent = self.plan.slots[parent_id];
            if (parent.backend != slot.backend or parent.allocation != view.allocation or alias.source != parent.node_id or
                parent.node_id >= selected.plane_counts.len or selected.plane_counts[parent.node_id] == 0) return false;
            const expected = alias.apply(selected.planes[parent.node_id][0]) orelse return false;
            if (!std.meta.eql(expected, selected.planes[view.node_id][0])) return false;
            view = parent;
        }
        if (view.kind != .allocation and view.kind != .constant) return false;
        const root_bytes = aliases.logicalBytes(view.desc.shape) orelse return false;
        if (!isDenseTransferPlane(selected.planes[view.node_id][0], slot.backend, view.desc.shape, root_bytes, selected.epoch)) return false;
        const output = selected.planes[slot.node_id][0];
        return aliases.dense(slot.desc.shape, output.descriptor.strides) and output.logical_bytes == bytes and
            output.readable_bytes == bytes and output.byte_offset <= root_bytes and bytes <= root_bytes - output.byte_offset;
    }

    pub fn hasUniqueProvider(self: *const Pool, kind: ops.BackendKind) bool {
        var found = false;
        for (self.backends) |backend| {
            if (backend.kind() != kind) continue;
            if (found) return false;
            found = true;
        }
        return found;
    }

    fn attestsTransferIngress(self: *const Pool, slot: buffers.LogicalSlot, source: ops.ComputeBackend, bytes: u64) bool {
        // The native ingress owns a dense F32 Frame bank. Borrowed request
        // packets and foreign resident handles need an independent proof.
        if (source.kind() != .native) return false;
        const index = self.hostInputIndex(slot.node_id) orelse return false;
        const input = self.host_input_plans[index];
        return !input.borrowed and input.requirements.bytes == bytes and
            @import("owned_coverage.zig").nativeInputPlan(self, input, source);
    }

    /// Check that every cross-provider edge binds a dedicated destination
    /// bank and can read the selected producer without materializing storage
    /// outside the physical plan. Executing an admitted schedule also requires
    /// the runtime to reject any refused copy.
    pub fn attestsOwnedTransfers(self: *const Pool, reachable: []const bool) bool {
        const selected = if (self.selection) |*value| value else return false;
        if (self.transfers.len == 0 or self.transfers.len != self.plan.transfers.len or self.transfers.len != selected.transfer_planes.len) return false;
        var has_copy = false;
        for (self.plan.transfers, self.transfers, selected.transfer_planes, 0..) |edge, recipe, plane, index| {
            if (edge.source_node >= reachable.len or !reachable[edge.source_node] or
                edge.source_partition >= edge.target_partition or
                self.plan.transfer_index.get(buffers.transferKey(edge.source_node, edge.target_partition)) != index) return false;
            if (edge.source_backend == edge.target_backend) {
                if (recipe != null or plane != null or !self.hasUniqueProvider(edge.source_backend)) return false;
                continue;
            }
            const transfer_plan = recipe orelse return false;
            const destination = plane orelse return false;
            has_copy = true;
            if (transfer_plan.source_backend_index >= self.backends.len or transfer_plan.backend_index >= self.backends.len) return false;
            const source = self.backends[transfer_plan.source_backend_index];
            const target = self.backends[transfer_plan.backend_index];
            if (source.kind() != edge.source_backend or target.kind() != edge.target_backend or source.kind() == target.kind()) return false;
            const slot = self.plan.slotForNode(edge.source_node) orelse return false;
            const shape = slot.desc.shape;
            if (slot.id != edge.source_slot or slot.partition_index != edge.source_partition or slot.backend != source.kind() or
                shape.dtype != .f32 or !shape.eq(transfer_plan.shape) or
                transfer_plan.allocation != edge.allocation) return false;
            const allocation = self.plan.allocationById(edge.allocation) orelse return false;
            if (allocation.kind != .transfer or allocation.reusable or allocation.backend != target.kind() or
                allocation.byte_size < edge.byte_size or
                !isDenseTransferPlane(destination, target.kind(), shape, edge.byte_size, selected.epoch)) return false;
            switch (slot.kind) {
                .allocation, .constant => {
                    if (edge.source_node >= selected.plane_counts.len or selected.plane_counts[edge.source_node] == 0) return false;
                    const primary = selected.planes[edge.source_node][0];
                    if (!isDenseTransferPlane(primary, source.kind(), shape, edge.byte_size, selected.epoch)) return false;
                },
                .view => if (!self.attestsTransferView(slot.*, edge.byte_size)) return false,
                .runtime_input => if (!self.attestsTransferIngress(slot.*, source, edge.byte_size)) return false,
                .region_internal => return false,
            }
        }
        return has_copy;
    }

    pub fn completeOwnedPayload(self: *const Pool) ?@import("owned_coverage.zig").Complete {
        const selected = if (self.selection) |*value| value else return null;
        const coverage = switch (self.payload_coverage) {
            .complete => |value| value,
            else => return null,
        };
        if (coverage.epoch != selected.epoch) return null;
        switch (coverage.accounting_class) {
            .host => if (!self.native_frame_dispatch) return null,
            .device => switch ((self.coverage_backend orelse return null).kind()) {
                .cuda => if (!self.cuda_frame_dispatch) return null,
                .metal => if (!self.metal_frame_dispatch) return null,
                else => return null,
            },
        }
        return coverage;
    }

    fn deviceInputIndex(self: *const Pool, node: NodeId) ?usize {
        for (self.device_input_plans, 0..) |input, index| if (input.node == node) return index;
        return null;
    }

    fn deviceInputAllocation(self: *const Pool, node: NodeId) ?buffers.AllocationId {
        const index = self.deviceInputIndex(node) orelse return null;
        return self.device_input_plans[index].allocation;
    }
    fn prepareDeviceIngress(self: *Pool) !void {
        const selected = if (self.selection) |*value| value else return;
        var plans = std.ArrayList(DeviceInputPlan).empty;
        errdefer plans.deinit(self.allocator);
        for (selected.inputs.entries) |input| {
            const device = switch (input.value) {
                .imported_device => |value| value,
                else => continue,
            };
            const slot = self.plan.slotForNode(input.node_id) orelse return error.InvalidDeviceIngressBinding;
            const count = device.logical.numElements() orelse return error.InvalidDeviceIngressBinding;
            const dtype = device.logical.dtype;
            const index_payload = dtype == .i32 or dtype == .i64;
            if ((dtype != .f32 and dtype != .f16 and !index_payload) or count <= 0 or !device.logical.eq(slot.desc.shape) or self.hostInputIndex(input.node_id) != null) return error.InvalidDeviceIngressBinding;
            var backend_index: ?usize = null;
            for (self.backends, 0..) |backend, index| {
                const supported = backend.kind() == .cuda or
                    (backend.kind() == .metal and self.metal_frame_dispatch and !self.mixed_frame_dispatch);
                if (!supported or (dtype == .f16 and backend.kind() != .cuda) or backend.ptr != device.implementation.context or @as(*const anyopaque, @ptrCast(backend.vtable)) != device.implementation.table) continue;
                const functions = backend.vtable.kernels orelse continue;
                if (!functions.accepts(backend.vtable) or functions.copyPhysicalInput == null or functions.physicalTensorView == null or
                    (index_payload and functions.copyPhysicalIndexInput == null)) continue;
                backend_index = index;
                break;
            }
            const index = backend_index orelse return error.UnsupportedDeviceIngress;
            const kind = self.backends[index].kind();
            const bytes = try std.math.mul(usize, @intCast(count), device.logical.dtype.byteSize());
            const allocation_id = if (input.node_id < self.replay_input_indices.len and self.replay_input_indices[input.node_id] != ml.graph.null_node)
                self.replay_inputs[self.replay_input_indices[input.node_id]].allocation orelse return error.InvalidDeviceIngressBinding
            else
                try self.plan.addInputBinding(kind, bytes);
            const allocation = self.plan.allocationById(allocation_id) orelse return error.InvalidDeviceIngressBinding;
            if (allocation.kind != .input_binding or allocation.backend != kind or allocation.byte_size < bytes) return error.InvalidDeviceIngressBinding;
            try plans.append(self.allocator, .{ .node = input.node_id, .shape = device.logical, .backend_index = index, .allocation = allocation_id, .epoch = selected.epoch });
        }
        self.device_input_plans = try plans.toOwnedSlice(self.allocator);
    }

    fn prepareHostIngress(self: *Pool) !void {
        const selected = if (self.selection) |*value| value else return;
        var plans = std.ArrayList(HostInputPlan).empty;
        errdefer plans.deinit(self.allocator);
        for (selected.inputs.entries) |input| {
            const host = switch (input.value) {
                .imported_host => |host| host,
                else => continue,
            };
            const slot = self.plan.slotForNode(input.node_id) orelse return error.InvalidHostIngressBinding;
            if (!host.owned_ingress) continue;
            if (!host_ingress.rawDType(host.logical.dtype) or !host.logical.eq(slot.desc.shape)) return error.PreparedHostIngressBindingChanged;
            var backend_index: ?usize = null;
            var requirements: ?host_ingress.Requirements = null;
            for (self.backends, 0..) |backend, index| {
                if (backend.kind() != host.target) continue;
                const functions = backend.vtable.kernels orelse continue;
                if (!functions.accepts(backend.vtable) or functions.createHostInput == null or functions.hostInputRequirements == null) continue;
                requirements = try functions.hostInputRequirements.?(backend.ptr, host.logical);
                if (requirements != null) {
                    backend_index = index;
                    break;
                }
            }
            const required = requirements orelse return error.PreparedHostIngressBindingChanged;
            const index = backend_index.?;
            const count = host.logical.numElements() orelse return error.InvalidHostIngressBinding;
            if (count <= 0 or required.bytes != try std.math.mul(usize, @intCast(count), host.logical.dtype.byteSize()) or required.alignment == 0 or !std.math.isPowerOfTwo(required.alignment)) return error.InvalidHostIngressBinding;
            var allocation: ?buffers.AllocationId = null;
            if (input.node_id < self.replay_input_indices.len) {
                const i = self.replay_input_indices[input.node_id];
                if (i != ml.graph.null_node and self.replay_inputs[i].constant_index == null) {
                    if (self.replay_inputs[i].allocation) |candidate| if (self.plan.allocations[candidate].backend == host.target) {
                        allocation = candidate;
                    };
                }
            }
            if (allocation == null) allocation = try self.plan.addInputBinding(host.target, required.bytes);
            try plans.append(self.allocator, .{ .node = input.node_id, .shape = host.logical, .backend_index = index, .allocation = allocation.?, .requirements = required, .epoch = selected.epoch });
        }
        self.host_input_plans = try plans.toOwnedSlice(self.allocator);
    }

    fn prepareInputIndexBounds(self: *Pool) !void {
        const selected = if (self.selection) |*value| value else return;
        for (selected.routes, 0..) |maybe, node| if (maybe) |owned| if (owned.vtable.host_input_constraint) |query| {
            const kernel = self.kernels[node] orelse return error.InvalidHostIndexBounds;
            for (0..kernel.descriptor.input_count) |input_index| if (query(owned.context, input_index)) |bounds| {
                if (bounds.extent == 0) return error.InvalidHostIndexBounds;
                const input = kernel.inputs[input_index];
                const target = if (self.hostInputIndex(input)) |index|
                    &self.host_input_plans[index].index_bounds
                else if (self.deviceInputIndex(input)) |index|
                    &self.device_input_plans[index].index_bounds
                else
                    return error.MissingPreparedHostIndices;
                target.* = if (target.*) |prior| prior.intersect(bounds) else bounds;
            };
        };
    }

    /// Cold proof uses the existing complete payload witness before omitting
    /// any input-bank charge. No alias, regional, opaque, asynchronous or mutable
    /// numerical provider participates in this initially narrow borrow mode.
    fn selectNativeBorrowedHostInputs(self: *Pool) void {
        if (self.host_input_plans.len == 0 or self.regions.len != 0) return;
        const selected = if (self.selection) |*value| value else return;
        // Pure necessary eligibility precedes the optional whole-program proof.
        // Integer/nonborrowable packet ingress retains its ordinary owned bank;
        // final payload coverage is still assessed by the receiving finalizer.
        for (self.host_input_plans) |input| {
            if (input.shape.dtype != .f32) return;
            const fact = selected.inputs.find(input.node) orelse return;
            if (fact != .imported_host or !fact.imported_host.borrowable_host) return;
        }
        if (@import("owned_coverage.zig").assess(self) != .complete) return;
        const reachable = self.coverage_reachable orelse return;
        for (self.plan.slots) |slot| {
            if (slot.node_id >= reachable.len or !reachable[slot.node_id]) continue;
            if (slot.kind == .view) return;
            if (slot.kind == .allocation) {
                const owned = self.preparedKernelRoute(slot.node_id) orelse return;
                if (owned.validation_scope != .prepared_program) return;
            }
        }
        for (self.host_input_plans) |*input| input.borrowed = true;
    }

    pub fn hostIngressBackingKnown(self: *const Pool) bool {
        for (self.host_input_plans) |plan| if (plan.requirements.host_bytes != 0 and plan.requirements.host_backing_bytes == null) return false;
        return true;
    }

    pub fn hostInputIndex(self: *const Pool, node: NodeId) ?usize {
        for (self.host_input_plans, 0..) |plan, index| if (plan.node == node) return index;
        return null;
    }

    /// Validate the entire source set before admission/SDK access. All public
    /// inputs must qualify; callers retain the existing import path otherwise.
    pub fn validateBorrowedHostOptions(self: *const Pool, options: *const interpreter.ExecuteOptions) !void {
        var borrowed = false;
        for (self.host_input_plans) |input| borrowed = borrowed or input.borrowed;
        if (!borrowed) return;
        if (options.attention != null or options.embedding_ids != null or options.sdpa_mask != null or options.cross_attention_mask != null or options.donate != null or options.deferred_input != null) return error.BorrowedHostInputSideChannels;
    }

    pub fn supportsHostInputs(self: *const Pool, inputs: []const host_ingress.Input) bool {
        if (self.coverage_backend) |target| if (target.kind() == .metal and !self.metal_frame_dispatch) return false;
        if (inputs.len == 0 or inputs.len != self.host_input_plans.len) return false;
        for (inputs, 0..) |input, i| {
            const index = self.hostInputIndex(input.node_id) orelse return false;
            const plan = self.host_input_plans[index];
            const backend = self.backends[plan.backend_index];
            const functions = backend.vtable.kernels orelse return false;
            if (!functions.accepts(backend.vtable) or functions.hostInputRequirements == null or functions.createHostInput == null) return false;
            if (plan.requirements.validation_scope == .invocation) {
                const current = (functions.hostInputRequirements.?(backend.ptr, plan.shape) catch return false) orelse return false;
                if (!current.eql(plan.requirements)) return false;
            }
            if (plan.borrowed and @intFromPtr(input.value.data.ptr) % @alignOf(f32) != 0) return false;
            if (!std.mem.eql(u8, @tagName(input.value.dtype), @tagName(plan.shape.dtype)) or input.value.shape.len != plan.shape.rank() or input.value.data.len != plan.requirements.bytes) return false;
            for (input.value.shape, plan.shape.dims[0..plan.shape.rank()]) |actual, expected| if (actual != expected) return false;
            for (inputs[0..i]) |previous| if (previous.node_id == input.node_id) return false;
        }
        return true;
    }

    fn recomputeHostWorkspace(self: *Pool) !void {
        std.debug.assert(self.owns_plan and self.frames.items.len == 0);
        var bytes = self.regionHostWorkspaceBytes();
        for (self.kernels, 0..) |maybe, node| if (maybe) |kernel| {
            if (self.regionForNode(@intCast(node)) == null) bytes = @max(bytes, kernel.host_workspace_bytes);
        };
        const rounded = (try std.math.add(usize, bytes, 3)) / 4 * 4;
        if (self.host_workspace_allocation != buffers.invalid_allocation) {
            self.plan.allocations[self.host_workspace_allocation].byte_size = rounded;
            if (rounded == 0) self.host_workspace_allocation = buffers.invalid_allocation;
        } else if (rounded != 0) self.host_workspace_allocation = try self.plan.addHostWorkspace(rounded);
    }

    pub fn validateHostInputs(self: *const Pool, inputs: []const host_ingress.Input) !void {
        if (!self.supportsHostInputs(inputs)) return error.InvalidHostIngressBinding;
        for (inputs) |input| {
            const index = self.hostInputIndex(input.node_id).?;
            if (self.host_input_plans[index].index_bounds) |bounds| try bounds.validate(input.value.dtype, input.value.data);
        }
    }

    fn cloneVariant(self: *Pool) !*Pool {
        var plan = try self.plan.clone(self.allocator);
        errdefer plan.deinit();
        const selected = try self.allocator.dupe(?KernelPlan, self.kernels);
        errdefer self.allocator.free(selected);
        const transfers = try self.allocator.dupe(?TransferPlan, self.transfers);
        errdefer self.allocator.free(transfers);
        const backends = try self.allocator.dupe(ops.ComputeBackend, self.backends);
        for (backends) |*backend| backend.* = backend.withoutSynchronousBorrows();
        errdefer self.allocator.free(backends);
        const workspaces = try self.allocator.dupe(buffers.AllocationId, self.workspace_allocations);
        errdefer self.allocator.free(workspaces);
        const replay_inputs = try self.allocator.dupe(ReplayInput, self.replay_inputs);
        errdefer self.allocator.free(replay_inputs);
        const replay_indices = try self.allocator.dupe(u32, self.replay_input_indices);
        errdefer self.allocator.free(replay_indices);
        const replay_outputs = try self.allocator.dupe(ReplayOutput, self.replay_outputs);
        errdefer self.allocator.free(replay_outputs);
        const metadata_aliases = try self.allocator.dupe(@import("metadata_alias.zig").Plan, self.metadata_aliases);
        errdefer self.allocator.free(metadata_aliases);
        const reshapes = try self.allocator.dupe(NodeId, self.reshape_sources);
        errdefer self.allocator.free(reshapes);
        const ledger = try accounting.Ledger.create(self.allocator);
        errdefer ledger.release();
        const child = try self.allocator.create(Pool);
        child.* = .{ .metadata_aliases = metadata_aliases, .replay_config = self.replay_config, .coverage_graph = self.coverage_graph, .coverage_reachable = self.coverage_reachable, .native_frame_dispatch = self.native_frame_dispatch, .mixed_frame_dispatch = self.mixed_frame_dispatch, .cuda_frame_dispatch = self.cuda_frame_dispatch, .metal_frame_dispatch = self.metal_frame_dispatch, .metal_projection_region_candidate = self.metal_projection_region_candidate, .coverage_backend = self.coverage_backend, .reshape_sources = reshapes, .allocator = self.allocator, .accounting = ledger, .plan = plan, .owns_plan = true, .kernels = selected, .transfers = transfers, .backends = backends, .workspace_allocations = workspaces, .host_workspace_allocation = self.host_workspace_allocation, .max_frames = self.max_frames, .replay_inputs = replay_inputs, .replay_input_indices = replay_indices, .replay_outputs = replay_outputs, .replay_kernel_count = self.replay_kernel_count, .replay_backend = self.replay_backend, .replay_decision = self.replay_decision, .replay_blocker = self.replay_blocker, .host_alignment = self.host_alignment, .host_workspace_allocator = self.host_workspace_allocator, .root_pool = self };
        if (self.literal_store) |store| {
            store.retain();
            child.literal_store = store;
        }
        if (self.immutable_bindings) |immutable| child.immutable_bindings = immutable.retain();
        return child;
    }

    fn prepareVariant(root: *Pool, inputs: []const route.InputBinding, policy: @import("region_route.zig").SelectionPolicy, profile: @import("region_route.zig").ExecutionProfile) !?*prepared_routes.PreparedRoutes {
        var metadata: @import("backend_operation.zig").Scope = .{};
        if (root.cuda_frame_dispatch or root.metal_frame_dispatch or (root.metal_projection_region_candidate and profile == .synchronous and policy == .select_regions)) {
            const backend = root.coverage_backend orelse return error.MissingPreparedKernelRoute;
            try @import("backend_operation.zig").enterInto(&backend, root.coverage_graph, null, .metadata, &metadata);
        }
        defer metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const child = try root.cloneVariant();
        var transferred = false;
        defer if (!transferred) child.deinit();
        // Leave the snapshot gate before cleanup on either refusal or error.
        defer metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const selected = (try finishPreparedVariant(child, .{ .slice = inputs }, policy, profile, metadata.token())) orelse return null;
        transferred = true;
        return selected;
    }

    // One finalizer owns selection, resource recipes, ingress and coverage for
    // both cached variants and exclusively owned private Native schedules.
    fn finishPreparedVariant(child: *Pool, inputs: prepared_routes.InputSource, policy: @import("region_route.zig").SelectionPolicy, profile: @import("region_route.zig").ExecutionProfile, authority: ?@import("backend_operation.zig").Borrowed) !?*prepared_routes.PreparedRoutes {
        child.region_policy = policy;
        child.region_execution_profile = profile;
        try @import("reachable_projection.zig").deactivate(child);
        child.selection = try RouteSelection.createSourceWithAuthority(child, inputs, authority);
        if (policy == .select_regions) try child.prepareRegionsWithAuthority(authority);
        if (child.metal_projection_region_candidate and child.region_execution_profile == .synchronous and child.regions.len == 1 and authority != null) child.metal_frame_dispatch = true;
        const capture_supported = try child.applyRouteRequirements();
        try child.recomputeHostWorkspace();
        try child.prepareHostIngress();
        try child.prepareDeviceIngress();
        try child.prepareInputIndexBounds();
        child.selectNativeBorrowedHostInputs();
        // A selected ordinary-only route or region may disable capture while
        // retaining inherited input/output banks for ordinary execution. Only
        // reconsider capture when the current selected schedule supports it.
        if (capture_supported and child.replay_backend == null) if (child.replay_config) |config| {
            var qualified = false;
            for (child.host_input_plans) |input| qualified = qualified or input.index_bounds != null;
            if (qualified or child.cuda_frame_dispatch or (!child.metal_frame_dispatch and child.device_input_plans.len != 0)) {
                // Root templates are immutable. This private variant owns its
                // copied plan and publishes fresh templates only on success.
                try child.prepareReplay(config.graph, &child.plan, config.bindings, config.costs);
            }
        };
        try @import("reachable_projection.zig").refine(child);
        child.payload_coverage = if (child.cuda_frame_dispatch or child.metal_frame_dispatch)
            @import("device_owned_coverage.zig").assess(child, child.coverage_backend.?, authority)
        else if ((child.root_pool orelse child).cold_coverage_decline) |reason|
            .{ .compatibility = reason }
        else
            @import("owned_coverage.zig").assess(child);
        // The compatibility executor can use selected routes even when its
        // partition schedule cannot provide a complete frame witness.
        if (child.payload_coverage == .compatibility and child.payload_coverage.compatibility == .no_selected_routes) {
            if (child.selection) |selection| for (selection.routes) |selected_route| {
                if (selected_route) |owned| if (owned.requirements.opaque_workspace) {
                    child.payload_coverage = .{ .compatibility = .opaque_workspace };
                    break;
                };
            };
        }
        if (@import("antfly_platform").env.getenvBool("ANTFLY_DENSE_SCHEDULE_TRACE") and child.payload_coverage != .complete)
            std.debug.print("dense_schedule: payload coverage {any} regions={d} device_inputs={d}\n", .{ child.payload_coverage, child.regions.len, child.device_input_plans.len });
        if (child.metal_frame_dispatch and child.device_input_plans.len != 0 and (child.payload_coverage != .complete or (profile == .synchronous and child.regions.len != 0))) return null;

        if (profile == .unknown and child.metal_frame_dispatch and child.regions.len != 0 and child.payload_coverage != .complete) return null;
        if (child.metal_projection_region_candidate and child.payload_coverage != .complete) child.metal_frame_dispatch = false;
        const immutable = child.immutable_bindings orelse return error.MissingImmutableKernelBindings;
        // Epoch is identity, not a hash of equivalent metadata. Every cache hit
        // still calls full backend matches and validates its concrete policy.
        return try prepared_routes.PreparedRoutes.create(child.allocator, child, immutable, child.selection.?.epoch);
    }

    fn currentRegionPolicy(self: *const Pool, backend_index: usize) !u64 {
        const backend = self.backends[backend_index];
        const functions = backend.vtable.kernels orelse return error.PreparedRegionPolicyChanged;
        if (!functions.accepts(backend.vtable)) return error.PreparedRegionPolicyChanged;
        const query = functions.regionPolicyKey orelse return error.PreparedRegionPolicyChanged;
        const value = (try query(backend.ptr)) orelse return error.PreparedRegionPolicyChanged;
        if (value == 0) return error.PreparedRegionPolicyChanged;
        return value;
    }

    /// Cold authority for shared arena recomputation. Ordinary KernelPlans alone
    /// cannot erase preparation/dispatch scratch reserved by frozen regions.
    pub fn regionHostWorkspaceBytes(self: *const Pool) usize {
        var bytes: usize = 0;
        for (self.regions) |installed| bytes = @max(bytes, installed.host_workspace_bytes);
        return bytes;
    }

    fn deinitRegions(self: *Pool) void {
        self.baked_region_literals.deinit(self.allocator);
        for (self.regions) |installed| self.allocator.free(installed.outputs);
        self.allocator.free(self.regions);
        self.allocator.free(self.region_by_node);
        self.allocator.free(self.region_runtime_last_use);
        if (self.region_owner) |*owner| owner.deinit();
    }

    fn selectBakedRegionLiterals(self: *Pool, graph: *const Graph, reachable: []const bool) !void {
        // Ordinary Metal partition execution skips these graph nodes. Private
        // decoder programs construct their views through a separate entrypoint.
        if (self.root_pool == null or !self.metal_frame_dispatch or self.region_execution_profile != .unknown or self.plan.transfers.len != 0) return;
        for (self.regions) |installed| for (installed.owner.literal_nodes) |node| {
            const slot = self.plan.slotForNode(node) orelse continue;
            if (slot.kind == .constant and !slot.roles.graph_output and !slot.roles.partition_output)
                try self.baked_region_literals.put(self.allocator, node, {});
        };
        if (self.baked_region_literals.count() == 0) return;
        // Keep the constant if any reachable consumer still needs a tensor,
        // including a metadata alias or an input to another region.
        for (graph.nodes.items, reachable, 0..) |node, active, index| {
            if (!active) continue;
            const installed = self.regionForNode(@intCast(index));
            for (node.getInputs()) |input| {
                if (installed) |region| {
                    if (std.mem.indexOfScalar(NodeId, region.owner.literal_nodes, input) != null) continue;
                }
                _ = self.baked_region_literals.remove(input);
            }
        }
        for (self.regions) |installed| {
            // Prepared callbacks may also declare provider operands that are
            // not direct inputs of any individual covered graph operation.
            for (installed.owner.input_nodes) |node| _ = self.baked_region_literals.remove(node);
            for (installed.owner.requirements.literals) |node| _ = self.baked_region_literals.remove(node);
        }
    }

    pub fn regionForNode(self: *const Pool, node: NodeId) ?*const @import("region_binding.zig").Installed {
        if (node >= self.region_by_node.len) return null;
        const index = self.region_by_node[node];
        if (index == std.math.maxInt(u32)) return null;
        return &self.regions[index];
    }
    pub fn regionAtEntry(self: *const Pool, node: NodeId) ?*const @import("region_binding.zig").Installed {
        const installed = self.regionForNode(node) orelse return null;
        return if (installed.owner.entry_node == node) installed else null;
    }

    pub fn regionExecutionFacts(self: *const Pool, owner: *const @import("region_route.zig").Owned, result: []route.Binding) !void {
        const selected = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        var installed = false;
        for (self.regions) |entry| if (entry.owner == owner) {
            installed = true;
            break;
        };
        if (!installed) return error.PreparedRegionOwnerChanged;
        try self.regionFacts(owner, selected.inputs.entries, result);
    }

    fn regionFacts(self: *const Pool, owner: *const @import("region_route.zig").Owned, runtime: []const route.InputBinding, result: []route.Binding) !void {
        if (owner.input_nodes.len != result.len) return error.PreparedRegionBindingChanged;
        const selected = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        for (owner.input_nodes, result) |node, *fact| fact.* = selected.binding(self, node, runtime);
    }
    fn matchesRegions(self: *const Pool, runtime: []const route.InputBinding) bool {
        if (self.region_owner) |*owner| if (!owner.matchesReadiness()) return false;
        const limits = @import("region_binding.zig");
        for (self.regions) |installed| {
            const owner = installed.owner;
            if (owner.input_nodes.len > limits.max_inputs or installed.outputs.len > limits.max_outputs) return false;
            var input_facts: [limits.max_inputs]route.Binding = undefined;
            var output_slots: [limits.max_outputs]route.OutputSlot = undefined;
            self.regionFacts(owner, runtime, input_facts[0..owner.input_nodes.len]) catch return false;
            for (installed.outputs, output_slots[0..installed.outputs.len]) |output, *slot| slot.* = output.slot;
            const backend = self.backends[installed.backend_index];
            if (!owner.matches(.{ .implementation = .{ .context = backend.ptr, .table = backend.vtable }, .policy_key = self.currentRegionPolicy(installed.backend_index) catch return false, .inputs = input_facts[0..owner.input_nodes.len], .outputs = output_slots[0..installed.outputs.len] })) return false;
        }
        return true;
    }
    fn validateRegions(self: *const Pool, runtime: []const route.InputBinding) !void {
        if (!self.matchesRegions(runtime)) return error.PreparedRegionBindingChanged;
        if (self.region_owner) |*owner| try owner.validateReadiness();
        const limits = @import("region_binding.zig");
        for (self.regions) |installed| {
            var input_facts: [limits.max_inputs]route.Binding = undefined;
            var output_slots: [limits.max_outputs]route.OutputSlot = undefined;
            try self.regionFacts(installed.owner, runtime, input_facts[0..installed.owner.input_nodes.len]);
            for (installed.outputs, output_slots[0..installed.outputs.len]) |output, *slot| slot.* = output.slot;
            const backend = self.backends[installed.backend_index];
            try installed.owner.validate(.{ .implementation = .{ .context = backend.ptr, .table = backend.vtable }, .policy_key = try self.currentRegionPolicy(installed.backend_index), .inputs = input_facts[0..installed.owner.input_nodes.len], .outputs = output_slots[0..installed.outputs.len] });
        }
    }

    fn rebindRegionKernelSlots(self: *Pool) !void {
        var auxiliaries = std.AutoHashMap(u64, buffers.AllocationId).init(self.allocator);
        defer auxiliaries.deinit();
        for (self.kernels, 0..) |*maybe, node| {
            const kernel = if (maybe.*) |*value| value else continue;
            kernel.output_allocation = (self.plan.slotForNode(@intCast(node)) orelse return error.InvalidPhysicalAllocation).allocation;
            for (&kernel.auxiliaries) |*maybe_auxiliary| {
                const auxiliary = if (maybe_auxiliary.*) |*value| value else continue;
                const count = auxiliary.requirement.shape.numElements() orelse return error.InvalidAuxiliaryRequirements;
                if (count <= 0) return error.InvalidAuxiliaryRequirements;
                const bytes = try std.math.mul(usize, @intCast(count), auxiliary.requirement.shape.dtype.byteSize());
                const key = @as(u64, kernel.output_allocation) << 32 | @backingInt(auxiliary.requirement.role);
                const entry = try auxiliaries.getOrPut(key);
                if (!entry.found_existing) entry.value_ptr.* = try self.plan.addAuxiliaryPlane(kernel.output_allocation, bytes);
                auxiliary.allocation = entry.value_ptr.*;
                try self.growAllocation(auxiliary.allocation, bytes);
            }
        }
        for (self.replay_outputs) |*output| {
            if (output.allocation == buffers.invalid_allocation) continue;
            output.allocation = (self.plan.slotForNode(output.node) orelse return error.InvalidPhysicalAllocation).allocation;
        }
    }

    fn prepareRegionsWithAuthority(self: *Pool, authority: ?@import("backend_operation.zig").Borrowed) !void {
        if (self.region_execution_profile == .unknown) {
            if (self.coverage_backend) |backend| if (backend.kind() == .metal and !self.metal_frame_dispatch) return;
            var ordinary = false;
            for (self.backends) |backend| if (backend.vtable.kernels) |functions| {
                ordinary = ordinary or (functions.accepts(backend.vtable) and functions.regionRoutesInOrdinaryFrame);
            };
            if (!ordinary) return;
        }
        const region_binding = @import("region_binding.zig");
        const preparation = @import("region_preparation.zig");
        const graph = self.coverage_graph orelse return;
        const reachable = self.coverage_reachable orelse return;
        var enabled = false;
        for (self.backends) |backend| if (backend.vtable.kernels) |functions| {
            enabled = enabled or (functions.accepts(backend.vtable) and functions.prepareRegionRoutes != null);
        };
        if (!enabled) return;
        const selected = if (self.selection) |*value| value else return;
        const facts = try self.allocator.alloc(route.Binding, graph.nodeCount());
        defer self.allocator.free(facts);
        for (facts, 0..) |*fact, node| fact.* = selected.binding(self, @intCast(node), selected.inputs.entries);
        var owned = (try preparation.select(.{ .allocator = self.allocator, .graph = graph, .reachable = reachable, .plan = &self.plan, .backends = self.backends, .node_facts = facts, .dispatch_requirements = (self.root_pool orelse self).metal_dispatch_requirements, .execution_profile = self.region_execution_profile })) orelse return;
        errdefer owned.deinit();
        if (owned.owners.len == 0) {
            // Keep cold readiness watches so legacy slot warming forces a new
            // selection. This installs no numerical region or coverage proof.
            self.region_owner = owned;
            return;
        }
        for (owned.owners) |owner| {
            if (self.region_execution_profile == .unknown and owner.requirements.requires_execution_profile) return error.RegionExecutionProfileChanged;
            if (owner.input_nodes.len > region_binding.max_inputs or owner.requirements.outputs.len > region_binding.max_outputs) return error.UnsupportedPreparedRegionBoundary;
        }
        var lifetimes = try @import("region_lifetimes.zig").createWithBindings(self.allocator, graph, reachable, &self.plan, owned.owners, facts);
        defer lifetimes.deinit();
        try @import("reachable_projection.zig").retireRegionInternals(self, owned.owners);
        try @import("region_recolor.zig").applyWithLastUse(&self.plan, lifetimes.first_use, lifetimes.input_last_use);
        try self.rebindRegionKernelSlots();
        const installed = try self.allocator.alloc(region_binding.Installed, owned.owners.len);
        errdefer self.allocator.free(installed);
        var initialized: usize = 0;
        errdefer for (installed[0..initialized]) |value| self.allocator.free(value.outputs);
        const region_by_node = try self.allocator.alloc(u32, graph.nodeCount());
        errdefer self.allocator.free(region_by_node);
        @memset(region_by_node, std.math.maxInt(u32));
        for (owned.owners, owned.backend_indices, 0..) |owner, backend_index, index| {
            if (!owner.requirements.validWorkspace()) return error.PreparedRegionWorkspaceMismatch;
            const outputs = try self.allocator.alloc(region_binding.Installed.Output, owner.requirements.outputs.len);
            errdefer self.allocator.free(outputs);
            for (owner.requirements.outputs, outputs, 0..) |output, *target, output_index| {
                const slot = self.plan.slotForNode(output.node) orelse return error.PreparedRegionOutputMismatch;
                if (!slot.desc.shape.eq(output.logical) or slot.allocation == buffers.invalid_allocation) return error.PreparedRegionOutputMismatch;
                if (output.bytes == 0 or output.logical.dtype != .f32 or output.alignment == 0 or !std.math.isPowerOfTwo(output.alignment)) return error.PreparedRegionOutputMismatch;
                var alias_index: ?usize = null;
                if (output.alias_of) |parent| {
                    for (owner.requirements.outputs[0..output_index], 0..) |prior, prior_index| if (prior.node == parent and prior.alias_of == null) {
                        alias_index = prior_index;
                        break;
                    };
                    const parent_index = alias_index orelse return error.PreparedRegionOutputMismatch;
                    const prior = outputs[parent_index];
                    const dense = @import("../graph/backend_contracts.zig").TensorStrides.dense(output.logical);
                    if (slot.kind != .view or graph.node(output.node).op != .reshape or !std.meta.eql(slot.desc.strides, dense) or slot.allocation != prior.slot.allocation or output.logical.numElements() != prior.slot.logical.numElements()) return error.UnsupportedPreparedRegionAlias;
                } else {
                    if (slot.kind != .allocation) return error.PreparedRegionOutputMismatch;
                    for (outputs[0..output_index]) |prior| if (prior.alias_index == null and prior.slot.allocation == slot.allocation) return error.OverlappingRegionOutputs;
                    try self.growAllocation(slot.allocation, output.bytes);
                }
                target.* = .{ .slot = .{ .allocation = slot.allocation, .node = output.node, .epoch = selected.epoch, .logical = output.logical, .writable_bytes = if (alias_index == null) output.bytes else 0 }, .alias_index = alias_index };
            }
            const workspace = @max(owner.requirements.dispatch_workspace.byte_size, owner.requirements.preparation_workspace.byte_size);
            const host = @max(owner.requirements.dispatch_workspace.host_byte_size, owner.requirements.preparation_workspace.host_byte_size);
            try self.reserveWorkspace(backend_index, .{ .byte_size = workspace, .host_byte_size = host, .alignment = @max(owner.requirements.dispatch_workspace.alignment, owner.requirements.preparation_workspace.alignment) }, @max(owner.requirements.host_alignment, owner.requirements.preparation_host_alignment));
            installed[index] = .{ .owner = owner, .key = owner.key, .backend_index = backend_index, .epoch = selected.epoch, .outputs = outputs, .workspace_allocation = self.workspace_allocations[backend_index], .workspace_bytes = workspace, .host_workspace_bytes = host };
            for (owner.covered_nodes) |node| region_by_node[node] = @intCast(index);
            for (owner.requirements.literals) |node| {
                const store = self.literal_store orelse return error.PreparedRegionLiteralUnavailable;
                if (node >= store.node_indices.len) return error.PreparedRegionLiteralUnavailable;
                const literal = store.node_indices[node];
                if (literal == ml.graph.null_node or !self.literalEnabled(literal)) return error.PreparedRegionLiteralUnavailable;
            }
            initialized += 1;
        }
        // Borrow the complete region boundary during the cold route refresh.
        // Its assigned outputs seed exact downstream layout facts; no ordinary
        // kernel owner is retained for an elided/region-covered operation.
        self.regions = installed;
        self.region_by_node = region_by_node;
        errdefer {
            self.regions = &.{};
            self.region_by_node = &.{};
        }
        try self.selectBakedRegionLiterals(graph, reachable);
        try selected.refreshWithAuthority(self, authority);
        for (installed) |value| {
            const owner = value.owner;
            var input_facts: [region_binding.max_inputs]route.Binding = undefined;
            var output_slots: [region_binding.max_outputs]route.OutputSlot = undefined;
            try self.regionFacts(owner, selected.inputs.entries, input_facts[0..owner.input_nodes.len]);
            for (value.outputs, output_slots[0..value.outputs.len]) |output, *slot| slot.* = output.slot;
            const backend = self.backends[value.backend_index];
            try owner.validate(.{ .implementation = .{ .context = backend.ptr, .table = backend.vtable }, .policy_key = try self.currentRegionPolicy(value.backend_index), .inputs = input_facts[0..owner.input_nodes.len], .outputs = output_slots[0..value.outputs.len] });
        }
        self.region_owner = owned;
        self.region_runtime_last_use = lifetimes.runtime_last_use;
        lifetimes.runtime_last_use = &.{};
        self.native_frame_dispatch = false;
        // Existing per-node captures do not encode a region's tuned dispatch.
        // Region capture needs its own qualified assigned-resource owner.
        self.replay_backend = null;
        self.replay_kernel_count = 0;
        self.replay_decision = .unsupported_graph;
        self.replay_blocker = null;
        for (self.regions) |region| if (region.owner.requirements.requires_cleanup_epoch) {
            self.requires_region_cleanup_epoch = true;
            break;
        };
        self.managed_terminal_eligible = self.managedTerminalPlanEligible(graph, reachable);
    }
    fn managedTerminalPlanEligible(self: *const Pool, graph: *const Graph, reachable: []const bool) bool {
        if (self.region_execution_profile != .synchronous or self.regions.len == 0 or self.backends.len != 1 or self.backends[0].kind() != .metal or self.replay_backend != null or self.transfers.len != 0 or reachable.len != graph.nodeCount()) return false;
        for (graph.nodes.items, 0..) |node, index| {
            if (!reachable[index] or node.op == .parameter) continue;
            const installed = self.regionForNode(@intCast(index)) orelse return false;
            if (installed.backend_index != 0) return false;
        }
        return true;
    }

    /// Called BEFORE fitting/admission. The warm FrameClaim must remain held until
    /// the returned Set has moved into that Frame or has released its pins. This
    /// call acquires no Pool lock while consulting provider readiness/slot owners.
    pub fn claimRegions(self: *Pool, allocator: std.mem.Allocator, warm: ?*const FrameClaim, runtime: []const route.InputBinding) !@import("region_claims.zig").Acquisition {
        const claims = @import("region_claims.zig");
        const limits = @import("region_binding.zig");
        if (self.regions.len == 0) return .no_regions;
        const selection = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        const identity = @intFromPtr(self);
        var pending: claims.Set = undefined;
        if (warm) |token| {
            const frame = token.frame orelse return error.PhysicalFrameClaimConsumed;
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            if (frame.pool != self or !frame.claimed or !frame.in_use or frame.claim_nonce != token.nonce) return error.InvalidPhysicalFrameClaim;
            pending = try claims.Set.borrowed(identity, selection.epoch, frame.region_claims);
        } else pending = try claims.Set.create(allocator, identity, selection.epoch, self.regions.len);
        errdefer pending.releaseUnsubmitted();
        // Cache dependencies decide whether to select again; after successful pin
        // acquisition, a subsequent eviction request does not revoke these pins.
        if (self.region_owner) |*owner| if (!owner.matchesReadiness()) {
            pending.releaseUnsubmitted();
            return .reprepare;
        };
        for (self.regions, 0..) |installed, index| {
            var facts: [limits.max_inputs]route.Binding = undefined;
            var slots: [limits.max_outputs]route.OutputSlot = undefined;
            try self.regionFacts(installed.owner, runtime, facts[0..installed.owner.input_nodes.len]);
            for (installed.outputs, slots[0..installed.outputs.len]) |output, *slot| slot.* = output.slot;
            const backend = self.backends[installed.backend_index];
            const validation: @import("region_route.zig").Validate = .{
                .implementation = .{ .context = backend.ptr, .table = backend.vtable },
                .policy_key = try self.currentRegionPolicy(installed.backend_index),
                .inputs = facts[0..installed.owner.input_nodes.len],
                .outputs = slots[0..installed.outputs.len],
            };
            pending.claims[index] = try installed.owner.claimBeforeAdmission(.{ .allocator = allocator, .validation = validation });
            if (installed.owner.requirements.payload_claim_required and pending.claims[index] == null) {
                pending.releaseUnsubmitted();
                return .reprepare;
            }
        }
        if (warm) |token| {
            const frame = token.frame orelse return error.PhysicalFrameClaimConsumed;
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            if (frame.pool != self or !frame.claimed or !frame.in_use or frame.claim_nonce != token.nonce) return error.InvalidPhysicalFrameClaim;
        }
        return .{ .ready = pending };
    }

    /// Executing an admitted invocation uses its already-pinned payload authority,
    /// never a mutable cache-readiness epoch. Cache lookups still check readiness.
    fn validateClaimedRegions(self: *const Pool, runtime: []const route.InputBinding, pending: *const @import("region_claims.zig").Set) !void {
        const limits = @import("region_binding.zig");
        const selection = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        if (pending.closed or pending.owner_identity != @intFromPtr(self) or pending.epoch != selection.epoch or pending.claims.len != self.regions.len) return error.InvalidPreparedRegionClaim;
        for (self.regions, pending.claims) |installed, *maybe| {
            var facts: [limits.max_inputs]route.Binding = undefined;
            var slots: [limits.max_outputs]route.OutputSlot = undefined;
            try self.regionFacts(installed.owner, runtime, facts[0..installed.owner.input_nodes.len]);
            for (installed.outputs, slots[0..installed.outputs.len]) |output, *slot| slot.* = output.slot;
            const backend = self.backends[installed.backend_index];
            if (installed.owner.requirements.payload_claim_required and maybe.* == null) return error.PreparedRegionClaimRequired;
            try installed.owner.validate(.{
                .implementation = .{ .context = backend.ptr, .table = backend.vtable },
                .policy_key = try self.currentRegionPolicy(installed.backend_index),
                .inputs = facts[0..installed.owner.input_nodes.len],
                .outputs = slots[0..installed.outputs.len],
                .payload_claim = if (maybe.*) |*claim| claim else null,
            });
        }
    }

    pub fn validateRoutesWithClaims(self: *const Pool, inputs: []const route.InputBinding, pending: ?*const @import("region_claims.zig").Set) !void {
        const selected = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        try selected.validate(self, inputs);
        if (pending) |claims| return self.validateClaimedRegions(inputs, claims);
        if (self.regions.len != 0) return error.PreparedRegionClaimRequired;
        // No selected numerical owner exists. Readiness changes after quota cannot
        // change this invocation into a newly selected region.
    }

    /// Exact admitted handoff. Legacy acquisition is forbidden for variants with
    /// selected regions: it cannot silently omit the pre-admission payload pins.
    pub fn acquirePreparedWithRegionsAndOperation(self: *Pool, capability: ?admission.Capability, warm: ?*FrameClaim, pending: ?*@import("region_claims.zig").Set, graph: *const Graph, operation: ?@import("backend_operation.zig").Borrowed) !?*Frame {
        const terminal: ?TerminalBinding = if (operation) |token| .{ .graph = graph, .operation = token } else null;
        if (self.regions.len == 0) {
            if (pending != null) return error.InvalidPreparedRegionClaim;
            return self.acquirePrepared(capability, warm);
        }
        // consume() may drop the warm token's last route-owner reference on an
        // error. Keep this Pool and Frame alive through wrapper cleanup afterward.
        const route_lifetime = if (self.route_owner) |owner| owner.retain() else null;
        defer if (route_lifetime) |owner| owner.release();
        const claims = pending orelse return error.PreparedRegionClaimRequired;
        const selection = if (self.selection) |*value| value else return error.MissingPreparedKernelRoute;
        if (claims.closed or claims.owner_identity != @intFromPtr(self) or claims.epoch != selection.epoch or claims.claims.len != self.regions.len) return error.InvalidPreparedRegionClaim;
        if (warm) |token| {
            const frame = token.frame orelse return error.PhysicalFrameClaimConsumed;
            const cap = capability orelse return error.InvalidPhysicalFrameClaim;
            if (!token.identity.eql(cap.identity)) return error.PhysicalStorageAdmissionMismatch;
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            const exact_claim = frame.pool == self and frame.claimed and frame.in_use and frame.claim_nonce == token.nonce;
            self.mutex.unlock();
            if (!exact_claim) return error.InvalidPhysicalFrameClaim;
            // Warm claim is still exclusive and unconsumed. Capture refusal
            // rolls back through its original owner before any claims move,
            // admission adoption, backend hook, or retired-bank transition.
            try frame.receiveTerminalBinding(terminal);
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            if (frame.pool != self or !frame.claimed or !frame.in_use or frame.claim_nonce != token.nonce) {
                self.mutex.unlock();
                return error.InvalidPhysicalFrameClaim;
            }
            const metadata = claims.moveToFrame(@intFromPtr(self), selection.epoch, frame.region_claims) catch |err| {
                self.mutex.unlock();
                return err;
            };
            self.mutex.unlock();
            if (metadata) |retired| retired.deinit();
            // Source storage cannot be exposed for reuse if prepareAcquired fails:
            // reusableCredit rejects still-held claims even before this catch.
            return token.consume(self, capability) catch |err| {
                @import("antfly_platform").sync.lockYielding(&self.mutex);
                frame.retired = true;
                self.mutex.unlock();
                try frame.releaseRegionClaimsChecked();
                return err;
            };
        }
        const frame = (try self.acquireWithAdmissionForOperation(capability, terminal)) orelse return error.PreparedRegionStorageUnavailable;
        errdefer {
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            frame.retired = true;
            self.mutex.unlock();
            _ = frame.finish() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        const metadata = claims.moveToFrame(@intFromPtr(self), selection.epoch, frame.region_claims) catch |err| {
            self.mutex.unlock();
            return err;
        };
        self.mutex.unlock();
        if (metadata) |retired| retired.deinit();
        return frame;
    }

    fn growAllocation(self: *Pool, id: buffers.AllocationId, bytes: usize) !void {
        if (id == buffers.invalid_allocation or id >= self.plan.allocations.len) return error.InvalidPhysicalAllocation;
        const rounded = try std.math.add(usize, bytes, 3);
        self.plan.allocations[id].byte_size = @max(self.plan.allocations[id].byte_size, rounded / 4 * 4);
    }

    /// All selected operation and region schedules use the same sequential
    /// per-backend scratch bank. Their declared probe/preparation phases have
    /// already been validated before taking the maximum; sharing changes no
    /// physical allocation ID, payload lifetime, or provider dispatch policy.
    fn reserveWorkspace(self: *Pool, backend_index: usize, required: kernels.WorkspaceRequirement, host_alignment: u32) !void {
        try validateAlignment(required.alignment);
        try validateAlignment(host_alignment);
        if (required.byte_size % @sizeOf(f32) != 0) return error.InvalidWorkspaceSize;
        if (required.byte_size != 0) {
            const id = &self.workspace_allocations[backend_index];
            const backend = self.backends[backend_index];
            try validateDeviceWorkspaceAlignment(backend, required.alignment);
            if (id.* == buffers.invalid_allocation) {
                id.* = try self.plan.addWorkspace(backend.kind(), required.byte_size, required.alignment);
            } else {
                try self.growAllocation(id.*, required.byte_size);
                const bank = &self.plan.allocations[id.*];
                bank.alignment = @max(bank.alignment, required.alignment);
            }
        }
        if (required.host_byte_size != 0) {
            const alignment = std.mem.Alignment.fromByteUnits(host_alignment);
            if (@backingInt(alignment) > @backingInt(self.host_alignment)) self.host_alignment = alignment;
            if (self.host_workspace_allocation == buffers.invalid_allocation) {
                self.host_workspace_allocation = try self.plan.addHostWorkspace(required.host_byte_size);
            } else try self.growAllocation(self.host_workspace_allocation, required.host_byte_size);
        }
    }

    fn validateAlignment(value: u32) !void {
        if (value == 0 or !std.math.isPowerOfTwo(value)) return error.InvalidPreparedKernelAlignment;
    }

    fn validateDeviceWorkspaceAlignment(backend: ops.ComputeBackend, required: u32) !void {
        // A legacy F32 allocator promises the alignment of the view type.
        // Greater alignment must come from the exact provider's base policy.
        const guaranteed = @max(@alignOf(f32), try storage.minimumAlignment(backend));
        if (required > guaranteed) return error.UnsupportedPhysicalWorkspaceAlignment;
    }

    fn applyRouteRequirements(self: *Pool) !bool {
        var capture_supported = true;
        for (self.regions) |installed| capture_supported = capture_supported and installed.owner.requirements.capture == .supported;
        const selected = if (self.selection) |*value| value else return capture_supported;
        for (self.metadata_aliases, 0..) |alias, index| {
            if (alias.kind != .contiguous_slice or self.regionForNode(alias.node) != null) continue;
            const slot = self.plan.slotForNode(alias.node) orelse continue;
            if (slot.backend != .cuda) continue;
            if (self.coverage_reachable) |reachable| if (!reachable[alias.node]) continue;
            if (index >= selected.alias_enabled.len or !selected.alias_enabled[index]) {
                capture_supported = false;
                self.replay_backend = null;
                self.replay_decision = .unsupported_representation;
            }
        }
        // Existing independently qualified compatibility routes retain their
        // original storage. Selected exact routes replace their own scratch,
        // never silently selecting a new profile after admission.
        for (selected.routes, 0..) |maybe, node| {
            const owned = maybe orelse continue;
            if (self.regionForNode(@intCast(node)) != null) continue;
            const required = owned.requirements;
            const kernel = &self.kernels[node].?;
            const kind = self.backends[kernel.backend_index].kind();
            try validateAlignment(required.primary_alignment);
            try validateAlignment(required.host_alignment);
            try validateAlignment(required.probe_host_alignment);
            try validateAlignment(required.workspace.alignment);
            try validateAlignment(required.probe_workspace.alignment);
            if (kind == .native and required.primary_alignment > @alignOf(u64)) return error.UnsupportedPhysicalWorkspaceAlignment;
            try self.growAllocation(kernel.output_allocation, required.primary_bytes);
            const workspace_bytes = @max(required.workspace.byte_size, required.probe_workspace.byte_size);
            if (workspace_bytes % 4 != 0) return error.InvalidWorkspaceSize;
            kernel.workspace_bytes = workspace_bytes;
            kernel.host_workspace_bytes = @max(required.workspace.host_byte_size, required.probe_workspace.host_byte_size);
            try self.reserveWorkspace(kernel.backend_index, .{ .byte_size = workspace_bytes, .host_byte_size = kernel.host_workspace_bytes, .alignment = @max(required.workspace.alignment, required.probe_workspace.alignment) }, @max(required.host_alignment, required.probe_host_alignment));
            // Reuse existing role slots only for the same primary allocation.
            // The shared primary lifetime already governs alias protection.
            var auxiliaries: [kernels.max_auxiliaries]?AuxiliaryPlan = @splat(null);
            var roles: u32 = 0;
            if (required.auxiliaries.count > kernels.max_auxiliaries) return error.InvalidAuxiliaryRequirements;
            for (required.auxiliaries.items(), 0..) |auxiliary, index| {
                const bit: u32 = @as(u32, 1) << @intCast(@backingInt(auxiliary.role));
                if (roles & bit != 0) return error.InvalidAuxiliaryRequirements;
                roles |= bit;
                const elements = auxiliary.shape.numElements() orelse return error.InvalidAuxiliaryRequirements;
                if (elements <= 0) return error.InvalidAuxiliaryRequirements;
                const bytes = try std.math.mul(usize, @intCast(elements), auxiliary.shape.dtype.byteSize());
                var allocation: ?buffers.AllocationId = null;
                for (self.kernels) |peer| if (peer) |other| {
                    if (other.output_allocation != kernel.output_allocation) continue;
                    for (other.auxiliaries) |plane| if (plane) |value| {
                        if (value.requirement.role == auxiliary.role) allocation = value.allocation;
                    };
                };
                const id = allocation orelse try self.plan.addAuxiliaryPlane(kernel.output_allocation, bytes);
                try self.growAllocation(id, bytes);
                auxiliaries[index] = .{ .requirement = auxiliary, .allocation = id };
            }
            kernel.auxiliaries = auxiliaries;
            if (required.capture != .supported) {
                if (@import("antfly_platform").env.getenvBool("ANTFLY_GRAPH_PARTITION_REPORT")) {
                    std.debug.print("graph-partition-report CUDA replay rejects route node={d} op={s} profile={x}\n", .{ node, @tagName(kernel.descriptor.operation), required.profile });
                }
                capture_supported = false;
                self.replay_backend = null;
                self.replay_decision = .unsupported_representation;
            }
        }
        return capture_supported;
    }

    pub fn literalEnabled(self: *const Pool, index: usize) bool {
        const store = self.literal_store orelse return false;
        if (index >= store.literals.len) return false;
        if (self.selection) |*selected| return selected.literal_enabled[index];
        return store.backends[store.literals[index].backend_index].kind() == .native;
    }

    pub fn claimWarm(self: *Pool, identity: admission.Identity) !?FrameClaim {
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        for (self.frames.items) |frame| {
            var requirement = self.storage_requirement;
            const credit = (try frame.reusableCredit(identity, if (requirement) |*value| value else null)) orelse continue;
            frame.claim_nonce = std.math.add(u64, frame.claim_nonce, 1) catch {
                frame.retired = true;
                continue;
            };
            frame.in_use = true;
            frame.claimed = true;
            return .{ .frame = frame, .identity = identity, .credit = credit, .requirement = requirement, .nonce = frame.claim_nonce, .route_owner = if (self.route_owner) |owner| owner.retain() else null };
        }
        return null;
    }

    /// Cold pressure cleanup. Keep a listed owner marked busy while checking
    /// completion outside the mutex; on failure its storage and quota remain.
    pub fn reclaimRetiredFrames(self: *Pool) !bool {
        return self.reclaimRetiredFramesWithCleanup(.{});
    }
    pub fn reclaimRetiredFramesWithCleanup(self: *Pool, cleanup: @import("cleanup_context.zig").Context) !bool {
        var reclaimed = false;
        while (true) {
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            var candidate: ?*Frame = null;
            for (self.frames.items) |frame| if (!frame.in_use and frame.retired and !frame.claimed and frame.owner_pin == null) {
                frame.in_use = true;
                candidate = frame;
                break;
            };
            self.mutex.unlock();
            const frame = candidate orelse return reclaimed;
            frame.waitForRetirementChecked() catch |err| {
                @import("antfly_platform").sync.lockYielding(&self.mutex);
                frame.in_use = false;
                self.mutex.unlock();
                return err;
            };
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            var found = false;
            for (self.frames.items, 0..) |entry, index| if (entry == frame) {
                _ = self.frames.orderedRemove(index);
                found = true;
                break;
            };
            self.mutex.unlock();
            std.debug.assert(found);
            // All queue uses are complete. Captures release only their own
            // pins; externally published output Leases remain independent.
            frame.deinitAfterWaitWithCleanup(cleanup);
            reclaimed = true;
        }
    }

    /// Private decoder regions pin their complete payload during selection.
    /// No borrowed dispatch claim or mutable vendor setup survives admission.
    pub fn acquirePrivateDecoderFrame(self: *Pool, capability: ?admission.Capability, operation: ?@import("backend_operation.zig").Borrowed) !?*Frame {
        if (!self.private_decoder_program or self.payload_coverage != .complete) return error.UnsupportedDenseSchedule;
        if (self.regions.len == 0) return self.acquirePrepared(capability, null);
        const graph = self.coverage_graph orelse return error.UnsupportedDenseSchedule;
        const backend = self.coverage_backend orelse return error.UnsupportedDenseSchedule;
        const token = operation orelse return error.RegionExecutionProfileChanged;
        try token.validate(.{ .implementation = .{ .context = backend.ptr, .table = backend.vtable }, .program = graph, .mode = .managed });
        for (self.regions) |installed| {
            const owner = installed.owner;
            if (owner.requirements.payload_claim_required or owner.vtable.claim_before_admission != null or owner.vtable.prepare_assigned != null) return error.UnsupportedDenseSchedule;
        }
        return self.acquireWithAdmissionForOperation(capability, .{ .graph = graph, .operation = token });
    }

    pub fn acquirePrepared(self: *Pool, capability: ?admission.Capability, claim: ?*FrameClaim) !?*Frame {
        if (self.regions.len != 0) return error.PreparedRegionClaimRequired;
        if (claim) |prepared| return try prepared.consume(self, capability);
        return self.acquireWithAdmission(capability);
    }

    /// Caller reserved the frame and its route pin under mutex. Completion,
    /// admission and driver callbacks run only after that mutex is released.
    fn prepareAcquired(self: *Pool, frame: *Frame, capability: ?admission.Capability) !*Frame {
        return self.prepareAcquiredForOperation(frame, capability, null, false);
    }
    fn prepareAcquiredForOperation(self: *Pool, frame: *Frame, capability: ?admission.Capability, terminal: ?TerminalBinding, receive: bool) !*Frame {
        if (capability) |cap| if (cap.services.takeBacking != null) self.prepared_backings.store(true, .release);
        std.debug.assert(frame.in_use and !frame.claimed);
        errdefer {
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            frame.storage_admission = null;
            const owner = frame.owner_pin;
            frame.owner_pin = null;
            frame.in_use = false;
            self.mutex.unlock();
            if (owner) |value| value.release();
        }
        if (receive) try frame.receiveTerminalBinding(terminal);
        // A prior failed SDK attachment owns cleanup custody only. Even a
        // raw/claimed fast path must not receive that quarantined bank.
        for (frame.storages) |maybe| if (maybe) |lease| if (lease.isQuarantined())
            return error.PhysicalStorageAdmissionQuarantined;
        frame.storage_admission = capability;
        frame.storage_admission_failed = false;
        for (frame.completions) |completion| if (completion) |value| value.beforeReuse() catch |err| {
            frame.retired = true;
            return err;
        };
        if (capability) |cap| try frame.adoptAdmission(cap);
        frame.stats = .{ .replay_decision = self.replay_decision, .replay_blocker = self.replay_blocker };
        return frame;
    }

    pub fn acquire(self: *Pool) !?*Frame {
        return self.acquireWithAdmission(null);
    }
    pub fn acquireWithAdmission(self: *Pool, capability: ?admission.Capability) !?*Frame {
        return self.acquireWithAdmissionForOperation(capability, null);
    }
    fn acquireWithAdmissionForOperation(self: *Pool, capability: ?admission.Capability, terminal: ?TerminalBinding) !?*Frame {
        if (capability) |cap| if (cap.services.takeBacking != null) self.prepared_backings.store(true, .release);
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        for (self.frames.items) |frame| {
            const credit = frame.reusableCredit(null, null) catch |err| {
                self.mutex.unlock();
                return err;
            };
            if (credit == null) continue;
            frame.in_use = true;
            std.debug.assert(frame.owner_pin == null);
            frame.owner_pin = if (self.route_owner) |owner| owner.retain() else null;
            self.mutex.unlock();
            return try self.prepareAcquiredForOperation(frame, capability, terminal, true);
        }
        const full = self.frames.items.len >= self.max_frames or self.pending_frames >= self.max_frames - self.frames.items.len;
        if (full and self.route_owner == null) {
            self.mutex.unlock();
            return null;
        }
        var owner = if (self.route_owner) |value| value.retain() else null;
        if (!full) self.pending_frames += 1;
        self.mutex.unlock();
        defer if (owner) |value| value.release();
        const frame = Frame.createWithAdmissionForOperation(self, capability, terminal) catch |err| {
            if (!full) {
                @import("antfly_platform").sync.lockYielding(&self.mutex);
                self.pending_frames -= 1;
                self.mutex.unlock();
            }
            return err;
        };
        if (full) {
            // Cache size is not a concurrency/admission limit. The transient
            // owns its full cold admission and leaves cached slots unchanged.
            frame.transient = true;
            frame.replay_disabled = .busy_frame;
            frame.stats.replay_decision = .busy_frame;
            frame.owner_pin = owner;
            owner = null;
            return frame;
        }
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        self.pending_frames -= 1;
        self.frames.append(self.allocator, frame) catch |err| {
            self.mutex.unlock();
            frame.deinitWithCleanup(.{ .boundary = if (capability) |cap| cap.constructionEpoch() else null });
            return err;
        };
        frame.owner_pin = owner;
        owner = null;
        self.mutex.unlock();
        return frame;
    }
};

pub const Frame = struct {
    const ProgramResources = struct {
        workspace: ?CT = null,
        auxiliaries: [kernels.max_auxiliaries]kernels.AuxiliaryBinding = undefined,
        auxiliary_count: usize = 0,
    };
    const NativeCall = struct {
        program: @import("../ops/native_compute.zig").NativeCompute.PreparedProgramCall,
        inputs: [3]NodeId,
        count: u8,
        output_allocation: buffers.AllocationId,
    };
    pool: *Pool,
    /// Private complete Native program metadata, built cold at final address.
    /// These headers never escape; physical allocation roots remain Leases.
    native_program_views: []?CT = &.{},
    native_program_calls: []NativeCall = &.{},
    native_program_call_indices: []u32 = &.{},
    native_program_call_count: usize = 0,
    native_program_view_pins: []usize = &.{},
    native_program_storage_sealed: bool = false,
    /// Device scratch/auxiliary headers are materialized once during cold
    /// preparation, never by an entered numerical program.
    program_resources: []ProgramResources = &.{},
    program_regions: []?@import("region_binding.zig").Bound = &.{},
    program_completion_pending: bool = false,
    prepared_program: bool = false,

    owner_pin: ?*prepared_routes.PreparedRoutes = null,
    transient: bool = false,
    assigned: []?route.Assigned = &.{},
    region_claims: []?@import("region_route.zig").PayloadClaim = &.{},
    region_started: []bool = &.{},
    region_assigned: []?@import("region_route.zig").AssignedResources = &.{},
    storage_admission: ?admission.Capability = null,
    storage_admission_failed: bool = false,
    host_workspace_admission: ?*admission.Reservation = null,
    host_workspace_retirement_owner: ?*@import("backing_retirement.zig").BackingOwner = null,
    storages: []?*storage.Lease,
    completions: []?storage.Completion,
    host_workspace: []u8 = &.{},
    host_workspace_allocator: ?std.mem.Allocator = null,
    host_workspace_fresh: bool = true,
    collect_storage_stats: bool = false,
    in_use: bool = true,
    claimed: bool = false,
    claim_nonce: u64 = 0,
    retired: bool = false,
    managed_terminal_evidence: @import("backend_operation.zig").TerminalEvidence = .{},
    managed_metal_drained: bool = false,
    stats: Stats = .{},
    scope_backends: usize = 0,
    scope_cleanup: @import("cleanup_context.zig").Context = .{},
    replay: ?storage.Replay = null,
    replay_ready: bool = false,
    capture_pins: []bool = &.{},
    replay_disabled: ?ReplayDecision = null,
    replay_failure: ?[]const u8 = null,
    warmed: bool = false,
    bound_inputs: []interpreter.RuntimeInput = &.{},
    binding_states: []ReplayBindingState = &.{},
    bound_input_count: usize = 0,
    host_input_resources: []?HostInputStorage = &.{},
    host_bound_inputs: []interpreter.RuntimeInput = &.{},
    bound_host_input_count: usize = 0,
    host_input_generation: u64 = 0,
    device_bound_inputs: []interpreter.RuntimeInput = &.{},
    metal_device_sources: []CT = &.{},
    metal_device_copy_pending: bool = false,
    bound_device_input_count: usize = 0,

    fn create(pool: *Pool) !*Frame {
        return createWithAdmission(pool, null);
    }
    fn createWithAdmission(pool: *Pool, capability: ?admission.Capability) !*Frame {
        return createWithAdmissionForOperation(pool, capability, null);
    }
    fn createWithAdmissionForOperation(pool: *Pool, capability: ?admission.Capability, terminal: ?TerminalBinding) !*Frame {
        const leases = try pool.allocator.alloc(?*storage.Lease, pool.plan.allocations.len);
        errdefer pool.allocator.free(leases);
        @memset(leases, null);
        const completions = try pool.allocator.alloc(?storage.Completion, pool.backends.len);
        errdefer pool.allocator.free(completions);
        @memset(completions, null);
        const host_resources = try pool.allocator.alloc(?HostInputStorage, pool.host_input_plans.len);
        errdefer pool.allocator.free(host_resources);
        @memset(host_resources, null);
        const host_inputs = try pool.allocator.alloc(interpreter.RuntimeInput, pool.host_input_plans.len);
        errdefer pool.allocator.free(host_inputs);
        const device_inputs = try pool.allocator.alloc(interpreter.RuntimeInput, pool.device_input_plans.len);
        errdefer pool.allocator.free(device_inputs);
        const metal_device_sources = try pool.allocator.alloc(CT, if (pool.metal_frame_dispatch) pool.device_input_plans.len else 0);
        errdefer pool.allocator.free(metal_device_sources);
        const bound_inputs = try pool.allocator.alloc(interpreter.RuntimeInput, pool.replay_inputs.len);
        errdefer pool.allocator.free(bound_inputs);
        const binding_states = try pool.allocator.alloc(ReplayBindingState, pool.replay_inputs.len);
        errdefer pool.allocator.free(binding_states);
        @memset(binding_states, .{});
        const capture_pins = try pool.allocator.alloc(bool, if (pool.replay_backend != null) leases.len else 0);
        errdefer pool.allocator.free(capture_pins);
        @memset(capture_pins, false);
        const host_bytes: usize = if (pool.host_workspace_allocation == buffers.invalid_allocation) 0 else @intCast(pool.plan.allocations[pool.host_workspace_allocation].byte_size);
        const host_binding = if (capability) |cap| try reserveHost(pool, cap, host_bytes) else admission.Binding{};
        errdefer host_binding.rollback(pool.allocator);
        const host_workspace_allocator = pool.host_workspace_allocator orelse pool.allocator;
        const host_workspace: []u8 = if (host_bytes == 0) &.{} else (host_workspace_allocator.rawAlloc(host_bytes, pool.host_alignment, @returnAddress()) orelse return error.OutOfMemory)[0..host_bytes];
        errdefer if (host_bytes != 0) host_workspace_allocator.rawFree(host_workspace, pool.host_alignment, @returnAddress());
        const assigned = try pool.allocator.alloc(?route.Assigned, if (pool.selection != null) pool.kernels.len else 0);
        errdefer pool.allocator.free(assigned);
        @memset(assigned, null);
        const region_claims = try pool.allocator.alloc(?@import("region_route.zig").PayloadClaim, pool.regions.len);
        errdefer pool.allocator.free(region_claims);
        @memset(region_claims, null);
        const region_started = try pool.allocator.alloc(bool, pool.regions.len);
        errdefer pool.allocator.free(region_started);
        @memset(region_started, false);
        const region_assigned = try pool.allocator.alloc(?@import("region_route.zig").AssignedResources, pool.regions.len);
        errdefer pool.allocator.free(region_assigned);
        @memset(region_assigned, null);
        const self = try pool.allocator.create(Frame);
        errdefer pool.allocator.destroy(self);
        self.* = .{ .region_claims = region_claims, .region_started = region_started, .region_assigned = region_assigned, .host_input_resources = host_resources, .host_bound_inputs = host_inputs, .device_bound_inputs = device_inputs, .metal_device_sources = metal_device_sources, .assigned = assigned, .storage_admission = capability, .host_workspace_admission = host_binding.reservation, .host_workspace_retirement_owner = if (host_binding.backing) |value| value.owner else null, .host_workspace = host_workspace, .host_workspace_allocator = host_workspace_allocator, .capture_pins = capture_pins, .pool = pool, .storages = leases, .completions = completions, .bound_inputs = bound_inputs, .binding_states = binding_states, .stats = .{ .replay_decision = pool.replay_decision, .replay_blocker = pool.replay_blocker } };
        // This is the first stable Frame address. Register before publication,
        // claim transfer or any later adoption/assigned-resource callback.
        errdefer self.managed_terminal_evidence.deinit();
        try self.receiveTerminalBinding(terminal);
        if (host_bytes != 0) {
            if (pool.accounting) |ledger| ledger.allocated(.host_workspace, host_bytes, host_bytes);
            self.stats.allocations += 1;
            self.stats.allocated_bytes += host_bytes;
        }
        return self;
    }
    fn managedTerminalReadyForReuse(self: *const Frame) bool {
        // Only this immutable cold-installed family can contain a receiver.
        // Unrelated Native/CUDA paths do not touch any new mutex/atomic.
        if (!self.pool.managed_terminal_eligible) return true;
        const node = @constCast(&self.managed_terminal_evidence);
        node.lock();
        defer node.mutex.unlock();
        if (node.context != null or node.detach != null or node.next != null) return false;
        // Fresh or explicitly cleared/unattested nodes keep the original
        // completion/claim/reference contract below; no new proof is inferred.
        if (node.implementation == null and node.nonce == 0 and !node.terminal) return true;
        if (!node.terminal or node.nonce == 0 or self.pool.backends.len != 1) return false;
        const source = node.implementation orelse return false;
        const backend = self.pool.backends[0];
        return source.context == backend.ptr and source.table == @as(*const anyopaque, @ptrCast(backend.vtable));
    }

    fn reusableCredit(self: *const Frame, identity: ?admission.Identity, requirement: ?*@import("../runtime/tier/memory.zig").AdmissionAmounts) !?@import("../runtime/tier/memory.zig").AdmissionAmounts {
        if (self.in_use or self.retired) return null;
        if (!self.managedTerminalReadyForReuse()) return null;
        for (self.region_claims) |maybe| if (maybe) |claim| if (claim.held) return null;
        if (self.native_program_views.len != 0) {
            for (self.native_program_views, 0..) |maybe, node| if (maybe) |value| {
                const slot = self.pool.plan.slotForNode(@intCast(node)) orelse return null;
                if (self.pool.plan.allocations[slot.allocation].kind == .constant_binding) continue;
                const backend = &self.pool.backends[0];
                const functions = backend.vtable.kernels orelse return null;
                const exclusive = functions.hostInputViewExclusive orelse return null;
                if (!functions.accepts(backend.vtable) or !exclusive(backend.ptr, value)) return null;
            };
        }
        var credit = @import("../runtime/tier/memory.zig").AdmissionAmounts{};
        if (identity) |expected| if (self.host_workspace_admission) |reserved| {
            if (!reserved.identity.eql(expected)) return null;
            credit.host_scratch_bytes = hostOwnedAmounts(reserved, self.host_workspace_retirement_owner, self.host_workspace.len).host_scratch_bytes;
        };
        for (self.storages, 0..) |maybe, id| if (maybe) |lease| {
            if (lease.isQuarantined()) return null;
            const shared_literal = self.pool.plan.allocations[id].kind == .constant_binding;
            if (!shared_literal) {
                const capture_pin: usize = if (self.replay_ready) @intFromBool(self.capture_pins[id]) else 0;
                var private_pins: usize = 0;
                for (self.pool.host_input_plans, self.host_input_resources) |input, resource| {
                    if (input.allocation != id or resource == null or resource.?.private_view == null) continue;
                    const backend = self.pool.backends[input.backend_index];
                    const functions = backend.vtable.kernels orelse return null;
                    const exclusive = functions.hostInputViewExclusive orelse return null;
                    if (!functions.accepts(backend.vtable) or !exclusive(backend.ptr, resource.?.private_view.?)) return null;
                    private_pins += 1;
                }
                const program_pins = if (id < self.native_program_view_pins.len) self.native_program_view_pins[id] else 0;
                if (lease.references.load(.acquire) != 1 + capture_pin + private_pins + program_pins) return null;
            }
            if (identity) |expected| {
                const retained = lease.backing_byte_size orelse lease.byte_size;
                const bound = if (requirement != null) blk: {
                    if (id >= self.pool.storage_requirement_bounds.len) return error.InvalidPhysicalAllocation;
                    break :blk self.pool.storage_requirement_bounds[id];
                } else null;
                if (requirement) |refined| {
                    if (!shared_literal and bound.? != 0) {
                        const domain = if (lease.backend.kind() == .native) &refined.host_scratch_bytes else &refined.backend_scratch_bytes;
                        if (domain.* < bound.?) return error.InvalidPhysicalStorageReservation;
                        domain.* = try std.math.add(usize, domain.* - bound.?, retained);
                    }
                }
                if (lease.admission) |reserved| {
                    if (!reserved.identity.eql(expected)) return null;
                    // Shared literal ownership cannot be lent by an exclusive frame.
                    if (shared_literal or bound == 0) continue;
                    const owned = reserved.amountsForBytes(@min(retained, lease.admittedBytes()));
                    credit.host_scratch_bytes = try std.math.add(usize, credit.host_scratch_bytes, owned.host_scratch_bytes);
                    credit.backend_scratch_bytes = try std.math.add(usize, credit.backend_scratch_bytes, owned.backend_scratch_bytes);
                }
            }
        };
        if (identity) |expected| for (self.host_input_resources) |maybe| if (maybe) |resource| if (resource.admission) |reserved| {
            if (!reserved.identity.eql(expected)) return null;
            credit.host_scratch_bytes = try std.math.add(usize, credit.host_scratch_bytes, hostOwnedAmounts(reserved, resource.retirement_owner, resource.resource.requirements.host_bytes).host_scratch_bytes);
        };
        return credit;
    }

    fn reserveHost(pool: *Pool, capability: admission.Capability, bytes: usize) !admission.Binding {
        if (bytes == 0) return .{};
        return capability.reserveOwned(pool.allocator, .native, .host_workspace, bytes);
    }
    fn hostOwnedAmounts(reserved: *const admission.Reservation, owner: ?*const @import("backing_retirement.zig").BackingOwner, actual_bytes: usize) @import("../runtime/tier/memory.zig").AdmissionAmounts {
        if (owner) |value| return value.charge.storageAmountsForBytes(@min(actual_bytes, value.admittedBytes()));
        return reserved.amountsForBytes(@min(actual_bytes, reserved.reservedBytes()));
    }
    fn adoptAdmission(self: *Frame, capability: admission.Capability) !void {
        if (self.host_workspace_admission) |existing| {
            if (!existing.identity.eql(capability.identity)) return error.PhysicalStorageAdmissionMismatch;
        } else {
            const binding = try reserveHost(self.pool, capability, self.host_workspace.len);
            self.host_workspace_admission = binding.reservation;
            self.host_workspace_retirement_owner = if (binding.backing) |value| value.owner else null;
        }
        for (self.storages) |maybe| if (maybe) |lease| try lease.ensureAdmission(capability);
        for (self.host_input_resources) |*maybe| if (maybe.*) |*resource| {
            if (resource.admission) |existing| {
                if (!existing.identity.eql(capability.identity)) return error.PhysicalStorageAdmissionMismatch;
            } else {
                const binding = try reserveHost(self.pool, capability, resource.resource.requirements.host_bytes);
                resource.admission = binding.reservation;
                resource.retirement_owner = if (binding.backing) |value| value.owner else null;
            }
        };
    }
    fn allocateStorage(self: *Frame, cb: ops.ComputeBackend, bytes: usize, class: accounting.Class, usage: storage.Usage) !?*storage.Lease {
        return storage.Lease.createAdmittedWithUsage(self.pool.allocator, cb, bytes, self.pool.accounting, class, self.storage_admission, usage) catch |err| {
            if (self.storage_admission != null) self.storage_admission_failed = true;
            return err;
        };
    }
    fn deinit(self: *Frame) void {
        self.deinitWithBoundary(null);
    }
    fn deinitWithBoundary(self: *Frame, boundary: ?*const @import("retirement_sink.zig").Epoch) void {
        self.deinitWithCleanup(.{ .boundary = boundary });
    }
    fn deinitWithCleanup(self: *Frame, cleanup: @import("cleanup_context.zig").Context) void {
        self.deinitCheckedWithCleanup(cleanup) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    }
    fn deinitChecked(self: *Frame) !void {
        return self.deinitCheckedWithBoundary(null);
    }
    fn deinitCheckedWithBoundary(self: *Frame, boundary: ?*const @import("retirement_sink.zig").Epoch) !void {
        return self.deinitCheckedWithCleanup(.{ .boundary = boundary });
    }
    fn deinitCheckedWithCleanup(self: *Frame, cleanup: @import("cleanup_context.zig").Context) !void {
        try self.waitForRetirementChecked();
        self.deinitAfterWaitWithCleanup(cleanup);
    }
    fn waitForRetirementChecked(self: *Frame) !void {
        try self.releaseRegionClaimsChecked();
        if (self.retired) for (self.storages, 0..) |maybe, id| if (maybe != null and self.pool.plan.allocations[id].kind != .constant_binding) {
            const kind = self.pool.plan.allocations[id].backend;
            if (kind == .native) continue;
            var proven = false;
            for (self.pool.backends, self.completions) |backend, completion| if (backend.kind() == kind) {
                if (completion) |fence| if (fence.vtable.wait != null) {
                    proven = true;
                };
            };
            if (!proven and kind == .metal and self.managed_metal_drained) proven = true;
            if (!proven and kind == .metal and self.pool.backends.len == 1) {
                const backend = self.pool.backends[0];
                try self.managed_terminal_evidence.validateTerminal(.{ .context = backend.ptr, .table = backend.vtable });
                proven = true;
            }
            if (!proven) return error.PhysicalCompletionUnavailable;
        };
        for (self.completions) |completion| if (completion) |value| try value.wait();
    }
    fn deinitAfterWaitWithCleanup(self: *Frame, cleanup: @import("cleanup_context.zig").Context) void {
        self.clearNativeProgramViews(cleanup);
        if (cleanup.boundary == null) {
            if (self.host_workspace_retirement_owner != null) @import("antfly_platform").inference_process_supervisor.restartWorker();
            for (self.host_input_resources) |maybe| if (maybe) |resource| if (resource.retirement_owner != null) @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
        // Eviction is a cold boundary. Complete submissions before retiring
        // frame addresses, including views which outlive this frame owner.

        for (self.completions) |completion| if (completion) |value| value.deinit();
        self.releaseHostInputs();
        self.releaseDeviceInputs();
        for (self.host_input_resources, 0..) |maybe, index| if (maybe) |resource| {
            if (resource.private_view) |value| self.pool.backends[self.pool.host_input_plans[index].backend_index].freeWithCleanup(value, cleanup);
            const bytes = resource.resource.requirements.host_bytes;
            resource.resource.deinit();
            if (resource.retirement_owner) |owned| {
                owned.release(cleanup.boundary orelse @import("antfly_platform").inference_process_supervisor.restartWorker());
            } else if (resource.admission) |reserved| {
                reserved.release();
                self.pool.allocator.destroy(reserved);
            }
            if (bytes != 0) if (self.pool.accounting) |ledger| ledger.freed(.host_workspace, bytes, resource.resource.requirements.host_backing_bytes);
        };
        self.pool.allocator.free(self.host_input_resources);
        self.pool.allocator.free(self.host_bound_inputs);
        self.pool.allocator.free(self.device_bound_inputs);
        self.pool.allocator.free(self.metal_device_sources);
        if (self.replay) |replay| replay.deinitWithCleanup(cleanup);
        for (self.assigned) |maybe| if (maybe) |resources| resources.deinit(resources.context);
        self.pool.allocator.free(self.assigned);
        self.deinitRegionResources();
        if (self.pool.replay_backend) |index| for (self.binding_states) |state| if (state.weight) |value| self.pool.backends[index].free(value);
        self.pool.allocator.free(self.binding_states);
        self.pool.allocator.free(self.capture_pins);
        self.pool.allocator.free(self.bound_inputs);
        for (self.storages, 0..) |lease, id| if (lease) |value| {
            // Literal addresses are borrowed from the program-level owner.
            if (self.pool.plan.allocations[id].kind != .constant_binding) value.releaseWithCleanup(cleanup);
        };
        const host_bytes = self.host_workspace.len;
        if (host_bytes != 0) (self.host_workspace_allocator orelse self.pool.allocator).rawFree(self.host_workspace, self.pool.host_alignment, @returnAddress());
        if (self.host_workspace_retirement_owner) |owned| {
            owned.release(cleanup.boundary orelse @import("antfly_platform").inference_process_supervisor.restartWorker());
        } else if (self.host_workspace_admission) |value| {
            value.release();
            self.pool.allocator.destroy(value);
        }
        if (host_bytes != 0) if (self.pool.accounting) |ledger| ledger.freed(.host_workspace, host_bytes, host_bytes);
        self.pool.allocator.free(self.completions);
        self.pool.allocator.free(self.storages);
        self.managed_terminal_evidence.deinit();
        self.pool.allocator.destroy(self);
    }
    /// Receive the exact entered owner before ingress or preparation can fail.
    /// Only a wholly region-owned synchronous single-Metal program qualifies;
    /// transfers, replay, mixed targets and uncovered numerical nodes retain
    /// their original mandatory SDK completion path.
    fn invalidateManagedTerminalEvidence(self: *Frame) void {
        if (!self.pool.managed_terminal_eligible) return;
        self.managed_terminal_evidence.deinit();
    }
    fn receiveTerminalBinding(self: *Frame, binding: ?TerminalBinding) !void {
        if (!self.pool.managed_terminal_eligible) return;
        self.managed_terminal_evidence.deinit();
        const current = binding orelse return;
        if (self.pool.replay_backend != null) return;
        const backend = self.pool.backends[0];
        _ = try current.operation.bindTerminalEvidence(.{ .implementation = .{ .context = backend.ptr, .table = backend.vtable }, .program = current.graph, .mode = .managed }, &self.managed_terminal_evidence);
    }
    pub fn begin(self: *Frame) !void {
        return self.beginWithCleanup(.{});
    }
    pub fn beginWithCleanup(self: *Frame, cleanup: @import("cleanup_context.zig").Context) !void {
        if (self.pool.requiresManagedExecution() and !@import("../graph/metal_partition_executor.zig").ownedFramePolicyAvailable()) return error.PreparedMetalFramePolicyChanged;
        for (self.pool.regions, self.region_claims) |installed, maybe| if (installed.owner.requirements.payload_claim_required and maybe == null) return error.PreparedRegionClaimRequired;
        std.debug.assert(self.scope_backends == 0);
        // Replays skip runAssignedKernel: validate mutable code policy at the
        // shared frame boundary before provider scope or any input upload.
        if (self.pool.selection) |*selected| selected.validateRetainedPolicies(self.pool) catch |err| {
            self.retired = true;
            return err;
        };
        try self.advanceHostInputGeneration();
        self.scope_cleanup = cleanup;
        errdefer self.endScope();
        for (self.pool.backends) |backend| {
            if (backend.vtable.kernels) |functions| {
                if (functions.physicalExecutionScopeWithCleanup) |enter| {
                    if (!functions.accepts(backend.vtable)) return error.UnsupportedPhysicalExecutionScope;
                    try enter(backend.ptr, .{ .backend = backend, .storages = self.storages, .cleanup = &self.scope_cleanup });
                } else if (functions.physicalExecutionScope) |enter| try enter(backend.ptr, self.storages);
            }
            self.scope_backends += 1;
        }
    }
    /// Consume the borrowed construction service only after every required
    /// Native output, host input, and scratch owner has materialized. Later
    /// execution cannot recover a raw allocator by dropping the capability.
    pub fn sealNativeProgramStorage(self: *Frame) !void {
        if (self.pool.backends.len != 1 or self.pool.backends[0].kind() != .native) return error.InvalidNativeProgramPreparation;
        return self.sealProgramStorage();
    }
    pub fn beginProgramPreparation(self: *Frame) !void {
        if (self.pool.backends.len != 1 or !@import("dense_decoder_backend.zig").available(&self.pool.backends[0]) or self.stats.dispatches != 0) return error.InvalidNativeProgramPreparation;
        self.prepared_program = true;
    }
    pub fn sealProgramStorage(self: *Frame) !void {
        if (self.native_program_views.len == 0 or self.pool.backends.len != 1 or !@import("dense_decoder_backend.zig").available(&self.pool.backends[0]) or self.stats.dispatches != 0 or self.program_regions.len != self.pool.regions.len or self.pool.replay_backend != null) return error.InvalidNativeProgramPreparation;
        for (self.program_regions) |bound| if (bound == null) return error.UnpreparedNativeProgramStorage;
        for (self.pool.kernels, 0..) |maybe, index| if (maybe) |kernel| {
            if (self.pool.regionForNode(@intCast(index)) != null) continue;
            if (self.storages[kernel.output_allocation] == null) return error.UnpreparedNativeProgramStorage;
            const resource: ?*const ProgramResources = if (self.program_resources.len == self.pool.kernels.len) &self.program_resources[index] else null;
            if (kernel.workspace_bytes != 0 and (resource == null or resource.?.workspace == null)) return error.UnpreparedNativeProgramStorage;
            var auxiliary_count: usize = 0;
            for (kernel.auxiliaries) |aux| if (aux != null) {
                auxiliary_count += 1;
            };
            if (auxiliary_count != (if (resource) |value| value.auxiliary_count else @as(usize, 0))) return error.UnpreparedNativeProgramStorage;
        };
        for (self.pool.host_input_plans, self.host_input_resources) |plan, resource| {
            if (resource == null or (!plan.borrowed and self.storages[plan.allocation] == null)) return error.UnpreparedNativeProgramStorage;
        }
        const expected: usize = if (self.pool.host_workspace_allocation == buffers.invalid_allocation) 0 else @intCast(self.pool.plan.allocations[self.pool.host_workspace_allocation].byte_size);
        if (self.host_workspace.len != expected) return error.UnpreparedNativeProgramStorage;
        self.native_program_storage_sealed = true;
        self.storage_admission = null;
    }
    /// Close only the cold preparation scope of a canonical synchronous Native
    /// program. No numerical kernel may have executed. Materialized allocation
    /// owners remain in this in-use Frame; later beginWithCleanup receives the
    /// NEW actual numerical owner, never the construction epoch.
    pub fn finishNativeProgramPreparation(self: *Frame) !void {
        if (self.pool.backends.len != 1 or self.pool.backends[0].kind() != .native) return error.InvalidNativeProgramPreparation;
        return self.finishProgramPreparation();
    }
    pub fn finishProgramPreparation(self: *Frame) !void {
        if (self.retired or self.native_program_views.len == 0 or self.pool.backends.len != 1 or self.scope_backends != 1 or !@import("dense_decoder_backend.zig").available(&self.pool.backends[0]) or self.stats.dispatches != 0 or self.program_regions.len != self.pool.regions.len or self.pool.replay_backend != null) return error.InvalidNativeProgramPreparation;
        // Constructor uploads may still read host staging. End that one cold
        // lifetime before its construction owner leaves, without a kernel fence.
        try self.recordProgramCompletion();
        try self.beforeProgramHostInputReuse();
        self.releaseHostInputs();
        self.releaseDeviceInputs();
        self.endScope();
    }
    fn advanceHostInputGeneration(self: *Frame) !void {
        if (self.pool.host_input_plans.len != 0 or (self.pool.metal_frame_dispatch and self.pool.device_input_plans.len != 0)) {
            for (self.pool.host_input_plans) |input| if (self.storages[input.allocation]) |storage_owner| storage_owner.invalidateHostIndices();
            if (self.pool.metal_frame_dispatch) for (self.pool.device_input_plans) |input| if (self.storages[input.allocation]) |owner| owner.invalidateHostIndices();

            self.host_input_generation = std.math.add(u64, self.host_input_generation, 1) catch {
                self.retired = true;
                return error.HostInputGenerationExhausted;
            };
        }
    }
    /// Rebind scalar host inputs for a synchronous, wholly owned Native
    /// program which deliberately keeps its one Frame scope entered. No host
    /// input alias or asynchronous consumer may survive this call. Numerical
    /// output/state views retain their existing allocation-slot epoch.
    pub fn rebindNativeProgramHostInputs(self: *Frame, inputs: []const host_ingress.Input) ![]const interpreter.RuntimeInput {
        if (self.pool.backends.len != 1 or self.pool.backends[0].kind() != .native) return error.InvalidNativeProgramRebind;
        return self.rebindProgramHostInputs(inputs);
    }
    pub fn rebindProgramHostInputs(self: *Frame, inputs: []const host_ingress.Input) ![]const interpreter.RuntimeInput {
        if (self.retired or self.native_program_views.len == 0 or self.pool.backends.len != 1 or self.scope_backends != 1 or !@import("dense_decoder_backend.zig").available(&self.pool.backends[0]) or self.program_regions.len != self.pool.regions.len or self.pool.replay_backend != null) return error.InvalidNativeProgramRebind;
        try self.beforeProgramHostInputReuse();
        try self.pool.validateHostInputs(inputs);
        if (self.host_input_generation == std.math.maxInt(u64)) return error.HostInputGenerationExhausted;
        const stable_packet = self.ownedHostReleaseHasNoCallbacks();
        self.releaseHostInputs();
        self.releaseDeviceInputs();
        try self.advanceHostInputGeneration();
        const operation = if (self.scope_cleanup.operation) |*token| token else null;
        return (if (stable_packet) self.bindValidatedHostInputs(inputs, null, operation) else self.bindHostInputsWithOperation(inputs, null, operation)) catch |err| {
            self.retired = true;
            return err;
        };
    }
    /// One completion boundary per whole decoder step, never per operation.
    /// Callers wait BEFORE mutating their token/position arrays; rebind also
    /// checks this boundary before releasing or overwriting pinned staging.
    pub fn recordProgramCompletion(self: *Frame) !void {
        if (!self.prepared_program or self.pool.backends.len != 1 or self.pool.backends[0].kind() != .cuda) return;
        var recorded = false;
        for (self.completions) |maybe| if (maybe) |completion| {
            completion.record() catch |err| {
                self.retired = true;
                return err;
            };
            recorded = true;
        };
        self.program_completion_pending = recorded;
    }
    pub fn beforeProgramHostInputReuse(self: *Frame) !void {
        if (!self.program_completion_pending) return;
        for (self.completions) |maybe| if (maybe) |completion| completion.wait() catch |err| {
            self.retired = true;
            return err;
        };
        self.program_completion_pending = false;
    }
    // This proof grants no physical or index authority. It only establishes
    // that releaseHostInputs cannot call a provider/allocator between the
    // preflight above and the same binding body below. Unknown/borrowed views
    // retain the original second validation after their release callbacks.
    fn ownedHostReleaseHasNoCallbacks(self: *const Frame) bool {
        if (!self.native_program_storage_sealed or self.pool.payload_coverage != .complete) return false;
        for (self.pool.host_input_plans) |plan| if (plan.borrowed) return false;
        for (self.host_bound_inputs[0..self.bound_host_input_count]) |input| {
            const index = self.pool.hostInputIndex(input.node_id) orelse return false;
            const resource = self.host_input_resources[index] orelse return false;
            if (resource.resource.borrowed or resource.private_view == null or resource.private_view.? != input.value) return false;
        }
        return true;
    }
    fn endScope(self: *Frame) void {
        while (self.scope_backends != 0) {
            self.scope_backends -= 1;
            const backend = self.pool.backends[self.scope_backends];
            if (backend.vtable.kernels) |functions| {
                if (functions.physicalExecutionScopeWithCleanup) |leave| {
                    leave(backend.ptr, .{ .backend = backend, .storages = null, .cleanup = &self.scope_cleanup }) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                } else if (functions.physicalExecutionScope) |leave| leave(backend.ptr, null) catch {
                    self.retired = true;
                };
            }
        }
        self.scope_cleanup = .{};
    }
    pub fn finish(self: *Frame) !Stats {
        return self.finishWithCleanup(.{});
    }
    fn managedMetalDrainTarget(self: *const Frame) ?*const ops.ComputeBackend {
        const pool = self.pool;
        if (self.prepared_program and pool.private_decoder_program and pool.backends.len == 1 and pool.backends[0].kind() == .metal)
            return &pool.backends[0];
        if (self.scope_backends != pool.backends.len or self.scope_cleanup.operation == null or
            !pool.metal_frame_dispatch or !pool.requiresManagedExecution() or pool.replay_backend != null or
            pool.transfers.len != 0 or pool.completeOwnedPayload() == null) return null;
        const owner = pool.coverage_backend orelse return null;
        // Imported partitions can register an idle CPU fallback. Only the
        // attested Metal receiver may own device work in this failed frame.
        var receiver: ?*const ops.ComputeBackend = null;
        for (pool.backends) |*backend| switch (backend.kind()) {
            .native => {},
            .metal => {
                if (receiver != null or backend.ptr != owner.ptr or backend.vtable != owner.vtable) return null;
                receiver = backend;
            },
            else => return null,
        };
        return receiver;
    }
    pub fn finishWithCleanup(self: *Frame, cleanup: @import("cleanup_context.zig").Context) !Stats {
        if (comptime @import("build_options").enable_metal) {
            if (self.retired) if (self.managedMetalDrainTarget()) |backend| {
                const operation = self.scope_cleanup.operation orelse return error.PhysicalCompletionUnavailable;
                const graph = self.pool.coverage_graph orelse return error.PhysicalCompletionUnavailable;
                try @import("../ops/metal_compute.zig").MetalCompute.drainManagedFrame(backend, graph, operation);
                self.managed_metal_drained = true;
            };
        }
        try self.releaseRegionClaimsChecked();
        if (self.prepared_program) {
            // This also covers an error halfway through a step, whose final
            // operation never reached recordProgramCompletion().
            try self.recordProgramCompletion();
            try self.beforeProgramHostInputReuse();
        }
        self.releaseHostInputs();
        self.releaseDeviceInputs();
        const owner = self.owner_pin;
        self.owner_pin = null;
        // Exact variants remain alive through resource retirement. A transient
        // Frame is destroyed after unlocking, while output Leases survive it.
        defer if (owner) |value| value.releaseWithCleanup(cleanup);
        if (!self.transient) return self.finishRecorded();
        const pool = self.pool;
        const collect = self.collect_storage_stats;
        var result = self.finishRecorded() catch |err| {
            self.deinitWithCleanup(cleanup);
            return err;
        };
        self.deinitWithCleanup(cleanup);
        // Sample after transient scratch/resources retire, so the reported
        // live span includes retained outputs rather than a dead frame arena.
        if (collect) if (pool.accounting) |ledger| {
            result.storage_usage = ledger.snapshot();
        };
        return result;
    }

    fn finishRecorded(self: *Frame) !Stats {
        @import("antfly_platform").sync.lockYielding(&self.pool.mutex);
        defer self.pool.mutex.unlock();
        defer self.in_use = false;
        defer self.storage_admission = null;
        defer self.endScope();
        for (self.completions) |completion| if (completion) |value| value.record() catch |err| {
            // An uncertain completion must never authorize address reuse.
            self.retired = true;
            return err;
        };
        if (self.collect_storage_stats) {
            self.stats.prepared_payload_coverage = self.pool.payload_coverage;
            self.stats.assigned_regions = .{
                .selected = self.pool.regions.len,
                .accepted_callbacks = self.stats.region_callbacks,
                .covered_callback_nodes = self.stats.region_callback_nodes,
            };
            if (self.pool.accounting) |ledger| self.stats.storage_usage = ledger.snapshot();
        }
        return self.stats;
    }

    fn hostInputResource(self: *Frame, index: usize) !*HostInputStorage {
        const plan = self.pool.host_input_plans[index];
        const backend = self.pool.backends[plan.backend_index];
        const functions = backend.vtable.kernels orelse return error.PreparedHostIngressUnavailable;
        if (!functions.accepts(backend.vtable)) return error.PreparedHostIngressUnavailable;
        const required = if (plan.requirements.validation_scope == .prepared_program) plan.requirements else (try functions.hostInputRequirements.?(backend.ptr, plan.shape)) orelse return error.PreparedHostIngressUnavailable;
        if (!required.eql(plan.requirements)) return error.PreparedHostIngressChanged;
        if (self.host_input_resources[index]) |*resource| return resource;
        if (self.native_program_storage_sealed) return error.UnpreparedNativeProgramStorage;
        const host_binding = if (self.storage_admission) |cap| try reserveHost(self.pool, cap, required.host_bytes) else admission.Binding{};
        errdefer host_binding.rollback(self.pool.allocator);
        const resource = (try functions.createHostInput.?(backend.ptr, .{
            .allocator = self.pool.allocator,
            .borrowed = plan.borrowed,
            .implementation = .{ .context = backend.ptr, .table = backend.vtable },
            .requirements = required,
            .slot = plan.outputSlot(),
            .index_bounds = plan.index_bounds,
        })) orelse return error.PreparedHostIngressUnavailable;
        errdefer resource.deinit();
        if (resource.borrowed != plan.borrowed or (plan.borrowed and (resource.vtable.bind_borrowed == null or resource.vtable.unbind_borrowed == null))) return error.PreparedHostIngressChanged;
        if (!std.meta.eql(resource.index_bounds, plan.index_bounds) or !resource.matchesSlot(plan.outputSlot()) or !resource.requirements.eql(required) or resource.implementation.context != backend.ptr or resource.implementation.table != @as(*const anyopaque, @ptrCast(backend.vtable))) return error.PreparedHostIngressChanged;
        self.host_input_resources[index] = .{ .resource = resource, .admission = host_binding.reservation, .retirement_owner = if (host_binding.backing) |value| value.owner else null };
        if (required.host_bytes != 0) {
            if (self.pool.accounting) |ledger| ledger.allocated(.host_workspace, required.host_bytes, required.host_backing_bytes);
            self.stats.allocations += 1;
            self.stats.allocated_bytes += required.host_bytes;
        }
        return &self.host_input_resources[index].?;
    }

    /// Upload directly to the admitted input slot before graph capture starts.
    /// The returned metadata belongs to this frame until releaseHostInputs.
    pub fn bindHostInputs(self: *Frame, inputs: []const host_ingress.Input) ![]const interpreter.RuntimeInput {
        return self.bindHostInputsWithControl(inputs, null);
    }
    pub fn bindHostInputsWithControl(self: *Frame, inputs: []const host_ingress.Input, control: ?@import("../execution_control.zig").InferenceExecutionControl) ![]const interpreter.RuntimeInput {
        return self.bindHostInputsWithOperation(inputs, control, null);
    }
    pub fn bindHostInputsWithOperation(self: *Frame, inputs: []const host_ingress.Input, control: ?@import("../execution_control.zig").InferenceExecutionControl, operation: ?*const @import("backend_operation.zig").Borrowed) ![]const interpreter.RuntimeInput {
        if (self.retired or self.bound_host_input_count != 0) return error.InvalidHostIngressBinding;
        try self.pool.validateHostInputs(inputs);
        return self.bindValidatedHostInputs(inputs, control, operation);
    }
    // Only public validated entry or the exact callback-free Native rebind
    // window may reach this body. Nothing stores the validated source packet.
    fn bindValidatedHostInputs(self: *Frame, inputs: []const host_ingress.Input, control: ?@import("../execution_control.zig").InferenceExecutionControl, operation: ?*const @import("backend_operation.zig").Borrowed) ![]const interpreter.RuntimeInput {
        errdefer self.releaseHostInputs();
        for (inputs) |input| {
            if (control) |active| try active.check();
            const index = self.pool.hostInputIndex(input.node_id).?;
            const plan = self.pool.host_input_plans[index];
            const cb = &self.pool.backends[plan.backend_index];
            const resource = try self.hostInputResource(index);
            // Refuse before bank allocation or the first CPU write. Metadata
            // ownership and a cleanup Epoch do not grant numerical authority.
            try resource.resource.validateOperation(operation);
            if (plan.borrowed) {
                const value = try resource.resource.vtable.bind_borrowed.?(resource.resource.context, input.value.data);
                self.host_bound_inputs[self.bound_host_input_count] = .{ .node_id = input.node_id, .value = value, .source_backend = cb };
                self.bound_host_input_count += 1;
                continue;
            }
            const lease = (try self.storageFor(cb, plan.backend_index, plan.allocation)) orelse return error.PreparedHostIngressUnavailable;
            try lease.bindAllocationSlot(plan.allocation, plan.epoch, @intCast(self.pool.plan.allocations[plan.allocation].byte_size));
            const assigned = route.AssignedOutput{ .input_generation = self.host_input_generation, .slot = plan.outputSlot(), .region = try lease.writableRegion(plan.allocation, plan.epoch, plan.requirements.bytes) };
            // Complete Native programs never publish a public-input alias. Keep
            // their private metadata with the frame, including its exact Lease
            // pin, rather than allocating/refcounting it on every warm call.
            const functions = cb.vtable.kernels.?;
            const cache_view = self.pool.payload_coverage == .complete and
                (cb.kind() == .native or (self.prepared_program and (cb.kind() == .cuda or cb.kind() == .metal))) and
                functions.hostInputViewExclusive != null and functions.accepts(cb.vtable);
            const value = if (resource.private_view) |view| reused: {
                if (cb.kind() == .metal and !functions.hostInputViewExclusive.?(cb.ptr, view)) return error.InvalidHostIngressBinding;
                break :reused view;
            } else create: {
                const view = try self.viewForShape(cb, lease, plan.shape);
                if (cache_view) resource.private_view = view;
                break :create view;
            };
            errdefer if (!cache_view) cb.free(value);
            resource.resource.writeWithOperation(value, assigned, input.value.data, operation) catch |err| {
                self.retired = true;
                return err;
            };
            if (cb.kind() == .metal) if (plan.index_bounds) |bounds| {
                lease.certifyHostIndices(assigned, bounds.extent) catch |err| {
                    self.retired = true;
                    return err;
                };
            };
            self.host_bound_inputs[self.bound_host_input_count] = .{ .node_id = input.node_id, .value = value, .source_backend = cb };
            self.bound_host_input_count += 1;
        }
        return self.host_bound_inputs[0..self.bound_host_input_count];
    }

    fn hostProofsCurrent(self: *const Frame) bool {
        if (self.pool.host_input_plans.len == 0) return true;
        if (self.bound_host_input_count != self.pool.host_input_plans.len or self.host_input_generation == 0) return false;
        for (self.pool.host_input_plans) |input| if (input.index_bounds) |bounds| {
            const owner = self.storages[input.allocation] orelse return false;
            if (!owner.hostIndicesCertified(bounds.extent, self.host_input_generation, input.requirements.bytes)) return false;
        };
        return true;
    }
    pub fn releaseHostInputs(self: *Frame) void {
        for (self.host_bound_inputs[0..self.bound_host_input_count]) |input| {
            const index = self.pool.hostInputIndex(input.node_id).?;
            if (self.host_input_resources[index]) |resource| if (resource.resource.borrowed) {
                resource.resource.vtable.unbind_borrowed.?(resource.resource.context) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                continue;
            };
            const cached = if (self.host_input_resources[index]) |resource| resource.private_view else null;
            if (cached == null or cached.? != input.value) input.source_backend.?.free(input.value);
        }
        self.bound_host_input_count = 0;
    }

    /// Device inputs use the ordinary physical input slots and stream lifetime.
    /// Validate the entire caller header before copying into a retained bank;
    /// no host staging or model-payload credit is inferred from this recipe.
    pub fn bindDeviceInputs(self: *Frame, inputs: []const interpreter.RuntimeInput) ![]const interpreter.RuntimeInput {
        if (self.bound_device_input_count != 0) return error.DeviceInputsAlreadyBound;
        errdefer self.releaseDeviceInputs();
        for (self.pool.device_input_plans, 0..) |plan, index| {
            const selected = if (self.pool.selection) |*value| value else return error.MissingPreparedKernelRoute;
            if (plan.epoch != selected.epoch or plan.backend_index >= self.pool.backends.len) return error.InvalidDeviceIngressBinding;
            const backend = &self.pool.backends[plan.backend_index];
            var source: ?interpreter.RuntimeInput = null;
            for (inputs) |input| if (input.node_id == plan.node) {
                if (source != null) return error.DuplicateRuntimeInput;
                source = input;
            };
            const input = source orelse return error.MissingProgramInput;
            if (input.source_backend) |owner| if (owner.ptr != backend.ptr or owner.vtable != backend.vtable) return error.RuntimeInputBackendMismatch;
            const actual = try backend.tensorDType(input.value);
            if (!std.mem.eql(u8, @tagName(actual), @tagName(plan.shape.dtype))) return error.InvalidInputDType;
            const shape = try backend.tensorShape(input.value, self.pool.allocator);
            defer self.pool.allocator.free(shape);
            if (!std.mem.eql(i64, shape, plan.shape.dims[0..plan.shape.rank()])) return error.InvalidInputShape;
            if (plan.index_bounds) |bounds| {
                const validate = backend.vtable.kernels.?.validatePhysicalIndexInput orelse return error.UnsupportedDeviceIngress;
                try validate(backend.ptr, input.value, bounds.extent);
            }
            self.device_bound_inputs[index] = input;
        }
        // All headers are valid before the first allocation or device copy.
        // Until replaced below, these entries are borrowed caller handles;
        // only the successfully copied prefix participates in unwind.
        for (self.pool.device_input_plans, 0..) |plan, index| {
            const backend = &self.pool.backends[plan.backend_index];
            const input = self.device_bound_inputs[index];
            const lease = (try self.storageFor(backend, plan.backend_index, plan.allocation)) orelse return error.MissingPhysicalInputStorage;
            try lease.bindAllocationSlot(plan.allocation, plan.epoch, @intCast(self.pool.plan.allocations[plan.allocation].byte_size));
            const target = try self.viewForShape(backend, lease, plan.shape);
            const functions = backend.vtable.kernels.?;
            errdefer backend.free(target);
            if (backend.kind() == .metal) {
                self.metal_device_sources[index] = input.value;
                self.metal_device_copy_pending = true;
            } else {
                const copy = if (plan.index_bounds != null) functions.copyPhysicalIndexInput.? else functions.copyPhysicalInput.?;
                try copy(backend.ptr, target, input.value);
                self.stats.input_copies += 1;
                self.stats.input_copy_bytes += @as(u64, @intCast(plan.shape.numElements().?)) * plan.shape.dtype.byteSize();
            }
            self.device_bound_inputs[self.bound_device_input_count] = .{ .node_id = plan.node, .value = target, .source_backend = backend };
            self.bound_device_input_count += 1;
        }
        return self.device_bound_inputs[0..self.bound_device_input_count];
    }
    pub fn encodeMetalDeviceInputs(self: *Frame, backend: *const ops.ComputeBackend) !void {
        if (!self.metal_device_copy_pending) return;
        if (!self.pool.metal_frame_dispatch or backend.kind() != .metal or !backend.decoderRuntimeHasActiveFrame()) return error.UnsupportedDeviceIngress;
        const copy = backend.vtable.kernels.?.copyPhysicalInput orelse return error.UnsupportedDeviceIngress;
        for (self.device_bound_inputs[0..self.bound_device_input_count], self.metal_device_sources, self.pool.device_input_plans) |target, source, plan| {
            const owner = target.source_backend.?;
            if (owner.ptr != backend.ptr or owner.vtable != backend.vtable) return error.RuntimeInputBackendMismatch;
            if (plan.shape.dtype == .f32) {
                try copy(backend.ptr, target.value, source);
            } else {
                const bounds = plan.index_bounds orelse return error.MissingCurrentHostIndexProof;
                const lease = self.storages[plan.allocation] orelse return error.MissingPhysicalInputStorage;
                const bytes = @as(usize, @intCast(plan.shape.numElements().?)) * plan.shape.dtype.byteSize();
                const slot: route.OutputSlot = .{ .allocation = plan.allocation, .node = plan.node, .epoch = plan.epoch, .logical = plan.shape, .writable_bytes = bytes };
                const assigned: route.AssignedOutput = .{ .slot = slot, .region = try lease.writableRegion(plan.allocation, plan.epoch, bytes), .input_generation = self.host_input_generation };
                try backend.vtable.kernels.?.copyPhysicalIndexInput.?(backend.ptr, target.value, source);
                try lease.certifyHostIndices(assigned, bounds.extent);
            }

            self.stats.input_copies += 1;
            self.stats.input_copy_bytes += @as(u64, @intCast(plan.shape.numElements().?)) * plan.shape.dtype.byteSize();
        }
        self.metal_device_copy_pending = false;
    }
    pub fn releaseDeviceInputs(self: *Frame) void {
        for (self.device_bound_inputs[0..self.bound_device_input_count]) |input| input.source_backend.?.free(input.value);
        self.bound_device_input_count = 0;
        self.metal_device_copy_pending = false;
    }
    fn ownsDeviceInput(self: *const Frame, node: NodeId, value: CT) bool {
        for (self.device_bound_inputs[0..self.bound_device_input_count]) |input| if (input.node_id == node and input.value == value) return true;
        return false;
    }

    fn ownsHostInput(self: *const Frame, node: NodeId, value: CT) bool {
        for (self.host_bound_inputs[0..self.bound_host_input_count]) |input| if (input.node_id == node and input.value == value) return true;
        return false;
    }

    fn isBoundReplayIngress(self: *const Frame, binding: ReplayInput, value: CT) bool {
        if (binding.shape.dtype == .f32) return false;
        const allocation = binding.allocation orelse return false;
        if (self.pool.hostInputIndex(binding.node)) |index| {
            const plan = self.pool.host_input_plans[index];
            // hostProofsCurrent already checked all numeric index constraints.
            return !plan.borrowed and plan.allocation == allocation and self.ownsHostInput(binding.node, value);
        }
        if (self.pool.deviceInputIndex(binding.node)) |index| {
            const plan = self.pool.device_input_plans[index];
            return plan.allocation == allocation and self.ownsDeviceInput(binding.node, value);
        }
        return false;
    }

    /// Bind mutable values by device copy before recording or replaying.
    /// Immutable handles are retained separately and must keep their identity.
    fn preparedImmutableReplayInput(self: *Frame, backend: ops.ComputeBackend, binding: ReplayInput, input: interpreter.RuntimeInput) bool {
        if (binding.allocation != null) return false;
        const immutable = self.pool.immutable_bindings orelse return false;
        const original = immutable.originalTensor(binding.node) orelse return false;
        if (original.value != input.value or original.implementation.context != backend.ptr or original.implementation.table != @as(*const anyopaque, @ptrCast(backend.vtable))) return false;
        const functions = backend.vtable.kernels orelse return false;
        if (!functions.accepts(backend.vtable)) return false;
        const supported = functions.physicalReplayImmutableSupported orelse return false;
        return supported(backend.ptr, input.value, binding.shape) catch false;
    }
    pub fn bindReplayInputs(self: *Frame, options: *const interpreter.ExecuteOptions) !?[]const interpreter.RuntimeInput {
        if (!self.hostProofsCurrent()) return self.declineReplay(.incomplete_bindings);

        const index = self.pool.replay_backend orelse return null;
        if (self.replay_disabled) |reason| return self.declineReplay(reason);
        if (options.execution_control) |control| {
            try control.check();
            if (!control.permitsCheckpointFreeReplay()) return self.declineReplay(.controlled_request);
        }
        if (options.attention != null or options.embedding_ids != null or options.sdpa_mask != null or options.cross_attention_mask != null or options.donate != null or options.deferred_input != null) return self.declineReplay(.side_channels);
        const inputs = options.runtime_inputs orelse return self.declineReplay(.incomplete_bindings);
        if (inputs.len > self.bound_inputs.len) return self.declineReplay(.incomplete_bindings);
        const cb = &self.pool.backends[index];
        // A prepared node->binding table keeps matching linear in the number
        // of public inputs, independent of initializer/constant count.
        for (self.binding_states) |*state| {
            state.supplied = false;
            state.host_direct = false;
        }
        for (inputs) |input| {
            if (input.node_id >= self.pool.replay_input_indices.len) return self.declineReplay(.incomplete_bindings);
            const i = self.pool.replay_input_indices[input.node_id];
            if (i == ml.graph.null_node or self.binding_states[i].supplied) return self.declineReplay(.incomplete_bindings);
            if (input.source_backend) |owner| if (owner.ptr != cb.ptr or owner.vtable != cb.vtable) return self.declineReplay(.foreign_inputs);
            const binding = self.pool.replay_inputs[i];
            // Per-node literal overrides retain their ordinary semantics;
            // they must never mutate a shared immutable captured address.
            if (binding.constant_index != null) return self.declineReplay(.literal_override);
            if (!self.isBoundReplayIngress(binding, input.value) and !cb.vtable.kernels.?.physicalReplayTensorSupported.?(cb.ptr, input.value) and !self.preparedImmutableReplayInput(cb.*, binding, input)) {
                if (@import("antfly_platform").env.getenvBool("ANTFLY_GRAPH_PARTITION_REPORT")) {
                    std.debug.print("graph-partition-report CUDA replay rejects binding node={d} dtype={s} immutable={}\n", .{ binding.node, @tagName(binding.shape.dtype), binding.allocation == null });
                }
                if (binding.allocation == null) self.replay_disabled = .unsupported_representation;
                return self.declineReplay(.unsupported_representation);
            }
            if (binding.allocation == null) if (self.binding_states[i].weight) |weight| {
                if (weight != input.value) return self.declineReplay(.changed_weights);
            };
            self.binding_states[i].supplied = true;
            self.bound_inputs[i] = input;
        }
        for (self.pool.replay_inputs, self.binding_states, self.bound_inputs) |binding, state, *input| {
            if (state.supplied) continue;
            if (binding.constant_index == null) return self.declineReplay(.incomplete_bindings);
            input.* = .{ .node_id = binding.node, .value = undefined };
        }
        // Reject unsupported immutable ownership before allocating/copying
        // mutable banks. A permanent decline must not tax every invocation.
        for (self.pool.replay_inputs, self.bound_inputs, 0..) |binding, input, i| {
            if (binding.allocation == null and self.binding_states[i].weight == null) {
                self.binding_states[i].weight = (try cb.vtable.kernels.?.retainImmutableTensor.?(cb.ptr, input.value)) orelse {
                    self.replay_disabled = .unsupported_owner;
                    return self.declineReplay(.unsupported_owner);
                };
            }
        }
        var complete = false;
        defer if (!complete) self.releaseReplayInputs();
        for (self.pool.replay_inputs, self.bound_inputs, 0..) |binding, *input, i| {
            if (binding.constant_index != null) {
                input.value = try self.valueForLiteral(cb, index, binding);
                input.source_backend = cb;
            } else if (binding.allocation) |allocation_id| {
                if (self.ownsHostInput(binding.node, input.value) or self.ownsDeviceInput(binding.node, input.value)) {
                    self.binding_states[i].host_direct = true;
                    input.source_backend = cb;
                    self.bound_input_count = i + 1;
                    continue;
                }
                const allocation = (try self.storageFor(cb, index, allocation_id)) orelse return null;
                const target = try self.viewForShape(cb, allocation, binding.shape);
                cb.vtable.kernels.?.copyPhysicalInput.?(cb.ptr, target, input.value) catch |err| {
                    cb.free(target);
                    return err;
                };
                // Borrow one invocation handle; the allocation stays fixed.
                input.value = target;
                input.source_backend = cb;
                self.stats.input_copies += 1;
                self.stats.input_copy_bytes += @as(u64, @intCast(binding.shape.numElements().?)) * binding.shape.dtype.byteSize();
            }
            self.bound_input_count = i + 1;
        }
        complete = true;
        return self.bound_inputs;
    }

    fn declineReplay(self: *Frame, reason: ReplayDecision) ?[]const interpreter.RuntimeInput {
        self.stats.replay_decision = reason;
        self.stats.capture_failure = self.replay_failure;
        return null;
    }

    pub fn releaseReplayInputs(self: *Frame) void {
        const index = self.pool.replay_backend orelse return;
        const cb = self.pool.backends[index];
        for (self.pool.replay_inputs[0..self.bound_input_count], self.bound_inputs[0..self.bound_input_count], self.binding_states[0..self.bound_input_count]) |binding, input, state| if (binding.allocation != null and binding.constant_index == null and !state.host_direct) cb.free(input.value);
        self.bound_input_count = 0;
    }

    fn replayBankBound(self: *const Frame, backend: ops.ComputeBackend, id: buffers.AllocationId) bool {
        const allocation = self.pool.plan.allocationById(id) orelse return false;
        if (id >= self.storages.len) return false;
        const lease = self.storages[id] orelse return false;
        return lease.backend.ptr == backend.ptr and lease.backend.vtable == backend.vtable and
            allocation.backend == .cuda and lease.byte_size >= allocation.byte_size;
    }

    fn replayWorkspaceBound(self: *const Frame, backend: ops.ComputeBackend, index: usize, bytes: usize, alignment: u32) bool {
        if (bytes == 0) return true;
        const id = self.pool.workspaceBank(index, bytes, alignment) orelse return false;
        return self.replayBankBound(backend, id);
    }

    fn replayMissingBanks(self: *Frame) bool {
        self.stats.replay_decision = .incomplete_bindings;
        return false;
    }

    pub fn beginReplayCapture(self: *Frame) !bool {
        if (!self.hostProofsCurrent()) return error.MissingCurrentHostIndexProof;
        if (!self.warmed or self.replay_ready) return false;
        const index = self.pool.replay_backend orelse return false;
        const backend = self.pool.backends[index];
        if (self.pool.coverage_reachable) |reachable| if (reachable.len != self.pool.kernels.len) return error.InvalidReachabilityTable;
        for (self.pool.regions, self.region_assigned) |installed, resources| {
            const need = installed.owner.requirements;
            if (need.capture != .supported or installed.backend_index != index) return false;
            // A successful warm call must have used every captured bank.
            // Never allocate a missing output or workspace in the recorder.
            if (installed.owner.vtable.prepare_assigned != null and resources == null) return self.replayMissingBanks();
            const alignment = @max(need.dispatch_workspace.alignment, need.preparation_workspace.alignment);
            if (!self.replayWorkspaceBound(backend, index, installed.workspace_bytes, alignment)) return self.replayMissingBanks();
            for (installed.outputs) |output| {
                if (!self.replayBankBound(backend, output.slot.allocation)) return self.replayMissingBanks();
            }
        }
        for (self.pool.kernels, 0..) |maybe, node| if (maybe) |kernel| {
            if (self.pool.coverage_reachable) |reachable| if (!reachable[node]) continue;
            if (self.pool.regionForNode(@intCast(node))) |installed| {
                if (installed.owner.requirements.capture != .supported) return false;
                continue;
            }
            const owned = self.pool.preparedKernelRoute(@intCast(node));
            const allowed = if (owned) |route_owner| route_owner.requirements.capture == .supported else backend.vtable.kernels.?.physicalReplayKernelSupported.?(backend.ptr, &kernel.descriptor);
            if (!allowed or kernel.backend_index != index) {
                self.stats.replay_decision = .unsupported_graph;
                self.stats.replay_blocker = .{ .node = @intCast(node), .operation = if (self.pool.coverage_graph) |graph| std.meta.activeTag(graph.node(@intCast(node)).op) else null, .dtype = kernel.descriptor.output_shape.dtype, .reason = if (kernel.backend_index != index) .foreign_partition else .kernel_route };
                self.replay_disabled = .unsupported_graph;
                return false;
            }
            const alignment = if (owned) |route_owner| @max(route_owner.requirements.workspace.alignment, route_owner.requirements.probe_workspace.alignment) else 1;
            if (!self.replayBankBound(backend, kernel.output_allocation) or
                !self.replayWorkspaceBound(backend, index, kernel.workspace_bytes, alignment)) return self.replayMissingBanks();
            for (kernel.auxiliaries) |maybe_auxiliary| if (maybe_auxiliary) |auxiliary| {
                if (!self.replayBankBound(backend, auxiliary.allocation)) return self.replayMissingBanks();
            };
        };
        if (self.replay == null) self.replay = (try self.pool.backends[index].vtable.kernels.?.createPhysicalReplay.?(self.pool.backends[index].ptr)) orelse return false;
        const started = try self.replay.?.begin(self.storages);
        if (!started) self.stats.replay_decision = .capture_busy;
        return started;
    }

    pub fn abortReplayCapture(self: *Frame, err: anyerror) void {
        if (self.replay) |replay| replay.abort();
        self.replay_disabled = .capture_failed;
        self.replay_failure = @errorName(err);
        self.stats.replay_decision = .capture_failed;
        self.stats.capture_failure = self.replay_failure;
        self.stats.capture_failures += 1;
        self.warmed = false;
    }

    pub fn commitReplayCapture(self: *Frame) !void {
        try self.replay.?.commit();
        // Deduplication belongs to the cold capture boundary. Reuse performs
        // one reference-count comparison per allocation, not a pins scan.
        for (self.storages, self.capture_pins) |lease, *pin| pin.* = if (lease) |value| self.replay.?.retains(value) else false;
        self.replay_ready = true;
        self.stats.graph_captures += 1;
        self.stats.replay_decision = .captured;
    }

    /// The driver can report a launch failure after accepting work. Keep the
    /// graph and its address banks alive through completion, then retire them.
    pub fn launchCommittedReplay(self: *Frame) !void {
        if (!self.replay_ready or self.retired) return error.InvalidPreparedKernelRoute;
        self.replay.?.launch() catch |err| {
            self.retired = true;
            return err;
        };
    }

    pub fn replayOutputs(self: *Frame, allocator: std.mem.Allocator, control: ?@import("../execution_control.zig").InferenceExecutionControl) ![]CT {
        if (!self.hostProofsCurrent()) return error.MissingCurrentHostIndexProof;
        const index = self.pool.replay_backend orelse return error.InvalidShape;
        const cb = &self.pool.backends[index];
        const outputs = try allocator.alloc(CT, self.pool.replay_outputs.len);
        errdefer allocator.free(outputs);
        var initialized: usize = 0;
        errdefer for (outputs[0..initialized]) |output| cb.free(output);
        for (self.pool.replay_outputs, outputs) |binding, *output| {
            if (binding.allocation == buffers.invalid_allocation) {
                if (binding.shape.dtype != .f32 or binding.shape.numElements() != 0) return error.InvalidShape;
                output.* = (try cb.fromConstantBytes(&.{}, .f32, binding.shape.dims[0..binding.shape.rank()])) orelse return error.UnsupportedTensorType;
                initialized += 1;
                continue;
            }
            const allocation = self.storages[binding.allocation] orelse return error.InvalidShape;
            output.* = try self.viewForShapeAt(cb, allocation, binding.shape, binding.byte_offset);
            initialized += 1;
            if (try self.publishLiteralOutput(cb, binding.node, output.*)) |independent| {
                cb.free(output.*);
                output.* = independent;
            }
        }
        if (control) |active| try active.check();
        try self.launchCommittedReplay();
        self.stats.graph_replays += 1;
        self.stats.replay_decision = .replayed;
        return outputs;
    }

    fn valueForLiteral(self: *Frame, _: *const ops.ComputeBackend, backend_index: usize, binding: ReplayInput) !CT {
        const store = self.pool.literal_store orelse return error.InvalidLiteralPlan;
        const literal = store.literals[binding.constant_index.?];
        if (literal.backend_index != backend_index or literal.allocation != binding.allocation.?) return error.InvalidLiteralPlan;
        return self.literalValue(binding.constant_index.?);
    }
    fn literalValue(self: *Frame, index: usize) !CT {
        const store = self.pool.literal_store orelse return error.InvalidLiteralPlan;
        const literal = store.literals[index];
        if (self.native_program_storage_sealed and self.storages[literal.allocation] == null) return error.UnpreparedNativeProgramStorage;
        const cb = store.backends[literal.backend_index];
        if (self.completions[literal.backend_index] == null) {
            if (cb.vtable.kernels.?.createPhysicalCompletion) |make| self.completions[literal.backend_index] = try make(cb.ptr);
        }
        const result = store.value(index, self.storage_admission, self.pool.accounting) catch |err| {
            if (self.storage_admission != null) self.storage_admission_failed = true;
            return err;
        };
        self.storages[literal.allocation] = result.lease; // Store owns it.
        if (result.fresh) {
            self.stats.allocations += 1;
            self.stats.allocated_bytes += literal.data.len;
        } else self.stats.reused_allocations += 1;
        return result.value;
    }
    /// Materialize at the original constant-node checkpoint. This returns
    /// an owned metadata reference; the immutable Store keeps its own owner.
    pub fn materializeLiteral(self: *Frame, cb: *const ops.ComputeBackend, node: NodeId) !?CT {
        const store = self.pool.literal_store orelse return null;
        if (node >= store.node_indices.len) return null;
        const index = store.node_indices[node];
        if (index == ml.graph.null_node or !self.pool.literalEnabled(index)) return null;
        const literal = store.literals[index];
        const owner = store.backends[literal.backend_index];
        if (cb.ptr != owner.ptr or cb.vtable != owner.vtable) return null;
        const functions = cb.vtable.kernels.?;
        if (functions.physicalLiteralBindingSupported) |eligible| if (!eligible(cb.ptr)) {
            // The cached complete proof removed the compatibility workspace.
            // A changed receiver must never fall through to an unplanned raw
            // constant upload. Compatibility plans retain their original floor.
            if (self.pool.completeOwnedPayload() != null) return error.PreparedPhysicalLiteralChanged;
            return null;
        };
        self.invalidateManagedTerminalEvidence();
        const value = try self.literalValue(index);
        const lease = self.storages[literal.allocation].?;
        var dimensions: [8]i32 = undefined;
        for (literal.shape.dims[0..literal.shape.rank()], 0..) |dimension, axis| dimensions[axis] = @intCast(dimension);
        return (try functions.physicalTensorView.?(cb.ptr, .{ .storage = lease, .shape = dimensions[0..literal.shape.rank()], .dtype = literal.shape.dtype, .layout_source = value })) orelse error.UnsupportedPhysicalTensorView;
    }
    pub fn publishLiteralOutput(self: *Frame, cb: *const ops.ComputeBackend, node: NodeId, value: CT) !?CT {
        const store = self.pool.literal_store orelse return null;
        if (node >= store.publications.len) return null;
        const publication = store.publications[node] orelse return null;
        // A declaration is not permission to consume its bank. Compatibility
        // selections may leave the literal disabled and retain their raw path.
        if (!self.pool.literalEnabled(publication.literal)) return null;
        const literal = store.literals[publication.literal];
        const owner = store.backends[literal.backend_index];
        if (cb.ptr != owner.ptr or cb.vtable != owner.vtable) return null;
        var access = @import("storage_ownership.zig").ReadOnly{};
        const query = cb.vtable.kernels.?.storageOwnership orelse return null;
        _ = try query(cb.ptr, value, access.visitor());
        if (!access.value or access.largest_requested > self.pool.plan.allocations[publication.allocation].byte_size) return null;
        self.invalidateManagedTerminalEvidence();
        const backing = (try self.storageFor(cb, literal.backend_index, publication.allocation)) orelse return null;
        var dimensions: [8]i32 = undefined;
        for (publication.shape.dims[0..publication.shape.rank()], 0..) |dimension, axis| dimensions[axis] = @intCast(dimension);
        const output = (try cb.vtable.kernels.?.physicalTensorView.?(cb.ptr, .{ .storage = backing, .shape = dimensions[0..publication.shape.rank()], .dtype = publication.shape.dtype, .layout_source = value })) orelse return error.UnsupportedPhysicalTensorView;
        errdefer cb.free(output);
        try cb.vtable.kernels.?.copyPhysicalInput.?(cb.ptr, output, value);
        self.stats.output_copies += 1;
        return output;
    }

    fn storageFor(self: *Frame, cb: *const ops.ComputeBackend, backend_index: usize, allocation_id: buffers.AllocationId) !?*storage.Lease {
        const allocation = self.pool.plan.allocationById(allocation_id) orelse return error.InactivePhysicalAllocation;
        return self.storageForUsage(cb, backend_index, allocation_id, if (allocation.kind == .input_binding) .host_input else .ordinary);
    }

    fn storageForUsage(self: *Frame, cb: *const ops.ComputeBackend, backend_index: usize, allocation_id: buffers.AllocationId, usage: storage.Usage) !?*storage.Lease {
        if (allocation_id >= self.storages.len or backend_index >= self.pool.backends.len or self.pool.plan.allocationById(allocation_id) == null) return error.InactivePhysicalAllocation;
        if (self.storages[allocation_id] == null) {
            if (self.native_program_storage_sealed) return error.UnpreparedNativeProgramStorage;
            if (self.completions[backend_index] == null) {
                if (cb.vtable.kernels.?.createPhysicalCompletion) |make_completion| self.completions[backend_index] = try make_completion(cb.ptr);
            }
            const bytes: usize = @intCast(self.pool.plan.allocations[allocation_id].byte_size);
            self.storages[allocation_id] = (try self.allocateStorage(cb.*, bytes, if (self.pool.plan.allocations[allocation_id].kind == .workspace) .workspace else .activation, usage)) orelse return null;
            self.stats.allocations += 1;
            self.stats.allocated_bytes += bytes;
        } else self.stats.reused_allocations += 1;
        return self.storages[allocation_id];
    }

    pub fn assignedOutput(self: *Frame, node: NodeId, lease: *storage.Lease) !route.AssignedOutput {
        const selected = self.pool.preparedKernelRoute(node) orelse return error.MissingPreparedKernelRoute;
        const slot = self.pool.outputSlot(node, selected.requirements.primary_bytes);
        try lease.bindAllocationSlot(slot.allocation, slot.epoch, @intCast(self.pool.plan.allocations[slot.allocation].byte_size));
        return .{ .slot = slot, .region = try lease.writableRegion(slot.allocation, slot.epoch, slot.writable_bytes) };
    }

    fn regionIndex(self: *const Frame, installed: *const @import("region_binding.zig").Installed) !usize {
        for (self.pool.regions, 0..) |*candidate, index| if (candidate == installed) return index;
        return error.PreparedRegionOwnerChanged;
    }

    /// Every selected region consumes its already-admitted, exact Frame resources.
    /// No runtime pattern selection or numerical fallback occurs on this path.
    fn regionDispatchPolicy(self: *const Frame, installed: *const @import("region_binding.zig").Installed) !u64 {
        const backend = self.pool.backends[installed.backend_index];
        if (backend.kind() == .metal and self.pool.region_execution_profile == .unknown and self.pool.requiresManagedExecution()) {
            const current = self.scope_cleanup.operation orelse return error.RegionExecutionProfileChanged;
            if (current.mode != .managed) return error.RegionExecutionProfileChanged;
            return installed.owner.policy_key;
        }
        return self.pool.currentRegionPolicy(installed.backend_index);
    }

    /// Prepare stable output and scratch headers for a caller that borrows
    /// every publication until the private program is destroyed.
    fn prepareProgramRegion(self: *Frame, installed: *const @import("region_binding.zig").Installed, facts: []const route.Binding) !*@import("region_binding.zig").Bound {
        if (!self.prepared_program or self.native_program_storage_sealed or self.scope_backends != 1 or
            installed.owner.requirements.payload_claim_required or installed.owner.vtable.prepare_assigned != null) return error.InvalidNativeProgramPreparation;
        const index = try self.regionIndex(installed);
        if (self.program_regions.len == 0) {
            self.program_regions = try self.pool.allocator.alloc(?@import("region_binding.zig").Bound, self.pool.regions.len);
            @memset(self.program_regions, null);
        }
        if (self.program_regions[index] != null) return error.InvalidNativeProgramPreparation;
        const backend = self.pool.backends[installed.backend_index];
        self.program_regions[index] = try self.acquireRegionOutputs(&backend, installed, facts, try self.regionDispatchPolicy(installed));
        return &self.program_regions[index].?;
    }

    pub fn executeProgramRegion(self: *Frame, installed: *const @import("region_binding.zig").Installed, values: []const ?CT) ![]const @import("region_route.zig").Assigned {
        return self.executeProgramRegionBound(installed, values, null);
    }

    pub fn executeProgramQkvCacheRow(self: *Frame, installed: *const @import("region_binding.zig").Installed, values: []const ?CT, cache: @import("../ops/kernel_backend.zig").QkvCacheRow) !CT {
        if (installed.owner.vtable.dispatch_qkv_cache_row == null or installed.outputs.len != 3) return error.UnsupportedDenseSchedule;
        return (try self.executeProgramRegionBound(installed, values, cache))[0].tensor;
    }

    fn executeProgramRegionBound(self: *Frame, installed: *const @import("region_binding.zig").Installed, values: []const ?CT, cache: ?@import("../ops/kernel_backend.zig").QkvCacheRow) ![]const @import("region_route.zig").Assigned {
        const node = installed.owner.entry_node;
        if (self.pool.regionAtEntry(node) != installed) return error.PreparedRegionOwnerChanged;
        const index = self.pool.region_by_node[node];
        if (!self.native_program_storage_sealed or self.retired or self.scope_backends != 1 or index >= self.program_regions.len) return error.UnpreparedNativeProgramViews;
        const bound = if (self.program_regions[index]) |*owner| owner else return error.UnpreparedNativeProgramViews;
        const selected = if (self.pool.selection) |*value| value else return error.MissingPreparedKernelRoute;
        const count = installed.owner.input_nodes.len;
        const max_inputs = @import("region_binding.zig").max_inputs;
        if (count > max_inputs) return error.PreparedRegionBindingChanged;
        var facts: [max_inputs]route.Binding = undefined;
        var inputs: [max_inputs]CT = undefined;
        try self.pool.regionFacts(installed.owner, selected.inputs.entries, facts[0..count]);
        for (installed.owner.input_nodes, facts[0..count], inputs[0..count]) |input, fact, *actual| {
            if (input >= values.len) return error.PreparedRegionBindingChanged;
            actual.* = if (fact == .tensor) fact.tensor.value else values[input] orelse return error.MissingValue;
        }
        try self.dispatchBoundRegion(installed, index, facts[0..count], inputs[0..count], try self.regionDispatchPolicy(installed), bound, cache);
        return bound.outputs[0..bound.output_count];
    }

    pub fn executeRegion(self: *Frame, installed: *const @import("region_binding.zig").Installed, facts: []const route.Binding, inputs: []const CT) !@import("region_binding.zig").Bound {
        const index = try self.regionIndex(installed);
        if (!self.in_use or self.claimed or index >= self.region_claims.len) return error.InvalidPreparedRegionClaim;
        if (installed.owner.requirements.payload_claim_required and self.region_claims[index] == null) return error.PreparedRegionClaimRequired;
        const policy = try self.regionDispatchPolicy(installed);
        const backend = self.pool.backends[installed.backend_index];
        var bound = try self.acquireRegionOutputs(&backend, installed, facts, policy);
        errdefer bound.deinit();
        try self.dispatchBoundRegion(installed, index, facts, inputs, policy, &bound, null);
        return bound;
    }

    fn dispatchBoundRegion(self: *Frame, installed: *const @import("region_binding.zig").Installed, index: usize, facts: []const route.Binding, inputs: []const CT, policy: u64, bound: *const @import("region_binding.zig").Bound, cache: ?@import("../ops/kernel_backend.zig").QkvCacheRow) !void {
        const region = @import("region_route.zig");
        const backend = self.pool.backends[installed.backend_index];
        if (!self.in_use or self.claimed or index >= self.region_claims.len) return error.InvalidPreparedRegionClaim;
        const claim: ?*const region.PayloadClaim = if (self.region_claims[index]) |*value| value else null;
        if (installed.owner.requirements.payload_claim_required and claim == null) return error.PreparedRegionClaimRequired;
        var invocation = bound.invocation(.{ .context = backend.ptr, .table = backend.vtable }, policy, facts, inputs);
        invocation.validation.payload_claim = claim;
        invocation.validation.operation = self.scope_cleanup.operation;
        invocation.qkv_cache_row = cache;
        // Preparing resources can itself submit packing/probe work. A thrown
        // error from here therefore requires checked drain before releasing pins.
        self.region_started[index] = true;
        errdefer self.retired = true;
        if (self.region_assigned[index] == null) self.region_assigned[index] = try installed.owner.prepareAssigned(invocation);
        invocation.prepared_resources = if (self.region_assigned[index]) |*resources| resources else null;
        const outcome = try installed.owner.dispatch(invocation);
        if (outcome == .declined_before_submission) return error.PreparedRegionDeclined;
        self.stats.dispatches += 1;
        if (self.collect_storage_stats) {
            self.stats.region_callbacks += 1;
            self.stats.region_callback_nodes += installed.owner.covered_nodes.len;
        }
        if (self.region_claims[index]) |*owned| {
            // Concrete numerical callbacks established independent tickets before
            // encoding on EVERY actual command buffer, including nested flushes.
            // This confirms that handoff; attaching only to the current CB here
            // would be too late and is forbidden by the backend contract.
            try owned.transferToSubmission(.{ .context = backend.ptr, .table = backend.vtable }, .completed_or_enqueued, null);
            self.region_claims[index] = null;
        }
    }

    /// Successful encoding already handed its roots to real completion tickets.
    /// Untouched regions release metadata-only pins. Uncertain numerical failures
    /// explicitly drain before release, outside the Pool mutex; no reuse/fence
    /// enqueue is treated as terminal completion proof.
    fn releaseRegionClaimsChecked(self: *Frame) !void {
        for (self.region_claims, self.region_started) |*maybe, started| {
            if (maybe.*) |*claim| {
                if (started) try claim.drain();
                claim.release();
                maybe.* = null;
            }
        }
        @memset(self.region_started, false);
    }

    fn deinitRegionResources(self: *Frame) void {
        for (self.region_assigned) |maybe| if (maybe) |resources| resources.deinit(resources.context);
        self.pool.allocator.free(self.region_assigned);
        self.pool.allocator.free(self.region_started);
        self.pool.allocator.free(self.region_claims);
    }

    /// Cold installation stores `Installed` inside this exact variant Pool. A
    /// pointer/key from another pool/frame/backend cannot acquire its ranges.
    pub fn acquireRegionOutputs(self: *Frame, cb: *const ops.ComputeBackend, installed: *const @import("region_binding.zig").Installed, facts: []const route.Binding, policy_key: u64) !@import("region_binding.zig").Bound {
        const binding = @import("region_binding.zig");
        const region_index = try self.regionIndex(installed);
        if (installed.key != installed.owner.key or installed.backend_index >= self.pool.backends.len or installed.outputs.len > binding.max_outputs) return error.PreparedRegionOwnerChanged;
        const backend = self.pool.backends[installed.backend_index];
        if (backend.ptr != cb.ptr or backend.vtable != cb.vtable or installed.owner.implementation.context != cb.ptr or installed.owner.implementation.table != @as(*const anyopaque, cb.vtable)) return error.PreparedRegionOwnerChanged;
        var result = binding.Bound{ .backend = cb.* };
        errdefer result.deinit();
        for (installed.outputs, 0..) |output, index| {
            if (output.slot.epoch != installed.epoch or output.slot.allocation >= self.pool.plan.allocations.len) return error.PreparedRegionOutputMismatch;
            if (output.slot.writable_bytes > self.pool.plan.allocations[output.slot.allocation].byte_size) return error.PreparedRegionOutputMismatch;
            if (output.alias_index) |parent| {
                if (parent >= index or installed.outputs[parent].alias_index != null or installed.outputs[parent].slot.allocation != output.slot.allocation or output.slot.writable_bytes != 0) return error.PreparedRegionOutputMismatch;
            }
            result.slots[index] = output.slot;
        }
        if (installed.host_workspace_bytes > self.host_workspace.len) return error.PreparedRegionWorkspaceMismatch;
        if (installed.workspace_bytes != 0) {
            const requirements = installed.owner.requirements;
            const alignment = @max(requirements.dispatch_workspace.alignment, requirements.preparation_workspace.alignment);
            const workspace = self.pool.workspaceBank(installed.backend_index, installed.workspace_bytes, alignment) orelse return error.PreparedRegionWorkspaceMismatch;
            if (workspace != installed.workspace_allocation) return error.PreparedRegionWorkspaceMismatch;
        }
        // No backing allocation, metadata CT, command encoder or driver call may
        // happen until all selected semantic/input/output facts have validated.
        try installed.owner.validate(.{ .implementation = .{ .context = cb.ptr, .table = cb.vtable }, .policy_key = policy_key, .inputs = facts, .outputs = result.slots[0..installed.outputs.len], .payload_claim = if (self.region_claims[region_index]) |*claim| claim else null, .operation = self.scope_cleanup.operation });
        for (installed.outputs, 0..) |output, index| {
            const lease = (try self.storageFor(cb, installed.backend_index, output.slot.allocation)) orelse return error.PreparedRegionStorageUnavailable;
            var authority: ?route.AssignedOutput = null;
            if (output.alias_index == null) {
                try lease.bindAllocationSlot(output.slot.allocation, output.slot.epoch, @intCast(self.pool.plan.allocations[output.slot.allocation].byte_size));
                authority = .{ .slot = output.slot, .region = try lease.writableRegion(output.slot.allocation, output.slot.epoch, output.slot.writable_bytes) };
            }
            const tensor = try self.viewForShape(cb, lease, output.slot.logical);
            result.outputs[index] = .{ .tensor = tensor, .authority = authority };
            result.owned[index] = true;
            result.output_count += 1;
        }
        if (installed.workspace_bytes != 0) {
            const lease = (try self.storageFor(cb, installed.backend_index, installed.workspace_allocation)) orelse return error.PreparedRegionStorageUnavailable;
            // Scratch owns a real Frame allocation slot, independently of any
            // logical graph output. Bind its canonical full-bank provenance at
            // the same origin as outputs before issuing a reduced scratch view.
            try lease.bindAllocationSlot(installed.workspace_allocation, installed.epoch, @intCast(self.pool.plan.allocations[installed.workspace_allocation].byte_size));
            result.workspace = (try cb.vtable.kernels.?.physicalTensorView.?(cb.ptr, .{ .storage = lease, .shape = &.{@intCast(installed.workspace_bytes / @sizeOf(f32))} })) orelse return error.UnsupportedPhysicalTensorView;
        }
        if (installed.host_workspace_bytes > self.host_workspace.len) return error.PreparedRegionWorkspaceMismatch;
        result.host_workspace = self.host_workspace[0..installed.host_workspace_bytes];
        return result;
    }

    fn viewForShape(self: *Frame, target: *const ops.ComputeBackend, allocation: *storage.Lease, logical: ml.graph.Shape) !CT {
        return self.viewForShapeAt(target, allocation, logical, 0);
    }

    fn viewForShapeAt(_: *Frame, target: *const ops.ComputeBackend, allocation: *storage.Lease, logical: ml.graph.Shape, byte_offset: usize) !CT {
        var shape: [ml.graph.shape.max_rank]i32 = undefined;
        for (logical.dims[0..logical.rank()], 0..) |dim, axis| shape[axis] = @intCast(dim);
        return (try target.vtable.kernels.?.physicalTensorView.?(target.ptr, .{ .storage = allocation, .shape = shape[0..logical.rank()], .dtype = logical.dtype, .byte_offset = byte_offset })) orelse error.UnsupportedPhysicalTensorView;
    }

    fn declineTransfer(self: *Frame, comptime reason: []const u8) ?CT {
        @field(self.stats.transfer_declines, reason) +|= 1;
        return null;
    }

    pub fn transfer(self: *Frame, source: *const ops.ComputeBackend, target: *const ops.ComputeBackend, value: CT, node: NodeId, partition: u32) !?CT {
        const index = self.pool.plan.transfer_index.get(buffers.transferKey(node, partition)) orelse return self.declineTransfer("not_assigned");
        const binding = self.pool.transfers[index] orelse return self.declineTransfer("not_assigned");
        const selected = self.pool.backends[binding.backend_index];
        if (selected.ptr != target.ptr or selected.vtable != target.vtable) return self.declineTransfer("provider_mismatch");
        const selected_source = self.pool.backends[binding.source_backend_index];
        if (selected_source.ptr != source.ptr or selected_source.vtable != source.vtable) return self.declineTransfer("provider_mismatch");
        if (try source.tensorDType(value) != .f32) return self.declineTransfer("representation");
        const dimensions = binding.shape.dims[0..binding.shape.rank()];
        if (!(try source.tensorShapeMatches(value, dimensions) orelse false)) return self.declineTransfer("representation");
        const count = binding.element_count;
        const result = if (target.kind() == .cuda or target.kind() == .metal) upload: {
            const host = (try source.hostFloat32Read(value)) orelse return self.declineTransfer("representation");
            if (host.len != count) return error.InvalidPhysicalTransferSize;
            const allocation = (try self.storageForUsage(target, binding.backend_index, binding.allocation, binding.usage)) orelse return self.declineTransfer("destination_unavailable");
            // A retained view owns the previous payload in this allocation.
            // The ordinary transfer can allocate a separate destination.
            if (!allocation.unique()) return self.declineTransfer("destination_held");
            self.invalidateManagedTerminalEvidence();
            const output = try self.viewForShape(target, allocation, binding.shape);
            errdefer target.free(output);
            try target.vtable.kernels.?.writePhysicalFloat32.?(target.ptr, output, host);
            break :upload output;
        } else download: {
            const allocation = (try self.storageFor(target, binding.backend_index, binding.allocation)) orelse return self.declineTransfer("destination_unavailable");
            if (!allocation.unique()) return self.declineTransfer("destination_held");
            const host = (try target.hostFloat32Write(allocation.tensor)) orelse return self.declineTransfer("destination_unavailable");
            if (host.len < count) return error.InvalidPhysicalTransferSize;
            self.invalidateManagedTerminalEvidence();
            if (!try source.readFloat32Into(value, host[0..count])) return self.declineTransfer("representation");
            break :download try self.viewForShape(target, allocation, binding.shape);
        };
        self.stats.transfers += 1;
        self.stats.transfer_bytes += count * @sizeOf(f32);
        return result;
    }

    pub fn hasPreparedMetadataAlias(self: *const Frame, id: NodeId) bool {
        const selected = if (self.pool.selection) |*value| value else return false;
        if (id >= selected.plane_counts.len or selected.plane_counts[id] != 1) return false;
        return selected.enabledAliasIndex(id) != null;
    }

    fn executeMetadataAlias(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId) !?CT {
        const selection = if (self.pool.selection) |*value| value else return null;
        const alias_index = selection.enabledAliasIndex(id) orelse return null;
        const alias = self.pool.metadata_aliases[alias_index];
        if (id >= selection.plane_counts.len or selection.plane_counts[id] != 1) return null;
        const functions = cb.vtable.kernels orelse return error.PreparedMetadataAliasChanged;
        if (!functions.accepts(cb.vtable)) return error.PreparedMetadataAliasChanged;
        var registered = false;
        for (self.pool.backends) |backend| if (backend.ptr == cb.ptr and backend.vtable == cb.vtable) {
            registered = true;
            break;
        };
        if (!registered) return error.PreparedMetadataAliasChanged;
        const make_alias = functions.createMetadataAlias orelse return error.PreparedMetadataAliasChanged;
        const source = if (alias.source < values.len) values[alias.source] orelse return error.MissingValue else return error.MissingValue;
        const incoming = selection.binding(self.pool, alias.source, selection.inputs.entries);
        const primary = if (incoming == .imported_device) input: {
            const allocation = self.pool.deviceInputAllocation(alias.source) orelse return error.PreparedMetadataAliasChanged;
            if (self.storages[allocation] == null or selection.plane_counts[alias.source] != 1) return error.PreparedMetadataAliasChanged;
            break :input selection.planes[alias.source][0];
        } else if (cb.kind() == .cuda and incoming == .tensor and selection.plane_counts[alias.source] == 1)
            selection.planes[alias.source][0]
        else
            (try @import("dense_alias.zig").primary(incoming, cb.*, alias.input)) orelse return error.PreparedMetadataAliasChanged;
        const request = @import("metadata_alias.zig").request(primary, selection.planes[id][0]);
        const result = try make_alias(cb.ptr, source, &request);
        // A faster Metal region/fusion may legitimately own the source
        // outside this Frame. Without exact program credit, preserve its
        // original retained primitive path rather than forcing a bank.
        if (result == null and cb.kind() == .metal and self.pool.payload_coverage != .complete) return null;
        return result orelse error.PreparedMetadataAliasChanged;
    }

    pub fn prepareNativeProgramViews(self: *Frame, cb: *const ops.ComputeBackend, graph: *const Graph, values: []?CT, cleanup: @import("cleanup_context.zig").Context) !void {
        if (cb.kind() != .native) return error.IncompleteNativeProgram;
        return self.prepareProgramViews(cb, graph, values, cleanup);
    }
    pub fn prepareProgramViews(self: *Frame, cb: *const ops.ComputeBackend, graph: *const Graph, values: []?CT, cleanup: @import("cleanup_context.zig").Context) !void {
        if (self.native_program_views.len != 0) {
            for (self.native_program_views, values) |maybe, *value| if (maybe) |view| {
                value.* = view;
            };
            return;
        }
        if (!@import("dense_decoder_backend.zig").available(cb) or self.pool.backends.len != 1 or self.pool.backends[0].ptr != cb.ptr or self.pool.backends[0].vtable != cb.vtable or self.pool.payload_coverage != .complete or values.len != graph.nodeCount()) return error.IncompleteNativeProgram;
        self.native_program_views = try self.pool.allocator.alloc(?CT, graph.nodeCount());
        @memset(self.native_program_views, null);
        errdefer self.clearNativeProgramViews(cleanup);
        self.native_program_view_pins = try self.pool.allocator.alloc(usize, self.storages.len);
        @memset(self.native_program_view_pins, 0);
        if (cb.kind() == .cuda or cb.kind() == .metal) {
            self.program_resources = try self.pool.allocator.alloc(ProgramResources, graph.nodeCount());
            for (self.program_resources) |*resource| resource.* = .{};
        }
        for (self.pool.regions) |*installed| {
            var facts: [@import("region_binding.zig").max_inputs]route.Binding = undefined;
            const count = installed.owner.input_nodes.len;
            if (count > facts.len) return error.PreparedRegionBindingChanged;
            try self.pool.regionExecutionFacts(installed.owner, facts[0..count]);
            const bound = try self.prepareProgramRegion(installed, facts[0..count]);
            for (installed.outputs, 0..) |output, index| {
                const node = output.slot.node;
                if (node >= values.len or values[node] != null) return error.PreparedRegionOutputMismatch;
                const view = try bound.take(index);
                self.native_program_view_pins[output.slot.allocation] += 1;
                self.native_program_views[node] = view;
                values[node] = view;
            }
            if (bound.workspace != null) self.native_program_view_pins[installed.workspace_allocation] += 1;
        }
        for (graph.nodes.items, 0..) |node, index| {
            if (values[index] != null or self.pool.regionForNode(@intCast(index)) != null) continue;
            const slot = self.pool.plan.slotForNode(@intCast(index)) orelse continue;
            if (slot.allocation == buffers.invalid_allocation or slot.allocation >= self.storages.len or slot.backend != cb.kind() or node.output_shape.dtype != .f32) return error.IncompleteNativeProgram;
            const view = if (node.op == .constant)
                (try self.materializeLiteral(cb, @intCast(index))) orelse return error.IncompleteNativeProgram
            else create: {
                if (slot.kind == .view and (cb.kind() == .metal or cb.kind() == .cuda) and self.hasPreparedMetadataAlias(@intCast(index))) {
                    break :create (try self.executeMetadataAlias(cb, values, @intCast(index))) orelse return error.IncompleteNativeProgram;
                }
                if (self.pool.kernels[index] == null and (node.op != .reshape or slot.kind != .view)) return error.IncompleteNativeProgram;
                if (cb.kind() == .native) if (self.pool.kernels[index]) |kernel| {
                    if (kernel.workspace_bytes != 0) return error.UnsupportedNativeProgramWorkspace;
                    for (kernel.auxiliaries) |item| if (item != null) return error.UnsupportedNativeProgramWorkspace;
                };
                const owner = (try self.storageFor(cb, 0, slot.allocation)) orelse return error.PreparedStorageUnavailable;
                break :create try self.viewForShape(cb, owner, node.output_shape);
            };
            self.native_program_views[index] = view;
            self.native_program_view_pins[slot.allocation] += 1;
            values[index] = view;
        }
        // One fixed metadata call per eligible canonical Native operation.
        // No current operand, attention/cleanup borrow or constructor capability
        // is retained. The same request allocator pays this cold metadata.
        if (@import("../ops/native_compute.zig").isCanonicalVTable(cb.vtable)) {
            var capacity: usize = 0;
            for (self.pool.kernels, 0..) |maybe, index| if (maybe) |kernel| {
                const selected = self.pool.preparedKernelRoute(@intCast(index)) orelse continue;
                if (kernel.descriptor.output_shape.dtype == .f32 and kernel.descriptor.operation != .rope and @import("assigned_kernel_route.zig").isDirect(selected)) capacity += 1;
            };
            self.native_program_calls = try self.pool.allocator.alloc(NativeCall, capacity);
            self.native_program_call_indices = try self.pool.allocator.alloc(u32, graph.nodeCount());
            @memset(self.native_program_call_indices, ml.graph.null_node);
        }
        // Cold assignment only. Inputs are stable physical headers, not values
        // read by any numerical operation during this preparation.
        for (self.pool.kernels, 0..) |maybe, index| if (maybe) |*kernel| {
            if (self.pool.plan.slotForNode(@intCast(index)) == null or self.pool.regionForNode(@intCast(index)) != null) continue;
            const selected = self.pool.preparedKernelRoute(@intCast(index)) orelse return error.MissingPreparedKernelRoute;
            var inputs: [3]CT = undefined;
            for (kernel.inputs[0..kernel.descriptor.input_count], 0..) |node, i| inputs[i] = values[node] orelse return error.MissingValue;
            const output_storage = self.storages[kernel.output_allocation] orelse return error.PreparedStorageUnavailable;
            var assigned = try self.assignedOutput(@intCast(index), output_storage);
            var invocation = kernels.Invocation{ .descriptor = &kernel.descriptor, .inputs = inputs[0..kernel.descriptor.input_count], .output = self.native_program_views[index], .prepared_route = selected, .assigned_output = &assigned, .host_workspace = self.host_workspace[0..kernel.host_workspace_bytes] };
            if (self.program_resources.len != 0) {
                const resource = &self.program_resources[index];
                if (kernel.workspace_bytes != 0) {
                    if (kernel.workspace_bytes % @sizeOf(f32) != 0) return error.UnsupportedPhysicalTensorView;
                    const allocation = self.pool.workspace_allocations[kernel.backend_index];
                    const scratch = (try self.storageFor(cb, kernel.backend_index, allocation)) orelse return error.PreparedStorageUnavailable;
                    const make = cb.vtable.kernels.?.physicalTensorView orelse return error.UnsupportedPhysicalTensorView;
                    resource.workspace = (try make(cb.ptr, .{ .storage = scratch, .shape = &.{@intCast(kernel.workspace_bytes / @sizeOf(f32))} })) orelse return error.UnsupportedPhysicalTensorView;
                    self.native_program_view_pins[allocation] += 1;
                }
                for (kernel.auxiliaries) |maybe_auxiliary| {
                    const auxiliary = maybe_auxiliary orelse break;
                    const lease = (try self.storageFor(cb, kernel.backend_index, auxiliary.allocation)) orelse return error.AuxiliaryStorageUnavailable;
                    if (auxiliary.requirement.role == .bf16_mirror) if (self.pool.selection) |*selection| try lease.bindAllocationSlot(auxiliary.allocation, selection.epoch, @intCast(self.pool.plan.allocations[auxiliary.allocation].byte_size));
                    const tensor = try self.viewForShape(cb, lease, auxiliary.requirement.shape);
                    resource.auxiliaries[resource.auxiliary_count] = .{ .role = auxiliary.requirement.role, .tensor = tensor };
                    resource.auxiliary_count += 1;
                    self.native_program_view_pins[auxiliary.allocation] += 1;
                }
                invocation.workspace = resource.workspace;
                invocation.auxiliaries = resource.auxiliaries[0..resource.auxiliary_count];
            }
            self.assigned[index] = try selected.prepareAssigned(.{ .allocator = self.pool.allocator, .invocation = &invocation, .output = assigned.slot });
            if (cb.kind() == .cuda and selected.vtable.prepare_assigned != null and self.assigned[index] == null) return error.UnsupportedDenseSchedule;
            if (@import("build_options").enable_native and self.assigned[index] == null and self.native_program_call_indices.len != 0) {
                var program_invocation = invocation;
                const stored_kernel = &self.pool.kernels[index].?;
                program_invocation.operator_plan = if (stored_kernel.operator_plan) |*plan| plan else null;
                if (try @import("../ops/native_compute.zig").NativeCompute.PreparedProgramCall.prepare(cb, program_invocation, output_storage)) |program| {
                    if (self.native_program_call_count == self.native_program_calls.len) return error.InvalidNativeProgramPreparation;
                    self.native_program_calls[self.native_program_call_count] = .{ .program = program, .inputs = kernel.inputs, .count = kernel.descriptor.input_count, .output_allocation = kernel.output_allocation };
                    self.native_program_call_indices[index] = std.math.cast(u32, self.native_program_call_count) orelse return error.InvalidNativeProgramPreparation;
                    self.native_program_call_count += 1;
                }
            }
        };
    }
    fn clearNativeProgramViews(self: *Frame, cleanup: @import("cleanup_context.zig").Context) void {
        for (self.program_regions) |*maybe| if (maybe.*) |*bound| bound.deinitWithCleanup(cleanup);
        self.pool.allocator.free(self.program_regions);
        self.program_regions = &.{};
        for (self.program_resources) |resource| {
            for (resource.auxiliaries[0..resource.auxiliary_count]) |auxiliary| self.pool.backends[0].freeWithCleanup(auxiliary.tensor, cleanup);
            if (resource.workspace) |workspace| self.pool.backends[0].freeWithCleanup(workspace, cleanup);
        }
        self.pool.allocator.free(self.program_resources);
        self.program_resources = &.{};
        // These calls borrow the views/route/Lease below; destroy their pure
        // metadata first, while the Frame still owns every referenced endpoint.
        self.pool.allocator.free(self.native_program_calls);
        self.native_program_calls = &.{};
        self.pool.allocator.free(self.native_program_call_indices);
        self.native_program_call_indices = &.{};
        self.native_program_call_count = 0;
        const views = self.native_program_views;
        self.native_program_views = &.{};
        var remaining = views.len;
        while (remaining != 0) {
            remaining -= 1;
            if (views[remaining]) |view| self.pool.backends[0].freeWithCleanup(view, cleanup);
        }
        if (views.len != 0) self.pool.allocator.free(views);
        if (self.native_program_view_pins.len != 0) self.pool.allocator.free(self.native_program_view_pins);
        self.native_program_view_pins = &.{};
    }

    pub fn execute(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId, rope_position: ?usize) !?CT {
        return self.executeWithAttention(cb, values, id, rope_position, null);
    }
    pub fn executeWithAttention(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId, rope_position: ?usize, attention: ?*const ops.AttentionContext) !?CT {
        return self.executeProgram(cb, values, id, rope_position, attention, false);
    }
    /// Two adjacent original pair outputs, already described by the same
    /// logical graph/Analysis. The private authored schedule selects this group;
    /// neither member may also execute through the individual step loop.
    pub fn executeNativeLinearPair(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, first: NodeId, second: NodeId, current: @import("cleanup_context.zig").Context) ![2]CT {
        return self.nativeLinearPair(cb, values, first, second, current, true);
    }
    pub fn validateNativeLinearPair(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, first: NodeId, second: NodeId, current: @import("cleanup_context.zig").Context) !void {
        _ = try self.nativeLinearPair(cb, values, first, second, current, false);
    }
    fn nativeLinearPair(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, first: NodeId, second: NodeId, current: @import("cleanup_context.zig").Context, launch: bool) ![2]CT {
        if (self.native_program_views.len == 0 or self.pool.backends.len != 1 or self.pool.backends[0].ptr != cb.ptr or self.pool.backends[0].vtable != cb.vtable or first == second) return error.UnpreparedNativeProgramViews;
        const ids = [_]NodeId{ first, second };
        var inputs: [2][3]CT = undefined;
        var assigned: [2]route.AssignedOutput = undefined;
        var invocations: [2]kernels.Invocation = undefined;
        var results: [2]CT = undefined;
        for (ids, 0..) |id, i| {
            const kernel = if (self.pool.kernels[id]) |*value| value else return error.MissingPreparedKernelRoute;
            if (kernel.descriptor.operation != .linear or kernel.descriptor.operation.linear.bias or kernel.descriptor.input_count != 2 or kernel.workspace_bytes != 0) return error.UnsupportedNativeProgramWorkspace;
            for (kernel.auxiliaries) |item| if (item != null) return error.UnsupportedNativeProgramWorkspace;
            if (self.assigned[id] != null) return error.UnsupportedNativeProgramWorkspace;
            for (kernel.inputs[0..2], 0..) |node, position| inputs[i][position] = values[node] orelse return error.MissingValue;
            const output_storage = self.storages[kernel.output_allocation] orelse return error.PreparedStorageUnavailable;
            assigned[i] = try self.assignedOutput(id, output_storage);
            results[i] = self.native_program_views[id] orelse return error.UnpreparedNativeProgramViews;
            if (kernel.host_workspace_bytes > self.host_workspace.len) return error.MissingAssignedHostWorkspace;
            invocations[i] = .{ .host_workspace = self.host_workspace[0..kernel.host_workspace_bytes], .descriptor = &kernel.descriptor, .operator_plan = if (kernel.operator_plan) |*plan| plan else null, .prepared_route = self.pool.preparedKernelRoute(id) orelse return error.MissingPreparedKernelRoute, .assigned_output = &assigned[i], .inputs = inputs[i][0..2], .output = results[i] };
        }
        if (launch) {
            if (invocations[0].host_workspace.len != 0) {
                if (!self.host_workspace_fresh) self.stats.reused_allocations += 1;
                self.host_workspace_fresh = false;
            }
            try @import("../ops/native_compute.zig").NativeCompute.runAssignedLinearPair(cb, invocations[0], invocations[1], current);
            self.stats.dispatches += 1;
        } else try @import("../ops/native_compute.zig").NativeCompute.validateAssignedLinearPair(cb, invocations[0], invocations[1], current);
        return results;
    }

    fn nativeProgramCall(self: *Frame, id: NodeId) ?*NativeCall {
        if (id >= self.native_program_call_indices.len) return null;
        const index = self.native_program_call_indices[id];
        if (index == ml.graph.null_node or index >= self.native_program_call_count) return null;
        return &self.native_program_calls[index];
    }
    pub fn executeNativeProgram(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId, rope_position: ?usize, attention: *const ops.AttentionContext) !CT {
        if (cb.kind() != .native) return error.UnpreparedNativeProgramViews;
        return self.executePreparedProgram(cb, values, id, rope_position, attention);
    }
    pub fn executePreparedProgram(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId, rope_position: ?usize, attention: *const ops.AttentionContext) !CT {
        if (comptime @import("build_options").enable_wasm) return error.UnpreparedNativeProgramViews;
        if (self.native_program_views.len == 0 or !@import("dense_decoder_backend.zig").available(cb)) return error.UnpreparedNativeProgramViews;
        if (!self.in_use or self.retired or self.scope_backends != 1) return error.InvalidNativeProgramExecution;
        if (self.native_program_storage_sealed) if (self.nativeProgramCall(id)) |call| {
            // All current values and provider identity are receiving facts.
            // Private output/descriptor/resources remain owned by this Frame;
            // no generic SDK/view/scratch discovery is repeated per operation.
            if (!self.in_use or self.retired or self.scope_backends != 1) return error.InvalidNativeProgramExecution;
            if (self.pool.plan.slotForNode(id) == null) return error.InactivePhysicalNode;
            const selected = self.pool.preparedKernelRoute(id) orelse return error.MissingPreparedKernelRoute;
            if (selected != call.program.selected) return error.PreparedKernelBindingChanged;
            if (self.pool.plan.allocationById(call.output_allocation) == null or self.storages[call.output_allocation] != call.program.storage) return error.PreparedStorageUnavailable;
            var inputs: [3]CT = undefined;
            for (call.inputs[0..call.count], 0..) |node, index| inputs[index] = values[node] orelse return error.MissingValue;
            const output = self.native_program_views[id] orelse return error.UnpreparedNativeProgramViews;
            if (!try call.program.run(cb, inputs[0..call.count], output, attention, self.host_input_generation)) return error.PreparedKernelBindingChanged;
            self.stats.reused_allocations += 1;
            if (call.program.workspace.len != 0) {
                if (!self.host_workspace_fresh) self.stats.reused_allocations += 1;
                self.host_workspace_fresh = false;
            }
            self.stats.dispatches += 1;
            return output;
        };
        return (try self.executeProgram(cb, values, id, rope_position, attention, true)) orelse error.IncompleteNativeProgram;
    }
    pub fn executePreparedAddNorm(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, add: NodeId, norm: NodeId, inputs: [2]CT) ![2]CT {
        if (!self.in_use or self.retired or self.scope_backends != 1 or cb.kind() != .metal)
            return error.InvalidNativeProgramExecution;
        const kernel = self.pool.kernels[add] orelse return error.MissingPreparedKernelRoute;
        const selected = self.pool.backends[kernel.backend_index];
        if (selected.ptr != cb.ptr or selected.vtable != cb.vtable) return error.PreparedKernelBindingChanged;
        const lease = self.storages[kernel.output_allocation] orelse return error.PreparedStorageUnavailable;
        const sum = self.native_program_views[add] orelse return error.UnpreparedNativeProgramViews;
        if (values[add] != sum) return error.PreparedKernelBindingChanged;
        const residual = kernels.ResidualAdd{ .inputs = inputs, .authority = try self.assignedOutput(add, lease) };
        const output = (try self.executeProgramWithResidual(cb, values, norm, null, null, true, &residual, null)) orelse return error.IncompleteNativeProgram;
        return .{ sum, output };
    }

    pub fn preparedOutputView(self: *const Frame, node: NodeId) ?CT {
        if (node >= self.native_program_views.len) return null;
        return self.native_program_views[node];
    }

    fn executeProgram(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId, rope_position: ?usize, attention: ?*const ops.AttentionContext, cached: bool) !?CT {
        return self.executeProgramWithResidual(cb, values, id, rope_position, attention, cached, null, null);
    }
    /// A linear and the activation that only consumes it, as one call on
    /// the linear's prepared output (Metal). The activation node's own
    /// output view is not written; its value is the linear's view.
    pub fn executePreparedLinearActivation(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, linear: NodeId, activation: u8) !CT {
        if (!self.in_use or self.retired or self.scope_backends != 1 or cb.kind() != .metal)
            return error.InvalidNativeProgramExecution;
        return (try self.executeProgramWithResidual(cb, values, linear, null, null, true, null, activation)) orelse error.IncompleteNativeProgram;
    }
    fn executeProgramWithResidual(self: *Frame, cb: *const ops.ComputeBackend, values: []const ?CT, id: NodeId, rope_position: ?usize, attention: ?*const ops.AttentionContext, cached: bool, residual: ?*const kernels.ResidualAdd, epilogue_activation: ?u8) !?CT {
        if (self.pool.plan.slotForNode(id) == null) return error.InactivePhysicalNode;
        if (cached and self.pool.kernels[id] == null) return self.native_program_views[id] orelse error.IncompleteNativeProgram;
        if (!cached) if (try self.materializeLiteral(cb, id)) |literal| return literal;
        if (!cached) if (try self.executeMetadataAlias(cb, values, id)) |alias| return alias;
        if (id >= self.pool.kernels.len) return null;
        const kernel = if (self.pool.kernels[id]) |*value| value else return null;
        if (cached and self.program_resources.len == 0) {
            if (kernel.workspace_bytes != 0) return error.UnsupportedNativeProgramWorkspace;
            for (kernel.auxiliaries) |item| if (item != null) return error.UnsupportedNativeProgramWorkspace;
        }
        var positioned: kernels.Descriptor = undefined;
        const descriptor = if (kernel.descriptor.operation == .rope and rope_position != null) blk: {
            positioned = kernel.descriptor;
            positioned.operation.rope = try positioned.operation.rope.withPosition(rope_position.?);
            break :blk &positioned;
        } else &kernel.descriptor;
        const index = kernel.backend_index;
        const selected = self.pool.backends[index];
        if (selected.ptr != cb.ptr or selected.vtable != cb.vtable) return null;
        const functions = cb.vtable.kernels orelse return null;
        const run = functions.runAssignedKernel orelse return null;
        const view = functions.physicalTensorView orelse return null;
        var inputs: [3]CT = undefined;
        for (kernel.inputs[0..descriptor.input_count], 0..) |input, input_index| inputs[input_index] = values[input] orelse return error.MissingValue;
        const selected_route = self.pool.preparedKernelRoute(id);
        var issued_inputs: [3]?route.AssignedInput = @splat(null);
        const issue_inputs = if (selected_route) |owned| owned.vtable.host_input_constraint != null else false;
        if (issue_inputs) for (kernel.inputs[0..descriptor.input_count], 0..) |input_node, position| {
            const input_allocation = if (self.pool.hostInputIndex(input_node)) |host_index| self.pool.host_input_plans[host_index].allocation else if (cb.kind() == .metal) self.pool.deviceInputAllocation(input_node) else null;
            if (input_allocation) |allocation| {
                const owner = self.storages[allocation] orelse return error.MissingCurrentHostIndexProof;
                const authority = if (owner.slot_authority) |*slot| slot.token() else return error.MissingCurrentHostIndexProof;
                issued_inputs[position] = .{ .node = input_node, .lease_identity = @intFromPtr(owner), .authority = authority, .generation = self.host_input_generation };
            }
        };
        const request = kernels.Invocation{ .residual_add = residual, .epilogue_activation = epilogue_activation, .attention = attention, .input_generation = self.host_input_generation, .assigned_inputs = if (issue_inputs) &issued_inputs else null, .prepared_route = selected_route, .descriptor = descriptor, .operator_plan = if (kernel.operator_plan) |*plan| plan else null, .inputs = inputs[0..descriptor.input_count] };
        // A sealed canonical program already owns its output views and
        // resources. Its bound call validates the current operands and their
        // destination before dispatch. Generic/allocating routes still probe.
        const canonical_native = if (comptime @import("build_options").enable_native)
            @import("../ops/native_compute.zig").isCanonicalVTable(cb.vtable)
        else
            false;
        const sealed_metal = if (comptime @import("build_options").enable_metal)
            self.native_program_storage_sealed and selected_route != null and @import("../ops/metal_compute.zig").MetalCompute.isCanonicalVTable(cb.vtable)
        else
            false;
        const probe = !cached or !(canonical_native or sealed_metal);
        if (probe and !try run(cb.ptr, request)) {
            if (selected_route != null) return error.PreparedKernelBindingChanged;
            return null;
        }
        self.invalidateManagedTerminalEvidence();
        const output_storage = (try self.storageFor(cb, index, kernel.output_allocation)) orelse {
            if (selected_route != null) return error.PreparedStorageUnavailable;
            return null;
        };
        const output = if (cached) self.native_program_views[id] orelse return error.UnpreparedNativeProgramViews else try self.viewForShape(cb, output_storage, descriptor.output_shape);
        errdefer if (!cached) cb.free(output);
        var bound = request;
        bound.output = output;
        if (kernel.host_workspace_bytes != 0) {
            if (kernel.host_workspace_bytes > self.host_workspace.len) return error.MissingAssignedHostWorkspace;
            bound.host_workspace = self.host_workspace[0..kernel.host_workspace_bytes];
            if (!self.host_workspace_fresh) self.stats.reused_allocations += 1;
            self.host_workspace_fresh = false;
        }
        if (kernel.workspace_bytes != 0) {
            if (cached) {
                if (id >= self.program_resources.len) return error.UnpreparedNativeProgramStorage;
                bound.workspace = self.program_resources[id].workspace orelse return error.UnpreparedNativeProgramStorage;
            } else {
                const scratch = (try self.storageFor(cb, index, self.pool.workspace_allocations[index])) orelse {
                    if (selected_route != null) return error.PreparedStorageUnavailable;
                    cb.free(output);
                    return null;
                };
                bound.workspace = (try view(cb.ptr, .{ .storage = scratch, .shape = &.{@intCast(kernel.workspace_bytes / @sizeOf(f32))} })) orelse return error.UnsupportedPhysicalTensorView;
            }
        }
        defer if (!cached) if (bound.workspace) |workspace| cb.free(workspace);
        var auxiliary_bindings: [kernels.max_auxiliaries]kernels.AuxiliaryBinding = undefined;
        var auxiliary_count: usize = 0;
        defer if (!cached) for (auxiliary_bindings[0..auxiliary_count]) |binding| cb.free(binding.tensor);
        if (cached and self.program_resources.len != 0) {
            const resource = &self.program_resources[id];
            for (resource.auxiliaries[0..resource.auxiliary_count], 0..) |binding, i| auxiliary_bindings[i] = binding;
            auxiliary_count = resource.auxiliary_count;
        } else for (kernel.auxiliaries) |maybe_auxiliary| {
            const auxiliary = maybe_auxiliary orelse break;
            const allocation = (try self.storageFor(cb, index, auxiliary.allocation)) orelse return error.AuxiliaryStorageUnavailable;
            if (auxiliary.requirement.role == .bf16_mirror) if (self.pool.selection) |*selection| {
                try allocation.bindAllocationSlot(auxiliary.allocation, selection.epoch, @intCast(self.pool.plan.allocations[auxiliary.allocation].byte_size));
            };
            const tensor = try self.viewForShape(cb, allocation, auxiliary.requirement.shape);
            auxiliary_bindings[auxiliary_count] = .{ .role = auxiliary.requirement.role, .tensor = tensor };
            auxiliary_count += 1;
        }
        bound.auxiliaries = auxiliary_bindings[0..auxiliary_count];
        var output_authority: route.AssignedOutput = undefined;
        if (selected_route) |selected_owner| {
            output_authority = try self.assignedOutput(id, output_storage);
            bound.assigned_output = &output_authority;
            const assignment = route.PrepareAssigned{ .allocator = self.pool.allocator, .invocation = &bound, .output = output_authority.slot };
            if (self.assigned[id]) |resources| {
                try resources.validate(resources.context, assignment);
            } else if (!cached) self.assigned[id] = try selected_owner.prepareAssigned(assignment);
            if (self.assigned[id]) |*resources| bound.prepared_resources = resources;
        }
        if (!try run(cb.ptr, bound)) {
            // Canonical Native declines before output writes. Preserve the
            // original unbound probe's error for an invalid current input.
            if (!probe) {
                if (selected_route != null) return error.PreparedKernelBindingChanged;
                return null;
            }
            return error.AssignedKernelDeclinedAfterBinding;
        }
        self.stats.dispatches += 1;
        return output;
    }
};

test "prepared physical frame metadata allocation failures release every owner" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    const Case = struct {
        fn run(allocator: std.mem.Allocator) !void {
            const allocations = [_]buffers.PhysicalAllocation{
                .{ .id = 0, .kind = .tensor, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 1, .reusable = true },
                .{ .id = 1, .kind = .workspace, .backend = .native, .storage = .host_dense, .byte_size = 24, .first_use = 0, .last_use = 1, .reusable = true },
            };
            const ledger = try accounting.Ledger.create(allocator);
            defer ledger.release();
            const inputs = [_]ReplayInput{.{ .node = 0, .shape = ml.graph.Shape.init(.f32, &.{4}) }};
            // Only the count is read during metadata construction. No device
            // carrier, allocation or ingress proof is created by this fixture.
            const device_inputs = [_]DeviceInputPlan{.{ .node = 0, .shape = ml.graph.Shape.init(.f32, &.{4}), .backend_index = 0, .allocation = 0, .epoch = 1 }};
            // Metadata construction never calls this borrowed backend: leases,
            // submissions and immutable handles are all initially empty.
            const backends = [_]ops.ComputeBackend{.{ .ptr = @ptrFromInt(8), .vtable = &@import("../ops/native_compute.zig").vtable_impl }};
            var pool = Pool{
                .allocator = allocator,
                .accounting = ledger,
                .host_workspace_allocation = 1,
                .plan = .{ .allocator = allocator, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = @constCast(&allocations), .transfers = &.{}, .transfer_index = .empty },
                .kernels = &.{},
                .transfers = &.{},
                .backends = @constCast(&backends),
                .workspace_allocations = &.{},
                .replay_backend = 0,
                .replay_inputs = @constCast(&inputs),
                .device_input_plans = @constCast(&device_inputs),
            };
            const frame = try Frame.create(&pool);
            frame.deinit();
            const usage = ledger.snapshot();
            try std.testing.expectEqual(@as(?u64, 0), usage.host_workspace.backing_live_bytes);
            try std.testing.expectEqual(@as(?u64, 24), usage.host_workspace.backing_peak_bytes);
            try std.testing.expectEqual(@as(u64, 1), usage.host_workspace.leases_released);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

const TestHostIngress = struct {
    const native = @import("../ops/native_compute.zig");
    var fail_write: bool = false;
    allocator: std.mem.Allocator,
    compute: *anyopaque,
    slot: route.OutputSlot,
    staging: []u8,
    fn physicalView(ctx: *anyopaque, request: ops.physical_storage.View) !?CT {
        return native.physicalTensorViewForTestTable(ctx, request, &table);
    }
    const test_kernels: ops.KernelBackend = blk: {
        var value = native.vtable_impl.kernels.?.*;
        value.implementation_table = null;
        value.acceptsImplementation = null;
        value.physicalTensorView = physicalView;
        value.hostInputRequirements = requirement;
        value.createHostInput = create;
        break :blk value;
    };
    const table: ops.ComputeBackend.VTable = blk: {
        var value = native.vtable_impl;
        value.kernels = &test_kernels;
        break :blk value;
    };
    fn requirement(_: *anyopaque, shape: ml.graph.Shape) !?host_ingress.Requirements {
        if (shape.dtype != .f32) return null;
        const n = shape.numElements() orelse return null;
        if (n <= 0) return null;
        const bytes = try std.math.mul(usize, @intCast(n), 4);
        return .{ .bytes = bytes, .host_bytes = bytes, .host_backing_bytes = bytes, .profile = 9 };
    }
    fn create(ctx: *anyopaque, request: host_ingress.Create) !?host_ingress.Upload {
        const self = try request.allocator.create(TestHostIngress);
        errdefer request.allocator.destroy(self);
        const staging = try request.allocator.alloc(u8, request.requirements.host_bytes);
        self.* = .{ .allocator = request.allocator, .compute = ctx, .slot = request.slot, .staging = staging };
        return .{ .context = self, .implementation = request.implementation, .requirements = request.requirements, .slot = request.slot, .vtable = &upload_table };
    }
    const upload_table = host_ingress.Upload.VTable{ .write = write, .deinit = deinit };
    fn write(ctx: *anyopaque, output: CT, assigned: route.AssignedOutput, bytes: []const u8) !void {
        const self: *TestHostIngress = @ptrCast(@alignCast(ctx));
        if (self.slot.node != assigned.slot.node or self.slot.allocation != assigned.slot.allocation or self.slot.epoch != assigned.slot.epoch) return error.InvalidHostIngressAuthority;
        @memcpy(self.staging, bytes);
        if (fail_write) return error.TestHostUploadFailed;
        const backend = ops.ComputeBackend{ .ptr = self.compute, .vtable = &table };
        if (self.staging.len != 16) return error.InvalidHostIngressBinding;
        var values: [4]f32 = undefined;
        for (&values, 0..) |*value, i| value.* = std.mem.bytesToValue(f32, self.staging[i * 4 ..][0..4]);
        try backend.vtable.kernels.?.writePhysicalFloat32.?(backend.ptr, output, &values);
    }
    fn deinit(ctx: *anyopaque) void {
        const self: *TestHostIngress = @ptrCast(@alignCast(ctx));
        self.allocator.free(self.staging);
        self.allocator.destroy(self);
    }
};

test "prepared host ingress frame owner validates metadata retains outputs and unwinds every allocation failure" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    const memory = @import("../runtime/tier/memory.zig");
    const Owner = struct {
        controller: memory.AdmissionController = .{},
        current: memory.AdmissionLease = undefined,
        credit: memory.AdmissionAmounts = .{ .host_scratch_bytes = 32 },
        fn reserve(raw: *anyopaque, allocator: std.mem.Allocator, kind: ops.BackendKind, class: accounting.Class, bytes: usize) !admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return admission.fromRunLease(allocator, &self.current, .{ .controller = &self.controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 32, .combined_limit_bytes = 32 }, .check_live_memory = false, .credit = &self.credit }, kind, class, bytes);
        }
    };
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
            defer context.deinit(a);
            var cb = context.computeBackend();
            cb.vtable = &TestHostIngress.table;
            const backends = [_]ops.ComputeBackend{cb};
            const allocations = [_]buffers.PhysicalAllocation{.{ .id = 0, .kind = .input_binding, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 1, .reusable = false }};
            const input_plans = [_]HostInputPlan{.{ .node = 0, .shape = ml.graph.Shape.init(.f32, &.{4}), .backend_index = 0, .allocation = 0, .requirements = .{ .bytes = 16, .host_bytes = 16, .host_backing_bytes = 16, .profile = 9 }, .epoch = 42 }};
            const ledger = try accounting.Ledger.create(a);
            defer ledger.release();
            var pool = Pool{ .allocator = a, .accounting = ledger, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = @constCast(&allocations), .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = @constCast(&backends), .workspace_allocations = &.{}, .host_input_plans = @constCast(&input_plans) };
            var tensor = try @import("../backends/tensor.zig").Tensor.initFloat32(a, "x", &.{4}, &.{ 1, 2, 3, 4 });
            defer tensor.deinit();
            const inputs = [_]host_ingress.Input{.{ .node_id = 0, .value = &tensor }};
            try std.testing.expect(pool.supportsHostInputs(&inputs));
            const original_dtype = tensor.dtype;
            tensor.dtype = .i32;
            try std.testing.expect(!pool.supportsHostInputs(&inputs));
            tensor.dtype = original_dtype;
            const required = try pool.storageRequirement();
            defer a.free(pool.storage_requirement_bounds);
            try std.testing.expectEqual(@as(usize, 32), required.host_scratch_bytes);
            var owner = Owner{};
            defer owner.controller.deinit();
            owner.current = try owner.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 32, .combined_limit_bytes = 32 }, required, false);
            defer {
                owner.current.release();
                std.debug.assert(owner.controller.snapshot().host_scratch_bytes == 0);
            }
            const cap = admission.Capability{ .identity = .{ .controller = &owner.controller, .backend_class = .cpu }, .context = &owner, .services = &.{ .reserve = Owner.reserve } };
            const frame = try Frame.createWithAdmission(&pool, cap);
            defer frame.deinit();
            try frame.begin();
            var finished = false;
            defer if (!finished) {
                _ = frame.finish() catch {};
            };
            const bound = try frame.bindHostInputs(&inputs);
            try std.testing.expectEqual(@as(usize, 1), bound.len);
            const held = try cb.primReshape(bound[0].value, &.{ 2, 2 });
            var held_live = true;
            defer if (held_live) cb.free(held);
            frame.releaseHostInputs();
            _ = try frame.finish();
            finished = true;
            try std.testing.expect((try frame.reusableCredit(null, null)) == null);
            const values = try cb.toFloat32(held, a);
            defer a.free(values);
            try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values);
            try std.testing.expectEqual(@as(?u64, 16), ledger.snapshot().host_workspace.backing_live_bytes);
            try std.testing.expectEqual(@as(usize, 32), owner.controller.snapshot().host_scratch_bytes);
            try std.testing.expectEqual(@as(usize, 0), owner.current.amounts.host_scratch_bytes);
            cb.free(held);
            held_live = false;
            var refined = required;
            const warm = (try frame.reusableCredit(cap.identity, &refined)) orelse return error.MissingWarmIngressCredit;
            try std.testing.expectEqual(@as(usize, 32), warm.host_scratch_bytes);
            try std.testing.expectEqual(@as(usize, 32), refined.host_scratch_bytes);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "prepared ingress cancellation and confirmed faults reuse or reclaim exact quota before retry" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    const Owner = struct {
        controller: memory.AdmissionController = .{},
        current: memory.AdmissionLease = undefined,
        credit: memory.AdmissionAmounts = .{},
        fn reserve(raw: *anyopaque, allocator: std.mem.Allocator, kind: ops.BackendKind, class: accounting.Class, bytes: usize) !admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return admission.fromRunLease(allocator, &self.current, .{ .controller = &self.controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 64, .combined_limit_bytes = 64 }, .check_live_memory = false, .credit = &self.credit }, kind, class, bytes);
        }
    };
    const Fence = struct {
        fail_wait: bool = false,
        fail_record: bool = false,
        fn record(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail_record) return error.FenceRecordFailed;
        }
        fn wait(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail_wait) return error.FenceWaitFailed;
        }
        fn before(_: *anyopaque) !void {}
        fn deinit(_: *anyopaque) void {}
        const table = storage.Completion.VTable{ .record = record, .before_reuse = before, .wait = wait, .deinit = deinit };
    };
    const Cancel = struct {
        checks: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.checks == 2) return error.Cancelled;
        }
    };
    for ([_]bool{ false, true }) |fault| {
        var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
        defer context.deinit(a);
        var cb = context.computeBackend();
        cb.vtable = &TestHostIngress.table;
        const backends = [_]ops.ComputeBackend{cb};
        const allocations = [_]buffers.PhysicalAllocation{
            .{ .id = 0, .kind = .input_binding, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 1, .reusable = false },
            .{ .id = 1, .kind = .input_binding, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 1, .reusable = false },
        };
        const plans = [_]HostInputPlan{
            .{ .node = 0, .shape = ml.graph.Shape.init(.f32, &.{4}), .backend_index = 0, .allocation = 0, .requirements = .{ .bytes = 16, .host_bytes = 16, .host_backing_bytes = 16, .profile = 9 }, .epoch = 42 },
            .{ .node = 1, .shape = ml.graph.Shape.init(.f32, &.{4}), .backend_index = 0, .allocation = 1, .requirements = .{ .bytes = 16, .host_bytes = 16, .host_backing_bytes = 16, .profile = 9 }, .epoch = 42 },
        };
        var owner = Owner{};
        defer owner.controller.deinit();
        var lease_live = false;
        defer if (lease_live) owner.current.release();
        var fence = Fence{};
        var pool = Pool{ .allocator = a, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = @constCast(&allocations), .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = @constCast(&backends), .workspace_allocations = &.{}, .host_input_plans = @constCast(&plans) };
        defer {
            TestHostIngress.fail_write = false;
            fence.fail_wait = false;
            fence.fail_record = false;
            for (pool.frames.items) |frame| {
                if (frame.scope_backends != 0) {
                    _ = frame.finish() catch {};
                }
                frame.deinit();
            }
            pool.frames.deinit(a);
            a.free(pool.storage_requirement_bounds);
        }
        const required = try pool.storageRequirement();
        try std.testing.expectEqual(@as(usize, 64), required.host_scratch_bytes);
        var tensor = try @import("../backends/tensor.zig").Tensor.initFloat32(a, "x", &.{4}, &.{ 1, 2, 3, 4 });
        defer tensor.deinit();
        const inputs = [_]host_ingress.Input{ .{ .node_id = 0, .value = &tensor }, .{ .node_id = 1, .value = &tensor } };
        const cap = admission.Capability{ .identity = .{ .controller = &owner.controller, .backend_class = .cpu }, .context = &owner, .services = &.{ .reserve = Owner.reserve } };
        owner.current = try owner.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 64, .combined_limit_bytes = 64 }, required, false);
        lease_live = true;
        owner.credit = required;
        const first = (try pool.acquireWithAdmission(cap)).?;
        try first.begin();
        if (fault) {
            TestHostIngress.fail_write = true;
            try std.testing.expectError(error.TestHostUploadFailed, first.bindHostInputs(&inputs));
            TestHostIngress.fail_write = false;
        } else {
            var cancelled = Cancel{};
            const control = @import("../execution_control.zig").InferenceExecutionControl{ .ptr = &cancelled, .check_fn = Cancel.check };
            try std.testing.expectError(error.Cancelled, first.bindHostInputsWithControl(&inputs, control));
        }
        first.completions[0] = .{ .ptr = &fence, .vtable = &Fence.table };
        _ = try first.finish();
        owner.current.release();
        lease_live = false;
        try std.testing.expectEqual(@as(usize, 32), owner.controller.snapshot().host_scratch_bytes);
        var claim: ?FrameClaim = null;
        defer if (claim) |*held| held.release();
        if (fault) {
            try std.testing.expectError(error.ResourceTemporarilyUnavailable, owner.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 64, .combined_limit_bytes = 64 }, required, false));
            fence.fail_wait = true;
            try std.testing.expectError(error.FenceWaitFailed, pool.reclaimRetiredFrames());
            try std.testing.expectEqual(@as(usize, 1), pool.frames.items.len);
            try std.testing.expectEqual(@as(usize, 32), owner.controller.snapshot().host_scratch_bytes);
            fence.fail_wait = false;
            try std.testing.expect(try pool.reclaimRetiredFrames());
            try std.testing.expectEqual(@as(usize, 0), owner.controller.snapshot().host_scratch_bytes);
        } else {
            try std.testing.expect(!try pool.reclaimRetiredFrames());
            claim = try pool.claimWarm(cap.identity);
            try std.testing.expectEqual(@as(usize, 32), claim.?.credit.host_scratch_bytes);
        }
        const increment = required.host_scratch_bytes - (if (claim) |held| held.credit.host_scratch_bytes else 0);
        owner.current = try owner.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 64, .combined_limit_bytes = 64 }, .{ .host_scratch_bytes = increment }, false);
        lease_live = true;
        owner.credit = .{ .host_scratch_bytes = increment };
        const retry = (try pool.acquirePrepared(cap, if (claim) |*held| held else null)).?;
        try retry.begin();
        const bound = try retry.bindHostInputs(&inputs);
        const held_output = try cb.primReshape(bound[0].value, &.{ 2, 2 });
        var held_live = true;
        defer if (held_live) cb.free(held_output);
        retry.completions[0] = .{ .ptr = &fence, .vtable = &Fence.table };
        fence.fail_record = true;
        try std.testing.expectError(error.FenceRecordFailed, retry.finish());
        fence.fail_record = false;
        owner.current.release();
        lease_live = false;
        try std.testing.expectEqual(@as(usize, 64), owner.controller.snapshot().host_scratch_bytes);
        try std.testing.expect(try pool.reclaimRetiredFrames());
        try std.testing.expectEqual(@as(usize, 16), owner.controller.snapshot().host_scratch_bytes);
        const actual = try cb.toFloat32(held_output, a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, actual);
        cb.free(held_output);
        held_live = false;
        try std.testing.expectEqual(@as(usize, 0), owner.controller.snapshot().host_scratch_bytes);
    }
}

const RegionFrameFixture = struct {
    const native = @import("../ops/native_compute.zig");
    fn policy(_: *anyopaque) !?u64 {
        return 11;
    }
    fn physicalView(ctx: *anyopaque, request: ops.physical_storage.View) !?CT {
        return native.physicalTensorViewForTestTable(ctx, request, &test_backend_table);
    }
    const test_kernels = blk: {
        var value = native.vtable_impl.kernels.?.*;
        value.implementation_table = null;
        value.acceptsImplementation = null;
        value.physicalTensorView = physicalView;
        value.regionPolicyKey = policy;
        break :blk value;
    };
    const test_backend_table: ops.ComputeBackend.VTable = blk: {
        var value = native.vtable_impl;
        value.kernels = &test_kernels;
        break :blk value;
    };
    backend: ops.ComputeBackend,
    references: usize = 0,
    tickets: usize = 0,
    drains: usize = 0,
    dispatches: usize = 0,
    ready: bool = true,
    fail_encode: bool = false,
    fn retain(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.references += 1;
    }
    fn release(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        std.debug.assert(self.references != 0);
        self.references -= 1;
    }
    fn claimValidate(raw: *anyopaque, request: @import("region_route.zig").Validate) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (request.payload_claim == null or request.payload_claim.?.resource.context != @as(*anyopaque, @ptrCast(self)) or self.references == 0) return error.InvalidPreparedRegionClaim;
    }
    fn transfer(raw: *anyopaque, request: @import("region_route.zig").Submission) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (request.outcome != .completed_or_enqueued) return error.PreparedRegionCompletionUncertain;
        // Simulate the independent ticket already installed by the numerical
        // callback before its actual command-buffer submission.
        if (self.tickets == 0) return error.MissingRegionSubmissionTicket;
    }
    fn drain(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.drains += 1;
        self.complete();
    }
    fn complete(self: *@This()) void {
        while (self.tickets != 0) {
            self.tickets -= 1;
            release(self);
        }
    }
    const claim_table = @import("region_route.zig").PayloadClaim.VTable{ .validate = claimValidate, .transfer_to_submission = transfer, .drain = drain };
    fn claim(self: *@This()) @import("region_route.zig").PayloadClaim {
        retain(self);
        return .{ .key = 7, .resource = .{ .context = self, .retain_fn = retain, .release_fn = release }, .vtable = &claim_table };
    }
    fn matches(raw: *anyopaque, request: @import("region_route.zig").Validate) bool {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (request.payload_claim) |held| return held.resource.context == @as(*anyopaque, @ptrCast(self)) and held.held;
        return self.ready;
    }
    fn validate(_: *anyopaque, _: @import("region_route.zig").Validate) !void {}
    fn dispatch(raw: *anyopaque, request: @import("region_route.zig").Invocation) !@import("region_route.zig").Outcome {
        const self: *@This() = @ptrCast(@alignCast(raw));
        // The ticket precedes numerical work, including a deliberately failing
        // encoder. A post-dispatch transfer cannot manufacture this proof.
        retain(self);
        self.tickets += 1;
        self.dispatches += 1;
        try self.backend.vtable.kernels.?.writePhysicalFloat32.?(self.backend.ptr, request.outputs[0].tensor, &.{ 1, 2, 3, 4 });
        if (self.fail_encode) return error.TestRegionEncodeFailed;
        return .completed;
    }
    fn deinit(_: *anyopaque) void {}
    const table = @import("region_route.zig").Owned.VTable{ .matches = matches, .validate = validate, .dispatch = dispatch, .deinit = deinit };
    fn run(a: std.mem.Allocator) !void {
        var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
        defer context.deinit(a);
        var cb = context.computeBackend();
        cb.vtable = &test_backend_table;
        var fixture = RegionFrameFixture{ .backend = cb };
        defer {
            fixture.complete();
            std.debug.assert(fixture.references == 0);
        }
        const shape = ml.graph.Shape.init(.f32, &.{4});
        const outputs = [_]@import("region_route.zig").Output{.{ .node = 0, .logical = shape, .bytes = 16 }};
        const owner = @import("region_route.zig").Owned{ .context = &fixture, .implementation = .{ .context = cb.ptr, .table = cb.vtable }, .key = 7, .policy_key = 11, .covered_nodes = &.{0}, .input_nodes = &.{}, .entry_node = 0, .requirements = .{ .outputs = &outputs, .payload_claim_required = true, .uncovered = .{} }, .vtable = &table };
        const mappings = [_]@import("region_binding.zig").Installed.Output{.{ .slot = .{ .node = 0, .allocation = 0, .epoch = 42, .logical = shape, .writable_bytes = 16 } }};
        const regions = [_]@import("region_binding.zig").Installed{.{ .owner = &owner, .key = 7, .backend_index = 0, .epoch = 42, .outputs = &mappings, .workspace_allocation = buffers.invalid_allocation, .workspace_bytes = 0, .host_workspace_bytes = 0 }};
        const allocations = [_]buffers.PhysicalAllocation{.{ .id = 0, .kind = .tensor, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 0, .reusable = true }};
        const backends = [_]ops.ComputeBackend{cb};
        var pool = Pool{ .allocator = a, .regions = @constCast(&regions), .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = @constCast(&allocations), .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = @constCast(&backends), .workspace_allocations = &.{} };
        const frame = try Frame.create(&pool);
        defer frame.deinit();
        frame.region_claims[0] = fixture.claim();
        fixture.ready = false; // queued eviction cannot revoke admitted pins
        var bound = try frame.executeRegion(&regions[0], &.{}, &.{});
        defer bound.deinit();
        const view_request = ops.physical_storage.View{ .storage = frame.storages[0].?, .shape = &.{4} };
        try std.testing.expectError(error.ForeignPhysicalExecutionScope, native.vtable_impl.kernels.?.physicalTensorView.?(cb.ptr, view_request));
        try std.testing.expectError(error.ForeignPhysicalExecutionScope, TestHostIngress.physicalView(cb.ptr, view_request));
        try std.testing.expectError(error.ForeignPhysicalExecutionScope, physicalView(&fixture, view_request));
        const held = try bound.take(0);
        var held_live = true;
        defer if (held_live) cb.free(held);
        _ = try frame.finish();
        try std.testing.expectEqual(@as(usize, 1), fixture.references);
        try std.testing.expectEqual(@as(usize, 0), fixture.drains);
        try std.testing.expect(frame.region_claims[0] == null);
        fixture.complete();
        const values = try cb.toFloat32(held, a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values);
        cb.free(held);
        held_live = false;
        // Reuse the same admitted addresses for a committed numerical failure.
        frame.in_use = true;
        frame.region_claims[0] = fixture.claim();
        fixture.fail_encode = true;
        if (frame.executeRegion(&regions[0], &.{}, &.{})) |unexpected| {
            var value = unexpected;
            value.deinit();
            return error.TestUnexpectedResult;
        } else |err| switch (err) {
            error.TestRegionEncodeFailed => {},
            else => return err,
        }
        try std.testing.expect(frame.retired and frame.region_claims[0] != null);
        _ = try frame.finish();
        try std.testing.expectEqual(@as(usize, 1), fixture.drains);
        try std.testing.expectEqual(@as(usize, 0), fixture.references);
        try std.testing.expectEqual(@as(usize, 2), fixture.dispatches);
    }
};

test "frozen region frame pins transfer to completion and uncertain errors drain without replay" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    try RegionFrameFixture.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, RegionFrameFixture.run, .{});
}

test "shared host arena shrinks obsolete kernels while preserving real region preparation scratch" {
    const a = std.testing.allocator;
    const region = @import("region_route.zig");
    const binding = @import("region_binding.zig");
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    var cb = context.computeBackend();
    cb.vtable = &RegionFrameFixture.test_backend_table;
    const Consumer = struct {
        backend: ops.ComputeBackend,
        fn matches(_: *anyopaque, _: region.Validate) bool {
            return true;
        }
        fn validate(_: *anyopaque, _: region.Validate) !void {}
        fn prepare(_: *anyopaque, invocation: region.Invocation) !?region.AssignedResources {
            try std.testing.expectEqual(@as(usize, 24), invocation.host_workspace.len);
            invocation.host_workspace[23] = 42;
            invocation.host_workspace[15] = invocation.host_workspace[23];
            return null;
        }
        fn dispatch(raw: *anyopaque, invocation: region.Invocation) !region.Outcome {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u8, 42), invocation.host_workspace[15]);
            const seed: f32 = @floatFromInt(invocation.host_workspace[15]);
            try self.backend.vtable.kernels.?.writePhysicalFloat32.?(self.backend.ptr, invocation.outputs[0].tensor, &.{ seed, seed + 1, seed + 2, seed + 3 });
            return .completed;
        }
        fn deinit(_: *anyopaque) void {}
        const functions = region.Owned.VTable{ .matches = matches, .validate = validate, .prepare_assigned = prepare, .dispatch = dispatch, .deinit = deinit };
    };
    var consumer = Consumer{ .backend = cb };
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const outputs = [_]region.Output{.{ .node = 0, .logical = shape, .bytes = 16 }};
    const owner = region.Owned{ .context = &consumer, .implementation = .{ .context = cb.ptr, .table = cb.vtable }, .key = 7, .policy_key = 11, .covered_nodes = &.{0}, .input_nodes = &.{}, .entry_node = 0, .requirements = .{ .outputs = &outputs, .dispatch_workspace = .{ .host_byte_size = 16 }, .preparation_workspace = .{ .host_byte_size = 24 }, .uncovered = .{} }, .vtable = &Consumer.functions };
    const mapping = [_]binding.Installed.Output{.{ .slot = .{ .node = 0, .allocation = 0, .epoch = 42, .logical = shape, .writable_bytes = 16 } }};
    var regions = [_]binding.Installed{.{ .owner = &owner, .key = 7, .backend_index = 0, .epoch = 42, .outputs = &mapping, .workspace_allocation = buffers.invalid_allocation, .workspace_bytes = 0, .host_workspace_bytes = 24 }};
    var allocations = [_]buffers.PhysicalAllocation{ .{ .id = 0, .kind = .tensor, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 1, .reusable = false }, .{ .id = 1, .kind = .workspace, .backend = .native, .storage = .host_f32, .byte_size = 128, .first_use = 0, .last_use = 1, .reusable = false } };
    const descriptor = kernels.Descriptor{ .operation = .{ .unary = .negate }, .output_shape = shape, .input_shapes = .{ shape, undefined, undefined }, .input_count = 1 };
    var plans = [_]?KernelPlan{ .{ .descriptor = descriptor, .inputs = @splat(ml.graph.null_node), .backend_index = 0, .output_allocation = 0, .workspace_bytes = 0, .host_workspace_bytes = 80 }, .{ .descriptor = descriptor, .inputs = @splat(ml.graph.null_node), .backend_index = 0, .output_allocation = 0, .workspace_bytes = 0, .host_workspace_bytes = 16 } };
    var nodes = [_]u32{ 0, std.math.maxInt(u32) };
    var backends = [_]ops.ComputeBackend{cb};
    var pool = Pool{ .allocator = a, .owns_plan = true, .regions = &regions, .region_by_node = &nodes, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = &allocations, .transfers = &.{}, .transfer_index = .empty }, .kernels = &plans, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{}, .host_workspace_allocation = 1 };
    try pool.recomputeHostWorkspace();
    try std.testing.expectEqual(@as(u64, 24), pool.plan.allocations[1].byte_size);
    const frame = try Frame.create(&pool);
    defer frame.deinit();
    try std.testing.expectEqual(@as(usize, 24), frame.host_workspace.len);
    var result = try frame.executeRegion(&regions[0], &.{}, &.{});
    defer result.deinit();
    const values = try cb.toFloat32(result.outputs[0].tensor, a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 42, 43, 44, 45 }, values);
    _ = try frame.finish();
}

test "prepared physical CUDA replay retires the address bank after a launch error" {
    const Mock = struct {
        calls: usize = 0,
        fn begin(_: *anyopaque, _: []const ?*ops.physical_storage.Lease) !bool {
            unreachable;
        }
        fn commit(_: *anyopaque) !void {
            unreachable;
        }
        fn release(_: *anyopaque) void {
            unreachable;
        }
        fn retains(_: *anyopaque, _: *const ops.physical_storage.Lease) bool {
            unreachable;
        }
        fn launch(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return error.InvalidCudaState;
        }
        const table = ops.physical_storage.Replay.VTable{ .begin = begin, .commit = commit, .abort = release, .launch = launch, .retains = retains, .deinit = release };
    };
    var mock: Mock = .{};
    var frame: Frame = undefined;
    frame.replay = .{ .ptr = &mock, .vtable = &Mock.table };
    frame.replay_ready = true;
    frame.retired = false;
    try std.testing.expectError(error.InvalidCudaState, frame.launchCommittedReplay());
    try std.testing.expect(frame.retired);
    try std.testing.expectError(error.InvalidPreparedKernelRoute, frame.launchCommittedReplay());
    try std.testing.expectEqual(@as(usize, 1), mock.calls);
}

test "prepared CUDA step completion waits before host reuse and retains failed boundary" {
    const Probe = struct {
        records: usize = 0,
        waits: usize = 0,
        fail: bool = false,
        fn kind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
        fn record(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.records += 1;
        }
        fn wait(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.waits += 1;
            if (self.fail) return error.InjectedCompletionFailure;
        }
        fn destroy(_: *anyopaque) void {}
        const vtable = storage.Completion.VTable{ .record = record, .before_reuse = wait, .wait = wait, .deinit = destroy };
    };
    var probe = Probe{};
    var table = @import("../ops/native_compute.zig").vtable_impl;
    table.backendKind = Probe.kind;
    var backends = [_]ops.ComputeBackend{.{ .ptr = &probe, .vtable = &table }};
    var pool: Pool = undefined;
    pool.backends = &backends;
    var completions = [_]?storage.Completion{.{ .ptr = &probe, .vtable = &Probe.vtable }};
    var frame = Frame{ .pool = &pool, .storages = &.{}, .completions = &completions, .prepared_program = true };
    try frame.recordProgramCompletion();
    try std.testing.expectEqual(@as(usize, 1), probe.records);
    try std.testing.expectEqual(@as(usize, 0), probe.waits);
    try frame.beforeProgramHostInputReuse();
    try frame.beforeProgramHostInputReuse();
    try std.testing.expectEqual(@as(usize, 1), probe.waits);
    try frame.recordProgramCompletion();
    probe.fail = true;
    try std.testing.expectError(error.InjectedCompletionFailure, frame.beforeProgramHostInputReuse());
    try std.testing.expect(frame.retired and frame.program_completion_pending);
    // Existing ordinary and Native programs do not acquire a new boundary.
    frame.prepared_program = false;
    try frame.recordProgramCompletion();
    try std.testing.expectEqual(@as(usize, 2), probe.records);
}

test "Native frame private input metadata survives warm release and blocks same-header escape" {
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var weights = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer weights.deinitOwned();
    var compute = native.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const backend = compute.computeBackend();
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const required = (try backend.vtable.kernels.?.hostInputRequirements.?(backend.ptr, shape)).?;
    const allocations = [_]buffers.PhysicalAllocation{.{ .id = 0, .kind = .input_binding, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 1, .reusable = false }};
    var backends = [_]ops.ComputeBackend{backend};
    const plans = [_]HostInputPlan{.{ .node = 0, .shape = shape, .backend_index = 0, .allocation = 0, .requirements = required, .epoch = 41 }};
    var pool = Pool{ .allocator = a, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = @constCast(&allocations), .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{}, .host_input_plans = @constCast(&plans), .payload_coverage = .{ .complete = .{ .epoch = 41 } } };
    const frame = try Frame.create(&pool);
    defer frame.deinit();
    var data = [_]f32{ 1, 2, 3, 4 };
    const tensor = @import("../backends/tensor.zig").Tensor{ .data = std.mem.sliceAsBytes(&data), .dtype = .f32, .shape = &.{4}, .name = "", .allocator = a, .owns_data = false, .owns_shape = false };
    const inputs = [_]host_ingress.Input{.{ .node_id = 0, .value = &tensor }};
    try frame.begin();
    var active = true;
    defer if (active) {
        _ = frame.finish() catch unreachable;
    };
    const first = (try frame.bindHostInputs(&inputs))[0].value;
    _ = try frame.finish();
    active = false;
    try std.testing.expect(frame.host_input_resources[0].?.private_view.? == first);
    try std.testing.expect((try frame.reusableCredit(null, null)) != null);
    const exclusive = backend.vtable.kernels.?.hostInputViewExclusive.?;
    try std.testing.expect(exclusive(backend.ptr, first));
    // A metadata alias retains the private header, adding no Lease reference: the private-header
    // ownership query, not merely the bank count, must reject this escape.
    const escaped = try backend.primReshape(first, &.{ 2, 2 });
    try std.testing.expect(!exclusive(backend.ptr, first));
    try std.testing.expect((try frame.reusableCredit(null, null)) == null);
    backend.free(escaped);
    // Model the pool's successful exclusive acquisition before entering the
    // provider scope again. Reuse checks above run only after real completion.
    frame.in_use = true;
    try frame.begin();
    active = true;
    data[0] = 9;
    const second = (try frame.bindHostInputs(&inputs))[0].value;
    try std.testing.expect(first == second);
    _ = try frame.finish();
    active = false;
    try std.testing.expect((try frame.reusableCredit(null, null)) != null);
}

test "Native borrowing freezes only complete non-alias programs and rejects direct side channels before frame creation" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    inline for (.{ false, true }) |alias_output| {
        var graph = Graph.init(a);
        defer graph.deinit();
        var builder = ml.graph.Builder.init(&graph);
        const shape = ml.graph.Shape.init(.f32, &.{4});
        const input_node = try builder.parameter("x", shape);
        const negative = try builder.neg(input_node);
        const output_node = if (alias_output) try builder.reshape(negative, ml.graph.Shape.init(.f32, &.{ 2, 2 })) else negative;
        try graph.markOutput(output_node);
        var analysis = try interpreter.CachedAnalysis.compute(a, &graph);
        defer analysis.deinit(a);
        var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
        defer context.deinit(a);
        const backend = context.computeBackend();
        var executable = try @import("executable.zig").prepareAnalyzedGraph(a, &graph, analysis, &backend, .partitioned, .{});
        defer executable.deinit();
        const root = executable.runtime.physical_pool orelse return error.MissingPhysicalPool;
        const facts = [_]route.InputBinding{.{ .node_id = input_node, .value = .{ .imported_host = .{ .logical = shape, .target = .native, .owned_ingress = true, .borrowable_host = true } } }};
        const selected = (try root.prepareRoutes(&facts)) orelse return error.MissingPreparedRoutes;
        defer selected.release();
        try std.testing.expect(selected.pool.completeOwnedPayload() != null);
        try std.testing.expectEqual(!alias_output, selected.pool.host_input_plans[0].borrowed);
        const requirement = try selected.pool.storageRequirement();
        try std.testing.expectEqual(@as(usize, if (alias_output) 32 else 16), requirement.host_scratch_bytes);
        var values = [_]f32{ 1, 2, 3, 4 };
        const input = @import("../backends/tensor.zig").Tensor{ .data = std.mem.sliceAsBytes(&values), .shape = &.{4}, .dtype = .f32, .name = "", .allocator = a, .owns_data = false, .owns_shape = false };
        const inputs = [_]host_ingress.Input{.{ .node_id = input_node, .value = &input }};
        if (!alias_output) {
            try std.testing.expectError(error.InvalidHostIngressBinding, executable.run(a, .{ .prepared_routes = selected, .host_inputs = &inputs, .donate = &.{false} }));
            try std.testing.expectError(error.BorrowedHostInputSideChannels, executable.run(a, .{ .prepared_routes = selected, .host_inputs = &inputs, .embedding_ids = &.{0} }));
            try std.testing.expectEqual(@as(usize, 0), selected.pool.frames.items.len);
        }
        var output = try executable.run(a, .{ .prepared_routes = selected, .host_inputs = &inputs });
        defer output.deinit(&executable.runtime);
        const actual = try backend.toFloat32(output.outputs[0], a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, actual);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, &values);
    }
}

fn frameAdmissionCallbackCase(allocator: std.mem.Allocator, comptime inject_failure: bool) !void {
    const memory = @import("../runtime/tier/memory.zig");
    const Probe = struct {
        pool: *Pool,
        source: *memory.AdmissionLease,
        controller: *memory.AdmissionController,
        credit: memory.AdmissionAmounts = .{ .host_scratch_bytes = 8 },
        calls: usize = 0,
        fail: bool = false,
        fn reserve(raw: *anyopaque, a: std.mem.Allocator, kind: ops.BackendKind, class: accounting.Class, bytes: usize) !admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.pool.mutex.tryLock()) return error.AdmissionCallbackUnderPoolMutex;
            self.pool.mutex.unlock();
            // The outer frame or its pending cold slot is already exclusive.
            // Reentry must terminate without stealing that frame/cache slot.
            if (try self.pool.acquire()) |_| return error.UnreservedFramePublication;
            self.calls += 1;
            if (self.fail) return error.InjectedFrameAdmissionFailure;
            return admission.fromRunLease(a, self.source, .{ .controller = self.controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 8 }, .check_live_memory = false, .credit = &self.credit }, kind, class, bytes);
        }
    };
    for ([_]bool{ false, true }) |warm| {
        var controller = memory.AdmissionController{};
        defer controller.deinit();
        var source = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 8 }, false);
        defer source.release();
        {
            const allocations = [_]buffers.PhysicalAllocation{.{ .id = 0, .kind = .workspace, .backend = .native, .storage = .host_f32, .byte_size = 8, .first_use = 0, .last_use = 1, .reusable = false }};
            var pool = Pool{ .allocator = allocator, .plan = .{ .allocator = allocator, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = @constCast(&allocations), .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = &.{}, .workspace_allocations = &.{}, .host_workspace_allocation = 0, .max_frames = 1 };
            defer {
                for (pool.frames.items) |frame| frame.deinit();
                pool.frames.deinit(allocator);
            }
            if (warm) {
                const initial = (try pool.acquire()) orelse return error.MissingInitialFrame;
                _ = try initial.finish();
            }
            var probe = Probe{ .pool = &pool, .source = &source, .controller = &controller, .fail = inject_failure };
            const capability = admission.Capability{ .identity = .{ .controller = &controller, .backend_class = .cpu }, .context = &probe, .services = &.{ .reserve = Probe.reserve } };
            if (inject_failure) {
                try std.testing.expectError(error.InjectedFrameAdmissionFailure, pool.acquireWithAdmission(capability));
                try std.testing.expectEqual(@as(usize, 0), pool.pending_frames);
                try std.testing.expectEqual(@as(usize, @intFromBool(warm)), pool.frames.items.len);
                if (warm) try std.testing.expect(!pool.frames.items[0].in_use and pool.frames.items[0].owner_pin == null);
            }
            probe.fail = false;
            const frame = (try pool.acquireWithAdmission(capability)) orelse return error.MissingAdmittedFrame;
            try std.testing.expect(frame.in_use);
            try std.testing.expectEqual(@as(usize, 0), pool.pending_frames);
            try std.testing.expectEqual(@as(usize, if (inject_failure) 2 else 1), probe.calls);
            _ = try frame.finish();
        }
        try std.testing.expectEqualDeep(memory.AdmissionAmounts{}, controller.snapshot());
    }
}

fn frameAdmissionCallbackOomCase(allocator: std.mem.Allocator) !void {
    try frameAdmissionCallbackCase(allocator, false);
}

test "physical frame cold and warm admission callbacks run unlocked with exclusive slots and failure atomic rollback" {
    try frameAdmissionCallbackCase(std.testing.allocator, true);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, frameAdmissionCallbackOomCase, .{});
}

// Managed numerical exclusion is required for direct Shared host writes. No
// cleanup Epoch or metadata scope can upgrade a foreign legacy frame to this.

test "quarantined physical frame refuses raw and prepared reuse before opaque backend or owner access" {
    const a = std.testing.allocator;
    // Metadata-only negative fixture: these opaque payloads are intentionally
    // unreadable. Refusal must precede every backend, quota and owner callback.
    var cleanup_owner: @import("backing_retirement.zig").BackingOwner = undefined;
    var lease = storage.Lease{ .allocator = a, .backend = undefined, .tensor = undefined, .byte_size = 16, .retirement_owner = &cleanup_owner };
    try std.testing.expect(lease.isQuarantined());
    try std.testing.expectEqual(@as(usize, 0), lease.admittedBytes());
    try std.testing.expectEqualDeep(@import("../runtime/tier/memory.zig").AdmissionAmounts{}, lease.admittedAmounts());
    const Never = struct {
        fn reserve(_: *anyopaque, _: std.mem.Allocator, _: ops.BackendKind, _: accounting.Class, _: usize) !admission.Reservation {
            return error.UnexpectedQuarantinedReservation;
        }
    };
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer controller.deinit();
    const cap = admission.Capability{ .identity = .{ .controller = &controller, .backend_class = .cpu }, .context = &controller, .services = &.{ .reserve = Never.reserve } };
    var pool = Pool{ .allocator = a, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = &.{}, .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = &.{}, .workspace_allocations = &.{} };
    for ([_]?admission.Capability{ null, cap }) |capability| {
        var slots = [_]?*storage.Lease{&lease};
        var frame = Frame{ .pool = &pool, .storages = &slots, .completions = &.{}, .in_use = false };
        try std.testing.expect((try frame.reusableCredit(null, null)) == null);
        try std.testing.expect((try frame.reusableCredit(cap.identity, null)) == null);
        frame.in_use = true;
        try std.testing.expectError(error.PhysicalStorageAdmissionQuarantined, pool.prepareAcquired(&frame, capability));
        try std.testing.expect(!frame.in_use and frame.owner_pin == null);
    }
}

test "physical Frame typed scope error unwind clears exact caller cleanup before retry and end" {
    const a = std.testing.allocator;
    const Probe = struct {
        borrowed: ?*const @import("cleanup_context.zig").Context = null,
        fail: bool = false,
        entries: usize = 0,
        clears: usize = 0,
        fn scope(raw: *anyopaque, request: storage.ExecutionScope) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (request.storages != null) {
                if (self.fail) return error.TestScopeEntryDenied;
                if (self.borrowed != null) return error.TestScopeAlreadyBound;
                self.borrowed = request.cleanup;
                self.entries += 1;
            } else {
                if (self.borrowed != request.cleanup) return error.TestForeignScopeCleanup;
                self.borrowed = null;
                self.clears += 1;
            }
        }
        const functions: ops.KernelBackend = .{ .implementation_table = &table, .physicalExecutionScopeWithCleanup = scope };
        const table: ops.ComputeBackend.VTable = blk: {
            var result = @import("../ops/native_compute.zig").vtable_impl;
            result.kernels = &functions;
            break :blk result;
        };
    };
    var first = Probe{};
    var second = Probe{ .fail = true };
    var backends = [_]ops.ComputeBackend{ .{ .ptr = &first, .vtable = &Probe.table }, .{ .ptr = &second, .vtable = &Probe.table } };
    var pool = Pool{ .allocator = a, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = &.{}, .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{} };
    const frame = try Frame.create(&pool);
    defer frame.deinit();
    var owner = try @import("cleanup_owner.zig").Owner.beginOutsideCleanup();
    defer owner.finishAfterUnlock();
    const current = @import("cleanup_context.zig").Context{ .boundary = owner.epoch() };
    try std.testing.expectError(error.TestScopeEntryDenied, frame.beginWithCleanup(current));
    try std.testing.expectEqual(@as(usize, 0), frame.scope_backends);
    try std.testing.expect(frame.scope_cleanup.boundary == null and first.borrowed == null and second.borrowed == null);
    try std.testing.expectEqual(@as(usize, 1), first.clears);
    second.fail = false;
    try frame.beginWithCleanup(current);
    try std.testing.expectEqual(&frame.scope_cleanup, first.borrowed.?);
    try std.testing.expectEqual(&frame.scope_cleanup, second.borrowed.?);
    frame.endScope();
    try std.testing.expect(frame.scope_cleanup.boundary == null and first.borrowed == null and second.borrowed == null);
}

test "cached Native Frame refuses malformed bound input and output before math then reuses exact storage" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const input_node = try builder.parameter("x", shape);
    const output_node = try builder.neg(input_node);
    // A later supported compute output keeps x live across the tested negation.
    // Publishing the parameter itself would intentionally refuse complete
    // Native coverage, so it cannot establish this cached-program fixture.
    const later_output = try builder.absOp(input_node);
    try graph.markOutput(output_node);
    try graph.markOutput(later_output);
    var analysis = try interpreter.CachedAnalysis.compute(a, &graph);
    defer analysis.deinit(a);
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var executable = try @import("executable.zig").prepareAnalyzedGraph(a, &graph, analysis, &backend, .partitioned, .{});
    defer executable.deinit();
    const root = executable.runtime.physical_pool orelse return error.MissingPhysicalPool;
    const facts = [_]route.InputBinding{.{ .node_id = input_node, .value = .{ .imported_host = .{ .logical = shape, .target = .native, .owned_ingress = true, .borrowable_host = true } } }};
    const selected = (try root.prepareRoutes(&facts)) orelse return error.MissingPreparedRoutes;
    defer selected.release();
    try std.testing.expect(selected.pool.completeOwnedPayload() != null);
    const frame = (try selected.pool.acquire()) orelse return error.MissingPhysicalFrame;
    defer _ = frame.finish() catch unreachable;
    try frame.begin();
    var data = [_]f32{ 1, 2, 3, 4 };
    const tensor = @import("../backends/tensor.zig").Tensor{ .data = std.mem.sliceAsBytes(&data), .shape = &.{4}, .dtype = .f32, .name = "", .allocator = a, .owns_data = false, .owns_shape = false };
    const inputs = [_]host_ingress.Input{.{ .node_id = input_node, .value = &tensor }};
    const uploaded = try frame.bindHostInputs(&inputs);
    const values = try a.alloc(?CT, graph.nodeCount());
    defer a.free(values);
    @memset(values, null);
    for (uploaded) |input| values[input.node_id] = input.value;
    try frame.prepareNativeProgramViews(&backend, &graph, values, .{});
    try frame.sealNativeProgramStorage();
    try std.testing.expect(frame.nativeProgramCall(output_node) != null);
    for (selected.pool.kernels, 0..) |maybe, index| if (maybe != null) {
        const call = frame.nativeProgramCall(@intCast(index)) orelse continue;
        const stored_kernel = &selected.pool.kernels[index].?;
        const actual_plan = if (stored_kernel.operator_plan) |*plan| plan else null;
        try std.testing.expectEqual(actual_plan, call.program.operator_plan);
    };
    const output = frame.native_program_views[output_node] orelse return error.MissingValue;
    const slot = selected.pool.plan.slotForNode(output_node) orelse return error.MissingPhysicalSlot;
    const lease = frame.storages[slot.allocation] orelse return error.MissingPhysicalStorage;
    const assigned = try frame.assignedOutput(output_node, lease);
    try std.testing.expectEqual(@as(usize, 4 * @sizeOf(f32)), assigned.slot.writable_bytes);
    // A physical view intentionally has no owning-header write capability.
    // The test owns this mutable Frame slot and its explicit write authority.
    const span = @constCast((try backend.hostFloat32Read(output)) orelse return error.MissingHostOutput);
    @memset(span, 91);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, &data);
    const malformed = (try backend.vtable.kernels.?.physicalTensorView.?(backend.ptr, .{ .storage = lease, .shape = &.{2} })) orelse return error.MissingPhysicalView;
    defer backend.free(malformed);
    const attention = ops.AttentionContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1 };
    const allocations = frame.stats.allocations;
    var copied = backend.vtable.*;
    std.mem.doNotOptimizeAway(&copied);
    try std.testing.expect(&copied != backend.vtable);
    const foreign = ops.ComputeBackend{ .ptr = @ptrFromInt(16), .vtable = &copied };
    // Copied vtables fail the exact prepared-owner preflight before any authored dispatch.
    try std.testing.expectError(error.UnpreparedNativeProgramViews, frame.executeNativeProgram(&foreign, values, output_node, null, &attention));
    lease.slot_authority.?.epoch += 1;
    const stale_output = frame.executeNativeProgram(&backend, values, output_node, null, &attention);
    lease.slot_authority.?.epoch -= 1;
    try std.testing.expectError(error.InvalidAssignedOutputAuthority, stale_output);
    {
        frame.native_program_views[output_node] = malformed;
        defer frame.native_program_views[output_node] = output;
        try std.testing.expectError(error.InvalidTensorShape, frame.executeNativeProgram(&backend, values, output_node, null, &attention));
    }
    try std.testing.expectEqualSlices(f32, &.{ 91, 91, 91, 91 }, span);
    {
        const original = values[input_node];
        values[input_node] = malformed;
        defer values[input_node] = original;
        try std.testing.expectError(error.PreparedKernelBindingChanged, frame.executeNativeProgram(&backend, values, output_node, null, &attention));
    }
    try std.testing.expectEqualSlices(f32, &.{ 91, 91, 91, 91 }, span);
    try std.testing.expectEqual(@as(u64, 0), frame.stats.dispatches);
    try std.testing.expectEqual(output, try frame.executeNativeProgram(&backend, values, output_node, null, &attention));
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, span);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, &data);
    try std.testing.expectEqual(@as(u64, 1), frame.stats.dispatches);
    try std.testing.expectEqual(allocations, frame.stats.allocations);
}

fn regionOnlyDeclaredStorageCase(a: std.mem.Allocator, covered_primitive: bool) !void {
    const memory = @import("../runtime/tier/memory.zig");
    const prepared_storage = @import("prepared_storage_admission.zig");
    const region = @import("region_route.zig");
    const binding = @import("region_binding.zig");
    const Sink = @import("retirement_sink.zig");
    const Source = struct {
        controller: *memory.AdmissionController,
        lease: *memory.AdmissionLease,
        credit: *memory.AdmissionAmounts,
        fn reserve(raw: *anyopaque, allocator: std.mem.Allocator, backend: ops.BackendKind, class: accounting.Class, bytes: usize) !admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return admission.fromRunLease(allocator, self.lease, .{ .controller = self.controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 88 }, .check_live_memory = false, .credit = self.credit }, backend, class, bytes);
        }
    };
    const Consumer = struct {
        fn matches(_: *anyopaque, _: region.Validate) bool {
            return true;
        }
        fn validate(_: *anyopaque, _: region.Validate) !void {}
        fn dispatch(_: *anyopaque, _: region.Invocation) !region.Outcome {
            return .completed;
        }
        fn deinit(_: *anyopaque) void {}
        const functions = region.Owned.VTable{ .matches = matches, .validate = validate, .dispatch = dispatch, .deinit = deinit };
    };
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    var cb = context.computeBackend();
    cb.vtable = &RegionFrameFixture.test_backend_table;
    var marker: u8 = 0;
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const requirements = [_]region.Output{ .{ .node = 0, .logical = shape, .bytes = 16 }, .{ .node = 1, .logical = ml.graph.Shape.init(.f32, &.{ 2, 2 }), .bytes = 16, .alias_of = 0 }, .{ .node = 2, .logical = shape, .bytes = 16 } };
    const owner = region.Owned{ .context = &marker, .implementation = .{ .context = cb.ptr, .table = cb.vtable }, .key = 7, .policy_key = 11, .covered_nodes = &.{ 0, 1, 2 }, .input_nodes = &.{}, .entry_node = 0, .requirements = .{ .outputs = &requirements, .dispatch_workspace = .{ .byte_size = 24, .host_byte_size = 16 }, .preparation_workspace = .{ .byte_size = 8, .host_byte_size = 32 }, .uncovered = .{} }, .vtable = &Consumer.functions };
    const outputs = [_]binding.Installed.Output{
        .{ .slot = .{ .node = 0, .allocation = 0, .epoch = 42, .logical = shape, .writable_bytes = 16 } },
        .{ .slot = .{ .node = 1, .allocation = 0, .epoch = 42, .logical = ml.graph.Shape.init(.f32, &.{ 2, 2 }), .writable_bytes = 0 }, .alias_index = 0 },
        .{ .slot = .{ .node = 2, .allocation = 1, .epoch = 42, .logical = shape, .writable_bytes = 16 } },
    };
    const regions = [_]binding.Installed{.{ .owner = &owner, .key = 7, .backend_index = 0, .epoch = 42, .outputs = &outputs, .workspace_allocation = 2, .workspace_bytes = 24, .host_workspace_bytes = 32 }};
    var allocations = [_]buffers.PhysicalAllocation{
        .{ .id = 0, .kind = .tensor, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 2, .reusable = true },
        .{ .id = 1, .kind = .tensor, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 2, .reusable = true },
        .{ .id = 2, .kind = .workspace, .backend = .native, .storage = .host_f32, .byte_size = 24, .alignment = 4, .first_use = 0, .last_use = 2, .reusable = true },
        .{ .id = 3, .kind = .workspace, .backend = .native, .storage = .host_dense, .byte_size = 32, .first_use = 0, .last_use = 2, .reusable = true },
    };
    const descriptor = kernels.Descriptor{ .operation = .{ .unary = .negate }, .output_shape = shape, .input_shapes = .{ shape, undefined, undefined }, .input_count = 1 };
    const primitive = [_]?KernelPlan{.{ .descriptor = descriptor, .inputs = @splat(ml.graph.null_node), .backend_index = 0, .output_allocation = 1, .workspace_bytes = 24 }};
    const backends = [_]ops.ComputeBackend{cb};
    const workspaces = [_]buffers.AllocationId{2};
    var pool = Pool{ .allocator = a, .regions = @constCast(&regions), .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = &allocations, .transfers = &.{}, .transfer_index = .empty }, .kernels = if (covered_primitive) @constCast(&primitive) else &.{}, .transfers = &.{}, .backends = @constCast(&backends), .workspace_allocations = @constCast(&workspaces), .host_workspace_allocation = 3 };
    const total = try pool.storageRequirement();
    defer a.free(pool.storage_requirement_bounds);
    try std.testing.expectEqual(@as(usize, 88), total.host_scratch_bytes);
    try std.testing.expectEqualSlices(usize, &.{ 16, 16, 24, 32 }, pool.storage_requirement_bounds);
    var controller: memory.AdmissionController = .{};
    defer controller.deinit();
    defer std.testing.expectEqualDeep(memory.AdmissionAmounts{}, controller.snapshot()) catch @panic("region storage admission leaked");
    const identity = admission.Identity{ .controller = &controller, .backend_class = .cpu };
    var declared = prepared_storage.Builder{ .allocator = a };
    defer declared.deinit();
    try pool.collectAdmissionRequirements(&declared, null, identity);
    try std.testing.expectEqual(@as(usize, 4), declared.items().len);
    try std.testing.expectEqual(accounting.Class.activation, declared.items()[0].class);
    try std.testing.expectEqual(accounting.Class.activation, declared.items()[1].class);
    try std.testing.expectEqual(accounting.Class.workspace, declared.items()[2].class);
    try std.testing.expectEqual(accounting.Class.host_workspace, declared.items()[3].class);
    try std.testing.expectError(error.ResourceLimitExceeded, controller.tryAcquire(.cpu, .{ .host_limit_bytes = 87 }, total, false));
    var source = try controller.tryAcquire(.cpu, .{ .host_limit_bytes = 88 }, total, false);
    defer source.release();
    var credit = total;
    var provider = Source{ .controller = &controller, .lease = &source, .credit = &credit };
    const source_capability = admission.Capability{ .identity = identity, .context = &provider, .services = &.{ .reserve = Source.reserve } };
    var sink = try Sink.Ref.create();
    defer sink.release();
    var guard = try sink.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    const prepared = (try prepared_storage.Prepared.prepare(source_capability, declared.items())).?;
    defer prepared.finishInvocationWithBoundary(&epoch);
    try prepared.bindConstructionEpoch(&epoch);
    const current = @import("cleanup_context.zig").Context{ .boundary = &epoch };
    const frame = try Frame.createWithAdmission(&pool, prepared.forDispatch(identity));
    defer frame.deinitWithCleanup(current);
    allocations[2].alignment = 2;
    try std.testing.expectError(error.PreparedRegionWorkspaceMismatch, frame.acquireRegionOutputs(&cb, &regions[0], &.{}, 11));
    allocations[2].alignment = 4;
    var bound = try frame.acquireRegionOutputs(&cb, &regions[0], &.{}, 11);
    var bound_live = true;
    defer if (bound_live) bound.deinit();
    try cb.vtable.kernels.?.writePhysicalFloat32.?(cb.ptr, bound.outputs[0].tensor, &.{ 1, 2, 3, 4 });
    try cb.vtable.kernels.?.writePhysicalFloat32.?(cb.ptr, bound.outputs[2].tensor, &.{ 9, 10, 11, 12 });
    const alias = try cb.toFloat32(bound.outputs[1].tensor, a);
    defer a.free(alias);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, alias);
    try std.testing.expect(bound.workspace != null and bound.host_workspace.len == 32);
    const scratch_owner = frame.storages[regions[0].workspace_allocation] orelse return error.MissingRegionScratchOwner;
    const scratch_slot = scratch_owner.slot_authority orelse return error.MissingRegionScratchAuthority;
    try std.testing.expectEqual(regions[0].workspace_allocation, scratch_slot.allocation);
    try std.testing.expectEqual(regions[0].epoch, scratch_slot.epoch);
    try std.testing.expectEqual(@as(usize, 24), scratch_slot.byte_size);
    const scratch_region = try scratch_owner.writableRegion(2, 42, 24);
    try std.testing.expect(scratch_owner.acceptsWritableRegion(2, 42, 24, scratch_region));
    try std.testing.expectError(error.InvalidAllocationSlot, scratch_owner.writableRegion(2, 43, 24));
    try std.testing.expectError(error.InvalidAllocationSlot, scratch_owner.writableRegion(2, 42, 25));
    try std.testing.expectError(error.InvalidAllocationSlot, scratch_owner.bindAllocationSlot(2, 43, 24));
    try std.testing.expect(!frame.storages[0].?.acceptsWritableRegion(0, 42, 16, scratch_region));
    const held = try bound.take(0);
    var held_live = true;
    defer if (held_live) cb.free(held);
    bound.deinit();
    bound_live = false;
    _ = try frame.finishWithCleanup(current);
    try pool.frames.append(a, frame);
    defer pool.frames.deinit(a);
    if (try pool.claimWarm(identity)) |unexpected| {
        var claim = unexpected;
        claim.release();
        return error.ExpectedHeldOutputToBlockWarmReuse;
    }
    cb.free(held);
    held_live = false;
    var warm = (try pool.claimWarm(identity)) orelse return error.ExpectedPreparedRegionWarmFrame;
    defer warm.release();
    var remaining = prepared_storage.Builder{ .allocator = a };
    defer remaining.deinit();
    try pool.collectAdmissionRequirements(&remaining, &warm, identity);
    try std.testing.expectEqual(@as(usize, 0), remaining.items().len);
    try std.testing.expectEqualDeep(total, try warm.ownedDemand(identity));
}

test "region-only physical output banks alias views and workspace share exact cold and warm admission" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    try regionOnlyDeclaredStorageCase(std.testing.allocator, false);
    try regionOnlyDeclaredStorageCase(std.testing.allocator, true);
}

test "region-only physical bank acquisition unwinds cold metadata and view allocation failures" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, regionOnlyDeclaredStorageCase, .{false});
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, regionOnlyDeclaredStorageCase, .{true});
}

const TerminalReceivingFixture = struct {
    const operation = @import("backend_operation.zig");
    const operation_owner = @import("operation_owner.zig");
    fn validate(raw: *anyopaque, nonce: u64, request: operation.Request) !void {
        const record: *operation_owner.Owner.Record = @ptrCast(@alignCast(raw));
        const snapshot = try record.snapshot(nonce);
        if (snapshot.source.context != request.implementation.context or snapshot.source.table != request.implementation.table or snapshot.mode != .managed or !snapshot.entered or !try snapshot.ticket.ownsGate()) return error.BackendOperationChanged;
    }
    fn bind(raw: *anyopaque, nonce: u64, request: operation.Request, output: *operation.TerminalEvidence) !bool {
        try validate(raw, nonce, request);
        const record: *operation_owner.Owner.Record = @ptrCast(@alignCast(raw));
        try record.bindTerminalEvidence(nonce, request.implementation, output);
        return true;
    }
    fn unexpectedBegin(_: *anyopaque, _: u64, _: operation.Request) !void {
        return error.UnexpectedOperationLifecycle;
    }
    fn unexpectedFinish(_: *anyopaque, _: u64) !void {
        return error.UnexpectedOperationLifecycle;
    }
    fn unexpectedRelease(_: *anyopaque, _: u64) void {
        @panic("unexpected borrowed operation release");
    }
    const table: operation.Lease.VTable = .{ .validate = validate, .validate_active = validate, .begin = unexpectedBegin, .finish = unexpectedFinish, .drain = unexpectedFinish, .release = unexpectedRelease, .bind_terminal_evidence = bind };
    const Probe = struct {
        frame: *Frame,
        expected_nonce: u64,
        calls: usize = 0,
        fn reserve(raw: *anyopaque, _: std.mem.Allocator, _: ops.BackendKind, _: accounting.Class, _: usize) !admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(self.frame.managed_terminal_evidence.context != null);
            try std.testing.expectEqual(self.expected_nonce, self.frame.managed_terminal_evidence.nonce);
            return error.TerminalReceivingAdoptionFailure;
        }
    };
    fn run(a: std.mem.Allocator) !void {
        const owner = try operation_owner.Owner.createRetained(a);
        defer {
            owner.closeRetained() catch unreachable;
            owner.releaseClosedStorage();
        }
        var marker: u8 = 0;
        const cb = ops.ComputeBackend{ .ptr = &marker, .vtable = &@import("../ops/native_compute.zig").vtable_impl };
        const implementation = route.Implementation{ .context = cb.ptr, .table = cb.vtable };
        var graph = Graph.init(a);
        defer graph.deinit();
        const shape = ml.graph.Shape.init(.f32, &.{1});
        var slots = [_]buffers.LogicalSlot{.{ .id = 0, .node_id = 0, .partition_index = 0, .backend = .native, .kind = .runtime_input, .storage = .host_f32, .desc = @import("../graph/backend_contracts.zig").TensorDesc.init(shape, .host_f32), .first_use = 0, .last_use = 0 }};
        var indices = [_]u32{0};
        var positions = [_]u32{0};
        var plans = [_]?KernelPlan{null};
        var backends = [_]ops.ComputeBackend{cb};
        var pool = Pool{ .allocator = a, .managed_terminal_eligible = true, .plan = .{ .allocator = a, .slots = &slots, .node_slots = &indices, .node_positions = &positions, .allocations = &.{}, .transfers = &.{}, .transfer_index = .empty }, .kernels = &plans, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{} };
        var host: [8]u8 = undefined;
        var frame = Frame{ .pool = &pool, .storages = &.{}, .completions = &.{}, .host_workspace = &host };
        defer frame.managed_terminal_evidence.deinit();
        const request = operation.Request{ .implementation = implementation, .program = &graph, .mode = .managed };
        // Start with a genuine prior healthy use, not a synthetic terminal bit.
        const previous = try owner.prepare(&marker, request);
        const old_snapshot = try previous.record.snapshot(previous.nonce);
        try old_snapshot.ticket.begin();
        try previous.record.setEntered(previous.nonce, true);
        try previous.record.bindTerminalEvidence(previous.nonce, implementation, &frame.managed_terminal_evidence);
        try previous.record.finishMetadata(previous.nonce);
        try previous.record.publishTerminal(previous.nonce);
        try previous.record.release(previous.nonce);
        try frame.managed_terminal_evidence.validateTerminal(implementation);
        const current = try owner.prepare(&marker, request);
        var host_live = true;
        defer if (host_live) {
            current.record.finishMetadata(current.nonce) catch unreachable;
            current.record.release(current.nonce) catch unreachable;
        };
        const snapshot = try current.record.snapshot(current.nonce);
        try snapshot.ticket.begin();
        try current.record.setEntered(current.nonce, true);
        const token = operation.Borrowed{ .context = current.record, .nonce = current.nonce, .mode = .managed, .vtable = &table };
        var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
        defer controller.deinit();
        var probe = Probe{ .frame = &frame, .expected_nonce = current.nonce };
        const capability = admission.Capability{ .identity = .{ .controller = &controller, .backend_class = .cpu }, .context = &probe, .services = &.{ .reserve = Probe.reserve } };
        // Receiving failure occurs before adoption and must not reuse the old
        // healthy use's fact. Original exclusive rollback clears in_use/pins.
        var invalid = token;
        invalid.mode = .metadata;
        try std.testing.expectError(error.BackendOperationChanged, pool.prepareAcquiredForOperation(&frame, capability, .{ .graph = &graph, .operation = invalid }, true));
        try std.testing.expectEqual(@as(usize, 0), probe.calls);
        try std.testing.expect(!frame.in_use and frame.owner_pin == null);
        try std.testing.expectError(error.PhysicalCompletionUnavailable, frame.managed_terminal_evidence.validateTerminal(implementation));
        frame.in_use = true;
        if (pool.prepareAcquiredForOperation(&frame, capability, .{ .graph = &graph, .operation = token }, true)) |_| {
            return error.ExpectedTerminalReceivingAdoptionFailure;
        } else |err| {
            if (err == error.OutOfMemory) return err;
            try std.testing.expectEqual(@as(anyerror, error.TerminalReceivingAdoptionFailure), err);
        }
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try std.testing.expect(!frame.in_use and frame.owner_pin == null);
        // The failed adoption owns the NEW exact pending receiver. Only its
        // real terminal owner may later publish the poisoned-bank proof.
        try std.testing.expectError(error.PhysicalCompletionUnavailable, frame.managed_terminal_evidence.validateTerminal(implementation));
        try current.record.finishMetadata(current.nonce);
        try current.record.publishTerminal(current.nonce);
        try current.record.release(current.nonce);
        host_live = false;
        try frame.managed_terminal_evidence.validateTerminal(implementation);
        // Harmless generic probes must not erase that exact proof. None of
        // these may call through the marker's intentionally non-provider ctx.
        try std.testing.expect((try frame.materializeLiteral(&cb, 0)) == null);
        try std.testing.expect((try frame.publishLiteralOutput(&cb, 0, @ptrFromInt(16))) == null);
        try std.testing.expect((try frame.transfer(&cb, &cb, @ptrFromInt(16), 0, 0)) == null);
        try std.testing.expect((try frame.execute(&cb, &.{}, 0, null)) == null);
        try frame.managed_terminal_evidence.validateTerminal(implementation);
        // Explicit old API/unattested receiving drops the prior fact before
        // any future use; missing operation evidence never inherits credit.
        try frame.receiveTerminalBinding(null);
        try std.testing.expectError(error.PhysicalCompletionUnavailable, frame.managed_terminal_evidence.validateTerminal(implementation));
    }
};
test "operation receiving precedes adoption failure rolls back old facts and preserves harmless physical probes" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    try TerminalReceivingFixture.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, TerminalReceivingFixture.run, .{});
}

const TerminalReuseFixture = struct {
    fn run(a: std.mem.Allocator) !void {
        const operation = @import("backend_operation.zig");
        const operation_owner = @import("operation_owner.zig");
        var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
        defer context.deinit(a);
        const backend = context.computeBackend();
        const owner = try operation_owner.Owner.createRetained(a);
        defer {
            owner.closeRetained() catch unreachable;
            owner.releaseClosedStorage();
        }
        var allocations = [_]buffers.PhysicalAllocation{.{ .id = 0, .kind = .tensor, .backend = .native, .storage = .host_f32, .byte_size = 16, .first_use = 0, .last_use = 0, .reusable = true }};
        var backends = [_]ops.ComputeBackend{backend};
        // A pure receiving-protocol fixture uses real Native storage so it
        // needs no hardware. Production sets this immutable flag ONLY for the
        // actual fully covered Metal profile during cold region installation.
        var pool = Pool{ .allocator = a, .managed_terminal_eligible = true, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = &allocations, .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{}, .max_frames = 1 };
        defer pool.frames.deinit(a);
        const frame = try Frame.create(&pool);
        defer frame.deinit();
        try pool.frames.append(a, frame);
        const lease = (try frame.storageFor(&backend, 0, 0)) orelse return error.MissingTerminalReuseStorage;
        try std.testing.expectEqual(@as(usize, 1), lease.references.load(.acquire));
        _ = try frame.finish();
        try std.testing.expect(!frame.in_use and !frame.retired);
        try std.testing.expect((try frame.reusableCredit(null, null)) != null);
        const implementation = route.Implementation{ .context = backend.ptr, .table = backend.vtable };
        const prepared = try owner.prepare(backend.ptr, operation.Request{ .implementation = implementation, .program = null, .mode = .managed });
        var host_live = true;
        defer if (host_live) {
            prepared.record.finishMetadata(prepared.nonce) catch unreachable;
            prepared.record.publishTerminal(prepared.nonce) catch unreachable;
            prepared.record.release(prepared.nonce) catch unreachable;
        };
        const snapshot = try prepared.record.snapshot(prepared.nonce);
        try snapshot.ticket.begin();
        try prepared.record.setEntered(prepared.nonce, true);
        try prepared.record.bindTerminalEvidence(prepared.nonce, implementation, &frame.managed_terminal_evidence);
        // This is the real problematic window: temporary output views are
        // gone, sole lease ref remains, finishRecorded cleared in_use, but the
        // actual outer profile has not finished/drained its exact operation.
        try std.testing.expectEqual(@as(usize, 1), lease.references.load(.acquire));
        try std.testing.expect(!frame.in_use);
        try std.testing.expect((try frame.reusableCredit(null, null)) == null);
        try std.testing.expect((try pool.acquire()) == null);
        var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
        defer controller.deinit();
        const identity = admission.Identity{ .controller = &controller, .backend_class = .cpu };
        try std.testing.expect((try pool.claimWarm(identity)) == null);
        // A mere host/gate transition still does not publish terminal proof.
        try prepared.record.finishMetadata(prepared.nonce);
        try std.testing.expect((try frame.reusableCredit(null, null)) == null);
        try std.testing.expect((try pool.acquire()) == null);
        try prepared.record.publishTerminal(prepared.nonce);
        try prepared.record.release(prepared.nonce);
        host_live = false;
        try std.testing.expect((try frame.reusableCredit(null, null)) != null);
        // Published facts must still name this actual backend and nonce.
        const saved_nonce = frame.managed_terminal_evidence.nonce;
        frame.managed_terminal_evidence.nonce = 0;
        try std.testing.expect((try frame.reusableCredit(null, null)) == null);
        frame.managed_terminal_evidence.nonce = saved_nonce;
        var foreign: u8 = 0;
        frame.managed_terminal_evidence.implementation = .{ .context = &foreign, .table = backend.vtable };
        try std.testing.expect((try frame.reusableCredit(null, null)) == null);
        frame.managed_terminal_evidence.implementation = implementation;
        var warm = (try pool.claimWarm(identity)) orelse return error.MissingTerminalWarmClaim;
        try std.testing.expect(warm.frame == frame);
        warm.release();
        const reused = (try pool.acquire()) orelse return error.MissingTerminalReusedFrame;
        try std.testing.expect(reused == frame);
        // The legacy raw receiving wrapper cleared the old terminal fact;
        // current unbound use follows its original contract, never stale credit.
        try std.testing.expect(frame.managed_terminal_evidence.implementation == null);
        _ = try reused.finish();
    }
};
test "pending exact managed operation blocks warm credit and sole-bank reuse until actual terminal publication" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    try TerminalReuseFixture.run(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, TerminalReuseFixture.run, .{});
}

fn privateNativePreparationCase(a: std.mem.Allocator, borrowable: bool) !void {
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const input_node = try builder.parameter("x", shape);
    const output_node = try builder.neg(input_node);
    try graph.markOutput(output_node);
    var analysis = try interpreter.CachedAnalysis.compute(a, &graph);
    defer analysis.deinit(a);
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var layout = try @import("graph_runtime.zig").PhysicalLayout.create(a, &graph, &.{&backend}, .{}, false);
    defer layout.deinit();
    var owned: ?*Pool = (try layout.createPool(a, &graph, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
    defer if (owned) |pool| pool.deinit();
    const original = owned.?;
    original.coverage_graph = &graph;
    original.coverage_reachable = analysis.reachable;
    original.coverage_backend = backend;
    original.native_frame_dispatch = true;
    const facts = [_]route.InputBinding{.{ .node_id = input_node, .value = .{ .imported_host = .{ .logical = shape, .target = .native, .owned_ingress = true, .borrowable_host = borrowable } } }};
    // Every pre-entry refusal retains the exact fresh caller-owned pool and
    // creates neither binding owners nor a variant cache. No opaque provider
    // access is needed to reject a copied implementation table.
    inline for (.{ "copied", "parent", "cache", "frame", "backed", "borrowed", "async", "replay", "region" }) |guard| {
        var copied = backend.vtable.*;
        std.mem.doNotOptimizeAway(&copied);
        if (comptime std.mem.eql(u8, guard, "copied")) {
            try std.testing.expect(&copied != backend.vtable);
            original.backends[0].vtable = &copied;
        }
        if (comptime std.mem.eql(u8, guard, "parent")) original.root_pool = original;
        if (comptime std.mem.eql(u8, guard, "cache")) original.variant_cache = @ptrFromInt(16);
        if (comptime std.mem.eql(u8, guard, "frame")) original.pending_frames = 1;
        if (comptime std.mem.eql(u8, guard, "backed")) original.prepared_backings.store(true, .release);
        if (comptime std.mem.eql(u8, guard, "borrowed")) original.owns_plan = false;
        if (comptime std.mem.eql(u8, guard, "async")) original.cuda_frame_dispatch = true;
        if (comptime std.mem.eql(u8, guard, "replay")) original.replay_backend = 0;
        if (comptime std.mem.eql(u8, guard, "region")) original.region_policy = .compatibility_regions;
        const declined = try Pool.preparePrivateNativeConsuming(&owned, &.{}, &facts);
        try std.testing.expect(declined == null);
        try std.testing.expect(owned.? == original);
        try std.testing.expect(original.immutable_bindings == null);
        original.backends[0].vtable = backend.vtable;
        original.root_pool = null;
        original.variant_cache = null;
        original.pending_frames = 0;
        original.prepared_backings.store(false, .release);
        original.owns_plan = true;
        original.cuda_frame_dispatch = false;
        original.replay_backend = null;
        original.region_policy = .select_regions;
    }
    const plan_slots = original.plan.slots.ptr;
    const kernel_metadata = original.kernels.ptr;
    const ledger = original.accounting;
    const selected = Pool.preparePrivateNativeConsuming(&owned, &.{}, &facts) catch |err| {
        // Allocation failures may leave partial selection/ingress metadata,
        // but never transfer or destroy the caller's Pool. Its defer owns all
        // successfully installed pieces, including ImmutableBindings.
        try std.testing.expect(owned.? == original);
        try std.testing.expect(original.route_owner == null);
        try std.testing.expect(original.variant_cache == null);
        return err;
    };
    const private = selected orelse return error.MissingPreparedRoutes;
    defer private.release();
    try std.testing.expect(owned == null);
    try std.testing.expect(private.pool == original);
    try std.testing.expect(private.pool.plan.slots.ptr == plan_slots);
    // Resource finalization may resize allocation recipes, but it never
    // clones the slots, kernels, ledger or parent Pool.
    try std.testing.expect(private.pool.kernels.ptr == kernel_metadata);
    try std.testing.expect(private.pool.accounting == ledger);
    try std.testing.expect(private.pool.root_pool == null and private.pool.variant_cache == null);
    try std.testing.expect(private.pool.route_owner == private);
    try std.testing.expect(private.pool.completeOwnedPayload() != null);
    const immutable = private.pool.immutable_bindings orelse return error.MissingImmutableKernelBindings;
    try std.testing.expect(immutable == private.immutable);
    try std.testing.expectEqual(@as(usize, 2), immutable.references.load(.acquire));

    // The unchanged generic cached path has the same complete route and exact
    // storage recipe. It still owns a child of its independently owned root.
    const root = (try layout.createPool(a, &graph, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
    defer root.deinit();
    root.coverage_graph = &graph;
    root.coverage_reachable = analysis.reachable;
    root.coverage_backend = backend;
    root.native_frame_dispatch = true;
    try root.configureRoutes(&.{});
    const cached = (try root.prepareRoutesWithPolicy(&facts, .compatibility_regions)) orelse return error.MissingPreparedRoutes;
    defer cached.release();
    try std.testing.expect(cached.pool != root and cached.pool.root_pool == root);
    try std.testing.expect(root.variant_cache != null);
    try std.testing.expectEqualDeep(try cached.storageRequirement(), try private.storageRequirement());
    try std.testing.expectEqual(cached.pool.plan.allocations.len, private.pool.plan.allocations.len);
    try std.testing.expectEqual(cached.pool.selection.?.routes.len, private.pool.selection.?.routes.len);
    try private.validate(&facts);
    const frame = (try private.pool.acquire()) orelse return error.MissingPhysicalFrame;
    try frame.begin();
    var active = true;
    defer if (active) {
        _ = frame.finish() catch unreachable;
    };
    var data = [_]f32{ 1, -2, 3, -4 };
    var tensor = @import("../backends/tensor.zig").Tensor{ .data = std.mem.sliceAsBytes(&data), .shape = &.{4}, .dtype = .f32, .name = "", .allocator = a, .owns_data = false, .owns_shape = false };
    const inputs = [_]host_ingress.Input{.{ .node_id = input_node, .value = &tensor }};
    const bound = try frame.bindHostInputs(&inputs);
    const values = try a.alloc(?CT, graph.nodeCount());
    defer a.free(values);
    @memset(values, null);
    for (bound) |input| values[input.node_id] = input.value;
    try frame.prepareNativeProgramViews(&backend, &graph, values, .{});
    try frame.sealNativeProgramStorage();
    try std.testing.expect(frame.nativeProgramCall(output_node) != null);
    try frame.finishNativeProgramPreparation();
    // Re-enter the actual numerical scope and bind its current host value;
    // the cold preparation scope did not run a kernel or lend its input.
    try frame.begin();
    try std.testing.expectEqual(!borrowable, frame.ownedHostReleaseHasNoCallbacks());
    const rebound = try frame.rebindNativeProgramHostInputs(&inputs);
    try std.testing.expectEqual(!borrowable, frame.ownedHostReleaseHasNoCallbacks());
    const valid_generation = frame.host_input_generation;
    tensor.shape = &.{8};
    const malformed = frame.rebindNativeProgramHostInputs(&inputs);
    tensor.shape = &.{4};
    try std.testing.expectError(error.InvalidHostIngressBinding, malformed);
    try std.testing.expect(!frame.retired and frame.host_input_generation == valid_generation and frame.bound_host_input_count == 1);
    for (rebound) |input| values[input.node_id] = input.value;
    const output = try frame.executeNativeProgram(&backend, values, output_node, null, &.{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1 });
    try std.testing.expectEqualSlices(f32, &.{ -1, 2, -3, 4 }, (try backend.hostFloat32Read(output)).?);
    if (!borrowable) {
        const Callback = struct {
            packet: *@import("../backends/tensor.zig").Tensor,
            called: bool = false,
            fn unbind(raw: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.called = true;
                self.packet.shape = &.{8};
            }
            fn write(_: *anyopaque, _: CT, _: route.AssignedOutput, _: []const u8) !void {
                return error.UnexpectedRebindWrite;
            }
            fn deinit(_: *anyopaque) void {}
            const table = host_ingress.Upload.VTable{ .write = write, .unbind_borrowed = unbind, .deinit = deinit };
        };
        var callback = Callback{ .packet = &tensor };
        const resource = &frame.host_input_resources[0].?;
        const original_resource = resource.resource;
        defer {
            resource.resource = original_resource;
            tensor.shape = &.{4};
        }
        resource.resource.context = &callback;
        resource.resource.vtable = &Callback.table;
        resource.resource.borrowed = true;
        try std.testing.expect(!frame.ownedHostReleaseHasNoCallbacks());
        // A real supported release callback changes a previously valid packet.
        // Generic revalidation must catch it before any new binding/write.
        const changed_after_release = frame.rebindNativeProgramHostInputs(&inputs);
        resource.resource = original_resource;
        tensor.shape = &.{4};
        try std.testing.expectError(error.InvalidHostIngressBinding, changed_after_release);
        try std.testing.expect(callback.called and frame.retired and frame.bound_host_input_count == 0);
    }
    _ = try frame.finish();
    active = false;
    try std.testing.expect(private.pool.frames.items.len == 1);
}

test "private Native preparation consumes one Pool only after publication and matches cached execution" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    for ([_]bool{ true, false }) |borrowable| try privateNativePreparationCase(std.testing.allocator, borrowable);
}

test "private Native preparation preserves caller cleanup through every allocation failure" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    for ([_]bool{ true, false }) |borrowable| try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, privateNativePreparationCase, .{borrowable});
}

fn ineligibleBorrowPreflightCase(a: std.mem.Allocator) !void {
    const shape = ml.graph.Shape.init(.i64, &.{1});
    const bindings = [_]route.InputBinding{.{ .node_id = 0, .value = .{ .imported_host = .{ .logical = shape, .target = .native, .owned_ingress = true, .borrowable_host = false } } }};
    const inputs = try prepared_routes.ImmutableBindings.create(a, &bindings);
    defer inputs.release();
    const selected = RouteSelection{ .allocator = a, .epoch = 1, .inputs = inputs, .routes = &.{}, .planes = &.{}, .plane_counts = &.{}, .literal_enabled = &.{} };
    var backends = [_]ops.ComputeBackend{.{ .ptr = @ptrFromInt(16), .vtable = &@import("../ops/native_compute.zig").vtable_impl }};
    var plans = [_]HostInputPlan{.{ .node = 0, .shape = shape, .backend_index = 0, .allocation = 0, .requirements = .{ .bytes = 8, .host_bytes = 0, .profile = 4 }, .epoch = 1 }};
    var pool = Pool{ .allocator = a, .plan = undefined, .kernels = &.{}, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{}, .host_input_plans = &plans, .selection = selected, .coverage_backend = backends[0], .coverage_graph = @ptrFromInt(16), .coverage_reachable = &.{true}, .native_frame_dispatch = true };
    // Typed integer ingress is necessarily owned: refuse optional borrowing
    // before touching opaque graph/provider/coverage state, with no new credit.
    pool.selectNativeBorrowedHostInputs();
    try std.testing.expect(!plans[0].borrowed);
    plans[0].shape = ml.graph.Shape.init(.f32, &.{1});
    inputs.entries[0].value.imported_host.logical = plans[0].shape;
    pool.selectNativeBorrowedHostInputs();
    try std.testing.expect(!plans[0].borrowed);
}

test "declared host workspace rejects inconsistent targets before opaque decoder access" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var backends = [_]ops.ComputeBackend{.{ .ptr = @ptrFromInt(16), .vtable = &native.vtable_impl }};
    var pool = Pool{ .allocator = a, .plan = .{ .allocator = a, .slots = &.{}, .node_slots = &.{}, .node_positions = &.{}, .allocations = &.{}, .transfers = &.{}, .transfer_index = .empty }, .kernels = &.{}, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{} };
    const Flags = struct { native: bool, cuda: bool, metal: bool };
    for ([_]Flags{
        .{ .native = true, .cuda = true, .metal = false },
        .{ .native = true, .cuda = false, .metal = true },
        .{ .native = false, .cuda = false, .metal = false },
        .{ .native = false, .cuda = true, .metal = false },
    }) |flags| {
        pool.native_frame_dispatch = flags.native;
        pool.cuda_frame_dispatch = flags.cuda;
        pool.metal_frame_dispatch = flags.metal;
        try std.testing.expectError(error.InvalidHostWorkspaceAllocator, pool.setDeclaredHostWorkspaceAllocator(a));
        try std.testing.expect(pool.host_workspace_allocator == null);
    }
    if (comptime @import("build_options").enable_cuda) {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrFromInt(16);
        backends[0] = compute.computeBackend();
        pool.native_frame_dispatch = true;
        pool.cuda_frame_dispatch = false;
        pool.metal_frame_dispatch = false;
        try std.testing.expectError(error.InvalidHostWorkspaceAllocator, pool.setDeclaredHostWorkspaceAllocator(a));
        try std.testing.expect(pool.host_workspace_allocator == null);
    }
    const Foreign = struct {
        var calls: usize = 0;
        fn kind(_: *anyopaque) ops.BackendKind {
            calls += 1;
            return .native;
        }
    };
    Foreign.calls = 0;
    var copied = native.vtable_impl;
    copied.backendKind = Foreign.kind;
    std.mem.doNotOptimizeAway(&copied);
    backends[0] = .{ .ptr = @ptrFromInt(16), .vtable = &copied };
    pool.native_frame_dispatch = true;
    pool.cuda_frame_dispatch = false;
    pool.metal_frame_dispatch = false;
    try std.testing.expectError(error.InvalidHostWorkspaceAllocator, pool.setDeclaredHostWorkspaceAllocator(a));
    try std.testing.expectEqual(@as(usize, 0), Foreign.calls);
    try std.testing.expect(pool.host_workspace_allocator == null);
}

test "Native optional host borrow preflight refuses integer and nonborrowable facts before opaque coverage" {
    try ineligibleBorrowPreflightCase(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, ineligibleBorrowPreflightCase, .{});
}

test "Native to Metal partition transfer uses its assigned Shared destination" {
    const build_options = @import("build_options");
    const metal_runtime = @import("../backends/metal_runtime.zig");
    if (!build_options.enable_metal or !metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const contexts = @import("../backends/compute_context.zig");
    var host_context = try contexts.BackendContext.init(allocator, .native, std.testing.io);
    defer host_context.deinit(allocator);
    var metal_context = try contexts.BackendContext.init(allocator, .metal, std.testing.io);
    defer metal_context.deinit(allocator);
    const host = host_context.computeBackend();
    const metal = metal_context.computeBackend();

    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const input_node = try builder.parameter("input", shape);
    const boundary = try builder.neg(input_node);
    const result_node = try builder.gelu(boundary);
    try graph.markOutput(result_node);
    const partitioning = @import("../graph/partition.zig");
    const onlyGelu = struct {
        fn supports(op: ml.graph.OpCode) bool {
            return op == .fused_gelu;
        }
    }.supports;
    var partitions = try partitioning.partition(allocator, &graph, &.{
        .{ .backend = .metal, .priority = 10, .supports = &onlyGelu },
        .{ .backend = .native, .priority = 0, .supports = &partitioning.supportsAll },
    });
    defer partitions.deinit();
    var plan = try buffers.build(allocator, &graph, &partitions, .{});
    defer plan.deinit();

    const target_partition = partitions.node_assignment[result_node];
    const index = plan.transfer_index.get(buffers.transferKey(boundary, target_partition)) orelse return error.MissingPhysicalTransfer;
    const pool = (try Pool.create(allocator, &graph, &plan, &.{ &host, &metal }, &.{ null, null, null })) orelse return error.MissingPhysicalTransfer;
    defer pool.deinit();
    const binding = pool.transfers[index] orelse return error.MissingPhysicalTransfer;
    try std.testing.expectEqual(storage.Usage.host_input, binding.usage);
    const amounts = try pool.storageRequirement();
    const planned_allocation = pool.plan.allocationById(binding.allocation).?;
    const shared_bound = try ops.physical_storage.reservationBytes(metal, .{
        .byte_size = @intCast(planned_allocation.byte_size),
        .usage = .host_input,
        .admitted = true,
    });
    try std.testing.expectEqual(shared_bound, pool.storage_requirement_bounds[binding.allocation]);
    try std.testing.expect(amounts.backend_scratch_bytes >= shared_bound);

    const frame = try Frame.create(pool);
    defer frame.deinit();
    const values = [_]f32{ -2, 3, -5, 7 };
    const source = try host.fromFloat32Shape(&values, &.{4});
    defer host.free(source);
    var other_context = try contexts.BackendContext.init(allocator, .native, std.testing.io);
    defer other_context.deinit(allocator);
    const other_host = other_context.computeBackend();
    const other_value = try other_host.fromFloat32Shape(&values, &.{4});
    defer other_host.free(other_value);
    try std.testing.expect((try frame.transfer(&other_host, &metal, other_value, boundary, target_partition)) == null);
    try std.testing.expectEqual(@as(u64, 1), frame.stats.transfer_declines.provider_mismatch);
    try std.testing.expect(frame.storages[binding.allocation] == null);

    const reshaped_source = try host.fromFloat32Shape(&values, &.{ 2, 2 });
    defer host.free(reshaped_source);
    try std.testing.expect((try frame.transfer(&host, &metal, reshaped_source, boundary, target_partition)) == null);
    try std.testing.expect(frame.storages[binding.allocation] == null);
    try std.testing.expectEqual(@as(u64, 1), frame.stats.transfer_declines.representation);
    var observed = @import("runtime_observation.zig").Scope.init();
    defer observed.deinit();
    const result = (try frame.transfer(&host, &metal, source, boundary, target_partition)) orelse return error.MissingPhysicalTransfer;
    defer metal.free(result);
    const counters = observed.snapshot();
    try std.testing.expectEqual(@as(u64, 0), counters.metal_command_submissions);
    try std.testing.expectEqual(@as(u64, 0), counters.metal_command_waits);
    try std.testing.expectEqual(@as(u64, 1), frame.stats.transfers);
    try std.testing.expectEqual(@as(u64, @sizeOf(@TypeOf(values))), frame.stats.transfer_bytes);
    try std.testing.expectEqual(storage.Usage.host_input, frame.storages[binding.allocation].?.usage);

    const changed = try host.fromFloat32Shape(&.{ 1, 1, 1, 1 }, &.{4});
    defer host.free(changed);
    try std.testing.expect((try frame.transfer(&host, &metal, changed, boundary, target_partition)) == null);
    try std.testing.expectEqual(@as(u64, 1), frame.stats.transfers);

    const got = try metal.toFloat32(result, allocator);
    defer allocator.free(got);
    try std.testing.expectEqualSlices(f32, &values, got);

    const multi = @import("../graph/multi_executor.zig");
    const devices = @import("../graph/device_mesh.zig");
    const assignment = try allocator.alloc(devices.DeviceId, partitions.partitions.len);
    defer allocator.free(assignment);
    for (partitions.partitions, assignment) |part, *device| device.* = if (part.backend == .metal) 1 else 0;
    const placement = multi.DevicePartitionPlan{ .base = partitions, .device_assignment = assignment, .allocator = allocator };
    var mesh = try devices.DeviceMesh.init(allocator, &.{
        .{ .id = 0, .backend = &host, .kind = .native },
        .{ .id = 1, .backend = &metal, .kind = .metal },
    });
    defer mesh.deinit();
    const invocation = try Frame.create(pool);
    defer invocation.deinit();
    try invocation.begin();
    var executed = try multi.executeMultiDevice(allocator, &graph, &placement, &mesh, .{
        .runtime_inputs = &.{.{ .node_id = input_node, .value = source }},
        .physical_frame = invocation,
    });
    defer executed.deinit(&mesh);
    const stats = try invocation.finish();
    try std.testing.expectEqual(@as(u64, 1), stats.transfers);
    try std.testing.expectEqual(@as(u64, @sizeOf(@TypeOf(values))), stats.transfer_bytes);
    try std.testing.expectEqual(@as(devices.DeviceId, 1), executed.output_devices[0]);

    const negated = try host.fromFloat32Shape(&.{ 2, -3, 5, -7 }, &.{4});
    defer host.free(negated);
    const expected_tensor = try host.gelu(negated);
    defer host.free(expected_tensor);
    const expected = try host.toFloat32(expected_tensor, allocator);
    defer allocator.free(expected);
    const actual = try metal.toFloat32(executed.outputs[0], allocator);
    defer allocator.free(actual);
    for (expected, actual) |want, found| try std.testing.expectApproxEqAbs(want, found, 0.0001);
}

test "mixed Native Metal owned admission executes the declared transfer without fallback" {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    try mixedOwnedTransferCase(.metal);
}

test "mixed Native CUDA owned admission executes the declared transfer without fallback" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    mixedOwnedTransferCase(.cuda) catch |err| return @import("../ops/cuda/testing/device.zig").unavailable(err);
}

fn mixedOwnedTransferCase(comptime target_kind: ops.BackendKind) !void {
    const a = std.testing.allocator;
    const Context = @import("../backends/compute_context.zig").BackendContext;
    var host_context = try Context.init(a, .native, std.testing.io);
    defer host_context.deinit(a);
    const SharedContext = @import("../backends/compute_context.zig").SharedBackendContext;
    const device_context = try SharedContext.init(a, if (target_kind == .metal) .metal else .cuda, std.testing.io);
    defer device_context.release();
    const host = host_context.computeBackend();
    const target = device_context.computeBackend();

    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const literal = try builder.tensorConst(&.{ 1, -2, 3, -4 }, shape);
    const packet_shape = ml.graph.Shape.init(.f32, &.{ 2, 2 });
    const packet = try builder.parameter("packet", packet_shape);
    const producer = try builder.neg(literal);
    const upload = try builder.reshape(producer, packet_shape);
    const on_device = try builder.add(upload, packet);
    const download = try builder.reshape(on_device, shape);
    const on_host = try builder.add(download, literal);
    const output = try builder.absOp(on_host);
    try graph.markOutput(output);
    const reached = try @import("../graph/interpreter.zig").computeReachable(a, &graph);
    defer a.free(reached);

    const partition = @import("../graph/partition.zig");
    const Native = @import("../graph/native_partition_executor.zig").NativePartitionExecutor;
    var native = Native.initBorrowed(a, &graph, &host);
    const native_executor = native.partitionExecutor();
    var parts = [_]partition.Partition{
        .{ .backend = .native, .node_ids = &.{ literal, packet, producer, upload }, .external_inputs = &.{}, .executor = native_executor },
        .{ .backend = target_kind, .node_ids = &.{ on_device, download }, .external_inputs = &.{ .{ .node_id = upload, .source_partition = 0 }, .{ .node_id = packet, .source_partition = 0 } } },
        .{ .backend = .native, .node_ids = &.{on_host}, .external_inputs = &.{ .{ .node_id = download, .source_partition = 1 }, .{ .node_id = literal, .source_partition = 0 } }, .executor = native_executor },
        .{ .backend = target_kind, .node_ids = &.{output}, .external_inputs = &.{.{ .node_id = on_host, .source_partition = 2 }} },
    };
    const placement: partition.PartitionPlan = .{
        .allocator = a,
        .partitions = &parts,
        .node_assignment = &.{ 0, 0, 0, 0, 1, 1, 2, 3 },
        .node_operator_plans = &.{ null, null, null, null, null, null, null, null },
        .owns_executors = false,
    };
    var layout = try buffers.build(a, &graph, &placement, .{});
    defer layout.deinit();
    const memory = @import("../runtime/tier/memory.zig");
    const Ledger = struct {
        controller: memory.AdmissionController = .{},
        permit: ?memory.AdmissionLease = null,
        remaining: memory.AdmissionAmounts = .{},
        limits: memory.Limits = .{},

        fn reserve(raw: *anyopaque, allocator: std.mem.Allocator, kind: ops.BackendKind, class: @import("storage_accounting.zig").Class, byte_size: usize) !admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return admission.fromRunLease(allocator, &self.permit.?, .{
                .controller = &self.controller,
                .backend_class = .gpu,
                .limits = self.limits,
                .credit = &self.remaining,
                .check_live_memory = false,
            }, kind, class, byte_size);
        }
    };
    var ledger = Ledger{};
    defer ledger.controller.deinit();
    defer if (ledger.permit) |*permit| permit.release();
    const root = (try Pool.create(a, &graph, &layout, &.{ &host, &target }, placement.node_operator_plans)) orelse return error.MissingPhysicalPool;
    defer root.deinit();
    root.coverage_graph = &graph;
    root.coverage_reachable = reached;
    root.coverage_backend = target;
    // Use the real provider callbacks with a fixed placement so this test
    // isolates admission from independent placement cost heuristics.
    root.metal_frame_dispatch = target_kind == .metal;
    root.cuda_frame_dispatch = target_kind == .cuda;
    root.mixed_frame_dispatch = true;
    try root.configureRoutes(&.{});
    const routes = (try root.prepareRoutes(&.{.{ .node_id = packet, .value = .{ .imported_host = .{ .logical = packet_shape, .target = .native, .owned_ingress = true } } }})) orelse return error.MissingPreparedKernelRoute;
    defer routes.release();
    try std.testing.expect(routes.pool.attestsOwnedTransfers(reached));
    const retained = routes.pool.plan.transfer_index.get(buffers.transferKey(literal, 2)) orelse return error.MissingPartitionDependency;
    try std.testing.expect(routes.pool.transfers[retained] == null);
    try std.testing.expect(routes.pool.selection.?.transfer_planes[retained] == null);
    {
        const destination = &routes.pool.selection.?.transfer_planes[0].?;
        const original = destination.*;
        defer destination.* = original;
        destination.byte_offset = 4;
        try std.testing.expect(!routes.pool.attestsOwnedTransfers(reached));
    }
    try std.testing.expectEqual(.complete, std.meta.activeTag(routes.pool.payload_coverage));
    const proof = routes.pool.completeOwnedPayload() orelse return error.MissingOwnedPayloadWitness;
    try std.testing.expectEqual(@as(usize, 4), proof.operations);
    try std.testing.expectEqual(@as(usize, 1), proof.literals);
    try std.testing.expectEqual(@as(usize, 2), proof.aliases);

    const multi = @import("../graph/multi_executor.zig");
    const device = @import("../graph/device_mesh.zig");
    const plan: multi.DevicePartitionPlan = .{ .allocator = a, .base = placement, .device_assignment = &.{ 1, 0, 1, 0 } };
    var mesh = try device.DeviceMesh.init(a, &.{
        .{ .id = 0, .backend = &target, .kind = target_kind },
        .{ .id = 1, .backend = &host, .kind = .native },
    });
    defer mesh.deinit();
    const required = try routes.pool.storageRequirement();
    try std.testing.expect(required.host_scratch_bytes != 0 and required.backend_scratch_bytes != 0);
    const total = try std.math.add(usize, required.host_scratch_bytes, required.backend_scratch_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, ledger.controller.tryAcquire(.gpu, .{ .combined_limit_bytes = total - 1 }, required, false));
    ledger.limits = .{
        .host_limit_bytes = required.host_scratch_bytes,
        .backend_limit_bytes = required.backend_scratch_bytes,
        .combined_limit_bytes = total,
    };
    ledger.permit = try ledger.controller.tryAcquire(.gpu, ledger.limits, required, false);
    ledger.remaining = required;
    const cap = admission.Capability{
        .context = &ledger,
        .identity = .{ .controller = &ledger.controller, .backend_class = .gpu },
        .services = &.{ .reserve = Ledger.reserve },
    };
    const frame = (try routes.pool.acquireWithAdmission(cap)) orelse return error.MissingPhysicalFrame;
    var active = true;
    defer if (active) {
        _ = frame.finish() catch unreachable;
    };
    try frame.begin();
    var values_in = [_]f32{ 8, 8, 8, 8 };
    const packet_input = @import("../backends/tensor.zig").Tensor{
        .data = std.mem.sliceAsBytes(&values_in),
        .dtype = .f32,
        .shape = &.{ 2, 2 },
        .name = "packet",
        .allocator = a,
        .owns_data = false,
        .owns_shape = false,
    };
    const bound = try frame.bindHostInputs(&.{.{ .node_id = packet, .value = &packet_input }});
    var actual = try multi.executeMultiDevice(a, &graph, &plan, &mesh, .{
        .physical_frame = frame,
        .runtime_inputs = bound,
        .require_assigned_kernels = true,
        .planned_device_execution = target_kind == .metal,
        .collect_partition_stats = true,
    });
    defer actual.deinit(&mesh);
    const receipt = try frame.finish();
    active = false;
    try std.testing.expectEqualDeep(required, ledger.controller.snapshot());
    try std.testing.expect((try frame.reusableCredit(cap.identity, null)) == null);
    try std.testing.expectEqual(@as(u64, 4), receipt.transfers);
    try std.testing.expectEqual(@as(u64, 64), receipt.transfer_bytes);
    try std.testing.expectEqual(@as(u64, 4), receipt.dispatches);
    try std.testing.expectEqualSlices(device.DeviceId, &.{0}, actual.output_devices);
    const values = try target.toFloat32(actual.outputs[0], a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 8, 8, 8, 8 }, values);
}

test "Metal to Native partition transfer preserves a held download" {
    const build_options = @import("build_options");
    const metal_runtime = @import("../backends/metal_runtime.zig");
    if (!build_options.enable_metal or !metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const contexts = @import("../backends/compute_context.zig");
    var host_context = try contexts.BackendContext.init(allocator, .native, std.testing.io);
    defer host_context.deinit(allocator);
    var metal_context = try contexts.BackendContext.init(allocator, .metal, std.testing.io);
    defer metal_context.deinit(allocator);
    const host = host_context.computeBackend();
    const metal = metal_context.computeBackend();
    try checkHeldPartitionTransfer(&metal, &host);
}

test "CUDA partition transfers preserve held upload and download outputs" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const contexts = @import("../backends/compute_context.zig");
    var cuda_context = contexts.BackendContext.init(allocator, .cuda, std.testing.io) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer cuda_context.deinit(allocator);
    var host_context = try contexts.BackendContext.init(allocator, .native, std.testing.io);
    defer host_context.deinit(allocator);
    const host = host_context.computeBackend();
    const cuda = cuda_context.computeBackend();
    try checkHeldPartitionTransfer(&host, &cuda);
    try checkHeldPartitionTransfer(&cuda, &host);
}

fn physicalTransferTestSource(backend: *const ops.ComputeBackend, values: []const f32) !CT {
    const temporary = try backend.fromFloat32Shape(values, &.{@intCast(values.len)});
    if (comptime @import("build_options").enable_metal) {
        if (backend.kind() == .metal) {
            errdefer backend.free(temporary);
            const resident = (try @import("../ops/metal_compute.zig").MetalCompute.makeDeviceResident(backend, temporary)) orelse return error.MissingPhysicalTransfer;
            if (resident != temporary) backend.free(temporary);
            return resident;
        }
    }
    return temporary;
}

fn checkHeldPartitionTransfer(from: *const ops.ComputeBackend, to: *const ops.ComputeBackend) !void {
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const input = try builder.parameter("input", ml.graph.Shape.init(.f32, &.{4}));
    const boundary = try builder.neg(input);
    const output = try builder.gelu(boundary);
    try graph.markOutput(output);
    const partitioning = @import("../graph/partition.zig");
    const onlyGelu = struct {
        fn supports(op: ml.graph.OpCode) bool {
            return op == .fused_gelu;
        }
    }.supports;
    var partitions = try partitioning.partition(allocator, &graph, &.{
        .{ .backend = to.kind(), .priority = 10, .supports = &onlyGelu },
        .{ .backend = from.kind(), .priority = 0, .supports = &partitioning.supportsAll },
    });
    defer partitions.deinit();
    var plan = try buffers.build(allocator, &graph, &partitions, .{});
    defer plan.deinit();
    const pool = (try Pool.create(allocator, &graph, &plan, &.{ from, to }, &.{ null, null, null })) orelse return error.MissingPhysicalTransfer;
    defer pool.deinit();
    const frame = try Frame.create(pool);
    defer frame.deinit();

    const original = [_]f32{ -2, 3, -5, 7 };
    const replacement = [_]f32{ 1, 2, 3, 4 };
    const first = try physicalTransferTestSource(from, &original);
    defer from.free(first);
    const second = try physicalTransferTestSource(from, &replacement);
    defer from.free(second);

    const partition = partitions.node_assignment[output];
    const unplanned_source = try physicalTransferTestSource(to, &original);
    defer to.free(unplanned_source);
    try std.testing.expect((try frame.transfer(to, to, unplanned_source, boundary, partition)) == null);
    try std.testing.expectEqual(@as(u64, 0), frame.stats.transfers);
    try std.testing.expectEqual(@as(u64, 1), frame.stats.transfer_declines.provider_mismatch);
    {
        const held = (try frame.transfer(from, to, first, boundary, partition)) orelse return error.MissingPhysicalTransfer;
        defer to.free(held);
        try std.testing.expect((try frame.transfer(from, to, second, boundary, partition)) == null);
        try std.testing.expectEqual(@as(u64, 1), frame.stats.transfer_declines.destination_held);
        const observed = try to.toFloat32(held, allocator);
        defer allocator.free(observed);
        try std.testing.expectEqualSlices(f32, &original, observed);
        try std.testing.expectEqual(@as(u64, 1), frame.stats.transfers);
    }
    const reused = (try frame.transfer(from, to, second, boundary, partition)) orelse return error.MissingPhysicalTransfer;
    defer to.free(reused);
    const observed = try to.toFloat32(reused, allocator);
    defer allocator.free(observed);
    try std.testing.expectEqualSlices(f32, &replacement, observed);
    try std.testing.expectEqual(@as(u64, 2), frame.stats.transfers);
}
