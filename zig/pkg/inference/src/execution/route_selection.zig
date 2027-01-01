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

//! Cold route facts and exact metadata validation. This owner stores no frame
//! addresses. A selected predecessor grants readable logical data only; padded
//! output capacity is issued separately by its retained allocation Lease.
const std = @import("std");
const platform = @import("antfly_platform");
const ml = @import("ml");
const ops = @import("../ops/ops.zig");
const route = @import("kernel_route.zig");
const ownership = @import("storage_ownership.zig");
const facts = @import("prepared_routes.zig");
const physical = @import("physical_buffers.zig");
const contracts = @import("../graph/backend_contracts.zig");
const NodeId = ml.graph.NodeId;
const max_planes = ops.kernel_descriptor.max_auxiliaries + 1;
var epochs: std.atomic.Value(u64) = .init(1);
fn nextEpoch() !u64 {
    var old = epochs.load(.monotonic);
    while (true) {
        if (old == std.math.maxInt(u64)) return error.PreparedRouteEpochExhausted;
        if (epochs.cmpxchgWeak(old, old + 1, .monotonic, .monotonic)) |actual| old = actual else return old;
    }
}

/// Immutable topology for one prepared variant. Variant hits reuse these facts;
/// selection refreshes never rescan the whole graph for each affine view.
const AliasIndex = struct {
    allocator: std.mem.Allocator,
    by_node: []?usize,
    offsets: []usize,
    consumers: []NodeId,

    fn init(a: std.mem.Allocator, nodes: usize, aliases: []const @import("metadata_alias.zig").Plan, graph: ?*const ml.graph.Graph) !AliasIndex {
        const by_node = try a.alloc(?usize, if (aliases.len == 0) 0 else nodes);
        errdefer a.free(by_node);
        @memset(by_node, null);
        for (aliases, 0..) |alias, index| {
            if (alias.node >= nodes or alias.source >= nodes or by_node[alias.node] != null) return error.InvalidMetadataAlias;
            by_node[alias.node] = index;
        }
        const indexed = graph != null and aliases.len != 0;
        if (indexed and graph.?.nodeCount() != nodes) return error.InvalidReachabilityTable;
        const offsets = try a.alloc(usize, if (indexed) nodes + 1 else 0);
        errdefer a.free(offsets);
        @memset(offsets, 0);
        if (indexed) {
            for (graph.?.nodes.items) |node| for (node.getInputs()) |input| {
                if (input < nodes) offsets[input + 1] += 1;
            };
            for (1..offsets.len) |i| offsets[i] += offsets[i - 1];
        }
        const consumers = try a.alloc(NodeId, if (indexed) offsets[nodes] else 0);
        errdefer a.free(consumers);
        if (indexed) {
            const cursor = try a.dupe(usize, offsets[0..nodes]);
            defer a.free(cursor);
            for (graph.?.nodes.items, 0..) |node, id| for (node.getInputs()) |input| {
                if (input >= nodes) continue;
                consumers[cursor[input]] = @intCast(id);
                cursor[input] += 1;
            };
        }
        return .{ .allocator = a, .by_node = by_node, .offsets = offsets, .consumers = consumers };
    }
    fn deinit(self: AliasIndex) void {
        self.allocator.free(self.by_node);
        self.allocator.free(self.offsets);
        self.allocator.free(self.consumers);
    }
    fn aliasForNode(self: AliasIndex, node: NodeId) ?usize {
        return if (node < self.by_node.len) self.by_node[node] else null;
    }
    fn uses(self: AliasIndex, node: NodeId) []const NodeId {
        return if (node + 1 < self.offsets.len) self.consumers[self.offsets[node]..self.offsets[node + 1]] else &.{};
    }
};

pub const Selection = struct {
    allocator: std.mem.Allocator,
    epoch: u64,
    inputs: *facts.ImmutableBindings,
    routes: []?route.Owned,
    planes: [][max_planes]ownership.Plane,
    plane_counts: []u8,
    literal_enabled: []bool,
    alias_enabled: []bool = &.{},
    alias_index: ?AliasIndex = null,
    invocation_nodes: []NodeId = &.{},
    planes_witnessed: []bool = &.{},
    transfer_planes: []?ownership.Plane = &.{},
    literal_claim_selection: ?*physical.SharedLiteralStore.LiteralSelection = null,

    pub fn create(pool: *physical.Pool, runtime: []const route.InputBinding) !Selection {
        return createWithAuthority(pool, runtime, null);
    }
    pub fn createWithAuthority(pool: *physical.Pool, runtime: []const route.InputBinding, authority: ?@import("backend_operation.zig").Borrowed) !Selection {
        return createSourceWithAuthority(pool, .{ .slice = runtime }, authority);
    }
    pub fn createSourceWithAuthority(pool: *physical.Pool, runtime: facts.InputSource, authority: ?@import("backend_operation.zig").Borrowed) !Selection {
        const allocator = pool.allocator;
        for (0..runtime.len()) |index| {
            const input = try runtime.at(index);
            const slot = pool.plan.slotForNode(input.node_id) orelse return error.InvalidKernelInputBinding;
            if (pool.immutable_bindings) |immutable| if (immutable.find(input.node_id) != null) return error.InvalidRuntimeKernelFact;
            if (!slot.roles.runtime_input and slot.kind != .runtime_input) return error.InvalidKernelInputBinding;
            switch (input.value) {
                .tensor, .planned => return error.InvalidRuntimeKernelFact,
                .resident, .imported_host, .imported_device, .unknown => {},
            }
        }
        const inputs = try facts.ImmutableBindings.createSource(allocator, runtime);
        errdefer inputs.release();
        const selected = try allocator.alloc(?route.Owned, pool.kernels.len);
        errdefer allocator.free(selected);
        @memset(selected, null);
        const planes = try allocator.alloc([max_planes]ownership.Plane, selected.len);
        errdefer allocator.free(planes);
        const counts = try allocator.alloc(u8, selected.len);
        errdefer allocator.free(counts);
        @memset(counts, 0);
        const enabled = try allocator.alloc(bool, if (pool.literal_store) |store| store.literals.len else 0);
        errdefer allocator.free(enabled);
        const aliases = try allocator.alloc(bool, pool.metadata_aliases.len);
        errdefer allocator.free(aliases);
        @memset(aliases, true);
        const witnessed = try allocator.alloc(bool, selected.len);
        errdefer allocator.free(witnessed);
        @memset(witnessed, false);
        const alias_index = try AliasIndex.init(allocator, selected.len, pool.metadata_aliases, pool.coverage_graph);
        errdefer alias_index.deinit();
        const epoch = try nextEpoch();
        const transfer_planes = try allocator.alloc(?ownership.Plane, pool.transfers.len);
        errdefer allocator.free(transfer_planes);
        for (pool.transfers, transfer_planes) |maybe, *plane| {
            plane.* = if (maybe) |transfer| try densePlane(transfer.shape, pool.backends[transfer.backend_index], .primary, epoch) else null;
        }
        var self = Selection{ .allocator = allocator, .epoch = epoch, .inputs = inputs, .routes = selected, .planes = planes, .plane_counts = counts, .literal_enabled = enabled, .alias_enabled = aliases, .alias_index = alias_index, .planes_witnessed = witnessed, .transfer_planes = transfer_planes };
        errdefer self.clearRoutes();
        errdefer allocator.free(self.invocation_nodes);
        try self.refreshWithAuthority(pool, authority);
        return self;
    }

    /// Rebuild after cold selection/refresh only. Publish atomically on success.
    pub fn finalizeValidationWorklist(self: *Selection) !void {
        var count: usize = 0;
        for (self.routes) |maybe| if (maybe) |owned| {
            if (owned.validation_scope == .invocation) count += 1;
        };
        const nodes = try self.allocator.alloc(NodeId, count);
        var next: usize = 0;
        for (self.routes, 0..) |maybe, node| if (maybe) |owned| {
            if (owned.validation_scope == .invocation) {
                nodes[next] = @intCast(node);
                next += 1;
            }
        };
        self.allocator.free(self.invocation_nodes);
        self.invocation_nodes = nodes;
    }

    /// Cold only, before a Frame/admission claim exists. Region recoloring can
    /// change output allocation IDs without changing semantic input layouts.
    pub fn refresh(self: *Selection, pool: *physical.Pool) !void {
        return self.refreshWithAuthority(pool, null);
    }
    pub fn refreshWithAuthority(self: *Selection, pool: *physical.Pool, authority: ?@import("backend_operation.zig").Borrowed) !void {
        self.clearRoutes();
        if (self.literal_claim_selection) |claim| claim.release();
        self.literal_claim_selection = null;
        // Installing regions can qualify consumers that had no ordinary route
        // during the preceding selection. Recompute the literal fixed point.
        @memset(self.literal_enabled, true);
        if (pool.plan.execution_reachable) |reachable| {
            if (reachable.len != pool.plan.node_slots.len) return error.InvalidReachabilityTable;
            if (pool.literal_store) |store| for (store.literals, self.literal_enabled) |literal, *active| {
                active.* = reachable[literal.node];
            };
        }
        if (pool.literal_store) |store| {
            var baked = pool.baked_region_literals.keyIterator();
            while (baked.next()) |node| {
                const index = store.node_indices[node.*];
                if (index != ml.graph.null_node) self.literal_enabled[index] = false;
            }
        }
        const stable = try self.allocator.alloc(bool, if (self.alias_index) |index| index.by_node.len else 0);
        defer self.allocator.free(stable);
        while (true) {
            try self.select(pool, authority);
            var changed = false;
            if (pool.literal_store) |store| for (store.literals, 0..) |literal, index| {
                if (!self.literal_enabled[index] or store.backends[literal.backend_index].kind() == .native) continue;
                for (literal.consumers) |consumer| {
                    if (consumer < self.routes.len) {
                        if (self.routes[consumer] != null) continue;
                        if (pool.regionForNode(consumer)) |installed| {
                            if (std.mem.indexOfScalar(NodeId, installed.owner.input_nodes, literal.node) != null or
                                std.mem.indexOfScalar(NodeId, installed.owner.literal_nodes, literal.node) != null) continue;
                        }
                    }
                    self.literal_enabled[index] = false;
                    changed = true;
                    break;
                }
            };
            // Legacy lazy consumers may materialize their input wrapper. Never
            // freeze its affine planes for another exact consumer in that case.
            if (pool.coverage_graph != null and stable.len != 0) {
                // Classify each source once, even when thousands of views fan
                // out from it. Reuse the immutable consumer index on refresh.
                @memset(stable, true);
                for (stable, 0..) |*safe, source| {
                    for (self.alias_index.?.uses(@intCast(source))) |consumer| {
                        if (pool.plan.slotForNode(consumer) == null or self.routes[consumer] != null) continue;
                        // A covered operation has no ordinary interpreter
                        // dispatch that could materialize a metadata view.
                        if (pool.regionForNode(consumer) != null) continue;
                        const exact_alias = if (self.alias_index.?.aliasForNode(consumer)) |next|
                            self.alias_enabled[next] and self.plane_counts[consumer] == 1
                        else
                            false;
                        if (!exact_alias) {
                            safe.* = false;
                            break;
                        }
                    }
                }
                for (pool.metadata_aliases, 0..) |alias, index| {
                    if (!self.alias_enabled[index] or self.plane_counts[alias.node] == 0) continue;
                    if (!stable[alias.node] or !stable[alias.source]) {
                        self.alias_enabled[index] = false;
                        changed = true;
                    }
                }
            }
            if (!changed) break;
            self.clearRoutes();
        }
        try self.finalizeValidationWorklist();
        if (pool.literal_store) |store| self.literal_claim_selection = try physical.SharedLiteralStore.LiteralSelection.create(self.allocator, store, self.literal_enabled);
    }

    fn clearRoutes(self: *Selection) void {
        for (self.routes) |*selected| if (selected.*) |*owned| {
            owned.deinit();
            selected.* = null;
        };
        @memset(self.plane_counts, 0);
        @memset(self.planes_witnessed, false);
    }

    pub fn deinit(self: *Selection) void {
        self.deinitWithCleanup(.{});
    }
    pub fn deinitWithCleanup(self: *Selection, cleanup: @import("cleanup_context.zig").Context) void {
        self.clearRoutes();
        if (self.literal_claim_selection) |selected| selected.releaseWithCleanup(cleanup);
        self.inputs.releaseWithCleanup(cleanup);
        self.allocator.free(self.routes);
        self.allocator.free(self.planes);
        self.allocator.free(self.plane_counts);
        self.allocator.free(self.literal_enabled);
        self.allocator.free(self.alias_enabled);
        if (self.alias_index) |index| index.deinit();
        self.allocator.free(self.invocation_nodes);
        self.allocator.free(self.planes_witnessed);
        self.allocator.free(self.transfer_planes);
        self.* = undefined;
    }

    pub fn enabledAliasIndex(self: *const Selection, node: NodeId) ?usize {
        const index = (self.alias_index orelse return null).aliasForNode(node) orelse return null;
        return if (self.alias_enabled[index]) index else null;
    }

    pub fn output(self: *const Selection, pool: *const physical.Pool, node: NodeId, bytes: usize) route.OutputSlot {
        const kernel = pool.kernels[node].?;
        return .{ .allocation = kernel.output_allocation, .node = node, .epoch = self.epoch, .logical = kernel.descriptor.output_shape, .writable_bytes = bytes };
    }

    pub fn binding(self: *const Selection, pool: *const physical.Pool, node: NodeId, runtime: []const route.InputBinding) route.Binding {
        for (runtime) |entry| if (entry.node_id == node) return entry.value;
        if (pool.immutable_bindings) |immutable| if (immutable.find(node)) |value| return value;
        if (node < self.plane_counts.len and self.plane_counts[node] != 0) return .{ .planned = .{ .logical = pool.plan.slotForNode(node).?.desc.shape, .planes = self.planes[node][0..self.plane_counts[node]] } };
        // Alias layout/offset must be supplied by an authoritative provider;
        // following only allocation IDs would invent dense representation.
        return .unknown;
    }

    // Only the retained snapshot reaches this path. Its existing exact index
    // supplies both facts from one lookup; arbitrary public slices keep their
    // original duplicate/equality validation and linear binding adapter.
    const RetainedInput = struct { value: route.Binding, witnessed: bool };
    fn retainedInput(self: *const Selection, pool: *const physical.Pool, node: NodeId) RetainedInput {
        if (self.inputs.find(node)) |value| return .{ .value = value, .witnessed = switch (value) {
            .resident, .imported_host, .imported_device => true,
            else => false,
        } };
        if (pool.immutable_bindings) |immutable| if (immutable.find(node)) |value| return .{ .value = value, .witnessed = false };
        if (node < self.plane_counts.len and self.plane_counts[node] != 0) return .{
            .value = .{ .planned = .{ .logical = pool.plan.slotForNode(node).?.desc.shape, .planes = self.planes[node][0..self.plane_counts[node]] } },
            .witnessed = node < self.planes_witnessed.len and self.planes_witnessed[node],
        };
        return .{ .value = .unknown, .witnessed = false };
    }

    /// A consumer sees the destination representation of an assigned copy.
    /// The producer fact remains available to other partitions. Until the
    /// whole program has admission evidence, validate the dispatch at runtime.
    fn kernelInput(self: *const Selection, pool: *const physical.Pool, consumer: NodeId, source: NodeId, retained: RetainedInput) RetainedInput {
        if (self.transfer_planes.len == 0) return retained;
        const slot = pool.plan.slotForNode(consumer) orelse return retained;
        const index = pool.plan.transfer_index.get(@import("buffer_plan.zig").transferKey(source, slot.partition_index)) orelse return retained;
        if (index >= pool.plan.transfers.len) return .{ .value = .unknown, .witnessed = false };
        const edge = pool.plan.transfers[index];
        // Placement between partitions on the same provider preserves
        // the producer's backing and its selected representation.
        if (edge.source_backend == edge.target_backend and pool.hasUniqueProvider(edge.source_backend)) return retained;
        if (index >= self.transfer_planes.len or self.transfer_planes[index] == null) return .{ .value = .unknown, .witnessed = false };
        const plane: *const [1]ownership.Plane = @ptrCast(&self.transfer_planes[index].?);
        return .{ .value = .{ .planned = .{ .logical = plane[0].descriptor.shape, .planes = plane } }, .witnessed = false };
    }

    fn readOnlyHostInputs(pool: *const physical.Pool, current: NodeId) [3]bool {
        var result: [3]bool = @splat(false);
        const graph = pool.coverage_graph orelse return result;
        const reachable = pool.coverage_reachable orelse return result;
        if (reachable.len != graph.nodeCount()) return result;
        const kernel = pool.kernels[current].?;
        // The current reachable consumer itself contradicts the original ALL
        // CUDA-gather consumers predicate. Canonical Native identity is a pure
        // kind proof; do not invoke an extra foreign backendKind callback.
        // Require exact graph/kernel correspondence. Rewritten, unreachable,
        // foreign gather or malformed backend cases retain the complete scan.
        const known_current = current < graph.nodeCount() and reachable[current] and
            std.mem.eql(NodeId, graph.nodes.items[current].getInputs(), kernel.inputs[0..kernel.descriptor.input_count]);
        if (known_current and (kernel.descriptor.operation != .gather or
            (kernel.backend_index < pool.backends.len and pool.backends[kernel.backend_index].vtable == &@import("../ops/native_compute.zig").vtable_impl))) return result;
        for (kernel.inputs[0..kernel.descriptor.input_count], 0..) |source, position| {
            const slot = pool.plan.slotForNode(source) orelse continue;
            if (slot.kind != .runtime_input or slot.roles.graph_output) continue;
            if (known_current and position != 1) continue;
            var seen = false;
            var valid = true;
            for (graph.nodes.items, 0..) |node, id| {
                if (!reachable[id]) continue;
                for (node.getInputs(), 0..) |input, input_index| if (input == source) {
                    seen = true;
                    const consumer = pool.kernels[id] orelse {
                        valid = false;
                        continue;
                    };
                    if (consumer.descriptor.operation != .gather or input_index != 1 or consumer.inputs[1] != source or consumer.backend_index >= pool.backends.len or pool.backends[consumer.backend_index].kind() != .cuda) valid = false;
                };
            }
            result[position] = seen and valid;
        }
        return result;
    }

    pub fn densePlane(shape: ml.graph.Shape, backend: ops.ComputeBackend, role: @FieldType(ownership.Plane, "role"), epoch: u64) !ownership.Plane {
        const alignment = try @import("../ops/physical_storage.zig").minimumAlignment(backend);
        const kind = backend.kind();
        const elements = shape.numElements() orelse return error.InvalidPreparedKernelShape;
        if (elements <= 0) return error.InvalidPreparedKernelShape;
        const bytes = try std.math.mul(usize, @intCast(elements), shape.dtype.byteSize());
        var descriptor = contracts.TensorDesc.init(shape, switch (kind) {
            .native => if (shape.dtype == .f32) .host_f32 else .host_dense,
            .cuda => .cuda_buffer,
            .metal => .metal_buffer,
            else => return error.UnsupportedPreparedKernelBackend,
        });
        descriptor.current_backend = kind;
        descriptor.resident_backend = kind;
        return .{ .descriptor = descriptor, .role = role, .storage_epoch = epoch, .byte_offset = 0, .base_alignment = alignment, .logical_bytes = bytes, .readable_bytes = bytes };
    }

    fn select(self: *Selection, pool: *physical.Pool, authority: ?@import("backend_operation.zig").Borrowed) !void {
        if (pool.literal_store) |store| for (store.literals, 0..) |literal, index| {
            if (!self.literal_enabled[index]) continue;
            self.planes[literal.node][0] = try densePlane(literal.shape, store.backends[literal.backend_index], .primary, self.epoch);
            self.plane_counts[literal.node] = 1;
            self.planes_witnessed[literal.node] = true;
        };
        // The physical plan records actual submission order. Graph IDs are not
        // necessarily topological after independent branches are partitioned.
        const order = try self.allocator.alloc(NodeId, pool.kernels.len);
        defer self.allocator.free(order);
        for (order, 0..) |*node, index| node.* = @intCast(index);
        std.mem.sort(NodeId, order, @as(*const @import("buffer_plan.zig").BufferPlan, &pool.plan), struct {
            fn less(plan: *const @import("buffer_plan.zig").BufferPlan, a: NodeId, b: NodeId) bool {
                return plan.positionForNode(a) < plan.positionForNode(b);
            }
        }.less);
        for (order) |node| {
            // A selected region's assigned publication is the representation
            // authority for later consumers. Covered intermediates get no
            // invented plane or independent per-node numerical owner.
            if (pool.regionForNode(node)) |installed| {
                for (installed.owner.requirements.outputs) |publication| if (publication.node == node) {
                    self.planes[node][0] = try densePlane(publication.logical, pool.backends[installed.backend_index], .primary, self.epoch);
                    self.plane_counts[node] = 1;
                    self.planes_witnessed[node] = true;
                };
                continue;
            }
            if (try self.selectAlias(pool, node)) continue;
            const kernel = if (pool.kernels[node]) |*value| value else continue;
            const backend = pool.backends[kernel.backend_index];
            const functions = backend.vtable.kernels orelse continue;
            if (!functions.accepts(backend.vtable)) continue;
            const prepare = functions.prepareKernelRoute orelse continue;
            var incoming: [3]route.Binding = undefined;
            var witnesses: [3]bool = @splat(false);
            var integer_literals: [3]bool = @splat(false);
            var output_witnessed = true;
            for (kernel.inputs[0..kernel.descriptor.input_count], 0..) |input, index| {
                const retained = self.kernelInput(pool, node, input, self.retainedInput(pool, input));
                incoming[index] = retained.value;
                witnesses[index] = retained.witnessed;
                if (retained.witnessed) if (pool.literal_store) |store| {
                    const literal = store.node_indices[input];
                    if (literal != ml.graph.null_node and self.literal_enabled[literal]) {
                        const dtype = store.literals[literal].shape.dtype;
                        integer_literals[index] = dtype == .i32 or dtype == .i64;
                    }
                };
                output_witnessed = output_witnessed and witnesses[index];
            }
            const owned = (try prepare(backend.ptr, .{ .metadata_authority = authority, .allocator = self.allocator, .implementation = .{ .context = backend.ptr, .table = backend.vtable }, .descriptor = &kernel.descriptor, .host_readonly_inputs = readOnlyHostInputs(pool, node), .integer_literal_inputs = integer_literals, .inputs = incoming[0..kernel.descriptor.input_count], .inputs_witnessed = witnesses, .output = self.output(pool, node, 0) })) orelse continue;
            self.routes[node] = owned;
            const required = owned.requirements;
            if (required.auxiliaries.count > ops.kernel_descriptor.max_auxiliaries) return error.InvalidPreparedKernelRequirements;
            const logical = kernel.descriptor.output_shape;
            const primary = try densePlane(logical, backend, .primary, self.epoch);
            if ((logical.dtype != .f32 and logical.dtype != .i32 and logical.dtype != .i64) or required.primary_bytes < primary.logical_bytes or required.primary_alignment == 0 or !std.math.isPowerOfTwo(required.primary_alignment)) return error.InvalidPreparedKernelRequirements;
            if (owned.implementation.context != backend.ptr or owned.implementation.table != @as(*const anyopaque, backend.vtable)) return error.InvalidPreparedKernelImplementation;
            self.planes[node][0] = primary;
            var count: u8 = 1;
            for (required.auxiliaries.items()) |auxiliary| {
                if (count == max_planes) return error.InvalidPreparedKernelRequirements;
                self.planes[node][count] = try densePlane(auxiliary.shape, backend, switch (auxiliary.role) {
                    .bf16_mirror => .bf16_mirror,
                    .mean => .mean,
                    .inverse_std => .inverse_std,
                }, self.epoch);
                count += 1;
            }
            self.plane_counts[node] = count;
            // Publish representation authority only after this exact producer
            // validates its live inputs/profile and assigned output geometry.
            // A materializing kernel can guarantee its output layout while its
            // source weight remains mutable and invocation-validated.
            try owned.validate(.{ .inputs = incoming[0..kernel.descriptor.input_count], .output = self.output(pool, node, required.primary_bytes) });
            self.planes_witnessed[node] = output_witnessed or owned.output_plane_metadata == .assigned_dense;
        }
    }

    fn selectAlias(self: *Selection, pool: *const physical.Pool, node: NodeId) !bool {
        if (pool.plan.slotForNode(node) == null) return false;
        if (if (self.alias_index) |index| index.aliasForNode(node) else null) |alias_index| alias_candidate: {
            if (!self.alias_enabled[alias_index]) break :alias_candidate;
            const alias = pool.metadata_aliases[alias_index];
            const slot = pool.plan.slotForNode(node).?;
            const source = self.retainedInput(pool, alias.source);
            const incoming = source.value;
            const root = @import("metadata_alias.zig").fullSpanRoot(&pool.plan, alias.source, slot.backend);
            if (alias.input.dtype != .f32 and (incoming != .planned or root == null or (root.?.kind != .allocation and root.?.kind != .constant))) {
                self.alias_enabled[alias_index] = false;
                break :alias_candidate;
            }
            if (alias.kind == .contiguous_slice and (root == null or root.?.kind != .allocation)) {
                self.alias_enabled[alias_index] = false;
                break :alias_candidate;
            }
            const device_input = if (slot.backend == .cuda and root != null and root.?.kind == .runtime_input)
                self.inputs.find(root.?.node_id)
            else
                null;
            const static_input = if (slot.backend == .cuda and root != null and root.?.kind == .runtime_input and device_input == null)
                if (pool.immutable_bindings) |bindings| bindings.find(root.?.node_id) else null
            else
                null;
            const owned_gpu_root = if (root) |value| switch (value.kind) {
                .allocation => true,
                .constant => slot.backend == .cuda and value.desc.shape.dtype == .f32 and source.witnessed,
                .runtime_input => (device_input != null and device_input.? == .imported_device) or (static_input != null and static_input.? == .tensor),
                else => false,
            } else false;
            if (slot.backend != .native and (!owned_gpu_root or
                (incoming != .planned and incoming != .imported_device and (incoming != .tensor or static_input == null)) or
                (incoming == .planned and incoming.planned.planes.len != 1)))
            {
                // Preserve the existing ordinary GPU reshape facts/dispatch.
                // No exact retained Frame hook is claimed for external inputs.
                self.alias_enabled[alias_index] = false;
                break :alias_candidate;
            }
            for (pool.backends) |backend| {
                if (backend.kind() != slot.backend) continue;
                const functions = backend.vtable.kernels orelse continue;
                if (!functions.accepts(backend.vtable) or functions.createMetadataAlias == null) continue;
                // Public host facts describe import semantics, not a retained
                // aliasable CT. Its ordinary ingress/legacy owner stays opaque.
                const primary = if (incoming == .imported_device) direct: {
                    if (alias.input.dtype != .f32 or !@import("assigned_kernel_route.zig").bindingDense(backend, incoming, alias.input)) break :direct null;
                    const plane = try densePlane(alias.input, backend, .primary, self.epoch);
                    self.planes[alias.source][0] = plane;
                    self.plane_counts[alias.source] = 1;
                    self.planes_witnessed[alias.source] = true;
                    break :direct plane;
                } else try @import("dense_alias.zig").primary(incoming, backend, alias.input);
                var backing = primary orelse continue;
                if (incoming == .tensor and slot.backend == .cuda) {
                    const verify = functions.physicalReplayImmutableSupported orelse continue;
                    const query = functions.storageOwnership orelse continue;
                    var access = ownership.ReadOnly{};
                    if (!(try verify(backend.ptr, incoming.tensor.value, alias.input)) or
                        try query(backend.ptr, incoming.tensor.value, access.visitor()) != .complete or !access.value) continue;
                    backing.storage_epoch = self.epoch;
                    self.planes[alias.source][0] = backing;
                    self.plane_counts[alias.source] = 1;
                    self.planes_witnessed[alias.source] = true;
                }
                const plane = alias.apply(backing) orelse continue;
                self.planes[node][0] = plane;
                self.plane_counts[node] = 1;
                self.planes_witnessed[node] = source.witnessed or (slot.backend == .cuda and incoming == .tensor);
                return true;
            }
            // A declined Native affine alias must not regain stale facts.
            // Ordinary GPU input/legacy reshape behavior remains unchanged.
            if (slot.backend == .native) return false;
            self.alias_enabled[alias_index] = false;
            break :alias_candidate;
        }
        if (pool.plan.slotForNode(node)) |slot| if (slot.backend == .native) return false;
        if (node >= pool.reshape_sources.len) return false;
        const source = pool.reshape_sources[node];
        if (source == ml.graph.null_node) return false;
        const source_slot = pool.plan.slotForNode(source) orelse return false;
        const output_slot = pool.plan.slotForNode(node) orelse return false;
        const retained = self.retainedInput(pool, source);
        const binding_value = retained.value;
        for (pool.backends) |backend| {
            if (backend.kind() != output_slot.backend) continue;
            const functions = backend.vtable.kernels orelse continue;
            if (!functions.accepts(backend.vtable) or !functions.physicalReplayReshapeViews) continue;
            const candidate = if (binding_value == .imported_host) imported: {
                const host = binding_value.imported_host;
                if (host.target != backend.kind() or !host.logical.eq(source_slot.desc.shape)) break :imported null;
                break :imported try densePlane(host.logical, backend, .primary, self.epoch);
            } else if (binding_value == .imported_device) imported: {
                const device = binding_value.imported_device;
                if (device.logical.dtype != .f32 or !@import("assigned_kernel_route.zig").bindingDense(backend, binding_value, source_slot.desc.shape)) break :imported null;
                break :imported try densePlane(device.logical, backend, .primary, self.epoch);
            } else try @import("dense_alias.zig").primary(binding_value, backend, source_slot.desc.shape);
            const primary = candidate orelse continue;
            const alias = @import("dense_alias.zig").reshapePlane(primary, source_slot.desc.shape, output_slot.desc.shape, backend.kind(), source) orelse continue;
            self.planes[node][0] = alias;
            self.plane_counts[node] = 1;
            self.planes_witnessed[node] = retained.witnessed;
            return true;
        }
        return false;
    }

    fn equalPlanes(a: []const ownership.Plane, b: []const ownership.Plane) bool {
        if (a.len != b.len) return false;
        for (a, b) |left, right| if (!std.meta.eql(left, right)) return false;
        return true;
    }
    fn equalBinding(a: route.Binding, b: route.Binding) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .unknown => true,
            .imported_host => |value| std.meta.eql(value, b.imported_host),
            .imported_device => |value| std.meta.eql(value, b.imported_device),
            .tensor => |value| value.value == b.tensor.value and std.meta.eql(value.implementation, b.tensor.implementation),
            .planned => |value| std.meta.eql(value.logical, b.planned.logical) and equalPlanes(value.planes, b.planned.planes),
            .resident => |value| std.meta.eql(value.logical, b.resident.logical) and std.meta.eql(value.implementation, b.resident.implementation) and equalPlanes(value.planes, b.resident.planes),
        };
    }
    fn matchesInputs(self: *const Selection, runtime: []const route.InputBinding) bool {
        if (runtime.len != self.inputs.entries.len) return false;
        for (self.inputs.entries) |saved| {
            var found = false;
            for (runtime) |input| if (input.node_id == saved.node_id) {
                if (found or !equalBinding(saved.value, input.value)) return false;
                found = true;
            };
            if (!found) return false;
        }
        return true;
    }
    pub fn matches(self: *const Selection, pool: *const physical.Pool, runtime: []const route.InputBinding) bool {
        if (!self.matchesInputs(runtime)) return false;
        for (self.invocation_nodes) |node| {
            const owned = self.routes[node].?;
            const kernel = pool.kernels[node].?;
            var incoming: [3]route.Binding = undefined;
            for (kernel.inputs[0..kernel.descriptor.input_count], 0..) |input, index| incoming[index] = self.kernelInput(pool, node, input, .{ .value = self.binding(pool, input, runtime), .witnessed = false }).value;
            if (!owned.vtable.matches(owned.context, .{ .inputs = incoming[0..kernel.descriptor.input_count], .output = self.output(pool, node, owned.requirements.primary_bytes) })) return false;
        }
        return true;
    }
    pub fn validate(self: *const Selection, pool: *const physical.Pool, runtime: []const route.InputBinding) !void {
        if (!self.matchesInputs(runtime)) return error.PreparedKernelBindingChanged;
        return self.validatePolicies(pool, runtime);
    }
    pub fn validateRetainedPolicies(self: *const Selection, pool: *const physical.Pool) !void {
        return self.validatePolicies(pool, null);
    }
    fn validatePolicies(self: *const Selection, pool: *const physical.Pool, runtime: ?[]const route.InputBinding) !void {
        for (self.invocation_nodes) |node| {
            const owned = self.routes[node].?;
            const kernel = pool.kernels[node].?;
            var incoming: [3]route.Binding = undefined;
            for (kernel.inputs[0..kernel.descriptor.input_count], 0..) |input, index| {
                const retained: RetainedInput = if (runtime) |public| .{ .value = self.binding(pool, input, public), .witnessed = false } else self.retainedInput(pool, input);
                incoming[index] = self.kernelInput(pool, node, input, retained).value;
            }
            try owned.validate(.{ .inputs = incoming[0..kernel.descriptor.input_count], .output = self.output(pool, node, owned.requirements.primary_bytes) });
        }
    }
};

test "prepared transfer facts expose only the consuming Metal partition representation" {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const Context = @import("../backends/compute_context.zig").BackendContext;
    var host_context = try Context.init(a, .native, std.testing.io);
    defer host_context.deinit(a);
    var device_context = try Context.init(a, .metal, std.testing.io);
    defer device_context.deinit(a);
    const host = host_context.computeBackend();
    const metal = device_context.computeBackend();

    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const x = try builder.parameter("host", shape);
    const first = try builder.neg(x);
    const consumer = try builder.absOp(first);
    try graph.markOutput(consumer);
    const partition = @import("../graph/partition.zig");
    var parts = [_]partition.Partition{
        .{ .backend = .native, .node_ids = &.{ x, first }, .external_inputs = &.{} },
        .{ .backend = .metal, .node_ids = &.{consumer}, .external_inputs = &.{.{ .node_id = first, .source_partition = 0 }} },
    };
    const placement: partition.PartitionPlan = .{
        .allocator = a,
        .partitions = &parts,
        .node_assignment = &.{ 0, 0, 1 },
        .node_operator_plans = &.{ null, null, null },
        .owns_executors = false,
    };
    var plan = try @import("buffer_plan.zig").build(a, &graph, &placement, .{});
    defer plan.deinit();
    const pool = (try physical.Pool.create(a, &graph, &plan, &.{ &host, &metal }, placement.node_operator_plans)) orelse return error.MissingPhysicalPool;
    defer pool.deinit();
    var selection = try Selection.create(pool, &.{});
    defer selection.deinit();

    const original = [1]ownership.Plane{try Selection.densePlane(shape, host, .primary, selection.epoch)};
    const source: Selection.RetainedInput = .{ .value = .{ .planned = .{ .logical = shape, .planes = &original } }, .witnessed = true };
    const selected_route = selection.routes[consumer] orelse return error.MissingPreparedKernelRoute;
    try std.testing.expectEqual(.invocation, selected_route.validation_scope);
    try std.testing.expect(selection.matches(pool, &.{}));
    const projected = selection.kernelInput(pool, consumer, first, source);
    try std.testing.expect(!projected.witnessed);
    try std.testing.expectEqual(.metal, projected.value.planned.planes[0].descriptor.current_backend);
    try std.testing.expectEqual(.metal_buffer, projected.value.planned.planes[0].descriptor.storage);
    const local = selection.kernelInput(pool, first, x, source);
    try std.testing.expect(local.witnessed);
    try std.testing.expectEqual(.native, local.value.planned.planes[0].descriptor.current_backend);
    // Compatibility copies cannot use the producer's representation as a
    // destination guarantee when the physical transfer is unavailable.
    try std.testing.expectEqual(@as(usize, 1), selection.transfer_planes.len);
    selection.transfer_planes[0] = null;
    const unplanned = selection.kernelInput(pool, consumer, first, source);
    try std.testing.expect(!unplanned.witnessed);
    try std.testing.expect(unplanned.value == .unknown);
    try std.testing.expect(!selection.matches(pool, &.{}));
}

test "invocation validation worklist excludes immutable programs and refresh is failure atomic" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const Methods = struct {
                fn matches(_: *anyopaque, _: route.Validate) bool {
                    return true;
                }
                fn validate(_: *anyopaque, _: route.Validate) !void {}
                fn deinit(_: *anyopaque) void {}
                const table = route.Owned.VTable{ .matches = matches, .validate = validate, .deinit = deinit };
            };
            const value = route.Owned{ .context = @ptrFromInt(8), .implementation = .{ .context = @ptrFromInt(8), .table = @ptrFromInt(8) }, .key = 1, .requirements = .{ .primary_bytes = 4, .profile = 1 }, .vtable = &Methods.table };
            var entries = [_]?route.Owned{ value, value, null };
            entries[0].?.validation_scope = .prepared_program;
            var selection = Selection{ .allocator = a, .epoch = 1, .inputs = undefined, .routes = &entries, .planes = &.{}, .plane_counts = &.{}, .literal_enabled = &.{} };
            defer a.free(selection.invocation_nodes);
            try selection.finalizeValidationWorklist();
            try std.testing.expectEqualSlices(NodeId, &.{1}, selection.invocation_nodes);
            entries[0].?.validation_scope = .invocation;
            try selection.finalizeValidationWorklist();
            try std.testing.expectEqualSlices(NodeId, &.{ 0, 1 }, selection.invocation_nodes);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "invocation worklist validates dynamic owners once and always rejects changed public facts" {
    const a = std.testing.allocator;
    const Probe = struct {
        matches_count: usize = 0,
        validation_count: usize = 0,
        allowed: bool = true,
        fn matches(raw: *anyopaque, _: route.Validate) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.matches_count += 1;
            return self.allowed;
        }
        fn validate(raw: *anyopaque, _: route.Validate) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.validation_count += 1;
            if (!self.allowed) return error.PreparedKernelBindingChanged;
        }
        fn deinit(_: *anyopaque) void {}
        const table = route.Owned.VTable{ .matches = matches, .validate = validate, .deinit = deinit };
    };
    var dynamic = Probe{};
    var fixed = Probe{};
    const shape = ml.graph.Shape.init(.f32, &.{4});
    const descriptor = ops.kernel_descriptor.Descriptor{ .operation = .{ .unary = .negate }, .input_count = 1, .input_shapes = .{ shape, .{}, .{} }, .output_shape = shape };
    var kernels = [_]?physical.KernelPlan{ null, .{ .descriptor = descriptor, .inputs = .{ 0, 0, 0 }, .backend_index = 0, .output_allocation = 0, .workspace_bytes = 0 }, .{ .descriptor = descriptor, .inputs = .{ 0, 0, 0 }, .backend_index = 0, .output_allocation = 1, .workspace_bytes = 0 } };
    const bound_inputs = [_]route.InputBinding{.{ .node_id = 0, .value = .{ .imported_host = .{ .logical = shape, .target = .native } } }};
    const inputs = try @import("prepared_routes.zig").ImmutableBindings.create(a, &bound_inputs);
    defer inputs.release();
    var entries = [_]?route.Owned{ null, .{ .context = &dynamic, .implementation = .{ .context = &dynamic, .table = &Probe.table }, .key = 1, .requirements = .{ .primary_bytes = 16, .profile = 1 }, .vtable = &Probe.table }, .{ .context = &fixed, .implementation = .{ .context = &fixed, .table = &Probe.table }, .key = 2, .requirements = .{ .primary_bytes = 16, .profile = 1 }, .validation_scope = .prepared_program, .vtable = &Probe.table } };
    var selection = Selection{ .allocator = a, .epoch = 1, .inputs = inputs, .routes = &entries, .planes = &.{}, .plane_counts = &.{}, .literal_enabled = &.{} };
    defer a.free(selection.invocation_nodes);
    const pool = physical.Pool{ .allocator = a, .plan = undefined, .kernels = &kernels, .transfers = &.{}, .backends = &.{}, .workspace_allocations = &.{} };
    try selection.finalizeValidationWorklist();
    try std.testing.expect(selection.matches(&pool, &bound_inputs));
    try selection.validate(&pool, &bound_inputs);
    try std.testing.expectEqual(@as(usize, 1), dynamic.matches_count);
    try std.testing.expectEqual(@as(usize, 1), dynamic.validation_count);
    try std.testing.expectEqual(@as(usize, 0), fixed.matches_count);
    try std.testing.expectEqual(@as(usize, 0), fixed.validation_count);
    var changed = bound_inputs;
    changed[0].value.imported_host.logical = ml.graph.Shape.init(.f32, &.{8});
    try std.testing.expect(!selection.matches(&pool, &changed));
    try std.testing.expectError(error.PreparedKernelBindingChanged, selection.validate(&pool, &changed));
    try std.testing.expectEqual(@as(usize, 1), dynamic.matches_count);
    try std.testing.expectEqual(@as(usize, 1), dynamic.validation_count);
    dynamic.allowed = false;
    try std.testing.expect(!selection.matches(&pool, &bound_inputs));
    try std.testing.expectError(error.PreparedKernelBindingChanged, selection.validate(&pool, &bound_inputs));
}

test "failed invocation worklist rebuild retains previous published pointer and nodes" {
    const Methods = struct {
        fn matches(_: *anyopaque, _: route.Validate) bool {
            return true;
        }
        fn validate(_: *anyopaque, _: route.Validate) !void {}
        fn deinit(_: *anyopaque) void {}
        const table = route.Owned.VTable{ .matches = matches, .validate = validate, .deinit = deinit };
    };
    const value = route.Owned{ .context = @ptrFromInt(8), .implementation = .{ .context = @ptrFromInt(8), .table = @ptrFromInt(8) }, .key = 1, .requirements = .{ .primary_bytes = 4, .profile = 1 }, .vtable = &Methods.table };
    var entries = [_]?route.Owned{ value, value };
    entries[0].?.validation_scope = .prepared_program;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var selection = Selection{ .allocator = failing.allocator(), .epoch = 1, .inputs = undefined, .routes = &entries, .planes = &.{}, .plane_counts = &.{}, .literal_enabled = &.{} };
    defer selection.allocator.free(selection.invocation_nodes);
    try selection.finalizeValidationWorklist();
    const previous = selection.invocation_nodes.ptr;
    entries[0].?.validation_scope = .invocation;
    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(error.OutOfMemory, selection.finalizeValidationWorklist());
    try std.testing.expect(selection.invocation_nodes.ptr == previous);
    try std.testing.expectEqualSlices(NodeId, &.{1}, selection.invocation_nodes);
}

test "prepared program witness propagates public aliases but taints model tensor aliases and descendants" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
            defer context.deinit(a);
            const backend = context.computeBackend();
            var graph = ml.graph.Graph.init(a);
            defer graph.deinit();
            var builder = ml.graph.Builder.init(&graph);
            const input_shape = ml.graph.Shape.init(.f32, &.{4});
            const shaped = ml.graph.Shape.init(.f32, &.{ 2, 2 });
            const input = try builder.parameter("x", input_shape);
            const model = try builder.parameter("w", input_shape);
            const public_producer = try builder.neg(input);
            const public_alias = try builder.reshape(public_producer, shaped);
            const model_alias = try builder.reshape(model, shaped);
            const public_neg = try builder.neg(public_alias);
            const model_neg = try builder.neg(model_alias);
            const combined = try builder.add(public_neg, model_neg);
            try graph.markOutput(combined);
            const weight = try backend.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{4});
            defer backend.free(weight);
            const immutable = [_]route.InputBinding{.{ .node_id = model, .value = .{ .tensor = .{ .value = weight, .implementation = .{ .context = backend.ptr, .table = backend.vtable } } } }};
            var analysis = try @import("../graph/interpreter.zig").CachedAnalysis.compute(a, &graph);
            defer analysis.deinit(a);
            var executable = try @import("executable.zig").prepareAnalyzedGraph(a, &graph, analysis, &backend, .partitioned, .{ .immutable_input_bindings = &immutable });
            defer executable.deinit();
            const pool = executable.runtime.physical_pool orelse return error.MissingPhysicalPool;
            const prepared = (try pool.prepareRoutes(&.{.{ .node_id = input, .value = .{ .imported_host = .{ .logical = input_shape, .target = .native } } }})) orelse return error.MissingPreparedKernelRoute;
            defer prepared.release();
            const selection = prepared.pool.selection orelse return error.MissingPreparedKernelRoute;
            try std.testing.expect(selection.planes_witnessed[public_alias]);
            try std.testing.expect(!selection.planes_witnessed[model_alias]);
            try std.testing.expect(selection.planes_witnessed[public_neg]);
            try std.testing.expect(!selection.planes_witnessed[model_neg]);
            try std.testing.expect(!selection.planes_witnessed[combined]);
            try std.testing.expectEqual(route.ValidationScope.prepared_program, selection.routes[public_neg].?.validation_scope);
            try std.testing.expectEqual(route.ValidationScope.invocation, selection.routes[model_neg].?.validation_scope);
            try std.testing.expectEqual(route.ValidationScope.invocation, selection.routes[combined].?.validation_scope);
        }
    };
    try Case.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

fn retainedRouteInputCase(a: std.mem.Allocator) !void {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    const tensor = try backend.fromFloat32Shape(&.{ 1, 2 }, &.{2});
    defer backend.free(tensor);
    const shape = ml.graph.Shape.init(.f32, &.{2});
    const plane = try @import("dense_decoder_schedule.zig").residentPlane(&backend, tensor);
    const runtime = [_]route.InputBinding{
        .{ .node_id = 4, .value = .{ .resident = .{ .logical = shape, .planes = &.{plane}, .implementation = .{ .context = backend.ptr, .table = backend.vtable } } } },
        .{ .node_id = 0, .value = .{ .imported_host = .{ .logical = ml.graph.Shape.init(.i64, &.{1}), .target = .native } } },
        .{ .node_id = 8, .value = .unknown },
    };
    const immutable = [_]route.InputBinding{.{ .node_id = 12, .value = .{ .planned = .{ .logical = shape, .planes = &.{plane} } } }};
    const owned_runtime = try facts.ImmutableBindings.create(a, &runtime);
    defer owned_runtime.release();
    const owned_immutable = try facts.ImmutableBindings.create(a, &immutable);
    defer owned_immutable.release();
    const pool = physical.Pool{ .allocator = a, .plan = undefined, .kernels = &.{}, .transfers = &.{}, .backends = &.{}, .workspace_allocations = &.{}, .immutable_bindings = owned_immutable };
    const selection = Selection{ .allocator = a, .epoch = 1, .inputs = owned_runtime, .routes = &.{}, .planes = &.{}, .plane_counts = &.{}, .literal_enabled = &.{} };
    const reordered = [_]route.InputBinding{ runtime[2], runtime[0], runtime[1] };
    try std.testing.expect(selection.matchesInputs(&reordered));
    for ([_]NodeId{ 0, 4, 8, 12, 99 }) |node| {
        const retained = selection.retainedInput(&pool, node);
        try std.testing.expect(Selection.equalBinding(selection.binding(&pool, node, &reordered), retained.value));
        try std.testing.expectEqual(node == 0 or node == 4, retained.witnessed);
    }
    try std.testing.expect(selection.retainedInput(&pool, 99).value == .unknown);
    var duplicate = runtime;
    duplicate[1] = runtime[0];
    try std.testing.expect(!selection.matchesInputs(&duplicate));
    try std.testing.expectError(error.PreparedKernelBindingChanged, selection.validate(&pool, &duplicate));
    // Public slices retain their first-match adapter and duplicate refusal;
    // the retained owner itself never admits a duplicate into its index.
    try std.testing.expect(Selection.equalBinding(selection.binding(&pool, 4, &duplicate), runtime[0].value));
    if (facts.ImmutableBindings.create(a, &duplicate)) |unexpected| {
        unexpected.release();
        return error.ExpectedDuplicateKernelInputDenial;
    } else |err| switch (err) {
        error.DuplicateKernelInputBinding => {},
        else => return err,
    }
}

fn currentConsumerReadOnlyCase(a: std.mem.Allocator) !void {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const native = context.computeBackend();
    const Metadata = struct {
        fn cudaKind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
        fn nativeKind(_: *anyopaque) ops.BackendKind {
            return .native;
        }
        const cuda_table: ops.ComputeBackend.VTable = value: {
            var table = @import("../ops/native_compute.zig").vtable_impl;
            table.backendKind = cudaKind;
            break :value table;
        };
        const foreign_native_table: ops.ComputeBackend.VTable = value: {
            var table = @import("../ops/native_compute.zig").vtable_impl;
            table.backendKind = nativeKind;
            // Distinct literal content prevents immutable table/function
            // folding from disguising this same-kind foreign metadata case.
            table.kernels = null;
            break :value table;
        };
    };
    // Only these context-free kind callbacks are queried. No GPU provider,
    // kernel execution, source ownership, or capability is fabricated here.
    try std.testing.expect(&Metadata.foreign_native_table != &@import("../ops/native_compute.zig").vtable_impl);
    var backends = [_]ops.ComputeBackend{ native, .{ .ptr = @ptrFromInt(16), .vtable = &Metadata.cuda_table }, .{ .ptr = @ptrFromInt(16), .vtable = &Metadata.foreign_native_table } };
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const table_shape = ml.graph.Shape.init(.f32, &.{ 4, 2 });
    const output_shape = ml.graph.Shape.init(.f32, &.{ 1, 2 });
    const table = try builder.parameter("table", table_shape);
    const indices = try builder.parameter("indices", ml.graph.Shape.init(.i64, &.{1}));
    const first = try builder.gather(table, indices, output_shape);
    const second = try builder.gather(table, indices, output_shape);
    try graph.markOutput(first);
    try graph.markOutput(second);
    var layout = try @import("graph_runtime.zig").PhysicalLayout.create(a, &graph, &.{&native}, .{}, false);
    defer layout.deinit();
    const reachable = try a.alloc(bool, graph.nodeCount());
    defer a.free(reachable);
    @memset(reachable, true);
    const kernels = try a.alloc(?physical.KernelPlan, graph.nodeCount());
    defer a.free(kernels);
    @memset(kernels, null);
    for ([_]NodeId{ first, second }) |node| kernels[node] = .{
        .descriptor = ops.kernel_descriptor.lower(&graph, node).?,
        .inputs = .{ table, indices, 0 },
        .backend_index = 1,
        .output_allocation = 0,
        .workspace_bytes = 0,
    };
    const pool = physical.Pool{ .allocator = a, .plan = layout.buffers, .kernels = kernels, .transfers = &.{}, .backends = &backends, .workspace_allocations = &.{}, .coverage_graph = &graph, .coverage_reachable = reachable };
    // Both live consumers are CUDA gathers of this exact source as indices.
    try std.testing.expectEqual([_]bool{ false, true, false }, Selection.readOnlyHostInputs(&pool, first));
    kernels[second].?.backend_index = 0;
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, first));
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, second));
    // An unreachable current Native consumer is excluded by the ORIGINAL
    // predicate, so the remaining reachable CUDA consumer still permits it.
    reachable[second] = false;
    try std.testing.expectEqual([_]bool{ false, true, false }, Selection.readOnlyHostInputs(&pool, second));
    reachable[second] = true;
    // A current rewritten input slice cannot prove the Native contradiction.
    graph.nodes.items[second].inputs[1] = table;
    try std.testing.expectEqual([_]bool{ false, true, false }, Selection.readOnlyHostInputs(&pool, second));
    graph.nodes.items[second].inputs[1] = indices;
    kernels[second].?.backend_index = 2;
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, second));
    kernels[second].?.backend_index = backends.len;
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, first));
    const saved = kernels[second].?;
    kernels[second] = null;
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, first));
    kernels[second] = saved;
    kernels[second].?.backend_index = 1;
    kernels[second].?.descriptor.operation = .{ .unary = .negate };
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, second));
    try std.testing.expectEqual([_]bool{ false, false, false }, Selection.readOnlyHostInputs(&pool, first));
}

test "retained route input index matches public slices and preserves witnessed duplicate and absent semantics" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    try retainedRouteInputCase(std.testing.allocator);
    try currentConsumerReadOnlyCase(std.testing.allocator);
}

test "retained route input and exact mixed consumer preparation unwind every allocation failure" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, retainedRouteInputCase, .{});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, currentConsumerReadOnlyCase, .{});
}

test "route alias topology indexes branches duplicate edges and allocation failure" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var graph = ml.graph.Graph.init(a);
            defer graph.deinit();
            var builder = ml.graph.Builder.init(&graph);
            const shape = ml.graph.Shape.init(.f32, &.{2});
            const root = try builder.parameter("root", shape);
            const view = try builder.reshape(root, ml.graph.Shape.init(.f32, &.{ 1, 2 }));
            const consumer = try builder.add(view, view);
            const branch = try builder.neg(root);
            const aliases = [_]@import("metadata_alias.zig").Plan{.{ .node = view, .source = root, .input = shape, .output = graph.node(view).output_shape, .kind = .reshape }};
            const index = try AliasIndex.init(a, graph.nodeCount(), &aliases, &graph);
            defer index.deinit();
            try std.testing.expectEqual(@as(?usize, 0), index.aliasForNode(view));
            try std.testing.expect(index.aliasForNode(root) == null);
            try std.testing.expectEqualSlices(NodeId, &.{ view, branch }, index.uses(root));
            try std.testing.expectEqualSlices(NodeId, &.{ consumer, consumer }, index.uses(view));
            try std.testing.expectEqual(@as(usize, 0), index.uses(consumer).len);
            const duplicate = AliasIndex.init(a, graph.nodeCount(), &.{ aliases[0], aliases[0] }, &graph);
            if (duplicate) |unexpected| {
                unexpected.deinit();
                return error.TestUnexpectedResult;
            } else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(error.InvalidMetadataAlias, err);
            }
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
