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

// Runtime owner for static Antfly inference graphs.
//
// Frontends such as ONNX import and traced model capture produce `ml.graph.Graph`.
// This runtime owns the execution strategy for that graph: eager interpreter,
// partitioned execution, and eventually compiled-preferred/compiled-required
// backend executors.

const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const ml = @import("ml");

const contracts = @import("../graph/backend_contracts.zig");
const ops_mod = @import("../ops/ops.zig");
const native_mod = @import("../ops/native_compute.zig");
const cache_mod = @import("../graph/cache.zig");
const buffer_plan_mod = @import("buffer_plan.zig");
const compiled_backend = @import("../graph/compiled_backend.zig");
const compiled_registry = @import("../graph/compiled_registry.zig");
const interpreter = @import("../graph/interpreter.zig");
const partition_mod = @import("../graph/partition.zig");
const metal_capabilities = @import("../graph/metal_capabilities.zig");
const backend_policy = @import("../graph/backend_policy.zig");
const multi_executor = @import("../graph/multi_executor.zig");
const device_mesh_mod = @import("../graph/device_mesh.zig");
const native_partition_executor = @import("../graph/native_partition_executor.zig");

const Graph = ml.graph.Graph;
const ComputeBackend = ops_mod.ComputeBackend;
const BackendKind = contracts.BackendKind;
const NativeCompute = native_mod.NativeCompute;
const WeightStore = native_mod.WeightStore;
const Builder = ml.graph.Builder;
const Shape = ml.graph.Shape;
const NodeId = ml.graph.NodeId;
const operator_plan = @import("../graph/operator_plan.zig");

pub const Strategy = @import("strategy.zig").Strategy;

pub const Result = struct {
    stats: partition_mod.PartitionExecutor.ExecutionStats = .{},
    outputs: []contracts.CT,
    output_devices: ?[]device_mesh_mod.DeviceId = null,
    owner_backend: ?ComputeBackend = null,
    output_backends: ?[]ComputeBackend = null,
    fallback_owner: ?*FallbackNativeBackend = null,
    allocator: std.mem.Allocator,

    pub fn backendFor(self: *const Result, runtime: *const Runtime, index: usize) *const ComputeBackend {
        if (self.output_backends) |backends| return &backends[index];
        if (self.owner_backend) |*backend| return backend;
        if (self.output_devices) |devices| {
            const mesh = &(runtime.mesh orelse unreachable);
            return mesh.device(devices[index]).?.backend;
        }
        return runtime.default_backend;
    }

    pub fn deinit(self: *Result, runtime: *const Runtime) void {
        self.deinitWithCleanup(runtime, .{});
    }
    pub fn deinitWithCleanup(self: *Result, runtime: *const Runtime, cleanup: @import("cleanup_context.zig").Context) void {
        for (self.outputs, 0..) |ct, i| {
            const backend = self.backendFor(runtime, i);
            var duplicate = false;
            for (self.outputs[0..i], 0..) |previous, j| {
                const owner = self.backendFor(runtime, j);
                if (previous == ct and owner.ptr == backend.ptr and owner.vtable == backend.vtable) {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) backend.freeWithCleanup(ct, cleanup);
        }
        if (self.output_devices) |devices| self.allocator.free(devices);
        if (self.output_backends) |backends| self.allocator.free(backends);
        self.allocator.free(self.outputs);
        if (self.fallback_owner) |owner| owner.release();
        self.outputs = &.{};
        self.output_devices = null;
        self.output_backends = null;
        self.fallback_owner = null;
    }
};

/// Backend-free placement and physical layout. It owns no provider, tensor,
/// execution token, executor or physical allocation. Each receiving Pool is
/// fresh and rechecks live provider output policy before using this metadata.
pub const PhysicalLayout = struct {
    allocator: std.mem.Allocator,
    partition: partition_mod.PartitionPlan,
    buffers: buffer_plan_mod.BufferPlan,
    output_policy: []PhysicalOutputLayout.Check,
    diagnostics: partition_mod.CapabilityDiagnostics,
    target_kind: BackendKind,
    host_kind: ?BackendKind = null,
    fallback: bool,
    partition_owned: bool = true,
    buffers_owned: bool = true,

    pub fn create(allocator: std.mem.Allocator, graph: *const Graph, backends: []const *const ComputeBackend, options: Runtime.InitOptions, retain_output_policy: bool) !PhysicalLayout {
        if (backends.len == 0 or backends.len > 2) return error.InvalidPhysicalBackendCount;
        const target_kind = if (options.compiled) |context| context.requested_backend orelse return error.MissingCompiledBackend else backendKindForPartition(backends[0].kind());
        const use_native_fallback = backends.len == 2;
        if (use_native_fallback and (target_kind == .native or backends[1].kind() != .native)) return error.InvalidPhysicalBackendCount;
        var capabilities_buf: [2]partition_mod.Capability = undefined;
        const capability_count: usize = if (use_native_fallback) blk: {
            capabilities_buf[0] = .{
                .backend = target_kind,
                .priority = 10,
                .supports = backend_policy.supports(target_kind),
                .decide = backend_policy.decide(target_kind),
            };
            capabilities_buf[1] = .{
                .backend = .native,
                .priority = 0,
                .supports = &partition_mod.supportsAll,
                .decide = &partition_mod.decideNative,
            };
            break :blk 2;
        } else blk: {
            capabilities_buf[0] = .{
                .backend = target_kind,
                .priority = 0,
                .supports = backend_policy.supports(target_kind),
                .decide = backend_policy.decide(target_kind),
            };
            break :blk 1;
        };
        if (options.compiled) |context| {
            const definition = compiled_registry.find(target_kind) orelse return error.UnsupportedCompiledGraphBackend;
            capabilities_buf[0] = definition.capability(context, .single_device);
        }
        const descriptor_seeds = try partition_mod.allocTensorDescriptorSeeds(allocator, graph);
        defer allocator.free(descriptor_seeds);
        try partition_mod.seedAllUploadableResidency(descriptor_seeds, graph, target_kind, 0);
        if (options.tensor_descs) |provided| {
            if (provided.len != descriptor_seeds.len) return error.InvalidTensorDescriptorTable;
            for (provided, descriptor_seeds) |desc, *seed| if (desc) |value| {
                seed.* = value;
            };
        }

        var diagnostics = partition_mod.CapabilityDiagnostics{};
        var base = try partition_mod.partitionWithOptions(allocator, graph, capabilities_buf[0..capability_count], .{
            .tensor_descs = descriptor_seeds,
            .diagnostics = &diagnostics,
            .region_costs = if (use_native_fallback and (target_kind == .metal or target_kind == .cuda)) options.region_costs else null,
        });
        errdefer base.deinit();
        const checks = try allocator.alloc(PhysicalOutputLayout.Check, if (retain_output_policy) graph.nodeCount() else 0);
        errdefer allocator.free(checks);
        var output_layout = PhysicalOutputLayout{ .graph = graph, .backends = backends, .checks = checks };
        var buffers = try buffer_plan_mod.build(allocator, graph, &base, .{ .output_layout = .{ .context = &output_layout, .resolve = &PhysicalOutputLayout.resolve } });
        errdefer buffers.deinit();
        try buffers.validate(graph, &base);
        return .{ .allocator = allocator, .partition = base, .buffers = buffers, .output_policy = checks, .diagnostics = diagnostics, .target_kind = target_kind, .host_kind = backendKindForPartition(backends[0].kind()), .fallback = use_native_fallback };
    }

    pub fn validateCurrent(self: *const PhysicalLayout, allocator: std.mem.Allocator, graph: *const Graph, backends: []const *const ComputeBackend) !void {
        try self.validateReceiving(allocator, graph, backends);
        if (self.output_policy.len != 0) {
            if (self.output_policy.len != graph.nodeCount()) return error.InvalidTensorDescriptorTable;
            const policy = PhysicalOutputLayout{ .graph = graph, .backends = backends };
            for (self.output_policy, 0..) |check, id| {
                const current = PhysicalOutputLayout.resolveImpl(&policy, check.backend, @intCast(id), check.inferred);
                if (!std.meta.eql(current, check.resolved)) return error.PhysicalOutputLayoutChanged;
            }
        }
    }

    // Current receiving identity/report/gates are mandatory for either path.
    fn validateReceiving(self: *const PhysicalLayout, allocator: std.mem.Allocator, graph: *const Graph, backends: []const *const ComputeBackend) !void {
        if (self.output_policy.len != 0) for (backends) |backend| {
            const functions = backend.vtable.kernels orelse return error.PhysicalOutputLayoutChanged;
            if (!functions.accepts(backend.vtable)) return error.PhysicalOutputLayoutChanged;
        };
        if (backends.len != (if (self.fallback) @as(usize, 2) else 1) or backendKindForPartition(backends[0].kind()) != (self.host_kind orelse self.target_kind) or (self.fallback and backends[1].kind() != .native)) return error.InvalidPhysicalBackendCount;
        if (graphPartitionReportRequested()) {
            if (graphPartitionReportTargetOverride()) |target| if (target != self.target_kind) try dumpPartitionReportForTarget(allocator, graph, target);
            dumpPartitionReport(graph, &self.partition, self.target_kind, self.fallback, &self.diagnostics);
        }
        try enforceGraphRuntimePartitionGates(graph, &self.partition, self.target_kind, .{ .require_no_fallback = graphRuntimeRequireNoFallbackRequested(), .require_no_host_assisted = graphRuntimeRequireNoHostAssistedRequested() });
    }

    /// Reuse layout only; actual provider eligibility/workspace/aliases and
    /// literal/storage owners are resolved anew by the existing Pool factory.
    pub fn createPool(self: *const PhysicalLayout, allocator: std.mem.Allocator, graph: *const Graph, backends: []const *const ComputeBackend, descriptors: ?[]const ?ops_mod.kernel_descriptor.Descriptor) !?*@import("physical_buffers.zig").Pool {
        try self.validateCurrent(allocator, graph, backends);
        return self.createValidatedPool(allocator, graph, backends, descriptors);
    }
    fn createValidatedPool(self: *const PhysicalLayout, allocator: std.mem.Allocator, graph: *const Graph, backends: []const *const ComputeBackend, descriptors: ?[]const ?ops_mod.kernel_descriptor.Descriptor) !?*@import("physical_buffers.zig").Pool {
        var plan = try self.buffers.clone(allocator);
        var transferred = false;
        errdefer if (!transferred) plan.deinit();
        const pool = (try @import("physical_buffers.zig").Pool.createWithDescriptors(allocator, graph, &plan, backends, self.partition.node_operator_plans, descriptors)) orelse {
            plan.deinit();
            return null;
        };
        pool.owns_plan = true;
        transferred = true;
        errdefer pool.deinit();
        try pool.plan.validate(graph, &self.partition);
        return pool;
    }

    pub fn deinit(self: *PhysicalLayout) void {
        self.allocator.free(self.output_policy);
        if (self.buffers_owned) self.buffers.deinit();
        if (self.partition_owned) self.partition.deinit();
    }
};

/// Sole owner of an immutable semantic graph AND the physical layout validated
/// against it. No mutable graph argument, provider context, Model or invocation
/// is accepted on receiving. Creating this value consumes both original owners;
/// the only public graph/layout accessors are const views. The owner must
/// remain alive through every Pool created from it (as the retained immutable
/// Definition does); this does not extend provider or Graph lifetime by itself.
pub const FrozenPhysicalLayout = struct {
    owned_graph: Graph,
    owned_layout: PhysicalLayout,
    descriptor_policy: ?DescriptorPolicy,

    const DescriptorPolicy = struct {
        table: *const ComputeBackend.VTable,
        kernels: *const ops_mod.KernelBackend,
        ordinary: *const fn (*anyopaque, *const ops_mod.kernel_descriptor.Descriptor) bool,
        pure: *const fn (*const ops_mod.kernel_descriptor.Descriptor) bool,

        fn capture(source_layout: *const PhysicalLayout, source_graph: *const Graph, backends: []const *const ComputeBackend) ?DescriptorPolicy {
            if (source_layout.target_kind != .native or source_layout.fallback or backends.len != 1 or source_layout.output_policy.len != source_graph.nodeCount()) return null;
            const backend = backends[0];
            if (!@import("../ops/native_compute.zig").isCanonicalVTable(backend.vtable)) return null;
            const functions = backend.vtable.kernels orelse return null;
            if (!functions.accepts(backend.vtable)) return null;
            return .{ .table = backend.vtable, .kernels = functions, .ordinary = functions.materializesOutput orelse return null, .pure = functions.materializesOutputDescriptorOnly orelse return null };
        }
        fn validate(self: DescriptorPolicy, backends: []const *const ComputeBackend) !void {
            if (backends.len != 1 or backends[0].vtable != self.table) return error.PhysicalOutputLayoutChanged;
            const functions = backends[0].vtable.kernels orelse return error.PhysicalOutputLayoutChanged;
            if (functions != self.kernels or !functions.accepts(backends[0].vtable) or functions.materializesOutput != self.ordinary or functions.materializesOutputDescriptorOnly != self.pure) return error.PhysicalOutputLayoutChanged;
        }
    };

    /// Failure leaves both caller owners intact. Success transfers their full
    /// destruction obligations, empties Graph, and leaves Layout safely inert.
    /// Full current output policy and the complete plan validate BEFORE transfer.
    pub fn initConsuming(source_graph: *Graph, source_layout: *PhysicalLayout, backends: []const *const ComputeBackend) !FrozenPhysicalLayout {
        if (!source_layout.partition_owned or !source_layout.buffers_owned) return error.InvalidImmutablePhysicalLayout;
        for (source_layout.partition.partitions) |part| if (part.executor != null) return error.InvalidImmutablePhysicalLayout;
        try source_layout.validateCurrent(source_layout.allocator, source_graph, backends);
        try source_layout.buffers.validate(source_graph, &source_layout.partition);
        const policy = DescriptorPolicy.capture(source_layout, source_graph, backends);
        const result = FrozenPhysicalLayout{ .owned_graph = source_graph.*, .owned_layout = source_layout.*, .descriptor_policy = policy };
        source_graph.* = Graph.init(source_graph.allocator);
        source_layout.partition_owned = false;
        source_layout.buffers_owned = false;
        source_layout.output_policy = &.{};
        return result;
    }
    pub fn graph(self: *const FrozenPhysicalLayout) *const Graph {
        return &self.owned_graph;
    }
    pub fn layout(self: *const FrozenPhysicalLayout) *const PhysicalLayout {
        return &self.owned_layout;
    }
    pub fn createPool(self: *const FrozenPhysicalLayout, allocator: std.mem.Allocator, backends: []const *const ComputeBackend, descriptors: ?[]const ?ops_mod.kernel_descriptor.Descriptor) !?*@import("physical_buffers.zig").Pool {
        if (self.descriptor_policy) |policy| {
            try self.owned_layout.validateReceiving(allocator, &self.owned_graph, backends);
            if (self.owned_layout.output_policy.len != self.owned_graph.nodeCount()) return error.InvalidTensorDescriptorTable;
            try policy.validate(backends);
            return self.owned_layout.createValidatedPool(allocator, &self.owned_graph, backends, descriptors);
        }
        return self.owned_layout.createPool(allocator, &self.owned_graph, backends, descriptors);
    }
    pub fn deinit(self: *FrozenPhysicalLayout) void {
        self.owned_layout.deinit();
        self.owned_graph.deinit();
        self.* = undefined;
    }
};

pub const Runtime = struct {
    allocator: std.mem.Allocator,
    strategy: Strategy,
    default_backend: *const ComputeBackend,
    mesh: ?device_mesh_mod.DeviceMesh = null,
    plan: ?multi_executor.DevicePartitionPlan = null,
    buffer_plan: ?buffer_plan_mod.BufferPlan = null,
    partition_last_use: ?[]u32 = null,
    physical_pool: ?*@import("physical_buffers.zig").Pool = null,
    runtime_cache_entry: ?cache_mod.CacheEntry = null,
    compiled_context: ?compiled_backend.AttachContext = null,
    native_partition_executors: std.ArrayListUnmanaged(*native_partition_executor.NativePartitionExecutor) = .empty,
    // DeviceMesh borrows this backend across moves of Runtime itself.
    fallback_native: ?*FallbackNativeBackend = null,

    pub const InitOptions = struct {
        /// Compiled implementation and its actual provider are independent of
        /// the transport backend owning graph inputs/outputs.
        compiled: ?compiled_backend.AttachContext = null,
        compiled_allow_fallback: bool = false,
        /// Borrow immutable compiled executors. The owner must outlive this frame.
        compiled_source: ?*const Runtime = null,
        kernel_descriptors: ?[]const ?ops_mod.kernel_descriptor.Descriptor = null,
        tensor_descs: ?[]const ?@import("../graph/backend_contracts.zig").TensorDesc = null,
        analysis: ?interpreter.CachedAnalysis = null,
        region_costs: ?@import("placement.zig").RegionCosts = .{},
    };

    pub fn init(
        allocator: std.mem.Allocator,
        graph: *const Graph,
        backend: *const ComputeBackend,
        requested_strategy: Strategy,
    ) !Runtime {
        return initWithOptions(allocator, graph, backend, requested_strategy, .{});
    }

    pub fn initWithOptions(allocator: std.mem.Allocator, graph: *const Graph, backend: *const ComputeBackend, requested_strategy: Strategy, options: InitOptions) !Runtime {
        if (options.compiled != null and requested_strategy == .interpreter) return error.CompiledBackendRequiresPlan;
        var runtime = Runtime{
            .allocator = allocator,
            .strategy = requested_strategy,
            .default_backend = backend,
            .compiled_context = options.compiled,
        };
        errdefer runtime.deinit();

        if (requested_strategy != .interpreter) {
            try runtime.initSingleDevicePlan(graph, backend, options);
            if (options.analysis) |analysis| runtime.partition_last_use = try multi_executor.partitionLastUses(allocator, graph, &runtime.plan.?.base, analysis.reachable, analysis.last_use);
            if (requested_strategy == .compiled_required and !runtime.strictCudaPlan() and !runtime.allComputePartitionsHaveAttachedExecutors(graph)) {
                return error.UnsupportedCompiledGraphRuntime;
            }
        }

        return runtime;
    }

    pub fn deinit(self: *Runtime) void {
        self.deinitWithCleanup(.{});
    }
    pub fn deinitWithCleanup(self: *Runtime, cleanup: @import("cleanup_context.zig").Context) void {
        if (self.partition_last_use) |uses| self.allocator.free(uses);
        self.partition_last_use = null;
        if (self.physical_pool) |pool| pool.deinitWithCleanup(cleanup);
        self.physical_pool = null;
        if (self.buffer_plan) |*plan| plan.deinit();
        self.buffer_plan = null;
        if (self.plan) |*plan| {
            plan.deinit();
            self.plan = null;
        }
        for (self.native_partition_executors.items) |exec| {
            exec.partitionExecutor().deinitExecutor();
        }
        self.native_partition_executors.deinit(self.allocator);
        if (self.runtime_cache_entry) |*entry| {
            entry.resetCompiledModelExecutor();
            entry.resetCompiledPartitions();
            self.runtime_cache_entry = null;
        }
        if (self.mesh) |*mesh| {
            mesh.deinit();
            self.mesh = null;
        }
        if (self.fallback_native) |fallback| {
            fallback.release();
            self.fallback_native = null;
        }
    }

    pub fn execute(
        self: *Runtime,
        allocator: std.mem.Allocator,
        graph: *const Graph,
        options: interpreter.ExecuteOptions,
    ) !Result {
        var result: Result = undefined;
        try self.executeInto(allocator, graph, &options, &result);
        return result;
    }

    /// Synchronous borrowed submission into fresh caller-owned result storage.
    /// On failure no output ownership is transferred; the result is valid only
    /// after success. There is no shared mutable result/options buffer.
    pub fn executeInto(
        self: *Runtime,
        allocator: std.mem.Allocator,
        graph: *const Graph,
        options: *const interpreter.ExecuteOptions,
        output: *Result,
    ) !void {
        if (options.prepared_routes) |routes| try routes.pool.validateExecutionPolicy();
        const profile_owned = if (options.region_execution_profile) |profile| try profile.ensureScope(.{ .operation = .graph_execution, .implementation = .{ .context = self.default_backend.ptr, .table = self.default_backend.vtable }, .program = graph }) else false;
        errdefer if (profile_owned) options.region_execution_profile.?.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const operation = @import("backend_operation.zig");
        const borrowed_operation = options.backend_operation orelse self.default_backend.operationToken() orelse if (options.region_execution_profile) |profile| profile.operation_lease else null;
        var operation_scope: operation.Scope = undefined;
        try operation.enterInto(self.default_backend, graph, borrowed_operation, if (options.region_execution_profile != null or (if (options.prepared_routes) |routes| routes.pool.requiresManagedExecution() else false)) .managed else .legacy_unknown_frame, &operation_scope);
        errdefer operation_scope.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (options.prepared_routes) |routes| if (routes.pool.requires_region_cleanup_epoch) {
            var epoch = (try operation_scope.retainCleanupEpoch()) orelse return error.BackendOperationCleanupUnavailable;
            defer epoch.release();
            if (try epoch.isSealed()) return error.RetirementEpochSealed;
        };
        const transfer_audit = @import("transfer_audit.zig");
        var audit = transfer_audit.Audit{ .forbid_activation_readbacks = options.activation_readbacks == .forbidden };
        const auditing = options.collect_partition_stats or audit.forbid_activation_readbacks;
        if (audit.forbid_activation_readbacks) try transfer_audit.validateBackend(self.default_backend.kind());
        if (auditing) try transfer_audit.begin(&audit);
        defer if (auditing) transfer_audit.end();
        try self.executeImplInto(allocator, graph, options, operation_scope.token(), output);
        errdefer output.deinit(self);
        operation_scope.finish() catch |err| {
            operation_scope.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            return err;
        };
        if (profile_owned) try options.region_execution_profile.?.finishSubmission();
        if (auditing) audit.recordStats(&output.stats);
        return;
    }

    fn addPhysicalStats(stats: *partition_mod.PartitionExecutor.ExecutionStats, physical: @import("physical_buffers.zig").Stats) void {
        stats.physical_frame_observed = true;
        stats.prepared_payload_coverage = physical.prepared_payload_coverage;
        stats.assigned_regions = physical.assigned_regions;
        stats.planned_storage = physical.storage_usage;
        stats.physical_replay = physical.replay_decision;
        stats.physical_replay_blocker = if (physical.replay_decision == .unsupported_graph) physical.replay_blocker else null;
        stats.assigned_kernel_dispatches += physical.dispatches;
        stats.physical_transfer_dispatches += physical.transfers;
        stats.physical_transfer_bytes += physical.transfer_bytes;
        stats.physical_transfer_declines.merge(physical.transfer_declines);
        stats.physical_storage_allocations += physical.allocations;
        stats.physical_storage_bytes += physical.allocated_bytes;
        stats.physical_storage_reuses += physical.reused_allocations;
        stats.physical_graph_captures += physical.graph_captures;
        stats.physical_capture_failures += physical.capture_failures;
        stats.physical_replay_error = physical.capture_failure;
        stats.physical_graph_replays += physical.graph_replays;
        stats.graph_output_owned_copies += physical.output_copies;
        stats.planned_literal_output_copies += physical.output_copies;
        stats.physical_input_copies += physical.input_copies;
        stats.physical_input_copy_bytes += physical.input_copy_bytes;
    }

    fn submitPreparedFrame(
        allocator: std.mem.Allocator,
        graph: *const Graph,
        plan: *const multi_executor.DevicePartitionPlan,
        mesh: *const device_mesh_mod.DeviceMesh,
        options: *const interpreter.ExecuteOptions,
        stats: *partition_mod.PartitionExecutor.ExecutionStats,
        frame: ?*@import("physical_buffers.zig").Frame,
        capturing: *bool,
    ) !multi_executor.DeviceOutputs {
        var result = multi_executor.executeDeviceOutputs(allocator, graph, plan, mesh, options, stats) catch |err| recover: {
            if (!capturing.*) return err;
            frame.?.abortReplayCapture(err);
            capturing.* = false;
            if (frame.?.storage_admission_failed or err == error.Cancelled or err == error.Timeout) return err;
            break :recover try multi_executor.executeDeviceOutputs(allocator, graph, plan, mesh, options, stats);
        };
        if (!capturing.*) return result;
        const active = frame.?;
        active.commitReplayCapture() catch |err| {
            // Recording/instantiation has not submitted compute. Preserve the
            // ordinary execution path when optional capture cannot be prepared.
            active.abortReplayCapture(err);
            capturing.* = false;
            result.deinit(mesh);
            if (err == error.Cancelled or err == error.Timeout) return err;
            return multi_executor.executeDeviceOutputs(allocator, graph, plan, mesh, options, stats);
        };
        capturing.* = false;
        errdefer result.deinit(mesh);
        // A submission error is an execution error and must propagate.
        if (options.execution_control) |control| try control.check();
        try active.launchCommittedReplay();
        return result;
    }

    noinline fn retainPhysicalCleanupEpoch(cap: @import("storage_admission.zig").Capability, operation: ?@import("backend_operation.zig").Borrowed) !@import("retirement_sink.zig").Epoch {
        if (operation) |active| if (try active.retainCleanupEpoch()) |epoch| return epoch;
        // Explicit construction B comes from this invocation's prebound Set;
        // it grants no numerical authority and is never used for future drops.
        if (cap.constructionEpoch()) |epoch| return epoch.retain();
        return error.MissingCurrentCleanupEpoch;
    }

    fn executeImplInto(self: *Runtime, allocator: std.mem.Allocator, graph: *const Graph, options: *const interpreter.ExecuteOptions, backend_operation: ?@import("backend_operation.zig").Borrowed, output: *Result) !void {
        // Initialize only the small ownership payload here. The selected
        // submission branch initializes/writes stats once at its final address.
        output.outputs = &.{};
        output.output_devices = null;
        output.owner_backend = null;
        output.output_backends = null;
        output.fallback_owner = null;
        output.allocator = allocator;
        switch (self.strategy) {
            .interpreter => {
                if (options.require_physical_replay_admission) return error.PhysicalReplayUnavailableBeforeSubmission;
                if (options.host_inputs != null) return error.PreparedHostIngressUnavailable;
                // This branch already passes options by value to the public
                // interpreter API. The hot planned branch keeps its borrowed
                // options pointer and uses its existing submission copy below.
                var interpreter_options = options.*;
                interpreter_options.backend_operation = backend_operation;
                var result = try interpreter.execute(allocator, graph, self.default_backend, interpreter_options);
                errdefer result.deinit(self.default_backend);
                const outputs = result.outputs;
                result.outputs = &.{};
                output.stats = .{};
                output.outputs = outputs;
                output.owner_backend = durableBackend(self.default_backend.*);
                output.allocator = result.allocator;
                return;
            },
            .partitioned, .compiled_preferred, .compiled_required => {
                const plan = self.plan orelse return error.MissingGraphRuntimePlan;
                const mesh = self.mesh orelse return error.MissingGraphRuntimeMesh;
                const selected_pool = if (options.prepared_routes) |routes| selected: {
                    const root = self.physical_pool orelse return error.InvalidPreparedKernelRoute;
                    if (routes.pool.root_pool != root) return error.InvalidPreparedKernelRoute;
                    try routes.validateRuntimeInputs(options.runtime_inputs orelse &.{}, self.default_backend);
                    var requires_profile = false;
                    for (routes.pool.regions) |installed| requires_profile = requires_profile or installed.owner.requirements.requires_execution_profile;
                    if (requires_profile) {
                        const profile = options.region_execution_profile orelse return error.RegionExecutionProfileChanged;
                        if (!profile.held or profile.profile != routes.pool.region_execution_profile or profile.phase != .active) return error.RegionExecutionProfileChanged;
                    }
                    break :selected routes.pool;
                } else self.physical_pool;
                if (options.require_physical_replay_admission and (selected_pool == null or selected_pool.?.replay_backend == null)) {
                    if (graphPartitionReportRequested()) {
                        const reason = if (selected_pool) |pool| @tagName(pool.replay_decision) else "no_physical_pool";
                        std.debug.print("graph-partition-report physical replay admission declined reason={s}\n", .{reason});
                    }
                    return error.PhysicalReplayUnavailableBeforeSubmission;
                }
                const strict_cuda = self.strictCudaPlan();
                if (strict_cuda and (options.prepared_routes == null or selected_pool.?.completeOwnedPayload() == null)) {
                    if (graphPartitionReportRequested()) {
                        const coverage: @import("owned_coverage.zig").Coverage = if (options.prepared_routes) |routes| routes.pool.payload_coverage else .{ .compatibility = .no_selected_routes };
                        const reason = switch (coverage) {
                            .compatibility => |value| @tagName(value),
                            .complete => "provider_not_qualified",
                        };
                        std.debug.print("graph-partition-report strict CUDA prepared coverage rejected reason={s}\n", .{reason});
                    }
                    return error.UnsupportedCompiledGraphRuntime;
                }
                if (options.host_inputs) |inputs| {
                    const pool = selected_pool orelse return error.PreparedHostIngressUnavailable;
                    if (options.donate != null) return error.InvalidHostIngressBinding;
                    try pool.validateBorrowedHostOptions(options);
                    try pool.validateHostInputs(inputs);
                    // A single authoritative value must supply each node.
                    for (inputs) |host| for (options.runtime_inputs orelse &.{}) |existing| {
                        if (host.node_id == existing.node_id) return error.DuplicateRuntimeInput;
                    };
                } else if (selected_pool) |pool| {
                    if (pool.host_input_plans.len != 0) return error.MissingPreparedHostInputs;
                }
                var physical_epoch = if (options.storage_admission) |cap| if (cap.services.takeBacking != null) try retainPhysicalCleanupEpoch(cap, backend_operation) else null else null;
                defer if (physical_epoch) |*epoch| epoch.release();
                const physical_cleanup = @import("cleanup_context.zig").Context{ .operation = backend_operation, .boundary = if (physical_epoch) |*epoch| epoch else null };
                const frame = if (selected_pool) |pool| try pool.acquirePreparedWithRegionsAndOperation(options.storage_admission, options.physical_frame_claim, options.region_claims, graph, backend_operation) else null;
                if (frame == null) {
                    if (options.require_physical_replay_admission) return error.PhysicalReplayUnavailableBeforeSubmission;
                    if (options.prepared_routes != null) return error.PreparedPhysicalFrameUnavailable;
                }
                var frame_finished = false;
                defer if (frame) |active| {
                    if (!frame_finished) {
                        if (active.finishWithCleanup(physical_cleanup)) |_| {} else |err| std.log.warn("physical frame completion failed during cleanup: {s}", .{@errorName(err)});
                    }
                };
                if (frame) |active| {
                    active.collect_storage_stats = options.collect_partition_stats;
                    try active.beginWithCleanup(physical_cleanup);
                }
                var planned_options = options.*;
                planned_options.backend_operation = backend_operation;
                planned_options.physical_frame = frame;
                const strict_mixed = if (selected_pool) |pool| pool.mixed_frame_dispatch and pool.completeOwnedPayload() != null else false;
                planned_options.require_assigned_kernels = strict_cuda or strict_mixed;
                var input_storage: [16]interpreter.RuntimeInput = undefined;
                var allocated_inputs: ?[]interpreter.RuntimeInput = null;
                defer if (allocated_inputs) |inputs| allocator.free(inputs);
                defer if (options.host_inputs != null and !frame_finished) {
                    if (frame) |active| active.releaseHostInputs();
                };
                if (options.host_inputs) |inputs| {
                    const active = frame orelse return error.PreparedHostIngressUnavailable;
                    const ingress_operation = backend_operation;
                    const uploaded = try active.bindHostInputsWithOperation(inputs, options.execution_control, if (ingress_operation) |*token| token else null);
                    const existing = options.runtime_inputs orelse &.{};
                    const count = try std.math.add(usize, existing.len, uploaded.len);
                    const merged = if (count <= input_storage.len) input_storage[0..count] else blk: {
                        allocated_inputs = try allocator.alloc(interpreter.RuntimeInput, count);
                        break :blk allocated_inputs.?;
                    };
                    @memcpy(merged[0..existing.len], existing);
                    @memcpy(merged[existing.len..], uploaded);
                    planned_options.runtime_inputs = merged;
                    planned_options.host_inputs = null;
                }
                if (frame) |active| if (active.pool.device_input_plans.len != 0) {
                    const existing = planned_options.runtime_inputs orelse return error.MissingProgramInput;
                    const bound = try active.bindDeviceInputs(existing);
                    // Replace only private invocation metadata. Caller inputs
                    // and retained immutable bindings are never overwritten.
                    const merged = if (allocated_inputs) |owned| owned else if (existing.len <= input_storage.len) input_storage[0..existing.len] else blk: {
                        allocated_inputs = try allocator.alloc(interpreter.RuntimeInput, existing.len);
                        break :blk allocated_inputs.?;
                    };
                    if (merged.ptr != existing.ptr) @memcpy(merged, existing);
                    for (bound) |input| {
                        var found = false;
                        for (merged) |*current| if (current.node_id == input.node_id) {
                            current.* = input;
                            found = true;
                            break;
                        };
                        if (!found) return error.MissingProgramInput;
                    }
                    planned_options.runtime_inputs = merged;
                };
                const replay_inputs = if (frame) |active| try active.bindReplayInputs(&planned_options) else null;
                if (options.require_physical_replay_admission and replay_inputs == null) {
                    if (frame) |active| {
                        frame_finished = true;
                        _ = try active.finishWithCleanup(physical_cleanup);
                    }
                    return error.PhysicalReplayUnavailableBeforeSubmission;
                }
                defer if (replay_inputs != null) frame.?.releaseReplayInputs();
                if (replay_inputs) |inputs| planned_options.runtime_inputs = inputs;
                if (frame) |active| if (replay_inputs != null and active.replay_ready) {
                    output.stats = .{};
                    output.outputs = try active.replayOutputs(allocator, options.execution_control);
                    output.owner_backend = durableBackend(self.default_backend.*);
                    errdefer output.deinitWithCleanup(self, physical_cleanup);
                    if (active.metal_device_copy_pending) return error.PreparedMetalFrameDispatchChanged;

                    frame_finished = true;
                    addPhysicalStats(&output.stats, try active.finishWithCleanup(physical_cleanup));
                    return;
                };
                var capturing = if (frame) |active| if (replay_inputs != null) active.beginReplayCapture() catch |err| recover: {
                    active.abortReplayCapture(err);
                    break :recover false;
                } else false else false;
                defer if (capturing) frame.?.replay.?.abort();

                if (frame) |active| if (active.pool.region_runtime_last_use.len != 0) {
                    planned_options.cached_partition_last_use = active.pool.region_runtime_last_use;
                };
                if (planned_options.cached_partition_last_use == null) planned_options.cached_partition_last_use = self.partition_last_use;
                if (planned_options.cached_buffer_plan == null) {
                    if (self.buffer_plan) |*buffers| {
                        planned_options.cached_buffer_plan = buffers;
                        planned_options.cached_buffer_plan_validated = true;
                    }
                }
                var result = try submitPreparedFrame(allocator, graph, &plan, &mesh, &planned_options, &output.stats, frame, &capturing);
                errdefer result.deinit(&mesh);
                if (frame) |active| if (replay_inputs != null) {
                    active.warmed = active.stats.dispatches == active.pool.replay_kernel_count;
                };
                if (options.output_placement == .default_backend) try self.normalizeOutputsToDefaultDevice(allocator, &result);
                if (frame) |active| {
                    if (active.metal_device_copy_pending) return error.PreparedMetalFrameDispatchChanged;

                    frame_finished = true;
                    const physical_stats = try active.finishWithCleanup(physical_cleanup);
                    addPhysicalStats(&output.stats, physical_stats);
                } else if (self.physical_pool != null) {
                    output.stats.physical_frame_busy_fallbacks += 1;
                    output.stats.physical_replay = .busy_frame;
                }
                // Copy representation owners before detaching outputs. Result
                // cleanup must not depend on an evicted executable's mesh.
                const devices = if (options.output_placement == .producer) result.output_devices else null;
                var output_backends: ?[]ComputeBackend = null;
                var fallback_owner: ?*FallbackNativeBackend = null;
                if (devices) |ids| {
                    var foreign = false;
                    for (ids) |device| if (device != 0) {
                        foreign = true;
                    };
                    if (foreign) {
                        const owners = try allocator.alloc(ComputeBackend, ids.len);
                        errdefer allocator.free(owners);
                        for (ids, owners) |device, *owner| owner.* = durableBackend((mesh.device(device) orelse return error.DeviceNotFound).backend.*);
                        output_backends = owners;
                        if (self.fallback_native) |fallback| for (owners) |owner| {
                            if (owner.ptr == fallback.backend.ptr and owner.vtable == fallback.backend.vtable) {
                                fallback.retain();
                                fallback_owner = fallback;
                                break;
                            }
                        };
                    }
                }
                const outputs = result.outputs;
                result.outputs = &.{};
                if (devices == null) allocator.free(result.output_devices);
                result.output_devices = &.{};
                output.outputs = outputs;
                output.output_devices = devices;
                output.owner_backend = durableBackend(self.default_backend.*);
                output.output_backends = output_backends;
                output.fallback_owner = fallback_owner;
                output.allocator = result.allocator;
                return;
            },
        }
    }

    fn initSingleDevicePlan(
        self: *Runtime,
        graph: *const Graph,
        backend: *const ComputeBackend,
        options: InitOptions,
    ) !void {
        const target_kind = if (options.compiled) |context| context.requested_backend orelse return error.MissingCompiledBackend else backendKindForPartition(backend.kind());
        if (options.compiled != null and compiled_registry.find(target_kind) == null) return error.UnsupportedCompiledGraphBackend;
        const strict_cuda = self.strictCudaPlan();
        const use_native_fallback = !strict_cuda and target_kind != .native and build_options.enable_native and (options.compiled == null or options.compiled_allow_fallback);

        if (use_native_fallback) {
            try self.initFallbackNativeBackend();
        }

        var devices_buf: [2]device_mesh_mod.DeviceEntry = undefined;
        const device_count: usize = if (use_native_fallback) blk: {
            const fallback = self.fallback_native orelse return error.MissingNativeFallback;
            devices_buf[0] = .{
                .id = 0,
                .backend = backend,
                .kind = target_kind,
            };
            devices_buf[1] = .{
                .id = 1,
                .backend = &fallback.backend,
                .kind = .native,
            };
            break :blk 2;
        } else blk: {
            devices_buf[0] = .{
                .id = 0,
                .backend = backend,
                .kind = target_kind,
            };
            break :blk 1;
        };
        self.mesh = try device_mesh_mod.DeviceMesh.init(self.allocator, devices_buf[0..device_count]);

        var physical_backends: [2]*const ComputeBackend = undefined;
        for (devices_buf[0..device_count], 0..) |device, i| physical_backends[i] = device.backend;
        var layout = try PhysicalLayout.create(self.allocator, graph, physical_backends[0..device_count], options, false);
        // Only pure placement/layout is shared. Runtime still attaches its own
        // actual interpreter/compiled executors and owns their retirement.
        defer layout.deinit();
        try layout.validateCurrent(self.allocator, graph, physical_backends[0..device_count]);
        var base = layout.partition;
        var plan_installed = false;
        errdefer if (!plan_installed) base.deinit();
        layout.partition_owned = false;

        const assignments = try self.allocator.alloc(device_mesh_mod.DeviceId, base.partitions.len);
        errdefer if (!plan_installed) self.allocator.free(assignments);
        for (base.partitions, 0..) |part, i| {
            assignments[i] = if (use_native_fallback and part.backend == .native) 1 else 0;
        }
        if (strict_cuda or (options.compiled != null and !options.compiled_allow_fallback)) for (base.partitions) |part| {
            if (partitionHasCompute(graph, part) and part.backend != target_kind) return error.UnsupportedCompiledGraphRuntime;
        };
        try self.attachNativePartitionExecutors(graph, &base, assignments);

        self.plan = .{
            .base = base,
            .device_assignment = assignments,
            .allocator = self.allocator,
        };
        plan_installed = true;
        if (options.compiled_source) |source| {
            try self.borrowCompiledPartitionExecutors(graph, source);
        } else try self.attachCompiledPartitionExecutors(graph, backend, target_kind);
        if (options.compiled != null and !self.allComputePartitionsHaveAttachedExecutors(graph)) return error.UnsupportedCompiledGraphRuntime;
        self.buffer_plan = layout.buffers;
        layout.buffers_owned = false;
        self.physical_pool = try @import("physical_buffers.zig").Pool.createWithDescriptors(self.allocator, graph, &self.buffer_plan.?, physical_backends[0..device_count], self.plan.?.base.node_operator_plans, options.kernel_descriptors);
        try self.buffer_plan.?.validate(graph, &self.plan.?.base);
    }

    /// The native CUDA executable is its validated physical route plan.
    /// Its final coverage depends on concrete invocation bindings.
    fn strictCudaPlan(self: *const Runtime) bool {
        return self.strategy == .compiled_required and self.compiled_context == null and self.default_backend.kind() == .cuda;
    }

    fn allComputePartitionsHaveAttachedExecutors(self: *const Runtime, graph: *const Graph) bool {
        const plan = self.plan orelse return false;
        var compute_partitions: usize = 0;
        for (plan.base.partitions) |part| {
            if (!partitionHasCompute(graph, part)) continue;
            compute_partitions += 1;
            if (part.executor == null) return false;
        }
        return compute_partitions > 0;
    }

    fn ensureRuntimeCacheEntry(self: *Runtime, graph: *const Graph) void {
        if (self.runtime_cache_entry != null) return;
        self.runtime_cache_entry = .{
            .key = .{
                .config_hash = 0,
                .batch = 0,
                .seq_len = 0,
                .attention_mode = .full_recompute,
            },
            .graph = graph.*,
            .resource_allocator = self.allocator,
        };
    }

    fn borrowCompiledPartitionExecutors(self: *Runtime, graph: *const Graph, source: *const Runtime) !void {
        const receiving = self.compiled_context orelse return error.MissingCompiledBackend;
        const original = source.compiled_context orelse return error.MissingCompiledBackend;
        if (receiving.requested_backend != .pjrt or original.requested_backend != .pjrt or
            receiving.pjrt_client != original.pjrt_client or receiving.pjrt_client == null)
            return error.ForeignCompiledProvider;
        const owned = source.runtime_cache_entry orelse return error.MissingCompiledProgram;
        if (owned.graph.nodes.items.ptr != graph.nodes.items.ptr or owned.graph.nodeCount() != graph.nodeCount()) return error.ForeignCompiledProgram;
        const original_plan = source.plan orelse return error.MissingGraphRuntimePlan;
        const receiving_plan = if (self.plan) |*plan| plan else return error.MissingGraphRuntimePlan;
        if (original_plan.base.partitions.len != receiving_plan.base.partitions.len) return error.ForeignCompiledProgram;
        // Complete validation before installing any borrowed pointer.
        for (original_plan.base.partitions, receiving_plan.base.partitions) |a, b| {
            if (a.backend != b.backend or !std.mem.eql(NodeId, a.node_ids, b.node_ids)) return error.ForeignCompiledProgram;
            if (partitionHasCompute(graph, b) and a.executor == null) return error.MissingCompiledProgram;
        }
        receiving_plan.base.owns_executors = false;
        for (original_plan.base.partitions, receiving_plan.base.partitions) |a, *b| b.executor = a.executor;
    }

    fn attachCompiledPartitionExecutors(
        self: *Runtime,
        graph: *const Graph,
        backend: *const ComputeBackend,
        target_kind: BackendKind,
    ) !void {
        const backend_def = compiled_registry.find(target_kind) orelse return;
        const plan = if (self.plan) |*p| p else return error.MissingGraphRuntimePlan;
        var context = self.compiled_context orelse compiled_backend.AttachContext{
            .cb = backend,
            .requested_backend = target_kind,
            .attachment_target = .partitioned,
        };
        context.cb = backend;
        if (self.compiled_context != null) context.require_compiled = true;
        if (!backend_def.should_attach(context, .single_device)) return;
        if (!backend_def.has_compilable_partition(graph, plan, context, .single_device)) return;
        self.ensureRuntimeCacheEntry(graph);
        try backend_def.attach_executors(
            self.allocator,
            &self.runtime_cache_entry.?,
            graph,
            plan,
            context,
            .single_device,
        );
    }

    fn attachNativePartitionExecutors(
        self: *Runtime,
        graph: *const Graph,
        base: *partition_mod.PartitionPlan,
        assignments: []const device_mesh_mod.DeviceId,
    ) !void {
        const mesh = self.mesh orelse return error.MissingGraphRuntimeMesh;
        for (base.partitions, 0..) |*part, idx| {
            if (part.backend != .native and part.backend != .graph) continue;
            if (part.executor != null) continue;
            const dev_id = assignments[idx];
            const dev_entry = mesh.device(dev_id) orelse return error.DeviceNotFound;
            const exec = try native_partition_executor.NativePartitionExecutor.create(
                self.allocator,
                graph,
                dev_entry.backend,
            );
            errdefer exec.partitionExecutor().deinitExecutor();
            try self.native_partition_executors.append(self.allocator, exec);
            // Ownership transfers to self.native_partition_executors immediately.
            // Clear base.owns_executors before assigning part.executor so a later
            // mid-loop error cannot make base.deinit double-free the executors that
            // are already tracked in self.native_partition_executors.
            base.owns_executors = false;
            part.executor = exec.partitionExecutor();
        }
    }

    fn initFallbackNativeBackend(self: *Runtime) !void {
        if (self.fallback_native != null) return;

        const weight_store = try self.allocator.create(WeightStore);
        errdefer self.allocator.destroy(weight_store);
        weight_store.* = .{
            .allocator = self.allocator,
            .resident_weights = .{},
            .lazy_weights = .{},
        };

        const compute = try self.allocator.create(NativeCompute);
        errdefer self.allocator.destroy(compute);
        compute.* = NativeCompute.init(self.allocator, weight_store, null);
        errdefer compute.deinit();
        const fallback = try self.allocator.create(FallbackNativeBackend);
        fallback.* = .{
            .allocator = self.allocator,
            .weight_store = weight_store,
            .compute = compute,
            .backend = compute.computeBackend(),
        };
        self.fallback_native = fallback;
    }

    fn normalizeOutputsToDefaultDevice(
        self: *Runtime,
        allocator: std.mem.Allocator,
        result: *multi_executor.DeviceOutputs,
    ) !void {
        const mesh = self.mesh orelse return;
        const default_entry = mesh.device(0) orelse return error.DeviceNotFound;
        for (result.outputs, result.output_devices, 0..) |ct, dev_id, index| {
            if (dev_id == 0) continue;
            const src_entry = mesh.device(dev_id) orelse return error.DeviceNotFound;
            const transferred = try multi_executor.transferTensor(allocator, ct, src_entry.backend, default_entry.backend);
            src_entry.backend.free(ct);
            // Repeated graph outputs may alias the same handle. Transfer and
            // release it once, then update all matching bindings together.
            for (result.outputs[index..], result.output_devices[index..]) |*alias, *owner| {
                if (alias.* == ct and owner.* == dev_id) {
                    alias.* = transferred;
                    owner.* = 0;
                }
            }
        }
    }
};

fn durableBackend(backend: ComputeBackend) ComputeBackend {
    return backend.withoutSynchronousBorrows();
}

const FallbackNativeBackend = struct {
    allocator: std.mem.Allocator,
    references: std.atomic.Value(usize) = .init(1),
    weight_store: *WeightStore,
    compute: *NativeCompute,
    backend: ComputeBackend,

    fn retain(self: *FallbackNativeBackend) void {
        const previous = self.references.fetchAdd(1, .monotonic);
        std.debug.assert(previous > 0);
    }
    fn release(self: *FallbackNativeBackend) void {
        const previous = self.references.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous != 1) return;
        const allocator = self.allocator;
        if (comptime @import("builtin").os.tag == .freestanding) unreachable;
        self.backend.deinit();
        native_mod.deinitPrefetchQueue(self.weight_store);
        self.weight_store.resident_weights.deinit(allocator);
        self.weight_store.lazy_weights.deinit(allocator);
        allocator.destroy(self.weight_store);
        allocator.destroy(self);
    }
};

fn graphPartitionReportRequested() bool {
    if (comptime @import("builtin").os.tag == .freestanding) return false;
    return platform.env.getenvBool("TERMITE_GRAPH_PARTITION_REPORT");
}

fn graphPartitionReportPartsRequested() bool {
    if (comptime @import("builtin").os.tag == .freestanding) return false;
    return platform.env.getenvBool("TERMITE_GRAPH_PARTITION_REPORT_PARTS");
}

fn parseEnvBool(value: []const u8) bool {
    return platform.env.truthy(value);
}

fn graphPartitionReportTargetOverride() ?BackendKind {
    if (comptime @import("builtin").os.tag == .freestanding) return null;
    const value = platform.env.getenv("TERMITE_GRAPH_PARTITION_REPORT_TARGET") orelse return null;
    return parsePartitionReportTarget(value);
}

fn graphRuntimeFailClosedRequested() bool {
    if (comptime @import("builtin").os.tag == .freestanding) return false;
    const value = std.c.getenv("TERMITE_GRAPH_RUNTIME_FAIL_CLOSED") orelse
        std.c.getenv("TERMITE_GRAPH_PARTITION_FAIL_CLOSED") orelse
        return false;
    return parseEnvBool(std.mem.span(value));
}

fn graphRuntimeRequireNoFallbackRequested() bool {
    if (graphRuntimeFailClosedRequested()) return true;
    if (comptime @import("builtin").os.tag == .freestanding) return false;
    const value = std.c.getenv("TERMITE_GRAPH_RUNTIME_REQUIRE_NO_FALLBACK") orelse
        std.c.getenv("TERMITE_GRAPH_RUNTIME_FAIL_ON_FALLBACK") orelse
        std.c.getenv("TERMITE_GRAPH_PARTITION_TARGET_REQUIRED") orelse
        return false;
    return parseEnvBool(std.mem.span(value));
}

fn graphRuntimeRequireNoHostAssistedRequested() bool {
    if (graphRuntimeFailClosedRequested()) return true;
    if (comptime @import("builtin").os.tag == .freestanding) return false;
    const value = std.c.getenv("TERMITE_GRAPH_RUNTIME_REQUIRE_NO_HOST_ASSISTED") orelse
        std.c.getenv("TERMITE_GRAPH_RUNTIME_FAIL_ON_HOST_ASSISTED") orelse
        return false;
    return parseEnvBool(std.mem.span(value));
}

fn parsePartitionReportTarget(value: []const u8) ?BackendKind {
    if (std.ascii.eqlIgnoreCase(value, "native")) return .native;
    if (std.ascii.eqlIgnoreCase(value, "metal")) return .metal;
    if (std.ascii.eqlIgnoreCase(value, "pjrt")) return .pjrt;
    if (std.ascii.eqlIgnoreCase(value, "cuda")) return .cuda;
    if (std.ascii.eqlIgnoreCase(value, "wasm")) return .wasm;
    if (std.ascii.eqlIgnoreCase(value, "webgpu")) return .webgpu;
    return null;
}

const PartitionGateSummary = struct {
    fallback_nodes: usize = 0,
    host_assisted_target_nodes: usize = 0,
    first_fallback_op: ?[]const u8 = null,
    first_host_assisted_op: ?[]const u8 = null,
};

fn graphPartitionNodeHasCompute(graph: *const Graph, node_id: NodeId) bool {
    const op = graph.node(node_id).op;
    return op != .parameter and op != .constant;
}

fn partitionHasCompute(graph: *const Graph, part: partition_mod.Partition) bool {
    for (part.node_ids) |node_id| {
        if (graphPartitionNodeHasCompute(graph, node_id)) return true;
    }
    return false;
}

fn summarizePartitionGates(
    graph: *const Graph,
    plan: *const partition_mod.PartitionPlan,
    target_kind: BackendKind,
) PartitionGateSummary {
    var summary = PartitionGateSummary{};
    for (plan.partitions) |part| {
        if (part.backend == target_kind) {
            if (target_kind == .metal) {
                for (part.node_ids) |node_id| {
                    const op = graph.node(node_id).op;
                    if (metal_capabilities.metalEagerGraphNodeIsHostAssisted(.{
                        .graph = graph,
                        .node_id = node_id,
                        .op = op,
                    })) {
                        summary.host_assisted_target_nodes += 1;
                        if (summary.first_host_assisted_op == null) summary.first_host_assisted_op = @tagName(op);
                    }
                }
            }
            continue;
        }

        for (part.node_ids) |node_id| {
            if (!graphPartitionNodeHasCompute(graph, node_id)) continue;
            summary.fallback_nodes += 1;
            if (summary.first_fallback_op == null) {
                summary.first_fallback_op = @tagName(graph.node(node_id).op);
            }
        }
    }
    return summary;
}

const GraphRuntimePartitionGateOptions = struct {
    require_no_fallback: bool = false,
    require_no_host_assisted: bool = false,
};

fn enforceGraphRuntimePartitionGates(
    graph: *const Graph,
    plan: *const partition_mod.PartitionPlan,
    target_kind: BackendKind,
    options: GraphRuntimePartitionGateOptions,
) !void {
    if (!options.require_no_fallback and !options.require_no_host_assisted) return;

    const summary = summarizePartitionGates(graph, plan, target_kind);
    if (options.require_no_fallback and summary.fallback_nodes > 0) {
        std.log.warn(
            "graph runtime fallback rejected target={s} fallback_nodes={d} first_fallback_op={s}",
            .{
                @tagName(target_kind),
                summary.fallback_nodes,
                summary.first_fallback_op orelse "none",
            },
        );
        return error.GraphRuntimeFallbackPartition;
    }
    if (options.require_no_host_assisted and summary.host_assisted_target_nodes > 0) {
        std.log.warn(
            "graph runtime host-assisted target nodes rejected target={s} host_assisted_nodes={d} first_host_assisted_op={s}",
            .{
                @tagName(target_kind),
                summary.host_assisted_target_nodes,
                summary.first_host_assisted_op orelse "none",
            },
        );
        return error.GraphRuntimeHostAssistedOp;
    }
}

fn dumpPartitionReportForTarget(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    target_kind: BackendKind,
) !void {
    const capabilities = [_]partition_mod.Capability{
        .{
            .backend = target_kind,
            .priority = 10,
            .supports = backend_policy.supports(target_kind),
            .decide = backend_policy.decide(target_kind),
        },
        .{
            .backend = .native,
            .priority = 0,
            .supports = &partition_mod.supportsAll,
            .decide = &partition_mod.decideNative,
        },
    };
    const descriptor_seeds = try partition_mod.allocTensorDescriptorSeeds(allocator, graph);
    defer allocator.free(descriptor_seeds);
    try partition_mod.seedAllUploadableResidency(descriptor_seeds, graph, target_kind, 0);

    var diagnostics = partition_mod.CapabilityDiagnostics{};
    var report_plan = try partition_mod.partitionWithOptions(allocator, graph, &capabilities, .{
        .tensor_descs = descriptor_seeds,
        .diagnostics = &diagnostics,
    });
    defer report_plan.deinit();
    dumpPartitionReport(graph, &report_plan, target_kind, target_kind != .native, &diagnostics);
}

const OpCount = struct {
    name: []const u8 = "",
    count: usize = 0,
};

fn addOpCount(counts: []OpCount, used: *usize, name: []const u8) void {
    for (counts[0..used.*]) |*entry| {
        if (std.mem.eql(u8, entry.name, name)) {
            entry.count += 1;
            return;
        }
    }
    if (used.* >= counts.len) return;
    counts[used.*] = .{ .name = name, .count = 1 };
    used.* += 1;
}

fn dumpOpCounts(prefix: []const u8, counts: []const OpCount, used: usize) void {
    if (used == 0) {
        std.debug.print("graph-partition-report {s}=none\n", .{prefix});
        return;
    }
    std.debug.print("graph-partition-report {s}=", .{prefix});
    for (counts[0..used], 0..) |entry, i| {
        if (i > 0) std.debug.print(",", .{});
        std.debug.print("{s}:{d}", .{ entry.name, entry.count });
    }
    if (used == counts.len) std.debug.print(",...", .{});
    std.debug.print("\n", .{});
}

fn dumpPartitionReport(
    graph: *const Graph,
    plan: *const partition_mod.PartitionPlan,
    target_kind: BackendKind,
    has_native_fallback: bool,
    diagnostics: ?*const partition_mod.CapabilityDiagnostics,
) void {
    std.debug.print(
        "graph-partition-report target={s} nodes={d} partitions={d} native_fallback={}\n",
        .{ @tagName(target_kind), graph.nodeCount(), plan.partitions.len, has_native_fallback },
    );

    if (diagnostics) |d| {
        if (d.coalesced_regions > 0) std.debug.print(
            "graph-partition-report native_regions_coalesced={d} nodes_coalesced={d} estimated_work_units_saved={d} reason=avoid_device_roundtrip\n",
            .{ d.coalesced_regions, d.coalesced_nodes, d.estimated_region_cost_saved },
        );
    }

    var target_nodes: usize = 0;
    var fallback_nodes: usize = 0;
    var host_assisted_target_nodes: usize = 0;
    var first_fallback_op: ?[]const u8 = null;
    var first_host_assisted_op: ?[]const u8 = null;
    var fallback_counts = @as([64]OpCount, @splat(.{}));
    var host_assisted_counts = @as([64]OpCount, @splat(.{}));
    var fallback_used: usize = 0;
    var host_assisted_used: usize = 0;
    const include_parts = graphPartitionReportPartsRequested();

    for (plan.partitions, 0..) |part, part_idx| {
        if (include_parts) {
            const first_op = if (part.node_ids.len > 0) @tagName(graph.node(part.node_ids[0]).op) else "none";
            const last_op = if (part.node_ids.len > 0) @tagName(graph.node(part.node_ids[part.node_ids.len - 1]).op) else "none";
            std.debug.print(
                "graph-partition-report part={d} backend={s} nodes={d} external_inputs={d} first={s} last={s}\n",
                .{ part_idx, @tagName(part.backend), part.node_ids.len, part.external_inputs.len, first_op, last_op },
            );
        }

        if (part.backend == target_kind) {
            target_nodes += part.node_ids.len;
            if (target_kind == .metal) {
                for (part.node_ids) |node_id| {
                    const op = graph.node(node_id).op;
                    if (metal_capabilities.metalEagerGraphNodeIsHostAssisted(.{
                        .graph = graph,
                        .node_id = node_id,
                        .op = op,
                    })) {
                        host_assisted_target_nodes += 1;
                        if (first_host_assisted_op == null) first_host_assisted_op = @tagName(op);
                        addOpCount(&host_assisted_counts, &host_assisted_used, @tagName(op));
                    }
                }
            }
        } else {
            fallback_nodes += part.node_ids.len;
            if (first_fallback_op == null and part.node_ids.len > 0) {
                first_fallback_op = @tagName(graph.node(part.node_ids[0]).op);
            }
            for (part.node_ids) |node_id| {
                addOpCount(&fallback_counts, &fallback_used, @tagName(graph.node(node_id).op));
                if (include_parts) {
                    const node = graph.node(node_id);
                    std.debug.print("graph-partition-report fallback node={d} op={s} shape={any} attrs={any}\n", .{ node_id, @tagName(node.op), node.output_shape, node.op });
                    for (node.getInputs()) |input| if (input != ml.graph.null_node) {
                        std.debug.print("graph-partition-report fallback input={d} shape={any}\n", .{ input, graph.node(input).output_shape });
                    };
                }
            }
        }
    }

    std.debug.print(
        "graph-partition-report summary target_nodes={d} fallback_nodes={d} host_assisted_target_nodes={d} first_fallback_op={s} first_host_assisted_op={s}\n",
        .{
            target_nodes,
            fallback_nodes,
            host_assisted_target_nodes,
            first_fallback_op orelse "none",
            first_host_assisted_op orelse "none",
        },
    );
    dumpOpCounts("fallback_ops", &fallback_counts, fallback_used);
    if (target_kind == .metal) {
        dumpOpCounts("metal_host_assisted_ops", &host_assisted_counts, host_assisted_used);
    }
    if (diagnostics) |d| {
        std.debug.print(
            "graph-partition-report capability_rejections unsupported={d} unprofitable={d} wrong_storage={d} missing_quant={d} backend_disabled={d}\n",
            .{
                d.count(.unsupported_op),
                d.count(.unprofitable_shape),
                d.count(.wrong_storage),
                d.count(.missing_quant_kernel),
                d.count(.backend_disabled),
            },
        );
    }
}

fn backendKindForPartition(kind: BackendKind) BackendKind {
    return switch (kind) {
        .metal => .metal,
        .pjrt => .pjrt,
        .cuda => .cuda,
        .wasm => .wasm,
        .webgpu => .webgpu,
        else => .native,
    };
}

pub fn strategyFromEnv() Strategy {
    const value = platform.env.getenv("TERMITE_GRAPH_RUNTIME") orelse
        platform.env.getenv("TERMITE_ONNX_GRAPH_RUNTIME") orelse
        return .interpreter;
    return parseStrategy(value) orelse .interpreter;
}

pub fn parseStrategy(value: []const u8) ?Strategy {
    if (std.ascii.eqlIgnoreCase(value, "interpreter")) return .interpreter;
    if (std.ascii.eqlIgnoreCase(value, "interpreted")) return .interpreter;
    if (std.ascii.eqlIgnoreCase(value, "eager")) return .interpreter;
    if (std.ascii.eqlIgnoreCase(value, "partitioned")) return .partitioned;
    if (std.ascii.eqlIgnoreCase(value, "compiled")) return .compiled_preferred;
    if (std.ascii.eqlIgnoreCase(value, "compiled-preferred")) return .compiled_preferred;
    if (std.ascii.eqlIgnoreCase(value, "compiled_preferred")) return .compiled_preferred;
    if (std.ascii.eqlIgnoreCase(value, "compiled-required")) return .compiled_required;
    if (std.ascii.eqlIgnoreCase(value, "compiled_required")) return .compiled_required;
    return null;
}

test "graph runtime strategy parses environment values" {
    try std.testing.expectEqual(@as(?Strategy, null), parseStrategy(""));
    try std.testing.expectEqual(Strategy.interpreter, parseStrategy("interpreter").?);
    try std.testing.expectEqual(Strategy.interpreter, parseStrategy("interpreted").?);
    try std.testing.expectEqual(Strategy.interpreter, parseStrategy("eager").?);
    try std.testing.expectEqual(Strategy.partitioned, parseStrategy("partitioned").?);
    try std.testing.expectEqual(Strategy.compiled_preferred, parseStrategy("compiled").?);
    try std.testing.expectEqual(Strategy.compiled_preferred, parseStrategy("compiled-preferred").?);
    try std.testing.expectEqual(Strategy.compiled_preferred, parseStrategy("compiled_preferred").?);
    try std.testing.expectEqual(Strategy.compiled_required, parseStrategy("compiled-required").?);
    try std.testing.expectEqual(Strategy.compiled_required, parseStrategy("compiled_required").?);
}

test "graph partition report env parsers accept explicit values" {
    try std.testing.expect(parseEnvBool("1"));
    try std.testing.expect(parseEnvBool("true"));
    try std.testing.expect(parseEnvBool("YES"));
    try std.testing.expect(parseEnvBool("on"));
    try std.testing.expect(!parseEnvBool(""));
    try std.testing.expect(!parseEnvBool("0"));

    try std.testing.expectEqual(@as(?BackendKind, .metal), parsePartitionReportTarget("metal"));
    try std.testing.expectEqual(@as(?BackendKind, .native), parsePartitionReportTarget("NATIVE"));
    try std.testing.expectEqual(@as(?BackendKind, null), parsePartitionReportTarget("gpu"));
}

fn buildTwoPartitionGateTestPlan(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    first_node: NodeId,
    second_node: NodeId,
    first_backend: BackendKind,
    second_backend: BackendKind,
) !partition_mod.PartitionPlan {
    const node_count: usize = @intCast(graph.nodeCount());
    const partitions = try allocator.alloc(partition_mod.Partition, 2);
    errdefer allocator.free(partitions);

    const assignment = try allocator.alloc(u32, node_count);
    errdefer allocator.free(assignment);
    @memset(assignment, 0);
    assignment[@intCast(second_node)] = 1;

    const node_operator_plans = try allocator.alloc(?operator_plan.OperatorPlan, node_count);
    errdefer allocator.free(node_operator_plans);
    @memset(node_operator_plans, null);

    const first_nodes = try allocator.dupe(NodeId, &.{first_node});
    errdefer allocator.free(first_nodes);
    const second_nodes = try allocator.dupe(NodeId, &.{second_node});
    errdefer allocator.free(second_nodes);
    const first_external_inputs = try allocator.alloc(partition_mod.ExternalInput, 0);
    errdefer allocator.free(first_external_inputs);
    const second_external_inputs = try allocator.alloc(partition_mod.ExternalInput, 0);
    errdefer allocator.free(second_external_inputs);

    partitions[0] = .{
        .backend = first_backend,
        .node_ids = first_nodes,
        .external_inputs = first_external_inputs,
    };
    partitions[1] = .{
        .backend = second_backend,
        .node_ids = second_nodes,
        .external_inputs = second_external_inputs,
    };
    return .{
        .partitions = partitions,
        .node_assignment = assignment,
        .node_operator_plans = node_operator_plans,
        .allocator = allocator,
    };
}

test "graph runtime partition gate summary counts fallback partitions" {
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = Builder.init(&graph);

    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    const out = try builder.neg(x);
    try graph.markOutput(out);

    var plan = try buildTwoPartitionGateTestPlan(allocator, &graph, x, out, .metal, .native);
    defer plan.deinit();

    const summary = summarizePartitionGates(&graph, &plan, .metal);
    try std.testing.expectEqual(@as(usize, 1), summary.fallback_nodes);
    try std.testing.expectEqualStrings("neg", summary.first_fallback_op.?);
    try std.testing.expectEqual(@as(usize, 0), summary.host_assisted_target_nodes);
}

test "graph runtime partition gates fail closed on fallback partitions" {
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = Builder.init(&graph);

    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    const out = try builder.neg(x);
    try graph.markOutput(out);

    var fallback_plan = try buildTwoPartitionGateTestPlan(allocator, &graph, x, out, .metal, .native);
    defer fallback_plan.deinit();
    try std.testing.expectError(
        error.GraphRuntimeFallbackPartition,
        enforceGraphRuntimePartitionGates(&graph, &fallback_plan, .metal, .{ .require_no_fallback = true }),
    );

    var resident_plan = try buildTwoPartitionGateTestPlan(allocator, &graph, x, out, .metal, .metal);
    defer resident_plan.deinit();
    try enforceGraphRuntimePartitionGates(&graph, &resident_plan, .metal, .{ .require_no_fallback = true });

    var parameter_only_fallback_plan = try buildTwoPartitionGateTestPlan(allocator, &graph, x, out, .native, .metal);
    defer parameter_only_fallback_plan.deinit();
    try enforceGraphRuntimePartitionGates(&graph, &parameter_only_fallback_plan, .metal, .{ .require_no_fallback = true });
}

test "native graph runtime attaches native partition executors" {
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = Builder.init(&graph);

    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    const out = try builder.neg(x);
    try graph.markOutput(out);

    var weight_store = WeightStore{
        .allocator = allocator,
        .resident_weights = .{},
        .lazy_weights = .{},
    };
    defer {
        native_mod.deinitPrefetchQueue(&weight_store);
        weight_store.resident_weights.deinit(allocator);
        weight_store.lazy_weights.deinit(allocator);
    }
    var compute = NativeCompute.init(allocator, &weight_store, null);
    defer compute.deinit();
    var cb = compute.computeBackend();

    var runtime = try Runtime.init(allocator, &graph, &cb, .partitioned);
    defer runtime.deinit();

    const plan = runtime.plan orelse return error.MissingGraphRuntimePlan;
    try std.testing.expect(plan.base.partitions.len > 0);
    for (plan.base.partitions) |part| {
        try std.testing.expect(part.executor != null);
    }
}

test "native partitioned runtimes restore request dimensions after flattened projection" {
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = Builder.init(&graph);

    // Mirrors the dynamic sequence-classifier topology used by imported ONNX
    // rerankers: [batch, sequence, hidden] is flattened for a projection and
    // then restored from symbolic graph dimensions.
    const x = try builder.parameter("x", Shape.init(.f32, &.{ -1, -1, 4 }));
    const weight = try builder.parameter("weight", Shape.init(.f32, &.{ 4, 5 }));
    const flat = try builder.reshape(x, Shape.init(.f32, &.{ -1, 4 }));
    const projected = try builder.matmul(flat, weight);
    const restored = try builder.reshape(projected, Shape.init(.f32, &.{ -1, -1, 5 }));
    try graph.markOutput(restored);

    var weight_store = WeightStore{
        .allocator = allocator,
        .resident_weights = .{},
        .lazy_weights = .{},
    };
    defer {
        native_mod.deinitPrefetchQueue(&weight_store);
        weight_store.resident_weights.deinit(allocator);
        weight_store.lazy_weights.deinit(allocator);
    }
    var compute = NativeCompute.init(allocator, &weight_store, null);
    defer compute.deinit();
    var cb = compute.computeBackend();

    const x_data = [_]f32{
        1,  2,  3,  4,
        5,  6,  7,  8,
        9,  10, 11, 12,
        13, 14, 15, 16,
        17, 18, 19, 20,
        21, 22, 23, 24,
    };
    const weight_data = [_]f32{
        1, 0, 0, 0, 1,
        0, 1, 0, 0, 1,
        0, 0, 1, 0, 1,
        0, 0, 0, 1, 1,
    };
    const x_value = try cb.fromFloat32Shape(&x_data, &.{ 2, 3, 4 });
    defer cb.free(x_value);
    const weight_value = try cb.fromFloat32Shape(&weight_data, &.{ 4, 5 });
    defer cb.free(weight_value);
    const runtime_inputs = [_]interpreter.RuntimeInput{
        .{ .node_id = x, .value = x_value },
        .{ .node_id = weight, .value = weight_value },
    };
    var analysis = try interpreter.CachedAnalysis.compute(allocator, &graph);
    defer analysis.deinit(allocator);

    for ([_]Strategy{ .partitioned, .compiled_preferred }) |strategy| {
        var runtime = try Runtime.init(allocator, &graph, &cb, strategy);
        defer runtime.deinit();

        var result = try runtime.execute(allocator, &graph, .{
            .runtime_inputs = &runtime_inputs,
            .cached_analysis = analysis,
        });
        defer result.deinit(&runtime);

        const actual_shape = try cb.tensorShape(result.outputs[0], allocator);
        defer allocator.free(actual_shape);
        try std.testing.expectEqualSlices(i64, &.{ 2, 3, 5 }, actual_shape);

        const actual = try cb.toFloat32(result.outputs[0], allocator);
        defer allocator.free(actual);
        try std.testing.expectEqual(@as(usize, 30), actual.len);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 10 }, actual[0..5]);
        try std.testing.expectEqualSlices(f32, &.{ 21, 22, 23, 24, 90 }, actual[25..30]);
    }
}

test "graph runtime producer outputs retain fallback ownership and repeated bindings" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = Builder.init(&graph);
    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 3 }));
    const indices = try b.parameter("indices", Shape.init(.i32, &.{ 2, 1 }));
    // GatherND retains the Native fallback this ownership regression needs.
    // Ordinary axis gathers have qualified general CUDA routes.
    const out = try b.gather(x, indices, Shape.init(.f32, &.{ 2, 3 }));
    graph.nodeMut(out).op.gather.nd = true;
    try graph.markOutput(out);
    try graph.markOutput(out);
    var weights = WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer weights.resident_weights.deinit(a);
    defer weights.lazy_weights.deinit(a);
    var compute = NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    const Probe = struct {
        fn kind(_: *anyopaque) BackendKind {
            return .cuda;
        }
    };
    var cb = compute.computeBackend();
    var vtable = cb.vtable.*;
    vtable.backendKind = Probe.kind;
    cb.vtable = &vtable;
    var runtime = try Runtime.init(a, &graph, &cb, .partitioned);
    var runtime_live = true;
    defer if (runtime_live) runtime.deinit();
    const value = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6 }, &.{ 2, 3 });
    defer cb.free(value);
    const index_values = (try cb.fromInt32Shape(&.{ 1, 0 }, &.{ 2, 1 })).?;
    defer cb.free(index_values);
    const inputs = [_]interpreter.RuntimeInput{ .{ .node_id = x, .value = value }, .{ .node_id = indices, .value = index_values } };
    var resident = try runtime.execute(a, &graph, .{ .runtime_inputs = &inputs, .output_placement = .producer });
    defer resident.deinit(&runtime);
    try std.testing.expectEqual(BackendKind.native, resident.backendFor(&runtime, 0).kind());
    const expected = try resident.backendFor(&runtime, 0).toFloat32(resident.outputs[0], a);
    defer a.free(expected);
    try std.testing.expectEqualSlices(f32, &.{ 4, 5, 6, 1, 2, 3 }, expected);
    var normalized = try runtime.execute(a, &graph, .{ .runtime_inputs = &inputs });
    defer normalized.deinit(&runtime);
    try std.testing.expectEqual(BackendKind.cuda, normalized.backendFor(&runtime, 0).kind());
    for (normalized.outputs) |output| {
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, expected, actual);
    }
    runtime.deinit();
    runtime_live = false;
    const after_eviction = try resident.backendFor(&runtime, 0).toFloat32(resident.outputs[0], a);
    defer a.free(after_eviction);
    try std.testing.expectEqualSlices(f32, expected, after_eviction);
}

/// Uses the selected implementation's shape policy, before BufferPlan assigns
/// storage identities. Copied callback tables cannot inherit these promises.
const PhysicalOutputLayout = struct {
    graph: *const Graph,
    backends: []const *const ComputeBackend,

    checks: []Check = &.{},
    const Check = struct { backend: BackendKind, inferred: contracts.TensorDesc, resolved: contracts.TensorDesc };

    fn resolve(ctx: *anyopaque, kind: BackendKind, id: NodeId, inferred: contracts.TensorDesc) contracts.TensorDesc {
        const self: *PhysicalOutputLayout = @ptrCast(@alignCast(ctx));
        const result = resolveImpl(self, kind, id, inferred);
        if (self.checks.len != 0) self.checks[id] = .{ .backend = kind, .inferred = inferred, .resolved = result };
        return result;
    }

    fn resolveImpl(self: *const PhysicalOutputLayout, kind: BackendKind, id: NodeId, inferred: contracts.TensorDesc) contracts.TensorDesc {
        for (self.backends) |backend| {
            if (backend.kind() != kind) continue;
            const functions = backend.vtable.kernels orelse continue;
            if (!functions.accepts(backend.vtable)) continue;
            const node = self.graph.node(id);
            // CUDA's dense materializations make following reshape aliases
            // dense as well. Native lazy-view strides remain untouched.
            if (kind == .cuda and node.op == .reshape and functions.physicalReplayReshapeViews)
                return contracts.TensorDesc.view(node.output_shape, node.inputs[0], contracts.TensorStrides.dense(node.output_shape), kind, 0);
            const materializes = functions.materializesOutput orelse continue;
            const descriptor = ops_mod.kernel_descriptor.lower(self.graph, id) orelse return inferred;
            if (materializes(backend.ptr, &descriptor)) {
                var desc = contracts.TensorDesc.init(node.output_shape, if (kind == .native and node.output_shape.dtype != .f32) .host_dense else partition_mod.tensorStorageForBackend(kind));
                desc.resident_backend = kind;
                return desc;
            }
            return inferred;
        }
        return inferred;
    }
};

test "backend output layouts materialize partial Native slices before allocation IDs and retain lazy aliases" {
    if (comptime @import("build_options").enable_wasm) return error.SkipZigTest;
    const a = std.testing.allocator;
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = Builder.init(&graph);
    const input = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const partial = try b.sliceLastDim(input, 1, 3);
    const full = try b.sliceLastDim(input, 0, 4);
    const transposed = try b.transpose(input, &.{ 1, 0 });
    const broadcast_shape = Shape.init(.f32, &.{ 3, 2, 4 });
    var attrs = ml.graph.node.BroadcastAttrs{ .target_shape = broadcast_shape, .num_axes = 2 };
    attrs.broadcast_axes[0] = 1;
    attrs.broadcast_axes[1] = 2;
    const broadcast = try graph.addNode(.{ .op = .{ .broadcast_in_dim = attrs }, .output_shape = broadcast_shape, .inputs = .{ input, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 1 });
    try graph.markOutput(partial);
    try graph.markOutput(full);
    try graph.markOutput(transposed);
    try graph.markOutput(broadcast);
    const capabilities = [_]partition_mod.Capability{.{ .backend = .native, .priority = 0, .supports = &partition_mod.supportsAll }};
    var placement = try partition_mod.partition(a, &graph, &capabilities);
    defer placement.deinit();
    const backends = [_]*const ComputeBackend{&backend};
    var layout = PhysicalOutputLayout{ .graph = &graph, .backends = &backends };
    var plan = try buffer_plan_mod.build(a, &graph, &placement, .{ .output_layout = .{ .context = &layout, .resolve = PhysicalOutputLayout.resolve } });
    defer plan.deinit();
    try plan.validate(&graph, &placement);
    const materialized = plan.slotForNode(partial).?;
    try std.testing.expectEqual(buffer_plan_mod.SlotKind.allocation, materialized.kind);
    try std.testing.expectEqual(@as(u64, 16), plan.allocations[materialized.allocation].byte_size);
    try std.testing.expect(materialized.source_slot == null);
    for ([_]NodeId{ full, transposed, broadcast }) |id| {
        const alias = plan.slotForNode(id).?;
        try std.testing.expectEqual(buffer_plan_mod.SlotKind.view, alias.kind);
        try std.testing.expectEqual(input, alias.source_slot.?);
        try std.testing.expectEqual(plan.slotForNode(input).?.allocation, alias.allocation);
    }
    // A copied callback table cannot promote layout facts even if it inherited
    // the canonical backend's physical callbacks unchanged.
    const copied_table = backend.vtable.*;
    const custom = ComputeBackend{ .ptr = backend.ptr, .vtable = &copied_table };
    const custom_backends = [_]*const ComputeBackend{&custom};
    var custom_layout = PhysicalOutputLayout{ .graph = &graph, .backends = &custom_backends };
    const inferred = contracts.TensorDesc.view(graph.node(partial).output_shape, input, contracts.TensorStrides.none(), .native, 0);
    try std.testing.expect(PhysicalOutputLayout.resolve(&custom_layout, .native, partial, inferred).isView());
    // Invalid slice geometry must not acquire a materialization declaration.
    graph.nodeMut(partial).output_shape = Shape.init(.f32, &.{ 2, 3 });
    var invalid = inferred;
    invalid.shape = graph.node(partial).output_shape;
    try std.testing.expect(PhysicalOutputLayout.resolve(&layout, .native, partial, invalid).isView());
}

test "graph result retains actual Native output with durable header after executable and request stack retire" {
    if (comptime !@import("build_options").enable_native or @import("build_options").enable_wasm) return error.SkipZigTest;
    const a = std.testing.allocator;
    var endpoint = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer endpoint.deinit(a);
    const canonical = endpoint.computeBackend();
    const Run = struct {
        var callbacks: usize = 0;
        fn bind(_: *anyopaque, _: ?*@import("../runtime/tier/memory.zig").RunBudget) void {
            callbacks += 1;
        }
        fn execute(allocator: std.mem.Allocator, backend: ComputeBackend, strategy: Strategy) !Result {
            var budget = @import("../runtime/tier/memory.zig").RunBudget.init(.{});
            const context = @import("invocation_context.zig").Context{ .cleanup = .{} };
            var local = backend;
            local.call_context = &context;
            local.execution_budget = &budget;
            local.execution_budget_bind = bind;
            local.execution_owner = 67;
            var graph = Graph.init(allocator);
            defer graph.deinit();
            var builder = Builder.init(&graph);
            const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
            try graph.markOutput(try builder.relu(x));
            var program = try @import("program.zig").ModelProgram.init(allocator, &graph, &.{});
            defer program.deinit();
            var executable = try @import("executable.zig").prepare(allocator, &program, &local, strategy);
            defer executable.deinit();
            const input = try backend.fromFloat32Shape(&.{ -1, 2, -3, 4 }, &.{4});
            defer backend.free(input);
            const inputs = [_]interpreter.RuntimeInput{.{ .node_id = program.id_map[x], .value = input, .source_backend = &local }};
            return executable.run(allocator, .{ .runtime_inputs = &inputs, .output_placement = .producer });
        }
    };
    for ([_]Strategy{ .interpreter, .compiled_preferred }) |strategy| {
        var result = try Run.execute(a, canonical, strategy);
        // Owned headers must suffice: the real executable/program/request have
        // died, while the actual endpoint and independently owned CT remain.
        const expired_runtime: Runtime = undefined;
        var cleanup = try @import("cleanup_owner.zig").Owner.beginOutsideCleanup();
        defer cleanup.finishAfterUnlock();
        const now = @import("cleanup_context.zig").Context{ .boundary = cleanup.epoch() };
        defer result.deinitWithCleanup(&expired_runtime, now);
        const backend = result.owner_backend orelse return error.MissingDurableResultHeader;
        try std.testing.expect(backend.ptr == canonical.ptr and backend.vtable == canonical.vtable);
        try std.testing.expect(backend.call_context == null and backend.execution_budget == null and backend.execution_budget_bind == null and backend.execution_owner == 0);
        const before = Run.callbacks;
        backend.bindExecutionBudget();
        backend.clearExecutionBudget();
        const actual = try backend.toFloat32(result.outputs[0], a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, &.{ 0, 2, 0, 4 }, actual);
        try std.testing.expectEqual(before, Run.callbacks);
    }
}

const PhysicalLayoutFixture = struct {
    fn check(allocator: std.mem.Allocator) !void {
        var context = try @import("../backends/compute_context.zig").BackendContext.init(allocator, .native, null);
        defer context.deinit(allocator);
        const backend = context.computeBackend();
        var graph = Graph.init(allocator);
        defer graph.deinit();
        var builder = Builder.init(&graph);
        const input = try builder.parameter("layout.x", Shape.init(.f32, &.{ 2, 4 }));
        const partial = try builder.sliceLastDim(input, 1, 3);
        try graph.markOutput(partial);
        var layout = try PhysicalLayout.create(allocator, &graph, &.{&backend}, .{}, true);
        var layout_live = true;
        defer if (layout_live) layout.deinit();
        for (layout.partition.partitions) |part| try std.testing.expect(part.executor == null);
        try std.testing.expectEqual(graph.nodeCount(), layout.output_policy.len);
        const planned = layout.buffers.slotForNode(partial).?;
        try std.testing.expectEqual(buffer_plan_mod.SlotKind.allocation, planned.kind);
        try std.testing.expectEqual(@as(u64, 16), layout.buffers.allocations[planned.allocation].byte_size);
        const first = (try layout.createPool(allocator, &graph, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
        defer first.deinit();
        const second = (try layout.createPool(allocator, &graph, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
        defer second.deinit();
        try std.testing.expect(first.owns_plan and second.owns_plan);
        try std.testing.expect(first.plan.slots.ptr != second.plan.slots.ptr and first.plan.slots.ptr != layout.buffers.slots.ptr);
        try std.testing.expect(first.plan.allocations.ptr != second.plan.allocations.ptr and first.plan.allocations.ptr != layout.buffers.allocations.ptr);
        try std.testing.expectEqualSlices(buffer_plan_mod.LogicalSlot, layout.buffers.slots, first.plan.slots);
        // No inherited callback table can attest the cached materialization.
        var copied = backend.vtable.*;
        std.mem.doNotOptimizeAway(&copied);
        try std.testing.expect(@intFromPtr(&copied) != @intFromPtr(backend.vtable));
        var foreign = backend;
        foreign.vtable = &copied;
        foreign.ptr = @ptrFromInt(16);
        try std.testing.expectError(error.PhysicalOutputLayoutChanged, layout.validateCurrent(allocator, &graph, &.{&foreign}));
        layout.deinit();
        layout_live = false;
        // Fresh roots own every copied plan/kernel fact. Their subsequent
        // resource recipe must not read the destroyed layout's arrays.
        _ = try first.storageRequirement();
        _ = try second.storageRequirement();
    }
};

test "pure physical layout gives fresh pools independent storage and rechecks actual output policy" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    try PhysicalLayoutFixture.check(std.testing.allocator);
}

test "pure physical layout and fresh pool metadata unwind every allocation failure" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, PhysicalLayoutFixture.check, .{});
}

fn recordedNativePayloadCoverage(prepared: bool) !@import("invocation_report.zig").Report {
    const a = std.testing.allocator;
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = Builder.init(&graph);
    const input_node = try builder.parameter("coverage.x", Shape.init(.f32, &.{4}));
    try graph.markOutput(try builder.neg(input_node));
    var program = try @import("program.zig").ModelProgram.init(a, &graph, &.{.{ .name = "coverage.x", .node_id = input_node, .kind = .input }});
    defer program.deinit();
    var executable = try @import("executable.zig").prepare(a, &program, &backend, .partitioned);
    defer executable.deinit();
    executable.configureExecutionDiagnostics(true);
    const input = program.id_map[input_node];
    const routes = if (prepared)
        (try executable.runtime.physical_pool.?.prepareRoutes(&.{.{ .node_id = input, .value = .{ .imported_host = .{ .logical = program.graph.node(input).output_shape, .target = .native, .owned_ingress = true } } }})) orelse return error.MissingPreparedCoverageRoute
    else
        null;
    defer if (routes) |owner| owner.release();
    var host_tensor = try @import("../backends/tensor.zig").Tensor.initFloat32(a, "coverage.x", &.{4}, &.{ 1, -2, 3, -4 });
    defer host_tensor.deinit();
    const raw = try backend.fromFloat32Shape(&.{ 1, -2, 3, -4 }, &.{4});
    defer backend.free(raw);
    const host_inputs = [_]@import("host_ingress.zig").Input{.{ .node_id = input, .value = &host_tensor }};
    const runtime_inputs = [_]interpreter.RuntimeInput{.{ .node_id = input, .value = raw, .source_backend = &backend }};
    var result = try executable.run(a, .{ .prepared_routes = routes, .host_inputs = if (prepared) &host_inputs else null, .runtime_inputs = if (prepared) null else &runtime_inputs, .collect_partition_stats = true });
    defer result.deinit(&executable.runtime);
    const values = try backend.toFloat32(result.outputs[0], a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ -1, 2, -3, 4 }, values);
    const report = executable.diagnostics.snapshot().?.report.?;
    const coverage = report.payload_admission_coverage orelse return error.MissingFinishedFrameCoverage;
    try std.testing.expectEqual(.corresponding_program_last_finished_frame_prepared_metadata, coverage.scope);
    try std.testing.expectEqualDeep(result.stats.prepared_payload_coverage.?, coverage.value);
    if (prepared) {
        try std.testing.expect(coverage.value == .complete);
        try std.testing.expectEqual(routes.?.pool.selection.?.epoch, coverage.value.complete.epoch);
    } else try std.testing.expectEqual(@import("owned_coverage.zig").Reason.no_selected_routes, coverage.value.compatibility);
    try std.testing.expect(report.metal_region_policy == null);
    return report;
}

test "actual Native executable publishes owned admission coverage metadata after all program owners retire" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    for ([_]bool{ false, true }) |prepared| {
        const retained = try recordedNativePayloadCoverage(prepared);
        // The actual Frame/Pool/Executable/backend/graph are already gone.
        const value = retained.payload_admission_coverage.?.value;
        if (prepared) try std.testing.expect(value == .complete) else try std.testing.expectEqual(@import("owned_coverage.zig").Reason.no_selected_routes, value.compatibility);
    }
}

fn frozenNativeLayoutCase(a: std.mem.Allocator) !void {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = Builder.init(&graph);
    const input = try builder.parameter("frozen.x", Shape.init(.f32, &.{ 2, 4 }));
    const partial = try builder.sliceLastDim(input, 1, 3);
    const full = try builder.sliceLastDim(input, 0, 4);
    try graph.markOutput(partial);
    var layout = try PhysicalLayout.create(a, &graph, &.{&backend}, .{}, true);
    defer layout.deinit();
    // A valid semantic mutation must still invalidate ordinary mutable layouts.
    const original = graph.nodes.items[partial];
    graph.nodes.items[partial] = graph.nodes.items[full];
    const changed = layout.validateCurrent(a, &graph, &.{&backend});
    graph.nodes.items[partial] = original;
    var mutation_rejected = false;
    changed catch |err| {
        if (err != error.PhysicalOutputLayoutChanged) return err;
        mutation_rejected = true;
    };
    try std.testing.expect(mutation_rejected);
    var copied = backend.vtable.*;
    std.mem.doNotOptimizeAway(&copied);
    try std.testing.expect(&copied != backend.vtable);
    const foreign = ComputeBackend{ .ptr = @ptrFromInt(16), .vtable = &copied };
    // Refusal is before transfer; the original owners remain complete and can
    // be destroyed or passed again to the genuine canonical constructor.
    try std.testing.expectError(error.PhysicalOutputLayoutChanged, FrozenPhysicalLayout.initConsuming(&graph, &layout, &.{&foreign}));
    try std.testing.expect(graph.nodeCount() == 3 and layout.partition_owned and layout.buffers_owned);
    var frozen = try FrozenPhysicalLayout.initConsuming(&graph, &layout, &.{&backend});
    defer frozen.deinit();
    try std.testing.expect(graph.nodeCount() == 0 and !layout.partition_owned and !layout.buffers_owned and layout.output_policy.len == 0);
    try std.testing.expect(frozen.descriptor_policy != null);
    try frozen.layout().validateCurrent(a, frozen.graph(), &.{&backend});
    const ordinary = (try frozen.layout().createPool(a, frozen.graph(), &.{&backend}, null)) orelse return error.MissingPhysicalPool;
    defer ordinary.deinit();
    const first = (try frozen.createPool(a, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
    defer first.deinit();
    const second = (try frozen.createPool(a, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
    defer second.deinit();
    try std.testing.expect(first.owns_plan and second.owns_plan);
    try std.testing.expect(first.plan.slots.ptr != second.plan.slots.ptr and first.plan.slots.ptr != frozen.layout().buffers.slots.ptr);
    try std.testing.expectEqualSlices(buffer_plan_mod.LogicalSlot, ordinary.plan.slots, first.plan.slots);
    try std.testing.expectEqualSlices(buffer_plan_mod.PhysicalAllocation, ordinary.plan.allocations, first.plan.allocations);
    try std.testing.expectError(error.PhysicalOutputLayoutChanged, frozen.createPool(a, &.{&foreign}, null));
    try std.testing.expectError(error.InvalidPhysicalBackendCount, frozen.createPool(a, &.{ &backend, &backend }, null));
    // The mutable BF16 linear policy is unrelated to this explicit pure output
    // policy. Both the original full check and the frozen proof remain equal;
    // later route/source/resource preparation is still the actual Pool's job.
    const native: *@import("../ops/native_compute.zig").NativeCompute = @ptrCast(@alignCast(backend.ptr));
    const previous = native.cache_embeddinggemma2_bf16_weights;
    const changed_pool = current: {
        native.cache_embeddinggemma2_bf16_weights = !previous;
        defer native.cache_embeddinggemma2_bf16_weights = previous;
        try frozen.layout().validateCurrent(a, frozen.graph(), &.{&backend});
        break :current (try frozen.createPool(a, &.{&backend}, null)) orelse return error.MissingPhysicalPool;
    };
    defer changed_pool.deinit();
    try std.testing.expectEqualSlices(buffer_plan_mod.LogicalSlot, ordinary.plan.slots, changed_pool.plan.slots);
}

const DynamicOutputPolicyFixture = struct {
    var enabled: bool = true;
    fn accepts(table: *const anyopaque) bool {
        return table == @as(*const anyopaque, @ptrCast(&compute_table));
    }
    fn materializes(_: *anyopaque, descriptor: *const ops_mod.kernel_descriptor.Descriptor) bool {
        return enabled and descriptor.operation == .slice;
    }
    const kernels: ops_mod.KernelBackend = block: {
        var value = @import("../ops/native_compute.zig").vtable_impl.kernels.?.*;
        value.implementation_table = null;
        value.acceptsImplementation = accepts;
        value.materializesOutput = materializes;
        // Even an inherited pure callback must not certify this FOREIGN table.
        break :block value;
    };
    const compute_table: ComputeBackend.VTable = block: {
        var value = @import("../ops/native_compute.zig").vtable_impl;
        value.kernels = &kernels;
        break :block value;
    };
};
fn frozenDynamicLayoutCase(a: std.mem.Allocator) !void {
    DynamicOutputPolicyFixture.enabled = true;
    defer DynamicOutputPolicyFixture.enabled = true;
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const actual = context.computeBackend();
    const backend = ComputeBackend{ .ptr = actual.ptr, .vtable = &DynamicOutputPolicyFixture.compute_table };
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = Builder.init(&graph);
    const input = try builder.parameter("dynamic.x", Shape.init(.f32, &.{ 2, 4 }));
    const partial = try builder.sliceLastDim(input, 1, 3);
    try graph.markOutput(partial);
    var layout = try PhysicalLayout.create(a, &graph, &.{&backend}, .{}, true);
    defer layout.deinit();
    var frozen = try FrozenPhysicalLayout.initConsuming(&graph, &layout, &.{&backend});
    defer frozen.deinit();
    try std.testing.expect(frozen.descriptor_policy == null);
    try frozen.layout().validateCurrent(a, frozen.graph(), &.{&backend});
    DynamicOutputPolicyFixture.enabled = false;
    const unexpected = frozen.createPool(a, &.{&backend}, null) catch |err| switch (err) {
        error.PhysicalOutputLayoutChanged => return,
        else => return err,
    };
    if (unexpected) |pool| pool.deinit();
    return error.TestExpectedError;
}

test "immutable layout owns its graph preserves original Native policy and clones only private plans" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    try frozenNativeLayoutCase(std.testing.allocator);
    try frozenDynamicLayoutCase(std.testing.allocator);
}

test "immutable layout transfer and actual private Pool creation unwind every allocation failure" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, frozenNativeLayoutCase, .{});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, frozenDynamicLayoutCase, .{});
}
