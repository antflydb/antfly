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
const driver_mod = @import("driver.zig");
const artifact = @import("artifact.zig");
const allocation_ledger = @import("allocation_ledger.zig");
// Orders internal retains and allocation publication against the final
// release/state-query/reconciliation boundary. External retainers may keep
// the primary alive; they can never authorize forgiving managed allocations.
var primary_lifecycle_mutex: std.atomic.Mutex = .unlocked;
fn lockPrimaryLifecycle() void {
    while (!primary_lifecycle_mutex.tryLock()) std.atomic.spinLoopHint();
}

const CudaDriver = driver_mod.CudaDriver;
const CUcontext = driver_mod.CUcontext;
const CUdevice = driver_mod.CUdevice;
const CUgraph = driver_mod.CUgraph;
const CUgraphExec = driver_mod.CUgraphExec;
const CUgraphExecUpdateResult = driver_mod.CUgraphExecUpdateResult;
const CUgraphInstantiateResult = driver_mod.CUgraphInstantiateResult;
const CUgraphNode = driver_mod.CUgraphNode;
const CUevent = driver_mod.CUevent;
const CUstream = driver_mod.CUstream;

pub const DeviceInfo = struct {
    driver_version: i32 = 0,
    device_count: i32 = 0,
    selected_device: i32 = 0,
    name: [256]u8 = @splat(0),
    name_len: usize = 0,
    compute_major: i32 = 0,
    compute_minor: i32 = 0,
    multiprocessor_count: i32 = 0,
    /// Device L2 bytes (0 when the driver does not report it).
    l2_cache_bytes: usize = 0,

    pub fn nameSlice(self: *const DeviceInfo) []const u8 {
        return self.name[0..self.name_len];
    }
};

pub const RuntimeStats = struct {
    /// Legacy accepted launch API events, including capture recording and graphs.
    kernel_launches: usize = 0,
    graph_submissions: usize = 0,
    stream_syncs: usize = 0,
};

pub const DeviceMemoryInfo = struct {
    free_bytes: usize,
    total_bytes: usize,
};

fn graphInstantiateResultName(result: CUgraphInstantiateResult) []const u8 {
    return switch (result) {
        driver_mod.CUDA_GRAPH_INSTANTIATE_SUCCESS => "success",
        driver_mod.CUDA_GRAPH_INSTANTIATE_ERROR => "error",
        driver_mod.CUDA_GRAPH_INSTANTIATE_INVALID_STRUCTURE => "invalid_structure",
        driver_mod.CUDA_GRAPH_INSTANTIATE_NODE_OPERATION_NOT_SUPPORTED => "node_operation_not_supported",
        driver_mod.CUDA_GRAPH_INSTANTIATE_MULTIPLE_CTXS_NOT_SUPPORTED => "multiple_contexts_not_supported",
        driver_mod.CUDA_GRAPH_INSTANTIATE_CONDITIONAL_HANDLE_UNUSED => "conditional_handle_unused",
        else => "unknown",
    };
}

pub const ProfileEventPair = struct {
    start: CUevent = null,
    end: CUevent = null,
};

pub const GraphExecUpdateOutcome = struct {
    cuda_result: driver_mod.CUresult,
    update_result: CUgraphExecUpdateResult = driver_mod.CU_GRAPH_EXEC_UPDATE_ERROR,
    error_node: CUgraphNode = null,
    error_from_node: CUgraphNode = null,

    pub fn success(self: GraphExecUpdateOutcome) bool {
        return self.cuda_result == driver_mod.CUDA_SUCCESS and
            self.update_result == driver_mod.CU_GRAPH_EXEC_UPDATE_SUCCESS;
    }
};

pub const CudaContext = struct {
    /// Borrowed only during an explicitly bound actual Stage numerical lane.
    /// Stage clears it before any model unlock; no constructor epoch is cached.
    prepared_cache_funding: ?*@import("prepared_cache.zig").Funding = null,

    driver: CudaDriver,
    device: CUdevice,
    ctx: CUcontext,
    stream: CUstream,
    info: DeviceInfo,
    // Lazy NVDEC session shares this context. Its parser is request-scoped;
    // the decoder survives successful clips with compatible geometry.
    video_decoder_cache: ?*anyopaque = null,
    video_decoder_release: ?*const fn (*anyopaque) callconv(.c) void = null,
    video_cache_budget: @import("video_cache_budget.zig").CacheBudget = .{},
    // Borrowed ONLY through a synchronous checked decoder-close call. This
    // pure callback context grants no numerical authority and is cleared before
    // returning; no construction epoch/operation token enters persistent cache.
    video_callback_cleanup: ?struct {
        boundary: ?*const @import("../../execution/retirement_sink.zig").Epoch,
        outside_execution: bool,
    } = null,
    stats: RuntimeStats = .{},
    observation: std.atomic.Value(?*@import("graph_observation.zig").State) = .init(null),
    observation_enable_failed: std.atomic.Value(bool) = .init(false),
    device_allocations: @import("allocation_budget.zig").Budget = .{},
    debug_graph_capture_active: bool = false,
    debug_graph_capture_id: usize = 0,
    debug_graph_capture_param_trace_count: usize = 0,
    debug_graph_capture_tensor_trace_count: usize = 0,

    pub fn enableRuntimeObservation(self: *CudaContext) void {
        _ = self.device_allocations.enableObservation(@import("../../execution/allocation_registry.zig").metadataAllocator());
        self.enableRuntimeObservationWithAllocator(std.heap.page_allocator);
    }
    fn enableRuntimeObservationWithAllocator(self: *CudaContext, allocator: std.mem.Allocator) void {
        if (self.observation.load(.acquire) != null) return;
        const candidate = @import("graph_observation.zig").State.create(allocator) catch {
            self.observation_enable_failed.store(true, .release);
            return;
        };
        if (self.observation.cmpxchgStrong(null, candidate, .acq_rel, .acquire)) |_| candidate.deinit();
        self.observation_enable_failed.store(false, .release);
    }
    pub fn runtimeObservation(self: *const CudaContext) ?@import("../../execution/runtime_telemetry.zig").Cuda {
        if (self.observation.load(.acquire)) |state| return state.snapshot();
        return if (self.observation_enable_failed.load(.acquire)) .{ .state = .allocation_failed } else null;
    }
    fn graphObservationApi(self: *const CudaContext) @import("graph_observation.zig").Api {
        return .{ .get_nodes = self.driver.fns.cuGraphGetNodes, .get_type = self.driver.fns.cuGraphNodeGetType, .get_child = self.driver.fns.cuGraphChildGraphNodeGetGraph };
    }

    pub fn initDefault() driver_mod.Error!CudaContext {
        @import("host_retirement.zig").process.retry();
        var driver = try CudaDriver.open();
        errdefer driver.deinit();

        // A driver without a usable device may report that from cuInit,
        // before enumeration; treat it like a zero device count.
        const initialized = driver.fns.cuInit(0);
        if (initialized == driver_mod.CUDA_ERROR_NO_DEVICE) return error.NoCudaDevices;
        checkStep(&driver, "cuInit", initialized) catch |err| return err;

        var info = DeviceInfo{};
        checkStep(&driver, "cuDriverGetVersion", driver.fns.cuDriverGetVersion(&info.driver_version)) catch |err| return err;
        checkStep(&driver, "cuDeviceGetCount", driver.fns.cuDeviceGetCount(&info.device_count)) catch |err| return err;
        if (info.device_count <= 0) return error.NoCudaDevices;

        var device: CUdevice = 0;
        checkStep(&driver, "cuDeviceGet", driver.fns.cuDeviceGet(&device, 0)) catch |err| return err;
        info.selected_device = device;

        var name_buf: [256]u8 = @splat(0);
        checkStep(&driver, "cuDeviceGetName", driver.fns.cuDeviceGetName(&name_buf, name_buf.len, device)) catch |err| return err;
        info.name = name_buf;
        info.name_len = std.mem.indexOfScalar(u8, &info.name, 0) orelse info.name.len;

        checkStep(&driver, "cuDeviceComputeCapability", driver.fns.cuDeviceComputeCapability(&info.compute_major, &info.compute_minor, device)) catch |err| return err;
        info.multiprocessor_count = try queryMultiprocessorCount(&driver, device);
        info.l2_cache_bytes = queryL2CacheBytes(&driver, device);

        // Reject incompatible images before retaining a context or allocating
        // device storage. Do not confuse toolkit installation with driver API
        // capability, or impose the PTX compiler floor on bundled native code.
        _ = artifact.contract.admit(artifact.profile, info.driver_version, info.compute_major, info.compute_minor) catch |err| {
            if (err == error.CudaDriverTooOld) {
                const path = try artifact.contract.loadPath(artifact.profile, info.compute_major, info.compute_minor);
                const required = artifact.contract.requiredDriver(path);
                std.log.err("CUDA {s} on {s} (sm_{d}{d}) needs driver API {d}.{d} for {s} code; found {d}.{d}. Upgrade the NVIDIA driver{s}.", .{
                    artifact.mode,                                  info.nameSlice(),                                                                                       info.compute_major, info.compute_minor,
                    @divTrunc(required, 1000),                      @divTrunc(@mod(required, 1000), 10),                                                                    @tagName(path),     @divTrunc(info.driver_version, 1000),
                    @divTrunc(@mod(info.driver_version, 1000), 10), if (path == .ptx) "; use the fatbin build on supported GPUs to avoid PTX JIT" else " to R580 or newer",
                });
            } else {
                std.log.err("CUDA {s} artifact cannot run on {s} (sm_{d}{d}); use a matching fatbin or portable build on compute capability 7.5 or newer.", .{ artifact.mode, info.nameSlice(), info.compute_major, info.compute_minor });
            }
            return err;
        };

        var ctx: CUcontext = null;
        lockPrimaryLifecycle();
        defer primary_lifecycle_mutex.unlock();
        checkStep(&driver, "cuDevicePrimaryCtxRetain", driver.fns.cuDevicePrimaryCtxRetain(&ctx, device)) catch |err| return err;
        errdefer _ = driver.fns.cuDevicePrimaryCtxRelease(device);
        checkStep(&driver, "cuCtxSetCurrent", driver.fns.cuCtxSetCurrent(ctx)) catch |err| return err;
        allocation_ledger.process.retryRetired(@intFromPtr(ctx), 0, driver.fns.cuMemFree, driver.fns.cuDevicePrimaryCtxRelease);

        var stream: CUstream = null;
        checkStep(&driver, "cuStreamCreate", driver.fns.cuStreamCreate(&stream, 0)) catch |err| return err;
        errdefer _ = driver.fns.cuStreamDestroy(stream);

        var result = CudaContext{
            .driver = driver,
            .device = device,
            .ctx = ctx,
            .stream = stream,
            .info = info,
        };
        // New temporary contexts are not yet shared. Observe them before
        // constructor work can submit numerical commands in an active scope.
        if (@import("../../execution/allocation_registry.zig").enabled()) result.enableRuntimeObservation();
        return result;
    }

    /// Called under the session execution lock. Keep cache admission attached
    /// to its original controller until the physical decoder has been evicted.
    pub fn configureVideoAdmission(self: *CudaContext, admission: ?@import("video_cache_budget.zig").Admission) !void {
        if (!std.meta.eql(self.video_cache_budget.admission, admission)) {
            _ = try self.evictVideoDecoder();
            self.video_cache_budget.admission = admission;
        }
    }

    pub fn evictVideoDecoder(self: *CudaContext) !usize {
        const decoder = self.video_decoder_cache orelse return 0;
        try self.makeCurrent();
        try self.synchronize();
        const bytes = self.video_cache_budget.bytes;
        self.video_decoder_release.?(decoder);
        self.video_decoder_cache = null;
        return bytes;
    }

    /// Final ownership boundary for the primary context and driver library.
    /// Owners with post-GPU host cleanup may call releaseResources first, but
    /// must finish here rather than closing the driver library directly.
    pub fn deinit(self: *CudaContext) void {
        self.releaseResources();
        if (!allocation_ledger.process.retainDriverLibrary(self.device_allocations.owner_id, self.driver.lib))
            self.driver.deinit();
    }

    /// Leave driver entry points loaded for host-only cleanup after a lost
    /// context has relinquished all in-flight device references.
    pub fn releaseResources(self: *CudaContext) void {
        defer self.device_allocations.releaseObservation();
        if (self.observation.swap(null, .acq_rel)) |state| state.deinit();
        lockPrimaryLifecycle();
        defer primary_lifecycle_mutex.unlock();
        const primary = @intFromPtr(self.ctx);
        var drained = false;
        if (self.ctx != null) {
            if (self.driver.fns.cuCtxSetCurrent(self.ctx) == driver_mod.CUDA_SUCCESS)
                drained = self.stream == null or self.driver.fns.cuStreamSynchronize(self.stream) == driver_mod.CUDA_SUCCESS;
            allocation_ledger.process.retire(self.device_allocations.owner_id, drained);
            if (drained) allocation_ledger.process.retryRetired(primary, self.device_allocations.owner_id, self.driver.fns.cuMemFree, self.driver.fns.cuDevicePrimaryCtxRelease);
        }
        if (self.video_decoder_cache) |decoder| {
            self.video_decoder_release.?(decoder);
            self.video_decoder_cache = null;
        }
        if (self.stream != null) {
            _ = self.driver.fns.cuStreamDestroy(self.stream);
            self.stream = null;
        }
        if (self.ctx != null) {
            _ = self.driver.fns.cuCtxSetCurrent(null);
            // Failed allocations keep this exact primary lifetime alive even
            // after every external CUDA user releases its own reference.
            if (!allocation_ledger.process.retainPrimaryReference(self.device_allocations.owner_id, self.device)) {
                const released = self.driver.fns.cuDevicePrimaryCtxRelease(self.device);
                if (released == driver_mod.CUDA_SUCCESS) if (self.driver.fns.cuDevicePrimaryCtxGetState) |state| {
                    var flags: c_uint = 0;
                    var active: c_int = 1;
                    if (state(self.device, &flags, &active) == driver_mod.CUDA_SUCCESS and active == 0)
                        allocation_ledger.process.confirmedPrimaryTeardown(primary);
                };
            }
            self.ctx = null;
        }
    }

    pub fn makeCurrent(self: *CudaContext) driver_mod.Error!void {
        if (self.ctx == null) return error.InvalidCudaState;
        try self.driver.check(self.driver.fns.cuCtxSetCurrent(self.ctx));
    }

    /// Raw driver status preserves existing checked and silent cleanup paths.
    /// Counters observe explicit successful host wait APIs, not implicit waits
    /// inside a vendor operation/free or measured CPU blocking time.
    pub inline fn synchronizeStreamResult(self: *CudaContext, stream: CUstream) driver_mod.CUresult {
        const result = self.driver.fns.cuStreamSynchronize(stream);
        @import("../../execution/runtime_observation.zig").cudaHostWait(false, result == driver_mod.CUDA_SUCCESS);
        if (self.observation.load(.acquire)) |state| state.hostSynchronization(false, result);
        return result;
    }
    pub inline fn synchronizeEventResult(self: *CudaContext, event: CUevent) driver_mod.CUresult {
        const result = self.driver.fns.cuEventSynchronize(event);
        @import("../../execution/runtime_observation.zig").cudaHostWait(true, result == driver_mod.CUDA_SUCCESS);
        if (self.observation.load(.acquire)) |state| state.hostSynchronization(true, result);
        return result;
    }
    /// A GPU dependency is distinct from a host wait. Owned-stream recording
    /// is separate; another stream's capture state is deliberately unknown.
    pub inline fn waitStreamEventResult(self: *CudaContext, stream: CUstream, event: CUevent, flags: c_uint) driver_mod.CUresult {
        const result = self.driver.fns.cuStreamWaitEvent(stream, event, flags);
        if (self.observation.load(.acquire)) |state| state.streamDependency(stream == self.stream, self.debug_graph_capture_active, result);
        return result;
    }

    pub fn synchronize(self: *CudaContext) driver_mod.Error!void {
        try self.makeCurrent();
        try self.driver.check(self.synchronizeStreamResult(self.stream));
        self.stats.stream_syncs += 1;
    }

    pub fn memoryInfo(self: *CudaContext) driver_mod.Error!DeviceMemoryInfo {
        try self.makeCurrent();
        var free_bytes: usize = 0;
        var total_bytes: usize = 0;
        try self.driver.check(self.driver.fns.cuMemGetInfo(&free_bytes, &total_bytes));
        if (total_bytes == 0 or free_bytes > total_bytes) return error.InvalidCudaState;
        return .{ .free_bytes = free_bytes, .total_bytes = total_bytes };
    }

    pub fn createStreamEvent(self: *CudaContext) driver_mod.Error!CUevent {
        try self.makeCurrent();
        var event: CUevent = null;
        try self.driver.check(self.driver.fns.cuEventCreate(&event, driver_mod.CU_EVENT_DISABLE_TIMING));
        if (event == null) return error.InvalidCudaState;
        return event;
    }

    pub fn recordEvent(self: *CudaContext, event: CUevent) driver_mod.Error!void {
        if (event == null) return error.InvalidCudaState;
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuEventRecord(event, self.stream));
    }

    pub fn waitEvent(self: *CudaContext, event: CUevent) driver_mod.Error!void {
        if (event == null) return error.InvalidCudaState;
        try self.makeCurrent();
        try self.driver.check(self.waitStreamEventResult(self.stream, event, 0));
    }

    pub fn beginStreamCapture(self: *CudaContext, mode: driver_mod.CUstreamCaptureMode) driver_mod.Error!void {
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuStreamBeginCapture(self.stream, mode));
        self.debug_graph_capture_active = true;
        self.debug_graph_capture_id += 1;
        self.debug_graph_capture_param_trace_count = 0;
        self.debug_graph_capture_tensor_trace_count = 0;
    }

    pub fn endStreamCapture(self: *CudaContext) driver_mod.Error!CUgraph {
        try self.makeCurrent();
        var graph: CUgraph = null;
        self.driver.check(self.driver.fns.cuStreamEndCapture(self.stream, &graph)) catch |err| {
            self.debug_graph_capture_active = false;
            return err;
        };
        self.debug_graph_capture_active = false;
        if (graph == null) return error.InvalidCudaState;
        return graph;
    }

    pub fn instantiateGraph(self: *CudaContext, graph: CUgraph) driver_mod.Error!CUgraphExec {
        try self.makeCurrent();
        var exec: CUgraphExec = null;
        if (self.driver.fns.cuGraphInstantiateWithParams) |instantiate_with_params| {
            var params = driver_mod.CUDA_GRAPH_INSTANTIATE_PARAMS{};
            const result = instantiate_with_params(&exec, graph, &params);
            if (result != driver_mod.CUDA_SUCCESS or params.result_out != driver_mod.CUDA_GRAPH_INSTANTIATE_SUCCESS) {
                std.log.warn("cuda_graph_capture_probe: instantiate_with_params_failed cuda={s} result={s} err_node=0x{x}", .{
                    self.driver.errorName(result),
                    graphInstantiateResultName(params.result_out),
                    @intFromPtr(params.hErrNode_out),
                });
                try self.driver.check(result);
                return error.CudaDriverError;
            }
        } else {
            try self.driver.check(self.driver.fns.cuGraphInstantiate(&exec, graph, 0));
        }
        if (exec == null) return error.InvalidCudaState;
        if (self.observation.load(.acquire)) |state| state.register(self.graphObservationApi(), graph, exec);
        return exec;
    }

    pub fn updateGraphExec(self: *CudaContext, exec: CUgraphExec, graph: CUgraph) driver_mod.Error!GraphExecUpdateOutcome {
        const update_fn = self.driver.fns.cuGraphExecUpdate orelse return error.CudaSymbolMissing;
        try self.makeCurrent();
        var outcome = GraphExecUpdateOutcome{ .cuda_result = driver_mod.CUDA_SUCCESS };
        var result_info = driver_mod.CUgraphExecUpdateResultInfo{};
        outcome.cuda_result = update_fn(exec, graph, &result_info);
        outcome.update_result = result_info.result;
        outcome.error_node = result_info.errorNode;
        outcome.error_from_node = result_info.errorFromNode;
        if (outcome.success()) if (self.observation.load(.acquire)) |state| {
            state.register(self.graphObservationApi(), graph, exec);
        };
        return outcome;
    }

    pub fn launchGraph(self: *CudaContext, exec: CUgraphExec) driver_mod.Error!void {
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuGraphLaunch(exec, self.stream));
        // Preserve legacy API-event counters without calling this an eager kernel.
        self.stats.kernel_launches += 1;
        self.stats.graph_submissions += 1;
        if (self.observation.load(.acquire)) |state| state.graphCall(exec, self.debug_graph_capture_active);
    }

    /// Return the driver's authoritative stream-capture state when the
    /// installed CUDA driver exposes it. The local flag remains the fallback
    /// for older drivers and for unit-test contexts. Treat an invalidated
    /// capture as active: descriptor creation, event timing, and other
    /// capture-unsafe first-use work must still be rejected on that stream.
    pub fn streamCaptureActive(self: *CudaContext) driver_mod.Error!bool {
        const query = self.driver.fns.cuStreamIsCapturing orelse
            return self.debug_graph_capture_active;
        try self.makeCurrent();
        var status: driver_mod.CUstreamCaptureStatus = driver_mod.CU_STREAM_CAPTURE_STATUS_NONE;
        try self.driver.check(query(self.stream, &status));
        return status != driver_mod.CU_STREAM_CAPTURE_STATUS_NONE;
    }

    /// Create a timing event pair without recording either event. Used by the
    /// pooled, non-blocking profiler so the two `cuEventCreate` calls happen once
    /// per pool slot rather than once per profiled op.
    pub fn createProfileEventPair(self: *CudaContext) driver_mod.Error!ProfileEventPair {
        try self.makeCurrent();
        var pair = ProfileEventPair{};
        errdefer self.destroyProfileEventPair(pair);
        try self.driver.check(self.driver.fns.cuEventCreate(&pair.start, driver_mod.CU_EVENT_DEFAULT));
        try self.driver.check(self.driver.fns.cuEventCreate(&pair.end, driver_mod.CU_EVENT_DEFAULT));
        return pair;
    }

    /// Record the start event on the compute stream. Returns immediately (async).
    pub fn recordProfileStart(self: *CudaContext, pair: ProfileEventPair) driver_mod.Error!void {
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuEventRecord(pair.start, self.stream));
    }

    /// Record the end event on the compute stream. Returns immediately (async):
    /// unlike `endProfileEventPairUs` this performs NO host synchronization, so a
    /// caller timing many ops can defer a single sync until it drains the batch.
    pub fn recordProfileEnd(self: *CudaContext, pair: ProfileEventPair) driver_mod.Error!void {
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuEventRecord(pair.end, self.stream));
    }

    /// Read the elapsed time between an already-recorded, already-completed event
    /// pair. The caller MUST have synchronized (e.g. one `cuStreamSynchronize`
    /// covering the whole batch) so both events have fired; this neither
    /// synchronizes nor destroys the events (the pool reuses them).
    pub fn readProfileEventPairUs(self: *CudaContext, pair: ProfileEventPair) driver_mod.Error!u64 {
        var elapsed_ms: f32 = 0;
        try self.driver.check(self.driver.fns.cuEventElapsedTime(&elapsed_ms, pair.start, pair.end));
        if (elapsed_ms <= 0) return 0;
        return @intFromFloat(@as(f64, elapsed_ms) * 1000.0);
    }

    pub fn beginProfileEventPair(self: *CudaContext) driver_mod.Error!ProfileEventPair {
        const pair = try self.createProfileEventPair();
        errdefer self.destroyProfileEventPair(pair);
        try self.recordProfileStart(pair);
        return pair;
    }

    pub fn endProfileEventPairUs(self: *CudaContext, pair: ProfileEventPair) driver_mod.Error!u64 {
        defer self.destroyProfileEventPair(pair);
        try self.recordProfileEnd(pair);
        try self.driver.check(self.synchronizeEventResult(pair.end));
        return self.readProfileEventPairUs(pair);
    }

    /// Retained-cache payload owners keep failed handles/quota. Observation
    /// retires only after the actual SDK destruction succeeds.
    pub fn destroyGraphChecked(self: *CudaContext, graph: *CUgraph) !void {
        const value = graph.*;
        if (value == null) return;
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuGraphDestroy(value));
        graph.* = null;
    }

    pub fn destroyGraphExecChecked(self: *CudaContext, exec: *CUgraphExec) !void {
        const value = exec.*;
        if (value == null) return;
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuGraphExecDestroy(value));
        if (self.observation.load(.acquire)) |state| state.retire(value);
        exec.* = null;
    }
    pub fn destroyEventChecked(self: *CudaContext, event: *CUevent) !void {
        const value = event.*;
        if (value == null) return;
        try self.makeCurrent();
        try self.driver.check(self.driver.fns.cuEventDestroy(value));
        event.* = null;
    }

    pub fn destroyGraphExec(self: *CudaContext, exec: CUgraphExec) void {
        if (exec == null) return;
        self.makeCurrent() catch {};
        if (self.observation.load(.acquire)) |state| state.retire(exec);
        _ = self.driver.fns.cuGraphExecDestroy(exec);
    }

    pub fn destroyGraph(self: *CudaContext, graph: CUgraph) void {
        if (graph == null) return;
        self.makeCurrent() catch {};
        _ = self.driver.fns.cuGraphDestroy(graph);
    }

    pub fn destroyProfileEventPair(self: *CudaContext, pair: ProfileEventPair) void {
        if (pair.start != null) {
            _ = self.driver.fns.cuEventDestroy(pair.start);
        }
        if (pair.end != null) {
            _ = self.driver.fns.cuEventDestroy(pair.end);
        }
    }

    pub fn destroyEvent(self: *CudaContext, event: CUevent) void {
        if (event == null) return;
        self.makeCurrent() catch {};
        _ = self.driver.fns.cuEventDestroy(event);
    }

    /// Canonical project-owned driver submission. Preserve exact config and
    /// stream and observe only after the original driver.check succeeds.
    pub inline fn launchKernel(self: *CudaContext, function: driver_mod.CUfunction, gx: c_uint, gy: c_uint, gz: c_uint, bx: c_uint, by: c_uint, bz: c_uint, shared_bytes: c_uint, stream: CUstream, params: ?[*]?*anyopaque, extra: ?[*]?*anyopaque) driver_mod.Error!void {
        try self.driver.check(self.driver.fns.cuLaunchKernel(function, gx, gy, gz, bx, by, bz, shared_bytes, stream, params, extra));
        self.noteObservedKernel(stream);
        @import("../../execution/runtime_observation.zig").cudaKernel(@intFromPtr(self), @intFromPtr(function), @intFromPtr(stream), false, .{ gx, gy, gz }, .{ bx, by, bz }, shared_bytes, self.debug_graph_capture_active, stream != self.stream);
    }
    pub inline fn launchCooperativeKernel(self: *CudaContext, launch: anytype, function: driver_mod.CUfunction, gx: c_uint, gy: c_uint, gz: c_uint, bx: c_uint, by: c_uint, bz: c_uint, shared_bytes: c_uint, stream: CUstream, params: ?[*]?*anyopaque) driver_mod.Error!void {
        try self.driver.check(launch(function, gx, gy, gz, bx, by, bz, shared_bytes, stream, params));
        self.noteObservedKernel(stream);
        @import("../../execution/runtime_observation.zig").cudaKernel(@intFromPtr(self), @intFromPtr(function), @intFromPtr(stream), true, .{ gx, gy, gz }, .{ bx, by, bz }, shared_bytes, self.debug_graph_capture_active, stream != self.stream);
    }
    inline fn noteObservedKernel(self: *CudaContext, stream: CUstream) void {
        if (self.observation.load(.acquire)) |state| {
            if (stream == self.stream) state.kernelCall(self.debug_graph_capture_active) else state.foreignKernelCall();
        }
    }

    pub fn noteKernelLaunch(self: *CudaContext) void {
        self.stats.kernel_launches += 1;
    }
};

// Query the actual cold property before retaining a primary context. A default
// or fabricated DeviceInfo never supplies device capacity authority.
fn queryMultiprocessorCount(driver: *const CudaDriver, device: CUdevice) driver_mod.Error!i32 {
    const attribute = driver.fns.cuDeviceGetAttribute orelse return error.CudaSymbolMissing;
    var count: c_int = 0;
    try checkStep(driver, "cuDeviceGetAttribute(MULTIPROCESSOR_COUNT)", attribute(&count, 16, device));
    if (count <= 0) return error.InvalidCudaState;
    return count;
}

fn queryL2CacheBytes(driver: *const CudaDriver, device: CUdevice) usize {
    const attribute = driver.fns.cuDeviceGetAttribute orelse return 0;
    var bytes: c_int = 0;
    // CU_DEVICE_ATTRIBUTE_L2_CACHE_SIZE
    if (attribute(&bytes, 38, device) != driver_mod.CUDA_SUCCESS or bytes <= 0) return 0;
    return @intCast(bytes);
}

fn checkStep(driver: *const CudaDriver, step: []const u8, result: driver_mod.CUresult) driver_mod.Error!void {
    if (result != driver_mod.CUDA_SUCCESS) {
        std.log.err("CUDA context init failed at {s}: {s} ({s})", .{ step, driver.errorName(result), driver.errorString(result) });
        return error.CudaDriverError;
    }
}

pub fn probeDefault() driver_mod.Error!DeviceInfo {
    var ctx = try CudaContext.initDefault();
    defer ctx.deinit();
    return ctx.info;
}
test "CUDA explicit wait helpers preserve arguments statuses and host dependency recording scopes" {
    const Fake = struct {
        threadlocal var result: driver_mod.CUresult = driver_mod.CUDA_SUCCESS;
        threadlocal var expected_stream: CUstream = null;
        threadlocal var expected_event: CUevent = null;
        threadlocal var expected_flags: c_uint = 0;
        fn stream(value: CUstream) callconv(.c) driver_mod.CUresult {
            std.debug.assert(value == expected_stream);
            return result;
        }
        fn event(value: CUevent) callconv(.c) driver_mod.CUresult {
            std.debug.assert(value == expected_event);
            return result;
        }
        fn depend(value: CUstream, completion: CUevent, flags: c_uint) callconv(.c) driver_mod.CUresult {
            std.debug.assert(value == expected_stream and completion == expected_event and flags == expected_flags);
            return result;
        }
    };
    const state = try @import("graph_observation.zig").State.create(std.testing.allocator);
    defer state.deinit();
    var context: CudaContext = undefined;
    context.observation.store(null, .release);
    context.observation_enable_failed.store(false, .release);
    context.driver = undefined;
    context.driver.fns.cuStreamSynchronize = Fake.stream;
    context.driver.fns.cuEventSynchronize = Fake.event;
    context.driver.fns.cuStreamWaitEvent = Fake.depend;
    context.observation.store(state, .release);
    context.stream = @ptrFromInt(1);
    context.debug_graph_capture_active = false;
    context.stats = .{};
    Fake.result = driver_mod.CUDA_SUCCESS;
    Fake.expected_stream = context.stream;
    Fake.expected_event = @ptrFromInt(2);
    Fake.expected_flags = 7;
    var invocation = @import("../../execution/runtime_observation.zig").Scope.init();
    defer invocation.deinit();
    try std.testing.expectEqual(driver_mod.CUDA_SUCCESS, context.synchronizeStreamResult(context.stream));
    try std.testing.expectEqual(driver_mod.CUDA_SUCCESS, context.synchronizeEventResult(Fake.expected_event));
    try std.testing.expectEqual(driver_mod.CUDA_SUCCESS, context.waitStreamEventResult(context.stream, Fake.expected_event, 7));
    context.debug_graph_capture_active = true;
    try std.testing.expectEqual(driver_mod.CUDA_SUCCESS, context.waitStreamEventResult(context.stream, Fake.expected_event, 7));
    Fake.expected_stream = @ptrFromInt(3);
    try std.testing.expectEqual(driver_mod.CUDA_SUCCESS, context.waitStreamEventResult(Fake.expected_stream, Fake.expected_event, 7));
    Fake.result = 1;
    try std.testing.expectEqual(@as(driver_mod.CUresult, 1), context.synchronizeEventResult(Fake.expected_event));
    try std.testing.expectEqual(@as(driver_mod.CUresult, 1), context.waitStreamEventResult(Fake.expected_stream, Fake.expected_event, 7));
    if (comptime @import("build_options").enable_cuda) {
        const waits = invocation.snapshot().cuda_host_waits.?;
        try std.testing.expectEqual(@as(u64, 1), waits.stream);
        try std.testing.expectEqual(@as(u64, 1), waits.event);
        try std.testing.expectEqual(@as(u64, 1), waits.failed);
    }
    const counters = state.snapshot().counters.?;
    try std.testing.expectEqual(@as(u64, 1), counters.host_stream_synchronizations);
    try std.testing.expectEqual(@as(u64, 1), counters.host_event_synchronizations);
    try std.testing.expectEqual(@as(u64, 1), counters.failed_host_synchronizations);
    try std.testing.expectEqual(@as(u64, 1), counters.gpu_stream_dependencies);
    try std.testing.expectEqual(@as(u64, 1), counters.capture_recording_stream_wait_events);
    try std.testing.expectEqual(@as(u64, 1), counters.foreign_stream_wait_event_calls);
    try std.testing.expectEqual(@as(u64, 1), counters.failed_gpu_stream_dependencies);
    try std.testing.expectEqual(@as(usize, 0), context.stats.stream_syncs);
    // The optional observer does not alter a silent cleanup caller's driver
    // status handling, even when no observation owner has been installed.
    context.observation.store(null, .release);
    try std.testing.expectEqual(@as(driver_mod.CUresult, 1), context.synchronizeStreamResult(Fake.expected_stream));
}

test "CUDA observation cold installation publishes one complete state and retires racing candidates" {
    const BarrierAllocator = struct {
        arrivals: std.atomic.Value(usize) = .init(0),
        frees: std.atomic.Value(usize) = .init(0),
        fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const result = std.heap.page_allocator.rawAlloc(len, alignment, ret_addr) orelse return null;
            _ = self.arrivals.fetchAdd(1, .acq_rel);
            while (self.arrivals.load(.acquire) < 2) std.atomic.spinLoopHint();
            return result;
        }
        fn free(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.frees.fetchAdd(1, .monotonic);
            std.heap.page_allocator.rawFree(bytes, alignment, ret_addr);
        }
        fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = std.mem.Allocator.noResize, .remap = std.mem.Allocator.noRemap, .free = free } };
        }
    };
    const Worker = struct {
        fn run(context: *CudaContext, allocator: std.mem.Allocator) void {
            context.enableRuntimeObservationWithAllocator(allocator);
        }
    };
    var allocator = BarrierAllocator{};
    var context: CudaContext = undefined;
    context.device_allocations = .{};
    defer context.device_allocations.releaseObservation();
    context.observation = .init(null);
    context.observation_enable_failed = .init(false);
    defer if (context.observation.swap(null, .acq_rel)) |state| state.deinit();
    var future = try std.testing.io.concurrent(Worker.run, .{ &context, allocator.allocator() });
    defer future.await(std.testing.io);
    Worker.run(&context, allocator.allocator());
    future.await(std.testing.io);
    const installed = context.observation.load(.acquire) orelse return error.MissingObservationState;
    try std.testing.expectEqual(@as(usize, 2), allocator.arrivals.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 1), allocator.frees.load(.monotonic));
    context.enableRuntimeObservation();
    try std.testing.expect(context.observation.load(.acquire) == installed);
    try std.testing.expect(context.runtimeObservation().?.counters != null);
    context.observation.store(null, .release);
    installed.deinit();
    try std.testing.expectEqual(@as(usize, 2), allocator.frees.load(.monotonic));
}

test "CUDA cold multiprocessor query rejects missing and malformed properties before context ownership" {
    const Fake = struct {
        threadlocal var count: c_int = 0;
        threadlocal var calls: usize = 0;
        fn attribute(value: *c_int, kind: c_int, device: CUdevice) callconv(.c) driver_mod.CUresult {
            std.debug.assert(kind == 16 and device == 7);
            calls += 1;
            value.* = count;
            return driver_mod.CUDA_SUCCESS;
        }
    };
    // Only the queried field is initialized: no context, allocation, or opaque
    // driver operation may be touched by these cold property controls.
    var driver: CudaDriver = undefined;
    driver.fns.cuDeviceGetAttribute = null;
    Fake.calls = 0;
    try std.testing.expectError(error.CudaSymbolMissing, queryMultiprocessorCount(&driver, 7));
    try std.testing.expectEqual(@as(usize, 0), Fake.calls);
    driver.fns.cuDeviceGetAttribute = Fake.attribute;
    for ([_]c_int{ 0, -1 }) |invalid| {
        Fake.count = invalid;
        try std.testing.expectError(error.InvalidCudaState, queryMultiprocessorCount(&driver, 7));
    }
    Fake.count = 17; // Explicit simulated property, never an actual GPU witness.
    try std.testing.expectEqual(@as(i32, 17), try queryMultiprocessorCount(&driver, 7));
    try std.testing.expectEqual(@as(usize, 3), Fake.calls);
    try std.testing.expectEqual(@as(i32, 0), (DeviceInfo{}).multiprocessor_count);
}
