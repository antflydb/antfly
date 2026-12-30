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
const builtin = @import("builtin");
const build_options = @import("build_options");
const manifest_mod = @import("../models/manifest.zig");
const c_file = @import("../util/c_file.zig");
const kernel_jit_mod = @import("../graph/kernel_jit.zig");
const backend_contracts = @import("../graph/backend_contracts.zig");
const graph_runtime_mod = @import("../execution/graph_runtime.zig");
const execution_control = @import("../execution_control.zig");
const Interruption = execution_control.Interruption;

pub const Session = @import("session.zig").Session;
pub const Tensor = @import("tensor.zig").Tensor;
pub const TensorInfo = @import("tensor.zig").TensorInfo;
pub const DType = @import("tensor.zig").DType;
pub const native = @import("native.zig");
pub const activations = @import("activations.zig");

pub const session_pool = @import("session_pool.zig");
pub const SessionPool = session_pool.SessionPool;

pub const imported_onnx_session = @import("imported_onnx_session.zig");
pub const metal_kv_storage = if (build_options.enable_metal) @import("metal_kv_storage.zig") else struct {};

pub const ModelSource = @import("../models/model_source.zig").ModelSource;

const session_factory = @import("../architectures/session_factory.zig");

pub const BackendType = enum {
    native,
    metal,
    cuda,
    pjrt,
    wasm,

    pub fn parse(value: []const u8) ?BackendType {
        if (std.mem.eql(u8, value, "native")) return .native;
        if (std.mem.eql(u8, value, "metal")) return .metal;
        if (std.mem.eql(u8, value, "cuda")) return .cuda;
        if (std.mem.eql(u8, value, "xla") or std.mem.eql(u8, value, "pjrt")) return .pjrt;
        if (std.mem.eql(u8, value, "wasm") or std.mem.eql(u8, value, "webgpu")) return .wasm;
        return null;
    }

    pub fn parseOptional(value: ?[]const u8) !?BackendType {
        const raw = value orelse return null;
        if (std.mem.eql(u8, raw, "auto")) return null;
        return parse(raw) orelse error.InvalidArguments;
    }

    pub fn available(self: BackendType) bool {
        return switch (self) {
            .native => build_options.enable_native,
            .metal => build_options.enable_metal,
            .cuda => build_options.enable_cuda,
            .pjrt => build_options.enable_pjrt,
            .wasm => build_options.enable_wasm,
        };
    }

    pub fn priority(self: BackendType) u8 {
        return switch (self) {
            .metal => 15,
            .cuda => 25,
            .pjrt => 35,
            .wasm => 50,
            .native => 100,
        };
    }

    pub fn usesGpuHostedSession(self: BackendType) bool {
        return switch (self) {
            .metal, .cuda => true,
            else => false,
        };
    }

    pub fn supportsKernelJitSession(self: BackendType) bool {
        return switch (self) {
            .metal, .cuda => true,
            else => false,
        };
    }

    pub fn supportsA4bSession(self: BackendType) bool {
        return self == .metal or self == .cuda;
    }

    /// Strongest cancellation mechanism available once execution has crossed
    /// into the backend. GPU driver and PJRT calls have no portable per-call
    /// abort primitive. A supervised worker can enforce hard deadlines; embedded
    /// runtimes explicitly accept waiting for these calls to return.
    pub fn executionInterruption(self: BackendType) Interruption {
        return switch (self) {
            .native, .wasm => .cooperative,
            .metal, .cuda, .pjrt => .uninterruptible,
        };
    }

    /// Model/session constructors may enter a device driver or native runtime
    /// which cannot observe cooperative cancellation.
    pub fn loadInterruption(self: BackendType) Interruption {
        return switch (self) {
            .native, .wasm => .cooperative,
            .metal, .cuda, .pjrt => .uninterruptible,
        };
    }

    /// Whether SessionManager.loadModel can create a Session directly for this backend.
    pub fn supportsDirectSessionLoad(self: BackendType) bool {
        return switch (self) {
            .native, .metal, .cuda, .wasm, .pjrt => true,
        };
    }
};

const memory_policy = @import("../runtime/tier/memory.zig");
var cuda_memory_bytes = std.atomic.Value(usize).init(0);
var cuda_unified_memory = std.atomic.Value(bool).init(false);

pub fn cudaDeviceMemoryBytes(backend: BackendType) usize {
    if (!build_options.enable_cuda) return 0;
    if (backend != .cuda) return 0;
    const cached = cuda_memory_bytes.load(.acquire);
    if (cached != 0) return cached;
    var driver = @import("../ops/cuda/driver.zig").CudaDriver.open() catch return 0;
    defer driver.deinit();
    const capacity = driver.defaultDeviceMemory() catch return 0;
    const bytes = capacity.total_bytes;
    cuda_unified_memory.store(capacity.unified, .release);
    cuda_memory_bytes.store(bytes, .release);
    std.log.info("CUDA admission device capacity_bytes={d} unified={}", .{ bytes, capacity.unified });
    return bytes;
}

pub fn cudaUsesUnifiedMemory() bool {
    return cuda_memory_bytes.load(.acquire) != 0 and cuda_unified_memory.load(.acquire);
}

pub fn defaultMemoryLimits(backend: BackendType, process_limit: usize) memory_policy.Limits {
    const class: memory_policy.BackendClass = if (backend.usesGpuHostedSession()) .gpu else .cpu;
    const defaults = memory_policy.defaultLimitsForBackendWithProcessLimit(class, process_limit);
    const bytes = cudaDeviceMemoryBytes(backend);
    var limits = memory_policy.limitsForDiscreteDevice(defaults, bytes, process_limit);
    if (bytes != 0 and cuda_unified_memory.load(.acquire))
        limits = memory_policy.unifiedPoolLimits(memory_policy.clampUnifiedDeviceLimits(limits, limits.host_limit_bytes));
    return limits;
}

pub fn clampPhysicalMemoryLimits(backend: BackendType, limits: memory_policy.Limits, process_limit: usize) memory_policy.Limits {
    const bytes = cudaDeviceMemoryBytes(backend);
    var out = memory_policy.clampDiscreteDeviceLimits(limits, bytes, process_limit);
    if (bytes != 0 and cuda_unified_memory.load(.acquire))
        out = memory_policy.clampUnifiedDeviceLimits(out, memory_policy.defaultSharedAdmissionLimitsWithProcessLimit(process_limit).host_limit_bytes);
    return out;
}

/// Explicit provenance travels with serving/private child load policy; a
/// populated numeric limit alone must never opt into operator-envelope sizing.
pub fn clampPhysicalMemoryLimitsWithProcessPolicy(backend: BackendType, limits: memory_policy.Limits, process_limit: usize, provenance: memory_policy.ProcessMemoryLimitProvenance) memory_policy.Limits {
    const bytes = cudaDeviceMemoryBytes(backend);
    var out = memory_policy.clampDiscreteDeviceLimitsWithProcessPolicy(limits, bytes, process_limit, provenance);
    if (bytes != 0 and cuda_unified_memory.load(.acquire))
        out = memory_policy.clampUnifiedDeviceLimits(out, memory_policy.defaultSharedAdmissionLimitsWithProcessPolicy(process_limit, provenance).host_limit_bytes);
    return out;
}

/// The backend that determines a session's resource domain and interruption
/// policy.
pub const BackendRuntime = struct {
    deployment: backend_contracts.CudaDeployment = .{},
    backend: BackendType,
    pjrt_memory_policy: ?session_factory.PjrtSessionOptions.MemoryPolicy = null,

    pub fn hasUninterruptibleCalls(self: BackendRuntime) bool {
        return self.loadInterruption() == .uninterruptible or
            self.executionInterruption() == .uninterruptible;
    }

    /// Placement must cover backends selected lazily after server startup.
    pub fn availableHasUninterruptibleCalls() bool {
        inline for (std.meta.tags(BackendType)) |backend| {
            if (backend.available() and (BackendRuntime{ .backend = backend }).hasUninterruptibleCalls()) return true;
        }
        return false;
    }

    pub fn usesGpuHostedSession(self: BackendRuntime) bool {
        if (self.backend == .pjrt) return if (self.pjrt_memory_policy) |policy| policy == .cuda else false;
        return self.backend.usesGpuHostedSession();
    }

    pub fn memoryLimits(self: BackendRuntime, process_limit: usize) memory_policy.Limits {
        if (self.backend == .pjrt) if (self.pjrt_memory_policy) |policy| if (policy == .cuda) {
            const defaults = memory_policy.defaultLimitsForBackendWithProcessLimit(.gpu, process_limit);
            var limits = memory_policy.limitsForDiscreteDevice(defaults, policy.cuda.device_bytes, process_limit);
            if (policy.cuda.unified_memory) limits = memory_policy.unifiedPoolLimits(memory_policy.clampUnifiedDeviceLimits(limits, limits.host_limit_bytes));
            return limits;
        };
        return defaultMemoryLimits(self.backend, process_limit);
    }

    pub fn clampMemoryLimits(self: BackendRuntime, limits: memory_policy.Limits, process_limit: usize, provenance: memory_policy.ProcessMemoryLimitProvenance) memory_policy.Limits {
        if (self.backend == .pjrt) if (self.pjrt_memory_policy) |policy| if (policy == .cuda) {
            var result = memory_policy.clampDiscreteDeviceLimitsWithProcessPolicy(limits, policy.cuda.device_bytes, process_limit, provenance);
            if (policy.cuda.unified_memory) result = memory_policy.clampUnifiedDeviceLimits(result, memory_policy.defaultSharedAdmissionLimitsWithProcessPolicy(process_limit, provenance).host_limit_bytes);
            return result;
        };
        return clampPhysicalMemoryLimitsWithProcessPolicy(self.backend, limits, process_limit, provenance);
    }

    pub fn executionInterruption(self: BackendRuntime) Interruption {
        return self.backend.executionInterruption();
    }

    pub fn loadInterruption(self: BackendRuntime) Interruption {
        return self.backend.loadInterruption();
    }
};

test "backend runtime process placement covers loading and execution" {
    try std.testing.expect(!(BackendRuntime{ .backend = .native }).hasUninterruptibleCalls());
    try std.testing.expect(!(BackendRuntime{ .backend = .wasm }).hasUninterruptibleCalls());
    inline for (.{ BackendType.metal, BackendType.cuda, BackendType.pjrt }) |backend|
        try std.testing.expect((BackendRuntime{ .backend = backend }).hasUninterruptibleCalls());
}

test "backend interruption policy isolates unabortable driver calls" {
    try std.testing.expectEqual(Interruption.cooperative, BackendType.native.executionInterruption());
    try std.testing.expectEqual(Interruption.uninterruptible, BackendType.metal.executionInterruption());
    try std.testing.expectEqual(Interruption.uninterruptible, BackendType.cuda.executionInterruption());
    try std.testing.expectEqual(Interruption.uninterruptible, BackendType.pjrt.executionInterruption());
}

test "backend load policy isolates native runtime construction" {
    try std.testing.expectEqual(Interruption.cooperative, BackendType.native.loadInterruption());
    try std.testing.expectEqual(Interruption.uninterruptible, BackendType.metal.loadInterruption());
    try std.testing.expectEqual(Interruption.uninterruptible, BackendType.cuda.loadInterruption());
}

test "embedded session policy fails before selecting an uninterruptible backend" {
    if (!BackendType.metal.available()) return error.SkipZigTest;
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = .metal;
    manager.required_backend_invalid = false;
    manager.process_termination_available = false;
    try std.testing.expectError(
        error.ProcessIsolationRequired,
        manager.validateRequiredBackendPolicy(),
    );
}

const backend_order_capacity = std.meta.fieldNames(BackendType).len;
pub const BackendOrderBuffer = [backend_order_capacity]BackendType;

const RequiredBackendConfig = struct {
    backend: ?BackendType = null,
    invalid: bool = false,
};

/// SessionManager selects the best available backend and creates sessions.
pub const SessionManager = struct {
    allocator: std.mem.Allocator,
    execution_diagnostics: @import("../execution/diagnostic_policy.zig").Policy = .{},
    preferred_backends: []const BackendType,
    required_backend: ?BackendType = null,
    required_backend_invalid: bool = false,
    graph_runtime_strategy: ?graph_runtime_mod.Strategy = null,
    /// Provider allocator quantities are fixed at load, independently of format.
    pjrt_memory_policy: ?session_factory.PjrtSessionOptions.MemoryPolicy = null,
    pjrt_precision: @import("../execution/precision.zig").Policy = .f32,
    pjrt_gemm: @import("../execution/precision.zig").Gemm = .provider_default,
    kernel_jit: kernel_jit_mod.Config = .{},
    kernel_jit_load_context: kernel_jit_mod.LoadContext = .dynamic,
    /// Construction-only move slot. CUDA consumes the independent pinned-host
    /// lease before upload; sessions never retain a pointer to this stack slot.
    cuda_load_options: session_factory.CudaLoadOptions = .{},
    /// A target-only CLI session can omit the optional Inkling assistant.
    /// Shared sessions keep the assistant available for later MTP requests.
    load_inkling2_draft: bool = true,
    /// Load-time A4B policy. It is copied into the created session and is
    /// never consulted as mutable process-global state during inference.
    a4b_inference_request: ?backend_contracts.A4bInferenceRequest = null,
    gliner_cuda_precision: ?session_factory.GlinerCudaPrecision = null,
    /// Borrowed only by the synchronous construction call; copied manager
    /// values keep concurrent loads' cancellation contracts independent.
    model_load_control: ?execution_control.InferenceExecutionControl = null,
    /// Per-manager qualification override, absent from production builds.
    test_allow_unqualified_gliner_cuda_precision: if (builtin.is_test) bool else void = if (builtin.is_test) false else {},
    /// Optional Io runtime threaded into compute backends so parallel GEMM
    /// dispatch goes through the caller's thread pool (linalg.sgemm*Io).
    /// Null means backends use the process-wide futex pool inside lib/linalg.
    io: ?std.Io = null,
    /// True for disposable CLI tools and supervised inference workers. An
    /// embedded runtime keeps this false and explicitly accepts in-process
    /// native calls through its local native_call_policy.
    process_termination_available: bool = true,
    native_call_policy: execution_control.NativeCallPolicy = .require_supervision,

    /// Backends whose execution can only be stopped by killing the process run
    /// in a supervised worker, or in-process when the host accepted that they
    /// cannot be interrupted (see `native_call_policy`).
    pub fn uninterruptibleBackendsAllowed(self: *const SessionManager) bool {
        return self.process_termination_available or self.native_call_policy == .in_process;
    }

    pub fn init(allocator: std.mem.Allocator) SessionManager {
        const required = requiredBackendFromEnv();
        return .{
            .allocator = allocator,
            .preferred_backends = configuredPreferredBackends(),
            .cuda_load_options = .{ .deployment = cudaDeploymentFromEnvironment() },
            .execution_diagnostics = @import("../execution/diagnostic_policy.zig").Policy.fromEnvironment(),
            .required_backend = required.backend,
            .required_backend_invalid = required.invalid,
        };
    }

    pub fn initWithIo(allocator: std.mem.Allocator, io: std.Io) SessionManager {
        var manager = init(allocator);
        manager.io = io;
        return manager;
    }

    pub fn withPreferredBackends(
        self: SessionManager,
        allocator: std.mem.Allocator,
        preferred_backends: []const BackendType,
    ) SessionManager {
        var copy = self;
        copy.allocator = allocator;
        copy.preferred_backends = preferred_backends;
        return copy;
    }

    /// Validate the process-level required backend before a server publishes
    /// readiness or an artifact path begins execution. Required backends must
    /// be compiled into this binary and support the direct session-loading
    /// contract used by the inference runtime. Explicit compiled targets retain
    /// their own provider and model capability errors instead of falling back.
    pub fn validateRequiredBackendPolicy(self: *const SessionManager) !void {
        try validateBackendEnvironment();
        if (self.required_backend_invalid) return error.InvalidRequiredBackend;
        const backend = self.required_backend orelse return;
        if (!backend.available() or !backend.supportsDirectSessionLoad())
            return error.RequiredBackendUnavailable;
        const backend_runtime = try self.resolveBackendRuntime(backend);
        if (!self.uninterruptibleBackendsAllowed() and backend_runtime.executionInterruption() == .uninterruptible)
            return error.ProcessIsolationRequired;
    }

    pub fn loadModel(self: *SessionManager, model_path: []const u8) !Session {
        return self.loadModelWithImportedOnnxContext(model_path, null);
    }

    pub fn loadModelWithControl(self: *SessionManager, model_path: []const u8, control: ?execution_control.InferenceExecutionControl) !Session {
        var scoped = self.*;
        scoped.model_load_control = control;
        return scoped.loadModel(model_path);
    }

    pub fn loadModelSourceWithControl(self: *SessionManager, source: ModelSource, shared_backend_ctx: ?*imported_onnx_session.SharedBackendContext, control: ?execution_control.InferenceExecutionControl) !Session {
        var scoped = self.*;
        scoped.model_load_control = control;
        return scoped.loadModelSource(source, shared_backend_ctx);
    }

    pub fn loadModelWithImportedOnnxContext(
        self: *SessionManager,
        model_path: []const u8,
        shared_backend_ctx: ?*imported_onnx_session.SharedBackendContext,
    ) !Session {
        return self.loadModelSource(ModelSource.fromPath(model_path), shared_backend_ctx);
    }

    pub fn loadModelSource(self: *SessionManager, source: ModelSource, shared_backend_ctx: ?*imported_onnx_session.SharedBackendContext) !Session {
        if (!self.execution_diagnostics.enabled) return self.loadModelSourceConfigured(source, shared_backend_ctx);
        const observer = try @import("../execution/allocation_observer.zig").State.create(self.allocator, .from_owner_creation);
        defer observer.release();
        var observed = self.*;
        observed.allocator = observer.allocator();
        const session = try observed.loadModelSourceConfigured(source, shared_backend_ctx);
        errdefer session.close();
        if (!session.configureExecutionDiagnostics(true)) return error.ExecutionDiagnosticsUnavailable;
        if (session.invocation_diagnostics) |binding| binding.diagnostics.configureExport();
        return session;
    }

    fn loadModelSourceConfigured(self: *SessionManager, source: ModelSource, shared_backend_ctx: ?*imported_onnx_session.SharedBackendContext) !Session {
        const model_path = source.path;
        var manifest: ?manifest_mod.ModelManifest = if (source.manifest) |provided| provided.* else manifest_mod.loadFromDir(self.allocator, model_path) catch null;
        defer if (source.manifest == null) {
            if (manifest) |*m| m.deinit();
        };
        const memorilla_profile = if (manifest) |m| m.memorilla_profile else null;
        if (memorilla_profile != null and (self.gliner_cuda_precision != null or self.a4b_inference_request != null or self.graph_runtime_strategy != null))
            return error.IncompatibleCudaLoadPolicies;
        var effective_buf: [backend_order_capacity]BackendType = undefined;
        // Constructors and discovery run in the database's proxy process too.
        // Enter a device driver only at the execution boundary, after checking
        // whether this host can isolate uninterruptible native calls.
        var device_order_buf: [backend_order_capacity]BackendType = undefined;
        const preferred = try self.executionBackendOrder(&device_order_buf, self.preferred_backends, self.model_load_control);
        const fallback_backends = effectiveBackendOrder(
            self.allocator,
            &effective_buf,
            preferred,
            if (manifest) |m| m else null,
        );
        var required_buf: [1]BackendType = undefined;
        const effective_backends = try self.requiredBackendCandidates(
            fallback_backends,
            &required_buf,
        );
        const fail_closed_cuda_a4b = self.a4b_inference_request == null and
            backendOrderSelectsCudaBeforeCpu(effective_backends) and
            if (manifest) |m|
                ((session_factory.resolveCudaA4bInferenceConfigForModelListing(
                    self.allocator,
                    model_path,
                    m,
                    null,
                ) catch |err| blk: {
                    std.log.warn(
                        "CUDA A4B auto-policy inspection failed for {s}: {s}",
                        .{ model_path, @errorName(err) },
                    );
                    break :blk null;
                }) != null)
            else
                false;

        // Every backend below logs its failure and moves on, so without this the caller
        // only ever sees a blanket NoBackendAvailable. The actionable cause -- a GGUF
        // whose tensors could not be resolved fails with MissingRequiredWeights -- was
        // reaching the log but never the API response.
        var first_err: ?anyerror = null;

        if (self.gliner_cuda_precision != null and self.a4b_inference_request != null) return error.IncompatibleCudaLoadPolicies;
        for (effective_backends) |backend| {
            if (memorilla_profile != null and backend != .cuda and backend != .metal) continue;
            if (self.gliner_cuda_precision != null and backend != .cuda) continue;
            if (fail_closed_cuda_a4b and !backend.supportsA4bSession()) {
                std.log.err(
                    "qualified CUDA A4B model {s} rejected CPU fallback after GPU admission failure",
                    .{model_path},
                );
                return first_err orelse error.A4bCudaAutoFallbackForbidden;
            }
            if (!backendAcceptsA4bRequest(backend, self.a4b_inference_request)) {
                first_err = first_err orelse error.A4bRequiresGpu;
                continue;
            }
            // The imported-ONNX graph runtime has no A4B residency contract.
            // Reject the artifact at the route boundary instead of silently
            // dropping the caller's memory envelope. Metal uses model_path
            // directly, so this check does not depend on manifest fallback.
            if (self.a4b_inference_request != null and
                backend == .metal and
                source.kind == .onnx)
            {
                return error.A4bUnsupportedArtifact;
            }
            if (!backend.available()) continue;
            if (!backend.supportsDirectSessionLoad()) {
                std.log.err(
                    "backend {s} is available but does not support direct model inference yet",
                    .{@tagName(backend)},
                );
                continue;
            }
            const backend_runtime = self.resolveBackendRuntime(backend) catch |err| {
                std.log.err(
                    "backend {s} runtime resolution failed: {s}",
                    .{ @tagName(backend), @errorName(err) },
                );
                first_err = first_err orelse err;
                continue;
            };
            if (!self.uninterruptibleBackendsAllowed() and backend_runtime.executionInterruption() == .uninterruptible) {
                first_err = first_err orelse error.ProcessIsolationRequired;
                continue;
            }
            const effective_model_path = if (backend == .wasm and source.kind == .directory)
                (if (manifest) |m| m.onnx_path orelse model_path else model_path)
            else
                model_path;
            const imported_onnx = source.kind == .onnx or (backend == .wasm and source.kind == .directory and manifest != null and manifest.?.onnx_path != null);
            const external_base = source.external_base_dir orelse if (manifest) |m| if (m.onnx_logical_path) |path| std.fs.path.dirname(path) else null else null;
            const logical_path = if (backend == .wasm and source.kind == .directory and manifest != null) manifest.?.onnx_logical_path orelse effective_model_path else source.logical_path orelse effective_model_path;
            if (self.kernel_jit.qualified_profile_path != null and
                (backend != .metal or imported_onnx)) continue;
            const jit_capable_session = backend.supportsKernelJitSession() and
                !imported_onnx;
            if (self.kernel_jit.mode.failClosed() and !jit_capable_session) continue;
            std.log.info("trying backend {s} for {s}", .{ @tagName(backend), model_path });

            const session = switch (backend) {
                .metal => if (imported_onnx)
                    self.createImportedOnnxSession(effective_model_path, .metal, shared_backend_ctx, external_base, logical_path, source.external_reader) catch |err| {
                        std.log.err("imported onnx metal session create failed for {s}: {s}", .{ effective_model_path, @errorName(err) });
                        first_err = first_err orelse err;
                        continue;
                    }
                else if (build_options.enable_metal)
                    (if (memorilla_profile != null and self.a4b_inference_request == null)
                        session_factory.createMetalSessionWithManagedMemorillaProfile(self.allocator, model_path, self.kernel_jit, self.kernel_jit_load_context, self.model_load_control, if (manifest) |*m| m else null)
                    else
                        self.createDirectSession(source, .metal)) catch |err| {
                        std.log.err("Metal session create failed for {s}: {s}", .{ model_path, @errorName(err) });
                        if (self.kernel_jit.qualified_profile_path != null or self.kernel_jit.profile_capture_only) return err;
                        if (kernel_jit_mod.isRequiredFailure(self.kernel_jit.mode, err)) return err;
                        first_err = first_err orelse err;
                        continue;
                    }
                else
                    continue,
                .cuda => if (imported_onnx)
                    self.createImportedOnnxSession(effective_model_path, .cuda, shared_backend_ctx, external_base, logical_path, source.external_reader) catch |err| {
                        std.log.err("imported onnx CUDA session create failed for {s}: {s}", .{ effective_model_path, @errorName(err) });
                        first_err = first_err orelse err;
                        continue;
                    }
                else if (build_options.enable_cuda)
                    (if (memorilla_profile != null)
                        session_factory.createCudaSessionWithManagedMemorillaProfile(self.allocator, model_path, self.kernel_jit, self.kernel_jit_load_context, self.model_load_control, if (manifest) |*m| m else null)
                    else
                        self.createDirectSession(source, .cuda)) catch |err| {
                        std.log.err("CUDA session create failed for {s}: {s}", .{ model_path, @errorName(err) });
                        if (kernel_jit_mod.isRequiredFailure(self.kernel_jit.mode, err)) return err;
                        first_err = first_err orelse err;
                        continue;
                    }
                else
                    continue,
                .native => if (imported_onnx)
                    self.createImportedOnnxSession(effective_model_path, .native, shared_backend_ctx, external_base, logical_path, source.external_reader) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        std.log.err("imported onnx native session create failed for {s}: {s}", .{ effective_model_path, @errorName(err) });
                        first_err = first_err orelse err;
                        continue;
                    }
                else
                    self.createDirectSession(source, .native) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        std.log.err("native session create failed for {s}: {s}", .{ model_path, @errorName(err) });
                        first_err = first_err orelse err;
                        continue;
                    },
                .wasm => if (imported_onnx)
                    self.createImportedOnnxSession(effective_model_path, .wasm, shared_backend_ctx, external_base, logical_path, source.external_reader) catch |err| {
                        std.log.err("imported onnx wasm session create failed for {s}: {s}", .{ effective_model_path, @errorName(err) });
                        first_err = first_err orelse err;
                        continue;
                    }
                else
                    continue,
                .pjrt => if (!imported_onnx)
                    self.createDirectSession(source, .pjrt) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        first_err = first_err orelse err;
                        continue;
                    }
                else {
                    first_err = first_err orelse error.UnsupportedPjrtArtifact;
                    continue;
                },
            };
            // For sessions produced by session_factory (native/Metal
            // direct loads -- not the imported_onnx path which already
            // received options.io), attach the SessionManager's Io now so
            // matmul work composes with the caller's runtime.  attachIo
            // is a no-op on Sessions whose vtable isn't arch_vtable.
            if (self.io) |io_handle| session_factory.attachIo(session, io_handle);
            // Same lifecycle for graph-runtime strategy: today only the
            // gliner branch consults it (other architectures don't have
            // graph paths wired into runArch), but plumbing it through
            // SessionManager keeps the seam consistent for when they do.
            if (self.graph_runtime_strategy) |strategy| {
                session_factory.attachGraphRuntimeStrategy(session, strategy);
            }
            if (self.kernel_jit.mode.compiles() and !jit_capable_session) {
                std.log.warn(
                    "kernel_jit_skipped mode={s} selected_backend={s} scoped_routes=0 reason=backend_not_jit_capable",
                    .{ @tagName(self.kernel_jit.mode), @tagName(backend) },
                );
            }
            std.log.info("selected backend {s} for {s}", .{ @tagName(backend), model_path });
            return session;
        }
        if (self.required_backend != null) return backendLoadFailure(self.required_backend, first_err);
        if (self.kernel_jit.qualified_profile_path != null or self.kernel_jit.profile_capture_only) return error.KernelJitProfileRequiresMetalBackend;
        if (self.kernel_jit.mode.failClosed()) return error.KernelJitRequiredBackendUnavailable;
        // NoBackendAvailable only when no backend produced a real error.
        return backendLoadFailure(null, first_err);
    }

    /// Apply the process-level fail-closed backend policy before callers make
    /// backend-specific artifact, compatibility, or resource-admission choices.
    pub fn requiredBackendCandidates(
        self: *const SessionManager,
        fallback_backends: []const BackendType,
        required_buf: *[1]BackendType,
    ) ![]const BackendType {
        if (self.required_backend_invalid) return error.InvalidRequiredBackend;
        if (self.required_backend) |backend| {
            if (!backend.supportsDirectSessionLoad())
                return error.RequiredBackendUnavailable;
        }
        return enforceRequiredBackend(self.required_backend, fallback_backends, required_buf);
    }

    /// Whether a backend-specific fast path may bypass normal session loading.
    /// Invalid or unsupported required policies still fail closed, while a
    /// different valid required backend makes the fast path ineligible.
    pub fn allowsDirectBackend(self: *const SessionManager, backend: BackendType) !bool {
        if (self.required_backend_invalid) return error.InvalidRequiredBackend;
        if (self.required_backend) |required| {
            if (!required.supportsDirectSessionLoad()) return error.RequiredBackendUnavailable;
        }
        return self.allowsBackend(backend);
    }

    /// Whether a backend-specific execution path is compatible with the
    /// process-level required backend, including compiled artifact runtimes.
    pub fn allowsBackend(self: *const SessionManager, backend: BackendType) !bool {
        if (self.required_backend_invalid) return error.InvalidRequiredBackend;
        const required = self.required_backend orelse return true;
        return required == backend;
    }

    fn createDirectSession(self: *SessionManager, source: ModelSource, backend: BackendType) !Session {
        if (backend == .pjrt) {
            const options = session_factory.PjrtSessionOptions{ .memory_policy = self.pjrt_memory_policy, .precision = self.pjrt_precision, .gemm = self.pjrt_gemm };
            return if (source.manifest) |manifest|
                session_factory.createPjrtSessionFromManifestWithOptions(self.allocator, source.path, manifest, options)
            else
                session_factory.createPjrtSessionWithOptions(self.allocator, source.path, options);
        }
        if (source.manifest) |manifest| return session_factory.createSessionFromManifestWithCudaOptions(self.allocator, source.path, manifest, backend, self.kernel_jit, self.kernel_jit_load_context, self.a4b_inference_request, self.gliner_cuda_precision, if (builtin.is_test) self.test_allow_unqualified_gliner_cuda_precision else false, if (backend == .cuda) self.cuda_load_options else .{});
        // A discounted managed load must use the selected manifest constructor
        // that moves its pinned-host lease before any physical allocation.
        if (backend == .cuda) if (self.cuda_load_options.host_lease) |slot| {
            if (slot.* != null) return error.InvalidCudaState;
        };
        return switch (backend) {
            .native => session_factory.createNativeSession(self.allocator, source.path),
            .metal => session_factory.createMetalSessionWithKernelJitAndLoadContextAndA4bRequest(self.allocator, source.path, self.kernel_jit, self.kernel_jit_load_context, self.a4b_inference_request),
            .cuda => if (self.gliner_cuda_precision) |precision|
                if (if (builtin.is_test) self.test_allow_unqualified_gliner_cuda_precision else false)
                    session_factory.createCudaSessionWithGlinerPrecisionForTest(self.allocator, source.path, self.kernel_jit, self.kernel_jit_load_context, precision)
                else
                    session_factory.createCudaSessionWithGlinerPrecision(self.allocator, source.path, self.kernel_jit, self.kernel_jit_load_context, precision)
            else
                session_factory.createCudaSessionWithLoadOptions(self.allocator, source.path, self.kernel_jit, self.kernel_jit_load_context, self.a4b_inference_request, self.cuda_load_options),
            else => error.UnsupportedBackend,
        };
    }

    fn createImportedOnnxSession(
        self: *SessionManager,
        model_path: []const u8,
        backend: BackendType,
        shared_backend_ctx: ?*imported_onnx_session.SharedBackendContext,
        external_base_dir: ?[]const u8,
        logical_path: []const u8,
        external_reader: ?@import("onnx_graph").tensor.ExternalDataReader,
    ) !Session {
        return imported_onnx_session.createSessionWithOptions(self.allocator, model_path, backend, .{
            .external_base_dir = external_base_dir,
            .external_reader = external_reader,
            .logical_path = logical_path,
            .graph_runtime_strategy = self.graph_runtime_strategy,
            .shared_backend_ctx = shared_backend_ctx,
            .io = self.io,
        });
    }

    fn shouldUseImportedOnnxGraphRuntime(self: *const SessionManager, model_path: []const u8) bool {
        _ = self;
        return isOnnxFilePath(model_path);
    }

    pub fn executionBackendOrder(self: *const SessionManager, scratch: *BackendOrderBuffer, preferred: []const BackendType, control: ?execution_control.InferenceExecutionControl) ![]const BackendType {
        if (self.required_backend_invalid) return error.InvalidRequiredBackend;
        if (control) |active| try active.check();
        // A required or sole backend remains explicit and reports its own load
        // error. In particular, requiring native must never initialize CUDA.
        if (self.required_backend != null or preferred.len <= 1 or
            std.mem.indexOfScalar(BackendType, preferred, .cuda) == null)
            return preferred;
        if (!self.uninterruptibleBackendsAllowed()) return backendOrderWithCudaAvailability(scratch, preferred, false);
        if (comptime !build_options.enable_cuda) return backendOrderWithCudaAvailability(scratch, preferred, false);
        const known = cuda_probe.load(.acquire);
        if (known != .unknown) return backendOrderWithCudaAvailability(scratch, preferred, known == .present);
        var guard: execution_control.UninterruptibleGuard = if (control) |active| try active.enterUninterruptible(.uninterruptible) else .{};
        defer guard.deinit();
        const cuda_available = cudaDeviceAvailable();
        if (control) |active| try active.check();
        return backendOrderWithCudaAvailability(scratch, preferred, cuda_available);
    }

    pub fn bestAvailable(self: *const SessionManager) ?BackendType {
        if (self.required_backend_invalid) return null;
        if (self.required_backend) |backend| {
            return if (backend.available() and backend.supportsDirectSessionLoad()) backend else null;
        }
        if (self.kernel_jit.mode.failClosed()) return self.bestKernelJitBackend();
        for (self.preferred_backends) |backend| {
            if (backend.available() and backend.supportsDirectSessionLoad()) return backend;
        }
        return null;
    }

    pub fn bestKernelJitBackend(self: *const SessionManager) ?BackendType {
        if (self.required_backend_invalid) return null;
        if (self.required_backend) |backend| {
            return if (backend.supportsKernelJitSession() and backend.available() and
                backend.supportsDirectSessionLoad()) backend else null;
        }
        for (self.preferred_backends) |backend| {
            if (backend.supportsKernelJitSession() and backend.available() and
                backend.supportsDirectSessionLoad()) return backend;
        }
        return null;
    }

    pub fn resolveBackendRuntime(
        self: *const SessionManager,
        backend: BackendType,
    ) !BackendRuntime {
        return .{
            .backend = backend,
            .pjrt_memory_policy = if (backend == .pjrt) self.pjrt_memory_policy else null,
            .deployment = if (backend == .cuda) self.cuda_load_options.deployment else .{},
        };
    }
};

/// Capture the deployment settings once per manager or standalone session.
/// Admission and execution receive the same value, including on worker copies.
pub fn cudaDeploymentFromEnvironment() backend_contracts.CudaDeployment {
    if (!build_options.enable_cuda) return .{};
    const env = @import("antfly_platform").env;
    const table = env.getenv("ANTFLY_QWEN4_CUDA_PLE") orelse "upload";
    return .{
        .nvfp4 = .{
            .table = std.meta.stringToEnum(backend_contracts.CudaDeployment.Nvfp4.Table, table),
            .q8_dense = env.getenvBool("ANTFLY_QWEN4_CUDA_Q8_DENSE"),
            .draft = if (!env.getenvBool("ANTFLY_QWEN4_CUDA_MTP")) .none else if (env.getenvBool("ANTFLY_QWEN4_CUDA_MTP_SHORTLIST")) .shortlist else .full,
        },
        .planned_gguf = env.getenvBool("ANTFLY_QWEN4_PLANNED_DECODE"),
        .multimodal_bf16 = env.getenvBool("ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16"),
    };
}

test "CUDA deployment options are snapshotted for admission" {
    var manager = SessionManager{ .allocator = std.testing.allocator, .preferred_backends = &.{.cuda} };
    manager.cuda_load_options.deployment.nvfp4 = .{ .draft = .shortlist, .table = .lazy };
    const admitted = try manager.resolveBackendRuntime(.cuda);
    manager.cuda_load_options.deployment = .{};
    try std.testing.expect(admitted.deployment.nvfp4.draft == .shortlist);
    try std.testing.expect(admitted.deployment.nvfp4.table == .lazy);
    try std.testing.expectEqual(backend_contracts.CudaDeployment{}, (try manager.resolveBackendRuntime(.native)).deployment);
}

fn configuredPreferredBackends() []const BackendType {
    if (build_options.enable_wasm) return &.{.wasm};
    if (preferredBackendOverride()) |backend| {
        return preferredBackendsForOverride(backend);
    }
    return automaticBackends();
}

/// Compiled candidates only: safe for constructors and proxy-side discovery.
/// Device availability is resolved under execution's native-call policy.
pub fn automaticBackends() []const BackendType {
    if (build_options.enable_cuda) return &.{ .cuda, .metal, .native };
    return &.{ .metal, .native };
}

fn backendOrderWithCudaAvailability(scratch: *[backend_order_capacity]BackendType, preferred: []const BackendType, available: bool) []const BackendType {
    if (available) return preferred;
    var count: usize = 0;
    for (preferred) |backend| {
        if (backend == .cuda) continue;
        scratch[count] = backend;
        count += 1;
    }
    return scratch[0..count];
}

const CudaProbe = enum(u8) { unknown, absent, present };
var cuda_probe = std.atomic.Value(CudaProbe).init(.unknown);
var cuda_probe_mutex: std.atomic.Mutex = .unlocked;

fn probeCudaDevice() bool {
    const context = @import("../ops/cuda/context.zig");
    _ = context.probeDefault() catch |err| {
        std.log.info("CUDA is not in the automatic backend order: {s}", .{@errorName(err)});
        return false;
    };
    return true;
}

/// Initializes a device once per process, not on every backend selection.
/// Only execution hosts that allow uninterruptible native calls may invoke this.
pub fn cudaDeviceAvailable() bool {
    if (comptime !build_options.enable_cuda) return false;
    const known = cuda_probe.load(.acquire);
    if (known != .unknown) return known == .present;
    while (!cuda_probe_mutex.tryLock()) std.atomic.spinLoopHint();
    defer cuda_probe_mutex.unlock();
    const raced = cuda_probe.load(.acquire);
    if (raced != .unknown) return raced == .present;
    const present = probeCudaDevice();
    cuda_probe.store(if (present) .present else .absent, .release);
    return present;
}

fn preferredBackendsForOverride(backend: BackendType) []const BackendType {
    return switch (backend) {
        .metal => if (build_options.enable_metal) &.{ .metal, .native } else &.{.native},
        .cuda => if (build_options.enable_cuda) &.{ .cuda, .metal, .native } else &.{ .native, .metal },
        .pjrt => if (build_options.enable_pjrt) &.{ .pjrt, .metal, .native } else &.{ .metal, .native },
        .native => &.{ .native, .metal },
        .wasm => &.{ .metal, .native },
    };
}

fn defaultImportedOnnxBackend() BackendType {
    return if (build_options.enable_wasm) .wasm else .native;
}

pub fn isOnnxFilePath(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".onnx");
}

fn backendAcceptsQualifiedProfile(backend: BackendType, model_path: []const u8) bool {
    return backend == .metal and !isOnnxFilePath(model_path);
}

fn backendAcceptsA4bRequest(
    backend: BackendType,
    request: ?backend_contracts.A4bInferenceRequest,
) bool {
    return request == null or backend == .metal or backend == .cuda;
}

pub fn backendOrderSelectsCudaBeforeCpu(order: []const BackendType) bool {
    var saw_cuda = false;
    for (order) |backend| {
        if (backend == .cuda) saw_cuda = true;
        if (!backend.supportsA4bSession()) return saw_cuda;
    }
    return false;
}

test "onnx artifact routes graph execution for direct compute backends" {
    try std.testing.expect(isOnnxFilePath("model.onnx"));
    try std.testing.expect(!isOnnxFilePath("model.gguf"));
}

test "qualified workload profiles select direct Metal sessions only" {
    try std.testing.expect(backendAcceptsQualifiedProfile(.metal, "model.gguf"));
    try std.testing.expect(!backendAcceptsQualifiedProfile(.metal, "model.onnx"));
    try std.testing.expect(!backendAcceptsQualifiedProfile(.cuda, "model.gguf"));
}

test "explicit A4B requests select GPU backends without generic fallback" {
    try std.testing.expect(backendAcceptsA4bRequest(.metal, .{}));
    try std.testing.expect(backendAcceptsA4bRequest(.cuda, .{}));
    try std.testing.expect(!backendAcceptsA4bRequest(.native, .{}));
    try std.testing.expect(backendAcceptsA4bRequest(.native, null));
}

test "CUDA-first automatic backend order is fail-closed before CPU" {
    try std.testing.expect(backendOrderSelectsCudaBeforeCpu(&.{ .cuda, .native }));
    try std.testing.expect(backendOrderSelectsCudaBeforeCpu(&.{ .cuda, .metal, .native }));
    try std.testing.expect(!backendOrderSelectsCudaBeforeCpu(&.{ .native, .cuda }));
    try std.testing.expect(!backendOrderSelectsCudaBeforeCpu(&.{ .metal, .native }));
}

test "imported ONNX graphs default to the native or wasm backend" {
    if (build_options.enable_wasm) {
        try std.testing.expectEqual(BackendType.wasm, configuredPreferredBackends()[0]);
        try std.testing.expectEqual(BackendType.wasm, defaultImportedOnnxBackend());
        try std.testing.expect(BackendType.wasm.supportsDirectSessionLoad());
    } else {
        try std.testing.expectEqual(BackendType.native, defaultImportedOnnxBackend());
    }
}

test "preferred backend override keeps fallback backends" {
    try std.testing.expectEqualSlices(BackendType, &.{ .native, .metal }, preferredBackendsForOverride(.native));
}

test "ONNX files always use the imported graph runtime" {
    var manager = SessionManager.init(std.testing.allocator);
    try std.testing.expect(manager.shouldUseImportedOnnxGraphRuntime("model.onnx"));
    manager.graph_runtime_strategy = .partitioned;
    try std.testing.expect(manager.shouldUseImportedOnnxGraphRuntime("model.onnx"));
    try std.testing.expect(!manager.shouldUseImportedOnnxGraphRuntime("model.gguf"));
}

test "A4B request rejects imported ONNX Metal artifact before session creation" {
    var manager = SessionManager.init(std.testing.allocator);
    manager.preferred_backends = &.{.metal};
    manager.a4b_inference_request = .{ .residency_mode = .streamed, .memory_budget_mb = 2048 };
    try std.testing.expectError(error.A4bUnsupportedArtifact, manager.loadModel("model.onnx"));
}

test "session manager defaults runtime kernel JIT off" {
    const manager = SessionManager.init(std.testing.allocator);
    try std.testing.expectEqual(kernel_jit_mod.Mode.off, manager.kernel_jit.mode);
}

test "required runtime kernel JIT accepts only direct GPU session backends" {
    try std.testing.expect(BackendType.metal.supportsKernelJitSession());
    try std.testing.expect(BackendType.cuda.supportsKernelJitSession());
    try std.testing.expect(!BackendType.native.supportsKernelJitSession());
    try std.testing.expect(!BackendType.wasm.supportsKernelJitSession());

    var manager = SessionManager.init(std.testing.allocator);
    manager.kernel_jit.mode = .required;
    manager.preferred_backends = &.{.native};
    try std.testing.expectEqual(@as(?BackendType, null), manager.bestAvailable());
}

test "session manager preferred-backend clone preserves runtime kernel JIT" {
    var source = SessionManager.init(std.testing.allocator);
    source.graph_runtime_strategy = .partitioned;
    source.kernel_jit = .{
        .mode = .shadow,
        .cache_dir = "/tmp/antfly-jit",
        .qualified_profile_path = "/tmp/antfly-jit/profile.json",
        .max_cache_bytes_mb = 256,
        .preload_budget_ms = 120_000,
    };
    source.kernel_jit_load_context = .startup_preload;
    source.a4b_inference_request = .{ .residency_mode = .streamed, .memory_budget_mb = 4096 };
    const preferred = [_]BackendType{.native};

    const cloned = source.withPreferredBackends(std.testing.allocator, &preferred);
    try std.testing.expectEqual(source.graph_runtime_strategy, cloned.graph_runtime_strategy);
    try std.testing.expectEqual(source.kernel_jit.mode, cloned.kernel_jit.mode);
    try std.testing.expectEqualStrings(source.kernel_jit.cache_dir.?, cloned.kernel_jit.cache_dir.?);
    try std.testing.expectEqualStrings(source.kernel_jit.qualified_profile_path.?, cloned.kernel_jit.qualified_profile_path.?);
    try std.testing.expectEqual(source.kernel_jit.max_cache_bytes_mb, cloned.kernel_jit.max_cache_bytes_mb);
    try std.testing.expectEqual(source.kernel_jit.preload_budget_ms, cloned.kernel_jit.preload_budget_ms);
    try std.testing.expectEqual(source.kernel_jit_load_context, cloned.kernel_jit_load_context);
    try std.testing.expectEqual(source.a4b_inference_request, cloned.a4b_inference_request);
    try std.testing.expectEqualSlices(BackendType, &preferred, cloned.preferred_backends);
}

test "automatic backend candidates do not initialize a device" {
    const before = cuda_probe.load(.acquire);
    const order = automaticBackends();
    _ = SessionManager.init(std.testing.allocator);
    try std.testing.expectEqual(before, cuda_probe.load(.acquire));
    if (build_options.enable_cuda) {
        try std.testing.expectEqual(BackendType.cuda, order[0]);
        try std.testing.expect(backendOrderSelectsCudaBeforeCpu(order));
    } else {
        try std.testing.expectEqualSlices(BackendType, &.{ .metal, .native }, order);
    }
    // Falling back to the CPU stays possible for models CUDA cannot load.
    try std.testing.expectEqual(BackendType.native, order[order.len - 1]);
}

test "automatic execution order removes unavailable CUDA before model fallback policy" {
    var scratch: [backend_order_capacity]BackendType = undefined;
    const preferred: []const BackendType = &.{ .cuda, .metal, .native };
    try std.testing.expectEqualSlices(BackendType, &.{ .metal, .native }, backendOrderWithCudaAvailability(&scratch, preferred, false));
    try std.testing.expectEqualSlices(BackendType, preferred, backendOrderWithCudaAvailability(&scratch, preferred, true));
    var manager = SessionManager.init(std.testing.allocator);
    manager.preferred_backends = preferred;
    manager.required_backend = null;
    manager.required_backend_invalid = false;
    manager.process_termination_available = false;
    const before = cuda_probe.load(.acquire);
    try std.testing.expectEqualSlices(BackendType, &.{ .metal, .native }, try manager.executionBackendOrder(&scratch, preferred, null));
    try std.testing.expectEqual(before, cuda_probe.load(.acquire));
}

test "automatic execution order checks cancellation before probing a device" {
    const Cancelled = struct {
        fn cancelled(_: ?*anyopaque) bool {
            return true;
        }
    };
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = null;
    manager.required_backend_invalid = false;
    const preferred: []const BackendType = &.{ .cuda, .metal, .native };
    var scratch: BackendOrderBuffer = undefined;
    const control: execution_control.InferenceExecutionControl = .{ .cancellation = .{ .is_cancelled_fn = Cancelled.cancelled } };
    const before = cuda_probe.load(.acquire);
    try std.testing.expectError(error.Cancelled, manager.executionBackendOrder(&scratch, preferred, control));
    try std.testing.expectEqual(before, cuda_probe.load(.acquire));
}

test "Memorilla borrowed model source preserves scoped cancellation before device probing" {
    const Cancelled = struct {
        fn cancelled(_: ?*anyopaque) bool {
            return true;
        }
    };
    var manager = SessionManager.init(std.testing.allocator);
    var manifest = manifest_mod.ModelManifest{ .allocator = std.testing.allocator, .memorilla_profile = .qwen3_encoder_f32_v1 };
    const source = ModelSource{ .path = "/nonexistent-memorilla-model", .kind = .directory, .manifest = &manifest };
    const control: execution_control.InferenceExecutionControl = .{ .cancellation = .{ .is_cancelled_fn = Cancelled.cancelled } };
    const before = cuda_probe.load(.acquire);
    try std.testing.expectError(error.Cancelled, manager.loadModelSourceWithControl(source, null, control));
    try std.testing.expectEqual(before, cuda_probe.load(.acquire));
    try std.testing.expect(manager.model_load_control == null);
    try std.testing.expectEqual(@as(?@import("../models/memorilla_qualification.zig").Profile, .qwen3_encoder_f32_v1), manifest.memorilla_profile);
}

test "auto backend order prefers Metal then native without compiled CUDA" {
    if (!build_options.enable_wasm and !build_options.enable_cuda) {
        try std.testing.expectEqualSlices(BackendType, &.{ .metal, .native }, configuredPreferredBackends());
    }
}

/// The ONNX Runtime backend was removed. `onnx` is rejected by name so a stale
/// configuration fails with an explanation instead of silently falling back.
pub const removed_onnx_backend_message =
    "the onnx backend (ONNX Runtime) has been removed; ONNX models run on Antfly's native ONNX implementation, so use auto, native, metal, or cuda";

pub fn isRemovedOnnxBackendName(value: []const u8) bool {
    return std.ascii.eqlIgnoreCase(value, "onnx");
}

const backend_environment_variables = [_][:0]const u8{
    "ANTFLY_INFERENCE_PREFERRED_BACKEND",
    "ANTFLY_PREFERRED_BACKEND",
    "ANTFLY_INFERENCE_REQUIRED_BACKEND",
};

/// Reject backend environment settings that name the removed `onnx` backend.
pub fn validateBackendEnvironment() !void {
    if (build_options.enable_wasm or !build_options.link_libc) return;
    for (backend_environment_variables) |name| {
        const raw = std.c.getenv(name) orelse continue;
        try validateBackendEnvironmentValue(name, std.mem.span(raw));
    }
}

fn validateBackendEnvironmentValue(name: []const u8, value: []const u8) !void {
    if (!isRemovedOnnxBackendName(value)) return;
    if (!builtin.is_test) std.log.err("{s}={s}: {s}", .{ name, value, removed_onnx_backend_message });
    return error.OnnxBackendRemoved;
}

test "backend environment rejects the removed onnx backend" {
    try std.testing.expectError(
        error.OnnxBackendRemoved,
        validateBackendEnvironmentValue("ANTFLY_INFERENCE_PREFERRED_BACKEND", "onnx"),
    );
    try std.testing.expectError(
        error.OnnxBackendRemoved,
        validateBackendEnvironmentValue("ANTFLY_PREFERRED_BACKEND", "ONNX"),
    );
    try validateBackendEnvironmentValue("ANTFLY_INFERENCE_PREFERRED_BACKEND", "native");
    try std.testing.expectEqual(@as(?BackendType, null), parseBackendName("onnx", true));
    try std.testing.expect(requiredBackendConfigForValue("onnx").invalid);
}

fn preferredBackendOverride() ?BackendType {
    if (build_options.enable_wasm or !build_options.link_libc) return null;
    const value = std.c.getenv("ANTFLY_INFERENCE_PREFERRED_BACKEND") orelse
        std.c.getenv("ANTFLY_PREFERRED_BACKEND") orelse
        return null;
    const backend = parseBackendName(std.mem.span(value), true) orelse return null;
    return if (backend == .wasm) null else backend;
}

fn requiredBackendFromEnv() RequiredBackendConfig {
    if (build_options.enable_wasm or !build_options.link_libc) return .{};
    const value = std.c.getenv("ANTFLY_INFERENCE_REQUIRED_BACKEND") orelse return .{};
    return requiredBackendConfigForValue(std.mem.span(value));
}

fn requiredBackendConfigForValue(value: []const u8) RequiredBackendConfig {
    return if (parseBackendName(value, false)) |backend|
        .{ .backend = backend }
    else
        .{ .invalid = true };
}

fn parseBackendName(value: []const u8, allow_auto: bool) ?BackendType {
    if (allow_auto and std.ascii.eqlIgnoreCase(value, "auto")) return null;
    if (std.ascii.eqlIgnoreCase(value, "metal")) return .metal;
    if (std.ascii.eqlIgnoreCase(value, "pjrt")) return .pjrt;
    if (std.ascii.eqlIgnoreCase(value, "cuda")) return .cuda;
    if (std.ascii.eqlIgnoreCase(value, "native")) return .native;
    if (std.ascii.eqlIgnoreCase(value, "wasm")) return .wasm;
    return null;
}

fn enforceRequiredBackend(
    required_backend: ?BackendType,
    fallback_backends: []const BackendType,
    required_buf: *[1]BackendType,
) []const BackendType {
    const backend = required_backend orelse return fallback_backends;
    required_buf[0] = backend;
    return required_buf;
}

fn backendLoadFailure(required_backend: ?BackendType, first_err: ?anyerror) anyerror {
    if (required_backend != null) return first_err orelse error.RequiredBackendUnavailable;
    return first_err orelse error.NoBackendAvailable;
}

test "required backend parser rejects auto and invalid values" {
    try std.testing.expectEqual(BackendType.cuda, requiredBackendConfigForValue("cuda").backend.?);
    try std.testing.expectEqual(BackendType.pjrt, requiredBackendConfigForValue("pjrt").backend.?);
    try std.testing.expectEqual(BackendType.wasm, requiredBackendConfigForValue("wasm").backend.?);
    try std.testing.expect(requiredBackendConfigForValue("auto").invalid);
    try std.testing.expect(requiredBackendConfigForValue("bogus").invalid);
}

test "session manager reads required backend policy from environment" {
    const expected = requiredBackendFromEnv();
    const manager = SessionManager.init(std.testing.allocator);
    try std.testing.expectEqual(expected.backend, manager.required_backend);
    try std.testing.expectEqual(expected.invalid, manager.required_backend_invalid);
}

test "required backend replaces every fallback candidate" {
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = .cuda;
    manager.required_backend_invalid = false;
    var required_buf: [1]BackendType = undefined;
    const fallback = [_]BackendType{ .native, .metal };
    try std.testing.expectEqualSlices(
        BackendType,
        &.{.cuda},
        try manager.requiredBackendCandidates(&fallback, &required_buf),
    );
    manager.required_backend = null;
    try std.testing.expectEqualSlices(
        BackendType,
        &fallback,
        try manager.requiredBackendCandidates(&fallback, &required_buf),
    );
}

test "required backend gates backend-specific fast paths" {
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = .cuda;
    manager.required_backend_invalid = false;
    try std.testing.expect(try manager.allowsDirectBackend(.cuda));
    try std.testing.expect(!try manager.allowsDirectBackend(.native));
    try std.testing.expect(try manager.allowsBackend(.cuda));
    try std.testing.expect(!try manager.allowsBackend(.native));

    manager.required_backend = null;
    try std.testing.expect(try manager.allowsDirectBackend(.native));

    manager.required_backend_invalid = true;
    try std.testing.expectError(error.InvalidRequiredBackend, manager.allowsDirectBackend(.native));
}

test "required backend policy admits compiled loading and rejects unavailable builds" {
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = null;
    manager.required_backend_invalid = false;
    try manager.validateRequiredBackendPolicy();

    manager.required_backend_invalid = true;
    try std.testing.expectError(
        error.InvalidRequiredBackend,
        manager.validateRequiredBackendPolicy(),
    );

    manager.required_backend_invalid = false;
    manager.required_backend = .pjrt;
    manager.native_call_policy = .in_process;
    if (BackendType.pjrt.available()) {
        try manager.validateRequiredBackendPolicy();
    } else try std.testing.expectError(error.RequiredBackendUnavailable, manager.validateRequiredBackendPolicy());

    manager.required_backend = .native;
    if (BackendType.native.available()) {
        try manager.validateRequiredBackendPolicy();
    } else {
        try std.testing.expectError(
            error.RequiredBackendUnavailable,
            manager.validateRequiredBackendPolicy(),
        );
    }
}

test "invalid required backend fails before model loading" {
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = null;
    manager.required_backend_invalid = true;
    try std.testing.expectError(error.InvalidRequiredBackend, manager.loadModel("/nonexistent/model"));
}

test "unavailable required backend does not fall back" {
    if (comptime build_options.enable_pjrt) return error.SkipZigTest;
    var manager = SessionManager.init(std.testing.allocator);
    manager.required_backend = .pjrt;
    manager.required_backend_invalid = false;
    manager.preferred_backends = &.{.native};
    try std.testing.expectError(error.RequiredBackendUnavailable, manager.loadModel("/nonexistent/model"));
}

test "failing required backend preserves its load error" {
    try std.testing.expectEqual(
        error.NoTensorStoreFound,
        backendLoadFailure(.native, error.NoTensorStoreFound),
    );
    try std.testing.expectEqual(
        error.RequiredBackendUnavailable,
        backendLoadFailure(.cuda, null),
    );
}

fn gpuEagerDenseMaxBytes() u64 {
    if (build_options.enable_wasm or !build_options.link_libc) return 1024 * 1024 * 1024;
    const value = std.c.getenv("ANTFLY_GPU_EAGER_DENSE_MAX_MB") orelse return 1024 * 1024 * 1024;
    const slice = std.mem.span(value);
    const mb = std.fmt.parseInt(u64, slice, 10) catch return 1024 * 1024 * 1024;
    return mb * 1024 * 1024;
}

fn shouldPreferBlasBeforeGpuForBytes(total_bytes: u64, max_eager_dense_bytes: u64) bool {
    return total_bytes == 0 or total_bytes > max_eager_dense_bytes;
}

fn shouldPreferBlasBeforeGpu(allocator: std.mem.Allocator, manifest: ?manifest_mod.ModelManifest) bool {
    if (build_options.enable_wasm) return false;
    const man = manifest orelse return false;
    if (man.model_type == .generator) return false;
    if (!man.usesGgufWeights()) return false;
    const gguf_path = man.gguf_path.?;
    const total_bytes = c_file.fileSize(allocator, gguf_path) catch return true;
    return shouldPreferBlasBeforeGpuForBytes(total_bytes, gpuEagerDenseMaxBytes());
}

fn shouldPreferNativeTextEncoder(man: manifest_mod.ModelManifest) bool {
    if (man.model_type != .embedder) return false;
    const artifact = man.nativeWeightArtifactKind() orelse return false;
    if (artifact != .safetensors and artifact != .sharded_safetensors) return false;
    return man.onnx_path != null and
        man.visual_model_path == null and
        man.audio_model_path == null and
        man.text_projection_path == null and
        man.visual_projection_path == null and
        man.audio_projection_path == null;
}

pub const bge_m3_metal_min_managed_embeddings_per_second: f64 = 1.0;

fn bgeM3MetalThroughputQualifies(raw: []const u8) bool {
    const measured = std.fmt.parseFloat(f64, raw) catch return false;
    return std.math.isFinite(measured) and
        measured >= bge_m3_metal_min_managed_embeddings_per_second;
}

fn bgeM3MetalQualified() bool {
    if (build_options.enable_wasm or !build_options.link_libc) return false;
    const value = std.c.getenv("ANTFLY_BGE_M3_METAL_MANAGED_EMBEDDINGS_PER_SECOND") orelse return false;
    return bgeM3MetalThroughputQualifies(std.mem.span(value));
}

test "BGE-M3 Metal qualification enforces measured managed throughput" {
    try std.testing.expect(!bgeM3MetalThroughputQualifies("true"));
    try std.testing.expect(!bgeM3MetalThroughputQualifies("0.999"));
    try std.testing.expect(bgeM3MetalThroughputQualifies("1.0"));
    try std.testing.expect(bgeM3MetalThroughputQualifies("4.25"));
}

fn shouldPreferNativeBgeM3(man: manifest_mod.ModelManifest) bool {
    return !bgeM3MetalQualified() and man.model_type == .embedder and
        std.mem.eql(u8, man.config_model_arch, "xlm-roberta") and
        man.bert_model_type == .roberta and
        man.bert_vocab_size == 250002 and man.hidden_size == 1024 and
        man.num_hidden_layers == 24 and man.num_attention_heads == 16 and
        man.intermediate_size == 4096 and man.max_position_embeddings == 8194;
}

fn effectiveBackendOrder(
    allocator: std.mem.Allocator,
    scratch: *[backend_order_capacity]BackendType,
    preferred: []const BackendType,
    manifest: ?manifest_mod.ModelManifest,
) []const BackendType {
    const prefer_blas_before_gpu = shouldPreferBlasBeforeGpu(allocator, manifest);
    if (manifest) |man| {
        if (shouldPreferNativeBgeM3(man)) {
            return reorderNativeAheadOfOtherBackends(scratch, preferred, true);
        }
        if (shouldPreferNativeTextEncoder(man)) {
            return reorderNativeAheadOfOtherBackends(scratch, preferred, true);
        }
        if (man.native_arch_hint == .layoutlmv3 and man.safetensors_path != null) {
            return reorderNativeAheadOfOtherBackends(scratch, preferred, prefer_blas_before_gpu);
        }
    }
    return effectiveBackendOrderForPreference(scratch, preferred, prefer_blas_before_gpu);
}

fn effectiveBackendOrderForPreference(
    scratch: *[backend_order_capacity]BackendType,
    preferred: []const BackendType,
    prefer_blas_before_gpu: bool,
) []const BackendType {
    if (!prefer_blas_before_gpu) return preferred;

    var has_gpu = false;
    var has_blas = false;
    for (preferred) |backend| {
        has_gpu = has_gpu or backend.usesGpuHostedSession();
        has_blas = has_blas or backend == .native;
    }
    if (!has_gpu or !has_blas) return preferred;

    var idx: usize = 0;

    for (preferred) |backend| {
        if (backend.usesGpuHostedSession() or backend == .native) continue;
        scratch[idx] = backend;
        idx += 1;
    }
    for (preferred) |backend| {
        if (!backend.usesGpuHostedSession()) continue;
        scratch[idx] = backend;
        idx += 1;
    }
    scratch[idx] = .native;
    idx += 1;
    return scratch[0..idx];
}

fn reorderNativeAheadOfOtherBackends(
    scratch: *[backend_order_capacity]BackendType,
    preferred: []const BackendType,
    prefer_blas_before_gpu: bool,
) []const BackendType {
    var idx: usize = 0;
    if (prefer_blas_before_gpu) {
        for (preferred) |backend| {
            if (backend == .native) {
                scratch[idx] = backend;
                idx += 1;
            }
        }
        for (preferred) |backend| {
            if (backend.usesGpuHostedSession()) {
                scratch[idx] = backend;
                idx += 1;
            }
        }
    } else {
        for (preferred) |backend| {
            if (backend.usesGpuHostedSession() or backend == .native) {
                scratch[idx] = backend;
                idx += 1;
            }
        }
    }
    for (preferred) |backend| {
        if (backend.usesGpuHostedSession() or backend == .native) continue;
        scratch[idx] = backend;
        idx += 1;
    }
    return scratch[0..idx];
}
test {
    _ = @import("tensor.zig");
    _ = @import("session.zig");
    _ = session_pool;
    _ = native;
    _ = activations;
    _ = metal_kv_storage;
    _ = session_factory;
    _ = imported_onnx_session;
}

test "shouldPreferBlasBeforeGpuForBytes prefers native only above eager dense threshold" {
    try std.testing.expect(shouldPreferBlasBeforeGpuForBytes(2 * 1024 * 1024 * 1024, 1024 * 1024 * 1024));
    try std.testing.expect(!shouldPreferBlasBeforeGpuForBytes(256 * 1024 * 1024, 1024 * 1024 * 1024));
}

test "effective backend order keeps gpu before native for large gguf generators" {
    const preferred = [_]BackendType{ .pjrt, .metal, .native };
    var scratch: [backend_order_capacity]BackendType = undefined;
    const manifest: manifest_mod.ModelManifest = .{
        .allocator = std.testing.allocator,
        .model_type = .generator,
        .gguf_path = "missing-large-generator.gguf",
    };
    const effective = effectiveBackendOrder(std.testing.allocator, &scratch, &preferred, manifest);
    try std.testing.expectEqualSlices(BackendType, &preferred, effective);
}

test "effective backend order handles four backend preference lists" {
    const preferred = [_]BackendType{ .cuda, .pjrt, .metal, .native };
    var scratch: [backend_order_capacity]BackendType = undefined;
    const effective = effectiveBackendOrderForPreference(&scratch, &preferred, true);
    try std.testing.expectEqualSlices(BackendType, &.{ .pjrt, .cuda, .metal, .native }, effective);
}

test "effective backend order preserves gpu preference for small gguf generators" {
    const preferred = [_]BackendType{ .pjrt, .metal, .native };
    var scratch: [backend_order_capacity]BackendType = undefined;
    const effective = effectiveBackendOrderForPreference(&scratch, &preferred, false);
    try std.testing.expectEqualSlices(BackendType, &preferred, effective);
}

test "effective backend order preserves order for non-gguf models" {
    const preferred = [_]BackendType{ .pjrt, .metal, .native };
    var scratch: [backend_order_capacity]BackendType = undefined;
    const manifest: manifest_mod.ModelManifest = .{
        .allocator = std.testing.allocator,
        .model_type = .generator,
        .safetensors_path = "dummy",
    };
    const effective = effectiveBackendOrder(std.testing.allocator, &scratch, &preferred, manifest);
    try std.testing.expectEqualSlices(BackendType, &preferred, effective);
}

test "unqualified BGE-M3 prefers native ahead of Metal" {
    const preferred = [_]BackendType{ .metal, .native };
    var scratch: [backend_order_capacity]BackendType = undefined;
    const manifest: manifest_mod.ModelManifest = .{
        .allocator = std.testing.allocator,
        .model_type = .embedder,
        .config_model_arch = "xlm-roberta",
        .bert_model_type = .roberta,
        .bert_vocab_size = 250002,
        .hidden_size = 1024,
        .num_hidden_layers = 24,
        .num_attention_heads = 16,
        .intermediate_size = 4096,
        .max_position_embeddings = 8194,
        .safetensors_path = "model.safetensors",
    };
    const effective = effectiveBackendOrder(std.testing.allocator, &scratch, &preferred, manifest);
    try std.testing.expectEqualSlices(BackendType, &.{ .native, .metal }, effective);
}

test "effective backend order prefers native layoutlmv3 before other backends" {
    const preferred = [_]BackendType{ .pjrt, .metal, .native };
    var scratch: [backend_order_capacity]BackendType = undefined;
    const manifest: manifest_mod.ModelManifest = .{
        .allocator = std.testing.allocator,
        .native_arch_hint = .layoutlmv3,
        .safetensors_path = "dummy",
    };
    const effective = effectiveBackendOrder(std.testing.allocator, &scratch, &preferred, manifest);
    try std.testing.expectEqualSlices(BackendType, &.{ .metal, .native, .pjrt }, effective);
}

test "backend names parse canonical values aliases and optional auto" {
    inline for (.{ "native", "metal", "cuda", "pjrt", "wasm" }) |name|
        try std.testing.expectEqual(std.meta.stringToEnum(BackendType, name).?, BackendType.parse(name).?);
    try std.testing.expectEqual(BackendType.pjrt, BackendType.parse("xla").?);
    try std.testing.expectEqual(BackendType.wasm, BackendType.parse("webgpu").?);
    try std.testing.expect(BackendType.parse("unknown") == null);
    try std.testing.expect(BackendType.parse("onnx") == null);
    try std.testing.expect(try BackendType.parseOptional(null) == null);
    try std.testing.expect(try BackendType.parseOptional("auto") == null);
    try std.testing.expectError(error.InvalidArguments, BackendType.parseOptional("unknown"));
}

test "PJRT admission runtime retains provider placement and physical device limits" {
    var manager = SessionManager{ .allocator = std.testing.allocator, .preferred_backends = &.{.pjrt}, .pjrt_memory_policy = .cpu };
    const cpu = try manager.resolveBackendRuntime(.pjrt);
    try std.testing.expect(!cpu.usesGpuHostedSession());
    manager.pjrt_memory_policy = .{ .cuda = .{ .capacity_bytes = 1024, .device_bytes = 4096, .unified_memory = true } };
    const gpu = try manager.resolveBackendRuntime(.pjrt);
    try std.testing.expect(gpu.usesGpuHostedSession());
    try std.testing.expectEqual(@as(usize, 1024), gpu.pjrt_memory_policy.?.cuda.capacity_bytes);
    const limits = gpu.memoryLimits(0);
    try std.testing.expect(limits.backend_limit_bytes <= 4096);
    try std.testing.expect(limits.combined_limit_bytes <= limits.host_limit_bytes);
    try std.testing.expect(!(try manager.resolveBackendRuntime(.native)).usesGpuHostedSession());
}

test "Gemma4 CUDA host PLE discounted loads cannot bypass manifest lease transfer" {
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    var pinned: ?memory.AdmissionLease = try controller.tryAcquire(.gpu, .{}, .{ .host_weight_bytes = 64 }, false);
    defer if (pinned) |*lease| lease.release();
    var manager = SessionManager{
        .allocator = std.testing.allocator,
        .preferred_backends = &.{.cuda},
        .cuda_load_options = .{ .host_lease = &pinned },
    };
    try std.testing.expectError(error.InvalidCudaState, manager.createDirectSession(.{ .path = "/never-opened.gguf", .kind = .gguf }, .cuda));
    try std.testing.expect(pinned != null);
    try std.testing.expectEqual(@as(usize, 64), controller.snapshot().host_weight_bytes);
}
