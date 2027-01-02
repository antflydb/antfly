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

//! Physical checkpoint preparation, fit/query qualification, snapshot and
//! restore. Context borrows the real model/backend owner and execution lane;
//! it has no tokenizer, task configuration or generation-pipeline dependency.
const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const ops = @import("../ops/ops.zig");
const gpt_mod = @import("../models/gpt.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const runtime = @import("../runtime/root.zig");
const activations = @import("../backends/activations.zig");
const execution_control = @import("../execution_control.zig");
const NativeDecodeState = @import("decode_state_runtime.zig").NativeDecodeState;
const native_kv_checkpoint = runtime.kv.attention_match_checkpoint;
const cuda_compute = if (build_options.enable_cuda) @import("../ops/cuda/cuda_compute.zig") else struct {};
const metal_compute = if (build_options.enable_metal) @import("../ops/metal_compute.zig") else struct {};
const metal_attention_match = if (build_options.enable_metal) @import("../ops/metal/attention_match.zig") else struct {};
const host_fit = runtime.kv.attention_match_host_fit;
/// The FP64 fit a build prepares checkpoints with: the CUDA device fit, or
/// the host fit (system BLAS and LAPACK) that Metal uses.
const FitSizing = if (build_options.enable_cuda) @import("../ops/cuda/attention_match_fit.zig").Fitter else host_fit.Fitter;
const fit_available = build_options.enable_cuda or host_fit.available;
const decoder_storage = @import("decoder_storage.zig");
const decoder_forward = @import("decoder_forward.zig");
const mtpProfileTimestamp = decoder_forward.profileTimestamp;
const mtpProfileElapsedNs = decoder_forward.profileElapsedNs;

const PrefillChunkPlan = runtime.scheduler.native_generate.PrefillChunkPlan;

/// Full-prompt admission funds the logical-position workspace. The restored
/// route retiles only the unprocessed suffix within that same budget.
pub fn planRestoredSuffix(
    allocator: std.mem.Allocator,
    admitted_plan: ?PrefillChunkPlan,
    prompt_tokens: usize,
    restored_tokens: usize,
) !PrefillChunkPlan {
    const admitted = admitted_plan orelse return error.InvalidPrefillChunkPlan;
    try admitted.validate();
    if (admitted.prompt_tokens != prompt_tokens or restored_tokens >= prompt_tokens)
        return error.InvalidPrefillChunkPlan;
    return PrefillChunkPlan.init(
        allocator,
        prompt_tokens - restored_tokens,
        @min(admitted.max_chunk_rows, 256),
        admitted.max_scratch_bytes,
        admitted.fairness,
        .fixed_ceiling,
    );
}

const writeF32LeFile = @import("../util/c_file.zig").writeF32LeFile;

pub const Context = struct {
    allocator: std.mem.Allocator,
    io: ?std.Io = null,
    backend: *const ops.ComputeBackend,
    model: *const gpt_mod.Config,
    kv_dtype: ?runtime.kv.pool.KvDType,
    identity: ?native_kv_checkpoint.Identity,
    routes: struct { graph_runtime: bool = false, compiled_partition: bool = false, draft: bool = false, prompt_cache: bool = false } = .{},
    execution: execution_control.ExecutionAccess = .{},
    work_control: runtime.kv.attention_match.Control = .{},
};

pub const AdmissionRequest = struct {
    prepare: bool,
    restoring: bool,
    scheduled: bool,
    has_media: bool,
    exact_hybrid: bool,
    compaction: bool,
    prompt_cache_requested: bool,
    speculation: bool,
};

fn hasForeignRoute(context: Context) bool {
    return context.routes.graph_runtime or context.routes.compiled_partition or context.routes.draft or context.routes.prompt_cache;
}

pub const AttentionMatchActivity = struct { attention_calls: usize, donor_appends: usize, invalid: bool };

/// The physical owner of a restored fitted cache: what checkpoint
/// admission, restore and its checks need from a backend. CUDA also
/// prepares (fits and exports) checkpoints; Metal restores them.
const Receiver = union(enum) {
    cuda: if (build_options.enable_cuda) *cuda_compute.CudaCompute else noreturn,
    metal: if (build_options.enable_metal) *metal_compute.MetalCompute else noreturn,

    fn of(cb: *const ops.ComputeBackend) ?Receiver {
        if (comptime build_options.enable_cuda) {
            if (cuda_compute.CudaCompute.attentionMatchReceiver(cb)) |compute| return .{ .cuda = compute };
        }
        if (comptime build_options.enable_metal) {
            if (metal_compute.MetalCompute.attentionMatchReceiver(cb)) |compute| return .{ .metal = compute };
        }
        return null;
    }

    /// Whether the backend fits and exports checkpoints, not only restores
    /// them. CUDA fits on the device; Metal fits on the host in FP64.
    fn prepares(self: Receiver) bool {
        return switch (self) {
            .cuda => true,
            .metal => host_fit.available,
        };
    }

    fn revision(self: Receiver, storage: *runtime.kv.storage_runtime.KvStorageRuntime) !u64 {
        return switch (self) {
            .cuda => |compute| if (comptime build_options.enable_cuda) cuda_compute.attentionMatchRevision(compute, storage) else unreachable,
            .metal => if (comptime build_options.enable_metal) metal_attention_match.revision(storage) else unreachable,
        };
    }

    fn activity(self: Receiver, storage: *runtime.kv.storage_runtime.KvStorageRuntime, sequence: runtime.kv.storage_runtime.SequenceId) !?AttentionMatchActivity {
        return switch (self) {
            .cuda => |compute| if (comptime !build_options.enable_cuda) unreachable else if (try cuda_compute.installedAttentionMatchActivity(compute, storage, sequence)) |value|
                .{ .attention_calls = value.attention_calls, .donor_appends = value.donor_appends, .invalid = value.invalid }
            else
                null,
            .metal => if (comptime !build_options.enable_metal) unreachable else if (try metal_attention_match.activity(storage, sequence)) |value|
                .{ .attention_calls = value.attention_calls, .donor_appends = value.donor_appends, .invalid = value.invalid }
            else
                null,
        };
    }

    /// Clone a fitted cache of `source` into the empty shadow `destination`;
    /// null when `source` holds exact paged rows. A fitted source needs a
    /// bias-aware consumer (`allow_fitted`).
    fn cloneInstalled(self: Receiver, destination: *runtime.kv.storage_runtime.KvStorageRuntime, source: *runtime.kv.storage_runtime.KvStorageRuntime, request: runtime.kv.device_clone.Request, allow_fitted: bool) !?runtime.kv.device_clone.Result {
        return switch (self) {
            .cuda => |compute| if (comptime !build_options.enable_cuda) unreachable else try cuda_compute.cloneInstalledAttentionMatch(compute, destination, source, request, if (allow_fitted) .bias_aware else .exact_only),
            .metal => blk: {
                if (comptime !build_options.enable_metal) unreachable;
                if (!allow_fitted and metal_attention_match.bindingFor(source) != null) return error.UnsupportedCompactionQueryRoute;
                break :blk try metal_attention_match.cloneInstalled(destination, source, request);
            },
        };
    }

    /// The fitted cache of `storage` as a checkpoint, or null for exact rows.
    fn snapshotInstalled(self: Receiver, storage: *runtime.kv.storage_runtime.KvStorageRuntime, allocator: std.mem.Allocator, request: runtime.kv.attention_match_snapshot.Request) !?native_kv_checkpoint.Owned {
        return switch (self) {
            .cuda => |compute| if (comptime !build_options.enable_cuda) unreachable else try cuda_compute.snapshotInstalledAttentionMatch(compute, storage, allocator, request),
            .metal => if (comptime !build_options.enable_metal) unreachable else try metal_attention_match.snapshotInstalled(storage, allocator, request),
        };
    }

    /// Upload `saved` and install it on the fresh owner of `sequence`.
    /// `append_tokens` bounds the request's appends (prompt suffix and
    /// generated tokens), which sizes a backend with fixed capacity.
    fn restore(self: Receiver, allocator: std.mem.Allocator, storage: *runtime.kv.storage_runtime.KvStorageRuntime, sequence: runtime.kv.storage_runtime.SequenceId, saved: native_kv_checkpoint.State, append_tokens: usize, expected_revision: u64, control: runtime.kv.attention_match.Control, diagnostic_only: bool) !void {
        const limits: native_kv_checkpoint.Limits = native_kv_checkpoint.serving_limits;
        switch (self) {
            .cuda => |compute| {
                if (comptime !build_options.enable_cuda) unreachable;
                const device_storage = @import("../ops/cuda/attention_match_storage.zig");
                const backend: device_storage.Backend = .{ .allocator = allocator, .context = &compute.ctx, .precision = .f16, .limits = limits };
                const bound = @min(compute.ctx.device_allocations.snapshot().limit, 18 * 1024 * 1024 * 1024);
                var uploaded: ?device_storage.DeviceState = try backend.upload(saved, bound, control);
                defer if (uploaded) |*device| device.deinit();
                try cuda_compute.restoreAttentionMatch(compute, storage, sequence, &uploaded, saved.tokens.len, expected_revision, bound, control, .{ .diagnostic_only = diagnostic_only });
            },
            .metal => |compute| {
                if (comptime !build_options.enable_metal) unreachable;
                const raw = compute.provider_impl.raw_decode_runtime orelse return error.UnsupportedAttentionMatchRoute;
                var uploaded: ?metal_attention_match.DeviceState = try metal_attention_match.DeviceState.upload(allocator, raw, saved, .f16, limits, append_tokens, control);
                defer if (uploaded) |*device| device.deinit();
                try metal_attention_match.restore(storage, sequence, &uploaded, saved.tokens.len, expected_revision, control, diagnostic_only);
            },
        }
    }
};

fn supportsPhysicalRoute(context: Context, prepare: bool) bool {
    const receiver = Receiver.of(context.backend) orelse return false;
    if (prepare and !receiver.prepares()) return false;
    return context.kv_dtype == .f16 and context.model.family == .gemma and
        context.model.usesGemma4Channels() and !context.model.gemma4_mtp_assistant and !hasForeignRoute(context);
}

/// Validate the loaded route before tokenization, allocation or KV mutation.
pub fn validateAdmission(context: Context, request: AdmissionRequest) !void {
    if (!supportsPhysicalRoute(context, request.prepare) or context.identity == null or
        request.prepare == request.restoring or request.scheduled or request.has_media or !request.exact_hybrid or
        request.compaction or request.prompt_cache_requested or request.speculation)
        return error.UnsupportedAttentionMatchRoute;
}

fn resolveDonorGeometry(model: *const gpt_mod.Config, donors: anytype, layer_donors: []u32) !usize {
    if (model.num_hidden_layers > donors.len or model.num_hidden_layers > layer_donors.len)
        return error.UnsupportedKvSnapshotLayout;

    var count: usize = 0;
    for (0..model.num_hidden_layers) |layer| {
        const geometry = try model.kvDonorGeometry(layer);
        if (geometry.donor_layer == layer) {
            const Donor = @TypeOf(donors[count]);
            var donor: Donor = undefined;
            donor.layer = @intCast(layer);
            donor.heads = geometry.num_kv_heads;
            donor.dim = geometry.head_dim;
            if (@hasField(Donor, "window"))
                donor.window = if (geometry.sliding) model.sliding_window else 0;
            donors[count] = donor;
            layer_donors[layer] = @intCast(count);
            count += 1;
        } else {
            // Earlier entries are initialized in layer order. A borrower
            // must name a physical donor directly, without an alias chain.
            if (geometry.donor_layer >= layer) return error.UnsupportedKvSnapshotLayout;
            const donor_index = layer_donors[geometry.donor_layer];
            if (donors[donor_index].layer != geometry.donor_layer) return error.UnsupportedKvSnapshotLayout;
            layer_donors[layer] = donor_index;
        }
    }
    return count;
}

/// The query capture's consumers: every global-attention layer, reading
/// its donor's heads.
fn queryConsumers(model: *const gpt_mod.Config, donors: []const runtime.kv.device_clone.Donor, layer_donors: []const u32, consumers: *[256]runtime.kv.attention_match_queries.Consumer) usize {
    var count: usize = 0;
    for (layer_donors, 0..) |donor_index, layer| {
        if (model.layerUsesSlidingAttention(layer)) continue;
        const donor = donors[donor_index];
        consumers[count] = .{
            .layer = @intCast(layer),
            .donor = donor.layer,
            .query_heads = model.num_attention_heads,
            .kv_heads = donor.heads,
            .dim = donor.dim,
        };
        count += 1;
    }
    return count;
}

pub fn validateAppendCapacity(prompt_tokens: usize, append_tokens: usize) !void {
    if (prompt_tokens > native_kv_checkpoint.max_context_tokens or
        append_tokens > native_kv_checkpoint.max_context_tokens - prompt_tokens)
        return error.KvCheckpointAppendLimit;
}

/// The native checkpoint request owns its output until the transport finishes.
/// A savings rejection returns an exact checkpoint with an explicit outcome.
pub const PrepareRequest = struct {
    // Keep HTTP admission and the engine's enforced fitting bound identical,
    // with this ceiling above the request-specific geometry plan. Query capture
    // and transfer buffers remain separately reserved. Process RSS is also gated.
    pub const max_transient_host_bytes: usize = 3840 * 1024 * 1024;
    /// Transfer buffers plus the query capture's floor. A model whose
    /// capture needs more than the floor reserves its geometry's peak
    /// (`queryHostBytes`) instead.
    pub const auxiliary_host_bytes: usize = transfer_host_bytes + query_floor_bytes;
    pub const transfer_host_bytes: usize = 64 * 1024 * 1024;
    pub const query_floor_bytes: usize = 64 * 1024 * 1024;
    /// Hard ceiling on one capture's host peak.
    pub const max_query_host_bytes: usize = 512 * 1024 * 1024;

    /// Host peak of capturing queries for `consumers` (their values, batch
    /// records and one backend capture materialization), bounded by the
    /// hard ceiling rather than the collector's default.
    pub fn queryHostBytes(consumers: []const runtime.kv.attention_match_queries.Consumer, source_tokens: usize, repeat_tokens: usize, options: runtime.kv.attention_match_queries.Options) !usize {
        var unbounded = options;
        unbounded.max_bytes = max_query_host_bytes;
        return runtime.kv.attention_match_queries.peakBytes(consumers, source_tokens, repeat_tokens, unbounded);
    }
    pub const fit_workers: usize = 4;
    pub const collection_options: runtime.kv.attention_match_queries.Options = .{ .samples_per_consumer = 320 };
    pub const max_repeat_tokens: usize = 512;

    pub const HostPlan = struct { fit_bytes: usize, reservation_bytes: usize, source_bytes: usize, head_workspace_bytes: usize, workers: usize, query_bytes: usize = 0 };

    pub fn fittingOptions() runtime.kv.attention_match_engine.Options {
        return .{
            .storage_precision = .f16,
            .checkpoint_limits = native_kv_checkpoint.serving_limits,
            .prefix_rows = 128,
            .chunk_rows = 1024,
            .min_retention_divisor = 2,
            .validation = .whole_head,
            .fit = .{ .target_rows = 1, .selection = .residual_omp, .mass_solver = .active_set },
        };
    }

    /// Exact-prefix preparation only. Admission uses the same per-head sizing
    /// as fitting, including the largest worker and a full-size fallback cache.
    /// Existing compacted states must use their own coverage-aware planner.
    pub fn hostPlan(config: gpt_mod.Config, tokens: usize, encoding: runtime.kv.attention_match_checkpoint.Encoding) !HostPlan {
        if (comptime !fit_available) return error.UnsupportedCompactionQueryRoute;
        if (config.family != .gemma or !config.usesGemma4Channels() or
            config.num_hidden_layers == 0 or config.num_hidden_layers > 256)
            return error.UnsupportedCompactionQueryModel;
        if (tokens < 2 or tokens > native_kv_checkpoint.max_context_tokens) return error.CompactionQueryLimit;
        const engine = runtime.kv.attention_match_engine;
        const snapshot = runtime.kv.attention_match_snapshot;
        const Fitter = FitSizing;
        var options = fittingOptions();
        options.rotated4_checkpoint = encoding == .rotated4;
        // Reserve for the largest bounded retry, even when 4:1 succeeds.
        options.retention_divisor = options.min_retention_divisor.?;
        var donors: [256]snapshot.Donor = undefined;
        var mapping: [256]u32 = undefined;
        const count = try resolveDonorGeometry(&config, &donors, &mapping);
        var heads: usize = 0;
        const source_bytes = try snapshot.geometryBytes(tokens, config.vocab_size, mapping[0..config.num_hidden_layers], donors[0..count], options.checkpoint_limits);
        const samples = @min(@min(tokens, max_repeat_tokens), collection_options.samples_per_consumer);
        const heldout = (samples - 1) / collection_options.heldout_stride + 1;
        var maximum: usize = 0;
        for (donors[0..count], 0..) |donor, di| {
            if (donor.window != 0) continue;
            heads = try std.math.add(usize, heads, donor.heads);
            const old_rows = tokens - @min(tokens, options.recent_rows);
            const prefix = @min(tokens, options.prefix_rows);
            if (old_rows <= prefix or old_rows - prefix < 2) continue;
            var target = tokens - old_rows + prefix;
            var offset = prefix;
            while (offset < old_rows) {
                const rows = @min(options.chunk_rows, old_rows - offset);
                target = try std.math.add(usize, target, try std.math.divCeil(usize, rows, options.retention_divisor));
                offset += rows;
            }
            if (target == tokens) continue;
            var consumers: usize = 0;
            for (mapping[0..config.num_hidden_layers]) |mapped| if (mapped == di) {
                consumers += 1;
            };
            if (config.num_attention_heads == 0 or config.num_attention_heads % donor.heads != 0) return error.InvalidCompactionQueries;
            const width = try std.math.mul(usize, try std.math.mul(usize, consumers, config.num_attention_heads / donor.heads), donor.dim);
            const workspace = try Fitter.headHostWorkspace(tokens, target, @min(old_rows - prefix, options.chunk_rows), try std.math.mul(usize, width, samples - heldout), try std.math.mul(usize, width, heldout), donor.dim, options);
            if (workspace.solver_bytes > options.fit.max_workspace_bytes) return error.CompactionWorkspaceLimit;
            maximum = @max(maximum, workspace.bytes);
        }
        const resident = try engine.parallelResidentBytes(source_bytes, heads);
        if (resident > max_transient_host_bytes) return error.CompactionWorkspaceLimit;
        const workers = if (maximum == 0) fit_workers else @min(fit_workers, (max_transient_host_bytes - resident) / maximum);
        if (workers == 0) return error.CompactionWorkspaceLimit;
        const fit_bytes = try engine.parallelHostBytes(source_bytes, heads, maximum, workers);
        if (fit_bytes > max_transient_host_bytes) return error.CompactionWorkspaceLimit;
        var consumers: [256]runtime.kv.attention_match_queries.Consumer = undefined;
        var clone_donors: [256]runtime.kv.device_clone.Donor = undefined;
        var clone_mapping: [256]u32 = undefined;
        const clone_count = try resolveDonorGeometry(&config, &clone_donors, &clone_mapping);
        const consumer_count = queryConsumers(&config, clone_donors[0..clone_count], clone_mapping[0..config.num_hidden_layers], &consumers);
        const query_bytes = try queryHostBytes(consumers[0..consumer_count], tokens, @min(tokens, max_repeat_tokens), collection_options);
        const reservation = try std.math.add(usize, try std.math.add(usize, fit_bytes, transfer_host_bytes), @max(query_floor_bytes, query_bytes));
        return .{ .fit_bytes = fit_bytes, .reservation_bytes = reservation, .source_bytes = source_bytes, .head_workspace_bytes = maximum, .workers = workers, .query_bytes = query_bytes };
    }

    planned_fit_host_bytes: ?usize = null,
    planned_fit_workers: ?usize = null,

    encoding: runtime.kv.attention_match_checkpoint.Encoding = .f16,
    minimum_savings_ratio: f64 = 1.5,
    validation_workers: usize = 1,
    result: ?Result = null,
    pub const Result = struct {
        checkpoint: runtime.kv.attention_match_checkpoint.Owned,
        outcome: enum { compacted, unchanged_insufficient_savings },
        stats: runtime.kv.attention_match_engine.Stats,
        source_host_bytes: usize,
        query_ns: u64,
        snapshot_ns: u64,
        fit_ns: u64,
    };
    pub fn deinit(self: *@This()) void {
        if (self.result) |*result| result.checkpoint.deinit();
        self.result = null;
    }
};

pub const QueryOptions = struct {
    prefix_mode: enum { clone, replay } = .clone,
    repeat_mode: enum { reference, exact, exact_split } = .reference,
    stats: ?*QueryStats = null,
    collection: runtime.kv.attention_match_queries.Options = .{},
    chunk_size: usize = 256,
    /// Experimental bounded repeat: append only this many suffix tokens to
    /// the complete cloned/replayed prefix. Queries still come from a real
    /// forward at future positions. Null preserves full-repeat semantics.
    max_repeat_tokens: ?usize = null,
    /// Select prefix-wide study passages within the same repeat budget.
    representative_repeat: bool = false,
    max_source_tokens: usize = native_kv_checkpoint.max_context_tokens,
    /// Additional shadow KV capacity, including growth copies. Activations
    /// still use the backend's observed request allocation budget.
    max_shadow_kv_bytes: usize = 4 * 1024 * 1024 * 1024,
};

pub const QueryStats = struct {
    ragged_repeat_calls: usize = 0,
    prefix_ns: u64 = 0,
    repeat_ns: u64 = 0,
    repeat_kernel_launches: usize = 0,
    split_kernel_launches: usize = 0,
    scratch_bytes: usize = 0,
    setup_ns: u64 = 0,
    cleanup_ns: u64 = 0,
    cloned_bytes: usize = 0,
    shadow_allocation_bound_bytes: usize = 0,
};

/// Diagnostic sink deliberately cannot publish a checkpoint. The probe has
/// no loader-authenticated artifact identity and must never produce an
/// importable attachment. It exercises the bounded portable encoder only.
const ProbeSink = struct {
    bytes: usize = 0,
    pub fn writeAll(self: *@This(), data: []const u8) !void {
        self.bytes = try std.math.add(usize, self.bytes, data.len);
    }
};

pub const FitOptions = struct {
    cycle: ?usize = null,
    minimum_savings: ?f64 = null,
    checkpoint_roundtrip: bool = false,
    prepare_request: ?*PrepareRequest = null,
    /// Appends a diagnostic install must admit after it (a backend with
    /// fixed capacity sizes the installed cache from it).
    install_append_tokens: ?usize = null,
};

/// Address-stable private cache owner. Initialize only at its final address:
/// state, storage and device hooks borrow pointers into this object.
pub const Shadow = struct {
    manager: ?runtime.kv.manager.KvManager = null,
    storage: ?runtime.kv.storage_runtime.KvStorageRuntime = null,
    state: ?NativeDecodeState = null,

    pub fn deinit(self: *@This()) void {
        if (self.state) |*state| state.deinit();
        if (self.storage) |*storage| storage.deinit();
        if (self.manager) |*manager| manager.deinit();
        self.* = .{};
    }

    pub fn initEmpty(self: *@This(), runner: *Runtime) !void {
        if (self.manager != null or self.storage != null or self.state != null) return error.InvalidCompactionProbe;
        const dtype = runner.context.kv_dtype orelse return error.UnsupportedCompactionQueryDType;
        // Provisioning needs only a device KV owner (initUnderExecution checks
        // the backend kind); restoring into it checks the receiver.
        if (dtype != .f16) return error.UnsupportedCompactionQueryRoute;
        var execution_scope = try runner.context.execution.acquireScope();
        defer if (execution_scope) |*scope| scope.deinit();
        try self.initUnderExecution(runner, dtype);
    }

    /// Provision the private owner in its final location while the caller
    /// holds the model execution scope. Cleanup precedes scope retirement.
    fn initUnderExecution(self: *@This(), runner: *Runtime, dtype: runtime.kv.pool.KvDType) !void {
        std.debug.assert(self.manager == null and self.storage == null and self.state == null);
        // Refuse a backend without a device KV owner before any allocation.
        const backend: runtime.kv.pool.BackendKind = switch (runner.context.backend.kind()) {
            .cuda => .cuda,
            .metal => .metal,
            else => return error.UnsupportedCompactionQueryRoute,
        };
        self.manager = runtime.kv.manager.KvManager.init(runner.context.allocator);
        errdefer self.deinit();
        const config = decoder_storage.checkpointPool(backend, dtype, runner.context.model.*);
        const pool = try self.manager.?.addPool(config);
        self.storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(runner.context.allocator, config);
        try runner.context.backend.provisionKvDeviceWriteHook(&self.storage.?);
        self.state = NativeDecodeState.initPaged(runner.context.allocator, &self.manager.?, pool, null);
        self.state.?.kv_storage = &self.storage.?;
        self.state.?.configureForGptConfig(runner.context.model.*);
        self.state.?.allow_swa_ring = false;
    }

    const CloneResult = struct {
        result: runtime.kv.device_clone.Result,
        fitted: bool,
    };

    /// The caller holds the model execution scope and owns the reserved
    /// destination. A fitted prefix needs a bias-aware reference consumer.
    fn clonePrefix(
        self: *@This(),
        runner: *Runtime,
        source: *runtime.kv.storage_runtime.KvStorageRuntime,
        request: runtime.kv.device_clone.Request,
        allow_fitted: bool,
        missing_source_hook: error{ UnsupportedCompactionQueryRoute, DeviceKvCloneUnsupported },
    ) !CloneResult {
        const destination = &self.storage.?;
        const hook = destination.device_write_hook orelse return error.UnsupportedCompactionQueryRoute;
        if (Receiver.of(runner.context.backend)) |receiver| {
            if (try receiver.cloneInstalled(destination, source, request, allow_fitted)) |result|
                return .{ .result = result, .fitted = true };
        }
        const result = try hook.cloneExactPrefix(source.device_write_hook orelse return missing_source_hook, request);
        return .{ .result = result, .fitted = false };
    }

    pub fn init(self: *@This(), runner: *Runtime, source: *const NativeDecodeState, capacity: usize) !void {
        if (self.manager != null or self.storage != null or self.state != null) return error.InvalidCompactionProbe;
        const dtype = runner.context.kv_dtype orelse return error.UnsupportedCompactionQueryDType;
        if (Receiver.of(runner.context.backend) == null or dtype != .f16 or !source.isPaged() or source.isKvCompacted()) return error.UnsupportedCompactionQueryRoute;
        const source_storage = source.kv_storage orelse return error.UnsupportedCompactionQueryRoute;
        const view = source.kv_view orelse return error.UnsupportedCompactionQueryRoute;
        if (view.position_offset != 0 or view.token_count != source.total_tokens or source.sequence_id != view.sequence_id or capacity < source.total_tokens or capacity > native_kv_checkpoint.max_context_tokens) return error.InvalidCompactionProbe;
        var donors: [256]runtime.kv.device_clone.Donor = undefined;
        if (runner.context.model.num_hidden_layers > donors.len) return error.UnsupportedCompactionQueryRoute;
        var layer_donors: [256]u32 = undefined;
        const donor_count = try resolveDonorGeometry(runner.context.model, &donors, &layer_donors);
        var execution_scope = try runner.context.execution.acquireScope();
        defer if (execution_scope) |*scope| scope.deinit();
        try self.initUnderExecution(runner, dtype);
        errdefer self.deinit();
        if (self.storage.?.device_write_hook == null) return error.UnsupportedCompactionQueryRoute;
        try self.state.?.notePrefill(source.total_tokens);
        const clone_request: runtime.kv.device_clone.Request = .{
            .source_sequence = view.sequence_id,
            .destination_sequence = self.state.?.sequence_id.?,
            .tokens = source.total_tokens,
            .capacity = std.mem.alignForward(usize, capacity, 16),
            .page_size = self.storage.?.storage.config.page_size_tokens,
            .source_blocks = view.logical_blocks orelse return error.UnsupportedDeviceKvCloneLayout,
            .destination_blocks = self.state.?.kv_block_ids.items,
            .donors = donors[0..donor_count],
            .max_bytes = 4 * 1024 * 1024 * 1024,
            .check_ctx = runner,
            .check_fn = checkAttentionMatchQueryWork,
        };
        _ = try self.clonePrefix(runner, source_storage, clone_request, true, error.UnsupportedCompactionQueryRoute);
    }
};

pub const Runtime = struct {
    context: Context,
    /// Bounded numerical reproducer, not a resumable KV checkpoint. Layout is
    /// LE f32: [version, rows, dim, train_rows, heldout_rows, scale], K,V,Qtrain,Qheldout.
    fn dumpAttentionMatchFitFixture(self: *Runtime, state: runtime.kv.attention_match_checkpoint.State, queries: *runtime.kv.attention_match_queries.Collector) !void {
        const path = platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_FIXTURE") orelse return;
        if (path.len == 0 or state.logical_length <= 2049) return;
        var dumped: usize = 0;
        for (state.donors, 0..) |donor, donor_index| {
            if (donor.window != 0) continue;
            for (donor.heads, 0..) |head, head_index| {
                const rows: usize = if (platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_FIXTURE_FULL_HEAD")) head.positions.len else @intCast(@min(512, state.logical_length - 2048));
                var train: usize = 0;
                var heldout: usize = 0;
                const group = self.context.model.num_attention_heads / donor.heads.len;
                for (queries.batches) |batch| {
                    if (state.layer_donors[batch.consumer_layer] != donor_index or batch.query_head / group != head_index) continue;
                    train += batch.train.len;
                    heldout += batch.heldout.len;
                }
                const count = 6 + rows * head.dim * 2 + train + heldout;
                if (count > 40 * 1024 * 1024) return error.CompactionWorkspaceLimit;
                const values = try self.context.allocator.alloc(f32, count);
                defer self.context.allocator.free(values);
                values[0..6].* = .{ 1, @floatFromInt(rows), @floatFromInt(head.dim), @floatFromInt(train / head.dim), @floatFromInt(heldout / head.dim), 1.0 / @sqrt(@as(f32, @floatFromInt(head.dim))) };
                @memcpy(values[6..][0 .. rows * head.dim], head.keys[0 .. rows * head.dim]);
                @memcpy(values[6 + rows * head.dim ..][0 .. rows * head.dim], head.values[0 .. rows * head.dim]);
                var offset = 6 + rows * head.dim * 2;
                for (queries.batches) |batch| {
                    if (state.layer_donors[batch.consumer_layer] != donor_index or batch.query_head / group != head_index) continue;
                    @memcpy(values[offset..][0..batch.train.len], batch.train);
                    offset += batch.train.len;
                }
                for (queries.batches) |batch| {
                    if (state.layer_donors[batch.consumer_layer] != donor_index or batch.query_head / group != head_index) continue;
                    @memcpy(values[offset..][0..batch.heldout.len], batch.heldout);
                    offset += batch.heldout.len;
                }
                const destination = if (dumped == 0) try self.context.allocator.dupe(u8, path) else try std.fmt.allocPrint(self.context.allocator, "{s}.layer{d}.head{d}.f32", .{ path, donor.layer, head_index });
                defer self.context.allocator.free(destination);
                try writeF32LeFile(self.context.allocator, self.context.io orelse return error.MissingIo, destination, values);
                std.log.info("attention_match_fit_fixture donor_layer={d} head={d} rows={d} train_rows={d} heldout_rows={d}", .{ donor.layer, head_index, rows, train / head.dim, heldout / head.dim });
                dumped += 1;
                if (!platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_FIXTURE_ALL_HEADS")) return;
            }
        }
        std.log.info("attention_match_fit_fixture_complete heads={d}", .{dumped});
    }

    /// Restore a bounded, decoded checkpoint into a new request owner. The
    /// loaded model supplies identity and geometry; the uploaded header never
    /// grants compatibility. The caller supplies the complete rendered prompt.
    /// Returned logits belong to the caller and represent the saved boundary.
    pub fn validateAttentionMatchResume(self: *Runtime, saved: runtime.kv.attention_match_checkpoint.State, full_prompt: []const u32, max_new_tokens: usize) !void {
        const checkpoint = runtime.kv.attention_match_checkpoint;
        const resume_contract = runtime.kv.attention_match_resume;
        if (self.context.model.num_hidden_layers == 0 or self.context.model.num_hidden_layers > 256) return error.UnsupportedAttentionMatchRoute;
        if (max_new_tokens == 0) return error.KvCheckpointAppendLimit;
        try validateAppendCapacity(full_prompt.len, max_new_tokens);
        const identity = self.context.identity orelse return error.UnsupportedKvIdentity;
        const limits: checkpoint.Limits = native_kv_checkpoint.serving_limits;
        const control = self.context.work_control;
        var donors: [256]resume_contract.Geometry = undefined;
        var mapping: [256]u32 = undefined;
        const count = try resolveDonorGeometry(self.context.model, &donors, &mapping);
        _ = try resume_contract.validateWithControl(saved, .{ .identity = identity, .vocab_size = self.context.model.vocab_size, .max_logical_tokens = native_kv_checkpoint.max_context_tokens, .max_appended_tokens = 8192, .layer_donors = mapping[0..self.context.model.num_hidden_layers], .donors = donors[0..count] }, full_prompt, limits, control);
        _ = try runtime.kv.attention_match_device_bytes.allocationBytesWithControl(saved, .f16, limits, control);
    }

    pub fn restoreAttentionMatchState(self: *Runtime, saved: runtime.kv.attention_match_checkpoint.State, full_prompt: []const u32, max_new_tokens: usize, diagnostic_only: bool, destination: *NativeDecodeState) ![]f32 {
        if (!supportsPhysicalRoute(self.context, false) or !destination.isPaged() or destination.isKvCompacted() or destination.total_tokens != 0 or destination.sequence_id != null or
            self.context.model.num_hidden_layers == 0 or self.context.model.num_hidden_layers > 256)
            return error.UnsupportedAttentionMatchRoute;
        try self.validateAttentionMatchResume(saved, full_prompt, max_new_tokens);
        const control = self.context.work_control;
        const logits = try self.context.allocator.dupe(f32, saved.logits);
        errdefer self.context.allocator.free(logits);
        var execution_scope = try self.context.execution.acquireScope();
        defer if (execution_scope) |*scope| scope.deinit();
        const receiver = Receiver.of(self.context.backend) orelse return error.UnsupportedAttentionMatchRoute;
        const storage = destination.kv_storage orelse return error.UnsupportedAttentionMatchRoute;
        if (storage.sequences.items.len != 0 or storage.storage.config.store_cpu_bytes) return error.UnsupportedAttentionMatchRoute;
        const revision = try receiver.revision(storage);
        try control.check();
        // This request owner is disposable on any failure. Metadata establishes
        // the original logical positions without forwarding or replaying tokens.
        destination.allow_swa_ring = false;
        try destination.notePrefill(saved.tokens.len);
        const append_tokens = full_prompt.len - saved.tokens.len + max_new_tokens;
        try receiver.restore(self.context.allocator, storage, destination.sequence_id orelse return error.InvalidCompactionProbe, saved, append_tokens, revision, control, diagnostic_only);
        if (!diagnostic_only) std.log.info("attention_match_resume backend={s} restored_tokens={d} prompt_tokens={d} max_new_tokens={d} replayed_tokens=0", .{ @tagName(receiver), saved.tokens.len, full_prompt.len, max_new_tokens });
        return logits;
    }

    /// Private end-to-end portable restore check. Compare a fresh imported owner
    /// against an independent clone of the fitted cache, without replaying its
    /// prefix or mutating the live request. This checks restore parity, not the
    /// lossy fit's quality against original full KV (qualified separately).
    pub fn verifyRestoredAttentionMatch(self: *Runtime, tokens: []const i64, logits: []const f32, source: *const NativeDecodeState) !void {
        if (tokens.len >= native_kv_checkpoint.max_context_tokens or tokens.len != source.total_tokens) return error.InvalidCompactionProbe;
        const answer_limit = @min(@as(usize, 16), native_kv_checkpoint.max_context_tokens - tokens.len);
        const checkpoint = runtime.kv.attention_match_checkpoint;
        const receiver = Receiver.of(self.context.backend) orelse return error.UnsupportedAttentionMatchRoute;
        const source_storage = source.kv_storage orelse return error.UnsupportedAttentionMatchRoute;
        const source_revision = try receiver.revision(source_storage);
        const source_sequence = source.sequence_id orelse return error.UnsupportedAttentionMatchRoute;
        const identity = self.context.identity orelse return error.UnsupportedKvIdentity;
        const limits: checkpoint.Limits = native_kv_checkpoint.serving_limits;
        const control = self.context.work_control;
        const ids = try self.context.allocator.alloc(u32, tokens.len);
        defer self.context.allocator.free(ids);
        for (ids, tokens) |*id, token| id.* = std.math.cast(u32, token) orelse return error.InvalidCompactionProbe;
        var saved = blk: {
            var execution_scope = try self.context.execution.acquireScope();
            defer if (execution_scope) |*scope| scope.deinit();
            if ((try receiver.activity(source_storage, source_sequence)) == null) return error.UnsupportedAttentionMatchRoute;
            break :blk try self.snapshotAttentionMatchState(ids, logits, source, identity, limits, 2 * 1024 * 1024 * 1024);
        };
        defer saved.deinit();
        // Rotated rows retain an immutable codec representation. The parity
        // probe must exercise its real wire format rather than discard it.
        const encoding: checkpoint.Encoding = encoding: {
            for (saved.state.donors) |donor| for (donor.heads) |head| {
                if (head.compressed.spans.len != 0) break :encoding .rotated4;
            };
            break :encoding .f32;
        };
        const encoded = try checkpoint.encodeWithEncoding(self.context.allocator, saved.state, limits, encoding, control);
        defer self.context.allocator.free(encoded);
        var restored = try checkpoint.decodeWithControl(self.context.allocator, encoded, identity, limits, control);
        defer restored.deinit();
        var clone: Shadow = .{};
        // init must use cloneInstalledAttentionMatch when its source is fitted.
        try clone.init(self, source, tokens.len + answer_limit);
        defer clone.deinit();
        var fresh: Shadow = .{};
        try fresh.initEmpty(self);
        defer fresh.deinit();
        var clone_logits = try self.context.allocator.dupe(f32, logits);
        defer self.context.allocator.free(clone_logits);
        var fresh_logits = try self.restoreAttentionMatchState(restored.state, ids, answer_limit, true, &fresh.state.?);
        defer self.context.allocator.free(fresh_logits);
        var comparisons: usize = 0;
        var appended: usize = 0;
        for (0..answer_limit) |_| {
            try checkAttentionMatchQueryWork(self);
            if (!std.mem.eql(u8, std.mem.sliceAsBytes(clone_logits), std.mem.sliceAsBytes(fresh_logits))) return error.KvCheckpointResumeMismatch;
            const chosen = activations.argmax(clone_logits);
            comparisons += 1;
            if (self.context.model.isEosToken(chosen)) break;
            const next: [1]i64 = .{@intCast(chosen)};
            const next_clone = try self.appendAttentionMatchProbeTokens(&clone.state.?, &next);
            self.context.allocator.free(clone_logits);
            clone_logits = next_clone;
            const next_fresh = try self.appendAttentionMatchProbeTokens(&fresh.state.?, &next);
            self.context.allocator.free(fresh_logits);
            fresh_logits = next_fresh;
            appended += 1;
        }
        if (!std.mem.eql(u8, std.mem.sliceAsBytes(clone_logits), std.mem.sliceAsBytes(fresh_logits))) return error.KvCheckpointResumeMismatch;
        if (source.total_tokens != tokens.len or source.sequence_id != source_sequence or
            try receiver.revision(source_storage) != source_revision) return error.CompactionSourceChanged;
        const activity = (try receiver.activity(&fresh.storage.?, fresh.state.?.sequence_id.?)) orelse return error.InvalidCompactionProbe;
        if (activity.invalid or fresh.state.?.total_tokens != tokens.len + appended or clone.state.?.total_tokens != fresh.state.?.total_tokens or
            (appended > 0 and (activity.attention_calls == 0 or activity.donor_appends == 0))) return error.KvCheckpointResumeMismatch;
        std.log.info("attention_match_restore wire_version={d} source_tokens={d} logical_tokens={d} greedy_comparisons={d} appended_tokens={d} attention_calls={d} donor_appends={d} checkpoint_roundtrip=1 fresh_owner=1 replayed_tokens=0 bitwise_logits=1 source_unchanged=1 invalid=0", .{ encoding.wireVersion(), tokens.len, fresh.state.?.total_tokens, comparisons, appended, activity.attention_calls, activity.donor_appends });
    }

    pub fn prepareNativeCheckpoint(self: *Runtime, request: *PrepareRequest, tokens: []const i64, logits: []const f32, source: *const NativeDecodeState) !void {
        if (request.result != null or !std.math.isFinite(request.minimum_savings_ratio) or request.minimum_savings_ratio <= 1 or request.minimum_savings_ratio > 4 or request.validation_workers != 1)
            return error.InvalidNativeCheckpointRequest;
        const plan = try PrepareRequest.hostPlan(self.context.model.*, tokens.len, request.encoding);
        if (request.planned_fit_host_bytes) |admitted| {
            if (admitted != plan.fit_bytes) return error.InvalidNativeCheckpointRequest;
        }
        request.planned_fit_host_bytes = plan.fit_bytes;
        if (request.planned_fit_workers) |admitted| {
            if (admitted != plan.workers) return error.InvalidNativeCheckpointRequest;
        }
        request.planned_fit_workers = plan.workers;
        const started = mtpProfileTimestamp(true, self.context.io);
        var queries = try self.collectAttentionMatchQueries(tokens, source, .{
            .prefix_mode = .clone,
            .repeat_mode = .exact_split,
            .collection = PrepareRequest.collection_options,
            .chunk_size = 256,
            .max_repeat_tokens = PrepareRequest.max_repeat_tokens,
            .representative_repeat = true,
        });
        defer queries.deinit();
        const query_ns = mtpProfileElapsedNs(true, self.context.io, started);
        _ = try self.probeAttentionMatchFit(tokens, logits, source, &queries, query_ns, .{ .prepare_request = request });
        if (request.result == null) return error.InvalidNativeCheckpointResult;
    }

    pub fn probeAttentionMatchFit(
        self: *Runtime,
        tokens: []const i64,
        logits: []const f32,
        source: *const NativeDecodeState,
        queries: *runtime.kv.attention_match_queries.Collector,
        query_ns: u64,
        probe_options: FitOptions,
    ) !runtime.kv.attention_match_engine.Stats {
        if (comptime !fit_available) return error.UnsupportedCompactionQueryRoute;
        if (self.context.kv_dtype != .f16) return error.UnsupportedCompactionQueryDType;
        const receiver = Receiver.of(self.context.backend) orelse return error.UnsupportedCompactionQueryRoute;
        if (!receiver.prepares()) return error.UnsupportedCompactionQueryRoute;
        var execution_scope = try self.context.execution.acquireScope();
        defer if (execution_scope) |*scope| scope.deinit();
        const checkpoint = runtime.kv.attention_match_checkpoint;
        const engine = runtime.kv.attention_match_engine;
        const control = self.context.work_control;
        const source_storage = source.kv_storage orelse return error.UnsupportedAttentionMatchRoute;
        const source_revision = try receiver.revision(source_storage);
        const limits: checkpoint.Limits = native_kv_checkpoint.serving_limits;
        var phase: []const u8 = "snapshot";
        var stats: engine.Stats = .{};
        const started = mtpProfileTimestamp(true, self.context.io);
        errdefer std.log.err("attention_match_fit_rejected phase={s} elapsed_ns={d} donor_layer={d} head={d} chunk_start={d} attempted_chunks={d} completed_chunks={d} mass_error={d} output_rmse={d} nnls_sweeps={d} validating_storage={d} rounded_mass_error={d} rounded_output_rmse={d} validating_head={d} validated_heads={d}", .{
            phase, mtpProfileElapsedNs(true, self.context.io, started), stats.donor_layer, stats.head, stats.chunk_start, stats.attempted_chunks, stats.completed_chunks, stats.last_fit.max_relative_mass_error, stats.last_fit.relative_output_rmse, stats.last_fit.nnls_sweeps, @intFromBool(stats.validating_storage), stats.rounded_fit.max_relative_mass_error, stats.rounded_fit.relative_output_rmse, @intFromBool(stats.validating_head), stats.validated_heads,
        });
        const ids = try self.context.allocator.alloc(u32, tokens.len);
        defer self.context.allocator.free(ids);
        for (tokens, ids) |token, *id| id.* = std.math.cast(u32, token) orelse return error.InvalidCompactionQueries;
        const identity = self.context.identity orelse return error.UnsupportedKvIdentity;
        var original = try self.snapshotAttentionMatchState(ids, logits, source, identity, limits, 2 * 1024 * 1024 * 1024);
        var original_live = true;
        defer if (original_live) {
            original.deinit();
        };
        const source_host_bytes = try original.state.residentBytes();
        try self.dumpAttentionMatchFitFixture(original.state, queries);
        const snapshot_ns = mtpProfileElapsedNs(true, self.context.io, started);
        var query_heads: [256]u32 = undefined;
        @memset(query_heads[0..original.state.layer_donors.len], self.context.model.num_attention_heads);
        var scales: [256]f64 = undefined;
        var caps: [256]f64 = undefined;
        for (original.state.donors, 0..) |donor, i| {
            // Captured queries already include Gemma's sqrt(head_dim)
            // correction, exactly as consumed by CUDA attention.
            scales[i] = 1.0 / @sqrt(@as(f64, @floatFromInt(donor.heads[0].dim)));
            caps[i] = 0;
        }
        phase = "fit";
        const fit_started = mtpProfileTimestamp(true, self.context.io);
        const residual_fit = probe_options.prepare_request != null or platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_RESIDUAL");
        // CUDA fits on the device (diagnostics may select the host reference
        // instead); Metal always fits on the host in FP64.
        const cuda_fit = receiver == .cuda and (probe_options.prepare_request != null or platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_CUDA"));
        const host_accelerated_fit = receiver == .metal;
        const cooperative_fit = receiver == .cuda and (probe_options.prepare_request != null or platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_COOPERATIVE"));
        if (cooperative_fit and !cuda_fit) return error.UnsupportedCompactionQueryRoute;
        const worker_text = platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_WORKERS") orelse "1";
        const fit_workers = if (probe_options.prepare_request) |request| request.planned_fit_workers orelse return error.InvalidNativeCheckpointRequest else try std.fmt.parseInt(usize, worker_text, 10);
        if (fit_workers == 0 or fit_workers > 4 or (fit_workers > 1 and !cooperative_fit and !host_accelerated_fit)) return error.UnsupportedCompactionQueryRoute;
        var fit_backends: [4]runtime.kv.attention_match.Backend = undefined;
        var fit_backend_count: usize = 0;
        var cuda_fitters: if (build_options.enable_cuda) [4]@import("../ops/cuda/attention_match_fit.zig").Fitter else void = undefined;
        var cuda_fitter_count: usize = 0;
        defer if (comptime build_options.enable_cuda) for (cuda_fitters[0..cuda_fitter_count]) |*fitter| fitter.deinit();
        var device_limit: ?usize = null;
        defer if (comptime build_options.enable_cuda) if (device_limit) |limit| {
            receiver.cuda.ctx.device_allocations.setLimit(limit) catch {};
        };
        if (comptime build_options.enable_cuda) if (receiver == .cuda) {
            const compute = receiver.cuda;
            const Fitter = @import("../ops/cuda/attention_match_fit.zig").Fitter;
            const old_device_limit = compute.ctx.device_allocations.snapshot().limit;
            try compute.ctx.device_allocations.setLimit(@min(old_device_limit, 18 * 1024 * 1024 * 1024));
            device_limit = old_device_limit;
            if (cuda_fit) {
                if (!residual_fit or @import("../ops/cuda/libraries.zig").Policy.current() == .off) return error.UnsupportedCompactionQueryRoute;
                for (cuda_fitters[0..fit_workers], fit_backends[0..fit_workers]) |*fitter, *fit_backend| {
                    fitter.* = if (fit_workers > 1)
                        try Fitter.initWorker(self.context.allocator, &compute.ctx, 18 * 1024 * 1024 * 1024, 512 * 1024 * 1024)
                    else
                        try Fitter.init(self.context.allocator, &compute.ctx, 18 * 1024 * 1024 * 1024);
                    cuda_fitter_count += 1;
                    fit_backend_count += 1;
                    fitter.cooperative_enabled = cooperative_fit;
                    if (cooperative_fit and fitter.cooperative_blocks == 0) return error.UnsupportedCooperativeFit;
                    fit_backend.* = fitter.backend();
                }
            }
        };
        var host_fitters: [4]host_fit.Fitter = @splat(.{});
        if (host_accelerated_fit) {
            for (host_fitters[0..fit_workers], fit_backends[0..fit_workers]) |*fitter, *fit_backend| fit_backend.* = fitter.backend();
            fit_backend_count = fit_workers;
        }
        const diagnostic_encoding: checkpoint.Encoding = if (probe_options.prepare_request != null) .f32 else std.meta.stringToEnum(checkpoint.Encoding, platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_ENCODING") orelse "f32") orelse return error.InvalidCompactionProbe;
        const native_policy = probe_options.prepare_request != null or platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_NATIVE_POLICY");
        var fit_options: engine.Options = if (native_policy) PrepareRequest.fittingOptions() else .{};
        fit_options.fp8_checkpoint = if (probe_options.prepare_request) |request| request.encoding == .fp8 else diagnostic_encoding == .fp8;
        fit_options.rotated4_checkpoint = if (probe_options.prepare_request) |request| request.encoding == .rotated4 else diagnostic_encoding == .rotated4;
        fit_options.stats = &stats;
        fit_options.storage_precision = .f16;
        fit_options.checkpoint_limits = limits;
        fit_options.fit.control = control;
        fit_options.max_parallel_validations = if (probe_options.prepare_request) |request| request.validation_workers else platform.env.getenvUsize("ANTFLY_INFERENCE_ATTENTION_MATCH_VALIDATION_WORKERS") orelse 2;
        fit_options.source_has_metadata = (try receiver.activity(source_storage, source.sequence_id orelse return error.UnsupportedAttentionMatchRoute)) != null;
        const fit_host_bytes = if (probe_options.prepare_request) |request| request.planned_fit_host_bytes orelse return error.InvalidNativeCheckpointRequest else try std.fmt.parseInt(usize, platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_HOST_BYTES") orelse "2147483648", 10);
        if (fit_host_bytes == 0 or fit_host_bytes > 4 * 1024 * 1024 * 1024) return error.CompactionWorkspaceLimit;
        fit_options.max_transient_host_bytes = fit_host_bytes;
        if (fit_backend_count > 0) fit_options.fit.backend = fit_backends[0];
        if (residual_fit and !native_policy) {
            fit_options.prefix_rows = 128;
            fit_options.chunk_rows = 1024;
            fit_options.validation = .whole_head;
            fit_options.fit.selection = .residual_omp;
            fit_options.fit.mass_solver = .active_set;
        }
        if (probe_options.prepare_request != null or platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_PRESERVE_REJECTED"))
            fit_options.rejected_head_policy = .preserve_original;
        const minimum_saving = platform.env.getenv("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_MIN_SAVINGS") orelse "";
        if (probe_options.prepare_request) |request|
            fit_options.min_global_savings_ratio = request.minimum_savings_ratio
        else if (minimum_saving.len != 0)
            fit_options.min_global_savings_ratio = try std.fmt.parseFloat(f64, minimum_saving);
        if (probe_options.minimum_savings) |minimum| {
            if (probe_options.cycle == null or !std.math.isFinite(minimum) or minimum <= 1) return error.InvalidCompactionProbe;
            fit_options.min_global_savings_ratio = minimum;
        }
        const fit_layout: engine.Layout = .{
            .query_heads_by_layer = query_heads[0..original.state.layer_donors.len],
            .scales_by_donor = scales[0..original.state.donors.len],
            .softcaps_by_donor = caps[0..original.state.donors.len],
        };
        const fit_queries = try queries.finish();
        var candidate = (if (fit_backend_count > 1)
            engine.prepareParallel(original.state, fit_queries, fit_layout, fit_options, fit_backends[0..fit_backend_count])
        else
            engine.prepare(self.context.allocator, original.state, fit_queries, fit_layout, fit_options)) catch |err| {
            if (err == error.CompactionSavingsInsufficient) {
                if (probe_options.prepare_request) |request| {
                    try control.check();
                    request.result = .{
                        .checkpoint = original,
                        .outcome = .unchanged_insufficient_savings,
                        .stats = stats,
                        .source_host_bytes = source_host_bytes,
                        .query_ns = query_ns,
                        .snapshot_ns = snapshot_ns,
                        .fit_ns = mtpProfileElapsedNs(true, self.context.io, fit_started),
                    };
                    original_live = false;
                    return stats;
                }
            }
            std.log.err("attention_match_fit_error error={s}", .{@errorName(err)});
            return err;
        };
        var candidate_live = true;
        defer if (candidate_live) {
            candidate.deinit();
        };
        var cooperative_launches: usize = 0;
        var cooperative_restarts: usize = 0;
        var workspace_reuses: usize = 0;
        const executed_workers = fit_backend_count;
        // Include worker retirement in the measured fit phase, and release its
        // retained device capacity before checkpoint upload and installation.
        if (comptime build_options.enable_cuda) for (cuda_fitters[0..cuda_fitter_count]) |*fitter| {
            cooperative_launches += fitter.cooperative_launches;
            cooperative_restarts += fitter.cooperative_restarts;
            workspace_reuses += fitter.workspace_reuses;
            fitter.deinit();
        };
        cuda_fitter_count = 0;
        var host_fallback_solves: usize = 0;
        for (host_fitters[0..fit_backend_count]) |fitter| host_fallback_solves += fitter.fallback_solves;
        if (host_accelerated_fit) std.log.info("attention_match_host_fit source_tokens={d} fit_ns={d} fit_workers={d} validated_heads={d} completed_chunks={d} fallback_solves={d} preserved_heads={d}", .{ tokens.len, mtpProfileElapsedNs(true, self.context.io, fit_started), fit_backend_count, stats.validated_heads, stats.completed_chunks, host_fallback_solves, stats.preserved_heads });
        // Compare the immutable fitted candidate with the authoritative host
        // snapshot before retiring it. Live publication still checks the CUDA
        // owner revision after all uploads and fences.
        const guard: checkpoint.Store = .{ .current = original, .generation = source_revision };
        try guard.validateCompactionWithControl(candidate.state, source_revision, limits, control);
        original.deinit();
        original_live = false;
        const fit_ns = mtpProfileElapsedNs(true, self.context.io, fit_started);
        if (probe_options.prepare_request) |request| {
            try control.check();
            request.result = .{
                .checkpoint = candidate,
                .outcome = .compacted,
                .stats = stats,
                .source_host_bytes = source_host_bytes,
                .query_ns = query_ns,
                .snapshot_ns = snapshot_ns,
                .fit_ns = fit_ns,
            };
            candidate_live = false;
            return stats;
        }
        phase = "export";
        const export_started = mtpProfileTimestamp(true, self.context.io);
        var sink: ProbeSink = .{};
        const exported = try checkpoint.exportEncoded(candidate.state, limits, diagnostic_encoding, &sink, control);
        if (exported.bytes != sink.bytes) return error.InvalidKvCheckpoint;
        if (probe_options.checkpoint_roundtrip) {
            // Exercise actual bytes, decoder and independently owned imported
            // arrays before replacing the previous cycle's live binding.
            const encoded = try checkpoint.encodeWithEncoding(self.context.allocator, candidate.state, limits, diagnostic_encoding, control);
            defer self.context.allocator.free(encoded);
            var file_digest: [32]u8 = undefined;
            var file_hash = std.crypto.hash.sha2.Sha256.init(.{});
            var file_offset: usize = 0;
            while (file_offset < encoded.len) {
                try control.check();
                const count = @min(@as(usize, 65536), encoded.len - file_offset);
                file_hash.update(encoded[file_offset..][0..count]);
                file_offset += count;
            }
            file_hash.final(&file_digest);
            if (!std.mem.eql(u8, &file_digest, &exported.file_sha256)) return error.KvCheckpointChecksum;
            const imported = try checkpoint.decodeWithControl(self.context.allocator, encoded, identity, limits, control);
            candidate.deinit();
            candidate = imported;
        }
        const export_ns = mtpProfileElapsedNs(true, self.context.io, export_started);
        phase = "upload";
        const upload_started = mtpProfileTimestamp(true, self.context.io);
        // The diagnostic upload and install measure the backend's owner.
        const install = platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_INSTALL");
        var install_ns: u64 = 0;
        var candidate_device_bytes: usize = 0;
        var upload_ns: u64 = 0;
        if (comptime build_options.enable_cuda) if (receiver == .cuda) {
            const compute = receiver.cuda;
            const storage = @import("../ops/cuda/attention_match_storage.zig");
            const backend: storage.Backend = .{ .allocator = self.context.allocator, .context = &compute.ctx, .precision = .f16, .limits = limits };
            var uploaded: ?storage.DeviceState = try backend.upload(candidate.state, 18 * 1024 * 1024 * 1024, control);
            defer if (uploaded) |*device| device.deinit();
            candidate_device_bytes = uploaded.?.allocated_bytes;
            upload_ns = mtpProfileElapsedNs(true, self.context.io, upload_started);
            if (install) {
                if (!cuda_fit or !residual_fit) return error.UnsupportedAttentionMatchRoute;
                phase = "install";
                const install_started = mtpProfileTimestamp(true, self.context.io);
                try cuda_compute.installAttentionMatchWithOptions(compute, source_storage, source.sequence_id orelse return error.UnsupportedAttentionMatchRoute, &uploaded, source.total_tokens, source_revision, 18 * 1024 * 1024 * 1024, control, .{ .diagnostic_only = probe_options.cycle != null });
                install_ns = mtpProfileElapsedNs(true, self.context.io, install_started);
            }
        };
        if (comptime build_options.enable_metal) if (receiver == .metal) {
            const raw = receiver.metal.provider_impl.raw_decode_runtime orelse return error.UnsupportedAttentionMatchRoute;
            const append_tokens = @min(probe_options.install_append_tokens orelse 8192, native_kv_checkpoint.max_context_tokens - @min(native_kv_checkpoint.max_context_tokens, source.total_tokens));
            var uploaded: ?metal_attention_match.DeviceState = try metal_attention_match.DeviceState.upload(self.context.allocator, raw, candidate.state, .f16, limits, append_tokens, control);
            defer if (uploaded) |*device| device.deinit();
            candidate_device_bytes = uploaded.?.allocated_bytes;
            upload_ns = mtpProfileElapsedNs(true, self.context.io, upload_started);
            if (install) {
                if (!residual_fit) return error.UnsupportedAttentionMatchRoute;
                phase = "install";
                const install_started = mtpProfileTimestamp(true, self.context.io);
                try metal_attention_match.install(source_storage, source.sequence_id orelse return error.UnsupportedAttentionMatchRoute, &uploaded, source.total_tokens, source_revision, control, probe_options.cycle != null);
                install_ns = mtpProfileElapsedNs(true, self.context.io, install_started);
            }
        };
        const digest = exported.file_sha256;
        // Keep the complete diagnostic on one line without exceeding the
        // standard formatter's 32-argument limit.
        var codec_log_buffer: [512]u8 = undefined;
        const codec_log = try std.fmt.bufPrint(&codec_log_buffer, "export_version={d} fp8_heads={d} fp8_fallback_heads={d} min_retention_divisor={d} retention_retries={d} rotated4_heads={d} rotated4_fallback_heads={d} rotated4_eligible_rows={d} rotated4_compressed_rows={d} rotated4_exact_rows={d}", .{
            diagnostic_encoding.wireVersion(),
            stats.fp8_heads,
            stats.fp8_fallback_heads,
            fit_options.min_retention_divisor orelse fit_options.retention_divisor,
            stats.retention_retries,
            stats.rotated4_heads,
            stats.rotated4_fallback_heads,
            stats.rotated4_eligible_rows,
            stats.rotated4_compressed_rows,
            stats.rotated4_exact_rows,
        });
        std.log.info("{s} source_tokens={d} snapshot_ns={d} fit_ns={d} export_ns={d} upload_ns={d} total_ns={d} source_host_bytes={d} candidate_host_bytes={d} candidate_device_bytes={d} export_bytes={d} completed_chunks={d} max_nnls_sweeps={d} export_sha256={s} validated_heads={d} max_head_mass_error={d} max_head_output_rmse={d} residual_fit={d} preserved_heads={d} source_global_bytes={d} candidate_global_bytes={d} actual_global_savings_ratio={d} cuda_fit={d} diagnostic_only=1 installed={d} install_ns={d} cooperative_fit={d} cooperative_launches={d} cooperative_restarts={d} fit_workers={d} workspace_reuses={d} host_workspace_limit_bytes={d} {s}", .{
            if (probe_options.cycle != null) @as([]const u8, "attention_match_cycle_fit") else "attention_match_fit",
            tokens.len,
            snapshot_ns,
            fit_ns,
            export_ns,
            upload_ns,
            query_ns + mtpProfileElapsedNs(true, self.context.io, started),
            source_host_bytes,
            try candidate.state.residentBytes(),
            candidate_device_bytes,
            sink.bytes,
            stats.completed_chunks,
            stats.max_nnls_sweeps,
            std.fmt.bytesToHex(digest, .lower),
            stats.validated_heads,
            stats.max_head_mass_error,
            stats.max_head_output_rmse,
            @intFromBool(residual_fit),
            stats.preserved_heads,
            stats.source_global_bytes,
            stats.candidate_global_bytes,
            stats.actual_global_savings_ratio,
            @intFromBool(cuda_fit),
            @intFromBool(install),
            install_ns,
            @intFromBool(cooperative_fit),
            cooperative_launches,
            cooperative_restarts,
            executed_workers,
            workspace_reuses,
            fit_host_bytes,
            codec_log,
        });
        return stats;
    }

    /// Eager append with a single last-token logit projection. Keeping the last
    /// token separate avoids materializing [chunk, vocabulary] host logits and
    /// avoids graph/replay state shared with the original request.
    fn appendAttentionMatchProbeTokens(self: *Runtime, state: *NativeDecodeState, tokens: []const i64) ![]f32 {
        if (tokens.len == 0) return error.InvalidCompactionProbe;
        var execution_scope = try self.context.execution.acquireScope();
        defer if (execution_scope) |*scope| scope.deinit();
        var offset: usize = 0;
        while (offset + 1 < tokens.len) {
            try checkAttentionMatchQueryWork(self);
            const end = offset + @min(256, tokens.len - 1 - offset);
            try state.appendPrefillChunk(end - offset);
            var context = state.gptDecodeContext(state.total_tokens, end - offset);
            try gpt_arch.forwardHiddenOnly(self.context.backend, self.context.allocator, self.context.model.*, tokens[offset..end], 1, state.total_tokens, &context);
            offset = end;
        }
        try checkAttentionMatchQueryWork(self);
        try state.appendPrefillChunk(1);
        var context = state.gptDecodeContext(state.total_tokens, 1);
        return gpt_arch.forward(self.context.backend, self.context.allocator, self.context.model.*, tokens[tokens.len - 1 ..], 1, state.total_tokens, &context);
    }

    /// Diagnostic only: both branches start from the same original exact prefix.
    /// Each candidate is exported/imported and installed into the same private
    /// owner as the preceding cycle. The independent reference never compacts.
    /// Identical appended and teacher-forced answer tokens keep comparisons at
    /// the same logical positions, even when a candidate's greedy choice differs.
    pub fn probeAttentionMatchCycles(self: *Runtime, tokens: []const i64, logits: []const f32, source: *const NativeDecodeState, cycles: usize, append_tokens: usize, answer_tokens: usize, minimum_savings: f64) !void {
        const receiver = Receiver.of(self.context.backend) orelse return error.UnsupportedCompactionQueryRoute;
        if (!receiver.prepares()) return error.UnsupportedCompactionQueryRoute;
        // CUDA cycles fit on the device cooperatively; Metal fits on the host.
        // (A comparison with the tag whose payload is `noreturn` in a build
        // without that backend is not reliable, so ask for the live tag.)
        const device_fit = receiver == .metal or (platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_CUDA") and
            platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_COOPERATIVE"));
        if (!platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_INSTALL") or !device_fit or
            !platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_RESIDUAL") or
            cycles == 0 or cycles > 20 or append_tokens < 512 or append_tokens > 2048 or append_tokens > tokens.len or
            answer_tokens == 0 or answer_tokens > 32 or !std.math.isFinite(minimum_savings) or minimum_savings <= 1 or
            logits.len != self.context.model.vocab_size)
        {
            std.log.err("attention_match_cycles_refused cycles={d} append_tokens={d} answer_tokens={d} source_tokens={d} logits={d} vocab={d} device_fit={d}", .{ cycles, append_tokens, answer_tokens, tokens.len, logits.len, self.context.model.vocab_size, @intFromBool(device_fit) });
            return error.InvalidCompactionProbe;
        }
        const capacity = tokens.len + cycles * (append_tokens + answer_tokens);
        if (capacity > native_kv_checkpoint.max_context_tokens) return error.CompactionQueryLimit;
        const source_storage = source.kv_storage orelse return error.UnsupportedCompactionQueryRoute;
        const source_revision = try receiver.revision(source_storage);
        const source_length = source.total_tokens;
        const source_sequence = source.sequence_id;
        var exact: Shadow = .{};
        try exact.init(self, source, capacity);
        defer exact.deinit();
        var compacted: Shadow = .{};
        try compacted.init(self, source, capacity);
        defer compacted.deinit();
        const history = try self.context.allocator.alloc(i64, capacity);
        defer self.context.allocator.free(history);
        @memcpy(history[0..tokens.len], tokens);
        var length = tokens.len;
        var exact_logits = try self.context.allocator.dupe(f32, logits);
        defer self.context.allocator.free(exact_logits);
        var compacted_logits = try self.context.allocator.dupe(f32, logits);
        defer self.context.allocator.free(compacted_logits);
        var all_matches: usize = 0;
        var all_comparisons: usize = 0;
        for (0..cycles) |cycle| {
            try checkAttentionMatchQueryWork(self);
            if (cycle > 0) {
                const suffix = tokens[tokens.len - append_tokens ..];
                const next_exact = try self.appendAttentionMatchProbeTokens(&exact.state.?, suffix);
                self.context.allocator.free(exact_logits);
                exact_logits = next_exact;
                const next_compacted = try self.appendAttentionMatchProbeTokens(&compacted.state.?, suffix);
                self.context.allocator.free(compacted_logits);
                compacted_logits = next_compacted;
                @memcpy(history[length..][0..suffix.len], suffix);
                length += suffix.len;
            }
            const before_revision = try receiver.revision(&compacted.storage.?);
            var query_stats: QueryStats = .{};
            const started = mtpProfileTimestamp(true, self.context.io);
            var queries = try self.collectAttentionMatchQueries(history[0..length], &compacted.state.?, .{
                .prefix_mode = .clone,
                .repeat_mode = if (cycle == 0) .exact_split else .reference,
                .stats = &query_stats,
                .collection = .{ .samples_per_consumer = 320 },
                .max_repeat_tokens = 512,
                .representative_repeat = platform.env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_NATIVE_POLICY"),
            });
            defer queries.deinit();
            if (cycle > 0 and query_stats.ragged_repeat_calls == 0) return error.UnsupportedCompactionQueryRoute;
            const stats = try self.probeAttentionMatchFit(history[0..length], compacted_logits, &compacted.state.?, &queries, mtpProfileElapsedNs(true, self.context.io, started), .{
                .cycle = cycle + 1,
                .minimum_savings = if (cycle == 0) null else minimum_savings,
                .checkpoint_roundtrip = true,
                .install_append_tokens = capacity - length,
            });
            const after_revision = try receiver.revision(&compacted.storage.?);
            if (after_revision != before_revision + 1 or stats.completed_chunks == 0 or stats.candidate_global_bytes >= stats.source_global_bytes) return error.CompactionCycleDidNotCompact;
            const answer_start = length;
            var matches: usize = 0;
            var comparisons: usize = 0;
            var max_logit_relative_l2: f64 = 0;
            for (0..answer_tokens) |_| {
                if (exact_logits.len != compacted_logits.len) return error.InvalidCompactionProbe;
                var error_squared: f64 = 0;
                var reference_squared: f64 = 0;
                for (exact_logits, compacted_logits) |reference, candidate| {
                    if (!std.math.isFinite(reference) or !std.math.isFinite(candidate)) return error.InvalidCompactionProbe;
                    const difference = @as(f64, candidate) - reference;
                    error_squared += difference * difference;
                    reference_squared += @as(f64, reference) * reference;
                }
                max_logit_relative_l2 = @max(max_logit_relative_l2, @sqrt(error_squared / @max(reference_squared, 1e-30)));
                const expected = activations.argmax(exact_logits);
                const actual = activations.argmax(compacted_logits);
                matches += @intFromBool(actual == expected);
                comparisons += 1;
                if (self.context.model.isEosToken(expected)) break;
                const next_token: [1]i64 = .{@intCast(expected)};
                const next_exact = try self.appendAttentionMatchProbeTokens(&exact.state.?, &next_token);
                self.context.allocator.free(exact_logits);
                exact_logits = next_exact;
                const next_compacted = try self.appendAttentionMatchProbeTokens(&compacted.state.?, &next_token);
                self.context.allocator.free(compacted_logits);
                compacted_logits = next_compacted;
                history[length] = @intCast(expected);
                length += 1;
            }
            const activity = (try receiver.activity(&compacted.storage.?, compacted.state.?.sequence_id.?)) orelse return error.InvalidCompactionProbe;
            if (activity.invalid or exact.state.?.total_tokens != length or compacted.state.?.total_tokens != length or
                source.total_tokens != source_length or source.sequence_id != source_sequence or
                try receiver.revision(source_storage) != source_revision) return error.CompactionSourceChanged;
            all_matches += matches;
            all_comparisons += comparisons;
            std.log.info("attention_match_cycle cycle={d} logical_tokens={d} completed_chunks={d} greedy_matches={d} greedy_comparisons={d} answer_appends={d} max_logit_relative_l2={d} ragged_repeat_calls={d} installed_revision={d} checkpoint_roundtrip=1 source_unchanged=1 invalid=0 incremental_savings_ratio={d}", .{
                cycle + 1, length, stats.completed_chunks, matches, comparisons, length - answer_start, max_logit_relative_l2, query_stats.ragged_repeat_calls, after_revision, stats.actual_global_savings_ratio,
            });
        }
        std.log.info("attention_match_cycles_complete cycles={d} initial_tokens={d} final_tokens={d} greedy_matches={d} greedy_comparisons={d} source_unchanged=1", .{ cycles, tokens.len, length, all_matches, all_comparisons });
        // Token parity is a strict diagnostic gate, not a replacement for the
        // task-level quality suite. Record all cycles before reporting drift.
        if (all_matches != all_comparisons) return error.CompactionCycleGreedyMismatch;
    }

    /// Export an exact, locked ingestion boundary from authoritative device
    /// storage. Identity must come from loaded model artifacts, never an upload.
    /// Logical positions, donor sharing and next-token logits are preserved.
    /// This does not authorize compacted-cache serving or bypass its route gates.
    pub fn snapshotAttentionMatchState(
        self: *Runtime,
        tokens: []const u32,
        logits: []const f32,
        source: *const NativeDecodeState,
        identity: runtime.kv.attention_match_checkpoint.Identity,
        limits: runtime.kv.attention_match_checkpoint.Limits,
        max_host_bytes: usize,
    ) !runtime.kv.attention_match_checkpoint.Owned {
        if (Receiver.of(self.context.backend) == null or self.context.model.family != .gemma or !self.context.model.usesGemma4Channels() or
            hasForeignRoute(self.context) or !source.isPaged() or source.isKvCompacted() or source.total_tokens != tokens.len or
            logits.len != self.context.model.vocab_size or self.context.model.num_hidden_layers > 256)
            return error.UnsupportedKvSnapshotLayout;
        const storage = source.kv_storage orelse return error.DeviceReadUnsupported;
        const hook = storage.device_write_hook orelse return error.DeviceReadUnsupported;
        const view = source.kv_view orelse return error.UnsupportedKvSnapshotLayout;
        if (view.position_offset != 0 or view.token_count != tokens.len or source.sequence_id != view.sequence_id)
            return error.UnsupportedKvSnapshotLayout;
        var donors: [256]runtime.kv.attention_match_snapshot.Donor = undefined;
        var layer_donors: [256]u32 = undefined;
        const count = try resolveDonorGeometry(self.context.model, &donors, &layer_donors);
        const request: runtime.kv.attention_match_snapshot.Request = .{
            .identity = identity,
            .sequence = source.sequence_id orelse return error.UnsupportedKvSnapshotLayout,
            .tokens = tokens,
            .logits = logits,
            .layer_donors = layer_donors[0..self.context.model.num_hidden_layers],
            .donors = donors[0..count],
            .limits = limits,
            .max_host_bytes = max_host_bytes,
            .control = .{ .context = self, .check_fn = checkAttentionMatchQueryWork },
        };
        if (Receiver.of(self.context.backend)) |receiver| {
            if (try receiver.snapshotInstalled(storage, self.context.allocator, request)) |snapshot| return snapshot;
        }
        return runtime.kv.attention_match_snapshot.capture(self.context.allocator, request, try hook.attentionMatchReader());
    }

    /// Qualification adapter: clone an exact prefix into owned device buffers,
    /// then repeat its tokens at future logical positions. Replay remains an
    /// explicit reference mode. Caller owns the returned queries. This does not
    /// commit or serve a compacted cache; source must be locked and immutable.
    pub fn collectAttentionMatchQueries(
        self: *Runtime,
        source_tokens: []const i64,
        source: *const NativeDecodeState,
        options: QueryOptions,
    ) !runtime.kv.attention_match_queries.Collector {
        const queries = runtime.kv.attention_match_queries;
        const collection_started = mtpProfileTimestamp(true, self.context.io);
        var cleanup_started: ?std.Io.Timestamp = null;
        defer if (options.stats) |stats| {
            if (cleanup_started) |started| stats.cleanup_ns = mtpProfileElapsedNs(true, self.context.io, started);
        };
        const backend_kind = self.context.backend.kind();
        if ((backend_kind != .cuda and backend_kind != .metal) or self.context.model.family != .gemma or
            !self.context.model.usesGemma4Channels()) return error.UnsupportedCompactionQueryModel;
        if (self.context.routes.graph_runtime or
            self.context.routes.compiled_partition or self.context.routes.draft or self.context.routes.prompt_cache)
            return error.UnsupportedCompactionQueryRoute;
        const receiver = if (comptime build_options.enable_cuda) cuda_compute.CudaCompute.attentionMatchReceiver(self.context.backend) else null;
        // The exact repeat modes select CUDA's repeat attention kernels. On
        // Metal the repeat pass runs the ordinary chunked prompt attention.
        const repeat_kernels = options.repeat_mode != .reference and backend_kind == .cuda;
        if (repeat_kernels and receiver == null) return error.UnsupportedCompactionQueryRoute;
        // Graph and pinned-temporary state belongs to the live request. Never
        // reset it or accidentally capture pointers to short-lived shadow KV.
        // A forward reaches a capture probe only when it prefers a graph
        // (request-local replay or a process replay policy). Last-row logit
        // projection is the CUDA default and starts no capture on its own,
        // nor does the default temporary-arena autoplan. A forced replay KV
        // capacity or fixed temporary slot period would resize or re-slot the
        // shadow storage, so those diagnostic overrides stay excluded.
        const replay = platform.env.getenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY") orelse "off";
        if (gpt_arch.cudaDecodeGraphReplayPrefersGraph(self.context.backend) or !std.mem.eql(u8, replay, "off") or
            (platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY") orelse 0) != 0 or
            (platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_SLOT_PERIOD") orelse 0) != 0)
            return error.UnsupportedCompactionQueryReplay;
        const dtype = self.context.kv_dtype orelse return error.UnsupportedCompactionQueryDType;
        if (dtype != .f16 and dtype != .f32) return error.UnsupportedCompactionQueryDType;
        if (options.repeat_mode != .reference and dtype != .f16) return error.UnsupportedCompactionQueryDType;
        if (source_tokens.len < 2 or source_tokens.len > options.max_source_tokens or
            source_tokens.len > self.context.model.max_position_embeddings / 2 or
            options.chunk_size == 0 or options.chunk_size > 512 or
            options.chunk_size > options.collection.max_capture_rows or self.context.model.num_hidden_layers > 256)
            return error.CompactionQueryLimit;
        const study = if (options.representative_repeat)
            try queries.studyTokens(self.context.allocator, source_tokens, options.max_repeat_tokens orelse source_tokens.len)
        else
            null;
        defer if (study) |tokens| self.context.allocator.free(tokens);
        const repeat_tokens = study orelse source_tokens[source_tokens.len - @min(source_tokens.len, options.max_repeat_tokens orelse source_tokens.len) ..];
        if (repeat_tokens.len < 2) return error.CompactionQueryLimit;
        for (source_tokens) |token| if (token < 0 or token >= self.context.model.vocab_size) return error.InvalidCompactionQueries;

        try checkAttentionMatchQueryWork(self);
        if (options.stats) |stats| stats.* = .{};
        var consumers: [256]queries.Consumer = undefined;
        var donors: [256]runtime.kv.device_clone.Donor = undefined;
        var layer_donors: [256]u32 = undefined;
        const model = self.context.model;
        const donor_count = try resolveDonorGeometry(model, &donors, &layer_donors);
        var kv_row_bytes: usize = 0;
        for (donors[0..donor_count]) |donor| {
            kv_row_bytes = try std.math.add(usize, kv_row_bytes, try dtype.bytesForTokenPairChecked(donor.heads, donor.dim));
        }
        const count = queryConsumers(model, donors[0..donor_count], layer_donors[0..model.num_hidden_layers], &consumers);
        // The capture's host peak follows the model geometry (A4B's five
        // global layers need more than the default floor). A prepare request
        // reserved exactly this peak in `PrepareRequest.hostPlan`.
        var collection = options.collection;
        collection.max_bytes = @max(collection.max_bytes, try PrepareRequest.queryHostBytes(consumers[0..count], source_tokens.len, repeat_tokens.len, collection));
        const shadow_rows = std.mem.alignForward(usize, source_tokens.len + repeat_tokens.len, 16);
        // Doubling capacities plus all prior growth copies are below 4x final
        // required capacity. Page tables/activations are charged by the backend.
        const shadow_kv_bytes = try std.math.mul(usize, try std.math.mul(usize, shadow_rows, 4), kv_row_bytes);
        if (options.prefix_mode == .replay and shadow_kv_bytes > options.max_shadow_kv_bytes) return error.CompactionQueryLimit;
        var collector = try queries.Collector.init(self.context.allocator, consumers[0..count], source_tokens.len, repeat_tokens.len, collection);
        errdefer collector.deinit();
        var execution_scope = try self.context.execution.acquireScope();
        defer if (execution_scope) |*scope| scope.deinit();
        var shadow_owner = Shadow{};
        // Provisioning a separate hook does not begin/reset the model request.
        try shadow_owner.initUnderExecution(self, dtype);
        defer shadow_owner.deinit();
        const storage = &shadow_owner.storage.?;
        const shadow = &shadow_owner.state.?;
        if (storage.device_write_hook == null) return error.UnsupportedCompactionQueryRoute;
        if (options.stats) |stats| stats.setup_ns = mtpProfileElapsedNs(true, self.context.io, collection_started);
        const prefix_started = mtpProfileTimestamp(true, self.context.io);
        var ragged_shadow = false;
        if (options.prefix_mode == .clone) {
            if (!source.isPaged() or source.isKvCompacted() or source.total_tokens != source_tokens.len)
                return error.UnsupportedDeviceKvCloneLayout;
            const source_storage = source.kv_storage orelse return error.DeviceKvCloneUnsupported;
            if (source_storage.storage.config.dtype != dtype) return error.InvalidDeviceKvClone;
            const source_view = source.kv_view orelse return error.InvalidDeviceKvClone;
            if (source_view.position_offset != 0 or source_view.token_count != source_tokens.len or
                source.sequence_id != source_view.sequence_id) return error.UnsupportedDeviceKvCloneLayout;
            const source_blocks = source_view.logical_blocks orelse return error.UnsupportedDeviceKvCloneLayout;
            try shadow.notePrefill(source_tokens.len);
            const clone_request: runtime.kv.device_clone.Request = .{ .source_sequence = source_view.sequence_id, .destination_sequence = shadow.sequence_id.?, .tokens = source_tokens.len, .capacity = shadow_rows, .page_size = storage.storage.config.page_size_tokens, .source_blocks = source_blocks, .destination_blocks = shadow.kv_block_ids.items, .donors = donors[0..donor_count], .max_bytes = options.max_shadow_kv_bytes, .check_ctx = self, .check_fn = checkAttentionMatchQueryWork };
            const cloned = try shadow_owner.clonePrefix(self, source_storage, clone_request, !repeat_kernels, error.DeviceKvCloneUnsupported);
            const clone = cloned.result;
            ragged_shadow = cloned.fitted;
            if (options.stats) |stats| {
                stats.prefix_ns = mtpProfileElapsedNs(true, self.context.io, prefix_started);
                stats.cloned_bytes = clone.copied_bytes;
                stats.shadow_allocation_bound_bytes = clone.allocation_bound_bytes;
            }
        } else if (options.stats) |stats| stats.shadow_allocation_bound_bytes = shadow_kv_bytes;
        const first_pass: usize = if (options.prefix_mode == .clone) 1 else 0;
        const profile_repeat = receiver != null and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_PROFILE_PREFILL_OPS");
        for (first_pass..2) |pass| {
            var capture_metrics = gpt_arch.DecodeContext.SelectionQueryCapture.Metrics{};
            const profile_before = if (comptime build_options.enable_cuda) blk: {
                break :blk if (profile_repeat) receiver.?.attentionMatchProfile() else cuda_compute.CudaCompute.AttentionMatchProfile{};
            } else {};
            var repeat_scope: if (build_options.enable_cuda) ?cuda_compute.CudaCompute.AttentionMatchRepeatScope else ?void = null;
            if (comptime build_options.enable_cuda) {
                if (pass == 1 and repeat_kernels and !ragged_shadow) {
                    repeat_scope = try cuda_compute.CudaCompute.AttentionMatchRepeatScope.begin(self.context.backend, options.repeat_mode == .exact_split, options.chunk_size, .{ .context = self, .check_fn = checkAttentionMatchQueryWork });
                }
            }
            defer if (comptime build_options.enable_cuda) {
                if (repeat_scope) |*scope| scope.deinit();
            };
            const pass_started = mtpProfileTimestamp(true, self.context.io);
            const pass_tokens = if (pass == 0) source_tokens else repeat_tokens;
            var offset: usize = 0;
            while (offset < pass_tokens.len) {
                try checkAttentionMatchQueryWork(self);
                const end = offset + @min(options.chunk_size, pass_tokens.len - offset);
                try shadow.appendPrefillChunk(end - offset);
                var context = shadow.gptDecodeContext(shadow.total_tokens, end - offset);
                if (pass == 1) context.selection_query_capture = .{
                    .ctx = &collector,
                    .allocator = self.context.allocator,
                    .horizon = options.chunk_size,
                    .captureFn = queries.Collector.capture,
                    .metrics = if (profile_repeat) &capture_metrics else null,
                };
                try gpt_arch.forwardHiddenOnly(self.context.backend, self.context.allocator, self.context.model.*, pass_tokens[offset..end], 1, shadow.total_tokens, &context);
                offset = end;
            }
            if (ragged_shadow) {
                const owner = Receiver.of(self.context.backend) orelse return error.UnsupportedCompactionQueryRoute;
                const activity = (try owner.activity(storage, shadow.sequence_id.?)) orelse return error.UnsupportedCompactionQueryRoute;
                if (activity.invalid or activity.attention_calls == 0 or activity.donor_appends == 0) return error.UnsupportedCompactionQueryRoute;
                if (options.stats) |stats| stats.ragged_repeat_calls = activity.attention_calls;
            }
            if (comptime build_options.enable_cuda) {
                if (repeat_scope) |scope| {
                    const measured = scope.counts();
                    if (measured.launches == 0) return error.UnsupportedCompactionQueryRoute;
                    if (options.repeat_mode == .exact_split and measured.split_launches == 0)
                        return error.UnsupportedCompactionQueryRoute;
                    if (options.stats) |stats| {
                        stats.repeat_kernel_launches = measured.launches;
                        stats.split_kernel_launches = measured.split_launches;
                        stats.scratch_bytes = measured.scratch_bytes;
                    }
                    try scope.wait();
                }
            }
            if (comptime build_options.enable_cuda) {
                if (profile_repeat) {
                    const after = receiver.?.attentionMatchProfile();
                    std.log.info("attention_match_phase phase={s} repeat_mode={s} attention_us={d} other_gpu_us={d} downloads={d} download_bytes={d} allocations={d} events={d} capture_calls={d} capture_bytes={d} capture_host_wait_ns={d} capture_callback_ns={d}", .{
                        if (pass == 0) @as([]const u8, "prefix_replay") else "repeat", @tagName(options.repeat_mode),
                        after.attention_us - profile_before.attention_us,              after.other_gpu_us - profile_before.other_gpu_us,
                        after.downloads - profile_before.downloads,                    after.download_bytes - profile_before.download_bytes,
                        after.allocations - profile_before.allocations,                after.events - profile_before.events,
                        capture_metrics.calls,                                         capture_metrics.bytes,
                        capture_metrics.host_wait_ns,                                  capture_metrics.callback_ns,
                    });
                }
            }
            if (options.stats) |stats| {
                const elapsed = mtpProfileElapsedNs(true, self.context.io, pass_started);
                if (pass == 0) stats.prefix_ns = elapsed else stats.repeat_ns = elapsed;
            }
        }
        _ = try collector.finish();
        if (self.context.execution.control) |control| try control.check();
        cleanup_started = mtpProfileTimestamp(true, self.context.io);
        return collector;
    }
};

fn checkAttentionMatchQueryWork(raw: ?*anyopaque) !void {
    const owner: *Runtime = @ptrCast(@alignCast(raw orelse return error.InvalidCallbackContext));
    try owner.context.work_control.check();
}

test "checkpoint shadow provisioning failure retires metadata and execution ownership at every allocation failure" {
    // Provisioning needs only a device KV owner, whatever the build's
    // receivers: the probe is not a receiver, and a build without CUDA or
    // Metal must still provision (restore checks the receiver). A backend
    // without a device KV owner is refused before it allocates or provisions.
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const native = @import("../ops/native_compute.zig");
    const Case = struct {
        fn run(allocator: std.mem.Allocator, caller_owns_scope: bool, backend_kind: ops.BackendKind) !void {
            var lane = execution_control.ExecutionLane{};
            var mutex = std.atomic.Mutex.unlocked;
            defer std.testing.expect(!lane.owned) catch @panic("checkpoint execution lane leaked");
            const Probe = struct {
                lane: *execution_control.ExecutionLane,
                mutex: *std.atomic.Mutex,
                dtype: runtime.kv.pool.KvDType,
                backend_kind: ops.BackendKind,
                entered: bool = false,
                fn kind(raw: *anyopaque) ops.BackendKind {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return self.backend_kind;
                }
                fn provision(raw: *anyopaque, storage: *runtime.kv.storage_runtime.KvStorageRuntime) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.entered = true;
                    try std.testing.expect(self.lane.owned);
                    try std.testing.expectEqual(self.dtype, storage.storage.config.dtype);
                    try std.testing.expect(!self.mutex.tryLock());
                    return error.InjectedCheckpointProvisionFailure;
                }
            };
            const dtype: runtime.kv.pool.KvDType = if (caller_owns_scope) .f32 else .f16;
            var probe = Probe{ .lane = &lane, .mutex = &mutex, .dtype = dtype, .backend_kind = backend_kind };
            const device_owner = backend_kind == .cuda or backend_kind == .metal;
            var vtable = native.vtable_impl;
            vtable.backendKind = Probe.kind;
            vtable.provisionKvDeviceWriteHook = Probe.provision;
            const backend = ops.ComputeBackend{ .ptr = &probe, .vtable = &vtable };
            const config = gpt_mod.Config{ .family = .gemma, .num_hidden_layers = 2, .num_attention_heads = 2, .num_key_value_heads = 1, .attention_head_dim = 8 };
            var executor = Runtime{ .context = .{ .allocator = allocator, .io = std.testing.io, .backend = &backend, .model = &config, .kv_dtype = .f16, .identity = null, .execution = .{ .mutex = &mutex, .gate = &lane, .io = std.testing.io } } };
            var shadow = Shadow{};
            defer shadow.deinit();
            if (caller_owns_scope) {
                var scope = (try executor.context.execution.acquireScope()).?;
                defer scope.deinit();
                shadow.initUnderExecution(&executor, dtype) catch |err| switch (err) {
                    error.InjectedCheckpointProvisionFailure => try std.testing.expect(device_owner),
                    error.UnsupportedCompactionQueryRoute => try std.testing.expect(!device_owner),
                    else => return err,
                };
                try std.testing.expect(lane.owned);
                try std.testing.expect(shadow.manager == null and shadow.storage == null and shadow.state == null);
            } else {
                shadow.initEmpty(&executor) catch |err| switch (err) {
                    error.InjectedCheckpointProvisionFailure => try std.testing.expect(device_owner),
                    error.UnsupportedCompactionQueryRoute => try std.testing.expect(!device_owner),
                    else => return err,
                };
            }
            try std.testing.expectEqual(device_owner, probe.entered);
            try std.testing.expect(!lane.owned);
            try std.testing.expect(mutex.tryLock());
            mutex.unlock();
            try std.testing.expect(shadow.manager == null and shadow.storage == null and shadow.state == null);
        }
    };
    for ([_]ops.BackendKind{ .cuda, .metal, .native }) |backend_kind| for ([_]bool{ false, true }) |caller_owns_scope|
        try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{ caller_owns_scope, backend_kind });
}

test "checkpoint shadow CUDA owners retain independent positions without retaining the execution lane" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var backend_owner = @import("../backends/compute_context.zig").BackendContext.init(a, .cuda, null) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer backend_owner.deinit(a);
    const backend = backend_owner.computeBackend();
    const config = gpt_mod.Config{ .family = .gemma, .hidden_size = 16, .num_hidden_layers = 2, .num_attention_heads = 2, .num_key_value_heads = 1, .attention_head_dim = 8, .intermediate_size = 32, .vocab_size = 8, .max_position_embeddings = 64 };
    var lane = execution_control.ExecutionLane{};
    var mutex = std.atomic.Mutex.unlocked;
    var executor = Runtime{ .context = .{ .allocator = a, .io = std.testing.io, .backend = &backend, .model = &config, .kv_dtype = .f16, .identity = null, .execution = .{ .mutex = &mutex, .gate = &lane, .io = std.testing.io } } };
    var first = Shadow{};
    defer first.deinit();
    try first.initEmpty(&executor);
    try std.testing.expect(!lane.owned);
    var second = Shadow{};
    defer second.deinit();
    try second.initEmpty(&executor);
    try std.testing.expect(!lane.owned);
    try std.testing.expect(&first.storage.? != &second.storage.?);
    try first.state.?.notePrefill(1);
    try second.state.?.notePrefill(3);
    try std.testing.expectEqual(@as(usize, 1), first.state.?.total_tokens);
    try std.testing.expectEqual(@as(usize, 3), second.state.?.total_tokens);
    try std.testing.expect(!first.storage.?.storage.config.store_cpu_bytes);
    try std.testing.expect(first.storage.?.storage.config.sliding_window_size == null);
}

test "checkpoint shadow queries reject typed automatic replay before reading source KV" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const Probe = struct {
        fn kind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
        fn requested(_: *anyopaque) bool {
            return true;
        }
    };
    var marker: u8 = 0;
    var table = @import("../ops/native_compute.zig").vtable_impl;
    table.backendKind = Probe.kind;
    table.regions.replay.requested = Probe.requested;
    const backend = ops.ComputeBackend{ .ptr = &marker, .vtable = &table };
    const config = gpt_mod.Config{ .family = .gemma, .ple_hidden_size = 256 };
    var executor = Runtime{ .context = .{ .allocator = std.testing.allocator, .io = std.testing.io, .backend = &backend, .model = &config, .kv_dtype = .f16, .identity = null } };
    // No KV/allocator callback is permitted before the replay exclusion.
    var source: NativeDecodeState = undefined;
    try std.testing.expectError(error.UnsupportedCompactionQueryReplay, executor.collectAttentionMatchQueries(&.{ 1, 2 }, &source, .{}));
    table.regions.replay.requested = null;
    try std.testing.expectError(error.UnsupportedCompactionQueryRoute, executor.collectAttentionMatchQueries(&.{ 1, 2 }, &source, .{ .repeat_mode = .exact_split }));
    try std.testing.expectError(error.UnsupportedCompactionQueryRoute, cuda_compute.CudaCompute.AttentionMatchRepeatScope.begin(&backend, true, 1, .{}));
}

test "checkpoint request admission validates the actual route and exact append boundary" {
    const max = native_kv_checkpoint.max_context_tokens;
    try validateAppendCapacity(max - 1, 1);
    try std.testing.expectError(error.KvCheckpointAppendLimit, validateAppendCapacity(max - 1, 2));
    try std.testing.expectError(error.KvCheckpointAppendLimit, validateAppendCapacity(max + 1, 0));
    try std.testing.expectError(error.KvCheckpointAppendLimit, validateAppendCapacity(1, std.math.maxInt(usize)));

    const Probe = struct {
        fn kind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
    };
    var state: u8 = 0;
    var table = @import("../ops/native_compute.zig").vtable_impl;
    table.backendKind = Probe.kind;
    const backend = ops.ComputeBackend{ .ptr = &state, .vtable = &table };
    const config = gpt_mod.Config{ .family = .gemma, .ple_hidden_size = 256 };
    const id = native_kv_checkpoint.Identity{ .weights = @splat(1), .tokenizer = @splat(2), .template = @splat(3), .layout = @splat(4) };
    var context = Context{ .allocator = std.testing.allocator, .backend = &backend, .model = &config, .kv_dtype = .f16, .identity = id };
    var request = AdmissionRequest{ .prepare = true, .restoring = false, .scheduled = false, .has_media = false, .exact_hybrid = true, .compaction = false, .prompt_cache_requested = false, .speculation = false };
    try std.testing.expectError(error.UnsupportedAttentionMatchRoute, validateAdmission(context, request));
    if (comptime !build_options.enable_cuda) return;
    const owner = try std.testing.allocator.create(cuda_compute.CudaCompute);
    defer std.testing.allocator.destroy(owner);
    const canonical = owner.computeBackend();
    context.backend = &canonical;
    try validateAdmission(context, request);
    request.restoring = true;
    try std.testing.expectError(error.UnsupportedAttentionMatchRoute, validateAdmission(context, request));
    request.prepare = false;
    try validateAdmission(context, request);
    request.has_media = true;
    try std.testing.expectError(error.UnsupportedAttentionMatchRoute, validateAdmission(context, request));
    request.has_media = false;
    context.routes.compiled_partition = true;
    try std.testing.expectError(error.UnsupportedAttentionMatchRoute, validateAdmission(context, request));
    context.routes.compiled_partition = false;
    context.kv_dtype = .f32;
    try std.testing.expectError(error.UnsupportedAttentionMatchRoute, validateAdmission(context, request));
}

test "checkpoint donor geometry agrees across export and restore for shared Gemma4 layers" {
    const config = gpt_mod.Config{
        .family = .gemma,
        .num_hidden_layers = 42,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .sliding_window = 512,
        .num_kv_shared_layers = 18,
        .ple_hidden_size = 256,
    };
    var export_donors: [42]runtime.kv.attention_match_snapshot.Donor = undefined;
    var restore_donors: [42]runtime.kv.attention_match_resume.Geometry = undefined;
    var clone_donors: [42]runtime.kv.device_clone.Donor = undefined;
    var clone_mapping: [42]u32 = undefined;
    var export_mapping: [42]u32 = undefined;
    var restore_mapping: [42]u32 = undefined;
    const count = try resolveDonorGeometry(&config, &export_donors, &export_mapping);
    try std.testing.expectEqual(@as(usize, 24), count);
    try std.testing.expectEqual(count, try resolveDonorGeometry(&config, &restore_donors, &restore_mapping));
    try std.testing.expectEqualSlices(u32, &export_mapping, &restore_mapping);
    try std.testing.expectEqual(count, try resolveDonorGeometry(&config, &clone_donors, &clone_mapping));
    try std.testing.expectEqualSlices(u32, &export_mapping, &clone_mapping);
    var global: usize = 0;
    for (export_donors[0..count], restore_donors[0..count], clone_donors[0..count]) |exported, restored, cloned| {
        try std.testing.expectEqual(exported.layer, restored.layer);
        try std.testing.expectEqual(exported.window, restored.window);
        try std.testing.expectEqual(exported.heads, restored.heads);
        try std.testing.expectEqual(exported.dim, restored.dim);
        try std.testing.expectEqual(exported.layer, cloned.layer);
        try std.testing.expectEqual(exported.heads, cloned.heads);
        try std.testing.expectEqual(exported.dim, cloned.dim);
        try std.testing.expectEqual(@as(u32, 2), exported.heads);
        try std.testing.expectEqual(@as(u32, if (exported.window == 0) 512 else 256), exported.dim);
        global += @intFromBool(exported.window == 0);
    }
    try std.testing.expectEqual(@as(usize, 4), global);
    // The final local and global layers both borrow from the final group
    // of physical donors, preserving local/global geometry across aliases.
    try std.testing.expectEqual(@as(u32, 22), export_donors[export_mapping[40]].layer);
    try std.testing.expectEqual(@as(u32, 23), export_donors[export_mapping[41]].layer);
    try std.testing.expectError(error.UnsupportedKvSnapshotLayout, resolveDonorGeometry(&config, export_donors[0..23], &export_mapping));
}

test "checkpoint suffix admission preserves the funded scratch and fairness bounds" {
    const allocator = std.testing.allocator;
    var admitted = try PrefillChunkPlan.init(allocator, 1024, 512, 4096, .shared, .balanced_candidate);
    defer admitted.deinit(allocator);

    var suffix = try planRestoredSuffix(allocator, admitted, 1024, 752);
    defer suffix.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 272), suffix.prompt_tokens);
    try std.testing.expectEqual(@as(usize, 256), suffix.max_chunk_rows);
    try std.testing.expectEqual(admitted.max_scratch_bytes, suffix.max_scratch_bytes);
    try std.testing.expectEqual(admitted.fairness, suffix.fairness);
    try std.testing.expectEqual(@as(usize, 2), suffix.chunks.len);
    try std.testing.expectEqual(@as(usize, 16), suffix.chunks[1].rows);
    try std.testing.expectEqual(.prefer_quantized, suffix.chunks[1].weight_route_hint);
    try std.testing.expectError(error.InvalidPrefillChunkPlan, planRestoredSuffix(allocator, admitted, 1023, 752));
    try std.testing.expectError(error.InvalidPrefillChunkPlan, planRestoredSuffix(allocator, admitted, 1024, 1024));
}
