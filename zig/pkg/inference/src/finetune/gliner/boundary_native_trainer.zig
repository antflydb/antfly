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

//! Managed CPU/resident-Metal training over immutable named JSONL snapshots. The caller
//! holds the verified source store/tokenizer and dataset leases for this job.
//! One controller owns all trainable weights/moments; one bounded graph cache
//! survives matching batch geometries. A failed step never advances data order.
const std = @import("std");
const ml = @import("ml").graph;
const model = @import("../../models/gliner_boundary.zig");
const bundle = @import("../../models/gliner_boundary_bundle.zig");
const native = @import("../../ops/native_compute.zig");
const ops = @import("../../ops/ops.zig");
const Budget = @import("../../runtime/bounded_allocator.zig").BoundedAllocator;
const Control = @import("../../execution_control.zig").InferenceExecutionControl;
const controller = @import("../seeded_gradient_trainer.zig");
const run = @import("boundary_run.zig");
const data = @import("boundary_dataset.zig");
const step = @import("boundary_train_step.zig");
const encoder = @import("boundary_encoder_graph.zig");
const qat_mod = @import("boundary_qat.zig");
const peft = @import("boundary_peft_graph.zig");
const adapters = @import("boundary_adapter_layout.zig");
const processor = @import("../../pipelines/gliner_boundary_processor.zig");
const schema = @import("../../pipelines/extraction_schema.zig");
const targets = @import("boundary_targets.zig");
const seeded = @import("../../graph/seeded_training.zig");
const objectives = @import("boundary_train_objectives.zig");
const distillation = @import("boundary_distillation.zig");
const neck_fit = @import("boundary_distillation_fit.zig");
const regex = @import("../../pipelines/extraction_regex.zig");
const export_mod = @import("boundary_training_export.zig");
const source_mod = @import("boundary_training_source.zig");
const backend_mod = @import("boundary_training_backend.zig");
const transfer_mod = @import("boundary_training_transfer.zig");
const synthetic = @import("boundary_synthetic_adapter_fixture.zig");
const SyntheticFixture = if (@import("builtin").is_test) ?*const synthetic.Fixture else void;
const Allocator = std.mem.Allocator;

pub const Limits = struct {
    max_host_bytes: usize = 6 * 1024 * 1024 * 1024,
    max_backend_bytes: usize = 4 * 1024 * 1024 * 1024,
    /// Resident device payloads are admitted explicitly. This independent
    /// backend heap cap includes CT handles, shapes, runtime and driver metadata.
    max_backend_host_bytes: usize = 128 * 1024 * 1024,
    max_combined_bytes: usize = 12 * 1024 * 1024 * 1024,
    /// Regional jobs reserve this complete caller-side arena, including its
    /// growth slack, draws, binding vectors and CPU gradient readbacks.
    max_recomputed_batch_scratch_bytes: usize = 512 * 1024 * 1024,
    optimizer: controller.Limits = .{},
    run: run.Limits = .{},
    step: step.Limits = .{},
    peft: peft.Limits = .{},
    differentiation: seeded.Options = .{},
};
pub const DecisionEvents = @import("boundary_training_decisions.zig");
pub const TeacherStates = distillation.TeacherStates;
pub const Teacher = distillation.Teacher;
pub const Distillation = struct {
    teacher: Teacher,
    weight: f32 = 1,
    /// Also train the task heads on the rows' labels. Pure distillation
    /// builds no head, so every head weight stays exactly as loaded.
    heads: bool = false,
    /// Fit the (identity) neck in closed form before the first update.
    fit: neck_fit.Options = .{},
    /// Borrowed diagnostics: sees each step's aligned student and teacher rows.
    observer: ?distillation.Observer = null,
    /// Encode the next microbatch's teacher states on this `Io` while the
    /// current step runs. The prefetch is a cache: it never enters the
    /// checkpoint or fingerprint, and a mismatched one is discarded.
    prefetch: ?std.Io = null,
};
pub const Options = struct {
    /// Borrowed diagnostics over decisions already produced by the step.
    decision_observer: ?DecisionEvents.Observer = null,
    run: run.Config,
    execution: controller.Execution = .native,
    attention_profile: step.AttentionProfile = .materialized_v1,
    activation_profile: step.ActivationProfile = .retained_v1,
    /// Reservation of the verified source owner, including immutable files,
    /// decoded tokenizer, named tensor metadata and any alignment copies.
    source_reserved_bytes: usize,
    calibration_sha256: ?[32]u8 = null,
    test_sha256: ?[32]u8 = null,
    peft: ?peft.Config = null,
    qat: ?qat_mod.Schedule = null,
    processor: processor.Options = .{},
    capacities: step.Capacities = .{},
    weights: objectives.Weights = .{},
    gold_start: f32 = 1,
    gold_end: f32 = 0.25,
    gold_hold_fraction: f32 = 0.15,
    require_gold_relation_coverage: bool = false,
    regex: regex.ContextOptions = .{},
    /// Antenna feature distillation (boundary_distillation.zig).
    distillation: ?Distillation = null,
    limits: Limits = .{},

    pub fn stepObjectives(self: Options) step.Objectives {
        const value = self.distillation orelse return .{};
        return .{ .heads = value.heads, .distillation = true };
    }
};
pub const Report = struct {
    epoch: u64,
    batch: u32,
    examples: u32,
    terms: ?objectives.Terms,
    coverage: step.Coverage = .{},
    optimizer: controller.Result,
    decision_fingerprint: ?[32]u8 = null,
    host_peak_bytes: usize,
    backend_peak_bytes: usize,
    resident_device_upper_bound_bytes: usize = 0,
    transfers: transfer_mod.Diagnostics = .{},
    qat_bindings: usize = 0,
    resident_gradient_control_bytes: usize = 0,
    /// Internal kernel scalar observations are conservatively admitted. This
    /// is separate from measured objective/gradient transfer diagnostics.
    resident_instruction_control_readback_upper_bound_bytes: usize = 0,
    /// Terms retain the model's component diagnostics. In the pinned trainer's
    /// wholly disconnected case the actual optimizer objective is zero and
    /// every selected parameter receives an explicit zero gradient.
    zero_loss_fallback: bool = false,
};

pub const MemoryPhase = enum { initialization, batch_preparation, graph_preparation, forward_backward, gradient_readback, optimizer, checkpoint, restore, export_snapshot, job };
pub const MemoryDomain = enum { host, backend, job };
pub const MemoryFailure = struct {
    phase: MemoryPhase,
    domain: MemoryDomain,
    allocation: Budget.AllocationFailure,
};

/// One synchronous operation's terminal allocation failures. This is separate
/// from the allocator's sticky `denied` statistic: a prior failed resize or
/// retry must not turn a genuine backing allocator OOM into a declared denial.
pub const MemoryFailures = struct {
    mutex: std.atomic.Mutex = .unlocked,
    phase: MemoryPhase = .initialization,
    last: ?MemoryFailure = null,

    fn lock(self: *@This()) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }
    pub fn begin(self: *@This(), phase: MemoryPhase) void {
        self.lock();
        defer self.mutex.unlock();
        self.phase = phase;
        self.last = null;
    }
    pub fn snapshot(self: *@This()) ?MemoryFailure {
        self.lock();
        defer self.mutex.unlock();
        return self.last;
    }
    pub fn translate(self: *@This(), err: anyerror) anyerror {
        if (err != error.OutOfMemory) return err;
        const failure = self.snapshot() orelse return err;
        if (failure.allocation.kind != .declared_limit) return err;
        return switch (failure.domain) {
            .host => error.BoundaryTrainingHostMemoryLimitExceeded,
            .backend => error.BoundaryTrainingBackendMemoryLimitExceeded,
            .job => error.BoundaryTrainingJobMemoryLimitExceeded,
        };
    }
    pub fn report(self: *@This(), err: anyerror) anyerror {
        const translated = self.translate(err);
        if (err == error.OutOfMemory) if (self.snapshot()) |failure| {
            const details = failure.allocation;
            std.log.warn("GLiNER2.5 training allocation failed: phase={s} domain={s} reason={s} requested_bytes={d} live_bytes={d} peak_bytes={d} limit_bytes={d}", .{
                @tagName(failure.phase), @tagName(failure.domain), @tagName(details.kind), details.requested_bytes, details.live_bytes, details.peak_bytes, details.limit_bytes,
            });
        };
        return translated;
    }
};

pub const MemoryObserver = struct {
    failures: *MemoryFailures,
    domain: MemoryDomain,

    pub fn attach(self: *@This(), budget: *Budget) void {
        budget.failure_context = self;
        budget.allocation_failed = observe;
    }
    fn observe(raw: ?*anyopaque, failure: Budget.AllocationFailure) void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        self.failures.lock();
        defer self.failures.mutex.unlock();
        self.failures.last = .{ .phase = self.failures.phase, .domain = self.domain, .allocation = failure };
    }
    fn observeDeclared(raw: ?*anyopaque, failure: Budget.AllocationFailure) void {
        // The enclosing host allocator already reported a backing failure.
        // Preserve its precise declared/backing cause through this child.
        if (failure.kind == .declared_limit) observe(raw, failure);
    }
};

/// A process-level resource manager must reserve this conservative amount
/// before constructing the trainer. Allocations inside the job are additionally
/// enforced by the independent host and backend budgets below.
pub fn admissionBytes(source: bundle.Identity, dataset: *const data.Dataset, source_reserved_bytes: usize, limits: Limits) !usize {
    var source_bytes = source.weight.size_bytes;
    for (source.sidecars) |sidecar| source_bytes = std.math.add(u64, source_bytes, sidecar.size_bytes) catch return error.BoundaryTrainingRunLimitExceeded;
    if (source_reserved_bytes < source_bytes) return error.InvalidBoundaryTrainingSourceReservation;
    var total = std.math.add(usize, limits.max_host_bytes, limits.max_backend_bytes) catch return error.BoundaryTrainingRunLimitExceeded;
    total = std.math.add(usize, total, source_reserved_bytes) catch return error.BoundaryTrainingRunLimitExceeded;
    total = std.math.add(usize, total, dataset.options.limits.max_host_bytes) catch return error.BoundaryTrainingRunLimitExceeded;
    if (total > limits.max_combined_bytes) return error.BoundaryTrainingRunLimitExceeded;
    return total;
}

pub const Trainer = struct {
    backing: Allocator,
    host_budget: Budget,
    backend_budget: Budget,
    memory_failures: MemoryFailures = .{},
    host_observer: MemoryObserver = undefined,
    backend_observer: MemoryObserver = undefined,
    backend: *backend_mod.Owner,
    cb: ops.ComputeBackend,
    optimizer: controller.Trainer,
    validators: regex.Context,
    model_config: model.Config,
    options: Options,
    run_plan: run.Plan,
    dataset: *const data.Dataset,
    tokenizer: @import("inference_tokenizer").Tokenizer,
    adapter_layout: ?adapters.Layout = null,
    plan: ?step.Plan = null,
    plan_key: ?[32]u8 = null,
    recomputed_future_host_bytes: usize = 0,
    order: []u32 = &.{},
    order_epoch: ?u64 = null,
    prefetch: ?*Prefetch = null,
    /// Microbatches whose teacher states came from a prefetch (diagnostics).
    prefetched_microbatches: u64 = 0,
    fingerprint: [32]u8,
    resident_device_upper_bound_bytes: usize = 0,
    busy: std.atomic.Value(bool) = .init(false),
    synthetic_fixture: SyntheticFixture = if (@import("builtin").is_test) null else {},

    /// Original parameters borrow the verified named source store. All chosen
    /// trainables are copied into the sole controller; frozen weights retain
    /// the caller's immutable model lease. Adapter slots are enrolled globally,
    /// including modules absent from the first batch's task schema.
    pub fn init(a: Allocator, store: *native.WeightStore, tokenizer: @import("inference_tokenizer").Tokenizer, source: bundle.Identity, config: model.Config, dataset: *const data.Dataset, original: []const run.Parameter, options: Options, control: ?Control) !*Trainer {
        return initInternal(a, store, tokenizer, source, config, dataset, original, options, control, if (@import("builtin").is_test) null else {});
    }

    /// Synthetic source-oracle construction only. No JSON/env option or live
    /// owner mutation API can select this path in a production executable.
    pub fn initWithSyntheticAdapterFixtureForTest(a: Allocator, store: *native.WeightStore, tokenizer: @import("inference_tokenizer").Tokenizer, source: bundle.Identity, config: model.Config, dataset: *const data.Dataset, original: []const run.Parameter, options: Options, control: ?Control, fixture: *const synthetic.Fixture) !*Trainer {
        if (!@import("builtin").is_test) @compileError("Synthetic NativeTrainer construction is test-only");
        if (options.peft == null) return error.InvalidSyntheticAdapterFixture;
        return initInternal(a, store, tokenizer, source, config, dataset, original, options, control, fixture);
    }

    fn initInternal(a: Allocator, store: *native.WeightStore, tokenizer: @import("inference_tokenizer").Tokenizer, source: bundle.Identity, config: model.Config, dataset: *const data.Dataset, original: []const run.Parameter, requested: Options, control: ?Control, fixture: SyntheticFixture) !*Trainer {
        // A device job's every step is one forward of a plan over the
        // backend; `resident_*` names the device (plan-execution.md,
        // "Training on plans, S2 round 5").
        var options = requested;
        options.execution = requested.execution.onPlan();
        try check(control);
        _ = try admissionBytes(source, dataset, options.source_reserved_bytes, options.limits);
        if (options.activation_profile == .layer_recompute_v1 and options.limits.max_recomputed_batch_scratch_bytes == 0) return error.InvalidBoundaryTrainingRun;
        if (source.backbone != config.backbone or options.processor.control != null or options.regex.compile_options.control != null or options.regex.match_options.control != null or options.limits.step.targets.regex_context != null or options.limits.step.targets.validate_value_fn != null) return error.InvalidBoundaryTrainingRun;
        const is_adapter = options.run.mode == .lora or options.run.mode == .dora;
        if (is_adapter != (options.peft != null)) return error.InvalidBoundaryTrainingRun;
        if (options.peft) |p| if (p.mode != .train or (p.kind == .dora) != (options.run.mode == .dora)) return error.InvalidBoundaryTrainingRun;
        for (original) |parameter| if (parameter.kind != .original) return error.InvalidBoundaryTrainingParameters;
        const self = try a.create(Trainer);
        errdefer a.destroy(self);
        if (options.execution.isResident() and (options.limits.max_backend_host_bytes == 0 or options.limits.max_backend_host_bytes >= options.limits.max_backend_bytes)) return error.BoundaryTrainingRunLimitExceeded;
        self.* = .{ .backing = a, .host_budget = .{ .backing = a, .limit = options.limits.max_host_bytes }, .backend_budget = .{ .backing = a, .limit = if (options.execution.isResident()) options.limits.max_backend_host_bytes else options.limits.max_backend_bytes }, .backend = undefined, .cb = undefined, .optimizer = undefined, .validators = undefined, .model_config = config, .options = options, .run_plan = undefined, .dataset = dataset, .tokenizer = tokenizer, .fingerprint = undefined };
        self.synthetic_fixture = fixture;
        errdefer std.debug.assert(self.host_budget.live == 0 and self.backend_budget.live == 0);
        self.host_observer = .{ .failures = &self.memory_failures, .domain = .host };
        self.host_observer.attach(&self.host_budget);
        self.backend_observer = .{ .failures = &self.memory_failures, .domain = .backend };
        self.backend_observer.attach(&self.backend_budget);
        self.initialize(store, source, original, control) catch |err| return self.memory_failures.report(err);
        return self;
    }

    fn initialize(self: *Trainer, store: *native.WeightStore, source: bundle.Identity, original: []const run.Parameter, control: ?Control) !void {
        const options = self.options;
        const config = self.model_config;
        const dataset = self.dataset;
        const tokenizer = self.tokenizer;
        const host = self.host_budget.allocator();
        self.validators = regex.Context.init(host, options.regex);
        errdefer self.validators.deinit();
        if (options.qat) |q| try qat_mod.validate(q, options.peft, options.execution.backendKind() == .cuda);
        var run_config = options.run;
        if (options.peft) |p| {
            self.adapter_layout = try self.initializeAdapterLayout(host, source, p, original);
            run_config.adapter_config_sha256 = self.adapter_layout.?.fingerprint;
        }
        errdefer if (self.adapter_layout) |*layout| layout.deinit();
        self.run_plan = try run.Plan.init(run_config, source, .{ .train_sha256 = dataset.sha256, .schema_sha256 = dataset.schemas_sha256, .calibration_sha256 = options.calibration_sha256, .test_sha256 = options.test_sha256, .examples = std.math.cast(u32, dataset.index.len) orelse return error.BoundaryTrainingRunLimitExceeded }, options.limits.run);
        if (options.qat) |q| {
            try q.check(self.run_plan.total_optimizer_steps);
            _ = try qat_mod.shadowBytes(self.adapter_layout.?, q);
        }
        // Validate the actual schedule before reading or updating any batch.
        _ = try objectives.scales(config.head, .{ .optimizer_step = 0, .total_optimizer_steps = self.run_plan.total_optimizer_steps, .gold_start = options.gold_start, .gold_end = options.gold_end, .gold_hold_fraction = options.gold_hold_fraction });
        inline for (comptime std.meta.fieldNames(objectives.Weights)) |reflected_name| {
            const weight = @field(options.weights, reflected_name);
            if (!std.math.isFinite(weight) or weight < 0) return error.InvalidBoundaryTrainingRun;
        }
        if (options.distillation) |value| {
            // Recomputation regions end at the trunk, before the neck.
            if (!std.math.isFinite(value.weight) or value.weight <= 0 or options.activation_profile != .retained_v1) return error.InvalidBoundaryTrainingRun;
        }
        var arena = std.heap.ArenaAllocator.init(host);
        defer arena.deinit();
        const scratch = arena.allocator();
        var parameters = std.ArrayListUnmanaged(run.Parameter).empty;
        try parameters.appendSlice(scratch, original);
        if (self.adapter_layout) |layout| for (layout.modules) |descriptor| {
            try check(control);
            const base = for (original) |parameter| {
                if (std.mem.eql(u8, parameter.name, descriptor.base_name)) break parameter.values;
            } else return error.MissingBoundaryAdapterBase;
            // Initialization storage is temporary. Trainer.init owns its own
            // final A/B/magnitude slots and checkpoint state.
            const initialized = try self.initializeAdapterWeights(scratch, descriptor, base, run_config.seed);
            const a_dims = try scratch.dupe(i32, &.{ @intCast(descriptor.rank), @intCast(descriptor.target.in_dim) });
            const b_dims = try scratch.dupe(i32, &.{ @intCast(descriptor.target.out_dim), @intCast(descriptor.rank) });
            try parameters.append(scratch, .{ .name = descriptor.a_name, .canonical_name = descriptor.a_name, .dimensions = a_dims, .values = initialized.a, .kind = .adapter });
            try parameters.append(scratch, .{ .name = descriptor.b_name, .canonical_name = descriptor.b_name, .dimensions = b_dims, .values = initialized.b, .kind = .adapter });
            if (initialized.magnitude) |values| try parameters.append(scratch, .{ .name = descriptor.magnitude_name.?, .canonical_name = descriptor.magnitude_name.?, .dimensions = try scratch.dupe(i32, &.{@intCast(descriptor.target.out_dim)}), .values = values, .kind = .adapter });
        };
        if (options.distillation) |value| if (value.fit.rows != 0) {
            try self.fitNeck(store, parameters.items, value, scratch, control);
        };
        const selected = try self.run_plan.selectParameters(scratch, parameters.items);
        const backend_limits = backend_mod.Limits{
            .max_frozen_device_bytes = options.limits.max_backend_bytes,
            .max_combined_bytes = options.limits.max_backend_bytes,
            .max_device_allocation_bytes = if (options.execution.backendKind() == .cuda)
                options.limits.max_backend_bytes - options.limits.max_backend_host_bytes
            else
                options.limits.max_backend_bytes,
        };
        const backend_admission = try backend_mod.estimate(original, selected, options.execution, backend_limits);
        if (options.execution.isResident()) {
            var device_state_bytes: usize = 0;
            var upload_bytes = backend_admission.upload_staging_bytes;
            for (selected) |parameter| {
                device_state_bytes = try std.math.add(usize, device_state_bytes, try std.math.mul(usize, parameter.values.len, 16));
                upload_bytes = @max(upload_bytes, try std.math.mul(usize, parameter.values.len, 4));
            }
            const fixed = try std.math.add(usize, backend_admission.frozen_device_bytes, device_state_bytes);
            const bound = try std.math.add(usize, fixed, try std.math.add(usize, options.limits.max_backend_host_bytes, @max(upload_bytes, 2 * 1024 * 1024)));
            if (bound > options.limits.max_backend_bytes) return error.BoundaryTrainingRunLimitExceeded;
            self.resident_device_upper_bound_bytes = bound;
        }
        self.backend = try backend_mod.Owner.init(self.backend_budget.allocator(), store, original, selected, options.execution, backend_limits, control);
        errdefer self.backend.deinit();
        self.cb = self.backend.cb;
        self.cb.execution_control = control;
        defer self.cb.execution_control = null;
        if (options.execution.backendKind() == .cuda) try self.run_plan.enableCudaFusedAdamW();
        var optimizer_config = self.run_plan.optimizerConfig(options.limits.optimizer);
        optimizer_config.execution = options.execution;
        // Full/heads use the independently captured released-model order.
        // PEFT retains its existing profile until adapter registration order
        // has its own pinned CUDA oracle; base parameter order cannot stand in.
        if (options.execution.backendKind() == .cuda and options.run.mode != .lora and options.run.mode != .dora)
            optimizer_config.pytorch_clip_order = try self.run_plan.pytorchClippingOrder(scratch, parameters.items, selected);
        self.optimizer = try controller.Trainer.init(host, &self.cb, selected, optimizer_config);
        errdefer self.optimizer.deinit();
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly.boundary-native-trainer.v1\x00");
        hash.update("pinned_all_trainable_zero_loss_fallback_v1\x00");
        if (options.execution.isResident()) hash.update("resident_f32_optimizer_v1\x00");
        if (@import("build_options").enable_cuda and options.execution.backendKind() == .cuda) {
            hash.update("cuda_f32_training_v41_blas_identity\x00");
            // Identical SGEMM operands can follow different reduction orders
            // across cuBLAS releases. Never resume under an unrecorded runtime.
            var blas_version: [4]u8 = undefined;
            std.mem.writeInt(u32, &blas_version, self.backend.cuda_backend.?.training_blas.?.version, .little);
            hash.update(&blas_version);
            const math_hash = @import("../../ops/cuda/training_math.zig").artifactHash();
            hash.update(&math_hash);
            // Scan partitioning and reduction CTA geometry depend on the device.
            var scan_sms: [4]u8 = undefined;
            std.mem.writeInt(u32, &scan_sms, self.backend.cuda_backend.?.training_math.?.multiprocessors, .little);
            hash.update(&scan_sms);
            std.mem.writeInt(u32, &scan_sms, self.backend.cuda_backend.?.training_math.?.max_threads_per_multiprocessor, .little);
            hash.update(&scan_sms);
            std.mem.writeInt(u32, &scan_sms, self.backend.cuda_backend.?.training_math.?.shared_memory_per_block, .little);
            hash.update(&scan_sms);
            const attention_hash = @import("../../ops/cuda/boundary_attention.zig").artifactHashForDevice(self.backend.cuda_backend.?.ctx.info.compute_major);
            hash.update(&attention_hash);
        }
        if (options.attention_profile != .materialized_v1) {
            hash.update("attention_profile\x00");
            hash.update(@tagName(options.attention_profile));
            hash.update("\x00");
        }
        hash.update(&try self.run_plan.fingerprint(scratch));
        if (options.qat) |q| {
            hash.update("gliner25-qat-v1");
            hash.update(try std.json.Stringify.valueAlloc(scratch, q, .{}));
        }
        if (options.activation_profile != .retained_v1) {
            hash.update("activation_profile\x00");
            hash.update(@tagName(options.activation_profile));
            hash.update("\x00");
        }
        // The model serializes its pre-neck fields exactly as before the neck
        // existed, so existing run fingerprints (and durable resumes) hold.
        const model_settings = .{ .version = config.version, .architecture_version = config.architecture_version, .max_len = config.max_len, .backbone = config.backbone, .head = config.head, .encoder = config.encoder };
        const settings = try std.json.Stringify.valueAlloc(scratch, .{ .model = model_settings, .capacities = options.capacities, .weights = options.weights, .gold_start = options.gold_start, .gold_end = options.gold_end, .gold_hold_fraction = options.gold_hold_fraction, .require_gold_relation_coverage = options.require_gold_relation_coverage, .word_splitter = options.processor.word_splitter, .validators = "native_python312_unicode15_v1" }, .{});
        hash.update(settings);
        if (config.neck != .none) {
            hash.update("\x00neck\x00");
            hash.update(@tagName(config.neck));
            hash.update("\x00");
        }
        if (options.distillation) |value| {
            hash.update("\x00distillation.zspace_mse.v1\x00");
            hash.update(&value.teacher.identity);
            hash.update(std.mem.asBytes(&value.weight));
            hash.update(&.{@intFromBool(value.heads)});
            if (value.fit.rows != 0) {
                hash.update("\x00neck_fit.ridge_normal_equations.v1\x00");
                hash.update(std.mem.asBytes(&value.fit.rows));
                hash.update(std.mem.asBytes(&value.fit.ridge));
            }
        }
        self.fingerprint = hash.finalResult();
        var processor_options = options.processor;
        processor_options.control = control;
        var target_options = options.limits.step.targets;
        target_options.gold_capacity = options.capacities.gold_per_query orelse config.head.max_gold_per_query;
        target_options.allow_unsupervised = options.distillation != null;
        try dataset.preflight(tokenizer, processor_options, target_options, control, null);
        try check(control);
    }

    /// Replaces the identity neck in `parameters` (borrowed source values) with
    /// its closed-form fit; the optimizer copies the fitted values.
    fn fitNeck(self: *Trainer, store: *native.WeightStore, parameters: []run.Parameter, value: Distillation, scratch: Allocator, control: ?Control) !void {
        const config = self.model_config;
        if (config.neck != .linear or self.options.peft != null) return error.InvalidBoundaryNeckFit;
        const h = config.encoder.hidden_size;
        var weight_index: ?usize = null;
        var bias_index: ?usize = null;
        for (parameters, 0..) |parameter, index| {
            if (std.mem.eql(u8, parameter.name, model.neck_prefix ++ ".weight")) weight_index = index;
            if (std.mem.eql(u8, parameter.name, model.neck_prefix ++ ".bias")) bias_index = index;
        }
        const w = weight_index orelse return error.InvalidBoundaryNeckFit;
        const b = bias_index orelse return error.InvalidBoundaryNeckFit;
        try neck_fit.requireIdentity(parameters[w].values, parameters[b].values, h);
        var fitted = try neck_fit.fit(self.host_budget.allocator(), .{ .store = store, .config = config, .dataset = self.dataset, .tokenizer = self.tokenizer, .processor = self.options.processor, .batch_size = self.options.run.batch_size, .execution = self.options.execution, .encoder_limits = self.options.limits.step.encoder }, value.teacher, value.fit, control);
        defer fitted.deinit();
        std.log.info("Antenna neck fit: rows={d} explained_variance={d:.4}", .{ fitted.rows, fitted.r2 });
        parameters[w].values = try scratch.dupe(f32, fitted.weight);
        parameters[b].values = try scratch.dupe(f32, fitted.bias);
    }

    fn initializeAdapterLayout(self: *const Trainer, a: Allocator, source: bundle.Identity, config: peft.Config, original: []const run.Parameter) !adapters.Layout {
        if (comptime @import("builtin").is_test) {
            if (self.synthetic_fixture) |fixture| return fixture.layout(a, self.model_config, config, original, self.options.limits.peft);
        }
        return adapters.init(a, source.backbone, config, self.options.limits.peft);
    }

    fn initializeAdapterWeights(self: *const Trainer, a: Allocator, descriptor: adapters.Descriptor, base: []const f32, seed: u64) !peft.InitialWeights {
        if (comptime @import("builtin").is_test) {
            if (self.synthetic_fixture) |fixture| return fixture.initialFor(a, descriptor);
        }
        return descriptor.initialize(a, base, seed);
    }

    pub fn deinit(self: *Trainer) void {
        std.debug.assert(!self.busy.load(.acquire));
        self.discardPrefetch();
        const a = self.host_budget.allocator();
        if (self.plan) |*plan| plan.deinit();
        self.validators.deinit();
        a.free(self.order);
        self.optimizer.deinit();
        if (self.adapter_layout) |*layout| layout.deinit();
        self.backend.deinit();
        std.debug.assert(self.host_budget.live == 0 and self.backend_budget.live == 0);
        self.backing.destroy(self);
    }

    pub fn save(self: *Trainer, path: []const u8, control: ?Control) !void {
        try self.enter();
        defer self.leave();
        self.memory_failures.begin(.checkpoint);
        self.optimizer.save(path, self.fingerprint, control) catch |err| return self.memory_failures.report(err);
    }

    pub fn restore(self: *Trainer, path: []const u8, control: ?Control) !void {
        _ = try self.restorePinned(path, null, control);
    }

    pub fn restorePinned(self: *Trainer, path: []const u8, expected_state_sha256: ?[32]u8, control: ?Control) !controller.RestoreReceipt {
        try self.enter();
        defer self.leave();
        self.memory_failures.begin(.restore);
        return self.restorePinnedOwned(path, expected_state_sha256, control) catch |err| return self.memory_failures.report(err);
    }

    fn restorePinnedOwned(self: *Trainer, path: []const u8, expected_state_sha256: ?[32]u8, control: ?Control) !controller.RestoreReceipt {
        if (self.options.execution.isResident()) {
            var upload: usize = 2 * 1024 * 1024;
            for (self.optimizer.owner.regular_params.items) |slot| upload = @max(upload, try std.math.mul(usize, slot.weights.len, 4));
            try self.admitResident(try std.math.add(usize, self.optimizer.owner.device_trainable_bytes, upload));
        }
        const Validate = struct {
            fn apply(raw: ?*const anyopaque, identity: controller.Identity, accumulated: u32) !void {
                const plan: *const run.Plan = @ptrCast(@alignCast(raw.?));
                _ = try plan.position(identity, accumulated);
            }
        };
        try self.optimizer.restoreValidated(path, self.fingerprint, control, .{ .context = &self.run_plan, .validate = Validate.apply, .expected_state_sha256 = expected_state_sha256 });
        if (self.plan) |*plan| plan.deinit();
        self.plan = null;
        self.plan_key = null;
        self.discardPrefetch();
        self.host_budget.allocator().free(self.order);
        self.order = &.{};
        self.order_epoch = null;
        return self.optimizer.last_restore_receipt.?;
    }

    pub fn position(self: *Trainer) !run.Position {
        try self.enter();
        defer self.leave();
        return self.run_plan.position(self.optimizer.identity(), self.optimizer.owner.accum_count);
    }

    /// The caller reserves export scratch in addition to this trainer's live
    /// budgets. The busy lock keeps all slot values at one immutable epoch
    /// through validation, streaming, and atomic directory publication.
    pub fn exportSnapshot(self: *Trainer, a: Allocator, io: std.Io, source: *const source_mod.Source, output: []const u8, source_locator: ?[]const u8, limits: export_mod.Limits, control: ?Control) !export_mod.Result {
        try self.enter();
        defer self.leave();
        self.memory_failures.begin(.export_snapshot);
        return self.exportSnapshotOwned(a, io, source, output, source_locator, limits, control) catch |err| return self.memory_failures.report(err);
    }

    fn exportSnapshotOwned(self: *Trainer, a: Allocator, io: std.Io, source: *const source_mod.Source, output: []const u8, source_locator: ?[]const u8, limits: export_mod.Limits, control: ?Control) !export_mod.Result {
        if (!std.meta.eql(source.identity, self.run_plan.source)) return error.GlinerBoundaryArtifactMismatch;
        try self.optimizer.ensureHostState(control);
        const slots = try a.alloc(export_mod.Slot, self.optimizer.owner.regular_params.items.len);
        defer a.free(slots);
        for (slots, self.optimizer.owner.regular_params.items) |*slot, parameter| slot.* = .{ .name = parameter.name, .dimensions = parameter.dims, .values = parameter.weights };
        return export_mod.exportSnapshot(a, io, source, output, .{
            .mode = self.run_plan.config.mode,
            .slots = slots,
            .qat = self.options.qat,
            .adapter_layout = if (self.adapter_layout) |*layout| layout else null,
            .base_model_name_or_path = source_locator,
            .provenance = .{ .run_fingerprint = self.fingerprint, .dataset_sha256 = self.dataset.sha256, .schemas_sha256 = self.dataset.schemas_sha256, .optimizer_identity = self.optimizer.identity(), .accumulated_microbatches = self.optimizer.owner.accum_count },
        }, limits, control);
    }

    /// Estimate the final flushed artifact using current parameter metadata.
    /// Dimensions and slot inventory are stable across updates. Clearing the
    /// local estimate's accumulation field neither updates the owner nor allows
    /// export of an unfinished window; this method cannot publish files.
    pub fn estimateExportSnapshot(self: *Trainer, a: Allocator, source: *const source_mod.Source, source_locator: ?[]const u8, limits: export_mod.Limits, control: ?Control) !export_mod.Estimate {
        try self.enter();
        defer self.leave();
        if (!std.meta.eql(source.identity, self.run_plan.source)) return error.GlinerBoundaryArtifactMismatch;
        const slots = try a.alloc(export_mod.Slot, self.optimizer.owner.regular_params.items.len);
        defer a.free(slots);
        for (slots, self.optimizer.owner.regular_params.items) |*slot, parameter| slot.* = .{ .name = parameter.name, .dimensions = parameter.dims, .values = parameter.weights };
        return export_mod.estimateSnapshot(a, source, .{
            .mode = self.run_plan.config.mode,
            .slots = slots,
            .qat = self.options.qat,
            .adapter_layout = if (self.adapter_layout) |*layout| layout else null,
            .base_model_name_or_path = source_locator,
            .provenance = .{ .run_fingerprint = self.fingerprint, .dataset_sha256 = self.dataset.sha256, .schemas_sha256 = self.dataset.schemas_sha256, .optimizer_identity = self.optimizer.identity(), .accumulated_microbatches = 0 },
        }, limits, control);
    }

    /// One batch or one end-of-epoch partial flush. Null means the configured
    /// horizon is complete. Report production and checkpoint writes happen
    /// outside this transaction so callers can distinguish update/publication.
    pub fn next(self: *Trainer, control: ?Control) !?Report {
        try self.enter();
        defer self.leave();
        self.memory_failures.begin(.batch_preparation);
        // A planned execution runs the step as one forward of its plan.
        const plan = self.backend.plan orelse return self.nextOwned(control) catch |err| return self.memory_failures.report(err);
        plan.beginHostInputs(0x676c696e65727374);
        const report = self.nextOwned(control) catch |err| {
            plan.abandon();
            return self.memory_failures.report(err);
        };
        try plan.end();
        return report;
    }

    fn localPosition(self: *const Trainer, pos: run.Position) run.Position {
        const group = self.optimizer.collective orelse return pos;
        const slice = group.world.slice(pos.offset, pos.offset + pos.count);
        var local = pos;
        local.offset = @intCast(slice.start);
        local.count = @intCast(slice.end - slice.start);
        return local;
    }

    fn nextOwned(self: *Trainer, control: ?Control) !?Report {
        try check(control);
        const pos = self.localPosition(try self.run_plan.position(self.optimizer.identity(), self.optimizer.owner.accum_count));
        if (pos.complete) return null;
        if (pos.requires_flush) {
            self.memory_failures.begin(.optimizer);
            if (self.options.activation_profile == .layer_recompute_v1) try self.admitRecomputedFlush();
            // A restored epoch-end partial window can flush before a plan has
            // been built. Admit the pending optimizer state independently of
            // the forward/backward admission performed by ensurePlan.
            if (self.options.execution.isResident()) {
                const update = try self.optimizer.residentUpdateAdmission(self.host_budget.allocator());
                try self.admitResident(update.device_upper_bound_bytes);
            }
            const updated = try self.optimizer.flush(self.optimizer.identity(), control);
            return .{ .epoch = pos.epoch - 1, .batch = self.run_plan.batches_per_epoch, .examples = 0, .terms = null, .optimizer = updated, .host_peak_bytes = self.host_budget.peak, .backend_peak_bytes = self.backend_budget.peak, .resident_device_upper_bound_bytes = self.resident_device_upper_bound_bytes };
        }
        self.cb.execution_control = control;
        defer self.cb.execution_control = null;
        self.validators.options.compile_options.control = control;
        self.validators.options.match_options.control = control;
        self.validators.match_steps = 0;
        defer {
            self.validators.options.compile_options.control = null;
            self.validators.options.match_options.control = null;
        }
        const a = self.host_budget.allocator();
        // The microbatch and its teacher states come from the prefetch when
        // it was loaded for this position, else they are loaded here.
        var batch: Microbatch = undefined;
        var teacher_states: ?TeacherStates = null;
        defer if (teacher_states) |*states| states.deinit();
        if (self.takePrefetch(pos)) |prefetched| {
            // Join before taking the batch: the worker borrows its items and
            // prepared batch until the encode returns.
            const encoded = prefetched.future.await(prefetched.io);
            batch = prefetched.batch;
            a.destroy(prefetched);
            errdefer batch.deinit();
            teacher_states = try encoded;
        } else {
            batch = try self.loadMicrobatch(a, pos, control);
            errdefer batch.deinit();
            if (self.options.distillation) |value| teacher_states = try value.teacher.encode(value.teacher.ptr, a, batch.inputs, &batch.prepared, control);
        }
        defer batch.deinit();
        const schemas = batch.schemas;
        const annotations = batch.annotations;
        const prepared = &batch.prepared;
        // Overlap the next microbatch's teacher encode with this step.
        self.startPrefetch(a, control);
        var caller_budget = Budget{ .backing = a, .limit = self.options.limits.max_recomputed_batch_scratch_bytes };
        var caller_observer = MemoryObserver{ .failures = &self.memory_failures, .domain = .host };
        caller_observer.attach(&caller_budget);
        caller_budget.allocation_failed = MemoryObserver.observeDeclared;
        defer std.debug.assert(caller_budget.live == 0);
        var arena = std.heap.ArenaAllocator.init(if (self.options.activation_profile == .layer_recompute_v1) caller_budget.allocator() else a);
        defer arena.deinit();
        const scratch = arena.allocator();
        self.memory_failures.begin(.graph_preparation);
        try self.ensurePlan(prepared, schemas, control);
        self.memory_failures.begin(.batch_preparation);
        const plan = &self.plan.?;
        const instruction_control_readback_upper_bound = try plan.instructionControlReadbackUpperBound();
        const identity = self.optimizer.identity();
        const draws = try scratch.alloc(f32, @as(usize, plan.encoder.layout.batch) * plan.encoder.layout.queries * plan.gold_capacity);
        var injection_rng = run.Random.init(self.run_plan.config.seed, identity.microbatch_step, "gold_injection");
        for (draws) |*value| value.* = injection_rng.uniform();
        const negative_draws = try scratch.alloc(f32, @as(usize, plan.encoder.layout.batch) * plan.encoder.layout.queries);
        var negative_rng = run.Random.init(self.run_plan.config.seed, identity.microbatch_step, "negative_queries");
        for (negative_draws) |*value| value.* = negative_rng.uniform();
        const context = step.StepContext{ .decision_observer = self.options.decision_observer, .identity = .{ .binding = self.fingerprint, .optimizer_step = identity.optimizer_step, .microbatch = identity.microbatch_step }, .replay = .{ .seed = self.run_plan.config.seed, .micro_batch = identity.microbatch_step }, .progress = .{ .optimizer_step = identity.optimizer_step, .total_optimizer_steps = self.run_plan.total_optimizer_steps, .gold_start = self.options.gold_start, .gold_end = self.options.gold_end, .gold_hold_fraction = self.options.gold_hold_fraction }, .weights = self.options.weights, .injection_draws = draws, .negative_query_draws = negative_draws, .require_gold_relation_coverage = self.options.require_gold_relation_coverage, .distillation = if (teacher_states) |states| .{ .text = states.text, .queries = states.queries, .classifications = states.classifications, .parents = states.parents, .weight = self.options.distillation.?.weight, .observer = self.options.distillation.?.observer } else null };
        var qat_bindings: usize = 0;
        var result = blk: {
            self.memory_failures.begin(.forward_backward);
            var bindings = try self.optimizer.bind(plan.graph, control);
            defer bindings.deinit();
            var frozen = try self.backend.bindFrozen(plan.graph, control);
            defer frozen.deinit();
            if (self.options.qat) |q| if (q.active(identity.optimizer_step)) {
                if (plan.peft) |result_peft| {
                    try qat_mod.bind(a, &self.cb, &frozen, bindings.inputs, result_peft.adapters, q.format);
                    qat_bindings = result_peft.adapters.len;
                }
            };
            const parameters = if (frozen.inputs.len == 0) bindings.inputs else combine: {
                const all = try scratch.alloc(@import("../../graph/interpreter.zig").RuntimeInput, bindings.inputs.len + frozen.inputs.len);
                @memcpy(all[0..bindings.inputs.len], bindings.inputs);
                @memcpy(all[bindings.inputs.len..], frozen.inputs);
                break :combine all;
            };
            try self.checkRecomputedHost();
            break :blk try plan.run(&self.cb, parameters, prepared, schemas, annotations, context, control);
        };
        var result_live = true;
        defer if (result_live) result.deinit(&self.cb);
        const terms = result.terms;
        const coverage = result.coverage;
        const decisions = result.decision_fingerprint;
        const transfers = result.transfers;
        self.memory_failures.begin(.gradient_readback);
        const slots = self.optimizer.owner.regular_params.items;
        const routes = try scratch.alloc(GradientRoute, slots.len);
        var source_has_gradient = false;
        for (slots, routes) |slot, *route| {
            route.* = try gradientRoute(plan, &result, slot.name);
            source_has_gradient = source_has_gradient or route.kind != .absent;
        }
        // Trainer._backward_one uses model._zero_loss only when the complete
        // objective lacks a trainable path. Optional-head zero touches already
        // establish such a path; an absent classifier alone does not.
        const zero_loss_fallback = !source_has_gradient;
        const optimizer_loss: f32 = if (zero_loss_fallback) 0 else terms.total;
        if (zero_loss_fallback) {
            for (routes) |*route| route.* = .{ .kind = .computed_zero };
        }
        if (comptime @import("builtin").is_test) {
            if (self.synthetic_fixture) |fixture| if (fixture.observe) |observe| {
                const gradients = try scratch.alloc(synthetic.Gradient, slots.len);
                for (slots, routes, gradients) |slot, route, *gradient| gradient.* = .{
                    .name = slot.name,
                    .kind = route.kind,
                    .tensor = if (route.kind != .absent) if (route.gradient_index) |index| result.backward.gradients.outputs[index] else null else null,
                    .elements = slot.weights.len,
                };
                try observe(fixture.observer_context, .{ .backend = &self.cb, .prepared = prepared, .result = &result, .gradients = gradients, .optimizer_loss = optimizer_loss, .zero_loss_fallback = zero_loss_fallback });
            };
        }
        // A rank missing an optional head contributes zeros only if a peer
        // used that head. Globally absent slots retain their Adam step/moments.
        if (self.optimizer.collective) |group| {
            const presence = try scratch.alloc(f32, routes.len);
            defer scratch.free(presence);
            for (routes, presence) |route, *flag| flag.* = if (route.kind == .absent) 0 else 1;
            try group.control(&self.backend.cuda_backend.?.ctx, presence);
            for (routes, presence) |*route, flag| {
                if (flag != 0 and route.kind == .absent) route.* = .{ .kind = .computed_zero };
            }
        }
        var gradient_control_bytes: usize = 0;
        const updated = if (!self.options.execution.isResident()) cpu: {
            var gradients = std.ArrayListUnmanaged(controller.Gradient).empty;
            for (slots, routes) |slot, route| {
                if (route.kind == .absent) continue;
                const values = if (route.gradient_index) |index|
                    try self.cb.toFloat32(result.backward.gradients.outputs[index], scratch)
                else if (route.kind == .computed_zero) zero: {
                    const zeros = try scratch.alloc(f32, slot.weights.len);
                    @memset(zeros, 0);
                    break :zero zeros;
                } else return error.MissingBoundaryTrainingGradient;
                if (values.len != slot.weights.len) return error.TrainingBindingShapeMismatch;
                if (route.kind == .computed_zero) for (values) |value| if (value != 0) return error.InvalidBoundaryTrainingGradientPresence;
                try gradients.append(scratch, .{ .name = slot.name, .values = values });
            }
            result.deinit(&self.cb);
            result_live = false;
            try plan.advanceParameterEpoch();
            self.memory_failures.begin(.optimizer);
            break :cpu try self.optimizer.submit(identity, optimizer_loss, gradients.items, control);
        } else gpu: {
            var gradients = std.ArrayListUnmanaged(controller.ResidentGradient).empty;
            for (slots, routes) |slot, route| {
                if (route.kind == .absent) continue;
                if (route.kind == .computed_zero) {
                    if (route.gradient_index) |found| {
                        const norm = try self.cb.residentTrainingNorm(&.{.{ .tensor = result.backward.gradients.outputs[found], .elem_count = slot.weights.len }}, .{});
                        if (!norm.finite or norm.norm != 0) return error.InvalidBoundaryTrainingGradientPresence;
                        gradient_control_bytes = try std.math.add(usize, gradient_control_bytes, norm.download_bytes);
                    }
                    try gradients.append(scratch, .{ .name = slot.name, .value = .zero });
                } else {
                    const found = route.gradient_index orelse return error.MissingBoundaryTrainingGradient;
                    try gradients.append(scratch, .{ .name = slot.name, .value = .{ .tensor = result.backward.gradients.outputs[found] } });
                }
            }
            // Forward/backward and parameter leases have ended. The result
            // still owns its gradient CTs throughout atomic optimizer staging.
            try plan.advanceParameterEpoch();
            self.memory_failures.begin(.optimizer);
            break :gpu try self.optimizer.submitResident(identity, optimizer_loss, gradients.items, control);
        };
        return .{ .epoch = pos.epoch, .batch = pos.batch, .examples = pos.count, .terms = terms, .coverage = coverage, .optimizer = updated, .decision_fingerprint = decisions, .host_peak_bytes = self.host_budget.peak, .backend_peak_bytes = self.backend_budget.peak, .resident_device_upper_bound_bytes = self.resident_device_upper_bound_bytes, .transfers = transfers, .qat_bindings = qat_bindings, .resident_gradient_control_bytes = gradient_control_bytes, .resident_instruction_control_readback_upper_bound_bytes = instruction_control_readback_upper_bound, .zero_loss_fallback = zero_loss_fallback };
    }

    /// One microbatch's samples, schemas, annotations, items and prepared
    /// student batch. The items borrow the samples; a teacher borrows the
    /// items and the prepared batch.
    const Microbatch = struct {
        allocator: Allocator,
        position: run.Position,
        samples: []data.Sample,
        schemas: []*const schema.CompiledSchema,
        annotations: []targets.Annotations,
        inputs: []processor.Item,
        prepared: processor.PreparedBatch,

        fn deinit(self: *Microbatch) void {
            self.prepared.deinit();
            for (self.samples) |*sample| sample.deinit();
            self.allocator.free(self.samples);
            self.allocator.free(self.schemas);
            self.allocator.free(self.annotations);
            self.allocator.free(self.inputs);
            self.* = undefined;
        }

        fn matches(self: *const Microbatch, pos: run.Position) bool {
            return self.position.epoch == pos.epoch and self.position.offset == pos.offset and self.position.count == pos.count;
        }
    };

    /// The next microbatch, loaded while the current step runs, with its
    /// teacher encode in flight on `io`. Never part of checkpoint state.
    const Prefetch = struct {
        io: std.Io,
        batch: Microbatch,
        future: std.Io.Future(anyerror!TeacherStates),
    };

    fn loadMicrobatch(self: *Trainer, a: Allocator, pos: run.Position, control: ?Control) !Microbatch {
        if (self.order_epoch != pos.epoch) {
            a.free(self.order);
            self.order = &.{};
            self.order_epoch = null;
            self.order = try self.run_plan.epochOrder(a, pos.epoch, control);
            self.order_epoch = pos.epoch;
        }
        const samples = try a.alloc(data.Sample, pos.count);
        var initialized: usize = 0;
        errdefer {
            for (samples[0..initialized]) |*sample| sample.deinit();
            a.free(samples);
        }
        const schemas = try a.alloc(*const schema.CompiledSchema, pos.count);
        errdefer a.free(schemas);
        const annotations = try a.alloc(targets.Annotations, pos.count);
        errdefer a.free(annotations);
        const inputs = try a.alloc(processor.Item, pos.count);
        errdefer a.free(inputs);
        for (samples, schemas, annotations, inputs, self.order[pos.offset..][0..pos.count]) |*sample, *s, *annotation, *input, index| {
            sample.* = try self.dataset.sample(index, control, null);
            initialized += 1;
            s.* = &sample.schema;
            annotation.* = sample.annotations;
            input.* = .{ .text = sample.row.text, .schema = &sample.schema };
        }
        var processor_options = self.options.processor;
        processor_options.control = control;
        const prepared = try processor.prepare(a, self.tokenizer, inputs, processor_options);
        return .{ .allocator = a, .position = pos, .samples = samples, .schemas = schemas, .annotations = annotations, .inputs = inputs, .prepared = prepared };
    }

    /// The position the next call will load items for, assuming this call's
    /// microbatch is submitted: null at the run's end (including a final
    /// partial flush or `max_optimizer_steps`).
    fn predictedNext(self: *const Trainer) ?run.Position {
        const identity = self.optimizer.identity();
        const accumulated = self.optimizer.owner.accum_count + 1;
        const stepped = accumulated == self.run_plan.config.accumulation;
        var following = controller.Identity{ .optimizer_step = identity.optimizer_step + @intFromBool(stepped), .microbatch_step = identity.microbatch_step + 1 };
        var accum: u32 = if (stepped) 0 else @intCast(accumulated);
        var pos = self.run_plan.position(following, accum) catch return null;
        if (pos.requires_flush) {
            following.optimizer_step += 1;
            accum = 0;
            pos = self.run_plan.position(following, accum) catch return null;
        }
        if (pos.complete or pos.count == 0) return null;
        return self.localPosition(pos);
    }

    fn encodeTeacher(teacher: Teacher, a: Allocator, inputs: []const processor.Item, prepared: *const processor.PreparedBatch) anyerror!TeacherStates {
        return teacher.encode(teacher.ptr, a, inputs, prepared, null);
    }

    /// Loads the predicted next microbatch on this thread (borrowing this
    /// call's control) and starts its teacher encode concurrently. Any
    /// failure only skips the prefetch; the next call loads synchronously.
    fn startPrefetch(self: *Trainer, a: Allocator, control: ?Control) void {
        const value = self.options.distillation orelse return;
        const io = value.prefetch orelse return;
        std.debug.assert(self.prefetch == null);
        const pos = self.predictedNext() orelse return;
        const prefetch = a.create(Prefetch) catch return;
        prefetch.* = .{ .io = io, .batch = self.loadMicrobatch(a, pos, control) catch {
            a.destroy(prefetch);
            return;
        }, .future = undefined };
        prefetch.future = io.concurrent(encodeTeacher, .{ value.teacher, a, prefetch.batch.inputs, &prefetch.batch.prepared }) catch {
            prefetch.batch.deinit();
            a.destroy(prefetch);
            return;
        };
        self.prefetch = prefetch;
    }

    /// The pending prefetch when it was loaded for `pos`; any other is
    /// discarded (a retried step, a restore, or a misprediction).
    fn takePrefetch(self: *Trainer, pos: run.Position) ?*Prefetch {
        const prefetch = self.prefetch orelse return null;
        if (!prefetch.batch.matches(pos)) {
            self.discardPrefetch();
            return null;
        }
        self.prefetch = null;
        self.prefetched_microbatches += 1;
        return prefetch;
    }

    fn discardPrefetch(self: *Trainer) void {
        const prefetch = self.prefetch orelse return;
        self.prefetch = null;
        if (prefetch.future.cancel(prefetch.io)) |states| {
            var owned = states;
            owned.deinit();
        } else |_| {}
        prefetch.batch.deinit();
        self.host_budget.allocator().destroy(prefetch);
    }

    fn ensurePlan(self: *Trainer, prepared: *const processor.PreparedBatch, schemas: []const *const schema.CompiledSchema, control: ?Control) !void {
        try check(control);
        const a = self.host_budget.allocator();
        const layout = try encoder.layoutFromPrepared(&self.model_config, prepared, self.options.limits.step.encoder);
        const layout_json = try std.json.Stringify.valueAlloc(a, layout, .{});
        defer a.free(layout_json);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(layout_json);
        for (schemas) |s| hash.update(&s.fingerprint);
        const key = hash.finalResult();
        if (self.plan_key) |cached| if (std.mem.eql(u8, &cached, &key)) {
            // Equal tensor geometry can still carry different UTF-8 text,
            // schema and annotation allocations. Re-admit the live parent.
            try self.checkRecomputedHost();
            return;
        };
        if (self.plan) |*old| old.deinit();
        self.plan = null;
        self.plan_key = null;
        self.recomputed_future_host_bytes = 0;
        self.validators.deinit();
        self.validators = regex.Context.init(a, self.options.regex);
        self.validators.options.compile_options.control = control;
        self.validators.options.match_options.control = control;
        for (schemas) |compiled| {
            for (compiled.schema.entities) |entity| for (entity.validators) |validator| try regex.Context.validateCompile(&self.validators, validator);
            for (compiled.schema.structures) |structure| for (structure.fields) |field| for (field.validators) |validator| try regex.Context.validateCompile(&self.validators, validator);
        }
        var step_limits = self.options.limits.step;
        step_limits.targets.regex_context = &self.validators;
        step_limits.targets.validate_value_fn = regex.Context.validateValue;
        step_limits.targets.allow_unsupervised = self.options.distillation != null;
        step_limits.recomputation.max_backend_bytes = @min(step_limits.recomputation.max_backend_bytes, self.options.limits.max_backend_bytes);
        step_limits.recomputation.max_host_bytes = @min(step_limits.recomputation.max_host_bytes, try std.math.add(usize, self.options.source_reserved_bytes, self.options.limits.max_host_bytes));
        const arithmetic: step.AttentionArithmetic = if (self.options.execution.backendKind() == .cuda and self.options.attention_profile == .materialized_v1) .pytorch_fp32 else .scale_after_sum;
        var plan = try step.buildWithObjectives(a, self.model_config, prepared, schemas, self.options.capacities, .training, self.options.attention_profile, self.options.activation_profile, .{ .encoder = arithmetic, .boundary = if (self.options.execution.backendKind() == .cuda and self.backend.cuda_backend.?.boundary_attention != null) .cuda_fused_d32_v1 else .materialized_v1, .prefix = if (self.options.execution.backendKind() == .cuda) .cuda_pytorch_v1 else .tree_v1, .score = if (self.options.execution.backendKind() == .cuda) .pytorch_sequential_v1 else .grouped_v1, .candidate_features = if (self.options.execution.backendKind() == .cuda) .cuda_pytorch_v1 else .host_v1, .input_gradients = if (self.options.execution.backendKind() == .cuda) .pytorch_v2 else .grouped_v1, .gather = if (self.options.execution.backendKind() == .cuda) .pytorch_gather_v1 else .serial_v1, .sigmoid = if (self.options.execution.backendKind() == .cuda) .pytorch_saved_v1 else .decomposed_v1, .record = if (self.options.execution.backendKind() == .cuda) .pytorch_batch_v1 else .per_group_v1 }, self.options.stepObjectives(), step_limits);
        errdefer plan.deinit();
        if (self.options.execution.backendKind() == .cuda) try plan.enableCudaTrainingFusion();
        if (self.adapter_layout) |adapter_layout| {
            const selected = try adapter_layout.targetsForGraph(a, plan.graph);
            defer a.free(selected);
            if (selected.len != 0) {
                var config = adapter_layout.config;
                config.targets = selected;
                try plan.applyPeft(config, self.options.limits.peft);
            }
        }
        var wrt = std.ArrayListUnmanaged(ml.NodeId).empty;
        defer wrt.deinit(a);
        for (plan.graph.parameters.items) |id| {
            const name = plan.graph.parameterName(plan.graph.node(id));
            for (self.optimizer.owner.regular_params.items) |slot| if (std.mem.eql(u8, name, slot.name)) {
                try wrt.append(a, id);
                break;
            };
        }
        var differentiation = self.options.limits.differentiation;
        differentiation.allow_no_gradients = true;
        differentiation.execution = self.options.execution;
        if (self.options.execution.backendKind() == .cuda) differentiation.resident.program.instruction.cuda_reduction = self.backend.cuda_backend.?.training_math.?.reductionDevice();
        if (self.options.execution.isResident()) differentiation.resident.max_device_bytes = @min(differentiation.resident.max_device_bytes, self.options.limits.max_backend_bytes);
        try plan.finalizeWithActivationProfile(wrt.items, differentiation, self.options.activation_profile);
        if (self.options.activation_profile == .layer_recompute_v1) {
            try self.admitRecomputed(&plan, control);
        } else if (self.options.execution.isResident()) {
            const execution = try plan.transferAdmission();
            const transaction = try self.optimizer.residentUpdateAdmission(a);
            // Conservatively retain the complete Step bound while staging an
            // all-slot optimizer flush. Actual lifetimes are often disjoint.
            try self.admitResident(try std.math.add(usize, execution.device_upper_bound_bytes, transaction.device_upper_bound_bytes));
        }
        try check(control);
        self.plan = plan;
        self.plan_key = key;
    }

    fn admitRecomputed(self: *Trainer, plan: *step.Plan, control: ?Control) !void {
        try check(control);
        _ = try plan.recomputedHeadAdmission();
        const regional = &plan.recomputation.?.graph.regional;
        const host_live = self.host_budget.live;
        if (regional.budget.live > host_live) return error.InvalidRecomputeAdmission;
        var owner = @import("../../graph/recomputed_training.zig").EnclosingAdmission{
            // Regional compiled allocations are already inside the parent.
            // Replace that live portion with its complete bounded reservation.
            .fixed_host_bytes = try std.math.add(usize, self.options.source_reserved_bytes, host_live - regional.budget.live),
            // The caller arena also includes its backing allocation growth.
            // Its full cap remains reserved even if some capacity is live in H.
            .head_host_metadata_bytes = try std.math.add(usize, self.options.limits.step.max_step_host_bytes, self.options.limits.max_recomputed_batch_scratch_bytes),
            .head_work = self.options.limits.step.max_step_work,
        };
        if (self.options.execution.isResident()) {
            const update = try self.optimizer.residentUpdateAdmission(self.host_budget.allocator());
            owner.fixed_backend_bytes = try std.math.add(usize, self.options.limits.max_backend_host_bytes, try std.math.add(usize, self.backend.admission.frozen_device_bytes, self.optimizer.owner.device_trainable_bytes));
            if (self.options.qat) |q| owner.fixed_backend_bytes = try std.math.add(usize, owner.fixed_backend_bytes, try qat_mod.shadowBytes(self.adapter_layout.?, q));
            owner.optimizer_transaction_backend_bytes = update.device_upper_bound_bytes;
            owner.optimizer_transaction_host_bytes = update.host_metadata_upper_bound_bytes;
            owner.optimizer_transaction_work = update.total_work;
        } else {
            const update = try self.optimizer.nativeUpdateAdmission();
            // Frozen native payloads borrow Source; mutable weights/moments
            // already live in the host parent. Backend CT/shape metadata stays
            // under the independent backend allocator and this reservation.
            const parameter_bindings = try std.math.mul(usize, update.elements, @sizeOf(f32));
            // Controller.bind creates owned native copies after this preflight;
            // the host optimizer arrays are a distinct, already-live owner.
            owner.fixed_backend_bytes = try std.math.add(usize, parameter_bindings, try std.math.add(usize, self.backend_budget.live, self.options.limits.max_backend_host_bytes));
            owner.optimizer_transaction_host_bytes = update.host_upper_bound_bytes;
            owner.optimizer_transaction_work = update.total_work;
        }
        const admitted = try plan.sealRecomputedAdmission(owner);
        const local_host = admitted.host_upper_bound_bytes - self.options.source_reserved_bytes;
        if (local_host > self.options.limits.max_host_bytes or local_host < host_live) return error.BoundaryTrainingRunLimitExceeded;
        self.recomputed_future_host_bytes = local_host - host_live;
        if (self.options.execution.isResident()) self.resident_device_upper_bound_bytes = @max(self.resident_device_upper_bound_bytes, admitted.backend_upper_bound_bytes);
        try self.checkRecomputedHost();
        try check(control);
    }

    fn checkRecomputedHost(self: *const Trainer) !void {
        if (self.options.activation_profile != .layer_recompute_v1) return;
        const bound = try std.math.add(usize, self.host_budget.live, self.recomputed_future_host_bytes);
        if (bound > self.options.limits.max_host_bytes) return error.BoundaryTrainingRunLimitExceeded;
    }

    /// A restored partial window can reach the epoch flush before any graph
    /// exists. Its optimizer still requires host and work admission first.
    fn admitRecomputedFlush(self: *Trainer) !void {
        const limits = self.options.limits;
        const host_bytes, const work = if (self.options.execution.isResident()) resident: {
            const update = try self.optimizer.residentUpdateAdmission(self.host_budget.allocator());
            break :resident .{ update.host_metadata_upper_bound_bytes, update.total_work };
        } else native_update: {
            const update = try self.optimizer.nativeUpdateAdmission();
            break :native_update .{ update.host_upper_bound_bytes, update.total_work };
        };
        const local = try std.math.add(usize, self.host_budget.live, host_bytes);
        const aggregate = try std.math.add(usize, local, self.options.source_reserved_bytes);
        if (local > limits.max_host_bytes or aggregate > limits.step.recomputation.max_host_bytes or
            work > limits.step.recomputation.max_total_work) return error.BoundaryTrainingRunLimitExceeded;
    }

    fn admitResident(self: *Trainer, additional_bytes: usize) !void {
        const fixed = try std.math.add(usize, self.backend.admission.frozen_device_bytes, self.optimizer.owner.device_trainable_bytes);
        const shadow = if (self.options.qat) |q| try qat_mod.shadowBytes(self.adapter_layout.?, q) else 0;
        const bound = try std.math.add(usize, try std.math.add(usize, fixed, shadow), try std.math.add(usize, self.options.limits.max_backend_host_bytes, additional_bytes));
        if (bound > self.options.limits.max_backend_bytes) return error.BoundaryTrainingRunLimitExceeded;
        self.resident_device_upper_bound_bytes = @max(self.resident_device_upper_bound_bytes, bound);
    }

    fn enter(self: *Trainer) !void {
        if (self.busy.cmpxchgStrong(false, true, .acquire, .monotonic) != null) return error.BoundaryTrainingJobBusy;
    }
    fn leave(self: *Trainer) void {
        self.busy.store(false, .release);
    }
};

fn check(control: ?Control) !void {
    if (control) |active| try active.check();
}

const GradientRoute = struct { kind: step.GradientPresence, gradient_index: ?usize = null };

/// Resolve against the complete persistent slot inventory. A schema can omit
/// an optional head's entire PEFT graph while upstream _head_touch still gives
/// every parameter in that head an explicit zero gradient.
fn gradientRoute(plan: *const step.Plan, result: *const step.StepResult, name: []const u8) !GradientRoute {
    var route = GradientRoute{ .kind = .absent };
    var found = false;
    for (result.presence) |presence| {
        const parameter = plan.graph.node(presence.parameter);
        if (!std.mem.eql(u8, plan.graph.parameterName(parameter), name)) continue;
        if (found) return error.DuplicateTrainingGradient;
        found = true;
        route = .{ .kind = presence.kind, .gradient_index = std.mem.indexOfScalar(ml.NodeId, result.backward.parameter_ids, presence.parameter) };
        if (route.kind == .computed and route.gradient_index == null) return error.MissingBoundaryTrainingGradient;
    }
    // Upstream touches the optional record and relation heads with a zero
    // loss. A plan without heads touches nothing, so they stay absent (and
    // untouched by weight decay).
    if (route.kind == .absent and plan.objectives.heads and step.isTouchParameter(name, plan.config.head)) route.kind = .computed_zero;
    return route;
}
