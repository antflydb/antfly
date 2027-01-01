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

//! Gemma 4 text reference workflow. All numerical work uses the native
//! graph trainer and the same materializer and GGUF exporter as deployment.
const std = @import("std");
const ml = @import("ml");
const recipe = @import("recipe.zig");
const assets = @import("assets/gemma4.zig");
const data = @import("gemma4.zig");
const real = @import("gemma4_real_autodiff.zig");
const trainer_mod = @import("real_autodiff_trainer.zig");
const qat = @import("qat.zig");
const exporter = @import("../native_export_gguf.zig");
const files = @import("../util/c_file.zig");
const gguf = @import("../gguf/root.zig");
const safetensors = @import("../models/safetensors.zig");
const Allocator = std.mem.Allocator;
const eql = std.mem.eql;
const join = std.fs.path.join;
const cwd = std.Io.Dir.cwd;

pub const Config = struct {
    target: enum { gguf },
    format: qat.Format,
    tensors: []const []const u8,
    /// Zero-based update index. Entire accumulation windows share a mode.
    start_step: u64 = 0,
    mode: enum { qat, ptq } = .qat,

    fn active(self: Config, completed: u64) bool {
        return self.mode == .qat and completed >= self.start_step;
    }
};

const Layout = struct {
    source: []const u8,
    source_format: []const u8,
    gguf_name: []const u8,
    shape: []const i64,
    format: []const u8,
    selected: bool,
};

const Plan = struct {
    version: u32 = 1,
    config: Config,
    layer_budget_bytes: usize,
    modules: []const []const u8,
    targets: []const qat.Projection,
    layout: []const Layout,
    estimated_extra_bytes: usize,
    updates: u32,
    accumulation: u32,
    learning_rate: f32,
    clip: f32,
};

fn resolve(a: Allocator, r: recipe.Recipe) !Plan {
    const q = r.qat.?;
    const opt = r.optimizer;
    if (r.eval != null or r.dataset.max_examples != null or r.dataset.eval_max_examples != null or
        r.dataset.max_seq_len != null or r.artifacts.adapter_dir != null or r.artifacts.trained_adapter_dir != null or
        r.artifacts.materialized_dir != null) return error.UnsupportedQatRecipe;
    const adapter = r.adapter orelse recipe.AdapterConfig{};
    const updates = opt.max_steps orelse return error.MissingQatUpdateBudget;
    const accum = opt.gradient_accumulation_steps orelse 1;
    const rate = opt.learning_rate orelse 0.001;
    const clip = opt.max_grad_norm orelse 1;
    const rank = adapter.rank orelse 4;
    const alpha = adapter.alpha orelse @as(f32, @floatFromInt(rank));
    if (updates == 0 or updates > std.math.maxInt(u32) or accum == 0 or q.start_step >= updates or
        (q.mode == .ptq and q.start_step != 0) or q.tensors.len == 0 or
        rank == 0 or rank > std.math.maxInt(u32) or !(alpha > 0) or !std.math.isFinite(alpha) or
        !(rate > 0) or !std.math.isFinite(rate) or !(clip >= 0) or !std.math.isFinite(clip)) return error.InvalidQatSchedule;
    if (!eql(u8, r.backend orelse "native", "native") or !eql(u8, r.trainer orelse "autodiff", "autodiff") or
        r.model.projector_path != null or (adapter.use_dora orelse false) or adapter.quantization != null or
        (adapter.dropout orelse 0) != 0 or adapter.path != null or adapter.init_lora_weights != null or
        adapter.target_preset != null or adapter.scaling != null or adapter.layer_name != null or adapter.target_modules != null or
        opt.epochs != null or opt.weight_decay != null or opt.warmup_ratio != null or opt.num_cycles != null or
        opt.lr_scheduler != null or opt.warmup_steps != null or opt.llrd_decay != null or
        (opt.schedule_free orelse false) or (opt.micro_batch_size orelse 1) != 1 or r.runtime != null)
        return error.UnsupportedQatRecipe;
    const model = r.model.path orelse return error.MissingModelPath;
    if (r.artifacts.root == null or r.dataset.train_path == null or r.dataset.eval_path == null or
        !eql(u8, r.dataset.format orelse "", "gemma4_prepared") or eql(u8, r.dataset.train_path.?, r.dataset.eval_path.?)) return error.InvalidQatInputs;
    if (r.checkpoint) |c| if (c.every_epochs != null or c.keep_last != null) return error.UnsupportedQatRecipe;
    const config = try real.loadGraphConfig(a, model);
    if (!config.usesGemma4Channels() or config.gemma4_mtp_assistant) return error.UnsupportedQatRecipe;
    const path = try std.Io.Dir.cwd().realPathFileAlloc(@import("../io/compat.zig").io(), try join(a, &.{ model, assets.checkpoint_file_name }), a);
    var reader = try safetensors.MMapReader.openFileAbsolute(a, path);
    defer reader.deinit();
    var modules: std.ArrayList([]const u8) = .empty;
    // Resolve against the same graph used by autodiff. A syntactically
    // valid checkpoint key can be absent, shared, or have a different shape.
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var bld = ml.graph.Builder.init(&graph);
    const shape1 = ml.graph.Shape.init(.f32, &.{ 1, 1 });
    const ids = try bld.parameter("__qat_ids", shape1);
    const mask = try bld.parameter("__qat_mask", shape1);
    var ctx = real.GemmaAutodiffCtx.init(config);
    _ = try real.GemmaAutodiffCtx.buildForward(&ctx, &bld, ids, mask, 1, 1);
    var layers: std.ArrayList(qat.Projection) = .empty;
    var layout: std.ArrayList(Layout) = .empty;
    var bytes: usize = 0;
    var scratch: usize = 0;
    // Runtime bindings live until the autodiff graph returns. Bound their
    // combined size to one decoder layer even for sparse cross-layer targets.
    var layer_sizes: std.AutoHashMapUnmanaged(usize, usize) = .empty;
    var budget: usize = 0;
    var it = reader.header.tensors.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.encoding != .dense) return error.UnsupportedQatBase;
        const name = try a.dupe(u8, entry.key_ptr.*);
        const shape = try a.dupe(i64, entry.value_ptr.shape);
        const selected = contains(q.tensors, name);
        const mapped = try exporter.denseDecoderTensorName(a, config, name);
        const dense = try exporter.denseTensorType(entry.value_ptr.dtype);
        // The Gemma materializer expands every dense tensor to F32, even
        // those excluded from the subsequent weight-only export.
        try layout.append(a, .{
            .source = name,
            .source_format = dense.name(),
            .gguf_name = mapped,
            .shape = shape,
            .format = if (selected) q.format.dtype().name() else "F32",
            .selected = selected,
        });
        if (assets.parseGemma4LayerIndex(name)) |index| {
            if (index >= config.num_hidden_layers) return error.InvalidQatTensor;
            if (shape.len == 2 and shape[0] > 0 and shape[1] > 0) {
                const size = try std.math.mul(usize, 4, try std.math.mul(usize, @intCast(shape[0]), @intCast(shape[1])));
                const slot = try layer_sizes.getOrPut(a, index);
                slot.value_ptr.* = try std.math.add(usize, if (slot.found_existing) slot.value_ptr.* else 0, size);
                budget = @max(budget, slot.value_ptr.*);
            }
        } else if (selected) return error.InvalidQatTensor;
        if (!selected) continue;
        if (shape.len != 2 or shape[1] <= 0 or @mod(shape[1], @as(i64, @intCast(q.format.width()))) != 0 or shape[0] <= 0 or
            shape[1] > std.math.maxInt(i32) or shape[0] > std.math.maxInt(i32)) return error.InvalidQatShape;
        var parts = std.mem.splitBackwardsScalar(u8, name, '.');
        if (!eql(u8, parts.next().?, "weight")) return error.InvalidQatTensor;
        const module = parts.next() orelse return error.InvalidQatTensor;
        if (!contains(&.{ "q_proj", "k_proj", "v_proj", "o_proj", "gate_proj", "up_proj", "down_proj" }, module)) return error.InvalidQatTensor;
        if (!contains(modules.items, module)) try modules.append(a, module);
        const expected = for (graph.parameters.items) |id| {
            const node = graph.node(id);
            if (node.op == .parameter and eql(u8, graph.parameterName(node), name)) break node.output_shape;
        } else return error.MissingQatParameter;
        if (expected.rank() != 2 or expected.dim(0) != shape[0] or expected.dim(1) != shape[1]) return error.InvalidQatShape;
        const rows: usize = @intCast(shape[0]);
        const cols: usize = @intCast(shape[1]);
        try layers.append(a, .{ .name = name, .rows = rows, .cols = cols, .rank = rank, .alpha = alpha });
        bytes = try std.math.add(usize, bytes, try std.math.mul(usize, 4, try std.math.mul(usize, rows, cols)));
        scratch = @max(scratch, try std.math.mul(usize, 4, try std.math.add(usize, rows * cols, try std.math.mul(usize, rank, rows + cols))));
    }
    if (layers.items.len != q.tensors.len) return error.UnresolvedQatTensor;
    std.mem.sort(qat.Projection, layers.items, {}, struct {
        fn less(_: void, x: qat.Projection, y: qat.Projection) bool {
            return std.mem.lessThan(u8, x.name, y.name);
        }
    }.less);
    std.mem.sort([]const u8, modules.items, {}, struct {
        fn less(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.less);
    if (bytes > budget) return error.QatExceedsLayerBudget;
    std.mem.sort(Layout, layout.items, {}, struct {
        fn less(_: void, x: Layout, y: Layout) bool {
            return std.mem.lessThan(u8, x.source, y.source);
        }
    }.less);
    return .{
        .config = q,
        .layer_budget_bytes = budget,
        .modules = modules.items,
        .targets = layers.items,
        .layout = layout.items,
        .estimated_extra_bytes = try std.math.add(usize, bytes, scratch + q.format.size() + q.format.width() * 4),
        .updates = @intCast(updates),
        .accumulation = accum,
        .learning_rate = rate,
        .clip = clip,
    };
}

fn contains(names: []const []const u8, value: []const u8) bool {
    for (names) |name| if (eql(u8, name, value)) return true;
    return false;
}

pub fn describe(alloc: Allocator, r: recipe.Recipe) ![]const u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    return std.json.Stringify.valueAlloc(alloc, try resolve(arena.allocator(), r), .{});
}

fn validate(examples: []const data.PreparedExampleInput, len: usize, vocab: usize) !void {
    if (examples.len == 0 or len == 0 or len > std.math.maxInt(u32)) return error.InvalidQatInputs;
    for (examples) |ex| {
        if (ex.input_ids.len > len or ex.input_ids.len != ex.labels.len or ex.image_paths.len != 0 or ex.audio_paths.len != 0 or
            ex.teacher_top_k != 0 or ex.teacher_top_k_probs.len != 0 or ex.teacher_top_k_token_ids.len != 0 or ex.num_supervised_tokens == 0) return error.InvalidQatInputs;
        var count: usize = 0;
        for (ex.input_ids, ex.labels, 0..) |id, label, i| {
            if (id < 0 or id >= vocab) return error.InvalidQatInputs;
            if (label == -100) continue;
            if (i == 0 or label < 0 or label >= vocab) return error.InvalidQatInputs;
            count += 1;
        }
        if (count != ex.num_supervised_tokens) return error.InvalidQatInputs;
    }
}

fn json(a: Allocator, io: std.Io, path: []const u8, value: anytype) !void {
    const bytes = try std.json.Stringify.valueAlloc(a, value, .{ .whitespace = .indent_2 });
    defer a.free(bytes);
    try cwd().writeFile(io, .{ .sub_path = path, .data = bytes });
}

fn inspect(a: Allocator, path: []const u8, plan: Plan) !void {
    var map = try files.MmapRegion.init(a, path);
    defer map.deinit();
    var file = try gguf.format.parse(a, map.data);
    defer file.deinit(a);
    try gguf.format.validateTensorDataRanges(&file, map.data.len);
    if (file.tensors.len != plan.layout.len) return error.QatTensorCoverageChanged;
    for (plan.layout) |expected| {
        const t = for (file.tensors) |t| {
            if (eql(u8, t.name, expected.gguf_name)) break t;
        } else return error.MissingQatExportTensor;
        if (!eql(u8, t.tensor_type.name(), expected.format) or t.dimensions.len != expected.shape.len) return error.QatExportFormatMismatch;
        for (t.dimensions, 0..) |d, i| if (d != expected.shape[expected.shape.len - 1 - i]) return error.QatExportShapeMismatch;
    }
}

const Score = struct {
    backend: []const u8,
    sha256: []const u8,
    bytes: u64,
    nll: f64,
    token_accuracy: f64,
    tokens: usize,
    latency_ms: f64,
    examples_per_second: f64,
};

fn score(a: Allocator, io: std.Io, dir: []const u8, path: []const u8, eval: data.PreparedInputsSummary) !Score {
    var backend = try real.loadBackendForModelDir(a, dir, .native);
    defer backend.deinit();
    const cb = backend.backendPtr();
    if (cb.kind() != .native) return error.UnexpectedQatBackend;
    // The deployment simulation fake-quantizes weights only, so the reload
    // check scores the exported weights with F32 activations; the automatic
    // policy would also quantize activations (Q8_K for ARM Q4_K).
    const native: *@import("../ops/native_compute.zig").NativeCompute = @ptrCast(@alignCast(cb.ptr));
    native.quantized_activation_policy = .strict_f32;
    const cfg = try real.loadGraphConfig(a, dir);
    var g = ml.graph.Graph.init(a);
    defer g.deinit();
    var b = ml.graph.Builder.init(&g);
    const shape = ml.graph.Shape.init(.f32, &.{ 1, @intCast(eval.max_seq_len) });
    const ids = try b.parameter("__input_ids", shape);
    const mask = try b.parameter("__mask", shape);
    var ctx = real.GemmaAutodiffCtx.init(cfg);
    const hidden = try real.GemmaAutodiffCtx.buildForward(&ctx, &b, ids, mask, 1, @intCast(eval.max_seq_len));
    try g.markOutput(try ctx.buildLogits(&b, hidden));
    var loss: f64 = 0;
    var tokens: usize = 0;
    var correct: usize = 0;
    const start = std.Io.Clock.awake.now(io);
    for (eval.examples) |*ex| {
        const logits = try real.forwardTeacherLogitsForExample(a, cb, &g, ids, mask, ex, eval.max_seq_len, cfg.vocab_size);
        defer a.free(logits);
        for (ex.labels, 0..) |label, i| {
            if (label < 0) continue;
            const row = logits[(i - 1) * cfg.vocab_size ..][0..cfg.vocab_size];
            const best = std.mem.indexOfMax(f32, row);
            var sum: f64 = 0;
            for (row) |v| sum += @exp(@as(f64, v) - row[best]);
            loss += @log(sum) + @as(f64, row[best]) - row[@intCast(label)];
            tokens += 1;
            correct += @intFromBool(best == label);
        }
    }
    if (!std.math.isFinite(loss) or tokens == 0) return error.InvalidQatEvaluation;
    const sec = duration(io, start);
    const stat = try cwd().statFile(io, path, .{});
    const n: f64 = @floatFromInt(tokens);
    const count: f64 = @floatFromInt(eval.examples.len);
    return .{
        .backend = @tagName(cb.kind()),
        .sha256 = try recipe.sha256FileAlloc(a, io, path),
        .bytes = stat.size,
        .nll = loss / n,
        .token_accuracy = @as(f64, @floatFromInt(correct)) / n,
        .tokens = tokens,
        .latency_ms = sec * 1000 / count,
        .examples_per_second = count / sec,
    };
}

fn duration(io: std.Io, start: std.Io.Timestamp) f64 {
    return @as(f64, @floatFromInt(@max(1, start.durationTo(std.Io.Clock.awake.now(io)).toNanoseconds()))) / 1e9;
}

const Hash = std.crypto.hash.sha2.Sha256;

pub fn run(alloc: Allocator, io: std.Io, r: recipe.Recipe, report: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const plan = try resolve(a, r);
    const root = r.artifacts.root.?;
    const model = r.model.path.?;
    const train_path = r.dataset.train_path.?;
    const eval_path = r.dataset.eval_path.?;
    const bootstrap = try join(a, &.{ root, "bootstrap" });
    const trained = try join(a, &.{ root, "adapter" });
    const merged = try join(a, &.{ root, "merged" });
    const deploy = try join(a, &.{ root, "gguf" });
    const artifact = try join(a, &.{ deploy, "model.gguf" });
    const state = try join(a, &.{ root, "training_state.safetensors" });
    const checkpoint = r.checkpoint orelse recipe.CheckpointConfig{};
    const cfg = try real.loadGraphConfig(a, model);
    const train = try data.loadPreparedInputsSummary(alloc, train_path);
    defer data.freePreparedInputsSummary(alloc, &train);
    const eval = try data.loadPreparedInputsSummary(alloc, eval_path);
    defer data.freePreparedInputsSummary(alloc, &eval);
    try validate(train.examples, train.max_seq_len, cfg.vocab_size);
    try validate(eval.examples, eval.max_seq_len, cfg.vocab_size);
    if (train.max_seq_len > cfg.max_position_embeddings or eval.max_seq_len > cfg.max_position_embeddings) return error.SequenceTooLong;
    try cwd().createDirPath(io, root);
    // Dedicated output directories prevent a stale weight file from winning
    // native session discovery on reload.
    for ([_][]const u8{ bootstrap, trained, merged, deploy }) |dir| try cwd().createDir(io, dir, .default_dir);
    var boot = try assets.bootstrapLoRABundle(alloc, model, bootstrap, .{ .rank = plan.targets[0].rank, .alpha = plan.targets[0].alpha, .target_tensors = plan.config.tensors, .target_modules = plan.modules });
    defer assets.freeBootstrapSummary(alloc, &boot);
    // The total budget may grow on resume because the schedule is constant.
    var stable = plan;
    stable.updates = 0;
    const identity = .{
        .plan = stable,
        .seed = 42,
        .quantizer = if (plan.config.format == .q8_0) "stateless-q8_0-v1" else "stateless-q4_k-v1",
        .model = try recipe.sha256FileAlloc(a, io, try join(a, &.{ model, assets.checkpoint_file_name })),
        .config = try recipe.sha256FileAlloc(a, io, try join(a, &.{ model, "config.json" })),
        .adapter = try recipe.sha256FileAlloc(a, io, try join(a, &.{ bootstrap, assets.adapter_checkpoint_file_name })),
        .training = try recipe.sha256FileAlloc(a, io, train_path),
        .evaluation = try recipe.sha256FileAlloc(a, io, eval_path),
    };
    if (eql(u8, identity.training, identity.evaluation)) return error.InvalidQatInputs;
    var digest: [32]u8 = undefined;
    Hash.hash(try std.json.Stringify.valueAlloc(a, identity, .{}), &digest, .{});
    const fp = std.fmt.bytesToHex(digest, .lower);
    var resumed: u64 = 0;
    var seconds: f64 = 0;
    var active_steps: u64 = 0;
    var simulated_nll: f64 = 0;
    var first_loss: f32 = 0;
    var last_loss: f32 = 0;
    var max_grad: f32 = 0;
    var binding_count: usize = 0;
    {
        var backend = try real.loadBackendForModelDir(alloc, model, .native);
        defer backend.deinit();
        var trainer = try trainer_mod.RealAutodiffTrainer.init(alloc, backend.backendPtr(), .{
            .lora = .{ .rank = @intCast(plan.targets[0].rank), .alpha = plan.targets[0].alpha, .target_patterns = plan.config.tensors, .strict_target_patterns = true },
            .qat = .{ .schedule = .{ .format = plan.config.format, .start_step = plan.config.start_step, .mode = if (plan.config.mode == .ptq) .ptq else .qat }, .max_binding_bytes = plan.layer_budget_bytes },
            .optimizer = .{},
            .lr_schedule = .{ .constant = plan.learning_rate },
            .max_grad_norm = plan.clip,
            .grad_accum_steps = plan.accumulation,
            .hidden_size_hint = cfg.hidden_size,
            .num_layers_hint = cfg.num_hidden_layers,
        });
        defer trainer.deinit();
        var ctx = real.GemmaAutodiffCtx.init(cfg);
        try real.initializeTrainerFromAdapterDir(alloc, &trainer, &ctx, bootstrap, &train.examples[0], @intCast(train.max_seq_len));
        if (trainer.lora_params.items.len != 2 * plan.targets.len) return error.MissingQatParameter;
        if (checkpoint.resume_path) |file| try trainer.loadTrainingState(file, &digest);
        resumed = trainer.optimizerSteps();
        if (resumed >= plan.updates or trainer.microBatchSteps() != resumed * plan.accumulation) return error.InvalidQatResume;
        const start = std.Io.Clock.awake.now(io);
        while (trainer.optimizerSteps() < plan.updates) {
            const step = trainer.optimizerSteps();
            const active = plan.config.active(step);
            for (0..plan.accumulation) |i| {
                const idx = trainer.microBatchSteps() % train.examples.len;
                var input = try real.makeTrainerInputForExample(alloc, &ctx, &train.examples[idx], @intCast(train.max_seq_len));
                defer input.deinit(alloc);
                const result = try trainer.step(input.trainer_input);
                if (!std.math.isFinite(result.loss) or !std.math.isFinite(result.grad_norm)) return error.NonFiniteQatStep;
                if (result.optimizer_stepped != (i + 1 == plan.accumulation)) return error.InvalidQatSchedule;
                if (step == resumed and i == 0) first_loss = result.loss;
                last_loss = result.loss;
                max_grad = @max(max_grad, result.grad_norm);
            }
            if (active) active_steps += 1;
        }
        seconds = duration(io, start);
        binding_count = trainer.qat_bindings;
        if (binding_count != active_steps * plan.accumulation * plan.targets.len) return error.MissingQatParameter;
        for (trainer.lora_params.items) |slot| for (slot.weights) |w| if (!std.math.isFinite(w)) return error.NonFiniteQatWeight;
        try trainer.saveTrainingState(state, &digest, null);
        // Measure the learned checkpoint under the deployment simulation,
        // even for the control whose updates were all ordinary LoRA.
        simulated_nll = (try real.evaluatePreparedExamples(alloc, &trainer, &ctx, eval.examples, 0, @intCast(eval.max_seq_len))).average_loss;
        if (!std.math.isFinite(simulated_nll)) return error.InvalidQatEvaluation;
        try json(a, io, try join(a, &.{ root, "checkpoint.json" }), .{ .identity = identity, .fingerprint = &fp, .optimizer_step = trainer.optimizerSteps() });
        try real.saveTrainerAsGemmaBundle(alloc, &trainer, model, bootstrap, trained);
    }
    var materialized = try assets.materializeMergedModel(alloc, model, trained, merged);
    defer assets.freeMaterializeSummary(alloc, &materialized);
    if (materialized.merged_lora_tensor_count != plan.targets.len) return error.MissingQatParameter;
    try exporter.exportModelDirToGgufFiltered(alloc, merged, artifact, switch (plan.config.format) {
        .q8_0 => .q8_0,
        .q4_k => .q4_k,
    }, .{ .include_prefixes_csv = try std.mem.join(a, ",", plan.config.tensors) });
    try inspect(alloc, artifact, plan);
    // No safetensors are present in this new directory.
    for ([_][]const u8{ "config.json", "tokenizer.json", "tokenizer_config.json", "special_tokens_map.json" }) |name| {
        const src = try join(a, &.{ merged, name });
        cwd().access(io, src, .{}) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        try assets.copySupportingArtifactIfPresent(alloc, src, deploy, name);
    }
    const dense = try score(alloc, io, merged, materialized.output_checkpoint_path, eval);
    defer alloc.free(dense.sha256);
    const quantized = try score(alloc, io, deploy, artifact, eval);
    defer alloc.free(quantized.sha256);
    try json(a, io, report, .{
        .simulation_nll = simulated_nll,
        .simulation_reload_delta = @abs(simulated_nll - quantized.nll),
        .training_backend = "native",
        .export_verified = true,
        .plan = plan,
        .fingerprint = &fp,
        .resumed_step = resumed,
        .optimizer_step = plan.updates,
        .qat_active = active_steps != 0,
        .qat_tensors = if (active_steps == 0) @as(usize, 0) else plan.targets.len,
        .new_qat_updates = active_steps,
        .training_tensor_simulations = binding_count,
        .total_qat_updates = if (plan.config.mode == .ptq) @as(u64, 0) else plan.updates - plan.config.start_step,
        .training_seconds = seconds,
        .max_grad_norm = max_grad,
        .first_loss = first_loss,
        .last_loss = last_loss,
        .adapter_sha256 = try recipe.sha256FileAlloc(a, io, try join(a, &.{ trained, assets.adapter_checkpoint_file_name })),
        .peak_process_rss_bytes = trainer_mod.currentResidentBytes(),
        .floating = dense,
        .gguf = quantized,
    });
}

pub fn checkFixtureBytes(a: Allocator, r: recipe.Recipe) !void {
    const dir = r.artifacts.root.?;
    const model = r.model.path.?;
    const plan = try resolve(a, r);
    var map = try files.MmapRegion.init(a, try join(a, &.{ dir, "gguf/model.gguf" }));
    defer map.deinit();
    var file = try gguf.format.parse(a, map.data);
    defer file.deinit(a);
    var base = try safetensors.MMapReader.openFileAbsolute(a, try join(a, &.{ model, "model.safetensors" }));
    defer base.deinit();
    var adapter = try safetensors.MMapReader.openFileAbsolute(a, try join(a, &.{ dir, "adapter/adapter_model.safetensors" }));
    defer adapter.deinit();
    for (plan.targets) |p| {
        var w = try base.readTensor(p.name);
        defer w.deinit();
        var av = try adapter.readTensor(try std.fmt.allocPrint(a, "{s}.lora_A.weight", .{p.name}));
        defer av.deinit();
        var bv = try adapter.readTensor(try std.fmt.allocPrint(a, "{s}.lora_B.weight", .{p.name}));
        defer bv.deinit();
        const weights = try a.dupe(f32, w.asFloat32());
        const encoded = try a.alloc(u8, try plan.config.format.encodedLen(weights.len));
        try p.simulateFormat(plan.config.format, weights, av.asFloat32(), bv.asFloat32(), encoded, false);
        const key = for (plan.layout) |l| {
            if (eql(u8, l.source, p.name)) break l.gguf_name;
        } else return error.MissingQatParameter;
        const tensor = for (file.tensors) |t| {
            if (eql(u8, t.name, key)) break t;
        } else return error.MissingQatExportTensor;
        try std.testing.expectEqualSlices(u8, encoded, map.data[tensor.data_offset..][0..encoded.len]);
    }
}
