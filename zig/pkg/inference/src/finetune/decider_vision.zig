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

//! Vision LoRA through the frozen hybrid decoder. A row is unpadded. Only
//! block boundaries are required to survive the forward pass. An optional
//! cache retains frozen inputs at their published precision.
const std = @import("std");
const built_architectures = @import("../architectures/built.zig");
const roundBf16 = @import("antfly_tile").fexpr.roundBf16Value;
const graph = @import("ml").graph.training;
const train = @import("decider_training.zig");
const features = @import("decider_features.zig");
const ops = @import("../ops/ops.zig");
const parallel = @import("../ops/cuda/data_parallel.zig");
const kernels = @import("../ops/cuda/bidirectional_delta_training.zig");
const cuda = @import("../ops/cuda/cuda_compute.zig");
const Frame = kernels.Frame;
const CT = ops.CT;
const A = std.mem.Allocator;
const projector = @import("../architectures/qwen3vl_projector.zig");
const decoder = @import("../architectures/decider_decoder.zig");
const plan = @import("../architectures/qwen3vl_plan.zig");
const factory = @import("../architectures/session_factory.zig");
const decider = @import("../models/decider.zig");
const prompt = @import("../pipelines/decider_prompt.zig");
const Model = @import("../models/gpt.zig").Config;
const Session = @import("../backends/session.zig").Session;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const controller = @import("seeded_gradient_trainer.zig");
const checkpoint = @import("safetensors_checkpoint.zig");
const Staging = @import("checkpoint_publication.zig").OwnedStagingDir;
const modules = [_][]const u8{ "attn.qkv", "attn.proj", "mlp.linear_fc1", "mlp.linear_fc2", "merger.linear_fc1", "merger.linear_fc2" };

pub fn validateModules(names: []const []const u8) !void {
    for (names, 0..) |name, i| {
        if (!contains(&modules, name) or contains(names[0..i], name)) return error.InvalidDeciderVisionModule;
    }
}
fn contains(names: []const []const u8, name: []const u8) bool {
    for (names) |s| if (std.mem.eql(u8, s, name)) return true;
    return false;
}
const shared = @import("../architectures/decider_cuda_graph.zig");
const upload = shared.upload;
const positions = shared.positions;
const DecoderLayer = shared.DecoderLayer;
const Adapter = shared.Adapter;
const DenseBlock = shared.DenseBlock;
const visualPrefix = shared.visualPrefix;
const ActivationCache = shared.ActivationCache;

const Example = struct {
    record: features.Record,
    digest: [32]u8 = undefined,
    labels: []const train.Label = &.{},
    images: bool = false,
    frozen: []?CT = &.{},
    // Only the vision weights change. Keep one scalar loss and decision
    // per text marker, preserving the original batch and reduction order.
    text_metrics: []?train.Metrics = &.{},

    fn prepare(self: *const Example, j: Job, a: A, file: []const u8) !train.PreparedExample {
        return self.record.visionExample(a, j.a, j.io, file, j.session, j.tok, j.head);
    }
};

// Batch and shard decisions. Each selected marker still sees every question
// in the original state, including those assigned to another update.
const Row = struct {
    example: *const Example,
    marker: usize,

    fn label(r: Row) train.Label {
        return r.example.labels[r.marker];
    }
};

fn frozenMetrics(rows: []const Row) ?train.Metrics {
    var total = train.Metrics{ .nll = 0, .correct = 0, .rows = rows.len };
    for (rows) |r| {
        const cached = r.example.text_metrics;
        if (cached.len == 0) return null;
        const metric = cached[r.marker] orelse return null;
        total.nll += metric.nll;
        total.correct += metric.correct;
    }
    return total;
}

fn stateEnd(rows: []const Row, start: usize) usize {
    var end = start + 1;
    while (end < rows.len and rows[end].example == rows[start].example) end += 1;
    return end;
}

const Split = struct { file: []const u8, rows: []const Row };

// When there is only one training pass, a prefix can still be useful
// if the questions of a single request straddle an optimizer boundary.
// Sharding may remove a reuse, but cannot split a batch that fits here.
fn revisitTrainingState(cfg: train.Config, start: usize, count: usize) bool {
    return cfg.vision_train_metrics or cfg.epochs > 1 or count > cfg.batch_size - start % cfg.batch_size;
}

const DeferredEmbedding = @import("../models/cuda_weights.zig").DeferredEmbedding;

// Build the lookup from the exact encoded prompts, including visual placeholders
// and held-out prompts. The table is frozen. Targets never enter this mapping.
const TokenRows = struct {
    indices: []i32,
    count: usize = 0,
    table: ?CT = null,

    fn init(a: A, shape: []const i64, width: usize) !TokenRows {
        if (shape.len != 2 or shape[0] <= 0 or shape[0] > std.math.maxInt(i32) or shape[1] != width or width == 0) return error.InvalidShape;
        const indices = try a.alloc(i32, @intCast(shape[0]));
        @memset(indices, -1);
        return .{ .indices = indices };
    }

    fn observe(rows: *TokenRows, tokens: []const i32) !void {
        for (tokens) |token| {
            if (token < 0 or token >= rows.indices.len) return error.InvalidTokenId;
            const index = &rows.indices[@intCast(token)];
            if (index.* < 0) {
                index.* = 0;
                rows.count += 1;
            }
        }
    }

    fn remap(rows: TokenRows, ids: []i64) !void {
        for (ids) |*id| {
            if (id.* < 0 or id.* >= rows.indices.len) return error.InvalidTokenId;
            const index = rows.indices[@intCast(id.*)];
            if (index < 0) return error.DeciderTrainingInputChanged;
            id.* = index;
        }
    }

    // Assign compact IDs in checkpoint order to scan the mapping once.
    fn ordered(rows: TokenRows, a: A) ![]u32 {
        const tokens = try a.alloc(u32, rows.count);
        var next: usize = 0;
        for (rows.indices, 0..) |*index, token| {
            if (index.* < 0) continue;
            tokens[next] = @intCast(token);
            index.* = @intCast(next);
            next += 1;
        }
        return tokens;
    }

    fn materialize(rows: *TokenRows, d: *kernels.Device, source: *DeferredEmbedding) !void {
        defer source.deinit();
        const weight = source.table.?;
        const a = d.compute.allocator;
        if (rows.count < rows.indices.len) {
            const tokens = try rows.ordered(a);
            defer a.free(tokens);
            rows.table = try cuda.uploadBf16Rows(d.compute, weight, tokens);
            if (rows.table != null) return;
        }
        // No reduction or no admitted staging window. Keep original IDs.
        try d.compute.insertDeciderWeightFromTensor(try a.dupe(u8, source.key), weight);
    }
};

const Frozen = @import("cuda_masked_cross_entropy.zig").Frozen;
const Supervision = struct {
    classifier: *Frozen,
    a: A,
    rows: []const Row,
    denominator: usize,
    capture: ?[]f32,
    metrics: train.Metrics = .{ .nll = 0, .correct = 0, .rows = 0 },

    pub fn apply(s: *Supervision, frame: *Frame, features_ct: CT) !?CT {
        const labels = try s.a.alloc(train.Label, s.rows.len);
        for (labels, s.rows) |*l, row| l.* = row.label();
        const result = try s.classifier.apply(s.a, frame, features_ct, labels, s.denominator, s.capture);
        defer result.deinit(s.a);
        for (s.rows, labels, result.losses, result.predictions) |r, label, nll, best| {
            const loss = train.Metrics{ .rows = 1, .nll = nll, .correct = @intFromBool(label.target == @as(usize, @intFromFloat(best))) };
            if (r.example.text_metrics.len != 0) r.example.text_metrics[r.marker] = loss;
            s.metrics.rows += 1;
            s.metrics.nll += nll;
            s.metrics.correct += loss.correct;
        }
        return result.dx;
    }
};

const Job = struct {
    schedule: graph.adapters.Plan,
    programs: *@import("../plan/root.zig").Cache,
    classifier: *Frozen,
    a: A,
    io: std.Io,
    d: *kernels.Device,
    session: Session,
    tok: Tokenizer,
    head: *const decider.Head,
    c: Model,
    adapters: []Adapter,
    first: usize,
    teacher_weight: f64,
    cache: *ActivationCache,
    token_rows: ?*TokenRows = null,

    fn load(j: Job, tmp: A, file: []const u8, ids: *train.Digests, training_job: ?train.Config) !Split {
        const training = training_job != null;
        const bytes = try std.Io.Dir.cwd().readFileAlloc(j.io, file, tmp, .limited(64 * 1024 * 1024));
        var lines = std.mem.tokenizeAny(u8, bytes, "\r\n");
        var rows: std.ArrayList(Row) = .empty;
        var any = false;
        while (lines.next()) |line| {
            const example = try tmp.create(Example);
            example.* = .{ .record = try features.Record.parse(tmp, line) };
            var arena = std.heap.ArenaAllocator.init(j.a);
            defer arena.deinit();
            var ex = try example.prepare(j, arena.allocator(), file);
            defer ex.deinit(j.a);
            if (training) try ids.put(ex.digest, {}) else if (ids.contains(ex.digest)) return error.OverlappingDeciderTrainingSplit;
            any = any or ex.media.count > 0;
            if (j.token_rows) |lookup| try lookup.observe(ex.tokens);
            example.digest = ex.digest;
            example.images = ex.media.count > 0;
            if (training and example.images and j.cache.compact)
                j.cache.longest_training_rows = @max(j.cache.longest_training_rows, ex.tokens.len);
            example.labels = try example.record.labels(tmp, if (training) j.teacher_weight else 0);
            if (training and j.cache.limit != 0 and j.first > 0 and example.images and
                revisitTrainingState(training_job.?, rows.items.len, example.labels.len))
            {
                example.frozen = try tmp.alloc(?CT, ex.media.count);
                @memset(example.frozen, null);
            }
            if (training and !example.images) {
                example.text_metrics = try tmp.alloc(?train.Metrics, example.labels.len);
                @memset(example.text_metrics, null);
            }
            for (0..example.labels.len) |marker| try rows.append(tmp, .{ .example = example, .marker = marker });
        }
        if (rows.items.len == 0) return error.EmptyDeciderTrainingSplit;
        if (training and !any) return error.DeciderVisionTrainingRequiresImages;
        return .{ .file = file, .rows = rows.items };
    }

    fn state(j: Job, file: []const u8, rows: []const Row, denominator: usize, capture: ?[]f32) !train.Metrics {
        var arena = std.heap.ArenaAllocator.init(j.a);
        defer arena.deinit();
        const a = arena.allocator();
        const example = rows[0].example;
        var ex = try example.prepare(j, a, file);
        defer ex.deinit(j.a);
        if (!std.mem.eql(u8, &ex.digest, &example.digest)) return error.DeciderTrainingInputChanged;
        // Verify the input digest even on hits. Evaluation logits are
        // always materialized from the requested model.
        if (capture == null and ex.media.count == 0) {
            if (frozenMetrics(rows)) |result| return result;
        }
        var tape = Frame{ .d = j.d };
        defer tape.deinit();
        const backward = denominator > 0 and ex.media.count != 0;
        const n = ex.tokens.len;
        const c = j.c;
        const ids = try a.alloc(i64, n);
        try prompt.packRow(&j.head.config, ex.tokens, 0, ids, try a.alloc(i64, n));
        const markers = try a.alloc(i64, example.labels.len);
        try prompt.readoutIndices(ex.tokens, markers);
        const modes = try a.alloc(u8, n);
        for (ids, modes) |id, *m| m.* = if (id == c.image_token_index) plan.image_modality else plan.text_modality;
        const grids = try a.alloc(plan.VisionGrid, ex.media.count);
        const geometry = try a.alloc(projector.Geometry, grids.len);
        for (ex.media.tensors, grids, geometry) |img, *grid, *geo| {
            geo.* = try decoder.imageGeometry(c, img.dtype, img.shape);
            grid.* = .{ .temporal = 1, .height = @intCast(geo.grid_y), .width = @intCast(geo.grid_x) };
        }
        const layout = try plan.buildRequestPlan(a, modes, grids, c.vision_spatial_merge_size, .{ .max_input_tokens = n, .max_images = grids.len, .max_visual_tokens = n });
        const request = shared.Request{
            .programs = j.programs,
            .a = j.a,
            .d = j.d,
            .c = c,
            .adapters = j.adapters,
            .first = j.first,
            .cache = j.cache,
            .frozen = example.frozen,
            .embedding_rows = if (j.token_rows) |lookup| lookup.table else null,
        };
        // Modality and marker positions above always use the original IDs.
        if (request.embedding_rows != null) try j.token_rows.?.remap(ids);
        const indices = try a.alloc(i64, rows.len);
        for (rows, indices) |r, *index| index.* = markers[r.marker];
        // A partial state still contributes to the mean of the entire update.
        var supervision = Supervision{ .classifier = j.classifier, .a = a, .rows = rows, .denominator = if (backward) denominator else 0, .capture = capture };
        try request.execute(a, &tape, &j.schedule, .{
            .ids = ids,
            .tensors = ex.media.tensors,
            .geometry = geometry,
            .layout = layout,
            .markers = indices,
        }, backward, &supervision);
        return supervision.metrics;
    }
    /// Evaluate each complete state through the same packed forward as the
    /// teacher exporter. Never replace a resident weight or its derived caches.
    fn inferenceEval(j: Job, split: Split, capture: ?[]f32) !train.Metrics {
        var owner = Frame{ .d = j.d };
        defer owner.deinit();
        var weights: projector.ProjectionWeights = .empty;
        defer weights.deinit(j.a);
        const cb = j.d.cb;
        for (j.adapters) |adapter| {
            var frame = Frame{ .d = j.d };
            defer frame.deinit();
            const base = try frame.own(try cb.getWeight(adapter.name));
            const effective = try adapter.effective(&frame, base);
            // The effective values are BF16-rounded, but their storage must
            // also match the loader for precision-dependent kernel dispatch.
            const weight = switch (cuda.tensorFromCt(base).dtype) {
                .bf16 => try cuda.packSourceBf16(cb, effective),
                .f32 => frame.take(effective),
                else => return error.UnsupportedProjectionDType,
            };
            try weights.putNoClobber(j.a, adapter.name, try owner.own(weight));
        }
        const pad = @max(j.tok.specialTokens().pad_id, 0);
        var result = train.Metrics{ .rows = split.rows.len, .nll = 0, .correct = 0 };
        var start: usize = 0;
        while (start < split.rows.len) {
            const end = stateEnd(split.rows, start);
            const example = split.rows[start].example;
            var arena = std.heap.ArenaAllocator.init(j.a);
            defer arena.deinit();
            var ex = try example.prepare(j, arena.allocator(), split.file);
            defer ex.deinit(j.a);
            if (!std.mem.eql(u8, &example.digest, &ex.digest)) return error.DeciderTrainingInputChanged;
            const hidden = try factory.deciderFeatureRowsWithProjections(j.session, cb, j.a, &.{ex.tokens}, pad, ex.media.tensors, false, &weights);
            defer j.a.free(hidden);
            const h = j.head.hidden_size;
            if (hidden.len != example.labels.len * h) return error.InvalidDeciderFeatureShape;
            for (split.rows[start..end], start..) |row, i| {
                const label = row.label();
                var scores: [decider.max_options]f32 = undefined;
                const logits = scores[0..label.options];
                try j.head.applyOptions(hidden[row.marker * h ..][0..h], 1, label.options, logits);
                if (capture) |values| @memcpy(values[i * decider.max_options ..][0..label.options], logits);
                const metric = try train.objective(logits, label.options, &.{label}, j.head.config.temperature, null);
                result.nll += metric.nll;
                result.correct += metric.correct;
            }
            start = end;
        }
        result.nll /= @floatFromInt(result.rows);
        return result;
    }

    fn metrics(j: Job, split: Split, training: bool) !train.Metrics {
        return j.score(split, training, null);
    }
    fn score(j: Job, split: Split, training: bool, capture: ?[]f32) !train.Metrics {
        var result = train.Metrics{ .rows = split.rows.len, .nll = 0, .correct = 0 };
        var start: usize = 0;
        while (start < split.rows.len) {
            const end = stateEnd(split.rows, start);
            const m = try j.state(split.file, split.rows[start..end], if (training) split.rows.len else 0, if (capture) |logits| logits[start * decider.max_options .. end * decider.max_options] else null);
            start = end;
            result.nll += m.nll;
            result.correct += m.correct;
        }
        result.nll /= @as(f64, @floatFromInt(result.rows));
        return result;
    }
};

fn targets(a: A, c: Model, cfg: train.Config) ![]Adapter {
    const requested = if (cfg.vision_modules.len == 0) @as([]const []const u8, &.{"mlp.linear_fc2"}) else cfg.vision_modules;
    const depth = c.vision_num_hidden_layers;
    const h: usize = c.vision_hidden_size;
    const m: usize = c.vision_intermediate_size;
    const k = h * c.vision_spatial_merge_size * c.vision_spatial_merge_size;
    const shapes = [_][2]usize{ .{ h, 3 * h }, .{ h, h }, .{ h, m }, .{ m, h }, .{ k, k }, .{ k, c.hidden_size } };
    var list: std.ArrayList(Adapter) = .empty;
    for ((if (cfg.vision_layers == .all) @as(usize, 0) else depth - 1)..depth + 1) |i| {
        for (modules, shapes, 0..) |name, shape, index| {
            if ((index >= 4) != (i == depth) or !contains(requested, name)) continue;
            if (cfg.rank > @min(shape[0], shape[1])) return error.InvalidDeciderAdapterConfig;
            const path = if (i == depth) try std.fmt.allocPrint(a, "{s}.{s}.weight", .{ visualPrefix(c), name }) else try std.fmt.allocPrint(a, "{s}.blocks.{d}.{s}.weight", .{ visualPrefix(c), i, name });
            try list.append(a, .{ .name = path, .input = shape[0], .output = shape[1], .rank = cfg.rank, .scale = cfg.alpha / @as(f32, @floatFromInt(cfg.rank)) });
        }
    }
    return list.items;
}

fn initTrainer(a: A, cb: *ops.ComputeBackend, adapters: []Adapter, cfg: train.Config) !controller.Trainer {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var params: std.ArrayList(controller.Parameter) = .empty;
    for (adapters, 0..) |item, i| {
        const layer = try @import("lora_adapter_set.zig").LoRALayer.init(tmp, @intCast(i), item.name, item.input, item.output, cfg.rank);
        try params.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "{s}.lora_A", .{item.name}), .values = layer.A, .dimensions = try tmp.dupe(i32, &.{ @intCast(item.rank), @intCast(item.input) }), .group = 0 });
        try params.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "{s}.lora_B", .{item.name}), .values = layer.B, .dimensions = try tmp.dupe(i32, &.{ @intCast(item.output), @intCast(item.rank) }), .group = 0 });
    }
    return controller.Trainer.init(a, cb, params.items, .{ .groups = &.{.{ .optimizer = .{ .weight_decay = 0 }, .schedule = .{ .constant = @floatCast(cfg.learning_rate) } }}, .max_grad_norm = 0, .execution = .resident_cuda });
}

fn bind(j: Job, t: *controller.Trainer) void {
    const slots = t.owner.regular_params.items;
    for (j.adapters, 0..) |*item, i| {
        item.left = slots[2 * i].device.?.weight;
        item.right = slots[2 * i + 1].device.?.weight;
    }
}
fn snapshot(j: Job, t: *controller.Trainer, dir: []const u8, file: []const u8, gradients: []const controller.ResidentGradient) !void {
    var arena = std.heap.ArenaAllocator.init(j.a);
    defer arena.deinit();
    const a = arena.allocator();
    try t.ensureHostState(null);
    var tensors: std.ArrayList(checkpoint.NamedTensor) = .empty;
    for (t.owner.regular_params.items, 0..) |slot, i| {
        const shape = try a.alloc(usize, 2);
        for (shape, slot.dims) |*d, v| d.* = @intCast(v);
        try tensors.append(a, .{ .name = slot.name, .shape = shape, .data = slot.weights });
        if (gradients.len != 0) try tensors.append(a, .{ .name = try std.fmt.allocPrint(a, "grad.{s}", .{slot.name}), .shape = shape, .data = try j.d.cb.toFloat32(gradients[i].value.tensor, a) });
    }
    if (gradients.len != 0) for (j.adapters) |item| {
        try tensors.append(a, .{ .name = try std.fmt.allocPrint(a, "grad.{s}", .{item.name}), .shape = try a.dupe(usize, &.{ item.output, item.input }), .data = try j.d.cb.toFloat32(item.dense.?, a) });
    };
    try checkpoint.save(j.a, try std.fs.path.join(a, &.{ dir, file }), tensors.items);
}
fn update(j: Job, t: *controller.Trainer, batch: Split, capture: ?[]const u8) !f64 {
    defer for (j.adapters) |*item| item.clear(j.d.cb);
    var f = Frame{ .d = j.d };
    defer f.deinit();
    const m = try j.metrics(batch, true);
    const slots = t.owner.regular_params.items;
    const gradients = try j.a.alloc(controller.ResidentGradient, slots.len);
    defer j.a.free(gradients);
    for (j.adapters, 0..) |*item, i| {
        if (item.dense == null) {
            for (batch.rows) |r| if (r.example.images) return error.DisconnectedVisionAdapter;
            const zeros = try j.a.alloc(f32, item.input * item.output);
            defer j.a.free(zeros);
            @memset(zeros, 0);
            item.dense = f.take(try upload(&f, zeros, item.output, item.input));
        }
        const da, const db = try f.factorGradients(item.factors(), item.dense.?);
        gradients[2 * i] = .{ .name = slots[2 * i].name, .value = .{ .tensor = da } };
        gradients[2 * i + 1] = .{ .name = slots[2 * i + 1].name, .value = .{ .tensor = db } };
    }
    const result = try t.submitResident(t.identity(), @floatCast(m.nll), gradients, null);
    if (!result.optimizer_stepped) return error.MissingDeciderOptimizerUpdate;
    bind(j, t);
    if (capture) |dir| {
        var buf: [96]u8 = undefined;
        try snapshot(j, t, dir, try std.fmt.bufPrint(&buf, "step-{d}.safetensors", .{result.identity.optimizer_step}), gradients);
    }
    return m.nll;
}

// The caller owns the CUDA backend and can reuse it after training.
// Restore only the options this job can change, including on failure.
const TrainingReuse = struct {
    compute: *cuda.CudaCompute,
    slack: ?usize,
    max_buffers: ?usize,
    stable: bool,
    lru: bool,

    fn enter(compute: *cuda.CudaCompute, compact: bool, cache: bool) TrainingReuse {
        const policy = &compute.runtime_policy;
        const saved = TrainingReuse{
            .compute = compute,
            .slack = policy.temp_fit_slack_bytes,
            .max_buffers = policy.max_temp_buffers,
            .stable = policy.stable_temp_reuse,
            .lru = compute.temp_lru,
        };
        // Avoid pinning a large projection workspace for a small
        // checkpoint. Explicit allocator settings take precedence.
        if (compact and saved.slack == null) policy.temp_fit_slack_bytes = 0;
        if (cache) {
            compute.configureBoundedTemporaryReuse();
            compute.temp_lru = true;
        }
        return saved;
    }

    fn restore(saved: TrainingReuse) void {
        const policy = &saved.compute.runtime_policy;
        policy.temp_fit_slack_bytes = saved.slack;
        policy.max_temp_buffers = saved.max_buffers;
        policy.stable_temp_reuse = saved.stable;
        saved.compute.temp_lru = saved.lru;
    }
};

pub fn run(a: A, io: std.Io, cfg: train.Config, collective: ?*parallel.Group, session: Session, cb: *ops.ComputeBackend, tok: Tokenizer, head: *const decider.Head, embedding: *DeferredEmbedding) !void {
    const c = factory.getGptConfig(session) orelse return error.UnsupportedDeciderBackbone;
    const supported = c.num_hidden_layers == 32 or c.num_hidden_layers == 64;
    if (!supported or !c.hasQwen35VisionArchitectureContract() or
        c.qwen35_linear_key_head_dim != 128 or c.qwen35_linear_value_head_dim != 128 or c.qwen35_linear_conv_kernel_dim != 4 or
        c.vision_num_hidden_layers == 0 or c.visionDeepstackVisualIndexes().len != 0) return error.UnsupportedDeciderBackbone;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const bf16 = cfg.vision_precision == .bf16;
    var training_head = head.*;
    if (bf16) {
        // Merged readouts can be F32. Apply the same conversion in both
        // directions without changing the session's inference head.
        training_head.readout = try tmp.dupe(f32, head.readout);
        for (training_head.readout) |*v| v.* = roundBf16(v.*);
        std.log.warn("Experimental Decider BF16 vision training uses native attention and recurrent reductions. Check gradient agreement before deployment.", .{});
    } else std.log.warn("Experimental Decider vision LoRA uses FP32 projection math. Gradients can differ substantially from BF16 inference. See scripts/decider/DECIDER.md.", .{});
    var d = try kernels.Device.init(cb);
    defer d.deinit();
    d.projection_math = if (bf16) .bf16 else .f32;
    const info = d.compute.ctx.info;
    const qualified = info.compute_major == 12 and info.compute_minor == 1;
    if (bf16 and try cfg.vision_schedule.compact(qualified)) {
        try shared.configureBf16(&d, c, true);
        d.compact_training = true;
        d.tensor_delta = cfg.vision_schedule != .replay;
    } else {
        d.vision_sdpa = bf16 and d.compute.decider.gb10_vision_attention and d.compute.decider.bf16_vision_hd64 and
            c.vision_hidden_size / c.vision_num_attention_heads == 64;
    }
    try d.compute.enableResidentTrainingMath();
    const adapters = try targets(tmp, c, cfg);
    const first = if (std.mem.indexOf(u8, adapters[0].name, ".merger.") != null) c.vision_num_hidden_layers else if (cfg.vision_layers == .all) 0 else c.vision_num_hidden_layers - 1;
    const reuse = TrainingReuse.enter(d.compute, d.compact_training, cfg.vision_cache_mib != 0);
    defer reuse.restore();
    var cache = ActivationCache{ .owner = .{ .d = &d }, .compact = d.compact_training, .limit = try std.math.mul(usize, cfg.vision_cache_mib, 1024 * 1024) };
    defer cache.owner.deinit();
    var lookup = if (embedding.table) |t| try TokenRows.init(tmp, t.shape, c.hidden_size) else null;
    defer if (lookup) |rows| if (rows.table) |table| cb.free(table);
    var classifier = try Frozen.init(a, cb, training_head.readout, training_head.hidden_size, training_head.config.temperature);
    defer classifier.deinit();
    var programs = @import("../plan/root.zig").Cache.init(a, .fromEnv());
    defer programs.deinit();
    const j = Job{ .programs = &programs, .classifier = &classifier, .schedule = try graph.adapters.Plan.compile(a, .multimodal, .{ .vision = true }), .token_rows = if (lookup) |*rows| rows else null, .a = a, .io = io, .d = &d, .c = c, .tok = tok, .session = session, .head = &training_head, .adapters = adapters, .first = first, .teacher_weight = cfg.teacher_weight, .cache = &cache };
    var ids = train.Digests.init(tmp);
    const global = try j.load(tmp, cfg.train_file, &ids, cfg);
    const evaluation = try j.load(tmp, cfg.eval_file, &ids, null);
    if (j.token_rows) |rows| try rows.materialize(&d, embedding);
    // Validate the complete ordered input before any rank starts its local
    // forward. A shard may contain only text, even when the global job
    // contains images. It must still submit every zero factor gradient.
    const world: parallel.World = if (collective) |group| group.world else .{};
    if (global.rows.len % world.size != 0) return error.TrainingBatchNotDivisibleByWorldSize;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    // All ranks must take the same optional metric collectives.
    digest.update(&.{@intFromBool(cfg.vision_train_metrics)});
    digest.update(std.mem.sliceAsBytes(head.readout));
    for ([_]Split{ global, evaluation }) |split| {
        digest.update(std.mem.asBytes(&split.rows.len));
        for (split.rows) |r| {
            digest.update(&r.example.digest);
            const label = r.label();
            digest.update(std.mem.asBytes(&r.marker));
            digest.update(std.mem.asBytes(&label.target));
            digest.update(std.mem.sliceAsBytes(label.distribution));
        }
    }
    const identity = digest.finalResult();
    if (collective) |group| try group.agree(&d.compute.ctx, identity);
    const local = try tmp.alloc(Row, global.rows.len / world.size);
    for (local, 0..) |*r, i| r.* = global.rows[world.rank + i * world.size];
    const training = Split{ .file = global.file, .rows = local };
    var t = try initTrainer(a, cb, adapters, cfg);
    t.collective = collective;
    defer t.deinit();
    bind(j, &t);
    var stage = try Staging.create(a, io, cfg.output_dir, "training");
    defer stage.deinit();
    if (cfg.capture_trajectory) try snapshot(j, &t, stage.path, "initial.safetensors", &.{});
    const initial_train: ?train.Metrics = if (cfg.vision_train_metrics) try train.globalMetrics(collective, &d.compute.ctx, try j.metrics(training, false)) else null;
    const initial_eval = if (cfg.vision_eval == .inference) try j.inferenceEval(evaluation, null) else try j.metrics(evaluation, false);
    var losses: std.ArrayList(f64) = .empty;
    const update_window = try @import("cuda_training_window.zig").Window.begin(&d.compute.ctx);
    for (0..cfg.epochs) |_| {
        var start: usize = 0;
        while (start < training.rows.len) : (start += cfg.batch_size) {
            const batch = Split{ .file = training.file, .rows = training.rows[start..@min(start + cfg.batch_size, training.rows.len)] };
            const loss = try update(j, &t, batch, if (cfg.capture_trajectory) stage.path else null);
            try losses.append(tmp, if (collective) |group| try group.meanLoss(&d.compute.ctx, loss) else loss);
        }
    }
    try update_window.finish(&d.compute.ctx, losses.items.len);
    if (collective) |group| try group.agree(&d.compute.ctx, try t.stateFingerprint(identity, null));
    const final_train: ?train.Metrics = if (cfg.vision_train_metrics) try train.globalMetrics(collective, &d.compute.ctx, try j.metrics(training, false)) else null;
    // Vision adapters change the frozen decoder's inputs on every update.
    // Save the actual final marker logits for comparison with the merged model.
    const logits = if (cfg.capture_trajectory) try tmp.alloc(f32, evaluation.rows.len * decider.max_options) else null;
    if (logits) |values| @memset(values, 0);
    const final_eval = if (cfg.vision_eval == .inference) try j.inferenceEval(evaluation, logits) else try j.score(evaluation, false, logits);
    if (world.rank != 0) return;
    if (logits) |values| try checkpoint.save(a, try std.fs.path.join(tmp, &.{ stage.path, "eval_logits.safetensors" }), &.{
        .{ .name = "logits", .shape = &.{ evaluation.rows.len, decider.max_options }, .data = values },
    });
    try snapshot(j, &t, stage.path, "adapter_model.safetensors", &.{});
    const names = try tmp.alloc([]const u8, adapters.len);
    for (adapters, names) |item, *name| name.* = item.name;
    const report = try std.json.Stringify.valueAlloc(tmp, .{
        .backend = "cuda",
        .trainer = "zig",
        .world_size = world.size,
        .training_metrics = if (cfg.vision_train_metrics) @as([]const u8, "global") else "disabled",
        .method = "lora",
        .target = "vision",
        .joint = true,
        .decision_hidden_size = head.hidden_size,
        .teacher_weight = cfg.teacher_weight,
        .backbone = "decoder",
        .vision_layers = cfg.vision_layers,
        .vision_modules = if (cfg.vision_modules.len == 0) @as([]const []const u8, &.{"mlp.linear_fc2"}) else cfg.vision_modules,
        .target_weights = names,
        .rank = cfg.rank,
        .alpha = cfg.alpha,
        .projection_dtype = "bf16",
        .readout_dtype = if (bf16) "bf16" else "f32",
        .quantization = "none",
        .updates = losses.items.len,
        .step_nll = losses.items,
        .initial_train = initial_train,
        .initial_eval = initial_eval,
        .final_train = final_train,
        .final_eval = final_eval,
        .vision_eval = cfg.vision_eval,
        .vision_schedule = cfg.vision_schedule,
        .attention_kernel = if (d.bf16_vision) "cuda_hsd_flash_bf16_replay" else if (d.vision_sdpa) "cuda_vision_sdpa_f32_vjp" else "cuda_f32",
        .projection_math = d.projection_math,
        .vision_byte_welford = d.compute.decider.vision_byte_welford,
        .decoder_autograd_order = d.decoder_autograd_order,
        .online_bf16_attention = d.online_bf16_attention,
        .online_bf16_backward = d.online_bf16_backward,
        .bf16_decoder = d.bf16_decoder,
        .delta_tensor_scans = d.delta_tensor_scans,
        .delta_tensor_backwards = d.delta_tensor_backwards,
        .delta_tensor_tape_hits = d.delta_tensor_tape_hits,
        .bf16_gradient_projections = d.bf16_gradient_projections,
        .bf16_forward_projections = d.bf16_forward_projections,
        .bf16_vision = d.bf16_vision,
        .vision_cache_mib = cfg.vision_cache_mib,
        .embedding_rows = if (lookup) |rows| if (rows.table != null) rows.count else rows.indices.len else null,
        .vision_cache_peak_bytes = cache.peak_bytes,
        .decoder_replay_checkpoint_peak_bytes = cache.replay_peak_bytes,
        .vision_frozen_bytes = cache.frozen_bytes,
        .vision_prefix_hits = cache.prefix_hits,
        .decoder_blocks_saved = cache.saved_blocks,
        .trajectory_dense_gradient = if (bf16) "BF16 cotangent of BF16 effective weights, accumulated per request and widened to F32 for factor gradients" else "F32 cotangent of BF16 effective weights, summed over the mean batch loss",
    }, .{ .whitespace = .indent_2 });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fs.path.join(tmp, &.{ stage.path, "report.json" }), .data = report });
    try stage.publish(cfg.output_dir);
    if (initial_train) |before| {
        std.debug.print("{s} CUDA vision LoRA, {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ "Decider", losses.items.len, before.nll, final_train.?.nll, initial_eval.nll, final_eval.nll });
    } else {
        std.debug.print("{s} CUDA vision LoRA, {d} updates, eval NLL {d:.5} -> {d:.5}\n", .{ "Decider", losses.items.len, initial_eval.nll, final_eval.nll });
    }
}

test "Decider CUDA frozen token rows deduplicate across splits and reject changed IDs" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    try std.testing.expectError(error.InvalidShape, TokenRows.init(a, &.{ 5, 3 }, 2));
    var rows = try TokenRows.init(a, &.{ 5, 2 }, 2);
    defer a.free(rows.indices);
    try rows.observe(&.{ 3, 1, 3 });
    try rows.observe(&.{ 1, 4 });
    try std.testing.expectEqual(3, rows.count);
    try std.testing.expectError(error.InvalidTokenId, rows.observe(&.{-1}));
    try std.testing.expectError(error.InvalidTokenId, rows.observe(&.{5}));
    const ordered = try rows.ordered(a);
    defer a.free(ordered);
    try std.testing.expectEqualSlices(u32, &.{ 1, 3, 4 }, ordered);
    var ids = [_]i64{ 1, 3, 3, 4 };
    try rows.remap(&ids);
    try std.testing.expectEqualSlices(i64, &.{ 0, 1, 1, 2 }, &ids);
    ids[0] = 0;
    try std.testing.expectError(error.DeciderTrainingInputChanged, rows.remap(&ids));
    ids[0] = 5;
    try std.testing.expectError(error.InvalidTokenId, rows.remap(&ids));
}

test "Decider CUDA vision single pass keeps only reusable image prefixes" {
    try built_architectures.skipUnless(.gpt);
    var cfg = train.Config{ .model_dir = "", .train_file = "", .eval_file = "", .output_dir = "", .batch_size = 3, .epochs = 1 };
    try std.testing.expect(revisitTrainingState(cfg, 0, 1));
    cfg.vision_train_metrics = false;
    try std.testing.expect(!revisitTrainingState(cfg, 0, 3));
    try std.testing.expect(!revisitTrainingState(cfg, 5, 1));
    try std.testing.expect(revisitTrainingState(cfg, 5, 2));
    try std.testing.expect(revisitTrainingState(cfg, 6, 4));
    cfg.epochs = 2;
    try std.testing.expect(revisitTrainingState(cfg, 0, 1));
}

test "Decider CUDA vision reuses only scored text markers in the current split" {
    try built_architectures.skipUnless(.gpt);
    var metrics = [_]?train.Metrics{
        .{ .rows = 1, .correct = 1, .nll = 0.25 },
        null,
        .{ .rows = 1, .correct = 0, .nll = 2 },
    };
    const example = Example{ .record = undefined, .text_metrics = &metrics };
    const rows = [_]Row{
        .{ .example = &example, .marker = 2 },
        .{ .example = &example, .marker = 0 },
        .{ .example = &example, .marker = 1 },
    };
    try std.testing.expect(frozenMetrics(&rows) == null);
    try std.testing.expectEqual(train.Metrics{ .nll = 2.25, .correct = 1, .rows = 2 }, frozenMetrics(rows[0..2]).?);
    try std.testing.expectEqual(metrics[0].?, frozenMetrics(rows[1..2]).?);
    const uncached = Example{ .record = undefined, .images = true };
    try std.testing.expect(frozenMetrics(&.{.{ .example = &uncached, .marker = 0 }}) == null);
}

test "Decider CUDA vision temporary reuse options are scoped to a training job" {
    try built_architectures.skipUnless(.gpt);
    const Fixture = struct {
        fn run(compute: *cuda.CudaCompute) !void {
            const saved = TrainingReuse.enter(compute, true, true);
            defer saved.restore();
            try std.testing.expect(compute.temp_lru);
            try std.testing.expectEqual(0, compute.runtime_policy.temp_fit_slack_bytes.?);
            try std.testing.expectEqual(2048, compute.runtime_policy.max_temp_buffers.?);
            return error.InvalidTrainingGraph;
        }
    };
    var compute = cuda.metadataOnlyTestCompute();
    compute.runtime_policy = .{};
    try std.testing.expectError(error.InvalidTrainingGraph, Fixture.run(&compute));
    try std.testing.expect(!compute.temp_lru and !compute.runtime_policy.stable_temp_reuse);
    try std.testing.expect(compute.runtime_policy.max_temp_buffers == null);
    try std.testing.expect(compute.runtime_policy.temp_fit_slack_bytes == null);
    compute.temp_lru = true;
    compute.runtime_policy = .{ .stable_temp_reuse = true, .max_temp_buffers = 64, .temp_fit_slack_bytes = 512 };
    const saved = TrainingReuse.enter(&compute, true, true);
    try std.testing.expectEqual(512, compute.runtime_policy.temp_fit_slack_bytes.?);
    try std.testing.expectEqual(64, compute.runtime_policy.max_temp_buffers.?);
    saved.restore();
    try std.testing.expect(compute.temp_lru and compute.runtime_policy.stable_temp_reuse);
}

test "Decider CUDA replay budgets short scans before retaining BF16 cores and MLP pairs" {
    try built_architectures.skipUnless(.gpt);
    const rows = 275;
    const heads = 32;
    const c = Model{
        .family = .qwen3_5,
        .intermediate_size = 9216,
        .num_hidden_layers = 32,
        .qwen35_has_linear_attention = true,
        .qwen35_full_attention_interval = 4,
        .qwen35_linear_num_value_heads = heads,
    };
    var states: [32]ActivationCache.Retention = @splat(.{});
    // Below one chunk, across multiple stripes, or with no value
    // heads, there is no space available to this schedule.
    try std.testing.expectEqual(0, try ActivationCache.planReplay(c, 63, 0, &states, null));
    try std.testing.expectEqual(0, try ActivationCache.planReplay(c, 1461, 0, &states, null));
    try std.testing.expectEqual(0, try ActivationCache.planReplay(c, rows, 1461, &states, null));
    try std.testing.expectEqual(0, try ActivationCache.planReplay(c, 63, rows, &states, null));
    try std.testing.expectEqual(0, Frame.spareReplayBytes(rows, 0));
    try std.testing.expectEqual(0, Frame.spareReplayBytes(std.math.maxInt(usize), heads));
    try std.testing.expectEqual(0, Frame.spareReplayBytes(855, heads));
    try std.testing.expectEqual(170 * 16 * 1024, Frame.spareReplayBytes(854, heads));
    for (states) |s| try std.testing.expect(!s.save_core and s.residual_only);

    const core = rows * heads * 128 * 2;
    const pair = rows * 9216 * 4;
    const used = try ActivationCache.planReplay(c, rows, 0, &states, null);
    try std.testing.expectEqual(24 * core + 12 * pair, used);
    const stripe = (2 * 19 * 128 + rows) * heads * 128 * 4;
    try std.testing.expect(used + stripe <= Frame.replay_bytes);
    try std.testing.expect(used + stripe + pair > Frame.replay_bytes);
    for (states, 0..) |s, i| {
        try std.testing.expectEqual(i % 4 != 3, s.save_core);
        try std.testing.expectEqual(i < 20, s.residual_only);
        try std.testing.expect(!s.save_projections);
    }
}

test "Decider CUDA vision cache budgets the decoder suffix after frozen image features" {
    try built_architectures.skipUnless(.gpt);
    const c = Model{
        .family = .qwen3_5,
        .hidden_size = 2560,
        .intermediate_size = 9216,
        .num_hidden_layers = 4,
        .num_attention_heads = 16,
        .num_key_value_heads = 4,
        .attention_head_dim = 256,
        .qwen35_has_linear_attention = true,
        .qwen35_full_attention_interval = 4,
        .qwen35_linear_num_key_heads = 16,
        .qwen35_linear_num_value_heads = 32,
    };
    const rows = 127;
    const block = 2560 + 2 * 9216;
    const full = (block + 2 * (16 + 4) * 256) * rows * 4;
    const recurrent = (block + 64 * 128 + 32 * 128 + 2 * 32) * rows * 4;
    try std.testing.expectEqual(full, try DecoderLayer.savedBytes(c, 3, rows));
    try std.testing.expectEqual(recurrent, try DecoderLayer.savedBytes(c, 2, rows));
    var cache = ActivationCache{ .owner = undefined, .limit = full, .frozen_bytes = 1 };
    try std.testing.expectEqual(0, try cache.suffix(c, rows, null));
    cache.limit += 1;
    try std.testing.expectEqual(1, try cache.suffix(c, rows, null));
    cache.limit += recurrent;
    try std.testing.expectEqual(2, try cache.suffix(c, rows, null));
    try std.testing.expectEqual(cache.limit, cache.peak_bytes);
    cache.limit += 2 * recurrent;
    try std.testing.expectEqual(4, try cache.suffix(c, rows, null));
    try std.testing.expectEqual(0, try cache.suffix(c, 8 * rows, null));
    try std.testing.expectEqual(7, cache.saved_blocks);

    // BF16 mixer inputs, pre-gate tensors and the rounded recurrent
    // core are optional. The residual is part of the base checkpoint.
    cache.compact = true;
    const optional = (full + recurrent) / 2 - 2 * rows * 2560 * 2 + rows * 32 * 128 * 2;
    cache.limit = cache.frozen_bytes + optional - 1;
    try std.testing.expectEqual(1, try cache.suffix(c, rows, null));
    cache.limit += 1;
    try std.testing.expectEqual(2, try cache.suffix(c, rows, null));

    const tiled = kernels.DeltaTensor.select(true, rows, 32, Frame.replay_bytes).?;
    cache.limit += tiled.tapeBytes() - rows * 32 * 128 * 2 - 1;
    try std.testing.expectEqual(1, try cache.suffix(c, rows, tiled));
    cache.limit += 1;
    try std.testing.expectEqual(2, try cache.suffix(c, rows, tiled));
}

test "Decider CUDA vision LoRA rebinds patch values and retires gradients between planned requests" {
    try built_architectures.skipUnless(.gpt);
    const path = @import("antfly_platform").env.getenv("ANTFLY_DECIDER_CHECKPOINT") orelse return error.SkipZigTest;
    const a = std.heap.c_allocator;
    var manager = @import("../backends/backends.zig").SessionManager.initWithIo(a, std.testing.io);
    manager.preferred_backends = &.{.cuda};
    manager.required_backend = .cuda;
    const session = try manager.loadModel(path);
    defer session.close();
    const c = factory.getGptConfig(session) orelse return error.ExpectedDeciderModel;
    var cb = try factory.getComputeBackend(session, a);
    defer cb.deinit();
    var device = try kernels.Device.init(&cb);
    defer device.deinit();
    try shared.configureBf16(&device, c, true);
    try device.compute.enableResidentTrainingMath();
    device.compact_training = true;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const cfg = train.Config{ .model_dir = path, .output_dir = "", .train_file = "", .eval_file = "", .method = .lora, .target = .vision, .rank = 2 };
    const adapters = try targets(arena.allocator(), c, cfg);
    const adapter = &adapters[0];
    var trainer = try initTrainer(a, &cb, adapters, cfg);
    defer trainer.deinit();
    adapter.left = trainer.owner.regular_params.items[0].device.?.weight;
    adapter.right = trainer.owner.regular_params.items[1].device.?.weight;
    var programs = @import("../plan/root.zig").Cache.init(a, .fromEnv());
    defer programs.deinit();
    const schedule = try graph.adapters.Plan.compile(a, .multimodal, .{ .vision = true });
    const request = shared.Request{ .a = a, .d = &device, .c = c, .programs = &programs, .adapters = adapters, .first = c.vision_num_hidden_layers - 1 };
    const Seed = struct {
        width: usize,
        pub fn apply(seed: @This(), f: *Frame, _: CT) !?CT {
            return try testData(f, seed.width, 11);
        }
    };
    const width = 3 * @as(usize, c.vision_patch_size) * c.vision_patch_size;
    const pixels = try arena.allocator().alloc(f32, 8 * width);
    var first: ?[]f32 = null;
    for (0..4) |i| {
        var tmp = std.heap.ArenaAllocator.init(a);
        defer tmp.deinit();
        const transposed = i == 2;
        for (pixels, 0..) |*v, k| v.* = @as(f32, @floatFromInt((k * 17 + (i % 3) * 41) % 101)) / 50 - 1;
        var image = try @import("../backends/tensor.zig").Tensor.initFloat32(a, "image_patches.0", &.{ if (transposed) @as(i64, 4) else 2, if (transposed) @as(i64, 2) else 4, @intCast(width) }, pixels);
        defer image.deinit();
        const geo = try decoder.imageGeometry(c, image.dtype, image.shape);
        const grids = [_]plan.VisionGrid{.{ .temporal = 1, .height = @intCast(geo.grid_y), .width = @intCast(geo.grid_x) }};
        const layout = try plan.buildRequestPlan(tmp.allocator(), &.{ plan.text_modality, plan.image_modality, plan.image_modality, plan.text_modality }, &grids, c.vision_spatial_merge_size, .{ .max_input_tokens = 4, .max_images = 1, .max_visual_tokens = 2 });
        var tape = Frame{ .d = &device };
        defer tape.deinit();
        defer adapter.clear(&cb);
        try request.execute(tmp.allocator(), &tape, &schedule, .{ .ids = &.{ 1, c.image_token_index, c.image_token_index, decider.marker_id }, .tensors = &.{image}, .geometry = &.{geo}, .layout = layout, .markers = &.{3} }, true, Seed{ .width = c.hidden_size });
        const grad = try cb.toFloat32(adapter.dense orelse return error.DisconnectedVisionAdapter, tmp.allocator());
        if (i == 0) first = try arena.allocator().dupe(f32, grad);
        if (i == 1) try std.testing.expect(!std.mem.eql(f32, first.?, grad));
        if (i == 3) try std.testing.expectEqualSlices(f32, first.?, grad);
    }
    try std.testing.expectEqual(2, programs.stats.misses);
    try std.testing.expectEqual(2, programs.stats.hits);
    try std.testing.expectEqual(2, programs.blocks.?.misses);
    try std.testing.expectEqual(2, programs.blocks.?.hits);
}

test "Decider CUDA vision selects every projection once and rejects invalid jobs" {
    try built_architectures.skipUnless(.gpt);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var cfg = train.Config{ .model_dir = "base", .output_dir = "run", .train_file = "train", .eval_file = "eval", .method = .lora, .target = .vision };
    var c: Model = .{};
    c.vision_hidden_size = 1152;
    c.vision_num_hidden_layers = 27;
    c.vision_spatial_merge_size = 2;
    c.hidden_size = 5120;
    c.vision_intermediate_size = 4304;
    const one = try targets(arena.allocator(), c, cfg);
    try std.testing.expectEqual(1, one.len);
    try std.testing.expectEqualStrings("model.visual.blocks.26.mlp.linear_fc2.weight", one[0].name);
    cfg.vision_layers = .all;
    cfg.vision_modules = &modules;
    const all = try targets(arena.allocator(), c, cfg);
    try std.testing.expectEqual(110, all.len);
    try std.testing.expectEqualStrings("model.visual.merger.linear_fc2.weight", all[109].name);
    try std.testing.expectEqual(4608, all[109].input);
    c.weight_prefix = "language_model";
    const large = try targets(arena.allocator(), c, cfg);
    try std.testing.expectEqualStrings("visual.blocks.26.mlp.linear_fc2.weight", large[107].name);
    try std.testing.expectEqualStrings("visual.merger.linear_fc2.weight", large[109].name);
    c.vision_num_hidden_layers = 24;
    c.vision_hidden_size = 1024;
    c.vision_intermediate_size = 4096;
    c.hidden_size = 2560;
    const flash = try targets(arena.allocator(), c, cfg);
    try std.testing.expectEqual(98, flash.len);
    try std.testing.expectEqualStrings("visual.blocks.23.attn.qkv.weight", flash[92].name);
    try std.testing.expectEqual(3072, flash[92].output);
    try std.testing.expectEqual(4096, flash[97].input);
    try std.testing.expectEqual(2560, flash[97].output);
    try std.testing.expectError(error.InvalidDeciderVisionModule, validateModules(&.{ "attn.qkv", "attn.qkv" }));
    try std.testing.expectError(error.InvalidDeciderVisionModule, validateModules(&.{"linear_fc1"}));
}

test "Decider CUDA vision batches retain joint marker offsets at update boundaries" {
    try built_architectures.skipUnless(.gpt);
    var a = Example{ .record = undefined, .labels = &.{
        .{ .options = 2, .target = 0 },
        .{ .options = 3, .target = 2 },
        .{ .options = 2, .target = 1 },
    } };
    var b = Example{ .record = undefined };
    const rows = [_]Row{
        .{ .example = &a, .marker = 0 },
        .{ .example = &a, .marker = 1 },
        .{ .example = &a, .marker = 2 },
        .{ .example = &b, .marker = 0 },
    };
    try std.testing.expectEqual(2, stateEnd(rows[0..2], 0));
    try std.testing.expectEqual(1, stateEnd(rows[2..], 0));
    try std.testing.expectEqual(1, rows[2..][0].label().target);
    try std.testing.expectEqual(3, stateEnd(&rows, 0));
}

fn testData(f: *Frame, n: usize, phase: usize) !CT {
    const a = std.testing.allocator;
    const values = try a.alloc(f32, n);
    defer a.free(values);
    for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt((i * 59 + phase * 23 + i * i % 53) % 349)) * 0.18) * 0.6;
    return upload(f, values, 1, n);
}
fn inner(f: *Frame, x: CT, y: CT) !f64 {
    const a = std.testing.allocator;
    const xs = try f.d.cb.toFloat32(x, a);
    defer a.free(xs);
    const ys = try f.d.cb.toFloat32(y, a);
    defer a.free(ys);
    var sum: f64 = 0;
    for (xs, ys) |u, v| sum += @as(f64, u) * v;
    return sum;
}

test "Decider CUDA frozen classifier masked rows match hard and soft objectives across partial updates" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    const h = 8;
    const width = 5;
    const labels = [_]train.Label{
        .{ .options = 2, .target = 1 },
        .{ .options = 4, .target = 3, .distribution = &.{ 0.7, 0.2, 0.1, 0.0 } },
        .{ .options = 3, .target = 0 },
    };
    var weights: [width * h]f32 = undefined;
    for (&weights, 0..) |*w, i| w.* = @as(f32, @floatFromInt(i)) / 64;
    var input: [labels.len * h]f32 = @splat(0);
    input[0] = 1;
    input[h + 1] = -2;
    var classifier = try Frozen.init(a, &cb, &weights, h, 0.75);
    defer classifier.deinit();
    inline for (.{ false, true }) |bf16| {
        d.projection_math = if (bf16) .bf16 else .f32;
        var f = Frame{ .d = &d };
        defer f.deinit();
        const x = try upload(&f, &input, labels.len, h);
        var capture: [labels.len * width]f32 = @splat(0);
        const result = try classifier.apply(a, &f, x, &labels, 7, &capture);
        defer result.deinit(a);
        const dx = try cb.toFloat32(result.dx.?, a);
        defer a.free(dx);
        for (labels, 0..) |label, row| {
            var scores: [width]f32 = @splat(0);
            var seed: [width]f32 = undefined;
            for (0..label.options) |i| {
                for (0..h) |j| scores[i] += input[row * h + j] * weights[i * h + j];
            }
            try std.testing.expectEqualSlices(f32, &scores, capture[row * width ..][0..width]);
            const loss = try train.objective(&scores, width, &.{label}, 0.75, &seed);
            try std.testing.expectApproxEqAbs(loss.nll, result.losses[row], 1e-12);
            try std.testing.expectEqual(@as(f64, @floatFromInt(std.mem.indexOfMax(f32, scores[0..label.options]))), result.predictions[row]);
            for (0..h) |j| {
                var expected: f32 = 0;
                for (seed, 0..) |v, i| expected += (if (bf16) roundBf16(v / 7) else v / 7) * weights[i * h + j];
                try std.testing.expectApproxEqAbs(if (bf16) roundBf16(expected) else expected, dx[row * h + j], 1e-7);
            }
        }
        const eval = try classifier.apply(a, &f, x, &labels, 0, null);
        defer eval.deinit(a);
        try std.testing.expectEqualSlices(f64, result.losses, eval.losses);
        try std.testing.expect(eval.dx == null);
        try std.testing.expectError(error.InvalidShape, classifier.apply(a, &f, x, &labels, 1, null));
    }
}

test "Decider CUDA online BF16 attention matches masked SDPA on grouped heads and a partial key tile" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    const dim = 256;
    const n = 129;
    const heads = 4;
    const kv = 2;
    d.projection_math = .f32;
    d.enableOnlineAttention(dim, true);
    try std.testing.expect(!d.online_bf16_attention and !d.online_bf16_backward);
    d.projection_math = .bf16;
    d.enableOnlineAttention(64, true);
    try std.testing.expect(!d.online_bf16_attention and !d.online_bf16_backward);
    d.enableOnlineAttention(dim, true);
    try std.testing.expect(d.online_bf16_attention);

    var f = Frame{ .d = &d };
    defer f.deinit();
    const data = try a.alloc(f32, n * heads * dim);
    defer a.free(data);
    @memset(data, 0);
    for (0..n) |row| {
        for (0..heads) |h| {
            const x: f32 = @floatFromInt(h + 1);
            data[(row * heads + h) * dim] = if (row == n - 1) -x else x;
        }
    }
    const q = try upload(&f, data, n, heads * dim);
    const narrow = data[0 .. n * kv * dim];
    @memset(narrow, 0);
    for (0..kv) |h| {
        narrow[h * dim] = 1;
        narrow[((n - 1) * kv + h) * dim] = 19;
    }
    const k = try upload(&f, narrow, n, kv * dim);
    for (0..kv) |h| {
        narrow[h * dim] = 3;
        narrow[((n - 1) * kv + h) * dim] = if (h == 0) -1 else 3;
    }
    const v = try upload(&f, narrow, n, kv * dim);
    const p = Frame.Attention{ .n = n, .heads = heads, .kv = kv, .dim = dim, .rotary = 0, .theta = 10000, .height = 0, .width = 0, .pos = try positions(&f, &@as([n * 3]u32, @splat(0))) };
    // PyTorch efficient SDPA, all keys visible. A normalized F32 P×V
    // rounds the first head of the final row to 0.0196533203125 instead.
    const first = [_]f32{ -0.00064849853515625, -0.052978515625, 0.66796875, 1.4375 };
    const last = [_]f32{ 0.01953125, 0.02001953125, 0.0201416015625, 0.0184326171875 };
    for ([_]bool{ false, true }) |save| {
        const result = try f.selfAttention(p, q, k, v, save);
        try std.testing.expectEqual(save, result.tape != null);
        const out = try cb.toFloat32(result.output, a);
        defer a.free(out);
        for (0..n) |row| {
            for (0..heads) |h| {
                const start = (row * heads + h) * dim;
                try std.testing.expectEqual(if (row == n - 1) last[h] else first[h], out[start]);
                for (out[start + 1 .. start + dim]) |x| try std.testing.expectEqual(@as(f32, 0), x);
            }
        }
        if (!save) continue;

        // Torch efficient SDPA backward with repeat_interleave(2) on K/V.
        // Different cotangents per head expose rounding before the group sum.
        @memset(data, 0);
        for (0..n) |row| {
            for (0..heads) |h| {
                const g: f32 = @floatFromInt(h + 1);
                data[(row * heads + h) * dim] = if (row == n - 1) -2 * g else g;
            }
        }
        const grads = try f.selfAttentionGrad(p, result.tape.?, try upload(&f, data, n, heads * dim));
        const dq = [_][heads]f32{
            .{ -0.0281982421875, -0.171875, 1.796875, 3.53125 },
            .{ 0.0030364990234375, -0.00159454345703125, -0.011962890625, -0.010986328125 },
        };
        const dk = [_][kv]f32{ .{ 1.0078125, 2.359375 }, .{ 0.01214599609375, -1.046875 }, .{ -2.5625, 131 } };
        const dv = [_][kv]f32{ .{ 3.09375, 5.4375 }, .{ 2.765625, 4.3125 }, .{ 23.125, 326 } };
        for (grads, 0..) |grad, i| {
            const values = try cb.toFloat32(grad, a);
            defer a.free(values);
            const columns: usize = if (i == 0) heads else kv;
            for (0..n) |row| {
                const index: usize = if (row == 0) 0 else if (row == n - 1) 2 else 1;
                for (0..columns) |h| {
                    const start = (row * columns + h) * dim;
                    const expected = if (i == 0) dq[@intFromBool(row == n - 1)][h] else if (i == 1) dk[index][h] else dv[index][h];
                    try std.testing.expectEqual(expected, values[start]);
                    for (values[start + 1 .. start + dim]) |x| try std.testing.expectEqual(@as(f32, 0), x);
                }
            }
        }
    }
}

test "Decider CUDA BF16 attention replay spans a partial head batch inside a KV group" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    var f = Frame{ .d = &d };
    defer f.deinit();

    // Only three score matrices fit in a 64 MiB plane. The last two
    // query heads share K/V but replay in different batches. Constant
    // keys give uniform probabilities with a distinct LSE for each head.
    const n = 2049;
    const dim = 256;
    const heads = 4;
    const kv = 2;
    d.projection_math = .bf16;
    d.enableOnlineAttention(dim, true);
    const data = try a.alloc(f32, n * heads * dim);
    defer a.free(data);
    @memset(data, 0);
    for (0..n * heads) |i| data[i * dim] = @floatFromInt(i % heads + 1);
    const q = try upload(&f, data, n, heads * dim);
    const narrow = data[0 .. n * kv * dim];
    for (0..n * kv) |i| narrow[i * dim] = 1;
    const k = try upload(&f, narrow, n, kv * dim);
    @memset(narrow, 0);
    const v = try upload(&f, narrow, n, kv * dim);
    const p = Frame.Attention{ .n = n, .heads = heads, .kv = kv, .dim = dim, .rotary = 0, .theta = 10000, .height = 0, .width = 0, .pos = try positions(&f, &@as([n * 3]u32, @splat(0))) };
    const result = try f.selfAttention(p, q, k, v, true);
    const grads = try f.selfAttentionGrad(p, result.tape.?, q);
    const dv = try cb.toFloat32(grads[2], a);
    defer a.free(dv);
    // Each of 2049 rows contributes BF16(1/2049) = 1/2048
    // times the seed. Publication rounds back to the per-head seed.
    for (0..n) |row| {
        try std.testing.expectEqual(@as(f32, 3), dv[(row * kv) * dim]);
        try std.testing.expectEqual(@as(f32, 7), dv[(row * kv + 1) * dim]);
    }
}

test "Decider CUDA decoder accumulates BF16 mixer branches in autograd order" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();

    // Each row puts a unit contribution on a different side of a cancelling
    // pair. At the mantissa boundary adding 1 rounds back to the even value.
    // Autograd visits V,K,Q and A,B,Z,QKV. FP32 keeps the original order.
    for ([_]bool{ false, true, true }, [_]bool{ false, false, true }) |bf16, reverse| {
        d.projection_math = if (bf16) .bf16 else .f32;
        d.decoder_autograd_order = reverse;
        var f = Frame{ .d = &d };
        defer f.deinit();
        const large: f32 = if (bf16) 256 else 16777216;
        const first = try upload(&f, &.{ large, large }, 2, 1);
        const second = try upload(&f, &.{ 1, -large }, 2, 1);
        const third = try upload(&f, &.{ -large, -1 }, 2, 1);
        const weight = try upload(&f, &.{1}, 1, 1);
        const zero = try upload(&f, &.{ 0, 0 }, 2, 1);
        const expected: [2]f32 = if (reverse) .{ 1, 0 } else .{ 0, -1 };
        const full = try DecoderLayer.mixerInputGrad(&f, 2, 1, 3, .{ first, second, third }, @splat(weight), @splat(1));
        const recurrent = try DecoderLayer.mixerInputGrad(&f, 2, 1, 4, .{ first, second, zero, third }, @splat(weight), @splat(1));
        for ([_]CT{ full, recurrent }) |result| {
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(f32, &expected, actual);
        }
    }
}

test "Decider CUDA retained FP32 block survives forward cleanup and matches the replayed input gradient" {
    try built_architectures.skipUnless(.gpt);
    const Mixer = struct {
        frame: *Frame,
        forwards: usize = 0,

        pub fn applyMixer(self: *@This(), x: CT, dy: ?CT) !CT {
            if (dy == null) self.forwards += 1;
            return self.frame.scale(dy orelse x, 0.5);
        }
    };
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .f32;
    var f = Frame{ .d = &d };
    defer f.deinit();
    const w = Frame.BlockWeights{
        .input_norm = try testData(&f, 16, 1),
        .post_norm = try testData(&f, 16, 2),
        .gate = try testData(&f, 16 * 32, 3),
        .up = try testData(&f, 16 * 32, 4),
        .down = try testData(&f, 16 * 32, 5),
        .rows = 3,
        .hidden = 16,
        .intermediate = 32,
        .eps = 1e-6,
        .offset = 1,
    };
    const x = try f.reshape(try testData(&f, 3 * 16, 6), 3, 16);
    const dy = try f.reshape(try testData(&f, 3 * 16, 7), 3, 16);
    var mixer = Mixer{ .frame = &f };
    const expected = try cb.toFloat32(try f.gatedBlock(w, &mixer, x, dy, null), a);
    defer a.free(expected);
    try std.testing.expectEqual(1, mixer.forwards);
    var state = Frame.BlockState{ .owner = .{ .d = &d } };
    defer state.owner.deinit();
    {
        var forward = Frame{ .d = &d };
        defer forward.deinit();
        mixer.frame = &forward;
        _ = try forward.gatedBlock(w, &mixer, x, null, &state);
    }
    mixer.frame = &f;
    const actual = try cb.toFloat32(try f.gatedBlock(w, &mixer, x, dy, &state), a);
    defer a.free(actual);
    try std.testing.expectEqual(2, mixer.forwards);
    try std.testing.expectEqualSlices(f32, expected, actual);
}

test "Decider CUDA frozen vision prefixes respect the byte limit and outlive their request" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    const width = 128;
    for ([_]bool{ false, true }) |compact| {
        d.compact_training = compact;
        d.projection_math = if (compact) .bf16 else .f32;
        const bytes: usize = if (compact) width * 2 else width * 4;
        var cache = ActivationCache{ .owner = .{ .d = &d }, .compact = compact, .limit = bytes - 1 };
        defer cache.owner.deinit();
        var slot: ?CT = null;
        const expected = blk: {
            var producer = Frame{ .d = &d };
            defer producer.deinit();
            const x = try producer.publish(try testData(&producer, width, 9));
            try cache.storePrefix(&producer, &slot, x);
            try std.testing.expect(slot == null);
            try std.testing.expectEqual(0, cache.frozen_bytes);
            cache.limit = bytes;
            try cache.storePrefix(&producer, &slot, x);
            try std.testing.expectEqual(!compact, slot.? == x);
            try std.testing.expectEqual(bytes, cache.peak_bytes);
            try std.testing.expectEqual(bytes, cache.frozen_bytes);
            if (compact) try std.testing.expect(cuda.tensorFromCt(slot.?).dtype == .bf16);
            break :blk try cb.toFloat32(x, a);
        };
        defer a.free(expected);
        // A cache hit must neither reinsert the entry nor give the
        // request ownership of the cached allocation.
        for (0..2) |_| {
            var consumer = Frame{ .d = &d };
            defer consumer.deinit();
            const x = try consumer.expanded(slot.?, 1, width);
            try cache.storePrefix(&consumer, &slot, x);
            try std.testing.expectEqual(bytes, cache.frozen_bytes);
            const actual = try cb.toFloat32(x, a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(f32, expected, actual);
        }
    }
}

test "Decider CUDA packed residual checkpoint skips mixer replay without changing the block or its gradient" {
    try built_architectures.skipUnless(.gpt);
    const Mixer = struct {
        frame: *Frame,
        forwards: usize = 0,

        pub fn applyMixer(self: *@This(), x: CT, dy: ?CT) !CT {
            if (dy == null) self.forwards += 1;
            return self.frame.publish(try self.frame.scale(dy orelse x, 0.5));
        }
    };
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    d.bf16_decoder = true;
    var f = Frame{ .d = &d };
    defer f.deinit();
    const h = 128;
    const k = 256;
    const rows = 7;
    const w = Frame.BlockWeights{
        .input_norm = try testData(&f, h, 1),
        .post_norm = try testData(&f, h, 2),
        .gate = try f.own(try cuda.packSourceBf16(&cb, try testData(&f, h * k, 3))),
        .up = try f.own(try cuda.packSourceBf16(&cb, try testData(&f, h * k, 4))),
        .down = try f.own(try cuda.packSourceBf16(&cb, try testData(&f, h * k, 5))),
        .rows = rows,
        .hidden = h,
        .intermediate = k,
        .eps = 1e-6,
        .offset = 1,
    };
    const x = try f.reshape(try f.publish(try testData(&f, rows * h, 6)), rows, h);
    const dy = try f.reshape(try f.publish(try testData(&f, rows * h, 7)), rows, h);
    const packed_x = try f.own(try cuda.packSourceBf16(&cb, x));
    var mixer = Mixer{ .frame = &f };
    const output = try cb.toFloat32(try f.gatedBlock(w, &mixer, x, null, null), a);
    defer a.free(output);
    const dx = try cb.toFloat32(try f.gatedBlock(w, &mixer, x, dy, null), a);
    defer a.free(dx);
    d.compact_training = true;
    for ([_]CT{ x, packed_x }) |input| for ([_]bool{ false, true }) |residual_only| {
        var state = Frame.BlockState{ .owner = .{ .d = &d }, .residual_only = residual_only };
        defer state.owner.deinit();
        // Exercise full and partial groups with standalone and
        // bank-backed storage across forward-frame retirement.
        var bank = Frame.ResidualBank{};
        if (input == packed_x) {
            const group: usize = if (residual_only) 8 else 3;
            try bank.assign(&state, rows, h, group);
            try std.testing.expectEqual(group * 2 * rows * h, kernels.count(bank.buffer.?));
        }
        mixer.forwards = 0;
        {
            var forward = Frame{ .d = &d };
            defer forward.deinit();
            mixer.frame = &forward;
            const result = try forward.gatedBlock(w, &mixer, input, null, &state);
            try std.testing.expect(cuda.tensorFromCt(result).dtype == .bf16);
            const actual = try cb.toFloat32(try forward.expanded(result, rows, h), a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(f32, output, actual);
        }
        const expected: usize = if (residual_only) 1 else 3;
        try std.testing.expectEqual(expected + @intFromBool(input == packed_x), state.owner.owned.items.len);
        for (state.owner.owned.items) |v| try std.testing.expect(cuda.tensorFromCt(v).dtype == .bf16);
        mixer.frame = &f;
        const grad = try cb.toFloat32(try f.gatedBlock(w, &mixer, input, dy, &state), a);
        defer a.free(grad);
        try std.testing.expectEqual(1, mixer.forwards);
        try std.testing.expectEqualSlices(f32, dx, grad);
    };
}

test "Decider CUDA BF16 decoder reuses projection workspace across frame retirement" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    d.bf16_decoder = true;
    const k = 2560;
    const n = 32;
    const weights = try a.alloc(u16, n * k);
    defer a.free(weights);
    @memset(weights, 0);
    for (0..n) |i| weights[i * k + i] = 0x3f80;
    const w = (try cb.fromConstantBytes(std.mem.sliceAsBytes(weights), .bf16, &.{ n, k })).?;
    defer cb.free(w);
    var workspace: ?CT = null;
    for ([_]usize{ 217, 287 }) |rows| {
        var f = Frame{ .d = &d };
        defer f.deinit();
        const x = try a.alloc(f32, rows * k);
        defer a.free(x);
        for (x, 0..) |*v, i| v.* = 1 + @as(f32, @floatFromInt(i % 251)) / 256;
        const source = try upload(&f, x, rows, k);
        var group = Frame.ProjectionGroup{};
        const output = try group.linear(&f, source, w, rows, k, n);
        const packed_input = group.bf16_input.?;
        const y = try cb.toFloat32(output, a);
        defer a.free(y);
        for (y, 0..) |v, i| try std.testing.expectEqual(roundBf16(x[i / n * k + i % n]), v);
        // Reuse the physical [n,k] weights in the opposite orientation.
        // The adjoint must scatter the first n channels and zero the rest.
        const input_grad = try f.inputGrad(output, w, rows, k, n);
        const dx = try cb.toFloat32(input_grad, a);
        defer a.free(dx);
        for (dx, 0..) |v, i| {
            const expected = if (i % k < n) y[i / k * n + i % k] else 0;
            try std.testing.expectEqual(expected, v);
        }
        // The adjoint staged a different input. Sibling projections must
        // still see the original activation, even if the scratch was reused.
        const sibling = try group.linear(&f, source, w, rows, k, n);
        try std.testing.expect(packed_input == group.bf16_input.?);
        const second = try cb.toFloat32(sibling, a);
        defer a.free(second);
        try std.testing.expectEqualSlices(f32, y, second);
        try std.testing.expectError(error.InvalidTrainingGraph, group.linear(&f, input_grad, w, rows, k, n));
        try std.testing.expect(d.projection_workspace != null);
        if (workspace) |previous| try std.testing.expect(previous == d.projection_workspace.?);
        workspace = d.projection_workspace;
    }
}

test "Decider CUDA BF16 grouped delta retains state through two full chunks and a short tail" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    d.bf16_decoder = true;
    var f = Frame{ .d = &d };
    defer f.deinit();
    const fixture = struct {
        fn values(frame: *Frame, len: usize, stride: usize) !CT {
            const xs = try std.testing.allocator.alloc(f32, len);
            defer std.testing.allocator.free(xs);
            for (xs, 0..) |*x, i| x.* = (@as(f32, @floatFromInt((i * stride) % 251)) - 125) / 64;
            return upload(frame, xs, 1, len);
        }
    };
    const n = 131;
    const h = 4;
    const width = (2 * 2 + h) * 128;
    const p = Frame.Delta{
        .n = n,
        .kh = 2,
        .vh = h,
        .mixed = try fixture.values(&f, n * width, 17),
        .z = try fixture.values(&f, n * h * 128, 3),
        .a = try fixture.values(&f, n * h, 7),
        .b = try fixture.values(&f, n * h, 11),
        .conv = try fixture.values(&f, width * 4, 9),
        .log_a = try fixture.values(&f, h, 13),
        .bias = try fixture.values(&f, h, 23),
        .w = try fixture.values(&f, 128, 19),
        .eps = 1e-6,
    };
    const out = try cb.toFloat32((try f.delta(p, null)).output, a);
    defer a.free(out);
    // PyTorch chunk_gated_delta_rule with BF16 convolution and gated RMS.
    const expected = [_][h]f32{
        .{ 0.064453125, -0.02685546875, 0.2138671875, -0.08935546875 },
        .{ 0.478515625, -0.06640625, 0.2890625, -0.01904296875 },
        .{ 1.0, -0.119140625, 0.54296875, -0.115234375 },
        .{ -0.375, -0.208984375, -0.15234375, 3.140625 },
        .{ -0.359375, -0.298828125, 0.00051116943359375, -0.54296875 },
        .{ 0.431640625, -0.036865234375, 0.287109375, -0.404296875 },
    };
    for ([_]usize{ 0, 63, 64, 127, 128, 130 }, expected) |row, sample| {
        for (sample, 0..) |value, head| try std.testing.expectEqual(value, out[(row * h + head) * 128 + 11]);
    }

    // The reverse scan is tokenwise. Check the four autograd norms and
    // individual Q/K channels after folding the two copies of each head.
    const dy = try fixture.values(&f, n * h * 128, 29);
    const grads = (try f.delta(p, dy)).grad;
    for (grads, [_]f64{ 281.0368, 212.5807, 39.3777, 10.1641 }, 0..) |g, reference, i| {
        const values = try cb.toFloat32(g, a);
        defer a.free(values);
        var squared: f64 = 0;
        for (values) |v| squared += @as(f64, v) * v;
        try std.testing.expectApproxEqRel(reference, @sqrt(squared), 0.001);
        if (i == 0) {
            const boundary = [_]f32{ -0.0257568359375, 0.08837890625, 0.0033111572265625, 0.396484375 };
            // The third channel nearly cancels. Use absolute error for
            // this slice, bounded by half a BF16 step at its largest value.
            for (boundary, 0..) |value, head| try std.testing.expectApproxEqAbs(value, values[64 * width + head * 128 + 11], 1.0 / 1024.0);
        }
    }

    // Keep the tokenwise adjoint above as a separate oracle. Check the
    // complete input gradients, including convolution, L2, RMS and gates.
    d.compact_training = true;
    try std.testing.expect(d.tensor_delta);
    d.tensor_delta = false;
    try std.testing.expect(d.deltaLayout(n, h) == null);
    d.tensor_delta = true;
    if (d.deltaLayout(n, h) == null) return;
    var owner = Frame{ .d = &d };
    defer owner.deinit();
    var slot: ?CT = null;
    var taped = p;
    taped.tape = .{ .owner = &owner, .core = &slot };
    try std.testing.expectError(error.InvalidTrainingGraph, f.delta(taped, dy));
    const tiled = (try f.delta(taped, null)).output;
    try std.testing.expectError(error.InvalidTrainingGraph, f.delta(taped, null));
    const cached = (try f.delta(taped, dy)).grad;
    const recomputed = (try f.delta(p, dy)).grad;
    for ([_]CT{tiled} ++ cached, 0..) |value, i| {
        const actual = try cb.toFloat32(value, a);
        defer a.free(actual);
        const expected_values = if (i == 0) out else try cb.toFloat32(grads[i - 1], a);
        defer if (i != 0) a.free(expected_values);
        if (i != 0) {
            const replayed = try cb.toFloat32(recomputed[i - 1], a);
            defer a.free(replayed);
            try std.testing.expectEqualSlices(f32, actual, replayed);
        }
        var delta: f64 = 0;
        var norm: f64 = 0;
        for (actual, expected_values) |x, y| {
            delta += (@as(f64, x) - y) * (@as(f64, x) - y);
            norm += @as(f64, y) * y;
        }
        try std.testing.expectApproxEqAbs(@as(f64, 0), @sqrt(delta / norm), 0.025);
    }
}

test "Decider CUDA hybrid adjoints match directional differences for repeated heads and four causal taps" {
    try built_architectures.skipUnless(.gpt);
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(std.testing.allocator);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    var f = Frame{ .d = &d };
    defer f.deinit();
    const n = 6;
    const v = 3;
    const k = 1;
    const eps = 0.002;
    // Exercise the striped and chunked reverse passes with three values
    // per key, including a partial replay tile in the longer sequence.
    for ([_]usize{ n, 65 }) |tokens| {
        const w = (2 * k + v) * 128;
        const p = Frame.Delta{ .n = tokens, .kh = k, .vh = v, .mixed = try testData(&f, tokens * w, 1), .z = try testData(&f, tokens * v * 128, 2), .a = try testData(&f, tokens * v, 3), .b = try testData(&f, tokens * v, 4), .conv = try testData(&f, w * 4, 5), .log_a = try testData(&f, v, 6), .bias = try testData(&f, v, 7), .w = try testData(&f, 128, 8), .eps = 1e-6 };
        const dy = try testData(&f, tokens * v * 128, 9);
        const gradients = (try f.delta(p, dy)).grad;
        inline for (.{ "mixed", "z", "b", "a" }, 0..) |field, i| {
            const base = @field(p, field);
            const tangent = try testData(&f, kernels.count(base), 13 + i);
            var pair: [2]f64 = undefined;
            for ([_]f32{ eps, -eps }, 0..) |sign, j| {
                var probe = p;
                @field(probe, field) = try f.add(base, try f.scale(tangent, sign));
                pair[j] = try inner(&f, (try f.delta(probe, null)).output, dy);
            }
            const numeric = (pair[0] - pair[1]) / (2 * eps);
            const analytic = try inner(&f, gradients[i], tangent);
            try std.testing.expectApproxEqAbs(numeric, analytic, 0.001 + 0.003 * @abs(numeric));
        }
    }
    const pos = [_]u32{ 0, 1, 2, 3, 4, 5, 0, 1, 1, 2, 3, 4, 0, 1, 2, 1, 3, 4 };
    const att = Frame.Attention{ .n = n, .heads = v, .kv = k, .dim = 16, .rotary = 12, .theta = 10000, .height = 2, .width = 2, .pos = try positions(&f, &pos) };
    const inputs = [_]CT{ try testData(&f, n * v * 16, 21), try testData(&f, n * k * 16, 22), try testData(&f, n * k * 16, 23) };
    const seed = try testData(&f, n * v * 16, 24);
    const heads = try f.attention(att, inputs[0], inputs[1], inputs[2]);
    const grads = try f.attentionGrad(att, heads, seed);
    for (inputs, grads, 0..) |base, g, i| {
        const t = try testData(&f, kernels.count(base), 25 + i);
        var pair: [2]f64 = undefined;
        for ([_]f32{ eps, -eps }, 0..) |sign, j| {
            var probe = inputs;
            probe[i] = try f.add(base, try f.scale(t, sign));
            const h = try f.attention(att, probe[0], probe[1], probe[2]);
            pair[j] = try inner(&f, try f.attend(att, h), seed);
        }
        try std.testing.expectApproxEqAbs((pair[0] - pair[1]) / (2 * eps), try inner(&f, g, t), 0.001);
    }
}

test "Decider CUDA vision FP32 projections retain small activations and cotangents with narrow weights" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .f32;
    var f = Frame{ .d = &d };
    defer f.deinit();
    const x = try upload(&f, &.{ 1.0001220703125, -1, 2 }, 1, 3);
    const bias = try upload(&f, &.{ -2, 2 }, 1, 2);
    const tiny: f32 = 0x1p-28;
    const dy = try upload(&f, &.{ tiny, -2 * tiny }, 1, 2);
    for ([_]bool{ false, true }) |bf16| {
        const one: u16 = if (bf16) 0x3f80 else 0x3c00;
        const data = [_]u16{ one, one, one, one, 0, one | 0x8000 };
        const w = try f.own((try cb.fromConstantBytes(std.mem.asBytes(&data), if (bf16) .bf16 else .f16, &.{ 2, 3 })).?);
        const y = try cb.toFloat32(try f.project(x, w, bias, 1, 3, 2), a);
        defer a.free(y);
        try std.testing.expectEqualSlices(f32, &.{ 0x1p-13, 1 + 0x1p-13 }, y);
        const dx = try cb.toFloat32(try f.inputGrad(dy, w, 1, 3, 2), a);
        defer a.free(dx);
        try std.testing.expectEqualSlices(f32, &.{ -tiny, tiny, 3 * tiny }, dx);
    }
}

test "Decider CUDA BF16 patch convolution keeps temporal planes distinct and publishes before bias" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    var f = Frame{ .d = &d };
    defer f.deinit();
    const rows = 80;
    const depth = 3 * 2 * 16 * 16;
    const width = 1024;
    const input = try a.alloc(f32, rows * depth);
    defer a.free(input);
    const weight = try a.alloc(f32, width * depth);
    defer a.free(weight);
    @memset(input, 0);
    @memset(weight, 0);
    for (0..rows) |i| {
        input[i * depth] = 1;
        input[i * depth + 256] = 0x1p-8;
        input[i * depth + depth - 1] = @floatFromInt(i);
    }
    weight[0] = 1;
    weight[256] = 1;
    weight[weight.len - 1] = -1;
    const x = try upload(&f, input, rows, depth);
    const w = try upload(&f, weight, width, depth);
    const out = f.patchConv3d(x, w, rows, 3, 2, 16, width) catch |err| switch (err) {
        error.CudnnUnavailable => return error.SkipZigTest,
        else => return err,
    };
    const actual = try cb.toFloat32(out, a);
    defer a.free(actual);
    for (0..rows) |i| {
        try std.testing.expectEqual(@as(f32, 1), actual[i * width]);
        try std.testing.expectEqual(-@as(f32, @floatFromInt(i)), actual[(i + 1) * width - 1]);
    }
    try std.testing.expectError(error.InvalidShape, f.patchConv3d(x, w, rows, 3, 1, 16, width));
}

test "Decider CUDA BF16 vision forward agrees with attention replay for the adjoint" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    d.vision_sdpa = true;
    var f = Frame{ .d = &d };
    defer f.deinit();
    const p = Frame.Attention{ .n = 4, .heads = 16, .kv = 16, .dim = 64, .rotary = 64, .theta = 10000, .height = -1, .width = 0, .pos = try positions(&f, &.{ 0, 0, 1, 1, 0, 1, 0, 1 }) };
    var inputs: [3]CT = undefined;
    for (&inputs, 0..) |*v, i| v.* = try f.reshape(try f.publish(try testData(&f, 4 * 1024, 7 + i)), 4, 1024);
    const q, const k, const v = inputs;
    const forward = try cb.toFloat32(try f.visionForward(p, q, k, v), a);
    defer a.free(forward);
    const replay = try cb.toFloat32(try f.attend(p, try f.attention(p, q, k, v)), a);
    defer a.free(replay);
    try std.testing.expectEqualSlices(f32, replay, forward);
    d.bf16_vision = true;
    for ([_]usize{ 64, 72 }) |dim| {
        var axial = p;
        axial.dim = dim;
        axial.rotary = dim;
        const width = p.heads * dim;
        for (&inputs, 0..) |*value, i| value.* = try f.reshape(try f.publish(try testData(&f, p.n * width, 17 + i)), p.n, width);
        const direct = try cb.toFloat32(try f.visionForward(axial, inputs[0], inputs[1], inputs[2]), a);
        defer a.free(direct);
        const saved = try f.selfAttention(axial, inputs[0], inputs[1], inputs[2], true);
        const tape = saved.tape.?;
        try std.testing.expect(tape == .online);
        defer tape.release(&f);
        const restored = try cb.toFloat32(saved.output, a);
        defer a.free(restored);
        try std.testing.expectEqualSlices(f32, direct, restored);
        const grads = try f.selfAttentionGrad(axial, tape, inputs[0]);
        for (grads) |grad| {
            const values = try cb.toFloat32(grad, a);
            defer a.free(values);
            try std.testing.expectEqual(p.n * width, values.len);
            for (values) |val| try std.testing.expect(std.math.isFinite(val));
        }
    }
}

test "Decider CUDA BF16 attention replay preserves a short K16 tail after cancellation" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    d.bf16_vision = true;
    d.vision_sdpa = true;
    var f = Frame{ .d = &d };
    defer f.deinit();

    const n = 320;
    const heads = 16;
    const dim = 72;
    const width = heads * dim;
    const axes: [2 * n]u32 = @splat(0);
    const p = Frame.Attention{ .n = n, .heads = heads, .kv = heads, .dim = dim, .rotary = dim, .theta = 10000, .height = -1, .width = 0, .pos = try positions(&f, &axes) };
    const data = try a.alloc(f32, n * width);
    defer a.free(data);
    @memset(data, 0);
    const v = try upload(&f, data, n, width);
    for (0..heads) |h| {
        data[h * dim] = 1;
        data[h * dim + 56] = 1;
        data[h * dim + 71] = 1;
    }
    const q = try upload(&f, data, n, width);
    for (0..heads) |h| {
        data[h * dim] = 0x1p26;
        data[h * dim + 56] = -0x1p26;
        data[h * dim + 71] = 0.125;
    }
    const k = try upload(&f, data, n, width);
    const attention = try f.selfAttention(p, q, k, v, true);
    // PyTorch Flash SDPA with a unit seed in the first row exposes P
    // through dV. Accumulating the tail first loses the entire 0.125.
    @memset(data, 0);
    for (0..heads) |h| data[h * dim] = 1;
    const grads = try f.selfAttentionGrad(p, attention.tape.?, try upload(&f, data, n, width));
    const dv = try cb.toFloat32(grads[2], a);
    defer a.free(dv);
    for (0..n) |row| {
        const prob: f32 = if (row == 0) 0.003173828125 else 0.0031280517578125;
        for (0..heads) |h| try std.testing.expectEqual(prob, dv[row * width + h * dim]);
    }
}

test "Decider CUDA vision BF16 affine LayerNorm matches publisher rounding in both directions" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;

    d.compute.decider.vision_byte_welford = true;
    // PyTorch CUDA BF16 layer_norm and autograd at the two tower widths.
    // These rows straddle rounding boundaries for the centered sum reduction.
    const Case = struct { width: usize, row: usize, col: usize, backward: bool, expected: f32 };
    for ([_]Case{
        .{ .width = 1024, .row = 9, .col = 118, .backward = false, .expected = -0.00009202957153320312 },
        .{ .width = 1024, .row = 85, .col = 259, .backward = true, .expected = 0.007232666015625 },
        .{ .width = 1152, .row = 12, .col = 1076, .backward = false, .expected = -0.00003719329833984375 },
        .{ .width = 1152, .row = 309, .col = 200, .backward = true, .expected = 1.65625 },
    }) |case| {
        var f = Frame{ .d = &d };
        defer f.deinit();
        const width = case.width;
        var x: [1152]f32 = undefined;
        var w: [1152]f32 = undefined;
        var b: [1152]f32 = undefined;
        var dy: [1152]f32 = undefined;
        for (0..width) |i| {
            x[i] = (@as(f32, @floatFromInt((i * 17 + case.row * 13) % 251)) - 125) / 64;
            w[i] = @as(f32, @floatFromInt((i * 3) % 43 + 8)) / 32;
            b[i] = (@as(f32, @floatFromInt((i * 7) % 23)) - 11) / 128;
            dy[i] = (@as(f32, @floatFromInt((i * 11 + case.row * 19) % 119)) - 59) / 32;
        }
        const result = try f.norm(
            try upload(&f, x[0..width], 1, width),
            try upload(&f, w[0..width], 1, width),
            try upload(&f, b[0..width], 1, width),
            if (case.backward) try upload(&f, dy[0..width], 1, width) else null,
            width,
            1e-6,
            0,
        );
        const values = try cb.toFloat32(result, a);
        defer a.free(values);
        try std.testing.expectEqual(case.expected, values[case.col]);
    }
}

test "Decider CUDA BF16 vector RMS preserves separate column sums before warp reduction" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    d.projection_math = .bf16;
    d.bf16_decoder = true;
    var f = Frame{ .d = &d };
    defer f.deinit();
    // PyTorch BF16 fixtures with a large feature every 97 columns.
    // Both the forward and the adjoint straddle a rounding midpoint.
    const width = 2560;
    var x: [width]f32 = undefined;
    var w: [width]f32 = undefined;
    var dy: [width]f32 = undefined;
    for ([_]usize{ 73, 55 }) |row| {
        for (0..width) |i| {
            const index = row * width + i;
            x[i] = (@as(f32, @floatFromInt((index * 17) % 251)) - 125) / 64;
            if (i % 97 == 0) x[i] *= 512;
            w[i] = @as(f32, @floatFromInt((i * 3) % 43 + 8)) / 32;
            dy[i] = (@as(f32, @floatFromInt((index * 11) % 379)) - 189) / 64;
        }
        const backward = row == 55;
        const result = try f.norm(try upload(&f, &x, 1, width), try upload(&f, &w, 1, width), null, if (backward) try upload(&f, &dy, 1, width) else null, width, 1e-6, 1);
        const values = try cb.toFloat32(result, a);
        defer a.free(values);
        if (backward) {
            try std.testing.expectEqual(@as(f32, -0.01519775390625), values[650]);
        } else {
            try std.testing.expectEqual(@as(f32, -0.047119140625), values[1949]);
        }
    }
}

test "Decider CUDA vision BF16 rounds once per request across images" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    try d.compute.enableResidentTrainingMath();
    d.projection_math = .bf16;
    var f = Frame{ .d = &d };
    defer f.deinit();
    var adapter = Adapter{ .name = "test", .input = 1, .output = 1, .rank = 1, .scale = 1 };
    defer adapter.clear(&cb);
    const one = try upload(&f, &.{1}, 1, 1);
    // The CUDA BF16 backward rounds 1-sigmoid and the first product.
    // A widened derivative would produce 0.01324462890625 instead.
    const grad, _ = try f.activate(.sigmoid, try upload(&f, &.{-4}, 1, 1), one, try upload(&f, &.{0.75}, 1, 1));
    const result = try cb.toFloat32(grad, a);
    defer a.free(result);
    try std.testing.expectEqualSlices(f32, &.{0.01318359375}, result);
    // Half a BF16 ulp at one. Across requests ties round to even. Within
    // one request cancellation must precede rounding the weight adjoint.
    const tiny: f32 = 0x1p-8;
    for ([_]bool{ true, false }) |split| {
        for ([_]f32{ 1, tiny, -1 }) |v| {
            try adapter.accumulate(&f, one, try upload(&f, &.{v}, 1, 1), 1);
            if (split) try adapter.finishRequest(&f);
        }
        if (!split) try adapter.finishRequest(&f);
        const got = try cb.toFloat32(adapter.dense.?, a);
        defer a.free(got);
        try std.testing.expectEqualSlices(f32, &.{if (split) 0 else tiny}, got);
        adapter.clear(&cb);
    }
}

test "Decider CUDA vision factor gradients cross the resident optimizer boundary" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    try d.compute.enableResidentTrainingMath();
    var f = Frame{ .d = &d };
    defer f.deinit();
    const cfg = train.Config{ .model_dir = "base", .output_dir = "out", .train_file = "train", .eval_file = "eval", .method = .lora, .target = .vision, .rank = 2, .alpha = 4, .learning_rate = 0.001 };
    var adapters = [_]Adapter{.{ .name = "model.visual.merger.linear_fc2.weight", .input = 8, .output = 4, .rank = cfg.rank, .scale = 2 }};
    var t = try initTrainer(a, &cb, &adapters, cfg);
    defer t.deinit();
    const slots = t.owner.regular_params.items;
    const left = slots[0].device.?.weight;
    const right = slots[1].device.?.weight;
    const step = try f.reshape(try testData(&f, 32, 17), 4, 8);
    const expected_a = try f.factorGradient(try f.dot(right, step, 2, 4, 8, true, false), 2);
    const expected_b = try f.factorGradient(try f.dot(step, left, 4, 8, 2, false, true), 2);
    adapters[0].left = left;
    adapters[0].right = right;
    const da, const db = try f.factorGradients(adapters[0].factors(), step);
    for ([_]CT{ da, db }, [_]CT{ expected_a, expected_b }) |actual, expected| {
        const x = try cb.toFloat32(actual, a);
        defer a.free(x);
        const y = try cb.toFloat32(expected, a);
        defer a.free(y);
        try std.testing.expectEqualSlices(f32, y, x);
    }
    const result = try t.submitResident(t.identity(), 0.5, &.{
        .{ .name = slots[0].name, .value = .{ .tensor = da } },
        .{ .name = slots[1].name, .value = .{ .tensor = db } },
    }, null);
    try std.testing.expect(result.optimizer_stepped);
    try t.ensureHostState(null);
    for (t.owner.regular_params.items[1].weights) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.001), @abs(value), 1e-6);
}

test "Decider CUDA vision shared block matches directional derivatives for inputs and both adapter weights" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    try d.compute.enableResidentTrainingMath();
    for ([_]Frame.Activation{ .gelu_tanh, .gelu }) |op| {
        var f = Frame{ .d = &d };
        defer f.deinit();
        var expand = Adapter{ .name = "expand", .input = 8, .output = 16, .rank = 2, .scale = 1 };
        var project = Adapter{ .name = "project", .input = 16, .output = 4, .rank = 2, .scale = 1 };
        defer expand.clear(&cb);
        defer project.clear(&cb);
        const block = DenseBlock{
            .frame = &f,
            .op = op,
            .expand = .{
                .weight = try f.reshape(try testData(&f, 16 * 8, 1), 16, 8),
                .bias = try testData(&f, 16, 2),
                .adapter = &expand,
                .rows = 3,
                .input = 8,
                .output = 16,
            },
            .project = .{
                .weight = try f.reshape(try testData(&f, 4 * 16, 3), 4, 16),
                .bias = try testData(&f, 4, 4),
                .adapter = &project,
                .rows = 3,
                .input = 16,
                .output = 4,
            },
        };
        const x = try f.reshape(try testData(&f, 24, 5), 3, 8);
        const dy = try f.reshape(try testData(&f, 12, 6), 3, 4);
        const dx = try graph.FeedForward.run(.backward, block, x, dy);
        // Perturb the effective weights directly. This isolates dW before
        // the separate conversion to low-rank factor gradients.
        for ([_]CT{ dx, expand.dense.?, project.dense.? }, 0..) |grad, i| {
            const rows = [_]usize{ 3, 16, 4 };
            const cols = [_]usize{ 8, 8, 16 };
            const tangent = try f.reshape(try testData(&f, kernels.count(grad), 7 + i), rows[i], cols[i]);
            const eps = 0.002;
            var pair: [2]f64 = undefined;
            for ([_]f32{ eps, -eps }, 0..) |sign, side| {
                var trial = block;
                var input = x;
                const slot = switch (i) {
                    0 => &input,
                    1 => &trial.expand.weight,
                    else => &trial.project.weight,
                };
                slot.* = try f.add(slot.*, try f.scale(tangent, sign));
                pair[side] = try inner(&f, try graph.FeedForward.run(.forward, trial, input, {}), dy);
            }
            const numeric = (pair[0] - pair[1]) / (2 * eps);
            try std.testing.expectApproxEqAbs(numeric, try inner(&f, grad, tangent), 0.001 + 0.003 * @abs(numeric));
        }
    }
}

test "Decider CUDA BF16 serving applies readout weight and logit rounding without mutating the head" {
    try built_architectures.skipUnless(.gpt);
    const h = 17;
    var weights: [h * decider.max_options]f32 = @splat(0);
    weights[0] = 1.003;
    weights[h - 1] = 0.002;
    weights[h] = 1.004;
    const head = decider.Head{ .allocator = std.testing.allocator, .config = undefined, .hidden_size = h, .readout = &weights };
    const x: [h]f32 = @splat(1);
    var scores: [decider.max_options]f32 = undefined;
    try head.applyBf16(&x, 1, &scores);
    try std.testing.expectEqual(@as(f32, 1), scores[0]);
    try std.testing.expectEqual(@as(f32, 1.0078125), scores[1]);
    try head.apply(&x, 1, &scores);
    try std.testing.expectEqual(@as(f32, 1.003) + @as(f32, 0.002), scores[0]);
    try std.testing.expectEqual(@as(f32, 1.004), scores[1]);
}

test "Decider CUDA BF16 serving keeps marker indices local to unpadded requests" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const Tensor = @import("../backends/tensor.zig").Tensor;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    try std.testing.expect(!decoder.multimodalBf16(&cb));
    device.backend.decider.multimodal_bf16 = true;
    try std.testing.expect(decoder.multimodalBf16(&cb));
    // A zero-block graph isolates request packing, gathering and final RMS.
    // Each vocabulary item encodes its index in the sign of two channels.
    const h = 128;
    const c = Model{ .family = .qwen3_5, .hidden_size = h, .num_hidden_layers = 0, .num_attention_heads = 1, .norm_eps = 1e-6 };
    var table: [4 * h]f32 = @splat(1);
    for (0..4) |token| {
        if (token & 1 != 0) table[token * h] = -1;
        if (token & 2 != 0) table[token * h + 1] = -1;
    }
    var embedding = try Tensor.initFloat32(a, "model.embed_tokens.weight", &.{ 4, h }, &table);
    defer embedding.deinit();
    try device.backend.insertWeightFromTensor(try a.dupe(u8, embedding.name), &embedding);
    var norm = try Tensor.initFloat32(a, "model.norm.weight", &.{h}, &@as([h]f32, @splat(1)));
    defer norm.deinit();
    try device.backend.insertWeightFromTensor(try a.dupe(u8, norm.name), &norm);
    var batch = shared.ImageBatch{
        .ids = &.{ 0, 1, 2, 3, 0 },
        .lengths = &.{ 3, 2 },
        .markers = &.{ 1, 2, 0, 1 },
        .modes = &@as([5]u8, @splat(plan.text_modality)),
        .grids = &.{},
        .geometry = &.{},
        .images = &.{},
        .project = false,
    };
    const rows = try shared.featureRows(&cb, a, c, batch);
    defer a.free(rows);
    for ([_]usize{ 1, 2, 3, 0 }, 0..) |token, i| try std.testing.expectEqualSlices(f32, table[token * h ..][0..h], rows[i * h ..][0..h]);
    var weights: [decider.max_options * h]f32 = @splat(0);
    weights[0] = 1.003;
    weights[h + 1] = 1.004;
    var head = try Tensor.initFloat32(a, decider.readout_weight, &.{ decider.max_options, h }, &weights);
    defer head.deinit();
    try device.backend.insertWeightFromTensor(try a.dupe(u8, decider.readout_weight), &head);
    batch.project = true;
    const logits = try shared.featureRows(&cb, a, c, batch);
    defer a.free(logits);
    for (0..4) |i| {
        try std.testing.expectEqual(rows[i * h], logits[i * decider.max_options]);
        try std.testing.expectEqual(rows[i * h + 1] * 1.0078125, logits[i * decider.max_options + 1]);
    }
}
