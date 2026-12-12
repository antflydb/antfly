// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const architecture = @import("../architectures/diffusion_gemma.zig");
const model_manifest = @import("../models/manifest.zig");
const stores = @import("../models/tensor_store.zig");
const Catalog = @import("../gguf/tensor_catalog.zig").Catalog;
const block = @import("../pipelines/block_diffusion.zig");
const media = @import("../pipelines/diffusion_media.zig");
const PromptEncoding = media.PromptEncoding;
const projector = @import("../architectures/gemma4_projector.zig");
const multimodal = @import("../architectures/gemma4_multimodal.zig");
const tokenizer_loader = @import("../models/tokenizer_loader.zig");
const PublishedArtifacts = @import("../registry/published_artifacts.zig").PublishedArtifacts;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const BackendContext = @import("../backends/compute_context.zig").BackendContext;
const ops = @import("../ops/ops.zig");
const optimizer = @import("seeded_gradient_trainer.zig");
const Staging = @import("embedding_gemma2_fs.zig").OwnedStagingDir;
const A = std.mem.Allocator;
const parameter_name = "output_norm.weight";

pub const Config = struct {
    model_path: []const u8,
    projector_path: ?[]const u8 = null,
    train_file: []const u8,
    eval_file: []const u8,
    output_dir: []const u8,
    epochs: u32 = 1,
    learning_rate: f32 = 0.001,
    seed: u64 = 17,
};

const Example = struct { prompt: []const i64, response: []const i64, images: []const []const u8 };

const Text = struct {
    prompt: []const u8,
    response: []const u8,
    image_path: ?[]const u8 = null,
    image_paths: []const []const u8 = &.{},

    fn resolveImages(self: Text, arena: A, dataset_path: []const u8) ![]const []const u8 {
        if (self.image_path != null and self.image_paths.len != 0) return error.InvalidImageBatch;
        const paths = if (self.image_path) |path| &[_][]const u8{path} else self.image_paths;
        if (paths.len > 8) return error.InvalidImageBatch;
        const markers = std.mem.count(u8, self.prompt, "<|image|>") + std.mem.count(u8, self.prompt, "<start_of_image>");
        if (markers != paths.len) return error.ImagePlaceholderCountMismatch;
        const resolved = try arena.alloc([]const u8, paths.len);
        for (resolved, paths) |*out, path| {
            if (path.len == 0) return error.InvalidTrainingConversation;
            out.* = try @import("gemma_multimodal_data.zig").resolveImagePath(arena, std.fs.path.dirname(dataset_path) orelse ".", path);
        }
        return resolved;
    }
};

const ImageConditioning = struct {
    source: *projector.ProjectorStore,
    start_id: i64,
    soft_id: i64,
    end_id: i64,

    fn init(a: A, path: []const u8, tok: Tokenizer) !ImageConditioning {
        const source = try projector.ProjectorStore.openDiffusion(a, path);
        errdefer source.close();
        source.gguf.tensorStore().preserveFileCacheOnDeinit();
        return .{
            .source = source,
            .start_id = try multimodal.singleTokenId(a, tok, "<|image>"),
            .soft_id = try multimodal.singleTokenId(a, tok, "<|image|>"),
            .end_id = try multimodal.singleTokenId(a, tok, "<image|>"),
        };
    }

    fn expand(self: ImageConditioning, a: A, io: std.Io, prompt: []const u8, paths: []const []const u8) ![]u8 {
        var counts: [8]usize = undefined;
        for (paths, counts[0..paths.len]) |path, *count| {
            const bytes = try readImage(a, io, path);
            defer a.free(bytes);
            count.* = (try media.imagePlan(self.source, bytes, .cuda)).tokens;
        }
        return multimodal.expandPromptText(a, prompt, counts[0..paths.len], &.{});
    }

    fn encode(self: ImageConditioning, a: A, io: std.Io, cb: *const ops.ComputeBackend, model: architecture.TextModel, cache: []architecture.EncoderLayerCache, example: Example) !void {
        var images: std.ArrayList([]const u8) = .empty;
        defer {
            for (images.items) |bytes| a.free(bytes);
            images.deinit(a);
        }
        try images.ensureTotalCapacity(a, example.images.len);
        for (example.images) |path| images.appendAssumeCapacity(try readImage(a, io, path));
        var projected = try projector.encodeProjectedImagesWithResample(cb, a, self.source, images.items, .torchvision_bicubic);
        defer projected.deinit();
        try model.encodePrompt(cb, example.prompt, cache, null, .{
            .start_id = self.start_id,
            .soft_id = self.soft_id,
            .end_id = self.end_id,
            .rows = projected.promptRows(),
        });
    }

    fn readImage(a: A, io: std.Io, path: []const u8) ![]u8 {
        return std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(64 << 20));
    }
};

fn dataset(a: A, scratch: A, io: std.Io, path: []const u8, tok: Tokenizer, encoding: PromptEncoding, vocab: u32, vision: ?ImageConditioning) ![]Example {
    const data = try std.Io.Dir.cwd().readFileAlloc(io, path, scratch, .limited(64 * 1024 * 1024));
    defer scratch.free(data);
    var rows: std.ArrayList(Example) = .empty;
    var lines = std.mem.tokenizeAny(u8, data, "\r\n");
    while (lines.next()) |line| {
        const record = try std.json.parseFromSlice(Text, scratch, line, .{});
        defer record.deinit();
        if (record.value.prompt.len == 0 or record.value.response.len == 0) return error.InvalidTrainingConversation;
        const images = try record.value.resolveImages(a, path);
        const expanded = if (images.len > 0) try (vision orelse return error.MissingProjector).expand(scratch, io, record.value.prompt, images) else null;
        defer if (expanded) |owned| scratch.free(owned);
        const prompt = try encoding.tokens(scratch, tok, expanded orelse record.value.prompt);
        defer scratch.free(prompt);
        const raw = PromptEncoding{ .limit = encoding.limit, .add_bos = false, .bos = "" };
        const response = try raw.tokens(scratch, tok, record.value.response);
        defer scratch.free(response);
        if (prompt.len == 0 or response.len == 0) return error.InvalidTrainingConversation;
        if (prompt.len + std.mem.alignForward(usize, response.len, block.canvas_length) > encoding.limit) return error.PromptTooLong;
        for ([_][]const i64{ prompt, response }) |ids| for (ids) |id| {
            if (id < 0 or id >= vocab) return error.InvalidTokenId;
        };
        try rows.append(a, .{ .prompt = try a.dupe(i64, prompt), .response = try a.dupe(i64, response), .images = images });
    }
    if (rows.items.len == 0) return error.EmptyTrainingDataset;
    return rows.toOwnedSlice(a);
}

const Canvas = struct {
    ids: [block.canvas_length]i64,
    positions: [block.canvas_length]i64,
    targets: [block.canvas_length]i64,
    count: usize,

    fn corrupt(random: std.Random, clean: []const i64, vocab: u32) Canvas {
        std.debug.assert(clean.len > 0 and clean.len <= block.canvas_length);
        var result: Canvas = undefined;
        result.count = 1 + random.uintLessThan(usize, clean.len);
        @memcpy(result.ids[0..clean.len], clean);
        for (result.ids[clean.len..]) |*id| id.* = random.uintLessThan(u32, vocab);
        for (0..clean.len) |i| result.positions[i] = @intCast(i);
        random.shuffle(i64, result.positions[0..clean.len]);
        for (result.positions[0..result.count], result.targets[0..result.count]) |pos, *target| {
            const i: usize = @intCast(pos);
            target.* = clean[i];
            result.ids[i] = random.uintLessThan(u32, vocab);
        }
        return result;
    }
};

// Replace capped logits with dNLL/d(pre-cap logit). The caller accumulates
// sums across chunks and mean-reduces once over all supervised canvas rows.
fn lossAndGradient(scores: []f32, target: usize, cap: f32) !f64 {
    const max = std.mem.max(f32, scores);
    var z: f64 = 0;
    for (scores) |v| z += @exp(@as(f64, v) - max);
    const loss = (@as(f64, max) - scores[target]) + @log(z);
    if (!std.math.isFinite(loss)) return error.NonFiniteTrainingLoss;
    for (scores, 0..) |*v, i| {
        const p = @exp(@as(f64, v.*) - max) / z;
        const t = v.* / cap;
        v.* = @floatCast((p - @as(f64, @floatFromInt(@intFromBool(i == target)))) * (1 - t * t));
    }
    return loss;
}

const Metrics = struct {
    nll_sum: f64 = 0,
    image_examples: usize = 0,
    tokens: usize = 0,

    fn mean(self: Metrics) f64 {
        return self.nll_sum / @as(f64, @floatFromInt(self.tokens));
    }
};

fn scoreCanvas(a: A, cb: *const ops.ComputeBackend, model: architecture.TextModel, cache: []architecture.EncoderLayerCache, canvas: *const Canvas, trainer: *optimizer.Trainer, training: bool) !f64 {
    const hidden = try model.refinementHidden(cb, &canvas.ids, cache, null, null, null);
    defer cb.free(hidden);
    const width = model.cfg.hidden_size;
    const vocab = model.cfg.vocab_size;
    const norm = trainer.owner.regular_params.items[0].device.?.weight;
    var total: f64 = 0;
    var gradient: ?ops.CT = null;
    defer if (gradient) |g| cb.free(g);
    var first: usize = 0;
    while (first < canvas.count) {
        // Bound host and device logit storage independently of response length.
        const end = @min(first + 8, canvas.count);
        const n = end - first;
        const rows = try cb.embeddingLookup(hidden, canvas.positions[first..end], n, width);
        defer cb.free(rows);
        const logits = try model.outputLogits(cb, rows, norm, n);
        defer cb.free(logits);
        const values = try cb.toFloat32(logits, a);
        defer a.free(values);
        for (canvas.targets[first..end], 0..) |target, i| {
            total += try lossAndGradient(values[i * vocab ..][0..vocab], @intCast(target), model.cfg.final_logit_softcapping);
        }
        if (training) {
            const seed = try cb.fromFloat32Shape(values, &.{ @intCast(n), @intCast(vocab) });
            defer cb.free(seed);
            // Straight-through derivative for the decoder's BF16 publications.
            const hgrad = try cb.primDotGeneral(seed, model.embedding, &.{ @intCast(n), vocab }, &.{ vocab, width }, &.{1}, &.{0}, &.{}, &.{});
            defer cb.free(hgrad);
            const bare = (try architecture.arithmetic.rmsNormBare(cb, rows, width, model.cfg.norm_eps)) orelse return error.UnsupportedBackendOp;
            defer cb.free(bare);
            const product = try cb.multiply(bare, hgrad);
            defer cb.free(product);
            const sum = try cb.primReduceSum(product, &.{0}, &.{ @intCast(n), width });
            if (gradient) |old| {
                defer cb.free(sum);
                const combined = try cb.add(old, sum);
                cb.free(old);
                gradient = combined;
            } else gradient = sum;
        }
        first = end;
    }
    if (gradient) |g| {
        const scale: f32 = 1 / @as(f32, @floatFromInt(canvas.count));
        const scaled = (try cb.multiplyScalar(g, scale)) orelse return error.UnsupportedBackendOp;
        defer cb.free(scaled);
        // The optimizer requires a tensor owned by the resident training
        // backend. Copy the reduced vector directly into a private slot.
        const flat = try cb.snapshotTensorShape(norm, &.{@intCast(width)});
        defer cb.free(flat);
        if (!try cb.copyRows2D(a, flat, 0, scaled, 0, 1, width)) return error.UnsupportedBackendOp;
        _ = try trainer.submitResident(trainer.identity(), @floatCast(total / @as(f64, @floatFromInt(canvas.count))), &.{.{ .name = parameter_name, .value = .{ .tensor = flat } }}, null);
    }
    return total;
}

fn pass(a: A, io: std.Io, vision: ?ImageConditioning, cb: *const ops.ComputeBackend, model: architecture.TextModel, examples: []const Example, random: std.Random, trainer: *optimizer.Trainer, training: bool) !Metrics {
    var metrics: Metrics = .{};
    const cache = try a.alloc(architecture.EncoderLayerCache, model.layers.len);
    defer a.free(cache);
    for (examples) |example| {
        @memset(cache, .{});
        defer for (cache) |*entry| entry.deinit(cb);
        if (example.images.len > 0) {
            try (vision orelse return error.MissingProjector).encode(a, io, cb, model, cache, example);
            metrics.image_examples += 1;
        } else try model.encode(cb, example.prompt, cache, null);
        var start: usize = 0;
        while (start < example.response.len) {
            const end = @min(start + block.canvas_length, example.response.len);
            const clean = example.response[start..end];
            const canvas = Canvas.corrupt(random, clean, model.cfg.vocab_size);
            metrics.nll_sum += try scoreCanvas(a, cb, model, cache, &canvas, trainer, training);
            metrics.tokens += canvas.count;
            // A later canvas conditions only on preceding clean response blocks.
            if (end < example.response.len) try model.encode(cb, clean, cache, null);
            start = end;
        }
    }
    return metrics;
}

fn exportModel(a: A, io: std.Io, dir: std.Io.Dir, base: []const u8, offset: usize, weights: []const f32) !void {
    const end = try std.math.add(usize, offset, weights.len * @sizeOf(f32));
    if (end > base.len) return error.InvalidCheckpoint;
    const output = try dir.createFile(io, "model.gguf", .{ .exclusive = true });
    defer output.close(io);
    try output.writePositionalAll(io, base[0..offset], 0);
    const bytes = try a.alloc(u8, end - offset);
    defer a.free(bytes);
    for (weights, 0..) |value, i| std.mem.writeInt(u32, bytes[i * 4 ..][0..4], @bitCast(value), .little);
    try output.writePositionalAll(io, bytes, offset);
    try output.writePositionalAll(io, base[end..], end);
}

fn copyTokenizerSidecar(io: std.Io, dir: std.Io.Dir, artifacts: *PublishedArtifacts, name: []const u8, path: []const u8) !void {
    const bytes = try artifacts.readPath(path, std.math.maxInt(usize));
    defer artifacts.allocator.free(bytes);
    try dir.writeFile(io, .{ .sub_path = name, .data = bytes });
}

fn exportTokenizer(io: std.Io, dir: std.Io.Dir, manifest: *const model_manifest.ModelManifest, sentencepiece: bool, artifacts: *PublishedArtifacts) !void {
    if (manifest.chat_template) |template| try dir.writeFile(io, .{ .sub_path = "chat_template.jinja", .data = template });
    inline for (.{ "vocab.txt", "tokenizer_config.json", "special_tokens_map.json" }, .{
        manifest.vocab_txt_path, manifest.tokenizer_config_path, manifest.special_tokens_map_path,
    }) |name, source| {
        if (source) |path| try copyTokenizerSidecar(io, dir, artifacts, name, path);
    }
    if (sentencepiece) {
        inline for (.{ "tokenizer.model", "added_tokens.json", "tokenizer.json" }) |name| {
            if (try artifacts.resolve(name)) |path| {
                defer artifacts.allocator.free(path);
                try copyTokenizerSidecar(io, dir, artifacts, name, path);
            }
        }
    } else if (manifest.tokenizer_json_path) |path| {
        try copyTokenizerSidecar(io, dir, artifacts, "tokenizer.json", path);
    }
}

pub fn run(a: A, io: std.Io, cfg: Config) !void {
    if (cfg.output_dir.len == 0 or cfg.epochs == 0 or !std.math.isFinite(cfg.learning_rate) or cfg.learning_rate <= 0) return error.InvalidTrainingJob;
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    const cwd = std.Io.Dir.cwd();
    const destination = try std.fs.path.resolve(a, &.{cfg.output_dir});
    defer a.free(destination);
    if (cwd.access(io, destination, .{})) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;
    var artifacts = try PublishedArtifacts.init(a, io, cfg.model_path, null);
    defer artifacts.deinit();
    var manifest = try model_manifest.loadFromDir(a, cfg.model_path);
    defer manifest.deinit();
    const path = manifest.gguf_path orelse return error.InvalidCheckpoint;
    try artifacts.verifyPath(path);
    const gguf = try stores.GgufStore.initAbsolute(a, path);
    const store = gguf.tensorStore();
    defer store.deinit();
    store.preserveFileCacheOnDeinit();
    const file = store.ggufFile() orelse return error.InvalidCheckpoint;
    const backbone = try @import("../architectures/model_definition.zig").diffusionGemmaBackboneFromStore(a, store);
    const tensor = Catalog.init(file).find(parameter_name) orelse return error.InvalidCheckpoint;
    if (tensor.tensor_type != .known or tensor.tensor_type.known != .F32) return error.UnsupportedTensorType;
    if (!std.mem.eql(u64, tensor.dimensions, &.{backbone.hidden_size})) return error.InvalidTensorShape;
    const base = store.ggufArtifactBytes() orelse return error.InvalidCheckpoint;
    var loaded = try tokenizer_loader.loadDiffusionGemma(a, cfg.model_path, &manifest, &artifacts);
    defer loaded.deinit(a);
    const tokenizer = if (loaded.hf) |hf| hf.tokenizer() else loaded.sp.?.tokenizer();
    var stage = try Staging.create(a, io, destination, "training");
    defer stage.deinit();
    var dir = try cwd.openDir(io, stage.path, .{});
    defer dir.close(io);
    try exportTokenizer(io, dir, &manifest, loaded.sp != null, &artifacts);
    const encoding: PromptEncoding = .{ .limit = backbone.max_position_embeddings, .add_bos = manifest.add_bos_token, .bos = manifest.bos_token };
    // An explicit projector can belong to a different managed installation.
    // Authenticate it against its own receipt and retain the binding until export.
    var external = if (cfg.projector_path) |path_override| try PublishedArtifacts.init(a, io, path_override, null) else null;
    defer if (external) |*source| source.deinit();
    const vision = if (cfg.projector_path orelse manifest.gguf_projector_path) |selected| blk: {
        const source = if (external) |*override| override else &artifacts;
        const pinned = try source.constructionPath(selected);
        defer a.free(pinned);
        try source.verifyPath(pinned);
        break :blk try ImageConditioning.init(a, pinned, tokenizer);
    } else null;
    defer if (vision) |v| v.source.close();
    var data = std.heap.ArenaAllocator.init(a);
    defer data.deinit();
    const train = try dataset(data.allocator(), a, io, cfg.train_file, tokenizer, encoding, backbone.vocab_size, vision);
    const eval = try dataset(data.allocator(), a, io, cfg.eval_file, tokenizer, encoding, backbone.vocab_size, vision);
    var device = try BackendContext.init(a, .cuda, io);
    defer device.deinit(a);
    const cb = device.computeBackend();
    const model = try architecture.TextModel.loadGguf(&cb, a, store);
    defer model.deinit(&cb);
    const initial = try cb.toFloat32(model.final_norm, a);
    defer a.free(initial);
    var trainer = try optimizer.Trainer.init(a, &cb, &.{.{ .name = parameter_name, .values = initial, .dimensions = &.{@intCast(model.cfg.hidden_size)}, .group = 0 }}, .{
        .execution = .resident_cuda,
        .groups = &.{.{ .optimizer = .{ .weight_decay = 0 }, .schedule = .{ .constant = cfg.learning_rate } }},
    });
    defer trainer.deinit();
    var train_rng = std.Random.DefaultPrng.init(cfg.seed);
    const eval_rng = std.Random.DefaultPrng.init(~cfg.seed);
    var eval_replay = eval_rng;
    const before = try pass(a, io, vision, &cb, model, eval, eval_replay.random(), &trainer, false);
    std.log.info("DiffusionGemma initial eval NLL {d:.5} over {d} tokens", .{ before.mean(), before.tokens });
    var trained_tokens: usize = 0;
    var train_image_examples: usize = 0;
    for (0..cfg.epochs) |epoch| {
        const result = try pass(a, io, vision, &cb, model, train, train_rng.random(), &trainer, true);
        trained_tokens += result.tokens;
        train_image_examples = result.image_examples;
        std.log.info("DiffusionGemma epoch {d}/{d} train NLL {d:.5} over {d} tokens", .{ epoch + 1, cfg.epochs, result.mean(), result.tokens });
    }
    eval_replay = eval_rng;
    const after = try pass(a, io, vision, &cb, model, eval, eval_replay.random(), &trainer, false);
    try trainer.ensureHostState(null);
    const weights = trainer.owner.regular_params.items[0].weights;
    try exportModel(a, io, dir, base, @intCast(tensor.data_offset), weights);
    if (vision) |v| {
        const bytes = v.source.gguf.tensorStore().ggufArtifactBytes() orelse return error.InvalidCheckpoint;
        try dir.writeFile(io, .{ .sub_path = "mmproj.gguf", .data = bytes });
    }
    const report = try std.json.Stringify.valueAlloc(a, .{
        .trainable = parameter_name,
        .parameters = weights.len,
        .epochs = cfg.epochs,
        .learning_rate = cfg.learning_rate,
        .train_examples = train.len,
        .eval_examples = eval.len,
        .train_image_examples = train_image_examples,
        .eval_image_examples = after.image_examples,
        .seed = cfg.seed,
        .backend = "cuda",
        .optimizer_steps = trainer.identity().optimizer_step,
        .train_tokens = trained_tokens,
        .eval_tokens = after.tokens,
        .initial_eval_nll = before.mean(),
        .final_eval_nll = after.mean(),
    }, .{ .whitespace = .indent_2 });
    defer a.free(report);
    try dir.writeFile(io, .{ .sub_path = "report.json", .data = report });
    if (external) |*source| try source.verify();
    try artifacts.verify();
    try stage.publish(destination);
    std.debug.print("DiffusionGemma trained {d} parameters in {d} updates. Eval NLL {d:.5} -> {d:.5}\n", .{ weights.len, trainer.identity().optimizer_step, before.mean(), after.mean() });
}

test "DiffusionGemma image training resolves ordered attachments against each JSONL and checks markers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const dataset_path = "/data/eval/rows.jsonl";
    var row: Text = .{ .prompt = "<|image|> compare with <start_of_image>", .response = "Blue", .image_paths = &.{ "photos/a.png", "/shared/b.jpg" } };
    const paths = try row.resolveImages(a, dataset_path);
    try std.testing.expectEqualStrings("/data/eval/photos/a.png", paths[0]);
    try std.testing.expectEqualStrings("/shared/b.jpg", paths[1]);
    row.image_path = "extra.png";
    try std.testing.expectError(error.InvalidImageBatch, row.resolveImages(a, dataset_path));
    row.image_paths = &.{};
    try std.testing.expectError(error.ImagePlaceholderCountMismatch, row.resolveImages(a, dataset_path));
    row.prompt = "<|image|> describe";
    try std.testing.expectEqualStrings("/data/eval/extra.png", (try row.resolveImages(a, dataset_path))[0]);
    row.image_path = null;
    try std.testing.expectError(error.ImagePlaceholderCountMismatch, row.resolveImages(a, dataset_path));
    row.prompt = "plain text";
    try std.testing.expectEqual(@as(usize, 0), (try row.resolveImages(a, dataset_path)).len);
}

test "DiffusionGemma corrupted canvas supervises only selected response positions" {
    const clean = [_]i64{ 2, 3, 5, 7 };
    var rng = std.Random.DefaultPrng.init(17);
    var replay = rng;
    for (0..32) |_| {
        const c = Canvas.corrupt(rng.random(), &clean, 11);
        const repeated = Canvas.corrupt(replay.random(), &clean, 11);
        try std.testing.expectEqualSlices(i64, &c.ids, &repeated.ids);
        try std.testing.expect(c.count > 0 and c.count <= clean.len);
        var seen: [clean.len]bool = @splat(false);
        for (c.positions[0..c.count], c.targets[0..c.count]) |pos, target| {
            const i: usize = @intCast(pos);
            try std.testing.expect(!seen[i]);
            seen[i] = true;
            try std.testing.expectEqual(clean[i], target);
        }
        for (c.ids[0..clean.len], seen, clean) |id, selected, orig| {
            if (!selected) try std.testing.expectEqual(orig, id);
        }
        for (c.ids) |id| try std.testing.expect(id >= 0 and id < 11);
    }
}

test "DiffusionGemma softcapped denoising gradient matches central differences" {
    const inputs = [_]f32{ 4, 0.2, -1 };
    const cap = 2.0;
    var capped: [3]f32 = undefined;
    for (inputs, &capped) |v, *y| y.* = cap * std.math.tanh(v / cap);
    var gradient = capped;
    _ = try lossAndGradient(&gradient, 1, cap);
    for (inputs, 0..) |v, i| {
        var plus = capped;
        var minus = capped;
        const h = 0.001;
        plus[i] = cap * std.math.tanh((v + h) / cap);
        minus[i] = cap * std.math.tanh((v - h) / cap);
        const fd = (try lossAndGradient(&plus, 1, cap) - try lossAndGradient(&minus, 1, cap)) / (2 * h);
        try std.testing.expectApproxEqAbs(fd, gradient[i], 0.0001);
    }
}

test "DiffusionGemma GGUF export changes only the selected F32 payload" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const io = std.testing.io;
    try exportModel(a, io, tmp.dir, "prefix........suffix", 6, &.{ 1, -0.5 });
    const saved = try tmp.dir.readFileAlloc(io, "model.gguf", a, .limited(100));
    defer a.free(saved);
    try std.testing.expectEqualSlices(u8, "prefix\x00\x00\x80\x3f\x00\x00\x00\xbfsuffix", saved);
    try std.testing.expectError(error.PathAlreadyExists, exportModel(a, io, tmp.dir, "prefix........suffix", 6, &.{ 0, 0 }));
}

test "DiffusionGemma trainer discovers sibling projector and preserves SentencePiece token IDs across export" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var source = std.testing.tmpDir(.{});
    defer source.cleanup();
    const gguf = try model_manifest.buildTestGgufWithGemma4Tokenizer(a, "diffusion-gemma");
    defer a.free(gguf);
    try source.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = gguf });
    try source.dir.writeFile(io, .{ .sub_path = "mmproj.gguf", .data = gguf });
    try source.dir.writeFile(io, .{ .sub_path = "chat_template.jinja", .data = "custom prompt" });
    try source.dir.writeFile(io, .{ .sub_path = "tokenizer_config.json", .data = "{\"add_bos_token\":false,\"add_eos_token\":true,\"chat_template\":\"fallback\"}" });
    // SentencePiece ModelProto with <unk> and "piece" and a BPE TrainerSpec.
    try source.dir.writeFile(io, .{ .sub_path = "tokenizer.model", .data = "\x0a\x09\x0a\x05<unk>\x18\x02\x0a\x07\x0a\x05piece\x12\x02\x18\x02" });
    try source.dir.writeFile(io, .{ .sub_path = "added_tokens.json", .data = "{\"<map>\":9}" });
    try source.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = "{\"added_tokens\":[{\"content\":\"<json>\",\"id\":10}]}" });

    const directory = try source.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    const file = try source.dir.realPathFileAlloc(io, "model.gguf", a);
    defer a.free(file);
    const mmproj = try source.dir.realPathFileAlloc(io, "mmproj.gguf", a);
    defer a.free(mmproj);
    for ([_][]const u8{ file, directory }) |path| {
        var exported = std.testing.tmpDir(.{});
        defer exported.cleanup();
        const destination = try exported.dir.realPathFileAlloc(io, ".", a);
        defer a.free(destination);
        for ([_][]const u8{ path, destination }, 0..) |model_path, i| {
            var man = try model_manifest.loadFromDir(a, model_path);
            defer man.deinit();
            try std.testing.expect(man.add_bos_token); // Embedded GGUF flag takes precedence.
            try std.testing.expect(man.add_eos_token);
            try std.testing.expectEqualStrings("custom prompt", man.chat_template.?);
            var artifacts = try PublishedArtifacts.init(a, io, model_path, null);
            defer artifacts.deinit();
            var loaded = try tokenizer_loader.loadDiffusionGemma(a, model_path, &man, &artifacts);
            defer loaded.deinit(a);
            const sp = loaded.sp orelse return error.TestExpectedEqual;
            const ids = try sp.tokenizer().encode(a, "<map><json>");
            defer a.free(ids);
            try std.testing.expect(std.mem.endsWith(i32, ids, &.{ 9, 10 }));
            const decoded = try sp.decode(a, &.{ 1, 9, 10 });
            defer a.free(decoded);
            try std.testing.expectEqualStrings("piece<map><json>", decoded);
            if (i == 0) {
                try std.testing.expectEqualStrings(file, man.gguf_path.?);
                try std.testing.expectEqualStrings(mmproj, man.gguf_projector_path.?);
                try exported.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = gguf });
                try exportTokenizer(io, exported.dir, &man, true, &artifacts);
            }
        }
    }
}

test "DiffusionGemma trainer uses external WordPiece vocabulary for direct GGUF and directory" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var source = std.testing.tmpDir(.{});
    defer source.cleanup();
    const gguf = try model_manifest.buildTestGgufWithGemma4Tokenizer(a, "diffusion-gemma");
    defer a.free(gguf);
    try source.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = gguf });
    try source.dir.writeFile(io, .{ .sub_path = "vocab.txt", .data = "[PAD]\n[UNK]\n[CLS]\n[SEP]\n[MASK]\ncustom\n" });
    const directory = try source.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    const file = try source.dir.realPathFileAlloc(io, "model.gguf", a);
    defer a.free(file);
    for ([_][]const u8{ directory, file }) |path| {
        var man = try model_manifest.loadFromDir(a, path);
        defer man.deinit();
        var artifacts = try PublishedArtifacts.init(a, io, path, null);
        defer artifacts.deinit();
        var loaded = try tokenizer_loader.loadDiffusionGemma(a, path, &man, &artifacts);
        defer loaded.deinit(a);
        const hf = loaded.hf orelse return error.TestExpectedEqual;
        const ids = try hf.tokenizer().encode(a, "custom");
        defer a.free(ids);
        try std.testing.expect(std.mem.indexOfScalar(i32, ids, 5) != null);
    }
}
