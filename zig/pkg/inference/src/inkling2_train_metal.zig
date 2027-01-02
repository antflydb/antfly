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

//! Native Metal text fine-tuning and adapter materialization for Inkling 2.
const std = @import("std");
const common = @import("finetune/inkling2_examples.zig");
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const decoder = @import("architectures/inkling2_decoder_metal.zig");
const metal = @import("backends/metal_runtime.zig");
const Provider = @import("backends/metal_native_provider.zig").MetalNativeProvider;
const Tensor = @import("backends/metal_tensor.zig").MetalTensor;
const files = @import("util/c_file.zig");
const writer = @import("finetune/safetensors_checkpoint.zig");
const HfTokenizer = @import("inference_hf_tokenizer").HfTokenizer;

const alloc = std.heap.c_allocator;

fn tensor(provider: *Provider, dtype: @import("backends/metal_tensor.zig").DType, len: usize) !Tensor {
    return Tensor.deviceAllocateTyped(alloc, provider.raw_decode_runtime.?, dtype, .shared, &.{std.math.cast(i32, len) orelse return error.InvalidShape});
}

const Parameter = struct {
    weight: Tensor,
    m: Tensor,
    v: Tensor,

    fn init(provider: *Provider, values: []f32) !Parameter {
        var weight = try tensor(provider, .f32, values.len);
        errdefer weight.deinit();
        try weight.uploadBytes(std.mem.sliceAsBytes(values));
        @memset(values, 0);
        var m = try tensor(provider, .f32, values.len);
        errdefer m.deinit();
        try m.uploadBytes(std.mem.sliceAsBytes(values));
        var v = try tensor(provider, .f32, values.len);
        errdefer v.deinit();
        try v.uploadBytes(std.mem.sliceAsBytes(values));
        return .{ .weight = weight, .m = m, .v = v };
    }

    fn deinit(self: *Parameter) void {
        self.v.deinit();
        self.m.deinit();
        self.weight.deinit();
    }
};

const Batch = struct {
    features: Tensor,
    bf16: Tensor,
    targets: []const u32,

    fn capture(provider: *Provider, model: *decoder.Decoder, example: common.Example) !Batch {
        const rows = example.targets.len;
        const width = model.text.hidden_size;
        const first = example.inputs.len - rows;
        const tokens: []const i32 = @ptrCast(example.inputs);
        const chunk: u32 = @intCast(@min(decoder.prefill_chunk_rows, @max(first, rows)));
        var request: decoder.Request = undefined;
        try request.initWithPlan(alloc, model, try decoder.RequestPlan.initPrefill(model, @intCast(tokens.len), chunk));
        defer request.deinit();
        request.teacher_forced = true;
        var offset: usize = 0;
        while (offset < first) {
            const count: usize = if (first - offset >= chunk) chunk else 1;
            try request.appendTokens(tokens[offset..][0..count]);
            offset += count;
        }
        var bf = try tensor(provider, .i16, rows * width);
        errdefer bf.deinit();
        while (offset < tokens.len) {
            const count: usize = if (tokens.len - offset >= chunk) chunk else 1;
            const bytes = count * width * 2;
            var view = try bf.retainedView((offset - first) * width * 2, bytes, &.{@intCast(count * width)});
            defer view.deinit();
            try request.appendTrainingFeatures(tokens[offset..][0..count], &view);
            offset += count;
        }
        return fromBf16(provider, bf, example.targets, width);
    }

    fn fromBf16(provider: *Provider, bf: Tensor, targets: []const u32, width: u32) !Batch {
        const rows = targets.len;
        const runtime = provider.raw_decode_runtime.?;
        var tape = @import("finetune/sequence_metal_tape.zig").Tape.init(runtime, false);
        defer tape.deinit();
        var features = try tensor(provider, .f32, bf.elemCount());
        errdefer features.deinit();
        try metal.beginFrame(runtime);
        errdefer metal.cancelFrame(runtime) catch {};
        try tape.copy(false, &bf, &features, @intCast(rows), width, width, 0, false, false);
        try metal.submitFrame(runtime);
        try metal.waitFrame(runtime);
        return .{ .bf16 = bf, .features = features, .targets = targets };
    }

    fn deinit(self: *Batch) void {
        self.bf16.deinit();
        self.features.deinit();
    }
};

// The decoder can retire after one pass over the dataset. Keep small batches
// resident and spill excess frozen BF16 rows to one anonymous temporary file.
const FeatureCache = struct {
    const Entry = union(enum) {
        resident: Batch,
        spilled: struct { offset: u64, targets: []const u32 },
    };

    extern "c" fn tmpfile() ?*std.c.FILE;
    extern "c" fn fileno(stream: *std.c.FILE) c_int;

    io: std.Io,
    budget: usize = 64 << 20,
    stream: ?*std.c.FILE = null,
    end: u64 = 0,

    fn file(self: *FeatureCache) std.Io.File {
        return .{ .handle = fileno(self.stream.?), .flags = .{ .nonblocking = false } };
    }

    fn deinit(self: *FeatureCache, entries: []Entry) void {
        for (entries) |*entry| switch (entry.*) {
            .resident => |*batch| batch.deinit(),
            .spilled => {},
        };
        if (self.stream) |stream| _ = std.c.fclose(stream);
    }

    // Takes ownership of batch, including on error.
    fn store(self: *FeatureCache, batch: Batch) !Entry {
        const bytes = (batch.features.allocatedDeviceBytes() orelse batch.features.retainedAllocationBytes()) +
            (batch.bf16.allocatedDeviceBytes() orelse batch.bf16.retainedAllocationBytes());
        if (bytes <= self.budget) {
            self.budget -= bytes;
            return .{ .resident = batch };
        }
        var owned = batch;
        defer owned.deinit();
        if (self.stream == null) self.stream = tmpfile() orelse return error.FeatureCacheUnavailable;
        const data = try alloc.alloc(u8, batch.bf16.deviceByteLen());
        defer alloc.free(data);
        try batch.bf16.downloadBytesInto(data);
        const offset = self.end;
        try self.file().writePositionalAll(self.io, data, offset);
        self.end = try std.math.add(u64, offset, data.len);
        return .{ .spilled = .{ .offset = offset, .targets = batch.targets } };
    }

    fn restore(self: *FeatureCache, provider: *Provider, width: u32, entry: Entry) !Batch {
        const elements = try std.math.mul(usize, entry.spilled.targets.len, width);
        const data = try alloc.alloc(u8, try std.math.mul(usize, elements, @sizeOf(u16)));
        defer alloc.free(data);
        if (try self.file().readPositionalAll(self.io, data, entry.spilled.offset) != data.len) return error.EndOfStream;
        var bf = try tensor(provider, .i16, elements);
        errdefer bf.deinit();
        try bf.uploadBytes(data);
        return Batch.fromBf16(provider, bf, entry.spilled.targets, width);
    }

    fn loss(self: *FeatureCache, trainer: *Trainer, entry: Entry, step: ?usize) !f64 {
        if (entry == .resident) return trainer.loss(entry.resident, step);
        var batch = try self.restore(trainer.provider, @intCast(trainer.width), entry);
        defer batch.deinit();
        return trainer.loss(batch, step);
    }
};

test "Metal softcapped vocabulary LoRA restores spilled BF16 batches and their exact FP32 expansion" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    var provider = try Provider.create();
    defer provider.deinitOwned();
    var cache: FeatureCache = .{ .io = std.testing.io, .budget = 0 };
    var entries: [2]FeatureCache.Entry = undefined;
    var count: usize = 0;
    defer cache.deinit(entries[0..count]);
    const values = [2][2]u16{ .{ 0x3f80, 0xc000 }, .{ 0x4040, 0x3e80 } };
    for (&entries, &values) |*entry, *row| {
        var bf = try tensor(&provider, .i16, 2);
        const batch = init: {
            errdefer bf.deinit();
            try bf.uploadBytes(std.mem.asBytes(row));
            break :init try Batch.fromBf16(&provider, bf, &.{0}, 2);
        };
        entry.* = try cache.store(batch);
        count += 1;
    }
    for ([_]usize{ 1, 0, 1 }) |index| {
        var restored = try cache.restore(&provider, 2, entries[index]);
        defer restored.deinit();
        var actual: [2]f32 = undefined;
        try restored.features.downloadF32Into(&actual);
        for (actual, values[index]) |f, bf| try std.testing.expectEqual(@as(u32, bf) << 16, @as(u32, @bitCast(f)));
    }
}

const ir = @import("ml").graph.training.regions;
const HeadPrograms = struct {
    score: ir.FusedReadout,
    weights: ir.FusedReadout,

    fn init(width: usize, vocab: usize, rank: usize) !HeadPrograms {
        const rule = @import("ml").graph.training.LowRank{ .linear = .{ .rows = 1, .inputs = width, .outputs = vocab }, .rank = rank };
        return .{
            .score = try ir.FusedReadout.lower(&try ir.readout(alloc, .score, false, rule)),
            .weights = try ir.FusedReadout.lower(&try ir.readout(alloc, .weights, false, rule)),
        };
    }
};

const Trainer = struct {
    programs: HeadPrograms,
    provider: *Provider,
    a: Parameter,
    b: Parameter,
    head: Tensor,
    width: usize,
    vocab: usize,
    rank: usize,
    cap: f32,
    lr: f32,

    fn loss(self: *Trainer, batch: Batch, step: ?usize) !f64 {
        const rows = batch.targets.len;
        var base = try tensor(self.provider, .f32, rows * self.vocab);
        defer base.deinit();
        const runtime = self.provider.raw_decode_runtime.?;
        const plan = if (step != null) &self.programs.weights else &self.programs.score;
        var forward: ?metal.LoraLinearF32DeviceResult = null;
        defer if (forward) |*saved| {
            saved.after_a.deinit();
            saved.after_b.deinit();
            saved.output.deinit();
        };
        var gradient: ?Tensor = null;
        defer if (gradient) |*g| g.deinit();
        var total: f64 = 0;
        for (plan.steps()) |stage| switch (stage) {
            .frozen => {
                const projection: metal.DenseBf16Projection = .{ .rows = @intCast(rows), .input_width = @intCast(self.width), .output_width = @intCast(self.vocab) };
                {
                    try metal.beginFrame(runtime);
                    errdefer metal.cancelFrame(runtime) catch {};
                    try projection.encode(runtime, &batch.bf16, &self.head, &base);
                    try metal.submitFrame(runtime);
                }
                try metal.waitFrame(runtime);
            },
            .adapter => forward = try metal.decoderRuntimeLoraLinearF32Device(self.provider, batch.features, base, self.a.weight, self.b.weight, rows, self.width, self.rank, self.vocab, 1) orelse return error.MetalLoRAUnavailable,
            .loss => {
                gradient = try tensor(self.provider, .f32, rows * self.vocab);
                var losses = try tensor(self.provider, .f32, rows);
                defer losses.deinit();
                var labels = try tensor(self.provider, .i32, rows);
                defer labels.deinit();
                try labels.uploadBytes(std.mem.sliceAsBytes(batch.targets));
                {
                    try metal.beginFrame(runtime);
                    errdefer metal.cancelFrame(runtime) catch {};
                    try metal.softcappedSparseNllVjp(runtime, @intCast(rows), @intCast(self.vocab), self.cap, &forward.?.output, &labels, &gradient.?, &losses);
                    try metal.submitFrame(runtime);
                }
                const host_loss = try alloc.alloc(f32, rows);
                defer alloc.free(host_loss);
                try losses.downloadF32Into(host_loss);
                for (host_loss) |value| total += value;
                if (!std.math.isFinite(total)) return error.NonFiniteTrainingLoss;
            },
            .backward => {
                const number = step.?;
                var back = try metal.decoderRuntimeLoraLinearBackwardF32Device(self.provider, batch.features, forward.?.after_a, self.b.weight, gradient.?, rows, self.width, self.rank, self.vocab, 1) orelse return error.MetalLoRAUnavailable;
                defer back.grad_a.deinit();
                defer back.grad_b.deinit();
                defer back.grad_after_a.deinit();
                const grads = [2]Tensor{ back.grad_a, back.grad_b };
                var norms = try tensor(self.provider, .f32, 2);
                defer norms.deinit();
                if (!try metal.decoderRuntimeTrainingSumSquaresManyF32(self.provider, &grads, &.{ grads[0].elemCount(), grads[1].elemCount() }, norms))
                    return error.MetalGradientNormUnavailable;
                var sums: [2]f32 = undefined;
                try norms.downloadF32Into(&sums);
                if (!std.math.isFinite(sums[0]) or !std.math.isFinite(sums[1])) return error.NonFiniteTrainingGradient;
                const t: f32 = @floatFromInt(number);
                for ([_]*Parameter{ &self.a, &self.b }, grads) |param, grad| {
                    if (!try metal.decoderRuntimeTrainingAdamWF32(self.provider, param.weight, grad, param.m, param.v, grad.elemCount(), .{
                        .lr = self.lr,
                        .beta1 = 0.9,
                        .beta2 = 0.999,
                        .eps = 1e-8,
                        .weight_decay = 0,
                        .bias_correction1 = 1 - std.math.pow(f32, 0.9, t),
                        .bias_correction2 = 1 - std.math.pow(f32, 0.999, t),
                        .grad_scale = 1,
                    })) return error.MetalAdamWUnavailable;
                }
            },
        };
        return total / @as(f64, @floatFromInt(rows));
    }
};

fn evaluate(cache: *FeatureCache, trainer: *Trainer, batches: []const FeatureCache.Entry) !?f64 {
    var tokens: usize = 0;
    var total: f64 = 0;
    for (batches) |batch| {
        const count = switch (batch) {
            inline else => |b| b.targets.len,
        };
        total += try cache.loss(trainer, batch, null) * @as(f64, @floatFromInt(count));
        tokens += count;
    }
    return if (tokens == 0) null else total / @as(f64, @floatFromInt(tokens));
}

fn requireFreshOutput(io: std.Io, path: []const u8) !void {
    _ = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    return error.PathAlreadyExists;
}

fn dumpVisits(io: std.Io, arena: std.mem.Allocator, dir: std.Io.Dir, trace: []Tensor, comptime prefix: []const u8) !void {
    const host = try alloc.alloc(f32, trace[0].elemCount());
    defer alloc.free(host);
    for (trace, 0..) |*buf, i| {
        try buf.downloadF32Into(host);
        try dir.writeFile(io, .{ .sub_path = try std.fmt.allocPrint(arena, "{s}-{d}.f32", .{ prefix, i }), .data = std.mem.sliceAsBytes(host) });
    }
}
fn score(io: std.Io, args: *std.process.Args.Iterator) !void {
    const base = args.next() orelse return error.InvalidArguments;
    const dataset = args.next() orelse return error.InvalidArguments;
    const output = args.next() orelse return error.InvalidArguments;
    var path: ?[]const u8 = null;
    var trace_path: ?[]const u8 = null;
    var trace_layers = false;
    var trace_routing = false;
    var limit: u32 = 2048;
    while (args.next()) |flag| {
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, flag, "--adapter")) path = value else if (std.mem.eql(u8, flag, "--trace-visits") or std.mem.eql(u8, flag, "--trace-residuals") or std.mem.eql(u8, flag, "--trace-routing")) {
            trace_path = value;
            trace_layers = std.mem.eql(u8, flag, "--trace-visits");
            trace_routing = std.mem.eql(u8, flag, "--trace-routing");
        } else if (std.mem.eql(u8, flag, "--max-tokens")) limit = try std.fmt.parseInt(u32, value, 10) else return error.InvalidArguments;
    }
    try requireFreshOutput(io, output);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var source = try checkpoint.Checkpoint.open(alloc, base);
    defer source.deinit();
    const bytes = try files.readFileMax(a, try std.fs.path.join(a, &.{ base, "tokenizer.json" }), 64 * 1024 * 1024);
    const tokenizer = try HfTokenizer.loadFromBytes(alloc, bytes);
    defer tokenizer.deinitSelf();
    const examples = try common.readExamples(a, alloc, tokenizer.tokenizer(), dataset, limit, source.config.value.text_config.unpadded_vocab_size);
    var session: ?@import("backends/backends.zig").Session = null;
    defer if (session) |s| s.close();
    var mapped_provider: ?Provider = null;
    defer if (mapped_provider) |*v| v.deinitOwned();
    var mapped_model: ?decoder.Decoder = null;
    defer if (mapped_model) |*v| v.deinit();
    const Serving = @import("architectures/inkling2_session_metal.zig").Runtime;
    const model: *decoder.Decoder, const provider: *Provider = if (path) |dir| blk: {
        mapped_provider = try Provider.create();
        mapped_model = try decoder.Decoder.loadForTraining(alloc, mapped_provider.?.raw_decode_runtime.?, &source);
        try @import("architectures/inkling2_adapter_metal.zig").attach(alloc, &mapped_model.?, dir);
        break :blk .{ &mapped_model.?, &mapped_provider.? };
    } else blk: {
        var manifest = try @import("models/manifest.zig").loadFromDir(alloc, base);
        defer manifest.deinit();
        const loader = @import("models/session_loader.zig");
        var proof = try loader.ComponentConstruction.init(alloc, io, .{ .path = base, .publication = manifest.managed_publication }, null, null);
        defer proof.deinit();
        const root = try proof.artifacts().constructionPath(base);
        defer alloc.free(root);
        var bound = try loader.BoundDirectoryManifest.init(&proof, root, base, &manifest);
        defer bound.deinit();
        var snapshot = try bound.nativeSnapshot(&proof);
        defer snapshot.deinit();
        session = try Serving.load(alloc, &snapshot.manifest);
        try proof.finish();
        const runtime: *Serving = @ptrCast(@alignCast(session.?.ptr));
        break :blk .{ &runtime.model, &runtime.provider };
    };
    const graph = @import("architectures/inkling2_training_metal.zig");
    const forward = try @import("ml").graph.training.regions.routedVisit(alloc, .forward);
    var params: graph.Parameters = .{ .program = &forward };
    for (&model.layers, &params.attention) |*layer, *projections| {
        for (&layer.attention.adapters, projections) |*slot, *dest| {
            if (slot.*) |*f| dest.* = .{ .a = .{ .v = &f.a }, .b = .{ .v = &f.b }, .scale = f.scale };
        }
    }
    if (model.endpoints.adapter) |*f| params.head = .{ .a = .{ .v = &f.a }, .b = .{ .v = &f.b }, .scale = f.scale };
    const Row = struct { inputs: []const u32, targets: []const u32, sequence_nll: []f32, serving_nll: []f64, prefill_chunks: []const usize = &.{}, replay_nll: ?[]f32 = null };
    const results = try a.alloc(Row, examples.len);
    var trace_dir = if (trace_path) |dir| blk: {
        if (examples.len != 1) return error.ExpectedOneTraceExample;
        try std.Io.Dir.cwd().createDir(io, dir, .default_dir);
        break :blk try std.Io.Dir.cwd().openDir(io, dir, .{});
    } else null;
    defer if (trace_dir) |*dir| dir.close(io);
    for (examples, results) |ex, *out| {
        out.* = .{ .inputs = ex.inputs, .targets = ex.targets, .sequence_nll = try a.alloc(f32, ex.targets.len), .serving_nll = try a.alloc(f64, ex.targets.len) };
        var capture: [checkpoint.visit_count]Tensor = undefined;
        var initialized: usize = 0;
        defer for (capture[0..initialized]) |*value| value.deinit();
        if (trace_dir != null) {
            for (&capture) |*value| {
                value.* = try tensor(provider, .f32, ex.inputs.len * model.text.hidden_size);
                initialized += 1;
            }
        }
        _ = try graph.run(model, &params, ex.inputs, ex.targets, false, out.sequence_nll, null);
        if (!trace_layers) if (trace_dir) |dir| {
            var buffers = @import("finetune/sequence_metal_tape.zig").Tape.init(model.runtime, false);
            defer buffers.deinit();
            var experts: [checkpoint.visit_count]decoder.ExpertState = undefined;
            if (trace_routing) {
                const rows: u32 = @intCast(ex.inputs.len);
                for (&experts) |*e| {
                    e.* = .{ .input = (try buffers.tensor(.i16, rows * model.text.hidden_size)).*, .ids = (try buffers.tensor(.i32, rows * model.text.num_experts_per_tok)).*, .weights = (try buffers.tensor(.f32, rows * model.text.num_experts_per_tok)).* };
                }
            }
            try graph.captureSequenceResiduals(model, ex.inputs, @intCast(ex.targets.len), &capture, if (trace_routing) &experts else null);
            if (trace_routing) {
                const trace_bytes = try alloc.alloc(u8, @max(experts[0].input.deviceByteLen(), experts[0].ids.deviceByteLen()));
                defer alloc.free(trace_bytes);
                for (&experts, 0..) |*e, i| {
                    for ([_]*const Tensor{ &e.input, &e.ids, &e.weights }, [_][]const u8{ "input.bf16", "ids.u32", "weights.f32" }) |source_tensor, suffix| {
                        const raw = trace_bytes[0..source_tensor.deviceByteLen()];
                        try source_tensor.downloadBytesInto(raw);
                        try dir.writeFile(io, .{ .sub_path = try std.fmt.allocPrint(a, "expert-{d}-{s}", .{ i, suffix }), .data = raw });
                    }
                }
            }
            try dumpVisits(io, a, dir, &capture, "teacher-forced");
        };
        if (if (trace_layers) trace_dir else null) |dir| {
            out.replay_nll = try a.alloc(f32, ex.targets.len);
            _ = try graph.run(model, &params, ex.inputs, ex.targets, false, out.replay_nll, &capture);
            try dumpVisits(io, a, dir, &capture, "sequence");
        }
        const prefix = ex.inputs.len - ex.targets.len;
        const chunk: u32 = @intCast(@max(1, @min(prefix, decoder.preferredPromptBatchRows(prefix))));
        const plan = try decoder.RequestPlan.initWithReductionRows(model, @intCast(ex.inputs.len), chunk, decoder.preferredReductionRows(chunk), .bf16);
        var request: decoder.Request = undefined;
        try request.initWithPlan(alloc, model, try plan.withPrefillTail(model, @intCast(prefix % chunk)));
        defer request.deinit();
        var first: [21]Tensor = undefined;
        var first_count: usize = 0;
        defer for (first[0..first_count]) |*buf| buf.deinit();
        if (trace_layers) request.visit_trace = &capture;
        if (trace_layers) {
            request.first_layer_trace = &first;
            for (&first, 0..) |*buf, index| {
                const width: usize = switch (index) {
                    2, 7, 12, 15 => @as(usize, model.text.num_attention_heads) * model.text.head_dim,
                    8, 9, 13, 14 => @as(usize, model.text.num_key_value_heads) * model.text.head_dim,
                    10 => @as(usize, model.text.num_attention_heads) * model.text.rel_extent,
                    11 => model.text.num_attention_heads,
                    16 => model.text.n_routed_experts,
                    17 => model.text.num_experts_per_tok,
                    18 => @as(usize, model.text.num_experts_per_tok) * model.text.intermediate_size * 2,
                    19 => @as(usize, model.text.num_experts_per_tok) * model.text.intermediate_size,
                    20 => @as(usize, model.text.num_experts_per_tok) * model.text.hidden_size,
                    else => model.text.hidden_size,
                };
                buf.* = try tensor(provider, .f32, ex.inputs.len * width);
                first_count += 1;
            }
        }
        var prefill_chunks: std.ArrayList(usize) = .empty;
        var offset: usize = 0;
        while (offset < prefix) {
            const n = @min(prefix - offset, chunk);
            request.trace_start = @intCast(offset);
            try request.appendTokens(@ptrCast(ex.inputs[offset..][0..n]));
            try prefill_chunks.append(a, n);
            offset += n;
        }
        out.prefill_chunks = prefill_chunks.items;
        for (ex.inputs[prefix..], ex.targets, out.serving_nll, prefix..) |input, target, *nll, position| {
            request.trace_start = @intCast(position);
            const logits = try request.step(input);
            const maximum = std.mem.max(f32, logits);
            var sum: f64 = 0;
            for (logits) |v| sum += @exp(@as(f64, v) - maximum);
            nll.* = @log(sum) + maximum - logits[target];
            if (!std.math.isFinite(nll.*)) return error.NonFiniteTrainingLoss;
        }
        if (if (trace_layers) trace_dir else null) |dir| {
            try dumpVisits(io, a, dir, &capture, "serving");
            for (first[0..first_count], 0..) |*buf, i| {
                const values = try a.alloc(f32, buf.elemCount());
                try buf.downloadF32Into(values);
                try dir.writeFile(io, .{ .sub_path = try std.fmt.allocPrint(a, "first-{d}.f32", .{i}), .data = std.mem.sliceAsBytes(values) });
            }
        }
    }
    try writeScoreReceipt(io, .cwd(), output, results);
}

fn writeScoreReceipt(io: std.Io, dir: std.Io.Dir, path: []const u8, rows: anytype) !void {
    var receipt = try dir.createFileAtomic(io, path, .{});
    defer receipt.deinit(io);
    var buffer: [8192]u8 = undefined;
    var stream = receipt.file.writer(io, &buffer);
    try std.json.Stringify.value(rows, .{ .whitespace = .indent_2 }, &stream.interface);
    try stream.interface.flush();
    try receipt.link(io);
}

test "Inkling score receipt can be retried after failure and preserves a completed result" {
    try built_architectures.skipUnless(.inkling2);
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const FailedCapture = struct {
        pub fn jsonStringify(_: @This(), json: *std.json.Stringify) std.Io.Writer.Error!void {
            try json.write("partial");
            return error.WriteFailed;
        }
    };
    try std.testing.expectError(error.WriteFailed, writeScoreReceipt(io, tmp.dir, "score.json", FailedCapture{}));
    try writeScoreReceipt(io, tmp.dir, "score.json", @as(u32, 42));
    try std.testing.expectError(error.PathAlreadyExists, writeScoreReceipt(io, tmp.dir, "score.json", @as(u32, 0)));
    var bytes: [2]u8 = undefined;
    try std.testing.expectEqualStrings("42", try tmp.dir.readFile(io, "score.json", &bytes));
}

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const dir = args.next() orelse "--help";
    if (std.mem.eql(u8, dir, "score")) return score(init.io, &args);
    const package = std.mem.eql(u8, dir, "package-adapter");
    if (package or std.mem.eql(u8, dir, "merge-adapter")) {
        const base = args.next() orelse return error.InvalidArguments;
        const adapter = args.next() orelse return error.InvalidArguments;
        const output = args.next() orelse return error.InvalidArguments;
        if (args.next() != null) return error.InvalidArguments;
        try requireFreshOutput(init.io, output);
        return @import("finetune/lora_merge.zig").run(init.io, base, adapter, output, package);
    }
    if (std.mem.eql(u8, dir, "--help")) {
        std.debug.print("usage: antfly-inference-inkling2-train-metal MODEL DATASET.jsonl OUTPUT_DIR [--eval-dataset DATASET.jsonl] [--rank N] [--steps N] [--learning-rate RATE] [--max-tokens N] [--seed N] [--targets head|attention|all] [--save-state] [--checkpoint-every N] [--resume-state FILE] [--capture-trajectory DIR]\n", .{});
        std.debug.print("       antfly-inference-inkling2-train-metal score MODEL DATASET.jsonl RESULT.json [--adapter DIR] [--max-tokens N] [--trace-residuals DIR|--trace-visits DIR|--trace-routing DIR]\n", .{});
        std.debug.print("       antfly-inference-inkling2-train-metal package-adapter|merge-adapter MODEL ADAPTER OUTPUT_MODEL\n", .{});
        return;
    }
    const dataset = args.next() orelse return error.InvalidArguments;
    const output = args.next() orelse return error.InvalidArguments;
    var rank: u32 = 8;
    var steps: u32 = 8;
    var limit: u32 = 2048;
    var eval_path: ?[]const u8 = null;
    var seed: u64 = 7;
    var rate: f64 = 0.001;
    const Targets = enum { head, attention, all };
    var targets: Targets = .head;
    var save_state = false;
    var checkpoint_every: u32 = 0;
    var resume_path: ?[]const u8 = null;
    var trace_dir: ?[]const u8 = null;
    while (args.next()) |flag| {
        if (std.mem.eql(u8, flag, "--save-state")) {
            save_state = true;
            continue;
        }
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, flag, "--targets")) {
            targets = std.meta.stringToEnum(Targets, value) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, flag, "--checkpoint-every")) {
            checkpoint_every = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, flag, "--capture-trajectory")) {
            trace_dir = value;
        } else if (std.mem.eql(u8, flag, "--resume-state")) {
            resume_path = value;
        } else if (std.mem.eql(u8, flag, "--rank")) {
            rank = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, flag, "--steps")) {
            steps = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, flag, "--max-tokens")) {
            limit = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, flag, "--learning-rate")) {
            rate = try std.fmt.parseFloat(f64, value);
        } else if (std.mem.eql(u8, flag, "--seed")) {
            seed = try std.fmt.parseInt(u64, value, 10);
        } else if (std.mem.eql(u8, flag, "--eval-dataset")) {
            eval_path = value;
        } else return error.InvalidArguments;
    }
    const device_rate: f32 = @floatCast(rate);
    if (rank == 0 or steps == 0 or steps > 16_777_216 or limit < 2 or !std.math.isFinite(device_rate) or device_rate <= 0) return error.InvalidArguments;
    if (targets == .head and (save_state or checkpoint_every != 0 or resume_path != null or trace_dir != null)) return error.InvalidArguments;
    try requireFreshOutput(init.io, output);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const path = try std.fs.path.join(a, &.{ dir, "tokenizer.json" });
    const bytes = try files.readFileMax(a, path, 64 * 1024 * 1024);
    const tokenizer = try HfTokenizer.loadFromBytes(alloc, bytes);
    defer tokenizer.deinitSelf();
    var source = try checkpoint.Checkpoint.open(alloc, dir);
    defer source.deinit();
    const text = source.config.value.text_config;
    if (@as(usize, rank) * @max(text.unpadded_vocab_size, text.hidden_size) > std.math.maxInt(i32)) return error.InvalidShape;
    if (limit > text.model_max_length) return error.InvalidInkling2TrainingLength;
    const examples = try common.readExamples(a, alloc, tokenizer.tokenizer(), dataset, limit, text.unpadded_vocab_size);
    const eval = if (eval_path) |file| try common.readExamples(a, alloc, tokenizer.tokenizer(), file, limit, text.unpadded_vocab_size) else &.{};
    var provider = try Provider.create();
    defer provider.deinitOwned();
    if (targets != .head) return @import("finetune/inkling2_lora_metal.zig").train(init.io, &source, &provider, dir, output, examples, eval, .{ .rank = rank, .steps = steps, .rate = rate, .seed = seed, .include_head = targets == .all, .save_state = save_state, .checkpoint_every = checkpoint_every, .resume_path = resume_path, .trace_dir = trace_dir });
    var cache: FeatureCache = .{ .io = init.io };
    const batches = try a.alloc(FeatureCache.Entry, examples.len + eval.len);
    var captured: usize = 0;
    defer cache.deinit(batches[0..captured]);
    const head = capture: {
        var model = try decoder.Decoder.loadForTraining(alloc, provider.raw_decode_runtime orelse return error.MetalUnavailable, &source);
        defer model.deinit();
        for ([_][]const common.Example{ examples, eval }) |set| for (set) |ex| {
            batches[captured] = try cache.store(try Batch.capture(&provider, &model, ex));
            captured += 1;
        };
        break :capture try model.endpoints.weights[4].retainedCopy();
    };
    var retained_head = head;
    defer retained_head.deinit();
    const width: usize = text.hidden_size;
    const vocab: usize = text.unpadded_vocab_size;
    const ha = try a.alloc(f32, try std.math.mul(usize, rank, width));
    const hb = try a.alloc(f32, try std.math.mul(usize, rank, vocab));
    var rng = std.Random.DefaultPrng.init(seed);
    const bound = 1 / @sqrt(@as(f32, @floatFromInt(width)));
    for (ha) |*v| v.* = (2 * rng.random().float(f32) - 1) * bound;
    @memset(hb, 0);
    var pa = try Parameter.init(&provider, ha);
    defer pa.deinit();
    var pb = try Parameter.init(&provider, hb);
    defer pb.deinit();
    var trainer: Trainer = .{ .programs = try HeadPrograms.init(width, vocab, rank), .provider = &provider, .head = head, .a = pa, .b = pb, .width = width, .vocab = vocab, .rank = rank, .cap = text.final_logit_softcapping, .lr = device_rate };
    const training = batches[0..examples.len];
    const heldout = batches[examples.len..];
    const before = try evaluate(&cache, &trainer, training);
    const eval_before = try evaluate(&cache, &trainer, heldout);
    for (0..steps) |i| {
        const loss = try cache.loss(&trainer, training[i % training.len], i + 1);
        std.debug.print("step {d} loss {d:.6}\n", .{ i + 1, loss });
    }
    const after = try evaluate(&cache, &trainer, training);
    const eval_after = try evaluate(&cache, &trainer, heldout);
    try pa.weight.downloadF32Into(ha);
    try pb.weight.downloadF32Into(hb);
    for ([_][]const f32{ ha, hb }) |values| for (values) |v| {
        if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
    };
    const cwd = std.Io.Dir.cwd();
    var nonce: [16]u8 = undefined;
    try std.Io.randomSecure(init.io, &nonce);
    const stage = try std.fmt.allocPrint(a, "{s}.{s}.tmp", .{ output, std.fmt.bytesToHex(nonce, .lower) });
    try cwd.createDir(init.io, stage, .default_dir);
    errdefer cwd.deleteTree(init.io, stage) catch {};
    var dest = try cwd.openDir(init.io, stage, .{});
    defer dest.close(init.io);
    const weights = try std.fs.path.join(a, &.{ stage, "adapter_model.safetensors" });
    try writer.saveControlled(alloc, weights, &.{
        .{ .name = "base_model.model.lm_head.lora_A.weight", .shape = &.{ rank, width }, .data = ha },
        .{ .name = "base_model.model.lm_head.lora_B.weight", .shape = &.{ vocab, rank }, .data = hb },
    }, null, true);
    const absolute = try cwd.realPathFileAlloc(init.io, weights, a);
    var reader = try @import("models/safetensors.zig").MMapReader.openFileAbsolute(alloc, absolute);
    defer reader.deinit();
    const restored_a = try reader.rawTensorBytes("base_model.model.lm_head.lora_A.weight");
    const restored_b = try reader.rawTensorBytes("base_model.model.lm_head.lora_B.weight");
    if (!std.mem.eql(u8, restored_a, std.mem.sliceAsBytes(ha)) or
        !std.mem.eql(u8, restored_b, std.mem.sliceAsBytes(hb))) return error.AdapterRoundTripMismatch;
    try pa.weight.uploadBytes(restored_a);
    try pb.weight.uploadBytes(restored_b);
    if (after != try evaluate(&cache, &trainer, training) or eval_after != try evaluate(&cache, &trainer, heldout)) return error.AdapterRoundTripMismatch;
    const config = try std.json.Stringify.valueAlloc(a, .{
        .base_model_name_or_path = dir,
        .peft_type = "LORA",
        .task_type = "CAUSAL_LM",
        .inference_mode = true,
        .r = rank,
        .lora_alpha = rank,
        .lora_dropout = 0.0,
        .bias = "none",
        .target_modules = [_][]const u8{"lm_head"},
    }, .{ .whitespace = .indent_2 });
    try dest.writeFile(init.io, .{ .sub_path = "adapter_config.json", .data = config });
    const summary = try std.json.Stringify.valueAlloc(a, .{
        .target = "lm_head",
        .backend = "metal",
        .steps = steps,
        .rank = rank,
        .seed = seed,
        .learning_rate = device_rate,
        .train_examples = training.len,
        .eval_examples = heldout.len,
        .train_nll_before = before,
        .train_nll_after = after,
        .eval_nll_before = eval_before,
        .eval_nll_after = eval_after,
        .adapter_reload_exact = true,
    }, .{ .whitespace = .indent_2 });
    try dest.writeFile(init.io, .{ .sub_path = "result.json", .data = summary });
    try std.Io.Dir.renamePreserve(cwd, stage, cwd, output, init.io);
}

test {
    try built_architectures.skipUnless(.inkling2);
    _ = decoder;
}

test "Metal softcapped vocabulary LoRA follows the stable loss and optimizer direction" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    var provider = try Provider.create();
    defer provider.deinitOwned();
    var features = try tensor(&provider, .f32, 4);
    defer features.deinit();
    try features.uploadBytes(std.mem.sliceAsBytes(&[_]f32{ 1, 0, 0, 1 }));
    var bf = try tensor(&provider, .i16, 4);
    defer bf.deinit();
    try bf.uploadBytes(std.mem.sliceAsBytes(&[_]u16{ 0x3f80, 0, 0, 0x3f80 }));
    var head = try tensor(&provider, .i16, 6);
    defer head.deinit();
    try head.uploadBytes(std.mem.sliceAsBytes(&[_]u16{ 0x3f80, 0, 0xbf80, 0xbf80, 0, 0x3f80 }));
    var a_initial = [_]f32{ 1, -1 };
    var b_initial = [_]f32{ 0, 0, 0 };
    var pa = try Parameter.init(&provider, &a_initial);
    defer pa.deinit();
    var pb = try Parameter.init(&provider, &b_initial);
    defer pb.deinit();
    var trainer: Trainer = .{ .programs = try HeadPrograms.init(2, 3, 1), .provider = &provider, .head = head, .a = pa, .b = pb, .width = 2, .vocab = 3, .rank = 1, .cap = 1, .lr = 0.01 };
    const batch: Batch = .{ .bf16 = bf, .features = features, .targets = &.{ 0, 2 } };
    const initial = try trainer.loss(batch, 1);
    const t = std.math.tanh(@as(f64, 1));
    try std.testing.expectApproxEqAbs(@log(1 + @exp(-t) + @exp(-2 * t)), initial, 1e-5);
    try pb.weight.downloadF32Into(&b_initial);
    try std.testing.expectApproxEqAbs(@as(f32, 0.01), b_initial[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, -0.01), b_initial[2], 1e-5);
    try std.testing.expect(try trainer.loss(batch, null) < initial);
}

test "Metal training weight mapping retains unaligned file ranges after close" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "packed", .data = "prefix0123456789" });
    var provider = try Provider.create();
    defer provider.deinitOwned();
    var view = blk: {
        const file = try tmp.dir.openFile(io, "packed", .{});
        defer file.close(io);
        var parent = try Tensor.mapPackedFileBytes(std.testing.allocator, provider.raw_decode_runtime.?, file.handle, 6, 10);
        defer parent.deinit();
        try std.testing.expectError(error.MetalBufferMapFailed, Tensor.mapPackedFileBytes(std.testing.allocator, provider.raw_decode_runtime.?, file.handle, 7, 10));
        try std.testing.expectError(error.InvalidTensorShape, parent.retainedStorageView(7, 4, &.{4}));
        break :blk try parent.retainedStorageView(6, 4, &.{4});
    };
    defer view.deinit();
    try tmp.dir.deleteFile(io, "packed");
    var bytes: [4]u8 = undefined;
    try view.downloadBytesInto(&bytes);
    try std.testing.expectEqualStrings("6789", &bytes);
    try std.testing.expectError(error.ReadOnlyPhysicalStorage, view.uploadBytes("abcd"));
}

test "Metal softcapped vocabulary LoRA loss and VJP span multiple SIMD reductions" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    var provider = try Provider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime.?;
    const width = 549;
    const rows = 2;
    const cap: f32 = 3.5;
    const targets = [_]u32{ 512, 19 };
    var logits: [rows * width]f32 = undefined;
    for (&logits, 0..) |*v, i| v.* = @as(f32, @floatFromInt((i * 37) % 129)) * 0.125 - 8;
    var source = try tensor(&provider, .f32, logits.len);
    defer source.deinit();
    try source.uploadBytes(std.mem.asBytes(&logits));
    var labels = try tensor(&provider, .i32, rows);
    defer labels.deinit();
    try labels.uploadBytes(std.mem.asBytes(&targets));
    var gradient = try tensor(&provider, .f32, logits.len);
    defer gradient.deinit();
    var losses = try tensor(&provider, .f32, rows);
    defer losses.deinit();
    {
        try metal.beginFrame(runtime);
        errdefer metal.cancelFrame(runtime) catch {};
        try metal.softcappedSparseNllVjp(runtime, rows, width, cap, &source, &labels, &gradient, &losses);
        try metal.submitFrame(runtime);
    }
    var dx: [logits.len]f32 = undefined;
    var nll: [rows]f32 = undefined;
    try gradient.downloadF32Into(&dx);
    try losses.downloadF32Into(&nll);
    for (targets, 0..) |target, row| {
        var sum: f64 = 0;
        const values = logits[row * width ..][0..width];
        for (values) |x| sum += @exp(cap * std.math.tanh(@as(f64, x) / cap));
        try std.testing.expectApproxEqAbs(@log(sum) - cap * std.math.tanh(@as(f64, values[target]) / cap), @as(f64, nll[row]), 2e-5);
        for (values, 0..) |x, col| {
            const t = std.math.tanh(@as(f64, x) / cap);
            const expected = (@exp(cap * t) / sum - @as(f64, @floatFromInt(@intFromBool(col == target)))) * (1 - t * t) / rows;
            try std.testing.expectApproxEqAbs(expected, @as(f64, dx[row * width + col]), 1e-6);
        }
    }
}

test "Metal softcapped vocabulary LoRA preserves the eager unpadded loss and target VJP" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    var provider = try Provider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime.?;
    const width = 200058;
    const targets = [_]u32{ 5, 39319, width - 1 };
    const rows = targets.len;
    const values = try std.testing.allocator.alloc(f32, rows * width);
    defer std.testing.allocator.free(values);
    for (values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i * 37 % 129)) * 0.125 - 16;
    for (targets, 0..) |target, row| values[row * width + target] = 26;
    var source = try tensor(&provider, .f32, values.len);
    defer source.deinit();
    try source.uploadBytes(std.mem.sliceAsBytes(values));
    var labels = try tensor(&provider, .i32, rows);
    defer labels.deinit();
    try labels.uploadBytes(std.mem.asBytes(&targets));
    var gradient = try tensor(&provider, .f32, values.len);
    defer gradient.deinit();
    var losses = try tensor(&provider, .f32, rows);
    defer losses.deinit();
    {
        try metal.beginFrame(runtime);
        errdefer metal.cancelFrame(runtime) catch {};
        try metal.softcappedSparseNllVjp(runtime, rows, width, 30, &source, &labels, &gradient, &losses);
        try metal.submitFrame(runtime);
    }
    var nll: [rows]f32 = undefined;
    try losses.downloadF32Into(&nll);
    try gradient.downloadF32Into(values);
    // Eager FP32 softcap and mean cross-entropy on M4 Pro. The final target
    // exercises the incomplete tile in the unpadded readout.
    const expected_nll = [_]u32{ 925106123, 925237194, 925368265 };
    const expected_gradient = [_]i32{ -1243571868, -1243438055, -1243170432 };
    for (targets, 0..) |target, row| {
        try std.testing.expectEqual(expected_nll[row], @as(u32, @bitCast(nll[row])));
        try std.testing.expectEqual(expected_gradient[row], @as(i32, @bitCast(values[row * width + target])));
    }

    // The last 122 vocabulary entries are scalar loads in the partial tile.
    // Put a near-certain target there to expose a one-ULP change in its mass.
    const tail_targets = [_]u32{ width - 121, width - 52, width - 1 };
    @memset(values, -40);
    for (tail_targets, 0..) |target, row| {
        const tail = values[row * width ..][width - width % 1024 .. width];
        for (tail, 0..) |*v, i| v.* = @as(f32, @floatFromInt((7 * i + 3 * row) % 31)) * 0.25 - 19;
        values[row * width + target] = 0;
    }
    try source.uploadBytes(std.mem.sliceAsBytes(values));
    try labels.uploadBytes(std.mem.asBytes(&tail_targets));
    try metal.beginFrame(runtime);
    errdefer metal.cancelFrame(runtime) catch {};
    try metal.softcappedSparseNllVjp(runtime, rows, width, 30, &source, &labels, &gradient, &losses);
    try metal.submitFrame(runtime);
    try losses.downloadF32Into(&nll);
    try gradient.downloadF32Into(values);
    const tail_nll = [_]u32{ 982577019, 982480868, 982551447 };
    const tail_gradient = [_]i32{ -1178524672, -1178652672, -1178558464 };
    for (tail_targets, 0..) |target, row| {
        try std.testing.expectEqual(tail_nll[row], @as(u32, @bitCast(nll[row])));
        try std.testing.expectEqual(tail_gradient[row], @as(i32, @bitCast(values[row * width + target])));
    }
}

test "Metal sequence tape differentiates causal grouped attention and the sink" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    const sequence = @import("finetune/sequence_metal_tape.zig");
    var provider = try Provider.create();
    defer provider.deinitOwned();
    const rt = provider.raw_decode_runtime.?;
    var t = sequence.Tape.init(rt, true);
    defer t.deinit();
    const inputs = [_][]const f32{ &.{ 1, 1, 1, 1 }, &.{ 0, 0 }, &.{ 2, 4 }, &@as([8]f32, @splat(0)), &@as([4]f32, @splat(0)), &@as([4]f32, @splat(0)) };
    var data: [6]Tensor = undefined;
    var grads: [6]Tensor = undefined;
    var nodes: [6]sequence.Value = undefined;
    var count: usize = 0;
    defer for (0..count) |i| {
        data[i].deinit();
        grads[i].deinit();
    };
    for (inputs, 0..) |input, i| {
        data[i] = try tensor(&provider, .f32, input.len);
        errdefer if (count == i) data[i].deinit();
        grads[i] = try tensor(&provider, .f32, input.len);
        count += 1;
        try data[i].uploadBytes(std.mem.sliceAsBytes(input));
        nodes[i] = .{ .v = &data[i], .g = &grads[i] };
    }
    var seed = try tensor(&provider, .f32, 4);
    defer seed.deinit();
    try seed.uploadBytes(std.mem.asBytes(&[4]f32{ 1, 1, 1, 1 }));
    const out = blk: {
        try metal.beginFrame(rt);
        errdefer metal.cancelFrame(rt) catch {};
        for (&grads) |*g| try t.zero(g);
        const y = try t.attention(nodes[0], nodes[1], nodes[2], nodes[3], nodes[4], nodes[5], .{ .rows = 2, .heads = 2, .groups = 1, .width = 1, .depth = 2 });
        try t.copy(false, &seed, y.g.?, 1, 4, 4, 0, false, false);
        try t.backward();
        try metal.submitFrame(rt);
        break :blk y;
    };
    try metal.waitFrame(rt);
    var actual: [8]f32 = undefined;
    try out.v.downloadF32Into(actual[0..4]);
    try std.testing.expectEqualSlices(f32, &.{ 0.5, 0.5, 1, 1 }, actual[0..4]);
    // BF16 matmul publishes each head's input gradient before grouped heads sum.
    const third: f32 = 0.333984375;
    const expected = [_][]const f32{ &.{ 0, 0, 0, 0 }, &.{ 0.5, 2 * third }, &.{ 0.8359375, third }, &.{ 0.25, 0, 0.25, 0, third, 0, third, 0 }, &.{ -0.25, -0.25, -third, -third }, &.{ 0.25, 0.25, 0.5, 0.5 } };
    for (&grads, expected) |*g, reference| {
        try g.downloadF32Into(actual[0..reference.len]);
        for (actual[0..reference.len], reference) |got, want| try std.testing.expectApproxEqAbs(want, got, 1e-6);
    }
}

fn smallExpertSum(x: [32]f64) f64 {
    const probabilities = [2]f64{ 1 / (1 + @exp(-x[0])), 1 / (1 + @exp(x[0])) };
    var total: f64 = 0;
    for (x) |v| for (probabilities, 0..) |p, e| {
        const g = if (e == 0) v else -v;
        const u = if (e == 0) 2 * v else v;
        const gate = 4 * std.math.tanh(g / 4) / (1 + @exp(-g));
        total += (if (e == 0) @as(f64, 1) else 0.5) * p * gate * (3 * std.math.tanh(u / 3));
    };
    return total;
}

test "Metal sequence tape routed expert and router adjoints match independent dense derivatives" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    const sequence = @import("finetune/sequence_metal_tape.zig");
    var provider = try Provider.create();
    defer provider.deinitOwned();
    const rt = provider.raw_decode_runtime.?;
    var x = try tensor(&provider, .f32, 32);
    defer x.deinit();
    var dx = try tensor(&provider, .f32, 32);
    defer dx.deinit();
    var input: [32]f32 = undefined;
    var reference: [32]f64 = undefined;
    for (&input, &reference, 0..) |*v, *d, i| {
        v.* = (@as(f32, @floatFromInt(i)) - 15) / 16;
        d.* = v.*;
    }
    try x.uploadBytes(std.mem.asBytes(&input));
    var seed = try tensor(&provider, .f32, 32);
    defer seed.deinit();
    try seed.uploadBytes(std.mem.asBytes(&@as([32]f32, @splat(1))));
    var router = try tensor(&provider, .i16, 64);
    defer router.deinit();
    var rw: [64]u16 = @splat(0);
    rw[0] = 0x3f80;
    rw[32] = 0xbf80;
    try router.uploadBytes(std.mem.asBytes(&rw));
    var bias = try tensor(&provider, .f32, 2);
    defer bias.deinit();
    try bias.uploadBytes(std.mem.asBytes(&[2]f32{ 0, 0 }));
    var scale = try tensor(&provider, .f32, 2);
    defer scale.deinit();
    try scale.uploadBytes(std.mem.asBytes(&[2]f32{ 1, 1 }));
    var denom = try scale.retainedView(0, 4, &.{1});
    defer denom.deinit();
    for ([_]bool{ true, false }) |fp4| {
        const row_bytes: usize = if (fp4) 16 else 32;
        const blocks: usize = if (fp4) 2 else 1;
        var gpu_weights: [4]Tensor = undefined;
        var allocated: usize = 0;
        defer for (gpu_weights[0..allocated]) |*w| w.deinit();
        for ([_]usize{ 64, 32 }, 0..) |out_width, k| {
            const n = 2 * out_width * row_bytes;
            const raw = try alloc.alloc(u8, n);
            defer alloc.free(raw);
            @memset(raw, 0);
            for (0..2) |e| for (0..out_width) |j| {
                const col = if (k == 0) j / 2 else j;
                const code: u8 = if (fp4)
                    (if (k == 1) (if (e == 0) @as(u8, 2) else 1) else if (e == 0) (if (j % 2 == 0) @as(u8, 2) else 4) else (if (j % 2 == 0) @as(u8, 10) else 2))
                else
                    (if (k == 1) (if (e == 0) @as(u8, 0x38) else 0x30) else if (e == 0) (if (j % 2 == 0) @as(u8, 0x38) else 0x40) else (if (j % 2 == 0) @as(u8, 0xb8) else 0x38));
                raw[(e * out_width + j) * row_bytes + (if (fp4) col / 2 else col)] = if (fp4 and col % 2 == 1) code << 4 else code;
            };
            gpu_weights[2 * k] = try tensor(&provider, .u8, raw.len);
            allocated += 1;
            try gpu_weights[2 * k].uploadBytes(raw);
            const scales = try alloc.alloc(u8, 2 * out_width * blocks);
            defer alloc.free(scales);
            @memset(scales, if (fp4) 0x38 else 127);
            gpu_weights[2 * k + 1] = try tensor(&provider, .u8, scales.len);
            allocated += 1;
            try gpu_weights[2 * k + 1].uploadBytes(scales);
        }
        var t = sequence.Tape.init(rt, true);
        defer t.deinit();
        try metal.beginFrame(rt);
        errdefer metal.cancelFrame(rt) catch {};
        try t.zero(&dx);
        const ffn: metal.RoutedBlockScaledFfn = .{ .rows = 1, .hidden = 32, .intermediate = 32, .experts = 2, .top_k = 2, .format = if (fp4) .nvfp4 else .mxfp8, .route_scale = 1, .gate_cap = 4, .up_cap = 3, .weight_after_projection = true };
        const y = try t.routed(.{ .v = &x, .g = &dx }, ffn, &router, &bias, .{ .values = &gpu_weights[0], .scales = &gpu_weights[1], .amax = if (fp4) &scale else null, .denominator = if (fp4) &denom else null }, .{ .values = &gpu_weights[2], .scales = &gpu_weights[3], .amax = if (fp4) &scale else null, .denominator = if (fp4) &denom else null });
        try t.copy(false, &seed, y.g.?, 1, 32, 32, 0, false, false);
        try t.backward();
        try metal.submitFrame(rt);
        try metal.waitFrame(rt);
        var grad: [32]f32 = undefined;
        try dx.downloadF32Into(&grad);
        for (grad, 0..) |got, i| {
            var hi = reference;
            var lo = reference;
            hi[i] += 1e-5;
            lo[i] -= 1e-5;
            try std.testing.expectApproxEqAbs((smallExpertSum(hi) - smallExpertSum(lo)) / 2e-5, @as(f64, got), 0.005);
        }
    }
}

test "Metal sequence tape preserves scaled BF16 scores before adding relative bias" {
    try built_architectures.skipUnless(.inkling2);
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    const seq = @import("finetune/sequence_metal_tape.zig");
    var provider = try Provider.create();
    defer provider.deinitOwned();
    const rt = provider.raw_decode_runtime.?;
    var t = seq.Tape.init(rt, false);
    defer t.deinit();
    const inputs = [_]f32{ 13, 1, 1, -1.125, 0, 0 };
    var data: [inputs.len]Tensor = undefined;
    var nodes: [inputs.len]seq.Value = undefined;
    var count: usize = 0;
    defer for (data[0..count]) |*x| x.deinit();
    for (inputs, &data, &nodes) |x, *buf, *v| {
        buf.* = try tensor(&provider, .f32, 1);
        count += 1;
        try buf.uploadBytes(std.mem.asBytes(&x));
        v.* = .{ .v = buf };
    }
    try metal.beginFrame(rt);
    errdefer metal.cancelFrame(rt) catch {};
    const out = try t.attention(nodes[0], nodes[1], nodes[2], nodes[3], nodes[4], nodes[5], .{ .rows = 1, .heads = 1, .groups = 1, .width = 1, .depth = 1, .scale = 1 / @sqrt(@as(f32, 128)) });
    try metal.submitFrame(rt);
    try metal.waitFrame(rt);
    var value: [1]f32 = undefined;
    try out.v.downloadF32Into(&value);
    // Eager BF16 gives probability 0.50390625. Fusing the multiply and
    // bias addition gives 0.5078125 and changes the gated context.
    try std.testing.expectEqual(@as(f32, 0.251953125), value[0]);
}

const built_architectures = @import("architectures/built.zig");
