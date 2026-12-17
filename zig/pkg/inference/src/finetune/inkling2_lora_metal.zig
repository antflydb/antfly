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
const graph = @import("../architectures/inkling2_training_metal.zig");
const decoder = @import("../architectures/inkling2_decoder_metal.zig");
const ck = @import("../architectures/inkling2_checkpoint.zig");
const layout = @import("../architectures/inkling2_attention_weights.zig");
const metal = @import("../backends/metal_runtime.zig");
const Tensor = @import("../backends/metal_tensor.zig").MetalTensor;
const Provider = @import("../backends/metal_native_provider.zig").MetalNativeProvider;
const tape = @import("sequence_metal_tape.zig");
const Example = @import("inkling2_examples.zig").Example;
const writer = @import("safetensors_checkpoint.zig");
const st = @import("../models/safetensors.zig");
const a = std.heap.c_allocator;
pub const Options = struct { rank: u32, steps: u32, rate: f64, seed: u64, include_head: bool, save_state: bool, checkpoint_every: u32, resume_path: ?[]const u8, trace_dir: ?[]const u8 = null };
const modules = layout.adapter_count;
const count = modules * 2;
const Slot = struct { name: []const u8, shape: [2]usize, offset: usize, weight: Tensor, grad: Tensor };
const Flat = struct {
    values: Tensor,
    m: Tensor,
    v: Tensor,
    gradient: Tensor,
    fn deinit(f: *Flat) void {
        inline for (.{ "values", "m", "v", "gradient" }) |field| @field(f, field).deinit();
    }
};
fn allocate(provider: *Provider, n: usize) !Tensor {
    return Tensor.deviceAllocateTyped(a, provider.raw_decode_runtime.?, .f32, .shared, &.{std.math.cast(i32, n) orelse return error.InvalidShape});
}
fn sub(x: *Tensor, off: usize, n: usize) !Tensor {
    return x.retainedView(off * 4, n * 4, &.{@intCast(n)});
}
const Model = struct {
    program: graph.Forward,
    flat: Flat,
    slots: [count]Slot,
    names: [modules][]const u8,
    decoder: *decoder.Decoder,
    provider: *Provider,
    opts: Options,
    fn moduleCount(m: *const Model) usize {
        return modules - 1 + @as(usize, @intFromBool(m.opts.include_head));
    }
    fn active(m: *Model) []Slot {
        return m.slots[0 .. 2 * m.moduleCount()];
    }
    fn init(m: *Model, arena: std.mem.Allocator, dec: *decoder.Decoder, provider: *Provider, opts: Options) !void {
        m.program = try training.regions.routedVisit(arena, .forward);
        m.decoder = dec;
        m.provider = provider;
        m.opts = opts;
        var offset: usize = 0;
        const c = dec.text;
        for (0..m.moduleCount()) |i| {
            const projection = try layout.adapterProjection(arena, c, i);
            m.names[i] = projection.module;
            const input = projection.input;
            const output = projection.output;
            for ([_][2]usize{ .{ opts.rank, input }, .{ output, opts.rank } }, 0..) |dims, j| {
                const slot = &m.slots[2 * i + j];
                slot.shape = dims;
                slot.offset = offset;
                slot.name = try std.fmt.allocPrint(arena, "base_model.model.{s}.lora_{c}.weight", .{ m.names[i], @as(u8, if (j == 0) 'A' else 'B') });
                offset = try std.math.add(usize, offset, try std.math.mul(usize, dims[0], dims[1]));
            }
        }
        var created: usize = 0;
        const fields = .{ "values", "gradient", "m", "v" };
        errdefer inline for (fields, 0..) |f, i| {
            if (i < created) @field(m.flat, f).deinit();
        };
        inline for (fields) |f| {
            @field(m.flat, f) = try allocate(provider, offset);
            created += 1;
        }
        const host = try a.alloc(f32, offset);
        defer a.free(host);
        @memset(host, 0);
        inline for (.{ "gradient", "m", "v" }) |f| try @field(m.flat, f).uploadBytes(std.mem.sliceAsBytes(host));
        var initialized: usize = 0;
        errdefer for (m.slots[0..initialized]) |*s| {
            s.weight.deinit();
            s.grad.deinit();
        };
        var rng = std.Random.DefaultPrng.init(opts.seed);
        for (m.active(), 0..) |*s, i| {
            const n = s.shape[0] * s.shape[1];
            s.weight = try sub(&m.flat.values, s.offset, n);
            s.grad = sub(&m.flat.gradient, s.offset, n) catch |err| {
                s.weight.deinit();
                return err;
            };
            initialized += 1;
            if (i % 2 == 0) {
                const bound = 1 / @sqrt(@as(f32, @floatFromInt(s.shape[1])));
                for (host[s.offset..][0..n]) |*v| v.* = (2 * rng.random().float(f32) - 1) * bound;
            }
        }
        try m.flat.values.uploadBytes(std.mem.sliceAsBytes(host));
        for (0..m.moduleCount()) |i| {
            var left = try m.slots[2 * i].weight.retainedCopy();
            errdefer left.deinit();
            const dest = if (i == modules - 1) &dec.endpoints.adapter else &dec.layers[i / 4].attention.adapters[i % 4];
            dest.* = .{ .a = left, .b = try m.slots[2 * i + 1].weight.retainedCopy(), .scale = 1 };
        }
    }
    fn deinit(m: *Model) void {
        for (m.active()) |*s| {
            s.grad.deinit();
            s.weight.deinit();
        }
        m.flat.deinit();
    }
    fn bindings(m: *Model) graph.Parameters {
        var p: graph.Parameters = .{ .program = &m.program };
        for (0..m.moduleCount()) |i| {
            const x = &m.slots[2 * i];
            const y = &m.slots[2 * i + 1];
            const f: graph.Factors = .{ .a = .{ .v = &x.weight, .g = &x.grad }, .b = .{ .v = &y.weight, .g = &y.grad } };
            if (i == modules - 1) p.head = f else p.attention[i / 4][i % 4] = f;
        }
        return p;
    }
    fn evaluate(m: *Model, examples: []const Example) !?f64 {
        if (examples.len == 0) return null;
        var total: f64 = 0;
        var n: usize = 0;
        const factors = m.bindings();
        for (examples) |e| {
            total += try graph.run(m.decoder, &factors, e.inputs, e.targets, false, null, null) * @as(f64, @floatFromInt(e.targets.len));
            n += e.targets.len;
        }
        return total / @as(f64, @floatFromInt(n));
    }
    fn step(m: *Model, e: Example, step_number: u32, per_token: ?[]f32, captured_gradient: ?[]f32) !f64 {
        var t = tape.Tape.init(m.decoder.runtime, false);
        defer t.deinit();
        var region = UpdateRegion{ .model = m, .tape_state = &t, .example = e, .step_number = step_number, .per_token = per_token, .captured_gradient = captured_gradient };
        return (try training.Update.single(&region)).loss;
    }
};

const training = @import("ml").graph.training;
const UpdateRegion = struct {
    model: *Model,
    tape_state: *tape.Tape,
    example: Example,
    step_number: u32,
    per_token: ?[]f32,
    captured_gradient: ?[]f32,

    pub fn lossAndVjp(self: *@This(), _: usize) !f64 {
        const m = self.model;
        {
            try metal.beginFrame(m.decoder.runtime);
            errdefer metal.cancelFrame(m.decoder.runtime) catch {};
            try self.tape_state.zero(&m.flat.gradient);
            try metal.submitFrame(m.decoder.runtime);
            try metal.waitFrame(m.decoder.runtime);
        }

        return graph.run(m.decoder, &m.bindings(), self.example.inputs, self.example.targets, true, self.per_token, null);
    }
    pub fn reduce(_: *@This(), comptime op: training.Reduction) !void {
        if (op != .mean) @compileError("expected per-conversation mean");
        // Single-rank Metal already holds the complete gradient.
    }
    pub fn norm(self: *@This()) !f64 {
        const m = self.model;
        var sums = try allocate(m.provider, 1);
        defer sums.deinit();
        const g = m.flat.gradient;
        if (!try metal.decoderRuntimeTrainingSumSquaresManyF32(m.provider, &.{g}, &.{g.elemCount()}, sums)) return error.MetalGradientNormUnavailable;
        var squared: [1]f32 = undefined;
        try sums.downloadF32Into(&squared);
        if (!std.math.isFinite(squared[0]) or squared[0] <= 0) return error.InvalidTrainingGradient;
        if (self.captured_gradient) |out| try g.downloadF32Into(out);

        return @sqrt(@as(f64, squared[0]));
    }
    pub fn apply(self: *@This()) !void {
        const m = self.model;
        const t = self.tape_state;
        try metal.beginFrame(t.rt);
        errdefer metal.cancelFrame(t.rt) catch {};
        try t.adamStep(&m.flat.values, &m.flat.gradient, &m.flat.m, &m.flat.v, m.opts.rate, self.step_number);
        try metal.submitFrame(t.rt);
        try metal.waitFrame(t.rt);
    }
};
const training_version = "metal-sequence-routed-lora-v10";

fn metadata(dec: *const ck.Checkpoint, examples: []const Example, opts: Options) ![32]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(training_version);
    hash.update(&.{@intFromBool(metal.isM4Max())});
    hash.update(std.mem.asBytes(&opts.include_head));
    hash.update(std.mem.asBytes(&opts.rate));
    hash.update(std.mem.asBytes(&opts.rank));
    hash.update(std.mem.asBytes(&opts.seed));
    const config = try std.json.Stringify.valueAlloc(a, dec.config.value, .{});
    defer a.free(config);
    hash.update(std.mem.asBytes(&config.len));
    hash.update(config);
    // The checkpoint reader uses random page advice for routed inference.
    // Switch to sequential reads just for the full optimizer identity scan.
    const bytes = dec.reader.file_bytes;
    var advice = @import("../util/c_file.zig").MmapRegion.SequentialRead.begin(bytes, bytes);
    defer advice.deinit();
    hash.update(bytes);
    for (examples) |e| {
        hash.update(std.mem.asBytes(&e.inputs.len));
        hash.update(std.mem.sliceAsBytes(e.inputs));
        hash.update(std.mem.asBytes(&e.targets.len));
        hash.update(std.mem.sliceAsBytes(e.targets));
    }
    var out: [32]u8 = undefined;
    hash.final(&out);
    return out;
}
const state_names = .{ "values", "m", "v" };
fn restore(arena: std.mem.Allocator, io: std.Io, path: []const u8, m: *Model, digest: [32]u8) !u32 {
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, path, arena);
    var reader = try st.MMapReader.openFileAbsoluteLimited(a, absolute, 8192 + 3 * m.flat.values.deviceByteLen(), 8192);
    defer reader.deinit();
    try st.validateReader(a, &reader);
    const progress = reader.header.tensors.get("progress") orelse return error.InvalidTrainingState;
    if (progress.dtype != .f32 or progress.shape.len != 1 or progress.shape[0] != 33) return error.InvalidTrainingState;
    const meta = try reader.rawTensorBytes("progress");
    if (meta.len != 33 * 4 or @intFromPtr(meta.ptr) % 4 != 0 or reader.header.tensors.count() != 4) return error.InvalidTrainingState;
    const data = std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(meta)));
    const steps = data[0];
    if (!std.math.isFinite(steps) or steps < 1 or steps >= @as(f32, @floatFromInt(m.opts.steps)) or steps != @trunc(steps)) return error.InvalidTrainingState;
    for (data[1..], digest) |v, b| if (v != @as(f32, @floatFromInt(b))) return error.TrainingStateMismatch;
    inline for (state_names) |name| {
        const desc = reader.header.tensors.get(name) orelse return error.InvalidTrainingState;
        if (desc.dtype != .f32 or desc.shape.len != 1 or desc.shape[0] != m.flat.values.elemCount()) return error.InvalidTrainingState;
        const raw = try reader.rawTensorBytes(name);
        if (@intFromPtr(raw.ptr) % 4 != 0 or raw.len != m.flat.values.deviceByteLen()) return error.InvalidTrainingState;
        for (std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(raw)))) |v| if (!std.math.isFinite(v) or (comptime std.mem.eql(u8, name, "v")) and v < 0) return error.InvalidTrainingState;
        try @field(m.flat, name).uploadBytes(raw);
    }
    return @intFromFloat(steps);
}
fn saveState(arena: std.mem.Allocator, path: []const u8, m: *Model, step: u32, digest: [32]u8) !void {
    var progress: [33]f32 = undefined;
    progress[0] = @floatFromInt(step);
    for (progress[1..], digest) |*p, b| p.* = @floatFromInt(b);
    var out: [4]writer.NamedTensor = undefined;
    out[0] = .{ .name = "progress", .data = &progress, .shape = &.{33} };
    const shape = [_]usize{m.flat.values.elemCount()};
    inline for (state_names, 1..) |name, i| {
        const data = try arena.alloc(f32, shape[0]);
        try @field(m.flat, name).downloadF32Into(data);
        out[i] = .{ .name = name, .data = data, .shape = &shape };
    }
    try writer.saveControlled(a, path, &out, null, true);
}
fn saveTraceFactors(dir: std.Io.Dir, io: std.Io, m: *Model, values: []const f32, name: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const arena_alloc = arena.allocator();
    var storage: [count]writer.NamedTensor = undefined;
    const entries = storage[0..m.active().len];
    for (m.active(), entries) |*slot, *entry| entry.* = .{ .name = slot.name, .shape = &slot.shape, .data = values[slot.offset..][0 .. slot.shape[0] * slot.shape[1]] };
    const root = try dir.realPathFileAlloc(io, ".", arena_alloc);
    try writer.saveControlled(a, try std.fs.path.join(arena_alloc, &.{ root, name }), entries, null, true);
}
pub fn train(io: std.Io, source: *ck.Checkpoint, provider: *Provider, base: []const u8, output: []const u8, examples: []const Example, evaluation: []const Example, opts: Options) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const digest = if (opts.save_state or opts.checkpoint_every != 0 or opts.resume_path != null) blk: {
        std.debug.print("checking optimizer checkpoint identity\n", .{});
        break :blk try metadata(source, examples, opts);
    } else @as([32]u8, @splat(0));
    std.debug.print("loading native Metal decoder\n", .{});
    var dec = try decoder.Decoder.loadForTraining(a, provider.raw_decode_runtime.?, source);
    defer dec.deinit();
    var m: Model = undefined;
    try m.init(scratch, &dec, provider, opts);
    defer m.deinit();
    const start = if (opts.resume_path) |path| try restore(scratch, io, path, &m, digest) else 0;
    const cwd = std.Io.Dir.cwd();
    const checkpoints = if (opts.checkpoint_every > 0) blk: {
        const path = try std.fmt.allocPrint(scratch, "{s}.checkpoints", .{output});
        try cwd.createDir(io, path, .default_dir);
        break :blk path;
    } else null;
    var trace = if (opts.trace_dir) |path| blk: {
        try cwd.createDir(io, path, .default_dir);
        break :blk try cwd.openDir(io, path, .{});
    } else null;
    defer if (trace) |*dir| dir.close(io);
    const trace_values = if (trace != null) try scratch.alloc(f32, m.flat.values.elemCount()) else null;
    if (trace) |dir| {
        try m.flat.values.downloadF32Into(trace_values.?);
        try saveTraceFactors(dir, io, &m, trace_values.?, "initial.safetensors");
        try dir.writeFile(io, .{ .sub_path = "fixture.json", .data = try std.json.Stringify.valueAlloc(scratch, examples, .{}) });
    }
    const before = try m.evaluate(examples);
    const eval_before = try m.evaluate(evaluation);
    std.debug.print("initial training NLL {d:.6}\n", .{before.?});
    const step_seconds = try scratch.alloc(f64, opts.steps - start);
    for (start..opts.steps, step_seconds) |i, *elapsed| {
        const e = examples[i % examples.len];
        const nll = if (trace != null) try a.alloc(f32, e.targets.len) else null;
        defer if (nll) |out| a.free(out);
        const tick = @import("antfly_platform").time.monotonicNs();
        const loss = try m.step(e, @intCast(i + 1), nll, trace_values);
        elapsed.* = @as(f64, @floatFromInt(@import("antfly_platform").time.monotonicNs() - tick)) / 1e9;
        std.debug.print("step {d} loss {d:.6} in {d:.3}s\n", .{ i + 1, loss, elapsed.* });
        if (trace) |dir| {
            var name_buf: [64]u8 = undefined;
            try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&name_buf, "nll-{d}.f32", .{i + 1}), .data = std.mem.sliceAsBytes(nll.?) });
            try saveTraceFactors(dir, io, &m, trace_values.?, try std.fmt.bufPrint(&name_buf, "gradient-{d}.safetensors", .{i + 1}));
        }
        if (checkpoints) |dir| if ((i + 1) % opts.checkpoint_every == 0) {
            var local = std.heap.ArenaAllocator.init(a);
            defer local.deinit();
            const alloc = local.allocator();
            const path = try std.fmt.allocPrint(alloc, "{s}/step-{d:0>8}.safetensors", .{ dir, i + 1 });
            const tmp = try std.fmt.allocPrint(alloc, "{s}.tmp", .{path});
            errdefer cwd.deleteFile(io, tmp) catch {};
            try saveState(alloc, tmp, &m, @intCast(i + 1), digest);
            try std.Io.Dir.renamePreserve(cwd, tmp, cwd, path, io);
        };
    }
    const after = try m.evaluate(examples);
    const eval_after = try m.evaluate(evaluation);
    var nonce: [16]u8 = undefined;
    try std.Io.randomSecure(io, &nonce);
    const stage = try std.fmt.allocPrint(scratch, "{s}.{s}.tmp", .{ output, std.fmt.bytesToHex(nonce, .lower) });
    try cwd.createDir(io, stage, .default_dir);
    errdefer cwd.deleteDir(io, stage) catch {};
    var dir = try cwd.openDir(io, stage, .{});
    defer dir.close(io);
    errdefer for ([_][]const u8{ "adapter_model.safetensors", "adapter_config.json", "training_state.safetensors", "result.json" }) |file| dir.deleteFile(io, file) catch {};
    const path = try std.fs.path.join(scratch, &.{ stage, "adapter_model.safetensors" });
    const data = try scratch.alloc(f32, m.flat.values.elemCount());
    try m.flat.values.downloadF32Into(data);
    var storage: [count]writer.NamedTensor = undefined;
    const named = storage[0..m.active().len];
    var changed: usize = 0;
    for (m.active(), named, 0..) |*slot, *dest, i| {
        const payload = data[slot.offset..][0 .. slot.shape[0] * slot.shape[1]];
        var nonzero = false;
        for (payload) |v| {
            if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
            nonzero = nonzero or v != 0;
        }
        if (i % 2 == 1 and nonzero) changed += 1;
        dest.* = .{ .name = slot.name, .shape = &slot.shape, .data = payload };
    }
    try writer.saveControlled(a, path, named, null, true);
    const absolute = try cwd.realPathFileAlloc(io, path, scratch);
    var reader = try st.MMapReader.openFileAbsolute(a, absolute);
    defer reader.deinit();
    for (m.active(), named) |*slot, item| {
        const bytes = try reader.rawTensorBytes(item.name);
        if (!std.mem.eql(u8, std.mem.sliceAsBytes(item.data), bytes)) return error.AdapterRoundTripMismatch;
        try slot.weight.uploadBytes(bytes);
    }
    if (after != try m.evaluate(examples) or eval_after != try m.evaluate(evaluation)) return error.AdapterRoundTripMismatch;
    if (opts.save_state) try saveState(scratch, try std.fs.path.join(scratch, &.{ stage, "training_state.safetensors" }), &m, opts.steps, digest);
    try dir.writeFile(io, .{ .sub_path = "adapter_config.json", .data = try std.json.Stringify.valueAlloc(scratch, .{
        .base_model_name_or_path = base,
        .peft_type = "LORA",
        .task_type = "CAUSAL_LM",
        .inference_mode = true,
        .r = opts.rank,
        .lora_alpha = opts.rank,
        .lora_dropout = 0.0,
        .bias = "none",
        .target_modules = m.names[0..m.moduleCount()],
    }, .{ .whitespace = .indent_2 }) });
    var train_inputs: usize = 0;
    var train_targets: usize = 0;
    for (examples) |example| {
        train_inputs += example.inputs.len;
        train_targets += example.targets.len;
    }
    try dir.writeFile(io, .{ .sub_path = "result.json", .data = try std.json.Stringify.valueAlloc(scratch, .{
        .targets = if (opts.include_head) @as([]const u8, "all") else "attention",
        .backend = "metal",
        .training_version = training_version,
        .target_modules = m.moduleCount(),
        .nonzero_b_factors = changed,
        .steps = opts.steps,
        .resumed_steps = start,
        .rank = opts.rank,
        .seed = opts.seed,
        .learning_rate = opts.rate,
        .train_examples = examples.len,
        .step_seconds = step_seconds,
        .training_input_tokens = train_inputs,
        .training_supervised_tokens = train_targets,
        .eval_examples = evaluation.len,
        .train_nll_before = before,
        .train_nll_after = after,
        .eval_nll_before = eval_before,
        .eval_nll_after = eval_after,
        .adapter_reload_exact = true,
    }, .{ .whitespace = .indent_2 }) });
    try std.Io.Dir.renamePreserve(cwd, stage, cwd, output, io);
}
