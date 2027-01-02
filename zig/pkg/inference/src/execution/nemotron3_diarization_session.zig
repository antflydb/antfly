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

//! Managed, single-lane Nemotron 3 Diarization inference.
//!
//! The session exposes the two model operations the host-side speaker
//! analysis (`pipelines/speaker_analysis.zig`) drives, selected by the name of
//! the single input tensor:
//!
//! - `features` `[frames, mels]` (frames a multiple of the subsampling
//!   factor) to `embeds` `[frames / factor, hidden]`;
//! - `embeds` `[rows, hidden]` (speaker cache, FIFO and chunk) to `logits`
//!   `[rows * factor, speakers]`.
//!
//! The speaker cache and FIFO are request state and never live in the
//! session, so one loaded model serves every recording.

const std = @import("std");
const backends = @import("../backends/backends.zig");
const native = @import("../native_nemotron3_diarization.zig");
const model_config = @import("../models/nemotron3_diarization.zig");
const arch = @import("../architectures/nemotron3_diarization.zig");
const analysis = @import("../pipelines/speaker_analysis.zig");
const manifest = @import("../models/manifest.zig");
const PublishedArtifacts = @import("../registry/published_artifacts.zig").PublishedArtifacts;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const SessionShape = @import("../backends/session.zig");
const Session = backends.Session;
const Tensor = backends.Tensor;
const TensorInfo = backends.TensorInfo;
const Allocator = std.mem.Allocator;

pub fn supportsBackend(backend: backends.BackendType) bool {
    return switch (backend) {
        .native, .metal, .cuda => true,
        .wasm, .pjrt => false,
    };
}

/// Compatibility checks and loading must select the same single-file route.
pub fn checkpointPath(man: *const manifest.ModelManifest) ?[]const u8 {
    return switch (man.nativeWeightArtifactKind() orelse return null) {
        .safetensors => man.safetensors_path,
        .gguf => man.gguf_path,
        else => null,
    };
}

pub fn open(a: Allocator, io: ?std.Io, artifacts: *PublishedArtifacts, man: *const manifest.ModelManifest, backend_type: backends.BackendType, control: Control) !Session {
    try control.check();
    const backend: native.Backend = switch (backend_type) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .wasm, .pjrt => return error.UnsupportedBackend,
    };
    const weights_path = checkpointPath(man) orelse return error.UnsupportedNemotron3DiarizationWeights;
    // NVIDIA's Sortformer GGUF carries its configuration and may come alone.
    const parsed: ?model_config.Config = if (man.config_path) |config_path| parsed: {
        const config_bytes = try artifacts.readPath(config_path, 1 << 20);
        defer artifacts.allocator.free(config_bytes);
        const processor_bytes = if (man.processor_config_path orelse man.preprocessor_config_path) |processor|
            try artifacts.readPath(processor, 1 << 20)
        else
            null;
        defer if (processor_bytes) |bytes| artifacts.allocator.free(bytes);
        break :parsed try model_config.parseConfig(a, config_bytes, processor_bytes);
    } else if (man.gguf_path != null) null else return error.InvalidNemotron3DiarizationConfig;
    const self = try a.create(Owner);
    errdefer a.destroy(self);
    self.* = .{
        .model = try native.Model.loadCheckpoint(a, io, parsed, weights_path, backend),
        .backend_type = backend_type,
    };
    return .{ .ptr = self, .vtable = &vtable };
}

/// The model configuration of a diarization session, or null for any other
/// session.
pub fn config(session: Session) ?*const model_config.Config {
    if (session.vtable != &vtable) return null;
    return &owner(session.ptr).model.config;
}

/// The learned silence embedding of a diarization session.
pub fn silence(session: Session) ?[]const f32 {
    if (session.vtable != &vtable) return null;
    return owner(session.ptr).model.silence;
}

/// Speaker analysis operations running through `session` with `control`.
pub const Runner = struct {
    session: Session,
    control: Control,

    fn runOne(self: *Runner, allocator: Allocator, name: []const u8, values: []const f32, rows: usize, width: usize) ![]f32 {
        // One sequence of `rows`: the session layer reads the leading
        // dimension as a batch and sizes its workspace by batch times
        // sequence, so a `[rows, width]` input was admitted as `rows`
        // sequences of `rows` and a 30 s chunk asked for gigabytes.
        const inputs = [_]Tensor{Tensor.borrowFloat32(allocator, name, &.{ 1, @intCast(rows), @intCast(width) }, values)};
        const outputs = try self.session.runWithControl(&inputs, allocator, self.control);
        defer {
            for (outputs) |*tensor| tensor.deinit();
            allocator.free(outputs);
        }
        const out = outputs[0].asFloat32IfAligned() orelse return error.InvalidOutputShape;
        return allocator.dupe(f32, out);
    }

    fn embed(context: *anyopaque, allocator: Allocator, features: []const f32, frames: usize) anyerror![]f32 {
        const self: *Runner = @ptrCast(@alignCast(context));
        return self.runOne(allocator, "features", features, frames, features.len / @max(frames, 1));
    }

    fn step(context: *anyopaque, allocator: Allocator, embeds: []const f32, rows: usize) anyerror![]f32 {
        const self: *Runner = @ptrCast(@alignCast(context));
        return self.runOne(allocator, "embeds", embeds, rows, embeds.len / @max(rows, 1));
    }

    /// Analyzer backend borrowing this runner, which must outlive it.
    pub fn backend(self: *Runner) !analysis.Backend {
        return .{
            .context = self,
            .embed = embed,
            .step = .{ .context = self, .run = step },
            .silence = silence(self.session) orelse return error.UnsupportedSpeakerModel,
            .wake = wake,
            .embed_range = embedRange,
        };
    }

    /// A step's embeddings from PCM in one device forward
    /// (`native.Model.embedRange`), under the model's gate as `run` takes it.
    fn embedRange(context: *anyopaque, allocator: Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize) anyerror!?[]f32 {
        const self: *Runner = @ptrCast(@alignCast(context));
        if (self.session.vtable != &vtable) return null;
        const model_owner = owner(self.session.ptr);
        try self.control.lockWithPoll(&model_owner.gate, 250 * std.time.ns_per_us);
        defer model_owner.gate.unlock();
        try self.control.check();
        const result = try model_owner.model.embedRange(allocator, pcm, pcm_start, total, first, count);
        errdefer if (result) |values| allocator.free(values);
        try self.control.check();
        return result;
    }

    /// The model's device starts waking while the caller computes features.
    /// Skipped while another request runs the model: the device is awake.
    fn wake(context: *anyopaque) void {
        const self: *Runner = @ptrCast(@alignCast(context));
        if (self.session.vtable != &vtable) return;
        const model_owner = owner(self.session.ptr);
        if (!model_owner.gate.tryLock()) return;
        defer model_owner.gate.unlock();
        model_owner.model.wakeDevice();
    }
};

const Owner = struct {
    model: native.Model,
    backend_type: backends.BackendType,
    gate: std.atomic.Mutex = .unlocked,
};

fn owner(ptr: *anyopaque) *Owner {
    return @ptrCast(@alignCast(ptr));
}

const vtable: Session.VTable = .{
    .inputInfo = inputInfo,
    .outputInfo = outputInfo,
    .run = run,
    .runWithControl = runWithControl,
    .runGeometry = runGeometry,
    .backend = sessionBackend,
    .close = close,
};

fn sessionBackend(ptr: *anyopaque) backends.BackendType {
    return owner(ptr).backend_type;
}

fn close(ptr: *anyopaque) void {
    const self = owner(ptr);
    const allocator = self.model.allocator;
    self.model.deinit();
    allocator.destroy(self);
}

fn inputInfo(_: *anyopaque) []const TensorInfo {
    return &.{.{ .name = "embeds", .dtype = .f32, .shape = &.{ 1, -1, -1 } }};
}

fn outputInfo(_: *anyopaque) []const TensorInfo {
    return &.{.{ .name = "logits", .dtype = .f32, .shape = &.{ -1, -1 } }};
}

const Operation = enum { embed, step };

fn operation(c: model_config.Config, input: TensorInfo) !struct { op: Operation, rows: usize } {
    if (input.dtype != .f32 or input.shape.len != 3 or input.shape[0] != 1) return error.InvalidInputShape;
    const rows = std.math.cast(usize, input.shape[1]) orelse return error.InvalidInputShape;
    const width = std.math.cast(usize, input.shape[2]) orelse return error.InvalidInputShape;
    if (rows == 0) return error.InvalidInputShape;
    if (std.mem.eql(u8, input.name, "features")) {
        if (width != c.num_mel_bins) return error.InvalidInputShape;
        return .{ .op = .embed, .rows = rows };
    }
    if (std.mem.eql(u8, input.name, "embeds")) {
        if (width != c.hidden_size) return error.InvalidInputShape;
        return .{ .op = .step, .rows = rows };
    }
    return error.InvalidInputShape;
}

/// Run admission sizes a call from its single `[1, rows, width]` input.
fn runGeometry(ptr: *anyopaque, inputs: SessionShape.ShapeInputs, _: usize) !?SessionShape.RunGeometry {
    if (inputs.len() != 1) return error.InvalidInputShape;
    const self = owner(ptr);
    const input = inputs.get(0);
    const c = self.model.config;
    const selected = try operation(c, input);
    return try estimateRun(c, selected.op, selected.rows);
}

fn estimateRun(c: model_config.Config, op: Operation, rows: usize) !SessionShape.RunGeometry {
    const f32_bytes = @sizeOf(f32);
    const d: usize = c.hidden_size;
    switch (op) {
        .embed => {
            // Sortformer closes at the exact mel length. Each stride-2
            // convolution rounds up, including a partial final group.
            const groups = try std.math.divCeil(usize, rows, c.subsampling_factor);
            const output = try std.math.mul(usize, groups, d);
            const padded = try std.math.mul(usize, groups, c.subsampling_factor);
            var workspace = try std.math.add(usize, try std.math.mul(usize, padded, c.num_mel_bins), output);
            if (c.encoder == .sortformer) {
                // First convolution and its ReLU coexist. Subsequent
                // depthwise and pointwise stages use smaller maps.
                const spatial = try std.math.mul(usize, try std.math.divCeil(usize, rows, 2), try std.math.divCeil(usize, c.num_mel_bins, 2));
                const map = try std.math.mul(usize, spatial, c.sortformer.subsampling_conv_channels);
                workspace = try std.math.add(usize, workspace, try std.math.mul(usize, map, 2));
            }
            return .{ .sequence = groups, .output_bytes = try std.math.mul(usize, output, f32_bytes), .workspace_bytes = try std.math.mul(usize, workspace, f32_bytes) };
        },
        .step => {
            const frames = try std.math.mul(usize, rows, c.subsampling_factor);
            // Activations of one layer (QKV, attention context, MLP) plus the
            // dense score matrix per head, and the upsampled head.
            const activations = try std.math.mul(usize, rows, 6 * d + 2 * @as(usize, c.intermediate_size));
            const scores = try std.math.mul(usize, try std.math.mul(usize, rows, rows), c.num_attention_heads);
            const head = try std.math.mul(usize, frames, 3 * @as(usize, c.head_hidden_size) + c.num_speakers);
            return .{
                .sequence = rows,
                .output_bytes = try std.math.mul(usize, frames * c.num_speakers, f32_bytes),
                .workspace_bytes = try std.math.mul(usize, activations + scores + head, f32_bytes),
            };
        },
    }
}

fn run(ptr: *anyopaque, inputs: []const Tensor, a: Allocator) ![]Tensor {
    return runWithControl(ptr, inputs, a, .{ .native_call_policy = .in_process });
}

fn runWithControl(ptr: *anyopaque, inputs: []const Tensor, a: Allocator, control: Control) ![]Tensor {
    const self = owner(ptr);
    if (inputs.len != 1) return error.InvalidInputShape;
    const selected = try operation(self.model.config, (SessionShape.ShapeInputs{ .tensors = inputs }).get(0));
    const values = inputs[0].asFloat32IfAligned() orelse return error.InvalidInputShape;
    try control.lockWithPoll(&self.gate, 250 * std.time.ns_per_us);
    defer self.gate.unlock();
    try control.check();
    const c = self.model.config;
    const result, const name, const width: usize = switch (selected.op) {
        // Through the model's plan (`ANTFLY_INFERENCE_PLAN=0` runs eagerly):
        // a forward is then a few command frames instead of one submission
        // per operation, each waited for.
        .embed => .{ try self.model.embed(a, values, selected.rows), "embeds", c.hidden_size },
        .step => .{ try self.model.stepLogits(a, values, selected.rows), "logits", c.num_speakers },
    };
    errdefer a.free(result);
    try control.check();
    const output = try a.alloc(Tensor, 1);
    errdefer a.free(output);
    const shape = try a.dupe(i64, &.{ @intCast(result.len / width), @intCast(width) });
    output[0] = Tensor.adoptFloat32(a, name, shape, result);
    return output;
}

test "nemotron3 diarization admission grows with the step length" {
    try built_architectures.skipUnless(.parakeet);
    const c = model_config.Config{};
    const short = try estimateRun(c, .step, 64);
    const long = try estimateRun(c, .step, 684);
    // Attention grows quadratically; the rest of the step linearly.
    try std.testing.expect(long.workspace_bytes > 10 * short.workspace_bytes);
    try std.testing.expectEqual(@as(usize, 684 * 8 * 8 * 4), long.output_bytes);
    const embed = try estimateRun(c, .embed, 128);
    try std.testing.expectEqual(@as(usize, 16 * 512 * 4), embed.output_bytes);
}

test "nemotron3 diarization step is admitted as one sequence" {
    try built_architectures.skipUnless(.parakeet);
    const memory = @import("../runtime/tier/memory.zig");
    const c = model_config.Config{};
    // The offline profile's longest step: speaker cache, FIFO, chunk and
    // right context.
    const rows: usize = 684;
    const shape = [_]i64{ 1, rows, c.hidden_size };
    const selected = try operation(c, .{ .name = "embeds", .dtype = .f32, .shape = &shape });
    try std.testing.expectEqual(rows, selected.rows);
    const geometry = try estimateRun(c, selected.op, selected.rows);
    var controller = memory.AdmissionController{};
    const admission = SessionShape.RunAdmission{
        .controller = &controller,
        .backend_class = .gpu,
        .limits = .{},
        .static_workspace_bytes = 1,
        .check_live_memory = false,
        .model_profile = .{
            .hidden_size = c.hidden_size,
            .intermediate_size = c.intermediate_size,
            .attention_heads = c.num_attention_heads,
            .quadratic_attention = true,
        },
    };
    const amounts = try admission.estimateRequest(.{
        .batch = @intCast(shape[0]),
        .sequence = geometry.sequence,
        .input_bytes = rows * c.hidden_size * @sizeOf(f32),
        .output_bytes = geometry.output_bytes,
        .workspace_bytes = geometry.workspace_bytes,
    }, &.{});
    // Admitted as `rows` sequences of `rows`, the same step asked for 13 GiB.
    try std.testing.expect(amounts.backend_scratch_bytes < 256 * 1024 * 1024);
    try std.testing.expectError(error.InvalidInputShape, operation(c, .{ .name = "embeds", .dtype = .f32, .shape = &.{ @intCast(rows), c.hidden_size } }));
}

test "diarization session admits a partial Sortformer tail and budgets its convolution" {
    try built_architectures.skipUnless(.parakeet);
    const c = model_config.Config{ .encoder = .sortformer };
    for ([_]usize{ 1, 7, 8, 9, 17 }) |rows| {
        const selected = try operation(c, .{ .name = "features", .dtype = .f32, .shape = &.{ 1, @intCast(rows), c.num_mel_bins } });
        const geometry = try estimateRun(c, selected.op, selected.rows);
        try std.testing.expectEqual(arch.embedFrames(c, rows) * c.hidden_size * 4, geometry.output_bytes);
        const conv = ((rows + 1) / 2) * ((c.num_mel_bins + 1) / 2) * c.sortformer.subsampling_conv_channels;
        try std.testing.expect(geometry.workspace_bytes >= 2 * conv * 4);
    }
    try std.testing.expectError(error.InvalidInputShape, operation(c, .{ .name = "features", .dtype = .f32, .shape = &.{ 1, 7, 1 } }));
}

const built_architectures = @import("../architectures/built.zig");
