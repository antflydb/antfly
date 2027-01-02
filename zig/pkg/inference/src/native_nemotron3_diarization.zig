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

//! Native Nemotron 3 Diarization: model directory discovery, loading and
//! whole-recording diarization.
//!
//! A model directory is the Hugging Face `transformers` export
//! (`config.json`, `processor_config.json`, `model.safetensors`).

const std = @import("std");
const platform = @import("antfly_platform");
const plan_mod = @import("plan/root.zig");
const log_mel_graph = @import("pipelines/log_mel_graph.zig");
const c_file = @import("util/c_file.zig");
const model_config = @import("models/nemotron3_diarization.zig");
const arch = @import("architectures/nemotron3_diarization.zig");
const sortformer = @import("architectures/sortformer.zig");
const renamed_store = @import("models/renamed_tensor_store.zig");
const gguf_metadata = @import("gguf/metadata.zig");
const features_mod = @import("pipelines/parakeet_features.zig");
const diarization = @import("pipelines/speaker_diarization.zig");
const audio = @import("pipelines/audio.zig");
const analysis = @import("pipelines/speaker_analysis.zig");
const native = @import("ops/native_compute.zig");
const build_options = @import("build_options");
const compute_factory = @import("backends/compute_factory.zig");
const ops = @import("ops/ops.zig");
const MetalWeights = if (build_options.enable_metal) @import("ops/gpu_hosted_store.zig").WeightStore else void;
const MetalCompute = if (build_options.enable_metal) @import("ops/metal_compute.zig").MetalCompute else void;
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;
const tensor_store_mod = @import("models/tensor_store.zig");

pub const Config = model_config.Config;
pub const ProfileName = model_config.ProfileName;
pub const Result = diarization.Result;

/// Whether `model_dir/config.json` names a Nemotron 3 Diarization checkpoint.
pub fn isModelDir(allocator: std.mem.Allocator, model_dir: []const u8) bool {
    const path = std.fs.path.join(allocator, &.{ model_dir, "config.json" }) catch return false;
    defer allocator.free(path);
    const bytes = c_file.readFile(allocator, path) catch return false;
    defer allocator.free(bytes);
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch return false;
    defer parsed.deinit();
    if (parsed.value != .object) return false;
    const model_type = parsed.value.object.get("model_type") orelse return false;
    return model_type == .string and model_config.isNemotron3DiarizationModel(model_type.string);
}

pub fn loadConfig(allocator: std.mem.Allocator, model_dir: []const u8) !Config {
    const config_path = try std.fs.path.join(allocator, &.{ model_dir, "config.json" });
    defer allocator.free(config_path);
    const config_bytes = try c_file.readFile(allocator, config_path);
    defer allocator.free(config_bytes);
    const processor_path = try std.fs.path.join(allocator, &.{ model_dir, "processor_config.json" });
    defer allocator.free(processor_path);
    const processor = c_file.readFile(allocator, processor_path) catch null;
    defer if (processor) |bytes| allocator.free(bytes);
    return model_config.parseConfig(allocator, config_bytes, processor);
}

pub const Backend = enum { native, metal, cuda };

const BackendOwner = union(Backend) {
    native: *native.WeightStore,
    metal: *MetalWeights,
    cuda: *CudaCompute,

    fn deinit(self: BackendOwner, allocator: std.mem.Allocator, backend: ops.ComputeBackend) void {
        switch (self) {
            .native => |store| {
                backend.deinit();
                store.deinitOwned();
                allocator.destroy(store);
            },
            .metal => |store| if (comptime build_options.enable_metal) {
                backend.deinit();
                compute_factory.closeMetalWeights(allocator, store);
                allocator.destroy(store);
            },
            .cuda => |compute| if (comptime build_options.enable_cuda) {
                compute_factory.closeCuda(allocator, compute);
            },
        }
    }
};

/// A loaded model and its backend. One caller diarizes at a time.
pub const Model = struct {
    allocator: std.mem.Allocator,
    config: Config,
    backend_owner: BackendOwner,
    compute: ops.ComputeBackend,
    silence: []f32,
    weight_bytes: usize,
    /// Plan execution for the embedding and step forwards
    /// (`plan/compute.zig`), keyed by their row counts: their only route
    /// (`Session.initRequired`).
    session: plan_mod.Session,
    /// What the backend allocates from: `arena`, or `allocator`.
    backend_allocator: std.mem.Allocator,
    arena: ?*plan_mod.Arena,
    /// The log-mel front end as backend operators, when forwards start
    /// from PCM on the device (`deviceFrontend`).
    frontend: ?log_mel_graph.Frontend = null,
    /// The encoder's checkpoint-only state for steps through the plan
    /// (`session.forward`).
    planned_caches: arch.EncoderCaches,

    /// Load `model.safetensors`, or else the directory's GGUF export.
    pub fn load(allocator: std.mem.Allocator, io: ?std.Io, model_dir: []const u8, backend: Backend) !Model {
        // NVIDIA's Sortformer GGUF carries its configuration; it may come alone.
        const config: ?Config = loadConfig(allocator, model_dir) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        const weights_path = try weightsPathAlloc(allocator, model_dir);
        defer allocator.free(weights_path);
        return loadCheckpoint(allocator, io, config, weights_path, backend);
    }

    /// Load a parsed configuration's checkpoint: the `transformers`
    /// safetensors file, or NVIDIA's GGUF export (`.gguf`), whose quantized
    /// linears stay quantized where the backend runs them so. Without a
    /// configuration, the GGUF's Sortformer metadata supplies it.
    pub fn loadCheckpoint(allocator: std.mem.Allocator, io: ?std.Io, parsed_config: ?Config, weights_path: []const u8, backend: Backend) !Model {
        const raw_store = if (std.mem.endsWith(u8, weights_path, ".gguf"))
            (try tensor_store_mod.GgufStore.initAbsolute(allocator, weights_path)).tensorStore()
        else
            (try tensor_store_mod.SafetensorsStore.initAbsolute(allocator, weights_path)).tensorStore();
        var source: ?tensor_store_mod.TensorStore = raw_store;
        defer if (source) |store| store.deinit();
        var config = parsed_config orelse blk: {
            const file = raw_store.ggufFile() orelse return error.InvalidNemotron3DiarizationConfig;
            break :blk try model_config.sortformerFromMetadata(gguf_metadata.View.init(file));
        };

        const store_names = try tensorNames(allocator, raw_store);
        defer {
            for (store_names) |name| allocator.free(name);
            allocator.free(store_names);
        }
        const Names = struct {
            fn contains(items: []const []const u8, required: []const u8) bool {
                for (items) |name| if (std.mem.eql(u8, name, required)) return true;
                return false;
            }
        };
        var tensor_store = raw_store;
        var names = store_names;
        var model_names: ?[][]const u8 = null;
        defer if (model_names) |list| {
            for (list) |name| allocator.free(name);
            allocator.free(list);
        };
        if (config.encoder == .sortformer) {
            // The FastConformer reads Parakeet's tensor names.
            config.layout = .nemo;
            config.sortformer.key_bias = sortformer.hasKeyBias(store_names, Names.contains);
            try sortformer.validateWeights(config, store_names, Names.contains);
            model_names = try sortformerModelNames(allocator, store_names);
            names = model_names.?;
            source = null;
            tensor_store = try renamed_store.RenamedStore.init(allocator, raw_store, sortformer.storeName);
            source = tensor_store;
        } else {
            config.layout = arch.detectLayout(names, Names.contains);
            try arch.validateWeights(config, names, Names.contains);
        }
        // Host tensors of a planned forward live in one planned arena.
        const arena: ?*plan_mod.Arena = if (backend == .native) try plan_mod.Arena.create(allocator) else null;
        errdefer if (arena) |active| active.destroy();
        const backend_allocator = if (arena) |active| active.allocator() else allocator;
        const opened = switch (backend) {
            .native => try openNative(backend_allocator, io, tensor_store, &source, names),
            .metal => try openMetal(allocator, io, &source, names),
            .cuda => blk: {
                @import("native_parakeet.zig").readAheadCheckpoint(allocator, weights_path);
                break :blk try openCuda(allocator, tensor_store, names);
            },
        };
        errdefer opened.owner.deinit(backend_allocator, opened.compute);
        const silence = try arch.silenceEmbedding(&opened.compute, allocator, config);
        errdefer allocator.free(silence);
        var frontend: ?log_mel_graph.Frontend = if (deviceFrontend(opened.compute.kind()))
            try log_mel_graph.Frontend.init(&opened.compute, allocator, featureConfigOf(config))
        else
            null;
        errdefer if (frontend) |*active| active.deinit(&opened.compute);
        return .{
            .frontend = frontend,
            .allocator = allocator,
            .config = config,
            .backend_owner = opened.owner,
            .compute = opened.compute,
            .silence = silence,
            .weight_bytes = opened.weight_bytes,
            .session = try plan_mod.Session.initRequired(allocator, opened.compute, arena),
            .planned_caches = arch.EncoderCaches.init(allocator),
            .backend_allocator = backend_allocator,
            .arena = arena,
        };
    }

    const OpenedBackend = struct { owner: BackendOwner, compute: ops.ComputeBackend, weight_bytes: usize };

    fn openNative(allocator: std.mem.Allocator, io: ?std.Io, tensor_store: tensor_store_mod.TensorStore, source: *?tensor_store_mod.TensorStore, names: []const []const u8) !OpenedBackend {
        const store = try allocator.create(native.WeightStore);
        errdefer allocator.destroy(store);
        store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
        store.tensor_store = source.*;
        source.* = null;
        errdefer store.deinitOwned();
        var weight_bytes: usize = 0;
        for (names) |name| {
            var ref = try tensor_store.describeTensor(allocator, name);
            defer ref.deinit(allocator);
            weight_bytes += ref.byte_len;
            var loaded = try tensor_store.loadTensorRef(&ref);
            errdefer loaded.deinit();
            const key = try allocator.dupe(u8, name);
            errdefer allocator.free(key);
            try store.resident_weights.put(allocator, key, loaded);
        }
        const cb = try compute_factory.createNative(allocator, store, null, io, .{ .prepare_native_weight_matrices = false });
        const compute: *native.NativeCompute = @ptrCast(@alignCast(cb.ptr));
        // The weights outlive the backend and only linears read matrices, so
        // they are packed once rather than on every step.
        compute.prepack_matrix_weights = true;
        return .{ .owner = .{ .native = store }, .compute = cb, .weight_bytes = weight_bytes };
    }

    fn openMetal(allocator: std.mem.Allocator, io: ?std.Io, source: *?tensor_store_mod.TensorStore, names: []const []const u8) !OpenedBackend {
        if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
        const store = try allocator.create(MetalWeights);
        errdefer allocator.destroy(store);
        const tensor_store = source.*.?;
        store.* = .{
            .allocator = allocator,
            .prefix = "",
            .lazy_weights = .empty,
            .tensor_store = tensor_store,
            .f32_weight_borrow = .canonical_mapped,
        };
        source.* = null;
        errdefer compute_factory.closeMetalWeights(allocator, store);
        var weight_bytes: usize = 0;
        for (names) |name| {
            var ref = try tensor_store.describeTensor(allocator, name);
            errdefer ref.deinit(allocator);
            const key = try allocator.dupe(u8, name);
            errdefer allocator.free(key);
            try store.lazy_weights.put(allocator, key, .{ .tensor_ref = ref });
            weight_bytes += ref.byte_len;
        }
        store.resident_weight_estimate_bytes = weight_bytes;
        try compute_factory.initializeMetalWeightPrefetch(allocator, store, false);
        const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{ .require_f32_linears = true, .prefer_vendor_batched_f32 = true, .f32_tensor_attention = true, .dense_conv1d = true });
        const compute: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
        compute.upload_f32_inputs = true;
        compute.setUnwaitedUploads(true);
        return .{ .owner = .{ .metal = store }, .compute = cb, .weight_bytes = weight_bytes };
    }

    fn openCuda(allocator: std.mem.Allocator, tensor_store: tensor_store_mod.TensorStore, names: []const []const u8) !OpenedBackend {
        if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
        const compute = try allocator.create(CudaCompute);
        errdefer allocator.destroy(compute);
        try compute.initInPlace(allocator);
        errdefer compute.deinit();
        compute.wide_f32_vendor = true;
        // The encoder's projections take TF32 tensor cores where the device
        // has them.
        compute.tf32_projections = compute.ctx.info.compute_major >= 8;
        // The subsampling's pointwise convolutions as channel-major F32 GEMMs.
        compute.pointwise_conv_vendor = true;
        // Relative attention reads the token-major projections in place.
        compute.token_major_relative_attention = true;
        try compute.enableGraphBlas(false);
        var weight_bytes: usize = 0;
        for (names) |name| {
            var ref = try tensor_store.describeTensor(allocator, name);
            defer ref.deinit(allocator);
            var loaded = try tensor_store.loadTensorRef(&ref);
            defer loaded.deinit();
            const key = try allocator.dupe(u8, name);
            try compute.insertWeightFromLoaded(key, &loaded);
            weight_bytes += ref.byte_len;
        }
        return .{ .owner = .{ .cuda = compute }, .compute = compute.computeBackend(), .weight_bytes = weight_bytes };
    }

    pub fn deinit(self: *Model) void {
        self.planned_caches.deinit(&self.session.forward, self.allocator);
        self.session.deinit();
        if (self.frontend) |*frontend| frontend.deinit(&self.compute);
        self.allocator.free(self.silence);
        self.backend_owner.deinit(self.backend_allocator, self.compute);
        if (self.arena) |arena| arena.destroy();
    }

    pub fn featureConfig(self: *const Model) features_mod.LogMelConfig {
        return featureConfigOf(self.config);
    }

    fn featureConfigOf(config: Config) features_mod.LogMelConfig {
        return .{
            .sampling_rate = config.sampling_rate,
            .n_fft = config.n_fft,
            .win_length = config.win_length,
            .hop_length = config.hop_length,
            .num_mel_bins = config.num_mel_bins,
            .preemphasis = config.preemphasis,
            .normalize = false,
        };
    }

    /// Whether planned whole-recording forwards start from PCM on the backend.
    /// Device backends do; a host backend keeps its FFT, which is cheaper
    /// than the front end's matrix DFT.
    fn deviceFrontend(kind: ops.BackendKind) bool {
        return switch (kind) {
            .metal, .cuda, .webgpu => true,
            else => false,
        };
    }

    pub const Embedded = struct {
        data: []f32,
        /// Log-mel frames the embeddings came from.
        frames: usize,
    };

    /// Encoder input embeddings of mono PCM: the log-mel front end and the
    /// embedding as one forward on the backend, keyed by the sample count.
    /// Without a device front end the features are computed on the host.
    pub fn embedPcm(self: *Model, allocator: std.mem.Allocator, samples: []const f32) !Embedded {
        if (self.frontend) |*frontend| {
            const frames = frontend.frames(samples.len);
            const Pcm = struct {
                model: *Model,
                allocator: std.mem.Allocator,
                samples: []const f32,
                frames: usize,

                pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
                    // The front end's constants live on the wrapped backend.
                    const session = &f.model.session;
                    const local = try f.model.frontend.?.viewed(session, plan_mod.Session.view);
                    const features = try local.features(cb, f.allocator, f.samples);
                    defer cb.free(features);
                    return arch.embedTensor(cb, f.allocator, f.model.config, features, f.frames);
                }
                pub fn discard(f: @This(), result: []f32) void {
                    f.allocator.free(result);
                }
            };
            if (self.session.run(plan_mod.key("diarization-pcm", &.{samples.len}), Pcm, Pcm{ .model = self, .allocator = allocator, .samples = samples, .frames = frames })) |data| {
                return .{ .data = data, .frames = frames };
            } else |err| switch (err) {
                error.OutOfMemory, error.AudioTooShort, error.InvalidAudioSamples => return err,
                else => {
                    // The backend lacks an operator the front end needs:
                    // keep to the host front end from here on.
                    std.log.warn("diarization device front end failed ({s}); using the host front end", .{@errorName(err)});
                    frontend.deinit(&self.compute);
                    self.frontend = null;
                },
            }
        }
        var features = try features_mod.computeLogMel(allocator, self.featureConfig(), samples);
        defer features.deinit(allocator);
        return .{ .data = try self.embed(allocator, features.data, features.frames), .frames = features.frames };
    }

    const Forward = struct {
        model: *Model,
        allocator: std.mem.Allocator,
        input: []const f32,
        rows: usize,

        fn discard(self: @This(), result: []f32) void {
            self.allocator.free(result);
        }
    };

    /// Fill the planned step's encoder caches for up to `rows` frames before its
    /// forward is recorded, so the recording and its replays make the same
    /// backend calls.
    fn warmStep(self: *Model, allocator: std.mem.Allocator, rows: usize) !void {
        // The caches belong to the plan: a forward running through it
        // leaves warming to the next caller.
        if (!self.session.lock.tryLock()) return;
        defer self.session.lock.unlock();
        // Warm for the longest step at once: steps grow as the speaker cache
        // fills, and a cache that grew would change the calls of plans
        // already recorded for shorter steps.
        try arch.warmEncoderCaches(&self.session.forward, allocator, self.config, @max(rows, self.config.maxStepRows()), &self.planned_caches);
    }

    /// Speaker logits for one step of `rows` embedded frames.
    pub fn stepLogits(self: *Model, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) ![]f32 {
        const Step = struct {
            pub fn run(f: Forward, cb: *const ops.ComputeBackend) ![]f32 {
                const model = f.model;
                const caches = &model.planned_caches;
                return arch.stepLogits(cb, f.allocator, model.config, f.input, f.rows, caches);
            }
            pub const discard = Forward.discard;
        };
        try self.warmStep(allocator, rows);
        const start = stageTraceStart();
        defer stageTraceEnd("step", rows, start);
        return self.session.run(plan_mod.key("diarization-step", &.{rows}), Step, Forward{ .model = self, .allocator = allocator, .input = embeds, .rows = rows });
    }

    /// `ANTFLY_DIARIZATION_STAGE_TRACE=1` prints one line per forward with
    /// its start and length; the gaps between lines are the host's share of
    /// a served recording (reading, features, stream state, smoothing).
    fn stageTraceStart() u64 {
        const value = platform.env.getenv("ANTFLY_DIARIZATION_STAGE_TRACE") orelse return 0;
        if (std.mem.eql(u8, value, "0")) return 0;
        return platform.time.monotonicNs();
    }

    fn stageTraceEnd(name: []const u8, rows: usize, start: u64) void {
        if (start == 0) return;
        const ms = std.time.ns_per_ms;
        std.debug.print("diarization_stage: op={s} rows={d} start_ms={d:.3} ms={d:.3}\n", .{ name, rows, @as(f64, @floatFromInt(start)) / ms, @as(f64, @floatFromInt(platform.time.monotonicNs() -| start)) / ms });
    }

    /// Encoder input embeddings for `frames` log-mel frames.
    pub fn embed(self: *Model, allocator: std.mem.Allocator, features: []const f32, frames: usize) ![]f32 {
        const Embed = struct {
            pub fn run(f: Forward, cb: *const ops.ComputeBackend) ![]f32 {
                return arch.embed(cb, f.allocator, f.model.config, f.input, f.rows);
            }
            pub const discard = Forward.discard;
        };
        const start = stageTraceStart();
        defer stageTraceEnd("embed", frames, start);
        return self.session.run(plan_mod.key("diarization-embed", &.{frames}), Embed, Forward{ .model = self, .allocator = allocator, .input = features, .rows = frames });
    }

    /// Encoder input embeddings of a streamed analysis step's `count`
    /// log-mel frames from `first` on, straight from PCM: the device front
    /// end (`log_mel_graph.Frontend.featuresRange`) and the embedding as one
    /// planned forward keyed by the sample and frame counts, so the features
    /// never cross to the host and the step makes one device round trip.
    /// `pcm` holds the samples of a recording of `total` samples from
    /// `pcm_start` on. Null without a device front end or for a Sortformer
    /// (its windowed embedding needs host context): the caller computes the
    /// features on the host. The front end's products are full F32
    /// (`linearStrictF32`) also on CUDA, where the encoder's projections are
    /// TF32: TF32 front-end products turned three quiet stretches of the 300
    /// and 600 s meetings into speech.
    pub fn embedRange(self: *Model, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize) !?[]f32 {
        if (self.frontend == null or self.config.encoder == .sortformer) return null;
        if (count == 0 or count % self.config.subsampling_factor != 0) return null;
        const Range = struct {
            model: *Model,
            allocator: std.mem.Allocator,
            pcm: []const f32,
            pcm_start: u64,
            total: u64,
            first: u64,
            count: usize,

            pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
                // The front end's constants live on the wrapped backend.
                const local = try f.model.frontend.?.viewed(&f.model.session, plan_mod.Session.view);
                const features = try local.featuresRange(cb, f.allocator, f.pcm, f.pcm_start, f.total, f.first, f.count);
                defer cb.free(features);
                return arch.embedTensor(cb, f.allocator, f.model.config, features, f.count);
            }
            pub fn discard(f: @This(), result: []f32) void {
                f.allocator.free(result);
            }
        };
        const start = stageTraceStart();
        defer stageTraceEnd("embed_pcm", count, start);
        return try self.session.run(plan_mod.key("diarization-embed-range", &.{ pcm.len, count }), Range, Range{ .model = self, .allocator = allocator, .pcm = pcm, .pcm_start = pcm_start, .total = total, .first = first, .count = count });
    }

    fn embedRangeHook(context: *anyopaque, allocator: std.mem.Allocator, pcm: []const f32, pcm_start: u64, total: u64, first: u64, count: usize) anyerror!?[]f32 {
        const self: *Model = @ptrCast(@alignCast(context));
        return self.embedRange(allocator, pcm, pcm_start, total, first, count);
    }

    fn step(context: *anyopaque, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) anyerror![]f32 {
        const self: *Model = @ptrCast(@alignCast(context));
        return self.stepLogits(allocator, embeds, rows);
    }

    pub fn stepper(self: *Model) diarization.Step {
        return .{ .context = self, .run = step };
    }

    fn embedFeatures(context: *anyopaque, allocator: std.mem.Allocator, features: []const f32, frames: usize) anyerror![]f32 {
        const self: *Model = @ptrCast(@alignCast(context));
        return self.embed(allocator, features, frames);
    }

    /// Start the device waking ahead of host feature work (see
    /// `ComputeBackend.decoderRuntimeWake`).
    pub fn wakeDevice(self: *Model) void {
        self.compute.decoderRuntimeWake();
    }

    fn wakeHook(context: *anyopaque) void {
        const self: *Model = @ptrCast(@alignCast(context));
        self.wakeDevice();
    }

    /// Model operations for incremental `speaker_analysis.Analyzer`s.
    pub fn analysisBackend(self: *Model) analysis.Backend {
        return .{ .context = self, .embed = embedFeatures, .step = self.stepper(), .silence = self.silence, .wake = wakeHook, .embed_range = embedRangeHook };
    }

    /// Diarize mono PCM at the model's sampling rate with `profile`'s
    /// chunking. Returns `[frames, speakers]` probabilities, one frame per hop.
    pub fn diarizePcm(self: *Model, allocator: std.mem.Allocator, samples: []const f32, profile: ProfileName, check: ?*const fn () anyerror!void) !Result {
        const embedded = try self.embedPcm(allocator, samples);
        defer allocator.free(embedded.data);
        const embed_frames = arch.embedFrames(self.config, embedded.frames);
        return diarization.diarizeOffline(allocator, self.stepper(), self.config, self.config.profile(profile), embedded.data, embed_frames, embedded.frames, self.silence, check);
    }

    /// Diarize an encoded recording (any format `audio.decode` reads) with
    /// `profile`, decoding and resampling it one analysis step at a time. WAV
    /// is read by range and compressed formats through a streaming decoder,
    /// so memory does not grow with the recording; formats without one are
    /// decoded whole. `keep_probabilities` also keeps the activity rows.
    pub fn diarizeEncoded(self: *Model, allocator: std.mem.Allocator, bytes: []const u8, profile: ProfileName, keep_probabilities: bool) !Streamed {
        return self.diarizeEncodedWith(allocator, bytes, .{ .profile = profile }, keep_probabilities);
    }

    /// `diarizeEncoded` with every analysis option (`min_silence_ms`, ...).
    pub fn diarizeEncodedWith(self: *Model, allocator: std.mem.Allocator, bytes: []const u8, options: analysis.Options, keep_probabilities: bool) !Streamed {
        const providers = @import("pipelines/media_chunking_audio.zig");
        var analyzer = try analysis.Analyzer.init(allocator, self.config, options, self.analysisBackend());
        defer analyzer.deinit();
        var result: Streamed = .{};
        errdefer result.deinit(allocator);
        if (keep_probabilities) analyzer.probabilities = &result.probabilities;
        if (audio.detectFormat(bytes) == .wav) {
            var wav = providers.Wav{ .parsed = try audio.wav.parseData(bytes) };
            try self.analyzeProvider(allocator, &analyzer, wav.provider(), &result);
        } else if (try providers.Stream.start(allocator, bytes, .{})) |stream| {
            defer stream.deinit();
            try self.analyzeProvider(allocator, &analyzer, stream.provider(), &result);
        } else {
            var decoded = try audio.decode(allocator, bytes, .{});
            defer decoded.deinit();
            var pcm = providers.Pcm{ .pcm = .{ .samples = decoded.samples, .sample_rate = decoded.sample_rate } };
            try self.analyzeProvider(allocator, &analyzer, pcm.provider(), &result);
        }
        result.saturated = analyzer.saturated();
        result.dropped = analyzer.speakersDropped();
        return result;
    }

    /// Spectrogram frames per analysis step: 128 encoder frames.
    const stream_step_frames: u64 = 1024;

    fn analyzeProvider(self: *Model, allocator: std.mem.Allocator, analyzer: *analysis.Analyzer, provider: anytype, result: *Streamed) !void {
        while (!analyzer.finished) {
            const input = try analysis.readStep(analyzer, provider, allocator, stream_step_frames);
            defer allocator.free(input.pcm);
            try analyzer.advance(self.analysisBackend(), input.pcm, input.first, input.total, stream_step_frames, &result.regions);
            if (input.total) |total| result.samples = total;
        }
    }
};

/// A recording diarized by `Model.diarizeEncoded`.
pub const Streamed = struct {
    /// The contiguous region timeline, a speaker bit set per region.
    regions: std.ArrayListUnmanaged(analysis.Region) = .empty,
    /// `[frames, speakers]` activity probabilities, when kept.
    probabilities: std.ArrayListUnmanaged(f32) = .empty,
    /// Length of the recording in 16 kHz samples.
    samples: u64 = 0,
    saturated: bool = false,
    /// Speech of a voice without a slot was heard (`Analyzer.speakersDropped`).
    dropped: bool = false,

    pub fn deinit(self: *Streamed, allocator: std.mem.Allocator) void {
        self.regions.deinit(allocator);
        self.probabilities.deinit(allocator);
    }

    /// Each speaker's turns, ordered by start and then speaker. Caller frees.
    pub fn segmentsAlloc(self: *const Streamed, allocator: std.mem.Allocator) ![]diarization.Segment {
        var out: std.ArrayListUnmanaged(diarization.Segment) = .empty;
        errdefer out.deinit(allocator);
        for (0..model_config.max_speakers) |speaker| {
            const bit = @as(u8, 1) << @intCast(speaker);
            var open: ?usize = null;
            for (self.regions.items) |region| {
                const start: u64 = @intCast(@divFloor(region.start_ns, std.time.ns_per_ms));
                const end: u64 = @intCast(@divFloor(region.end_ns, std.time.ns_per_ms));
                if (region.speakers & bit == 0) {
                    open = null;
                } else if (open) |index| {
                    out.items[index].end_ms = end;
                } else {
                    open = out.items.len;
                    try out.append(allocator, .{ .start_ms = start, .end_ms = end, .speaker = @intCast(speaker) });
                }
            }
        }
        std.sort.pdq(diarization.Segment, out.items, {}, struct {
            fn less(_: void, lhs: diarization.Segment, rhs: diarization.Segment) bool {
                if (lhs.start_ms != rhs.start_ms) return lhs.start_ms < rhs.start_ms;
                return lhs.speaker < rhs.speaker;
            }
        }.less);
        return out.toOwnedSlice(allocator);
    }
};

/// The names Sortformer's forward reads, for every checkpoint tensor it uses.
fn sortformerModelNames(allocator: std.mem.Allocator, store_names: []const []const u8) ![][]const u8 {
    var out: std.ArrayListUnmanaged([]const u8) = .empty;
    errdefer {
        for (out.items) |name| allocator.free(name);
        out.deinit(allocator);
    }
    for (store_names) |name| {
        if (sortformer.unused(name)) continue;
        var buf: [256]u8 = undefined;
        try out.append(allocator, try allocator.dupe(u8, sortformer.modelName(&buf, name) orelse name));
    }
    return out.toOwnedSlice(allocator);
}

/// `model.safetensors` when present, else the one `*.gguf` file. Caller
/// frees.
fn weightsPathAlloc(allocator: std.mem.Allocator, model_dir: []const u8) ![]u8 {
    const safetensors = try std.fs.path.join(allocator, &.{ model_dir, "model.safetensors" });
    if (std.Io.Dir.cwd().access(std.Options.debug_io, safetensors, .{})) |_| return safetensors else |_| {}
    allocator.free(safetensors);
    var dir = try std.Io.Dir.cwd().openDir(std.Options.debug_io, model_dir, .{ .iterate = true });
    defer dir.close(std.Options.debug_io);
    var it = dir.iterate();
    var found: ?[]u8 = null;
    errdefer if (found) |path| allocator.free(path);
    while (try it.next(std.Options.debug_io)) |entry| {
        if ((entry.kind != .file and entry.kind != .sym_link) or !std.mem.endsWith(u8, entry.name, ".gguf")) continue;
        if (found != null) return error.AmbiguousNemotron3DiarizationWeights;
        found = try std.fs.path.join(allocator, &.{ model_dir, entry.name });
    }
    return found orelse error.MissingNemotron3DiarizationWeights;
}

fn tensorNames(allocator: std.mem.Allocator, store: tensor_store_mod.TensorStore) ![][]const u8 {
    if (store.ggufFile()) |file| {
        const names = try allocator.alloc([]const u8, file.tensors.len);
        var filled: usize = 0;
        errdefer {
            for (names[0..filled]) |name| allocator.free(name);
            allocator.free(names);
        }
        for (file.tensors, names) |tensor, *name| {
            name.* = try allocator.dupe(u8, tensor.name);
            filled += 1;
        }
        return names;
    }
    const reader = store.singleSafetensorsReader() orelse return error.UnsupportedNemotron3DiarizationWeights;
    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    errdefer {
        for (names.items) |name| allocator.free(name);
        names.deinit(allocator);
    }
    try names.ensureTotalCapacity(allocator, reader.header.tensors.count());
    var it = reader.header.tensors.iterator();
    while (it.next()) |entry| names.appendAssumeCapacity(try allocator.dupe(u8, entry.key_ptr.*));
    return names.toOwnedSlice(allocator);
}

// ---------------------------------------------------------------------------
// CLI: `antfly-inference diarize <audio> --model <dir> [--backend native|metal|cuda]
//      [--profile offline|low_latency|very_low_latency|ultra_low_latency] [--format rttm|json|probs] [--output <path>]`

const OutputFormat = enum { rttm, json, probs };

const CliOptions = struct {
    model_dir: ?[]const u8 = null,
    backend: Backend = .native,
    profile: ProfileName = .offline,
    format: OutputFormat = .json,
    output: ?[]const u8 = null,
    min_silence_ms: ?u32 = null,
};

pub fn diarizeMain(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    var paths: std.ArrayListUnmanaged([]const u8) = .empty;
    defer paths.deinit(allocator);
    var opts = CliOptions{};
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        const value = struct {
            fn next(list: []const []const u8, index: *usize) ![]const u8 {
                index.* += 1;
                if (index.* >= list.len) return error.MissingArgument;
                return list[index.*];
            }
        }.next;
        if (std.mem.eql(u8, arg, "--model")) {
            opts.model_dir = try value(args, &i);
        } else if (std.mem.eql(u8, arg, "--backend")) {
            opts.backend = std.meta.stringToEnum(Backend, try value(args, &i)) orelse return error.InvalidBackend;
        } else if (std.mem.eql(u8, arg, "--profile")) {
            opts.profile = ProfileName.parse(try value(args, &i)) orelse return error.InvalidProfile;
        } else if (std.mem.eql(u8, arg, "--format")) {
            opts.format = std.meta.stringToEnum(OutputFormat, try value(args, &i)) orelse return error.InvalidFormat;
        } else if (std.mem.eql(u8, arg, "--output")) {
            opts.output = try value(args, &i);
        } else if (std.mem.eql(u8, arg, "--min-silence-ms")) {
            const ms = std.fmt.parseInt(u32, try value(args, &i), 10) catch return error.InvalidArguments;
            if (ms > @import("inference_chunker").diarization.max_min_silence_ms) return error.InvalidArguments;
            opts.min_silence_ms = ms;
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            std.debug.print(
                \\Usage: antfly-inference diarize <audio>... --model <dir> [--backend native|metal|cuda]
                \\         [--profile offline|low_latency|very_low_latency|ultra_low_latency] [--format rttm|json|probs] [--output <path>]
                \\         [--min-silence-ms <ms>]
                \\
                \\Speaker diarization with Nemotron 3 Diarization. rttm and json print to stdout;
                \\probs writes [frames, speakers] float32 probabilities (10 ms frames) as .npy to --output.
                \\--min-silence-ms replaces the profile's merge of shorter pauses within a turn (0: none).
                \\
            , .{});
            return;
        } else if (std.mem.startsWith(u8, arg, "--")) {
            return error.InvalidArguments;
        } else try paths.append(allocator, arg);
    }
    const model_dir = opts.model_dir orelse return error.MissingModel;
    if (paths.items.len == 0) return error.InvalidArguments;
    if (opts.format == .probs and (opts.output == null or paths.items.len != 1)) return error.InvalidArguments;

    const load_start = platform.time.monotonicNs();
    var model = try Model.load(allocator, io, model_dir, opts.backend);
    defer model.deinit();
    const load_ms = msSince(load_start);

    var stdout_buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(io, &stdout_buffer);
    const out = &stdout.interface;
    for (paths.items) |path| {
        // Mapped, not read: the recording is decoded one step at a time.
        var mapped = try c_file.MmapRegion.init(allocator, path);
        defer mapped.deinit();
        const start = platform.time.monotonicNs();
        var result = try model.diarizeEncodedWith(allocator, mapped.data, .{ .profile = opts.profile, .min_silence_ms = opts.min_silence_ms }, opts.format == .probs);
        defer result.deinit(allocator);
        const diarize_ms = msSince(start);
        const segments = try result.segmentsAlloc(allocator);
        defer allocator.free(segments);
        const audio_seconds = @as(f64, @floatFromInt(result.samples)) / @as(f64, @floatFromInt(model.config.sampling_rate));
        switch (opts.format) {
            .rttm => {
                const uri = std.fs.path.stem(path);
                for (segments) |segment| {
                    try out.print("SPEAKER {s} 1 {d:.3} {d:.3} <NA> <NA> SPEAKER_{d:0>2} <NA> <NA>\n", .{
                        uri,
                        @as(f64, @floatFromInt(segment.start_ms)) / 1000.0,
                        @as(f64, @floatFromInt(segment.end_ms - segment.start_ms)) / 1000.0,
                        segment.speaker,
                    });
                }
            },
            .json => {
                try out.print("{{\"file\":{f},\"speakers_saturated\":{},\"speakers_dropped\":{},\"audio_seconds\":{d:.3},\"timing_ms\":{{\"load\":{d:.1},\"diarize\":{d:.1}}},\"segments\":[", .{ std.json.fmt(path, .{}), result.saturated, result.dropped, audio_seconds, load_ms, diarize_ms });
                for (segments, 0..) |segment, index| {
                    if (index != 0) try out.writeAll(",");
                    try out.print("{{\"start\":{d:.3},\"end\":{d:.3},\"speaker\":\"SPEAKER_{d:0>2}\"}}", .{
                        @as(f64, @floatFromInt(segment.start_ms)) / 1000.0,
                        @as(f64, @floatFromInt(segment.end_ms)) / 1000.0,
                        segment.speaker,
                    });
                }
                try out.writeAll("]}\n");
            },
            .probs => {
                const speakers: usize = model.config.num_speakers;
                try writeNpy(allocator, io, opts.output.?, result.probabilities.items, result.probabilities.items.len / speakers, speakers);
            },
        }
        try out.flush();
    }
}

fn msSince(start: u64) f64 {
    return @as(f64, @floatFromInt(platform.time.monotonicNs() -| start)) / 1e6;
}

/// Minimal NumPy `.npy` (format 1.0) writer for a little-endian float32 matrix.
fn writeNpy(allocator: std.mem.Allocator, io: std.Io, path: []const u8, data: []const f32, rows: usize, cols: usize) !void {
    var header: std.Io.Writer.Allocating = .init(allocator);
    defer header.deinit();
    try header.writer.print("{{'descr': '<f4', 'fortran_order': False, 'shape': ({d}, {d}), }}", .{ rows, cols });
    const unpadded = 10 + header.written().len + 1;
    const padding = (64 - unpadded % 64) % 64;
    try header.writer.splatByteAll(' ', padding);
    try header.writer.writeByte('\n');
    const body = header.written();
    var file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = true });
    defer file.close(io);
    var length: [2]u8 = undefined;
    std.mem.writeInt(u16, &length, @intCast(body.len), .little);
    try file.writeStreamingAll(io, "\x93NUMPY\x01\x00");
    try file.writeStreamingAll(io, &length);
    try file.writeStreamingAll(io, body);
    try file.writeStreamingAll(io, std.mem.sliceAsBytes(data));
}

// ---------------------------------------------------------------------------
// Reference checks. Set ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR to the model
// directory and ANTFLY_NEMOTRON3_DIARIZATION_REFERENCE_DIR to the output of
// `scripts/nemotron3_diarization/reference.py`.

fn readF32File(allocator: std.mem.Allocator, dir: []const u8, name: []const u8) ![]f32 {
    const path = try std.fs.path.join(allocator, &.{ dir, name });
    defer allocator.free(path);
    const bytes = try c_file.readFile(allocator, path);
    defer allocator.free(bytes);
    if (bytes.len % 4 != 0) return error.InvalidReferenceFile;
    const out = try allocator.alloc(f32, bytes.len / 4);
    @memcpy(std.mem.sliceAsBytes(out), bytes);
    return out;
}

fn maxAbsDiff(a: []const f32, b: []const f32) f32 {
    var worst: f32 = 0;
    for (a, b) |x, y| worst = @max(worst, @abs(x - y));
    return worst;
}

const ReferenceEnv = struct { model_dir: []const u8, reference_dir: []const u8 };

fn referenceEnv() ?ReferenceEnv {
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return null;
    const reference_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_REFERENCE_DIR") orelse return null;
    return .{ .model_dir = model_dir, .reference_dir = reference_dir };
}

test "nemotron3 diarization matches the transformers reference" {
    try built_architectures.skipUnless(.parakeet);
    const env = referenceEnv() orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var model = try Model.load(a, null, env.model_dir, .native);
    defer model.deinit();

    // Features and embeddings.
    const short = try readF32File(a, env.reference_dir, "short_audio.f32");
    defer a.free(short);
    var features = try features_mod.computeLogMel(a, model.featureConfig(), short);
    defer features.deinit(a);
    const ref_features = try readF32File(a, env.reference_dir, "short_features.f32");
    defer a.free(ref_features);
    try std.testing.expectEqual(ref_features.len, features.data.len);
    try std.testing.expect(maxAbsDiff(features.data, ref_features) < 2e-3);
    const embeds = try arch.embed(&model.compute, a, model.config, ref_features, features.frames);
    defer a.free(embeds);
    const ref_embeds = try readF32File(a, env.reference_dir, "short_embeds.f32");
    defer a.free(ref_embeds);
    try std.testing.expectEqual(ref_embeds.len, embeds.len);
    try std.testing.expect(maxAbsDiff(embeds, ref_embeds) < 1e-3);

    // One encoder step with no cache.
    const step_embeds = try readF32File(a, env.reference_dir, "step_embeds.f32");
    defer a.free(step_embeds);
    const rows = step_embeds.len / model.config.hidden_size;
    var eager_caches = arch.EncoderCaches.init(a);
    defer eager_caches.deinit(&model.compute, a);
    const logits = try arch.stepLogits(&model.compute, a, model.config, step_embeds, rows, &eager_caches);
    defer a.free(logits);
    const ref_logits = try readF32File(a, env.reference_dir, "step_logits.f32");
    defer a.free(ref_logits);
    try std.testing.expectEqual(ref_logits.len, logits.len);
    const step_diff = maxAbsDiff(logits, ref_logits);
    std.debug.print("step logits max |diff| {d}\n", .{step_diff});
    try std.testing.expect(step_diff < 2e-2);

    // Whole recordings, including speaker-cache compression on the long one.
    inline for (.{ "short", "long" }) |name| {
        const pcm = try readF32File(a, env.reference_dir, name ++ "_audio.f32");
        defer a.free(pcm);
        var result = try model.diarizePcm(a, pcm, .offline, null);
        defer result.deinit(a);
        const reference = try readF32File(a, env.reference_dir, name ++ "_logits.f32");
        defer a.free(reference);
        try std.testing.expectEqual(reference.len, result.probabilities.len);
        var disagreements: usize = 0;
        var worst: f32 = 0;
        for (reference, result.probabilities) |logit, prob| {
            const expected = diarization.sigmoid(logit);
            worst = @max(worst, @abs(expected - prob));
            if ((expected > 0.5) != (prob > 0.5)) disagreements += 1;
        }
        std.debug.print("{s}: max |prob diff| {d}, thresholded disagreements {d}/{d}\n", .{ name, worst, disagreements, reference.len });
        try std.testing.expect(disagreements * 1000 <= reference.len);
    }
}

test "diarization plan execution matches eager calls" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    plan_mod.test_override = true;
    defer plan_mod.test_override = null;
    var model = try Model.load(a, null, model_dir, .native);
    defer model.deinit();
    const plan = model.session.plan orelse return error.TestUnexpectedResult;

    // Deterministic log-mel-like features; the comparison is plan against
    // eager, so the input only needs to exercise every layer.
    const frames: usize = 96;
    const features = try a.alloc(f32, frames * model.config.num_mel_bins);
    defer a.free(features);
    for (features, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 977)) * 0.37) * 2 - 3;

    const eager_embeds = try arch.embed(&model.compute, a, model.config, features, frames);
    defer a.free(eager_embeds);
    const rows = arch.embedFrames(model.config, frames);
    var eager_caches = arch.EncoderCaches.init(a);
    defer eager_caches.deinit(&model.compute, a);
    const eager_logits = try arch.stepLogits(&model.compute, a, model.config, eager_embeds, rows, &eager_caches);
    defer a.free(eager_logits);

    for (0..3) |_| {
        const embeds = try model.embed(a, features, frames);
        defer a.free(embeds);
        try std.testing.expectEqualSlices(f32, eager_embeds, embeds);
        const logits = try model.stepLogits(a, embeds, rows);
        defer a.free(logits);
        try std.testing.expectEqualSlices(f32, eager_logits, logits);
    }
    // The plan stayed on: both forwards ran three times, guided after the first.
    try std.testing.expect(model.session.plan != null);
    try std.testing.expectEqual(@as(u64, 6), plan.stats.forwards);
    try std.testing.expectEqual(@as(u64, 4), plan.stats.guided_forwards);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
    try std.testing.expect(plan.stats.nodes > 100);
    try std.testing.expect(plan.stats.early_frees > 0);
    // The first guided forwards were recorded; the third ones took their
    // host tensors from the planned arena.
    const arena = model.arena.?.stats();
    try std.testing.expectEqual(@as(u64, 2), arena.recorded);
    try std.testing.expectEqual(@as(u64, 2), arena.replayed);
    std.debug.print("diarization arena: {d} hits ({d} B), {d} misses, buffer {d} B, planned {d} B\n", .{ arena.hits, arena.hit_bytes, arena.misses, arena.buffer_bytes, arena.planned_bytes });
    try std.testing.expect(arena.hits > arena.misses * 4);
    // Reuse, not a fixed ratio: Nemotron 3 serves ~58x its arena, and
    // Sortformer's convolution stem keeps larger tensors live (~5.7x).
    try std.testing.expect(arena.buffer_bytes * 2 < arena.hit_bytes);
    std.debug.print("diarization plan: {d} segments, {d} nodes, {d} eager calls, {d} fused, {d} early frees, live peak {d} B, arena {d} B, total {d} B\n", .{ plan.stats.segments, plan.stats.nodes, plan.stats.eager_calls, plan.stats.fused_nodes, plan.stats.early_frees, plan.stats.peak_live_bytes, plan.stats.arena_bytes, plan.stats.total_bytes });
}

test "diarization plan steps over a cached FastConformer match uncached eager steps" {
    const model_dir = platform.env.getenv("ANTFLY_SORTFORMER_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    plan_mod.test_override = true;
    defer plan_mod.test_override = null;
    var model = try Model.load(a, null, model_dir, .native);
    defer model.deinit();
    try std.testing.expectEqual(model_config.Encoder.sortformer, model.config.encoder);
    const plan = model.session.plan orelse return error.TestUnexpectedResult;
    const d: usize = model.config.hidden_size;
    // Steps of two lengths: the longer one grows the cached positions, the
    // shorter one reads the center of them.
    var eager_caches = arch.EncoderCaches.init(a);
    defer eager_caches.deinit(&model.compute, a);
    for ([_]usize{ 48, 96, 48 }) |rows| {
        const embeds = try a.alloc(f32, rows * d);
        defer a.free(embeds);
        for (embeds, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 1013)) * 0.29);
        const uncached = try arch.stepLogits(&model.compute, a, model.config, embeds, rows, null);
        defer a.free(uncached);
        const cached = try arch.stepLogits(&model.compute, a, model.config, embeds, rows, &eager_caches);
        defer a.free(cached);
        try std.testing.expectEqualSlices(f32, uncached, cached);
        for (0..2) |_| {
            const planned = try model.stepLogits(a, embeds, rows);
            defer a.free(planned);
            try std.testing.expectEqualSlices(f32, uncached, planned);
        }
    }
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
    try std.testing.expect(model.planned_caches.convolutions.ready(model.config.num_hidden_layers));
}

test "diarization plan from raw audio matches the host front end" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    plan_mod.test_override = true;
    defer plan_mod.test_override = null;
    var model = try Model.load(a, null, model_dir, .native);
    defer model.deinit();
    // The native backend keeps its host front end unless asked.
    try std.testing.expect(model.frontend == null);
    model.frontend = try log_mel_graph.Frontend.init(&model.compute, a, model.featureConfig());

    // Three seconds: two tones that take turns, over noise.
    const samples = try a.alloc(f32, 3 * 16000 + 70);
    defer a.free(samples);
    var state: u32 = 11;
    for (samples, 0..) |*sample, i| {
        state = state *% 1664525 +% 1013904223;
        const noise = @as(f32, @floatFromInt(state >> 8)) / 16777216.0 - 0.5;
        const t: f32 = @floatFromInt(i);
        const voice: f32 = if ((i / 12000) % 2 == 0) @sin(t * 0.055) else @sin(t * 0.021) + 0.5 * @sin(t * 0.13);
        sample.* = 0.25 * voice + 0.02 * noise;
    }

    var features = try features_mod.computeLogMel(a, model.featureConfig(), samples);
    defer features.deinit(a);
    const host_embeds = try arch.embed(&model.compute, a, model.config, features.data, features.frames);
    defer a.free(host_embeds);

    var worst: f32 = 0;
    var scale: f32 = 0;
    for (host_embeds) |value| scale = @max(scale, @abs(value));
    for (0..3) |_| {
        const embedded = try model.embedPcm(a, samples);
        defer a.free(embedded.data);
        try std.testing.expect(model.frontend != null);
        try std.testing.expectEqual(features.frames, embedded.frames);
        try std.testing.expectEqual(host_embeds.len, embedded.data.len);
        for (host_embeds, embedded.data) |expected, actual| worst = @max(worst, @abs(expected - actual));
    }
    std.debug.print("diarization raw-audio plan: embeddings max |diff| {d} (max |value| {d}) against the host front end\n", .{ worst, scale });
    // The device FFT sums in another order; bound the error relative to the
    // embeddings' scale, which differs between the encoders.
    try std.testing.expect(worst < 5e-3 * @max(1, scale));
    const plan = model.session.plan.?;
    try std.testing.expectEqual(@as(u64, 3), plan.stats.forwards);
    try std.testing.expectEqual(@as(u64, 2), plan.stats.guided_forwards);
    // One segment: PCM in, embeddings out, nothing read back in between.
    try std.testing.expectEqual(@as(u64, 3), plan.stats.segments);

    // The whole pipeline agrees on who speaks when.
    var planned = try model.diarizePcm(a, samples, .offline, null);
    defer planned.deinit(a);
    model.frontend.?.deinit(&model.compute);
    model.frontend = null;
    var reference = try model.diarizePcm(a, samples, .offline, null);
    defer reference.deinit(a);
    try std.testing.expectEqual(reference.probabilities.len, planned.probabilities.len);
    var disagreements: usize = 0;
    var drift: f32 = 0;
    for (reference.probabilities, planned.probabilities) |expected, actual| {
        drift = @max(drift, @abs(expected - actual));
        if ((expected > 0.5) != (actual > 0.5)) disagreements += 1;
    }
    std.debug.print("diarization raw-audio plan: max |prob diff| {d}, thresholded disagreements {d}/{d}\n", .{ drift, disagreements, reference.probabilities.len });
    try std.testing.expectEqual(@as(usize, 0), disagreements);
}

test "streamed diarization steps embed from PCM in one planned forward and agree with host features" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    plan_mod.test_override = true;
    defer plan_mod.test_override = null;
    var model = try Model.load(a, null, model_dir, .native);
    defer model.deinit();
    if (model.config.encoder == .sortformer) return error.SkipZigTest;
    model.frontend = try log_mel_graph.Frontend.init(&model.compute, a, model.featureConfig());

    // Past three analysis steps: two tones that take turns, over noise.
    const samples = try a.alloc(f32, 3 * stream_step_samples + 5000);
    defer a.free(samples);
    var state: u32 = 7;
    for (samples, 0..) |*sample, i| {
        state = state *% 1664525 +% 1013904223;
        const noise = @as(f32, @floatFromInt(state >> 8)) / 16777216.0 - 0.5;
        const t: f32 = @floatFromInt(i);
        const voice: f32 = if ((i / 40000) % 2 == 0) @sin(t * 0.055) else @sin(t * 0.021) + 0.5 * @sin(t * 0.13);
        sample.* = 0.25 * voice + 0.02 * noise;
    }

    // One step's embeddings against the host transform and `embed`.
    var plan = try features_mod.LogMelPlan.init(a, model.featureConfig());
    defer plan.deinit();
    const first: u64 = Model.stream_step_frames;
    const count: usize = Model.stream_step_frames;
    const lo = plan.firstSample(first);
    const hi = @min(samples.len, plan.endSample(first + count - 1));
    const rows = try plan.rangeAlloc(a, samples[@intCast(lo)..@intCast(hi)], lo, samples.len, first, count);
    defer a.free(rows);
    const host_embeds = try model.embed(a, rows, count);
    defer a.free(host_embeds);
    var scale: f32 = 0;
    for (host_embeds) |value| scale = @max(scale, @abs(value));
    const forwards_before = if (model.session.plan) |p| p.stats.forwards else 0;
    const segments_before = if (model.session.plan) |p| p.stats.segments else 0;
    var worst: f32 = 0;
    for (0..3) |_| {
        const fused = (try model.embedRange(a, samples[@intCast(lo)..@intCast(hi)], lo, samples.len, first, count)).?;
        defer a.free(fused);
        try std.testing.expectEqual(host_embeds.len, fused.len);
        for (host_embeds, fused) |expected, actual| worst = @max(worst, @abs(expected - actual));
    }
    std.debug.print("diarization embed from PCM: max |diff| {d} (max |value| {d}) against host features\n", .{ worst, scale });
    try std.testing.expect(worst < 5e-3 * @max(1, scale));
    const stats = model.session.plan.?.stats;
    try std.testing.expectEqual(@as(u64, 3), stats.forwards - forwards_before);
    // PCM in, embeddings out: one segment a forward, nothing read back between.
    try std.testing.expectEqual(@as(u64, 3), stats.segments - segments_before);
    // A partial group is left to the host path.
    try std.testing.expect((try model.embedRange(a, samples[@intCast(lo)..@intCast(hi)], lo, samples.len, first, count - 3)) == null);

    // The streamed pass agrees with the host-feature stream on who speaks.
    const wav = try audio.wav.encodeMono(a, samples, .{ .audio_format = 3, .sample_rate = 16000, .bits_per_sample = 32 });
    defer a.free(wav);
    var fused = try model.diarizeEncoded(a, wav, .offline, true);
    defer fused.deinit(a);
    model.frontend.?.deinit(&model.compute);
    model.frontend = null;
    var host = try model.diarizeEncoded(a, wav, .offline, true);
    defer host.deinit(a);
    try std.testing.expectEqual(host.probabilities.items.len, fused.probabilities.items.len);
    var disagreements: usize = 0;
    var drift: f32 = 0;
    for (host.probabilities.items, fused.probabilities.items) |expected, actual| {
        drift = @max(drift, @abs(expected - actual));
        if ((expected > 0.5) != (actual > 0.5)) disagreements += 1;
    }
    std.debug.print("diarization embed from PCM: streamed max |prob diff| {d}, thresholded disagreements {d}/{d}\n", .{ drift, disagreements, host.probabilities.items.len });
    try std.testing.expectEqual(@as(usize, 0), disagreements);
}

test "diarization device front end matches the host features over quiet audio on accelerated backends" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    // A tone, then near silence: the quiet frames' spectra are where TF32
    // front-end products (CUDA's projection policy for this model) strayed
    // from the host transform.
    const samples = try a.alloc(f32, @intCast(3 * Model.stream_step_frames * 160));
    defer a.free(samples);
    var state: u32 = 11;
    for (samples, 0..) |*sample, i| {
        state = state *% 1664525 +% 1013904223;
        const noise = @as(f32, @floatFromInt(state >> 8)) / 16777216.0 - 0.5;
        const t: f32 = @floatFromInt(i);
        sample.* = if (i < samples.len / 3) 0.3 * @sin(t * 0.05) + 0.02 * noise else 2e-5 * noise;
    }
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            if (model.config.encoder != .sortformer) if (model.frontend) |*frontend| {
                var plan = try features_mod.LogMelPlan.init(a, model.featureConfig());
                defer plan.deinit();
                const first: u64 = Model.stream_step_frames;
                const count: usize = 2 * Model.stream_step_frames;
                const lo = plan.firstSample(first);
                const hi = @min(samples.len, plan.endSample(first + count - 1));
                const pcm = samples[@intCast(lo)..@intCast(hi)];
                const expected = try plan.rangeAlloc(a, pcm, lo, samples.len, first, count);
                defer a.free(expected);
                const tensor = try frontend.featuresRange(&model.compute, a, pcm, lo, samples.len, first, count);
                defer model.compute.free(tensor);
                const actual = try model.compute.toFloat32(tensor, a);
                defer a.free(actual);
                try std.testing.expectEqual(expected.len, actual.len);
                var worst: f32 = 0;
                for (expected, actual) |e, v| worst = @max(worst, @abs(e - v));
                std.debug.print("{s} diarization front end over quiet audio: max |log-mel diff| {d}\n", .{ @tagName(backend), worst });
                try std.testing.expect(worst < 2e-3);
                checked += 1;
            };
        } else |err| {
            if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
        }
    }
    if (checked == 0) return error.SkipZigTest;
}

test "nemotron3 diarization accelerated backends match native" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    defer plan_mod.test_override = null;
    plan_mod.test_override = false;
    var reference = try Model.load(a, null, model_dir, .native);
    defer reference.deinit();
    // Two voices from the codec fixtures, back to back.
    var pcm: std.ArrayListUnmanaged(f32) = .empty;
    defer pcm.deinit(a);
    inline for (.{ "aac-lc-speech-en.m4a.reference.wav", "aac-lc-music.m4a.reference.wav" }) |name| {
        var decoded = try audio.decode(a, @embedFile("testdata/video/codecs/" ++ name), .{});
        defer decoded.deinit();
        const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, reference.config.sampling_rate);
        defer a.free(samples);
        try pcm.appendSlice(a, samples);
    }
    var expected = try reference.diarizePcm(a, pcm.items, .offline, null);
    defer expected.deinit(a);
    var checked: usize = 0;
    // Each backend runs through plans (with its device log-mel front end),
    // against the native backend.
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        for ([_]bool{true}) |planned| {
            if (Model.load(a, null, model_dir, backend)) |loaded| {
                var model = loaded;
                defer model.deinit();
                // Planned: the first run records the plans, the second the
                // device allocations, and the third replays both in frames.
                for (0..if (planned) 3 else 1) |_| {
                    var actual = try model.diarizePcm(a, pcm.items, .offline, null);
                    defer actual.deinit(a);
                    try std.testing.expectEqual(expected.probabilities.len, actual.probabilities.len);
                    var worst: f32 = 0;
                    var disagreements: usize = 0;
                    for (expected.probabilities, actual.probabilities) |e, x| {
                        worst = @max(worst, @abs(e - x));
                        if ((e > 0.5) != (x > 0.5)) disagreements += 1;
                    }
                    std.debug.print("{s} {s}: max |prob diff| {d}, thresholded disagreements {d}/{d}\n", .{ @tagName(backend), if (planned) "plan" else "eager", worst, disagreements, expected.probabilities.len });
                    try std.testing.expect(disagreements * 1000 <= expected.probabilities.len);
                }
                if (planned) {
                    const plan = model.session.plan orelse return error.TestUnexpectedResult;
                    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
                    try std.testing.expect(plan.stats.forwards > 0);
                    std.debug.print("{s} plan: {d} segments, {d} as one submission, {d} declined\n", .{ @tagName(backend), plan.stats.segments, plan.stats.frames, plan.stats.declined_frames });
                }
                checked += 1;
            } else |err| {
                // Backends this build leaves out are skipped.
                if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) {
                    std.debug.print("{s} {s}: load failed: {s}\n", .{ @tagName(backend), if (planned) "plan" else "eager", @errorName(err) });
                    return err;
                }
            }
        }
    }
    if (checked == 0) return error.SkipZigTest;
}

test "diarization plan speed on accelerated backends" {
    try built_architectures.skipUnless(.parakeet);
    // Opt-in timing: ANTFLY_PLAN_BENCH=1 with the model directory set.
    if (platform.env.getenv("ANTFLY_PLAN_BENCH") == null) return error.SkipZigTest;
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    defer plan_mod.test_override = null;
    // `ANTFLY_PLAN_BENCH_FRAMES` sets the spectrogram length (eight frames
    // per step row) and `ANTFLY_PLAN_BENCH_GAP_MS` idles the device between
    // iterations, as a served recording's host work does.
    const frames: usize = if (platform.env.getenv("ANTFLY_PLAN_BENCH_FRAMES")) |value| try std.fmt.parseInt(usize, value, 10) else 800;
    const gap_ms: u64 = if (platform.env.getenv("ANTFLY_PLAN_BENCH_GAP_MS")) |value| try std.fmt.parseInt(u64, value, 10) else 0;
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        for ([_]bool{true}) |planned| {
            if (Model.load(a, null, model_dir, backend)) |loaded| {
                var model = loaded;
                defer model.deinit();
                const features = try a.alloc(f32, frames * model.config.num_mel_bins);
                defer a.free(features);
                for (features, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 977)) * 0.37) * 2 - 3;
                const rows = arch.embedFrames(model.config, frames);
                var best_ns: u64 = std.math.maxInt(u64);
                for (0..12) |iteration| {
                    if (gap_ms != 0) {
                        const until = platform.time.monotonicNs() + gap_ms * std.time.ns_per_ms;
                        while (platform.time.monotonicNs() < until) std.atomic.spinLoopHint();
                    }
                    const start = platform.time.monotonicNs();
                    const embeds = try model.embed(a, features, frames);
                    defer a.free(embeds);
                    const logits = try model.stepLogits(a, embeds, rows);
                    a.free(logits);
                    // The first runs warm caches and record the plan.
                    if (iteration >= 4) best_ns = @min(best_ns, platform.time.monotonicNs() -| start);
                }
                const stats = if (model.session.plan) |plan| plan.stats else plan_mod.Stats{};
                std.debug.print("{s} {s}: embed+step over {d} frames best {d:.2} ms ({d} segments, {d} as one submission, {d} declined)\n", .{ @tagName(backend), if (planned) "plan" else "eager", frames, @as(f64, @floatFromInt(best_ns)) / 1e6, stats.segments, stats.frames, stats.declined_frames });
                checked += 1;
            } else |err| {
                if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
            }
        }
    }
    if (checked == 0) return error.SkipZigTest;
}

test "streamed segments follow each speaker's bit across regions" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    var streamed: Streamed = .{};
    defer streamed.deinit(a);
    const ms = std.time.ns_per_ms;
    try streamed.regions.appendSlice(a, &.{
        .{ .start_ns = 0, .end_ns = 500 * ms, .speakers = 0 },
        .{ .start_ns = 500 * ms, .end_ns = 900 * ms, .speakers = 0b01 },
        .{ .start_ns = 900 * ms, .end_ns = 1200 * ms, .speakers = 0b11 },
        .{ .start_ns = 1200 * ms, .end_ns = 1500 * ms, .speakers = 0b10 },
        .{ .start_ns = 1500 * ms, .end_ns = 1600 * ms, .speakers = 0 },
        .{ .start_ns = 1600 * ms, .end_ns = 2000 * ms, .speakers = 0b01 },
    });
    const segments = try streamed.segmentsAlloc(a);
    defer a.free(segments);
    try std.testing.expectEqualSlices(diarization.Segment, &.{
        .{ .start_ms = 500, .end_ms = 1200, .speaker = 0 },
        .{ .start_ms = 900, .end_ms = 1500, .speaker = 1 },
        .{ .start_ms = 1600, .end_ms = 2000, .speaker = 0 },
    }, segments);
}

/// 16 kHz samples one streamed analysis step covers.
const stream_step_samples = Model.stream_step_frames * 160;

test "streamed diarization of encoded audio matches the whole-recording pass" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    defer plan_mod.test_override = null;
    plan_mod.test_override = false;
    var model = try Model.load(a, null, model_dir, .native);
    defer model.deinit();
    const compressed = @embedFile("testdata/video/codecs/aac-lc-speech-en.m4a");
    // Two voices back to back, repeated past three analysis steps: a
    // 44.1 kHz WAV read by range and resampled per step. The AAC original
    // goes through the streaming decoder.
    var voices: std.ArrayListUnmanaged(f32) = .empty;
    defer voices.deinit(a);
    while (voices.items.len <= 3 * stream_step_samples * 44100 / 16000) {
        inline for (.{ "aac-lc-speech-en.m4a.reference.wav", "aac-lc-music.m4a.reference.wav" }) |name| {
            var decoded = try audio.decode(a, @embedFile("testdata/video/codecs/" ++ name), .{});
            defer decoded.deinit();
            const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, 44100);
            defer a.free(samples);
            try voices.appendSlice(a, samples);
        }
    }
    const resampled = voices.items;
    const wav = try audio.wav.encodeMono(a, resampled, .{ .audio_format = 3, .sample_rate = 44100, .bits_per_sample = 32 });
    defer a.free(wav);
    for ([_][]const u8{ wav, compressed }) |bytes| {
        var whole_audio = try audio.decode(a, bytes, .{});
        defer whole_audio.deinit();
        const pcm = try audio.copyOrResample(a, whole_audio.samples, whole_audio.sample_rate, model.config.sampling_rate);
        defer a.free(pcm);
        var whole = try model.diarizePcm(a, pcm, .offline, null);
        defer whole.deinit(a);
        const expected = try diarization.segmentsAlloc(a, whole, model.config.frameMs(), model.config.postProcessing(.offline));
        defer a.free(expected);
        var streamed = try model.diarizeEncoded(a, bytes, .offline, true);
        defer streamed.deinit(a);
        const actual = try streamed.segmentsAlloc(a);
        defer a.free(actual);
        try std.testing.expectEqual(@as(u64, pcm.len), streamed.samples);
        try std.testing.expectEqual(whole.probabilities.len, streamed.probabilities.items.len);
        var worst: f32 = 0;
        for (whole.probabilities, streamed.probabilities.items) |x, y| worst = @max(worst, @abs(x - y));
        std.debug.print("streamed diarization: {d:.1} s, {d} segments ({d} whole), max |prob diff| {d}\n", .{ @as(f64, @floatFromInt(pcm.len)) / 16000.0, actual.len, expected.len, worst });
        try std.testing.expectEqualSlices(diarization.Segment, expected, actual);
    }
}

test "nemotron3 diarization loads NVIDIA's GGUF export" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const gguf_path = try std.fs.path.join(a, &.{ model_dir, "model.q8_0.gguf" });
    defer a.free(gguf_path);
    std.Io.Dir.cwd().access(std.testing.io, gguf_path, .{}) catch return error.SkipZigTest;
    var reference = try Model.load(a, null, model_dir, .native);
    defer reference.deinit();
    const config = try loadConfig(a, model_dir);
    var quantized = try Model.loadCheckpoint(a, null, config, gguf_path, .native);
    defer quantized.deinit();
    try std.testing.expectEqual(model_config.Layout.nemo, quantized.config.layout);
    var decoded = try audio.decode(a, @embedFile("testdata/video/codecs/aac-lc-speech-en.m4a.reference.wav"), .{});
    defer decoded.deinit();
    const pcm = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, reference.config.sampling_rate);
    defer a.free(pcm);
    var expected = try reference.diarizePcm(a, pcm, .offline, null);
    defer expected.deinit(a);
    var actual = try quantized.diarizePcm(a, pcm, .offline, null);
    defer actual.deinit(a);
    var disagreements: usize = 0;
    for (expected.probabilities, actual.probabilities) |e, x| {
        if ((e > 0.5) != (x > 0.5)) disagreements += 1;
    }
    std.debug.print("gguf q8_0: thresholded disagreements {d}/{d}\n", .{ disagreements, expected.probabilities.len });
    try std.testing.expect(disagreements * 50 <= expected.probabilities.len);
}

// Set ANTFLY_SORTFORMER_MODEL_DIR to a directory holding a Sortformer GGUF
// (NVIDIA's v2 export, or `scripts/sortformer/export_gguf.py` output) and
// ANTFLY_SORTFORMER_REFERENCE_DIR to the output of
// `scripts/sortformer/reference.py` for the same checkpoint.
test "sortformer matches the NeMo reference" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_SORTFORMER_MODEL_DIR") orelse return error.SkipZigTest;
    const reference_dir = platform.env.getenv("ANTFLY_SORTFORMER_REFERENCE_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    var model = try Model.load(a, null, model_dir, .native);
    defer model.deinit();
    try std.testing.expectEqual(model_config.Encoder.sortformer, model.config.encoder);
    const s: usize = model.config.num_speakers;
    const factor: usize = model.config.subsampling_factor;

    const short = try readF32File(a, reference_dir, "short_audio.f32");
    defer a.free(short);
    var features = try features_mod.computeLogMel(a, model.featureConfig(), short);
    defer features.deinit(a);
    const ref_features = try readF32File(a, reference_dir, "short_features.f32");
    defer a.free(ref_features);
    try std.testing.expectEqual(ref_features.len, features.data.len);
    const feature_diff = maxAbsDiff(features.data, ref_features);
    const embeds = try arch.embed(&model.compute, a, model.config, ref_features, features.frames);
    defer a.free(embeds);
    const ref_embeds = try readF32File(a, reference_dir, "short_embeds.f32");
    defer a.free(ref_embeds);
    try std.testing.expectEqual(ref_embeds.len, embeds.len);
    // Relative to the embeddings' range: Q8_0 checkpoints round the
    // subsampling projection.
    var embed_scale: f32 = 0;
    for (ref_embeds) |value| embed_scale = @max(embed_scale, @abs(value));
    const embed_diff = maxAbsDiff(embeds, ref_embeds) / embed_scale;

    // One step over every embedding, no cache.
    const rows = ref_embeds.len / model.config.hidden_size;
    var eager_caches = arch.EncoderCaches.init(a);
    defer eager_caches.deinit(&model.compute, a);
    const logits = try arch.stepLogits(&model.compute, a, model.config, ref_embeds, rows, &eager_caches);
    defer a.free(logits);
    const ref_step = try readF32File(a, reference_dir, "short_step_probs.f32");
    defer a.free(ref_step);
    try std.testing.expectEqual(ref_step.len, rows * s);
    var step_diff: f32 = 0;
    for (0..rows) |row| for (0..s) |speaker| {
        step_diff = @max(step_diff, @abs(diarization.sigmoid(logits[row * factor * s + speaker]) - ref_step[row * s + speaker]));
    };
    std.debug.print("sortformer features {d}, embeds (relative) {d}, step probabilities {d}\n", .{ feature_diff, embed_diff, step_diff });
    // F32 exports match to 1e-6; Q8_0 ones within quantization.
    try std.testing.expect(feature_diff < 2e-3);
    try std.testing.expect(embed_diff < 2e-2);
    try std.testing.expect(step_diff < 5e-2);

    // NeMo's streaming inference per profile, including speaker-cache
    // compression and the running silence embedding on the long clip.
    // NeMo embeds each chunk from its own features, so embeddings near chunk
    // edges see zero padding; Antfly's are exact. `_exact_probs` is NeMo's
    // run with exact embeddings, which this must match; the default run may
    // differ near chunk edges.
    inline for (.{ "short", "long" }) |clip| {
        const pcm = try readF32File(a, reference_dir, clip ++ "_audio.f32");
        defer a.free(pcm);
        inline for (.{ "offline", "low_latency", "ultra_low_latency" }) |profile| {
            var result = try model.diarizePcm(a, pcm, @field(ProfileName, profile), null);
            defer result.deinit(a);
            inline for (.{ .{ "_exact_probs.f32", 0.01 }, .{ "_probs.f32", 0.025 } }) |variant| {
                const reference = try readF32File(a, reference_dir, clip ++ "_" ++ profile ++ variant[0]);
                defer a.free(reference);
                const ref_rows = reference.len / s;
                try std.testing.expect(ref_rows * factor >= result.probabilities.len / s);
                var disagreements: usize = 0;
                var worst: f32 = 0;
                for (0..ref_rows) |row| for (0..s) |speaker| {
                    const expected = reference[row * s + speaker];
                    const actual = result.probabilities[row * factor * s + speaker];
                    worst = @max(worst, @abs(expected - actual));
                    if ((expected > 0.5) != (actual > 0.5)) disagreements += 1;
                };
                const rate = @as(f64, @floatFromInt(disagreements)) / @as(f64, @floatFromInt(ref_rows * s));
                std.debug.print("sortformer {s} {s} vs NeMo{s}: {d} of {d} decisions differ, max |diff| {d}\n", .{ clip, profile, variant[0][0 .. variant[0].len - 4], disagreements, ref_rows * s, worst });
                try std.testing.expect(rate < variant[1]);
            }
        }
    }
}

const built_architectures = @import("architectures/built.zig");
