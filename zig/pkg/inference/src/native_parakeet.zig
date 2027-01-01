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

//! Native Parakeet: model directory discovery, precision variants,
//! transcription, and GGUF variant export.
//!
//! A Parakeet model directory is a Hugging Face `transformers` export
//! (`config.json`, `tokenizer.json`, `model.safetensors`, and
//! `preprocessor_config.json` or `processor_config.json`). Reduced-precision
//! variants live beside it as `model.<FORMAT>.gguf` (for example
//! `model.F16.gguf`, `model.Q4_0.gguf`) and keep the checkpoint's tensor
//! names, so one loader and one architecture serve every precision.

const std = @import("std");
const platform = @import("antfly_platform");
const c_file = @import("util/c_file.zig");
const parakeet = @import("models/parakeet.zig");
const parakeet_arch = @import("architectures/parakeet.zig");
const plan_mod = @import("plan/root.zig");
const log_mel_graph = @import("pipelines/log_mel_graph.zig");
const features_mod = @import("pipelines/parakeet_features.zig");
const audio = @import("pipelines/audio.zig");
const native = @import("ops/native_compute.zig");
const build_options = @import("build_options");
const compute_factory = @import("backends/compute_factory.zig");
const ops = @import("ops/ops.zig");
const MetalWeights = if (build_options.enable_metal) @import("ops/gpu_hosted_store.zig").WeightStore else void;
const MetalCompute = if (build_options.enable_metal) @import("ops/metal_compute.zig").MetalCompute else void;
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;
const tensor_store_mod = @import("models/tensor_store.zig");
const safetensors = @import("models/safetensors.zig");
const gguf = @import("gguf/root.zig");
const weight_source = @import("models/weight_source.zig");

const print = std.debug.print;

/// Whether `model_dir/config.json` names a Parakeet checkpoint.
pub fn isModelDir(allocator: std.mem.Allocator, model_dir: []const u8) bool {
    const path = std.fs.path.join(allocator, &.{ model_dir, "config.json" }) catch return false;
    defer allocator.free(path);
    const bytes = c_file.readFile(allocator, path) catch return false;
    defer allocator.free(bytes);
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch return false;
    defer parsed.deinit();
    if (parsed.value != .object) return false;
    const model_type = parsed.value.object.get("model_type") orelse return false;
    return model_type == .string and parakeet.isParakeetModel(model_type.string);
}

pub fn loadConfig(allocator: std.mem.Allocator, model_dir: []const u8) !parakeet.Config {
    const config_path = try std.fs.path.join(allocator, &.{ model_dir, "config.json" });
    defer allocator.free(config_path);
    const config_bytes = try c_file.readFile(allocator, config_path);
    defer allocator.free(config_bytes);
    const processor = for ([_][]const u8{ "preprocessor_config.json", "processor_config.json" }) |name| {
        const path = try std.fs.path.join(allocator, &.{ model_dir, name });
        defer allocator.free(path);
        if (c_file.readFile(allocator, path)) |bytes| break bytes else |_| {}
    } else null;
    defer if (processor) |bytes| allocator.free(bytes);
    return parakeet.parseConfig(allocator, config_bytes, processor);
}

/// Precision variants. `f32` is the checkpoint itself.
pub const Precision = enum {
    f32,
    f16,
    q8_0,
    q4_0,
    q4_k,

    pub fn parse(text: []const u8) ?Precision {
        const aliases = [_]struct { []const u8, Precision }{
            .{ "f32", .f32 }, .{ "32", .f32 },    .{ "fp32", .f32 }, .{ "none", .f32 },
            .{ "f16", .f16 }, .{ "16", .f16 },    .{ "fp16", .f16 }, .{ "q8_0", .q8_0 },
            .{ "q8", .q8_0 }, .{ "q4_0", .q4_0 }, .{ "q4", .q4_0 },  .{ "q4_k", .q4_k },
        };
        for (aliases) |alias| if (std.ascii.eqlIgnoreCase(text, alias[0])) return alias[1];
        return null;
    }

    pub fn suffix(self: Precision) []const u8 {
        return switch (self) {
            .f32 => "F32",
            .f16 => "F16",
            .q8_0 => "Q8_0",
            .q4_0 => "Q4_0",
            .q4_k => "Q4_K",
        };
    }
};

/// Quantized export tensors are all linear weights (see `tensorType`), and
/// the native linears read their rows directly, so they load as quantized
/// storage alone, without the dense f32 copy the generic GGUF loader would
/// materialize. Pointwise convolution weights `[out, in, 1]` are viewed as
/// `[out, in]` matrices. Null for tensors that are not quantized.
fn loadQuantizedOnly(allocator: std.mem.Allocator, store: tensor_store_mod.TensorStore, ref: *const tensor_store_mod.LazyTensorRef) !?weight_source.LoadedWeight {
    var storage = (try store.loadQuantizedStorageRef(ref)) orelse return null;
    errdefer storage.deinit();
    if (storage.shape.len == 3 and storage.shape[2] == 1) {
        const matrix = try storage.allocator.dupe(i64, storage.shape[0..2]);
        storage.allocator.free(storage.shape);
        storage.shape = matrix;
    }
    if (storage.shape.len != 2) {
        storage.deinit();
        return null;
    }
    const shape = try allocator.dupe(i64, storage.shape);
    return .{
        .tensor = .{ .data = &.{}, .dtype = .f32, .shape = shape, .name = storage.source_name orelse "", .allocator = allocator, .owns_data = false, .owns_shape = true },
        .quantized = true,
        .quantized_storage = storage,
    };
}

/// Resolve the weights file for a precision: the checkpoint for f32 when
/// present, otherwise `model.<FORMAT>.gguf`.
pub fn weightsPath(allocator: std.mem.Allocator, model_dir: []const u8, precision: Precision) ![]u8 {
    if (precision == .f32) {
        const st = try std.fs.path.join(allocator, &.{ model_dir, "model.safetensors" });
        if (c_file.fileExists(allocator, st)) return st;
        allocator.free(st);
    }
    const name = try std.fmt.allocPrint(allocator, "model.{s}.gguf", .{precision.suffix()});
    defer allocator.free(name);
    const path = try std.fs.path.join(allocator, &.{ model_dir, name });
    if (!c_file.fileExists(allocator, path)) {
        allocator.free(path);
        return error.ParakeetVariantNotFound;
    }
    return path;
}

/// The read-only file mapping the resident weights borrow from, or null when
/// they span several mappings. Weights held as private copies are skipped:
/// they lie outside the mapping and are never released.
fn checkpointMapping(store: *const native.WeightStore) ?[]const u8 {
    var mapping: ?[]const u8 = null;
    var entries = store.resident_weights.valueIterator();
    while (entries.next()) |loaded| {
        const full = if (loaded.quantized_storage) |storage| storage.raw_mmap_source_bytes else loaded.tensor.mmap_source_bytes;
        const bytes = if (loaded.quantized_storage) |storage| storage.raw_bytes else loaded.tensor.data;
        if (bytes.len == 0) continue;
        const region = full orelse continue;
        if (mapping) |seen| {
            if (seen.ptr != region.ptr or seen.len != region.len) return null;
        } else mapping = region;
    }
    return mapping;
}

/// Read a checkpoint once, in order, before a CUDA upload loop that consumes
/// every tensor. The tensor stores advise their mappings random, so a cold
/// file was otherwise read one page per fault inside the driver's pageable
/// copies: Parakeet's 2.5 GB load took 176 s with the file out of the page
/// cache. The model session's loader does the same read for every model it
/// opens (`models/cuda_weights.zig`); this is for loaders that bypass it.
pub fn readAheadCheckpoint(allocator: std.mem.Allocator, path: []const u8) void {
    const started = platform.time.monotonicNs();
    const bytes = c_file.readAheadFile(allocator, path) catch 0;
    if (bytes != 0) std.log.info("inference_model_load backend=cuda phase=read_ahead bytes={d} elapsed_ms={d}", .{ bytes, (platform.time.monotonicNs() -| started) / std.time.ns_per_ms });
}

pub const CheckpointFormat = enum { safetensors, gguf };

pub const Backend = enum {
    native,
    metal,
    cuda,

    pub fn positionCacheLimit(self: Backend) usize {
        return if (self == .native) 256 << 20 else 96 << 20;
    }
};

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

/// Callers whose next encoder forward a model holds at once.
const ahead_slots = 16;

/// Windows one caller may hold prepared at once.
const ahead_per_owner = parakeet_arch.max_tdt_batch;

/// A loaded model and its backend. Callers may transcribe concurrently:
/// their encoder forwards take the device in turn and their decodes the
/// device decoder in turn (`Model.device_gate`, `Model.decoder_gate`).
pub const Model = struct {
    allocator: std.mem.Allocator,
    config: parakeet.Config,
    vocab: parakeet.Vocab,
    backend_owner: BackendOwner,
    compute: ops.ComputeBackend,
    /// Metal: a second backend over the decoder weights with its own
    /// command queue, so a chunk's device decode runs beside the next
    /// chunk's encoder forward (`device_decoder` lives on it).
    decoder_lane: ?OpenedBackend = null,
    /// Greedy TDT as planned device iterations
    /// (`parakeet_arch.DeviceDecoder`), under `decoder_gate` on its own
    /// lane, else under `device_gate`.
    device_decoder: ?parakeet_arch.DeviceDecoder = null,
    weight_bytes: usize,
    /// Plan execution for the encoder (`plan/compute.zig`), its only route
    /// (`Session.initRequired`). The decode runs its own planned forwards
    /// (`device_decoder`).
    session: plan_mod.Session,
    /// What the backend allocates from: `arena`, or `allocator`.
    backend_allocator: std.mem.Allocator,
    arena: ?*plan_mod.Arena = null,
    /// Relative-position projections and folded depthwise kernels reused
    /// across transcriptions; they hold tensors of the plan backend.
    planned_positions: parakeet_arch.PositionCache,
    planned_convolutions: parakeet_arch.ConvolutionCache = .{},
    /// The log-mel front end as backend operators, when the encoder plan
    /// starts from PCM on the device (`deviceFrontend`).
    frontend: ?log_mel_graph.Frontend = null,
    /// Encoder forwards of the audio callers said they transcribe next
    /// (`TranscribeOptions.next`), one slot per caller, under `ahead_lock`.
    aheads: [ahead_slots]?Ahead = @splat(null),
    ahead_lock: std.atomic.Mutex = .unlocked,
    /// `transcribePcmWithOptions` is two stages with a gate each, so one
    /// caller's encoder forward runs while another's decode does on the
    /// decoder lane: the device (the encoder, and the decode when it has no
    /// lane) and the lane. A caller never waits for the decoder gate while
    /// it holds the device gate, so the two cannot deadlock.
    device_gate: std.atomic.Mutex = .unlocked,
    decoder_gate: std.atomic.Mutex = .unlocked,
    /// Windows waiting for the device decoder, oldest first, under
    /// `queue_lock` (`transcribeBatched`).
    decode_queue: [64]*DecodeJob = undefined,
    queue_len: usize = 0,
    queue_lock: std.atomic.Mutex = .unlocked,
    /// Callers in their encoding stage: a decode batch waits for their
    /// windows while there is room (`runDecodeBatch`).
    encoders_busy: std.atomic.Value(usize) = .init(0),
    /// Metal: while any caller transcribes, the private scratch an encoder
    /// forward releases is kept for the next one (`frame_scratch_megabytes`,
    /// `enterScratch`).
    frame_scratch: if (build_options.enable_metal) ?@import("ops/metal_compute.zig").MetalCompute.FrameScratchScope else void = if (build_options.enable_metal) null else {},
    /// The same for the decoder lane's runtime, whose decode forwards
    /// otherwise wait for fresh private scratch every time.
    lane_scratch: if (build_options.enable_metal) ?@import("ops/metal_compute.zig").MetalCompute.FrameScratchScope else void = if (build_options.enable_metal) null else {},
    scratch_users: usize = 0,
    scratch_lock: std.atomic.Mutex = .unlocked,
    /// Encoder forwards waiting for the device, under `encode_queue_lock`:
    /// the caller that takes the device gate runs its own pieces and the
    /// waiting ones in one batched forward (`encodeManyGated`).
    encode_queue: [parakeet_arch.max_encoder_batch]?*PendingEncode = @splat(null),
    encode_queue_lock: std.atomic.Mutex = .unlocked,

    /// `io` lets the native kernels split work across threads; without it
    /// every operation runs on the calling thread.
    pub fn load(allocator: std.mem.Allocator, io: ?std.Io, model_dir: []const u8, weights_path: []const u8, backend: Backend) !Model {
        const config = try loadConfig(allocator, model_dir);
        const tok_path = try std.fs.path.join(allocator, &.{ model_dir, "tokenizer.json" });
        defer allocator.free(tok_path);
        const tok_bytes = try c_file.readFile(allocator, tok_path);
        defer allocator.free(tok_bytes);
        const format: CheckpointFormat = if (std.mem.endsWith(u8, weights_path, ".gguf")) .gguf else .safetensors;
        return loadCheckpoint(allocator, io, config, tok_bytes, weights_path, format, backend, null);
    }

    pub fn loadCheckpoint(allocator: std.mem.Allocator, io: ?std.Io, config: parakeet.Config, tok_bytes: []const u8, weights_path: []const u8, format: CheckpointFormat, backend: Backend, control: ?@import("execution_control.zig").InferenceExecutionControl) !Model {
        if (control) |active| try active.check();
        var vocab = try parakeet.Vocab.parse(allocator, tok_bytes);
        errdefer vocab.deinit();

        const raw_store = switch (format) {
            .gguf => (try tensor_store_mod.GgufStore.initAbsolute(allocator, weights_path)).tensorStore(),
            .safetensors => (try tensor_store_mod.SafetensorsStore.initAbsolute(allocator, weights_path)).tensorStore(),
        };
        // NVIDIA's own GGUF exports keep NeMo module names; the architecture
        // reads them through their transformers names.
        const nemo = isNemoExport(raw_store);
        const tensor_store = if (nemo) try @import("models/renamed_tensor_store.zig").RenamedStore.init(allocator, raw_store, nemo_names.toStore) else raw_store;

        var source: ?tensor_store_mod.TensorStore = tensor_store;
        defer if (source) |store| store.deinit();

        const names = try tensorNames(allocator, tensor_store);
        defer {
            for (names) |name| allocator.free(name);
            allocator.free(names);
        }
        const WeightNames = struct {
            fn contains(items: [][]const u8, required: []const u8) bool {
                for (items) |name| if (std.mem.eql(u8, name, required)) return true;
                return false;
            }
        };
        try parakeet_arch.validateWeights(config, names, WeightNames.contains);
        // On a GPU the decode has a lane of its own (a second runtime and
        // command queue on Metal, a second backend with its own stream in
        // the primary context on CUDA), so one caller's decode runs beside
        // another's encoder forward; a long transcription's windows encode
        // in batched forwards and decode in one batch on the lane. Measured
        // against decoding on the encoder's backend, it is level on single
        // requests and faster with four and eight at once: 14 and 11% on
        // Metal (plan-execution.md, "Parakeet's TDT decode in F16"), 22 and
        // 11% on CUDA ("Tier 1 encoders on plans only, round two").
        const device_lane = config.head == .tdt and (backend == .metal or backend == .cuda);
        // Host tensors of a planned forward live in one planned arena.
        const arena: ?*plan_mod.Arena = if (backend == .native) try plan_mod.Arena.create(allocator) else null;
        errdefer if (arena) |active| active.destroy();
        const backend_allocator = if (arena) |active| active.allocator() else allocator;
        var stages: [6]u64 = undefined;
        stages[0] = platform.time.monotonicNs();
        const opened = switch (backend) {
            .native => try openNative(backend_allocator, io, tensor_store, &source, names),
            .metal => try openMetal(allocator, io, &source, names, device_lane),
            .cuda => blk: {
                readAheadCheckpoint(allocator, weights_path);
                break :blk try openCuda(allocator, tensor_store, names, device_lane);
            },
        };
        errdefer opened.owner.deinit(backend_allocator, opened.compute);
        stages[1] = platform.time.monotonicNs();
        const lane = if (!device_lane) null else if (backend == .cuda) try openCudaDecoder(allocator, tensor_store, names) else try openMetalDecoder(allocator, io, tensor_store, names);
        stages[2] = platform.time.monotonicNs();
        errdefer if (lane) |opened_lane| closeLane(allocator, opened_lane);
        var model: Model = .{
            .allocator = allocator,
            .config = config,
            .vocab = vocab,
            .backend_owner = opened.owner,
            .compute = opened.compute,
            .decoder_lane = lane,
            .weight_bytes = opened.weight_bytes + if (lane) |opened_lane| opened_lane.weight_bytes else 0,
            .session = try plan_mod.Session.initRequired(allocator, opened.compute, arena),
            .backend_allocator = backend_allocator,
            .arena = arena,
            .planned_positions = .{ .allocator = allocator, .max_bytes = backend.positionCacheLimit() },
            .planned_convolutions = .{ .owner_allocator = allocator },
        };
        errdefer model.session.deinit();
        errdefer model.planned_convolutions.deinit(&model.session.forward, allocator);
        errdefer model.planned_positions.deinit(&model.session.forward);
        if (config.head == .tdt) {
            const decoder_cb = if (model.decoder_lane) |*opened_lane| &opened_lane.compute else &model.compute;
            if (parakeet_arch.DeviceDecoder.supported(decoder_cb)) model.device_decoder = try parakeet_arch.DeviceDecoder.init(decoder_cb, allocator, config, .{});
        }
        stages[3] = platform.time.monotonicNs();
        errdefer if (model.device_decoder) |*device| device.deinit();
        if (deviceFrontend(opened.compute.kind())) {
            model.frontend = try log_mel_graph.Frontend.init(&model.compute, allocator, featureConfig(config));
        }
        errdefer if (model.frontend) |*frontend| frontend.deinit(&model.compute);
        stages[4] = platform.time.monotonicNs();
        const warmup = model.warmUp(control);
        stages[5] = platform.time.monotonicNs();
        std.log.info("parakeet load ms: weights {d}, decoder lane {d}, device decoder {d}, front end {d}, warm-up {d}", .{
            (stages[1] - stages[0]) / std.time.ns_per_ms, (stages[2] - stages[1]) / std.time.ns_per_ms, (stages[3] - stages[2]) / std.time.ns_per_ms,
            (stages[4] - stages[3]) / std.time.ns_per_ms, (stages[5] - stages[4]) / std.time.ns_per_ms,
        });
        if (backend == .native and control == null) warmup catch {} else try warmup;
        return model;
    }

    const OpenedBackend = struct { owner: BackendOwner, compute: ops.ComputeBackend, weight_bytes: usize };

    fn decoderWeight(name: []const u8) bool {
        return std.mem.startsWith(u8, name, "decoder.") or std.mem.startsWith(u8, name, "joint.") or
            std.mem.startsWith(u8, name, "encoder_projector.");
    }

    /// The native backend over every weight; it takes the tensor store.
    fn openNative(allocator: std.mem.Allocator, io: ?std.Io, tensor_store: tensor_store_mod.TensorStore, source: *?tensor_store_mod.TensorStore, names: [][]const u8) !OpenedBackend {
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
            var loaded = if (try loadQuantizedOnly(allocator, tensor_store, &ref)) |value| value else try tensor_store.loadTensorRef(&ref);
            errdefer loaded.deinit();
            const key = try allocator.dupe(u8, name);
            errdefer allocator.free(key);
            try store.resident_weights.put(allocator, key, loaded);
        }
        const cb = try compute_factory.createNative(allocator, store, null, io, .{ .prepare_native_weight_matrices = false });
        const compute: *native.NativeCompute = @ptrCast(@alignCast(cb.ptr));
        // Every rank-two F16 tensor in a Parakeet export is a linear weight
        // (norms, biases, convolution kernels and LSTM weights stay F32), so
        // linears read F16 rows in place instead of an F32 copy per call.
        compute.borrow_typed_matrix_weights = true;
        // The weights outlive the backend and only linears read matrices, so
        // encoder matrices are rearranged once into the panel GEMM's column
        // groups instead of on every call.
        compute.prepack_matrix_weights = true;
        // Quantized linears run the panel GEMM over the raw GGUF rows; a
        // prepared copy of every quantized matrix would cost several times
        // the file size.
        // Prepacked matrices are the only copy linears read, so their
        // checkpoint rows leave memory as each one is packed.
        compute.prepack_release_mapping = checkpointMapping(store);
        return .{ .owner = .{ .native = store }, .compute = cb, .weight_bytes = weight_bytes };
    }

    fn openMetal(allocator: std.mem.Allocator, io: ?std.Io, source: *?tensor_store_mod.TensorStore, names: [][]const u8, decoder_lane: bool) !OpenedBackend {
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
        // The checkpoint's F32 encoder matrices load as one F16 copy each
        // (the F16 export's choice, `tensorType`); the TDT decoder stays F32.
        const safetensors = tensor_store.singleSafetensorsReader();
        const convert = safetensors != null and platform.env.getenv("ANTFLY_AB_PARAKEET_METAL_F16") == null;
        for (names) |name| {
            if (decoder_lane and decoderWeight(name)) continue;
            var ref = try tensor_store.describeTensor(allocator, name);
            errdefer ref.deinit(allocator);
            const key = try allocator.dupe(u8, name);
            errdefer allocator.free(key);
            const half = convert and if (safetensors.?.header.tensors.get(name)) |meta|
                meta.dtype == .f32 and tensorType(.f16, name, meta.shape) == .F16
            else
                false;
            try store.lazy_weights.put(allocator, key, .{ .tensor_ref = ref, .convert_f16 = half });
            weight_bytes += if (half) ref.byte_len / 2 else ref.byte_len;
        }
        store.resident_weight_estimate_bytes = weight_bytes;
        try compute_factory.initializeMetalWeightPrefetch(allocator, store, false);
        const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{ .require_f32_linears = true, .prefer_vendor_batched_f32 = true });
        const compute: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
        compute.upload_f32_inputs = true;
        return .{ .owner = .{ .metal = store }, .compute = cb, .weight_bytes = weight_bytes };
    }

    /// The decoder weights on a Metal backend of their own: a second store
    /// borrowing the encoder store's mapping, so its own provider and
    /// command queue (an independent execution lane).
    fn openMetalDecoder(allocator: std.mem.Allocator, io: ?std.Io, tensor_store: tensor_store_mod.TensorStore, names: [][]const u8) !OpenedBackend {
        if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
        const store = try allocator.create(MetalWeights);
        errdefer allocator.destroy(store);
        store.* = .{
            .allocator = allocator,
            .prefix = "",
            .lazy_weights = .empty,
            .tensor_store = tensor_store,
            .f32_weight_borrow = .canonical_mapped,
        };
        errdefer {
            store.tensor_store = null;
            compute_factory.closeMetalWeights(allocator, store);
        }
        var weight_bytes: usize = 0;
        for (names) |name| {
            if (!decoderWeight(name)) continue;
            var ref = try tensor_store.describeTensor(allocator, name);
            errdefer ref.deinit(allocator);
            const key = try allocator.dupe(u8, name);
            errdefer allocator.free(key);
            try store.lazy_weights.put(allocator, key, .{ .tensor_ref = ref });
            weight_bytes += ref.byte_len;
        }
        store.resident_weight_estimate_bytes = weight_bytes;
        const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{ .require_f32_linears = true, .prefer_vendor_batched_f32 = false });
        const compute: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
        compute.upload_f32_inputs = true;
        return .{ .owner = .{ .metal = store }, .compute = cb, .weight_bytes = weight_bytes };
    }

    /// A second CUDA backend (the primary context, a stream of its own) over
    /// the TDT decoder's weights, for a decoder lane.
    fn openCudaDecoder(allocator: std.mem.Allocator, tensor_store: tensor_store_mod.TensorStore, names: [][]const u8) !OpenedBackend {
        if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
        const compute = try allocator.create(CudaCompute);
        errdefer allocator.destroy(compute);
        try compute.initInPlace(allocator);
        errdefer compute.deinit();
        compute.wide_f32_vendor = true;
        compute.runtime_policy.workspace_bytes = 32 << 20;
        try compute.enableGraphBlas(false);
        compute.plan_frame.graphs = false;
        var weight_bytes: usize = 0;
        for (names) |name| {
            if (!decoderWeight(name)) continue;
            var ref = try tensor_store.describeTensor(allocator, name);
            defer ref.deinit(allocator);
            var loaded = try tensor_store.loadTensorRef(&ref);
            defer loaded.deinit();
            try compute.insertWeightFromLoaded(try allocator.dupe(u8, name), &loaded);
            weight_bytes += ref.byte_len;
        }
        return .{ .owner = .{ .cuda = compute }, .compute = compute.computeBackend(), .weight_bytes = weight_bytes };
    }

    /// Close a decoder lane before the store whose mapping it borrows.
    fn closeLane(allocator: std.mem.Allocator, lane: OpenedBackend) void {
        if (comptime build_options.enable_metal) switch (lane.owner) {
            .metal => |store| store.tensor_store = null,
            else => {},
        };
        lane.owner.deinit(allocator, lane.compute);
    }

    /// The encoder's CUDA backend. Its matrices are one F16 copy each (the
    /// F16 export's choice of tensors, `tensorType`), read by F16 tensor-core
    /// GEMMs: the F32 encoder against PyTorch's bfloat16 tensor cores was
    /// the gap at four and eight concurrent requests. On the GB10 the F16
    /// copies took a 30 s window from 127 to 99 ms, four at once from 431 to
    /// 334 and the peak device memory from 3,870 to 2,728 MiB, with every
    /// transcript of the sweep unchanged (plan-execution.md, "Tier 1
    /// encoders on plans only, round two"). With a decoder lane the TDT
    /// decoder's weights live on the lane only.
    fn openCuda(allocator: std.mem.Allocator, tensor_store: tensor_store_mod.TensorStore, names: [][]const u8, decoder_lane: bool) !OpenedBackend {
        if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
        const compute = try allocator.create(CudaCompute);
        errdefer allocator.destroy(compute);
        const started = platform.time.monotonicNs();
        try compute.initInPlace(allocator);
        errdefer compute.deinit();
        const initialized = platform.time.monotonicNs();
        compute.wide_f32_vendor = true;
        compute.fused_residual_layer_norm = true;
        {
            compute.runtime_policy.workspace_bytes = 32 << 20;
        }
        try compute.enableGraphBlas(false);
        // Plan segments run uncaptured. Every recognition window has its own
        // length, so its encoder forward its own shapes, and with segments
        // captured as graphs a 60 min request's encoder took 11.1, 54 and
        // 107 s on successive requests as device memory grew by 12 to 25 GB
        // (graphs off: 10.2 and 10.0 s, memory flat; plan-execution.md,
        // "Parakeet's TDT decode in F16"). Captured graphs were
        // 1 to 6% faster up to 10 min.
        compute.plan_frame.graphs = false;
        const configured = platform.time.monotonicNs();
        var weight_bytes: usize = 0;
        for (names) |name| {
            if (decoder_lane and decoderWeight(name)) continue;
            var ref = try tensor_store.describeTensor(allocator, name);
            defer ref.deinit(allocator);
            var loaded = if (try loadQuantizedOnly(allocator, tensor_store, &ref)) |value| value else try tensor_store.loadTensorRef(&ref);
            defer loaded.deinit();
            const key = try allocator.dupe(u8, name);
            if (loaded.quantized_storage == null and loaded.tensor.dtype == .f16 and loaded.tensor.shape.len == 2) {
                try compute.insertF16WeightFromTensor(key, &loaded.tensor);
            } else if (loaded.quantized_storage == null and loaded.tensor.dtype == .f32 and tensorType(.f16, name, loaded.tensor.shape) == .F16) {
                try compute.insertF16WeightFromF32Tensor(key, &loaded.tensor);
            } else try compute.insertWeightFromLoaded(key, &loaded);
            weight_bytes += ref.byte_len;
        }
        std.log.info("parakeet cuda open ms: backend {d}, blas {d}, weights {d}", .{ (initialized - started) / std.time.ns_per_ms, (configured - initialized) / std.time.ns_per_ms, (platform.time.monotonicNs() - configured) / std.time.ns_per_ms });
        return .{ .owner = .{ .cuda = compute }, .compute = compute.computeBackend(), .weight_bytes = weight_bytes };
    }

    /// Run two seconds of silence through the model so every encoder matrix
    /// is prepacked during load rather than during the first transcription.
    fn warmUp(self: *Model, control: ?@import("execution_control.zig").InferenceExecutionControl) !void {
        const silence = try self.allocator.alloc(f32, 2 * @as(usize, self.config.sampling_rate));
        defer self.allocator.free(silence);
        @memset(silence, 0);
        var result = try self.transcribePcmWithOptions(self.allocator, silence, 30, .{ .control = control });
        result.deinit(self.allocator);
    }

    pub fn deinit(self: *Model) void {
        self.planned_convolutions.deinit(&self.session.forward, self.allocator);
        self.planned_positions.deinit(&self.session.forward);
        self.dropAheads();
        self.session.deinit();
        if (self.frontend) |*frontend| frontend.deinit(&self.compute);
        if (self.device_decoder) |*device| device.deinit();
        if (comptime build_options.enable_metal) if (self.lane_scratch) |scope| scope.deinit();
        if (self.decoder_lane) |lane| closeLane(self.allocator, lane);
        if (comptime build_options.enable_metal) if (self.frame_scratch) |scope| scope.deinit();
        self.backend_owner.deinit(self.backend_allocator, self.compute);
        if (self.arena) |arena| arena.destroy();
        self.vocab.deinit();
    }

    /// Private scratch a Metal runtime keeps between the encoder forwards
    /// of overlapping transcriptions, in MiB. Each forward otherwise
    /// allocates its activations anew, and its first command buffer waits in
    /// the kernel, the device idle, while the system zero-fills them: 5 to
    /// 8 ms of a 30 s window's 75. The scratch is kept from the first
    /// caller's start to the last caller's end (`enterScratch`), so an idle
    /// model holds none of it; a burst holds up to this much more (about
    /// 1 GB at eight 30 s requests). Keeping it from the first transcription
    /// until the model unloads was faster for requests apart in time (eight
    /// at once 644 → 630 ms, 180 s 517 → 483) at that much more resident
    /// memory, so it is not done.
    const frame_scratch_megabytes: usize = 1024;

    fn enterScratch(self: *Model) void {
        if (comptime !build_options.enable_metal) return;
        if (self.compute.kind() != .metal) return;
        while (!self.scratch_lock.tryLock()) std.atomic.spinLoopHint();
        defer self.scratch_lock.unlock();
        if (self.scratch_users == 0 and self.frame_scratch == null) self.frame_scratch = MetalCompute.beginFrameScratchScope(&self.compute, frame_scratch_megabytes);
        if (self.scratch_users == 0 and self.lane_scratch == null) if (self.decoder_lane) |*lane| {
            self.lane_scratch = MetalCompute.beginFrameScratchScope(&lane.compute, @min(frame_scratch_megabytes, 256));
        };
        self.scratch_users += 1;
    }

    /// The last caller out returns what the runtime kept.
    fn leaveScratch(self: *Model) void {
        if (comptime !build_options.enable_metal) return;
        if (self.compute.kind() != .metal) return;
        while (!self.scratch_lock.tryLock()) std.atomic.spinLoopHint();
        defer self.scratch_lock.unlock();
        self.scratch_users -= 1;
        if (self.scratch_users != 0) return;
        if (self.frame_scratch) |scope| scope.deinit();
        self.frame_scratch = null;
        if (self.lane_scratch) |scope| scope.deinit();
        self.lane_scratch = null;
    }

    /// Whether the encoder plan starts from PCM on the backend. Device
    /// backends do; a host backend keeps its FFT, which is cheaper than the
    /// front end's matrix DFT.
    fn deviceFrontend(kind: ops.BackendKind) bool {
        return switch (kind) {
            .metal, .cuda, .webgpu => true,
            else => false,
        };
    }

    fn featureConfig(config: parakeet.Config) features_mod.LogMelConfig {
        return .{
            .sampling_rate = config.sampling_rate,
            .n_fft = config.n_fft,
            .win_length = config.win_length,
            .hop_length = config.hop_length,
            .num_mel_bins = config.num_mel_bins,
            .preemphasis = config.preemphasis,
        };
    }

    const Encode = struct {
        model: *Model,
        allocator: std.mem.Allocator,
        /// PCM when `pcm`, else time-major log-mel features.
        input: []const f32,
        frames: usize,
        pcm: bool,
        control: ?parakeet_arch.ExecutionControl,

        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            const model = f.model;
            const positions = &model.planned_positions;
            const convolutions = &model.planned_convolutions;
            if (!f.pcm) return parakeet_arch.encodeHidden(cb, f.allocator, model.config, .{ .host = f.input }, f.frames, positions, convolutions, f.control);
            // The front end's constants live on the wrapped backend.
            const local = try model.frontend.?.viewed(&model.session, plan_mod.Session.view);
            const features = try local.features(cb, f.allocator, f.input);
            defer cb.free(features);
            return parakeet_arch.encodeHidden(cb, f.allocator, model.config, .{ .tensor = features }, f.frames, positions, convolutions, f.control);
        }

        pub fn discard(f: @This(), result: []f32) void {
            f.allocator.free(result);
        }
    };

    /// Fill the planned encoder's caches before its forward is recorded.
    fn warm(self: *Model, allocator: std.mem.Allocator, frames: usize) !void {
        // The caches belong to the plan: a forward running through it
        // leaves warming to the next caller.
        if (!self.session.lock.tryLock()) return;
        defer self.session.lock.unlock();
        try parakeet_arch.warmCaches(&self.session.forward, allocator, self.config, frames, &self.planned_positions, &self.planned_convolutions);
    }

    pub const Encoded = struct {
        /// `[frames, hidden]` on the host.
        hidden: []f32,
        frames: usize,
        features_ns: u64 = 0,
        encoder_ns: u64 = 0,
    };

    /// Encoder hidden states of one chunk of mono PCM, as one planned
    /// forward: from PCM when the model has a device front end, else from
    /// host features. Caller frees `hidden`.
    pub fn encodePcm(self: *Model, allocator: std.mem.Allocator, piece: []const f32, control: ?parakeet_arch.ExecutionControl) !Encoded {
        if (self.frontend) |*frontend| try self.warm(allocator, frontend.frames(piece.len));
        if (self.frontend) |*frontend| {
            const frames = frontend.frames(piece.len);
            const start = platform.time.monotonicNs();
            if (self.session.run(plan_mod.key("parakeet-pcm", &.{piece.len}), Encode, Encode{ .model = self, .allocator = allocator, .input = piece, .frames = frames, .pcm = true, .control = control })) |hidden| {
                return .{ .hidden = hidden, .frames = self.config.encoderFrames(frames), .encoder_ns = platform.time.monotonicNs() -| start };
            } else |err| switch (err) {
                error.OutOfMemory, error.AudioTooShort, error.InvalidAudioSamples, error.InferenceCancelled, error.InferenceDeadlineExceeded => return err,
                else => {
                    // The backend lacks an operator the front end needs:
                    // keep to the host front end from here on.
                    std.log.warn("parakeet device front end failed ({s}); using the host front end", .{@errorName(err)});
                    frontend.deinit(&self.compute);
                    self.frontend = null;
                },
            }
        }
        const feature_start = platform.time.monotonicNs();
        var features = try features_mod.computeWithControl(allocator, self.config, piece, control);
        defer features.deinit(allocator);
        try self.warm(allocator, features.frames);
        const encoder_start = platform.time.monotonicNs();
        const hidden = try self.session.run(plan_mod.key("parakeet-encoder", &.{features.frames}), Encode, Encode{ .model = self, .allocator = allocator, .input = features.data, .frames = features.frames, .pcm = false, .control = control });
        return .{
            .hidden = hidden,
            .frames = self.config.encoderFrames(features.frames),
            .features_ns = encoder_start -| feature_start,
            .encoder_ns = platform.time.monotonicNs() -| encoder_start,
        };
    }

    pub const Result = struct {
        text: []u8,
        /// Every word of `text` with the time its tokens were emitted
        /// over, in milliseconds from the first sample. Empty when a
        /// chunk's text had to be repaired to valid UTF-8.
        words: []parakeet.Vocab.WordSpan = &.{},
        timing: parakeet_arch.Timing,
        audio_seconds: f64,
        tokens: usize,

        pub fn deinit(self: *Result, allocator: std.mem.Allocator) void {
            allocator.free(self.text);
            allocator.free(self.words);
        }
    };

    /// Transcribe mono PCM at the model's sampling rate. Audio longer than
    /// `max_chunk_seconds` is split into equal chunks transcribed in turn.
    pub fn transcribePcm(self: *Model, samples: []const f32, max_chunk_seconds: u32) !Result {
        return self.transcribePcmWithOptions(self.allocator, samples, max_chunk_seconds, .{});
    }

    /// An encoder forward made ahead of the call that decodes it, or that
    /// window's decode as well (`tokens`).
    const Ahead = struct {
        owner: u64,
        samples: usize,
        fingerprint: u64,
        made_ns: u64,
        /// `hidden` belongs to the model's allocator; empty when decoded.
        encoded: Encoded,
        /// The window's tokens, from `std.heap.smp_allocator`.
        tokens: ?[]parakeet_arch.Token = null,
        steps: usize = 0,

        fn deinit(ahead: Ahead, allocator: std.mem.Allocator) void {
            if (ahead.encoded.hidden.len != 0) allocator.free(ahead.encoded.hidden);
            if (ahead.tokens) |tokens| std.heap.smp_allocator.free(tokens);
        }
    };

    /// How long another caller's unclaimed forward keeps its place.
    const ahead_hold_ns = 2 * std.time.ns_per_s;

    fn lockAheads(self: *Model) void {
        while (!self.ahead_lock.tryLock()) std.atomic.spinLoopHint();
    }

    fn dropAheads(self: *Model) void {
        for (&self.aheads) |*slot| if (slot.*) |ahead| {
            ahead.deinit(self.allocator);
            slot.* = null;
        };
    }

    fn fingerprintOf(piece: []const f32) u64 {
        return std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(piece));
    }

    /// The forward (and maybe decode) prepared for `piece` by `owner`'s
    /// earlier call. A call for audio its caller did not prepare drops
    /// everything the caller holds.
    fn takeAhead(self: *Model, owner: u64, piece: []const f32) ?Ahead {
        if (owner == 0) return null;
        self.lockAheads();
        defer self.ahead_lock.unlock();
        const fingerprint = fingerprintOf(piece);
        for (&self.aheads) |*slot| {
            const ahead = slot.* orelse continue;
            if (ahead.owner != owner or ahead.samples != piece.len or ahead.fingerprint != fingerprint) continue;
            slot.* = null;
            return ahead;
        }
        for (&self.aheads) |*slot| if (slot.*) |ahead| if (ahead.owner == owner) {
            ahead.deinit(self.allocator);
            slot.* = null;
        };
        return null;
    }

    /// A slot `owner` may prepare a forward into: a free one, or one whose
    /// caller has not claimed it for `ahead_hold_ns`. Null when every slot
    /// holds another caller's recent forward, so interleaved callers do not
    /// discard each other's work, or when `owner` holds its share.
    fn aheadSlot(self: *Model, owner: u64) ?usize {
        if (owner == 0) return null;
        const now = platform.time.monotonicNs();
        var free: ?usize = null;
        var stale: ?usize = null;
        var held: usize = 0;
        for (self.aheads, 0..) |slot, index| {
            const ahead = slot orelse {
                if (free == null) free = index;
                continue;
            };
            if (ahead.owner == owner) held += 1;
            if (stale == null and now -| ahead.made_ns > ahead_hold_ns) stale = index;
        }
        if (held >= ahead_per_owner) return null;
        return free orelse stale;
    }

    fn aheadFree(self: *Model, owner: u64) bool {
        self.lockAheads();
        defer self.ahead_lock.unlock();
        return self.aheadSlot(owner) != null;
    }

    /// Keep `encoded` (and `tokens`, owned by the slot from here) for
    /// `owner`'s later call; dropped when no slot is free.
    fn keepAhead(self: *Model, owner: u64, piece: []const f32, encoded: Encoded) void {
        self.keepPrepared(owner, piece, .{ .owner = owner, .samples = piece.len, .fingerprint = 0, .made_ns = 0, .encoded = encoded });
    }

    fn keepPrepared(self: *Model, owner: u64, piece: []const f32, prepared: Ahead) void {
        self.lockAheads();
        defer self.ahead_lock.unlock();
        const index = self.aheadSlot(owner) orelse {
            prepared.deinit(self.allocator);
            return;
        };
        if (self.aheads[index]) |old| old.deinit(self.allocator);
        var kept = prepared;
        kept.fingerprint = fingerprintOf(piece);
        kept.made_ns = platform.time.monotonicNs();
        self.aheads[index] = kept;
    }

    fn holdsPrepared(self: *Model, owner: u64, piece: []const f32) bool {
        if (owner == 0) return false;
        self.lockAheads();
        defer self.ahead_lock.unlock();
        const fingerprint = fingerprintOf(piece);
        for (self.aheads) |slot| if (slot) |ahead| if (ahead.owner == owner and ahead.samples == piece.len and ahead.fingerprint == fingerprint) return true;
        return false;
    }

    fn holdsAhead(self: *Model, owner: u64) bool {
        self.lockAheads();
        defer self.ahead_lock.unlock();
        for (self.aheads) |slot| if (slot) |ahead| if (ahead.owner == owner) return true;
        return false;
    }

    fn heldAheads(self: *Model) usize {
        self.lockAheads();
        defer self.ahead_lock.unlock();
        var count: usize = 0;
        for (self.aheads) |slot| count += @intFromBool(slot != null);
        return count;
    }

    fn lockGate(gate: *std.atomic.Mutex, control: ?parakeet_arch.ExecutionControl) !void {
        if (control) |active| return active.lockWithPoll(gate, 100 * std.time.ns_per_us);
        while (!gate.tryLock()) platform.time.yieldNow();
    }

    /// One encoder forward, taking the device in turn (and sharing it with
    /// waiting callers' pieces, `encodeManyGated`).
    fn encodePcmGated(self: *Model, allocator: std.mem.Allocator, piece: []const f32, control: ?parakeet_arch.ExecutionControl) !Encoded {
        var out: [1]Encoded = undefined;
        try self.encodeManyGated(allocator, &.{piece}, &out, control);
        return out[0];
    }

    /// Pieces one batched encoder forward takes at most: the conformer runs
    /// over every piece's rows at once (`parakeet.encodeHiddenBatch`), so
    /// its weights are read once for the batch: 8 on CUDA, 4 on Metal (as
    /// fast as 8 there, with about 220 MB less footprint).
    fn encoderBatchLimit(self: *const Model) usize {
        if (self.frontend == null) return 1;
        return if (self.compute.kind() == .metal) @min(4, parakeet_arch.max_encoder_batch) else parakeet_arch.max_encoder_batch;
    }

    /// A caller's pieces waiting in `encode_queue`, and once a forward ran
    /// them, where their rows are in its shared output: each caller copies
    /// its own rows out with its own allocator (`claim`).
    const PendingEncode = struct {
        pieces: []const []const f32,
        out: []Encoded,
        allocator: std.mem.Allocator,
        taken: bool = false,
        done: bool = false,
        failure: ?anyerror = null,
        shared: ?*SharedHidden = null,
        /// First row of this caller's pieces in `shared`.
        row_offset: usize = 0,
        frames: [parakeet_arch.max_encoder_batch]usize = undefined,
        encoder_ns: u64 = 0,

        /// Copy this caller's rows into `out` and drop its share.
        fn claim(self: *PendingEncode, width: usize) !void {
            const shared = self.shared orelse return;
            defer shared.release();
            self.shared = null;
            var offset = self.row_offset;
            for (self.out, self.frames[0..self.out.len], 0..) |*slot, frames, i| {
                errdefer for (self.out[0..i]) |done| self.allocator.free(done.hidden);
                slot.* = .{ .hidden = try self.allocator.dupe(f32, shared.hidden[offset * width ..][0 .. frames * width]), .frames = frames, .encoder_ns = self.encoder_ns };
                offset += frames;
            }
        }
    };

    /// One batched forward's host rows, freed by the last caller to copy
    /// its own out.
    const SharedHidden = struct {
        hidden: []f32,
        users: std.atomic.Value(usize),

        fn release(self: *SharedHidden) void {
            if (self.users.fetchSub(1, .acq_rel) != 1) return;
            std.heap.smp_allocator.free(self.hidden);
            std.heap.smp_allocator.destroy(self);
        }
    };

    fn lockEncodeQueue(self: *Model) void {
        while (!self.encode_queue_lock.tryLock()) std.atomic.spinLoopHint();
    }

    /// Encoder forwards of `pieces` (any lengths), `out[i]` for piece `i`,
    /// taking the device in turn. Callers waiting meanwhile share forwards:
    /// the caller that takes the device runs its own pieces and the waiting
    /// callers' (up to `encoderBatchLimit` pieces in all) as one forward. A
    /// caller alone runs its pieces in forwards of up to the limit.
    fn encodeManyGated(self: *Model, allocator: std.mem.Allocator, pieces: []const []const f32, out: []Encoded, control: ?parakeet_arch.ExecutionControl) !void {
        const limit = self.encoderBatchLimit();
        if (limit <= 1) {
            for (pieces, out, 0..) |piece, *slot, i| {
                errdefer for (out[0..i]) |done| allocator.free(done.hidden);
                try lockGate(&self.device_gate, control);
                defer self.device_gate.unlock();
                slot.* = try self.encodePcm(allocator, piece, control);
            }
            return;
        }
        var made: usize = 0;
        errdefer for (out[0..made]) |done| allocator.free(done.hidden);
        while (made < pieces.len) {
            const count = @min(limit, pieces.len - made);
            try self.encodeShared(allocator, pieces[made..][0..count], out[made..][0..count], limit, control);
            made += count;
        }
    }

    /// Up to `limit` pieces through the shared queue (`encodeManyGated`).
    fn encodeShared(self: *Model, allocator: std.mem.Allocator, pieces: []const []const f32, out: []Encoded, limit: usize, control: ?parakeet_arch.ExecutionControl) !void {
        var pending = PendingEncode{ .pieces = pieces, .out = out, .allocator = allocator };
        self.lockEncodeQueue();
        const slot = for (self.encode_queue, 0..) |entry, index| {
            if (entry == null) break index;
        } else null;
        if (slot) |index| self.encode_queue[index] = &pending;
        self.encode_queue_lock.unlock();
        if (slot == null) {
            // A full queue: this caller's pieces alone.
            try lockGate(&self.device_gate, control);
            defer self.device_gate.unlock();
            var members = [_]*PendingEncode{&pending};
            self.runEncodeBatch(&members, control);
            if (pending.failure) |err| return err;
            return pending.claim(self.config.hidden_size);
        }
        defer {
            self.lockEncodeQueue();
            self.encode_queue[slot.?] = null;
            self.encode_queue_lock.unlock();
        }
        var spins: u32 = 0;
        while (true) {
            self.lockEncodeQueue();
            if (pending.done) {
                self.encode_queue_lock.unlock();
                break;
            }
            if (!pending.taken and self.device_gate.tryLock()) {
                var members: [parakeet_arch.max_encoder_batch]*PendingEncode = undefined;
                members[0] = &pending;
                pending.taken = true;
                var count: usize = 1;
                var total = pieces.len;
                for (self.encode_queue) |entry| if (entry) |other| {
                    if (other.taken or total + other.pieces.len > limit) continue;
                    other.taken = true;
                    members[count] = other;
                    count += 1;
                    total += other.pieces.len;
                };
                self.encode_queue_lock.unlock();
                self.runEncodeBatch(members[0..count], control);
                self.device_gate.unlock();
                self.lockEncodeQueue();
                for (members[0..count]) |member| member.done = true;
                self.encode_queue_lock.unlock();
                continue;
            }
            if (!pending.taken) if (control) |active| active.check() catch |err| {
                self.encode_queue_lock.unlock();
                return err;
            };
            self.encode_queue_lock.unlock();
            spins +|= 1;
            if (spins < 64) platform.time.yieldNow() else platform.time.sleepNs(20 * std.time.ns_per_us);
        }
        if (pending.failure) |err| return err;
        return pending.claim(self.config.hidden_size);
    }

    /// Run `members`' pieces as one forward (the device gate held) and give
    /// each member its encodings or the failure. One piece runs its own
    /// forward (`encodePcm`). Another caller's cancellation does not stop
    /// the forward: it holds other callers' pieces.
    fn runEncodeBatch(self: *Model, members: []const *PendingEncode, control: ?parakeet_arch.ExecutionControl) void {
        var pieces: [parakeet_arch.max_encoder_batch][]const f32 = undefined;
        var count: usize = 0;
        for (members) |member| for (member.pieces) |piece| {
            pieces[count] = piece;
            count += 1;
        };
        if (count == 1) {
            // One piece: its own forward, straight into the caller's slot.
            const member = members[0];
            if (self.encodePcm(member.allocator, pieces[0], control)) |encoded| member.out[0] = encoded else |err| member.failure = err;
            return;
        }
        var frames: [parakeet_arch.max_encoder_batch]usize = undefined;
        const shared = std.heap.smp_allocator.create(SharedHidden) catch |err| {
            for (members) |member| member.failure = err;
            return;
        };
        const encoded = self.encodePcmBatch(std.heap.smp_allocator, pieces[0..count], &frames, if (members.len == 1) control else null) catch |err| {
            std.heap.smp_allocator.destroy(shared);
            for (members) |member| member.failure = err;
            return;
        };
        shared.* = .{ .hidden = encoded.hidden, .users = .init(members.len) };
        var offset: usize = 0;
        var index: usize = 0;
        for (members) |member| {
            member.shared = shared;
            member.row_offset = offset;
            member.encoder_ns = encoded.encoder_ns;
            for (member.frames[0..member.pieces.len]) |*slot| {
                slot.* = frames[index];
                offset += frames[index];
                index += 1;
            }
        }
    }

    /// Encoder hidden states of `pieces` (any lengths) as one planned
    /// forward through the device front end: `[sum(frames), hidden]`, piece
    /// after piece; `frames[i]` gets piece `i`'s encoder frames.
    fn encodePcmBatch(self: *Model, allocator: std.mem.Allocator, pieces: []const []const f32, frames: []usize, control: ?parakeet_arch.ExecutionControl) !Encoded {
        const frontend = if (self.frontend) |*value| value else return error.UnsupportedOperation;
        var feature_frames: [parakeet_arch.max_encoder_batch]usize = undefined;
        var lengths: [parakeet_arch.max_encoder_batch + 1]usize = undefined;
        lengths[0] = pieces.len;
        var longest: usize = 0;
        for (pieces, 0..) |piece, i| {
            feature_frames[i] = frontend.frames(piece.len);
            longest = @max(longest, feature_frames[i]);
            lengths[i + 1] = piece.len;
        }
        try self.warm(allocator, longest);
        const start = platform.time.monotonicNs();
        const hidden = try self.session.run(plan_mod.key("parakeet-pcm-batch", lengths[0 .. pieces.len + 1]), EncodeBatch, EncodeBatch{ .model = self, .allocator = allocator, .pieces = pieces, .frames = feature_frames[0..pieces.len], .out_frames = frames, .control = control });
        var total: usize = 0;
        for (frames[0..pieces.len]) |count| total += count;
        const encoder_ns = platform.time.monotonicNs() -| start;
        if (platform.env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_TRACE", false))
            std.debug.print("parakeet encoder: windows={d} frames={d} ms={d:.3}\n", .{ pieces.len, total, @as(f64, @floatFromInt(encoder_ns)) / std.time.ns_per_ms });
        return .{ .hidden = hidden, .frames = total, .encoder_ns = encoder_ns };
    }

    const EncodeBatch = struct {
        model: *Model,
        allocator: std.mem.Allocator,
        pieces: []const []const f32,
        frames: []const usize,
        out_frames: []usize,
        control: ?parakeet_arch.ExecutionControl,

        pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![]f32 {
            const model = f.model;
            const positions = &model.planned_positions;
            const convolutions = &model.planned_convolutions;
            const local = try model.frontend.?.viewed(&model.session, plan_mod.Session.view);
            var features: [parakeet_arch.max_encoder_batch]ops.CT = undefined;
            var made: usize = 0;
            defer for (features[0..made]) |value| cb.free(value);
            var sources: [parakeet_arch.max_encoder_batch]parakeet_arch.FeatureSource = undefined;
            for (f.pieces, 0..) |piece, index| {
                features[index] = try local.features(cb, f.allocator, piece);
                made += 1;
                sources[index] = .{ .tensor = features[index] };
            }
            return parakeet_arch.encodeHiddenBatch(cb, f.allocator, model.config, sources[0..f.pieces.len], f.frames, f.out_frames[0..f.pieces.len], positions, convolutions, f.control);
        }

        pub fn discard(f: @This(), result: []f32) void {
            f.allocator.free(result);
        }
    };

    /// Whether a chunk's decode overlaps the next chunk's encoder forward:
    /// when the decode has its own lane (`decoder_lane`), unless the caller
    /// asks for them in turn.
    fn encodeAhead(self: *const Model, requested: ?bool) bool {
        return self.decoder_lane != null and (requested orelse true);
    }

    /// One window waiting for the device decoder (`decode_queue`). Tokens
    /// are allocated from `std.heap.smp_allocator`: any caller's thread may
    /// decode it.
    const DecodeJob = struct {
        window: parakeet_arch.DeviceDecoder.Window,
        result: parakeet_arch.DeviceDecoder.Result = .{},
        done: std.atomic.Value(bool) = .init(false),
        /// Queued or taken by a decoder (cleared under `queue_lock` for a
        /// queued window its caller withdraws).
        submitted: bool = false,
    };

    fn lockQueue(self: *Model) void {
        while (!self.queue_lock.tryLock()) std.atomic.spinLoopHint();
    }

    fn queued(self: *Model) usize {
        self.lockQueue();
        defer self.queue_lock.unlock();
        return self.queue_len;
    }

    fn submitDecode(self: *Model, job: *DecodeJob, control: ?parakeet_arch.ExecutionControl) !void {
        while (true) {
            self.lockQueue();
            if (self.queue_len < self.decode_queue.len) {
                self.decode_queue[self.queue_len] = job;
                self.queue_len += 1;
                self.queue_lock.unlock();
                return;
            }
            self.queue_lock.unlock();
            if (control) |active| try active.check();
            // A full queue drains only by decoding. Without a decoder lane
            // nobody else may be decoding (one call with more windows than
            // the queue holds waited here forever): decode the oldest batch.
            const gate = self.decodeGate();
            if (gate.tryLock()) {
                defer gate.unlock();
                try self.runDecodeBatch(control);
                continue;
            }
            platform.time.sleepNs(100 * std.time.ns_per_us);
        }
    }

    /// The gate the device decoder runs under: its lane's, or the device's.
    fn decodeGate(self: *Model) *std.atomic.Mutex {
        return if (self.decoder_lane != null) &self.decoder_gate else &self.device_gate;
    }

    /// Decode the oldest queued windows, up to a batch, under the decode
    /// gate (held by the caller). With its own lane, first wait while the
    /// callers still encoding would fit in the batch with the windows
    /// already queued, so overlapping callers' windows decode together and
    /// leave the device to the encoder meanwhile
    /// (at most 1 s).
    fn runDecodeBatch(self: *Model, control: ?parakeet_arch.ExecutionControl) !void {
        const decoder = &self.device_decoder.?;
        if (self.decoder_lane != null) {
            const limit = (1000) * std.time.ns_per_ms;
            const start = platform.time.monotonicNs();
            while (true) {
                const busy = self.encoders_busy.load(.acquire);
                const waiting = self.queued();
                if (busy == 0 or waiting >= decoder.capacity or waiting + busy > decoder.capacity or platform.time.monotonicNs() -| start >= limit) break;
                if (control) |active| try active.check();
                platform.time.sleepNs(100 * std.time.ns_per_us);
            }
        }
        var jobs: [parakeet_arch.max_tdt_batch]*DecodeJob = undefined;
        var windows: [parakeet_arch.max_tdt_batch]parakeet_arch.DeviceDecoder.Window = undefined;
        var results: [parakeet_arch.max_tdt_batch]parakeet_arch.DeviceDecoder.Result = undefined;
        self.lockQueue();
        const count = @min(self.queue_len, decoder.capacity);
        @memcpy(jobs[0..count], self.decode_queue[0..count]);
        std.mem.copyForwards(*DecodeJob, self.decode_queue[0 .. self.queue_len - count], self.decode_queue[count..self.queue_len]);
        self.queue_len -= count;
        self.queue_lock.unlock();
        if (count == 0) return;
        for (jobs[0..count], windows[0..count], results[0..count]) |job, *window, *result| {
            window.* = job.window;
            result.* = .{};
        }
        // The batch holds other callers' windows: one caller's cancellation
        // does not stop it.
        decoder.decodeBatch(std.heap.smp_allocator, windows[0..count], results[0..count], null) catch |err| {
            for (results[0..count]) |*result| {
                if (result.tokens) |tokens| std.heap.smp_allocator.free(tokens) else |_| {}
                result.tokens = err;
            }
        };
        for (jobs[0..count], results[0..count]) |job, result| {
            job.result = result;
            job.done.store(true, .release);
        }
    }

    /// Wait for `job`, decoding queued batches whenever the gate is free.
    fn awaitDecode(self: *Model, job: *DecodeJob, control: ?parakeet_arch.ExecutionControl) !void {
        const gate = self.decodeGate();
        while (!job.done.load(.acquire)) {
            if (gate.tryLock()) {
                defer gate.unlock();
                while (!job.done.load(.acquire)) try self.runDecodeBatch(control);
                return;
            }
            if (control) |active| try active.check();
            platform.time.sleepNs(50 * std.time.ns_per_us);
        }
    }

    /// Decode full batches beside the caller's encoder forwards (a long
    /// recording's windows), on the decoder lane.
    fn flushFullBatches(self: *Model) void {
        if (!self.decoder_gate.tryLock()) return;
        defer self.decoder_gate.unlock();
        while (self.queued() >= self.device_decoder.?.capacity) self.runDecodeBatch(null) catch return;
    }

    pub fn transcribePcmWithOptions(self: *Model, allocator: std.mem.Allocator, samples: []const f32, max_chunk_seconds: u32, options: parakeet_arch.TranscribeOptions) !Result {
        self.enterScratch();
        defer self.leaveScratch();
        const rate: usize = self.config.sampling_rate;
        const chunk_len = features_mod.chunkLength(self.config, samples.len, max_chunk_seconds);
        const min_piece = features_mod.minChunkSamples(self.config);
        const max_piece = @max(@as(usize, max_chunk_seconds) * rate, rate);
        const cb = &self.compute;
        var transcript: Assembled = .{ .model = self, .allocator = allocator };
        errdefer transcript.deinit();
        if (self.device_decoder != null) {
            try self.transcribeBatched(allocator, samples, chunk_len, min_piece, max_piece, options, &transcript);
        } else {
            // No device decoder (a CTC head): each window's planned encoder
            // forward, then its decode.
            var start: usize = 0;
            while (start < samples.len) : (start += chunk_len) {
                if (options.control) |active| try active.check();
                const piece = samples[start..@min(samples.len, start + chunk_len)];
                if (piece.len < min_piece) continue;
                const lane_cb = if (self.decoder_lane) |*lane| &lane.compute else null;
                const piece_options: parakeet_arch.TranscribeOptions = .{
                    .control = options.control,
                    .max_tokens = if (options.max_tokens) |limit| limit - transcript.token_count else null,
                    .dictionary_sequences = options.dictionary_sequences,
                };
                // A prepared decode does not serve this path (its options
                // differ): only a forward does.
                const taken = if (start == 0) self.takeAhead(options.ahead_owner, piece) else null;
                const prepared: ?Encoded = if (taken) |ahead| (if (ahead.tokens == null) ahead.encoded else blk: {
                    ahead.deinit(self.allocator);
                    break :blk null;
                }) else null;
                const encoded = prepared orelse try self.encodePcmGated(allocator, piece, options.control);
                defer (if (prepared != null) self.allocator else allocator).free(encoded.hidden);
                transcript.timing.features_ns += encoded.features_ns;
                const gate = if (lane_cb != null) &self.decoder_gate else &self.device_gate;
                try lockGate(gate, options.control);
                defer gate.unlock();
                var timing = parakeet_arch.Timing{ .encoder_ns = encoded.encoder_ns, .encoder_frames = encoded.frames };
                const tokens = try parakeet_arch.decodeHidden(lane_cb orelse cb, allocator, self.config, encoded.hidden, encoded.frames, &timing, piece_options, null);
                defer allocator.free(tokens);
                try transcript.add(tokens, start, timing);
            }
        }
        return transcript.finish(samples.len);
    }

    /// Every window's encoder forward in turn, each window queued for the
    /// device decoder as it is made (`DecodeJob`), then the decodes: windows
    /// of this call and of overlapping callers decode together in batches,
    /// so the decoder's weights are read once per iteration for all of them
    /// and its work leaves the device free for the encoder meanwhile. A
    /// recording longer than a batch decodes full batches on the decoder
    /// lane while its later windows encode.
    /// Keep `encoded` with the call and give it a decode job (not yet
    /// queued).
    fn queueWindow(self: *Model, allocator: std.mem.Allocator, encoded: Encoded, options: parakeet_arch.TranscribeOptions, encodings: *std.ArrayListUnmanaged(Encoded), jobs: *std.ArrayListUnmanaged(*DecodeJob), transcript: *Assembled) !*DecodeJob {
        {
            errdefer self.allocator.free(encoded.hidden);
            try encodings.append(allocator, encoded);
        }
        transcript.timing.features_ns += encoded.features_ns;
        transcript.timing.encoder_ns += encoded.encoder_ns;
        transcript.timing.encoder_frames += encoded.frames;
        const job = try self.allocator.create(DecodeJob);
        job.* = .{ .window = .{ .hidden = encoded.hidden, .frames = encoded.frames, .max_tokens = options.max_tokens, .dictionary = options.dictionary_sequences } };
        errdefer self.allocator.destroy(job);
        try jobs.append(allocator, job);
        return job;
    }

    fn transcribeBatched(self: *Model, allocator: std.mem.Allocator, samples: []const f32, chunk_len: usize, min_piece: usize, max_piece: usize, options: parakeet_arch.TranscribeOptions, transcript: *Assembled) !void {
        var jobs: std.ArrayListUnmanaged(*DecodeJob) = .empty;
        var starts: std.ArrayListUnmanaged(usize) = .empty;
        var encodings: std.ArrayListUnmanaged(Encoded) = .empty;
        var helper: ?std.Thread = null;
        defer {
            if (helper) |thread| thread.join();
            // Drop this call's windows nobody has taken; wait for the ones
            // another caller is decoding.
            self.lockQueue();
            var kept: usize = 0;
            for (self.decode_queue[0..self.queue_len]) |queued_job| {
                for (jobs.items) |job| {
                    if (job == queued_job) job.submitted = false;
                }
                if (queued_job.submitted) {
                    self.decode_queue[kept] = queued_job;
                    kept += 1;
                }
            }
            self.queue_len = kept;
            self.queue_lock.unlock();
            for (jobs.items) |job| {
                while (job.submitted and !job.done.load(.acquire)) platform.time.sleepNs(50 * std.time.ns_per_us);
                if (job.done.load(.acquire)) if (job.result.tokens) |tokens| std.heap.smp_allocator.free(tokens) else |_| {};
                self.allocator.destroy(job);
            }
            jobs.deinit(allocator);
            for (encodings.items) |encoded| self.allocator.free(encoded.hidden);
            encodings.deinit(allocator);
            starts.deinit(allocator);
        }
        const capacity = self.device_decoder.?.capacity;
        // The next windows encode now, in batched forwards with this
        // call's, and decode in one batch with them, reading the decoder
        // weights once for all of them; the calls that carry them find
        // their tokens waiting. With a decoder lane the batch decodes on the
        // lane, beside other callers' encoder forwards.
        // A dictionary is this call's alone: no window is prepared for, or
        // taken from, another call.
        const biased = options.dictionary_sequences.len != 0;
        const next_windows: []const []const f32 = if (biased) &.{} else options.next_windows;
        const next_one: ?[]const f32 = if (biased) null else options.next;
        const batch_ahead = options.encode_ahead orelse true;
        // While an earlier call's prepared run lasts, nothing is prepared:
        // the next batch starts when this caller holds none of its windows.
        const prepared_run = next_windows.len != 0 and self.holdsPrepared(options.ahead_owner, next_windows[0]);
        // Without a lane, this call's windows and the next windows it
        // prepares encode in batched forwards (`encodeManyGated`), made when
        // the first of them is needed.
        var batched: Prefetched = .{};
        defer batched.deinit(self.allocator);
        const prefetch = self.encoderBatchLimit() > 1;
        _ = self.encoders_busy.fetchAdd(1, .acq_rel);
        var encoding = true;
        defer if (encoding) {
            _ = self.encoders_busy.fetchSub(1, .acq_rel);
        };
        var start: usize = 0;
        while (start < samples.len) : (start += chunk_len) {
            if (options.control) |active| try active.check();
            const piece = samples[start..@min(samples.len, start + chunk_len)];
            if (piece.len < min_piece) continue;
            var taken = if (start == 0) self.takeAhead(options.ahead_owner, piece) else null;
            // Tokens decoded with another call's (empty) dictionary do not
            // serve a biased call.
            if (biased) if (taken) |ahead| if (ahead.tokens != null) {
                ahead.deinit(self.allocator);
                taken = null;
            };
            if (taken) |ahead| if (ahead.tokens) |tokens| {
                // An earlier call decoded this window with its own.
                const job = self.allocator.create(DecodeJob) catch |err| {
                    ahead.deinit(self.allocator);
                    return err;
                };
                job.* = .{ .window = .{ .hidden = &.{}, .frames = ahead.encoded.frames }, .result = .{ .tokens = tokens, .steps = ahead.steps } };
                job.done.store(true, .release);
                if (ahead.encoded.hidden.len != 0) self.allocator.free(ahead.encoded.hidden);
                {
                    errdefer {
                        std.heap.smp_allocator.free(tokens);
                        self.allocator.destroy(job);
                    }
                    try jobs.append(allocator, job);
                }
                try starts.append(allocator, start);
                continue;
            };
            if (prefetch and taken == null and !batched.filled) {
                var pieces: [parakeet_arch.max_encoder_batch][]const f32 = undefined;
                var count: usize = 0;
                var at = start;
                while (at < samples.len and count < pieces.len) : (at += chunk_len) {
                    const own_piece = samples[at..@min(samples.len, at + chunk_len)];
                    if (own_piece.len < min_piece) continue;
                    pieces[count] = own_piece;
                    count += 1;
                }
                // The call's windows in all, as the ahead loop below counts.
                const own_total = jobs.items.len + count;
                var ahead: usize = 0;
                if (batch_ahead and !prepared_run and at >= samples.len) for (next_windows) |window| {
                    if (count >= pieces.len or window.len < min_piece or window.len > max_piece or !self.aheadFree(options.ahead_owner) or own_total + ahead >= capacity) break;
                    pieces[count] = window;
                    count += 1;
                    ahead += 1;
                };
                try batched.fill(self, pieces[0..count], options.control);
            }
            const encoded = if (taken) |ahead| ahead.encoded else batched.take(piece) orelse try self.encodePcmGated(self.allocator, piece, options.control);
            const job = try self.queueWindow(allocator, encoded, options, &encodings, &jobs, transcript);
            try starts.append(allocator, start);
            job.submitted = true;
            self.submitDecode(job, options.control) catch |err| {
                job.submitted = false;
                return err;
            };
            // A full batch decodes on the lane while the next windows encode.
            if (self.decoder_lane != null and self.queued() >= capacity) {
                if (helper) |thread| thread.join();
                helper = std.Thread.spawn(.{}, flushFullBatches, .{self}) catch null;
            }
        }
        // The caller's next windows (`TranscribeOptions.next_windows`)
        // encode now and decode in one batch with this call's; the calls
        // that carry them find their tokens waiting.
        const own = jobs.items.len;
        var ahead_windows: [parakeet_arch.max_tdt_batch][]const f32 = undefined;
        var ahead_count: usize = 0;
        if (batch_ahead and !prepared_run) for (next_windows) |window| {
            if (window.len < min_piece or window.len > max_piece or !self.aheadFree(options.ahead_owner) or own + ahead_count >= capacity) break;
            const encoded = batched.take(window) orelse self.encodePcmGated(self.allocator, window, options.control) catch break;
            const job = self.queueWindow(allocator, encoded, options, &encodings, &jobs, transcript) catch break;
            job.submitted = true;
            self.submitDecode(job, options.control) catch {
                job.submitted = false;
                break;
            };
            ahead_windows[ahead_count] = window;
            ahead_count += 1;
        };
        encoding = false;
        _ = self.encoders_busy.fetchSub(1, .acq_rel);
        if (helper) |thread| {
            thread.join();
            helper = null;
        }
        // The caller's next audio (`TranscribeOptions.next`) encodes while
        // this call's windows decode on the lane.
        const ahead: ?[]const f32 = if (next_windows.len != 0) null else if (self.encodeAhead(options.encode_ahead)) if (next_one) |next|
            // A window an earlier call already prepared (encoded and
            // decoded in its batch) is not encoded again.
            (if (next.len >= min_piece and next.len <= max_piece and self.aheadFree(options.ahead_owner) and !self.holdsPrepared(options.ahead_owner, next)) next else null)
        else
            null else null;
        const Waiter = struct {
            model: *Model,
            jobs: []const *DecodeJob,
            control: ?parakeet_arch.ExecutionControl,
            failure: ?anyerror = null,
            fn run(w: *@This()) void {
                for (w.jobs) |job| w.model.awaitDecode(job, w.control) catch |err| {
                    w.failure = err;
                    return;
                };
            }
        };
        const decode_start = platform.time.monotonicNs();
        var waiter = Waiter{ .model = self, .jobs = jobs.items, .control = options.control };
        const waiting: ?std.Thread = if (ahead != null) std.Thread.spawn(.{}, Waiter.run, .{&waiter}) catch null else null;
        if (waiting) |thread| {
            if (self.encodePcmGated(self.allocator, ahead.?, options.control)) |made| self.keepAhead(options.ahead_owner, ahead.?, made) else |_| {}
            thread.join();
        } else waiter.run();
        if (waiter.failure) |err| return err;
        if (platform.env.getenvBoolDefault("ANTFLY_PARAKEET_TDT_TRACE", false)) {
            var prepared_taken: usize = 0;
            for (jobs.items[0..own]) |job| if (job.window.hidden.len == 0) {
                prepared_taken += 1;
            };
            std.debug.print("parakeet call: own={d} prepared_taken={d} batched={d} ahead={d} next_windows={d} prepared_run={} encode_ahead={}\n", .{ own, prepared_taken, batched.count, ahead_count, next_windows.len, prepared_run, ahead != null });
        }
        transcript.timing.decode_ns += platform.time.monotonicNs() -| decode_start;
        for (jobs.items[0..own], starts.items) |job, piece_start| {
            const tokens = try job.result.tokens;
            transcript.timing.decode_steps += job.result.steps;
            try transcript.add(tokens, piece_start, .{});
        }
        for (jobs.items[own..][0..ahead_count], ahead_windows[0..ahead_count]) |job, window| {
            const tokens = job.result.tokens catch continue;
            // The slot owns the tokens from here.
            job.result.tokens = error.Unexpected;
            self.keepPrepared(options.ahead_owner, window, .{ .owner = options.ahead_owner, .samples = window.len, .fingerprint = 0, .made_ns = 0, .encoded = .{ .hidden = &.{}, .frames = job.window.frames }, .tokens = tokens, .steps = job.result.steps });
        }
        if (options.max_tokens) |limit| if (transcript.token_count > limit) return error.InferenceOutputTokensExceeded;
    }

    /// A call's windows encoded ahead in batched forwards, each taken once
    /// by the piece it was made from (`transcribeBatched`).
    const Prefetched = struct {
        filled: bool = false,
        pieces: [parakeet_arch.max_encoder_batch][]const f32 = undefined,
        encoded: [parakeet_arch.max_encoder_batch]?Encoded = @splat(null),
        count: usize = 0,

        fn fill(self: *Prefetched, model: *Model, pieces: []const []const f32, control: ?parakeet_arch.ExecutionControl) !void {
            self.filled = true;
            if (pieces.len < 2) return;
            var out: [parakeet_arch.max_encoder_batch]Encoded = undefined;
            try model.encodeManyGated(model.allocator, pieces, out[0..pieces.len], control);
            for (pieces, out[0..pieces.len], 0..) |piece, encoded, i| {
                self.pieces[i] = piece;
                self.encoded[i] = encoded;
            }
            self.count = pieces.len;
        }

        fn take(self: *Prefetched, piece: []const f32) ?Encoded {
            for (self.pieces[0..self.count], self.encoded[0..self.count]) |held, *slot| {
                if (slot.* == null or held.ptr != piece.ptr or held.len != piece.len) continue;
                const value = slot.*.?;
                slot.* = null;
                return value;
            }
            return null;
        }

        fn deinit(self: *Prefetched, allocator: std.mem.Allocator) void {
            for (self.encoded[0..self.count]) |slot| if (slot) |value| allocator.free(value.hidden);
        }
    };

    /// Text and word timings of a call's windows, in order.
    const Assembled = struct {
        model: *Model,
        allocator: std.mem.Allocator,
        text: std.ArrayListUnmanaged(u8) = .empty,
        words: std.ArrayListUnmanaged(parakeet.Vocab.WordSpan) = .empty,
        words_complete: bool = true,
        timing: parakeet_arch.Timing = .{},
        token_count: usize = 0,

        fn deinit(self: *Assembled) void {
            self.text.deinit(self.allocator);
            self.words.deinit(self.allocator);
        }

        /// A window's tokens from sample `start`, and the timing its decode
        /// reported (its encoder, decode and step counts).
        fn add(self: *Assembled, tokens: []const parakeet_arch.Token, start: usize, timing: parakeet_arch.Timing) !void {
            const model = self.model;
            const allocator = self.allocator;
            self.timing.encoder_ns += timing.encoder_ns;
            self.timing.decode_ns += timing.decode_ns;
            self.timing.encoder_frames += timing.encoder_frames;
            self.timing.decode_steps += timing.decode_steps;
            self.timing.joint_ns += timing.joint_ns;
            self.timing.predictor_ns += timing.predictor_ns;
            self.token_count += tokens.len;
            const rate: f64 = @floatFromInt(model.config.sampling_rate);
            const frame_ms = parakeet_arch.frameSeconds(model.config) * 1000.0;
            const timed_ids = try allocator.alloc(parakeet.Vocab.TimedId, tokens.len);
            defer allocator.free(timed_ids);
            const piece_ms = @as(f64, @floatFromInt(start)) * 1000.0 / rate;
            for (timed_ids, tokens) |*timed, token| timed.* = .{
                .id = token.id,
                .start_ms = @intFromFloat(piece_ms + @as(f64, @floatFromInt(token.frame)) * frame_ms),
                .end_ms = @intFromFloat(piece_ms + @as(f64, @floatFromInt(token.frame + token.duration)) * frame_ms),
            };
            var decoded = try model.vocab.decodeTimed(allocator, timed_ids);
            defer decoded.deinit(allocator);
            if (decoded.text.len == 0) return;
            if (self.text.items.len > 0) try self.text.append(allocator, ' ');
            if (decoded.words.len == 0) self.words_complete = false;
            try self.words.ensureUnusedCapacity(allocator, decoded.words.len);
            for (decoded.words) |word| self.words.appendAssumeCapacity(.{ .start = self.text.items.len + word.start, .end = self.text.items.len + word.end, .start_ms = word.start_ms, .end_ms = word.end_ms });
            try self.text.appendSlice(allocator, decoded.text);
        }

        fn finish(self: *Assembled, samples: usize) !Result {
            const allocator = self.allocator;
            if (!self.words_complete) self.words.clearRetainingCapacity();
            const owned_words = try self.words.toOwnedSlice(allocator);
            errdefer allocator.free(owned_words);
            const rate: f64 = @floatFromInt(self.model.config.sampling_rate);
            return .{
                .text = try self.text.toOwnedSlice(allocator),
                .words = owned_words,
                .timing = self.timing,
                .audio_seconds = @as(f64, @floatFromInt(samples)) / rate,
                .tokens = self.token_count,
            };
        }
    };

    pub fn transcribeEncoded(self: *Model, bytes: []const u8, max_chunk_seconds: u32) !Result {
        var decoded = try audio.decode(self.allocator, bytes, .{});
        defer decoded.deinit();
        const pcm = try audio.copyOrResample(self.allocator, decoded.samples, decoded.sample_rate, self.config.sampling_rate);
        defer self.allocator.free(pcm);
        return self.transcribePcm(pcm, max_chunk_seconds);
    }
};

const nemo_names = @import("models/parakeet_nemo_names.zig");

fn isNemoExport(store: tensor_store_mod.TensorStore) bool {
    const file = store.ggufFile() orelse return false;
    for (file.tensors) |tensor| if (std.mem.eql(u8, tensor.name, "encoder.pre_encode.out.weight")) return true;
    return false;
}

/// Model (transformers) names of every tensor the architecture may read.
fn tensorNames(allocator: std.mem.Allocator, store: tensor_store_mod.TensorStore) ![][]const u8 {
    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    errdefer {
        for (names.items) |name| allocator.free(name);
        names.deinit(allocator);
    }
    if (store.ggufFile()) |file| {
        const nemo = isNemoExport(store);
        try names.ensureTotalCapacity(allocator, file.tensors.len);
        for (file.tensors) |tensor| {
            if (nemo and nemo_names.unused(tensor.name)) continue;
            var buf: [256]u8 = undefined;
            const name = if (nemo) nemo_names.toModel(&buf, tensor.name) orelse tensor.name else tensor.name;
            names.appendAssumeCapacity(try allocator.dupe(u8, name));
        }
    } else if (store.singleSafetensorsReader()) |reader| {
        try names.ensureTotalCapacity(allocator, reader.header.tensors.count());
        var it = reader.header.tensors.iterator();
        while (it.next()) |entry| {
            // BatchNorm step counters are training state.
            if (std.mem.endsWith(u8, entry.key_ptr.*, "num_batches_tracked")) continue;
            names.appendAssumeCapacity(try allocator.dupe(u8, entry.key_ptr.*));
        }
        // Checkpoint payload order also bounds cold file readahead when the
        // CUDA loader copies each tensor into its final device allocation.
        std.mem.sort([]const u8, names.items, &reader.header, struct {
            fn less(header: *const safetensors.Header, lhs: []const u8, rhs: []const u8) bool {
                return header.tensors.get(lhs).?.data_start < header.tensors.get(rhs).?.data_start;
            }
        }.less);
    } else return error.UnsupportedParakeetWeights;
    return names.toOwnedSlice(allocator);
}

// ---------------------------------------------------------------------------
// CLI

pub const CliOptions = struct {
    model_dir: []const u8,
    audio_paths: []const []const u8,
    precision: Precision = .f32,
    backend: Backend = .native,
    weights: ?[]const u8 = null,
    /// Comma-separated dictionary entries to bias the TDT decode towards.
    dictionary: ?[]const u8 = null,
    /// Transcriptions of each file; the first prints its text.
    repeat: usize = 1,
};

/// `transcribe <parakeet-dir> <audio>... [--precision f32|f16|q8_0|q4_0|q4_k] [--weights <file>]`.
/// Prints one JSON line per transcription. A recording is cut into windows
/// of at most 30 s at the quietest point near each boundary and the windows
/// run through the server's Parakeet session and pipeline
/// (`long_transcription.transcribeLong`), so the CLI measures the served
/// route.
pub fn transcribeMain(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) return error.InvalidArguments;
    var paths: std.ArrayListUnmanaged([]const u8) = .empty;
    defer paths.deinit(allocator);
    var opts = CliOptions{ .model_dir = args[0], .audio_paths = &.{} };
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--precision") or std.mem.eql(u8, arg, "--variant")) {
            i += 1;
            if (i >= args.len) return error.MissingArgument;
            opts.precision = Precision.parse(args[i]) orelse return error.InvalidPrecision;
        } else if (std.mem.eql(u8, arg, "--weights")) {
            i += 1;
            if (i >= args.len) return error.MissingArgument;
            opts.weights = args[i];
        } else if (std.mem.eql(u8, arg, "--backend")) {
            i += 1;
            if (i >= args.len) return error.MissingArgument;
            opts.backend = std.meta.stringToEnum(Backend, args[i]) orelse return error.InvalidBackend;
        } else if (std.mem.eql(u8, arg, "--dictionary")) {
            i += 1;
            if (i >= args.len) return error.MissingArgument;
            opts.dictionary = args[i];
        } else if (std.mem.eql(u8, arg, "--repeat")) {
            i += 1;
            if (i >= args.len) return error.MissingArgument;
            opts.repeat = @max(try std.fmt.parseInt(usize, args[i], 10), 1);
        } else if (std.mem.startsWith(u8, arg, "--")) {
            return error.InvalidArguments;
        } else try paths.append(allocator, arg);
    }
    if (paths.items.len == 0) return error.InvalidArguments;

    const parakeet_session = @import("execution/parakeet_session.zig");
    const parakeet_transcription = @import("pipelines/parakeet_transcription.zig");
    const long_transcription = @import("pipelines/long_transcription.zig");
    const weights = if (opts.weights) |path| try allocator.dupe(u8, path) else try weightsPath(allocator, opts.model_dir, opts.precision);
    defer allocator.free(weights);
    const load_start = platform.time.monotonicNs();
    const backend_type: @import("backends/backends.zig").BackendType = switch (opts.backend) {
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
    };
    var loaded = try Model.load(allocator, io, opts.model_dir, weights, opts.backend);
    var session = parakeet_session.fromModel(allocator, loaded, backend_type) catch |err| {
        loaded.deinit();
        return err;
    };
    defer session.close();
    const model = parakeet_session.modelOf(session).?;
    const load_ms = @as(f64, @floatFromInt(platform.time.monotonicNs() -| load_start)) / 1e6;
    const sequences: []const i32 = if (opts.dictionary) |list| try compileCliDictionary(allocator, opts.model_dir, model.config, list) else &.{};
    defer allocator.free(sequences);
    parakeet_session.setDictionary(session, sequences).?;

    for (paths.items) |path| {
        const bytes = try c_file.readFile(allocator, path);
        defer allocator.free(bytes);
        var decoded = try audio.decode(allocator, bytes, .{});
        defer decoded.deinit();
        for (0..opts.repeat) |_| {
            var pipeline: parakeet_transcription.Pipeline = .{
                .allocator = allocator,
                .session = session,
                .control = .{ .io = io, .native_call_policy = .in_process },
                .tokens_remaining = null,
                .max_decode_working_bytes = audio.default_decode_working_bytes,
            };
            const start = platform.time.monotonicNs();
            var result = try long_transcription.transcribeLong(allocator, &pipeline, decoded.samples, decoded.sample_rate, .{});
            const elapsed_ns = platform.time.monotonicNs() -| start;
            defer result.deinit();
            const audio_seconds = @as(f64, @floatFromInt(decoded.samples.len)) / @as(f64, @floatFromInt(decoded.sample_rate));
            try writeJson(allocator, path, weights, opts.backend, &result, audio_seconds, elapsed_ns, load_ms, model.weight_bytes);
        }
    }
}

/// `list`'s comma-separated entries as dictionary sequences
/// (`parakeet_dictionary.compile`), with the model's tokenizer.
fn compileCliDictionary(allocator: std.mem.Allocator, model_dir: []const u8, config: parakeet.Config, list: []const u8) ![]const i32 {
    const path = try std.fs.path.join(allocator, &.{ model_dir, "tokenizer.json" });
    defer allocator.free(path);
    const bytes = try c_file.readFile(allocator, path);
    defer allocator.free(bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(allocator, bytes);
    defer tokenizer.deinitSelf();
    var entries: std.ArrayListUnmanaged([]const u8) = .empty;
    defer entries.deinit(allocator);
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |entry| try entries.append(allocator, entry);
    const compiled = try @import("architectures/parakeet_dictionary.zig").compile(allocator, tokenizer.tokenizer(), @intCast(config.blank_token_id), entries.items);
    print("dictionary: {d} of {d} entries used\n", .{ compiled.entries_used, entries.items.len });
    return compiled.sequences;
}

fn writeJson(allocator: std.mem.Allocator, path: []const u8, weights: []const u8, backend: Backend, result: anytype, audio_seconds: f64, elapsed_ns: u64, load_ms: f64, weight_bytes: usize) !void {
    var buf: std.Io.Writer.Allocating = .init(allocator);
    defer buf.deinit();
    const ms = struct {
        fn f(ns: u64) f64 {
            return @as(f64, @floatFromInt(ns)) / 1e6;
        }
    }.f;
    const t = result.timing;
    try std.json.Stringify.value(.{
        .audio = path,
        .weights = std.fs.path.basename(weights),
        .backend = @tagName(backend),
        .text = result.text,
        .audio_seconds = audio_seconds,
        .tokens = result.output_tokens,
        .windows = result.windows,
        .weight_bytes = weight_bytes,
        .timing_ms = .{
            .load = load_ms,
            .features = ms(t.mel_ns),
            .encoder = ms(t.encoder_ns),
            .decode = ms(t.decode_ns),
            .transcription = ms(elapsed_ns),
            .decode_steps = t.decode_steps,
        },
        .rtf = ms(elapsed_ns) / 1000.0 / audio_seconds,
    }, .{}, &buf.writer);
    print("{s}\n", .{buf.written()});
}

// ---------------------------------------------------------------------------
// GGUF variant export

/// Storage type for one tensor of a `precision` export.
///
/// Encoder projection matrices (the bulk of the parameters) take the
/// requested format. Output heads and the small prediction network stay at
/// Q8_0 for 4-bit exports, as Whisper keeps its token projection at Q8_0 or
/// better. An F16 export keeps the TDT decoder (`decoder.`, `joint.`,
/// `encoder_projector.`) F32: F16 decode weights changed one window of the
/// 60 min speaker mix (plan-execution.md, "Parakeet's TDT decode in F16"),
/// and they are 20 MB. Convolution kernels, norms, biases and the embedding
/// table stay F32: they are small and the conv/embedding kernels read dense
/// values.
pub fn tensorType(precision: Precision, name: []const u8, shape: []const i64) gguf.tensor_types.KnownTensorType {
    if (precision == .f32 or !std.mem.endsWith(u8, name, ".weight")) return .F32;
    const matrix = shape.len == 2 or (shape.len == 3 and shape[2] == 1);
    if (!matrix) return .F32;
    if (std.mem.indexOf(u8, name, "subsampling.layers.") != null or std.mem.endsWith(u8, name, "decoder.embedding.weight")) return .F32;
    const in_dim = shape[1];
    const transducer = std.mem.startsWith(u8, name, "joint.") or std.mem.startsWith(u8, name, "decoder.") or
        std.mem.startsWith(u8, name, "encoder_projector.");
    const head = transducer or std.mem.startsWith(u8, name, "ctc_head.");
    return switch (precision) {
        .f32 => .F32,
        .f16 => if (transducer) .F32 else .F16,
        .q8_0 => if (@mod(in_dim, 32) == 0) .Q8_0 else .F16,
        .q4_0, .q4_k => if (head)
            (if (@mod(in_dim, 32) == 0) .Q8_0 else .F16)
        else if (precision == .q4_k and @mod(in_dim, 256) == 0)
            .Q4_K
        else if (@mod(in_dim, 32) == 0)
            .Q4_0
        else
            .F16,
    };
}

/// Write `model.<FORMAT>.gguf` from `model.safetensors`. Returns the path.
pub fn exportVariant(allocator: std.mem.Allocator, io: std.Io, model_dir: []const u8, precision: Precision, output: ?[]const u8) ![]u8 {
    _ = try loadConfig(allocator, model_dir);
    const source_path = try std.fs.path.join(allocator, &.{ model_dir, "model.safetensors" });
    defer allocator.free(source_path);
    var reader = try safetensors.MMapReader.openFileAbsolute(allocator, source_path);
    defer reader.deinit();

    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    defer names.deinit(allocator);
    var it = reader.header.tensors.iterator();
    while (it.next()) |entry| {
        if (std.mem.endsWith(u8, entry.key_ptr.*, "num_batches_tracked")) continue;
        try names.append(allocator, entry.key_ptr.*);
    }
    std.mem.sort([]const u8, names.items, {}, struct {
        fn less(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.order(u8, a, b) == .lt;
        }
    }.less);

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const specs = try a.alloc(gguf.writer.TensorSpec, names.items.len);
    for (names.items, specs) |name, *spec| {
        const meta = reader.header.tensors.get(name).?;
        // GGUF dimensions run innermost first; trailing unit kernel axes
        // of pointwise convolutions are dropped so they load as matrices.
        var shape = meta.shape;
        if (shape.len == 3 and shape[2] == 1) shape = shape[0..2];
        const dims = try a.alloc(u64, shape.len);
        for (shape, 0..) |dim, i| dims[shape.len - 1 - i] = @intCast(dim);
        spec.* = .{ .name = name, .dimensions = dims, .tensor_type = .{ .known = tensorType(precision, name, meta.shape) } };
    }
    const metadata = [_]gguf.format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "parakeet" } },
    };
    var layout = try gguf.writer.buildLayout(allocator, &metadata, specs);
    defer layout.deinit(allocator);

    const out_path = if (output) |path| try allocator.dupe(u8, path) else blk: {
        const name = try std.fmt.allocPrint(allocator, "model.{s}.gguf", .{precision.suffix()});
        defer allocator.free(name);
        break :blk try std.fs.path.join(allocator, &.{ model_dir, name });
    };
    errdefer allocator.free(out_path);
    const out_dir = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(out_path) orelse ".", .{});
    defer out_dir.close(io);
    const out_name = std.fs.path.basename(out_path);
    if (out_dir.openFile(io, out_name, .{})) |existing| {
        defer existing.close(io);
        if (reader.mmap_region) |region| {
            if (try c_file.sameOpenFile(existing.handle, region.fd)) return error.ConflictingExportPaths;
        }
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    var staged = try out_dir.createFileAtomic(io, out_name, .{ .replace = true });
    defer staged.deinit(io);
    const file = staged.file;
    try file.writeStreamingAll(io, layout.header_bytes);
    var position: u64 = layout.header_bytes.len;
    const data_start = std.mem.alignForward(u64, position, layout.alignment);
    const zeros: [64]u8 = @splat(0);
    try file.writeStreamingAll(io, zeros[0..@intCast(data_start - position)]);
    position = data_start;

    var quantized_bytes: usize = 0;
    for (names.items, specs, layout.offsets) |name, spec, offset| {
        const target = data_start + offset;
        if (target - position > zeros.len) return error.InvalidGgufLayout;
        try file.writeStreamingAll(io, zeros[0..@intCast(target - position)]);
        position = target;
        var tensor = try reader.readTensor(name);
        defer tensor.deinit();
        const values = try denseF32(allocator, &tensor);
        defer allocator.free(values);
        const bytes = try encode(allocator, spec.tensor_type.known, values);
        defer allocator.free(bytes);
        try file.writeStreamingAll(io, bytes);
        position += bytes.len;
        quantized_bytes += bytes.len;
    }
    try staged.replace(io);
    print("parakeet-export precision={s} tensors={d} data_bytes={d} output={s}\n", .{ precision.suffix(), names.items.len, quantized_bytes, out_path });
    return out_path;
}

fn denseF32(allocator: std.mem.Allocator, tensor: *const @import("backends/tensor.zig").Tensor) ![]f32 {
    const count = tensor.elementCount();
    const out = try allocator.alloc(f32, count);
    errdefer allocator.free(out);
    switch (tensor.dtype) {
        .f32 => @memcpy(std.mem.sliceAsBytes(out), tensor.data[0 .. count * 4]),
        .f16 => for (out, 0..) |*v, i| {
            v.* = @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, tensor.data[i * 2 ..][0..2], .little))));
        },
        .bf16 => for (out, 0..) |*v, i| {
            v.* = @bitCast(@as(u32, std.mem.readInt(u16, tensor.data[i * 2 ..][0..2], .little)) << 16);
        },
        else => return error.UnsupportedDType,
    }
    return out;
}

fn encode(allocator: std.mem.Allocator, kind: gguf.tensor_types.KnownTensorType, values: []const f32) ![]u8 {
    const codec = gguf.quant_codec;
    return switch (kind) {
        .F32 => allocator.dupe(u8, std.mem.sliceAsBytes(values)),
        .F16 => blk: {
            const out = try allocator.alloc(u8, values.len * 2);
            for (values, 0..) |v, i| std.mem.writeInt(u16, out[i * 2 ..][0..2], @bitCast(@as(f16, @floatCast(v))), .little);
            break :blk out;
        },
        .Q8_0 => codec.quantizeQ8_0FromF32(allocator, values),
        .Q4_0 => codec.quantizeQ4_0FromF32(allocator, values),
        .Q4_K => codec.quantizeQ4_KFromF32(allocator, values),
        else => error.UnsupportedTensorType,
    };
}

test "parakeet export keeps heads at q8_0 and kernels dense for 4-bit variants" {
    try built_architectures.skipUnless(.parakeet);
    const T = gguf.tensor_types.KnownTensorType;
    try std.testing.expectEqual(T.Q4_0, tensorType(.q4_0, "encoder.layers.0.feed_forward1.linear1.weight", &.{ 4096, 1024 }));
    try std.testing.expectEqual(T.Q4_0, tensorType(.q4_0, "encoder.layers.3.conv.pointwise_conv1.weight", &.{ 2048, 1024, 1 }));
    try std.testing.expectEqual(T.F32, tensorType(.q4_0, "encoder.layers.3.conv.depthwise_conv.weight", &.{ 1024, 1, 9 }));
    try std.testing.expectEqual(T.Q8_0, tensorType(.q4_0, "joint.head.weight", &.{ 8198, 640 }));
    try std.testing.expectEqual(T.Q8_0, tensorType(.q4_0, "ctc_head.weight", &.{ 1025, 1024, 1 }));
    try std.testing.expectEqual(T.F32, tensorType(.q4_0, "decoder.embedding.weight", &.{ 8193, 640 }));
    try std.testing.expectEqual(T.F32, tensorType(.f16, "encoder.subsampling.layers.0.weight", &.{ 256, 1, 3, 3 }));
    try std.testing.expectEqual(T.F16, tensorType(.f16, "encoder.subsampling.linear.weight", &.{ 1024, 4096 }));
    try std.testing.expectEqual(T.F16, tensorType(.f16, "ctc_head.weight", &.{ 1025, 1024, 1 }));
    try std.testing.expectEqual(T.F32, tensorType(.f16, "joint.head.weight", &.{ 8198, 640 }));
    try std.testing.expectEqual(T.F32, tensorType(.f16, "decoder.decoder_projector.weight", &.{ 640, 640 }));
    try std.testing.expectEqual(T.F32, tensorType(.f16, "encoder_projector.weight", &.{ 640, 1024 }));
    try std.testing.expectEqual(T.Q4_K, tensorType(.q4_k, "encoder.layers.0.self_attn.q_proj.weight", &.{ 1024, 1024 }));
    try std.testing.expectEqual(T.F32, tensorType(.f16, "encoder.layers.0.self_attn.bias_u", &.{ 8, 128 }));
    try std.testing.expectEqual(Precision.q4_0, Precision.parse("q4").?);
    try std.testing.expectEqual(Precision.f16, Precision.parse("16").?);
}

test "parakeet export preserves its source and publishes complete output" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const model_dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(model_dir);
    const source = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(source);
    const config = "{\"model_type\":\"parakeet_ctc\",\"encoder_config\":{}}";
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = config });
    const header =
        \\{"ctc_head.bias":{"dtype":"F32","shape":[1],"data_offsets":[0,4]}}
    ;
    var bytes: [8 + header.len + 4]u8 = @splat(0);
    std.mem.writeInt(u64, bytes[0..8], header.len, .little);
    @memcpy(bytes[8..][0..header.len], header);
    try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = &bytes });
    try std.testing.expectError(error.ConflictingExportPaths, exportVariant(a, io, model_dir, .f32, source));
    const original = try c_file.readFile(a, source);
    defer a.free(original);
    try std.testing.expectEqualSlices(u8, &bytes, original);

    const output = try exportVariant(a, io, model_dir, .f32, null);
    defer a.free(output);
    const data = try c_file.readFile(a, output);
    defer a.free(data);
    var file = try gguf.format.parseStructure(a, data);
    defer file.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), file.tensors.len);
    try std.testing.expectEqualStrings("ctc_head.bias", file.tensors[0].name);
}

test "parakeet encoder forward made during the previous decode gives the same transcript" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            if (model.encodeAhead(true)) {
                try checkEncodeAhead(a, &model);
                checked += 1;
            }
        } else |err| if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
    }
    if (checked == 0) return error.SkipZigTest;
}

fn checkEncodeAhead(a: std.mem.Allocator, model: *Model) !void {
    var pcm_list: std.ArrayListUnmanaged(f32) = .empty;
    defer pcm_list.deinit(a);
    for (0..2) |_| {
        const bytes = try c_file.readFile(a, "src/testdata/video/codecs/aac-lc-speech-en.m4a.reference.wav");
        defer a.free(bytes);
        var decoded = try audio.decode(a, bytes, .{});
        defer decoded.deinit();
        const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, model.config.sampling_rate);
        defer a.free(samples);
        try pcm_list.appendSlice(a, samples);
    }
    const pcm = pcm_list.items;
    const chunk_seconds: u32 = @intCast(@max(1, pcm.len / model.config.sampling_rate / 3));
    // Chunks of one call.
    var expected = try model.transcribePcmWithOptions(a, pcm, chunk_seconds, .{ .encode_ahead = false });
    defer expected.deinit(a);
    try std.testing.expect(expected.tokens > 0);
    var actual = try model.transcribePcmWithOptions(a, pcm, chunk_seconds, .{ .encode_ahead = true });
    defer actual.deinit(a);
    try std.testing.expectEqualStrings(expected.text, actual.text);
    try std.testing.expectEqual(expected.tokens, actual.tokens);
    try std.testing.expectEqual(expected.timing.decode_steps, actual.timing.decode_steps);
    try std.testing.expect(model.heldAheads() == 0);

    // Windows of successive calls: the second finds its forward waiting.
    const head = pcm[0 .. pcm.len / 2];
    const tail = pcm[pcm.len / 2 ..];
    var tail_expected = try model.transcribePcmWithOptions(a, tail, 30, .{ .encode_ahead = false });
    defer tail_expected.deinit(a);
    var head_result = try model.transcribePcmWithOptions(a, head, 30, .{ .next = tail, .ahead_owner = 7 });
    defer head_result.deinit(a);
    try std.testing.expect(model.holdsAhead(7));
    // Another caller neither takes it nor replaces it: it gets a slot of its own.
    var other = try model.transcribePcmWithOptions(a, tail, 30, .{ .next = head, .ahead_owner = 8 });
    defer other.deinit(a);
    try std.testing.expectEqualStrings(tail_expected.text, other.text);
    try std.testing.expect(model.holdsAhead(7) and model.holdsAhead(8));
    var tail_result = try model.transcribePcmWithOptions(a, tail, 30, .{ .ahead_owner = 7 });
    defer tail_result.deinit(a);
    try std.testing.expect(!model.holdsAhead(7));
    try std.testing.expectEqualStrings(tail_expected.text, tail_result.text);
    try std.testing.expectEqual(tail_expected.tokens, tail_result.tokens);
    // A forward prepared for other audio is dropped, not decoded.
    var mismatch = try model.transcribePcmWithOptions(a, head, 30, .{ .next = tail, .ahead_owner = 7 });
    defer mismatch.deinit(a);
    var head_again = try model.transcribePcmWithOptions(a, head, 30, .{ .ahead_owner = 7 });
    defer head_again.deinit(a);
    try std.testing.expect(!model.holdsAhead(7));
    try std.testing.expectEqualStrings(head_result.text, head_again.text);
    var other_again = try model.transcribePcmWithOptions(a, head, 30, .{ .ahead_owner = 8 });
    defer other_again.deinit(a);
    try std.testing.expect(model.heldAheads() == 0);
    try std.testing.expectEqualStrings(head_result.text, other_again.text);

    // Several windows named ahead decode in the first call's batch; each
    // later call takes its tokens.
    if (model.device_decoder != null) {
        const third = pcm.len / 3;
        const pieces = [_][]const f32{ pcm[0..third], pcm[third .. 2 * third], pcm[2 * third ..] };
        var alone: [3]Model.Result = undefined;
        var made: usize = 0;
        defer for (alone[0..made]) |*result| result.deinit(a);
        for (pieces, &alone) |piece, *result| {
            result.* = try model.transcribePcmWithOptions(a, piece, 30, .{ .encode_ahead = false });
            made += 1;
        }
        var first = try model.transcribePcmWithOptions(a, pieces[0], 30, .{ .next_windows = pieces[1..], .ahead_owner = 9 });
        defer first.deinit(a);
        // Both later windows are prepared, decoded.
        try std.testing.expectEqual(@as(usize, 2), model.heldAheads());
        try std.testing.expectEqualStrings(alone[0].text, first.text);
        for (pieces[1..], alone[1..], 1..) |piece, expected_piece, index| {
            // Each later call names the windows after it, as a long
            // transcription does: they are prepared already.
            var later = try model.transcribePcmWithOptions(a, piece, 30, .{ .next_windows = pieces[index + 1 ..], .ahead_owner = 9 });
            defer later.deinit(a);
            try std.testing.expectEqualStrings(expected_piece.text, later.text);
            try std.testing.expectEqual(expected_piece.tokens, later.tokens);
            try std.testing.expectEqual(expected_piece.timing.decode_steps, later.timing.decode_steps);
        }
        try std.testing.expect(model.heldAheads() == 0);
    }
}

test "parakeet callers transcribing at once get the transcripts they get alone" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.heap.smp_allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            try checkConcurrentCallers(a, &model);
            checked += 1;
        } else |err| if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
    }
    if (checked == 0) return error.SkipZigTest;
}

fn checkConcurrentCallers(a: std.mem.Allocator, model: *Model) !void {
    var pcm_list: std.ArrayListUnmanaged(f32) = .empty;
    defer pcm_list.deinit(a);
    for (0..2) |_| {
        inline for (.{ "aac-lc-speech-en.m4a.reference.wav", "aac-lc-music.m4a.reference.wav" }) |name| {
            const bytes = try c_file.readFile(a, "src/testdata/video/codecs/" ++ name);
            defer a.free(bytes);
            var decoded = try audio.decode(a, bytes, .{});
            defer decoded.deinit();
            const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, model.config.sampling_rate);
            defer a.free(samples);
            try pcm_list.appendSlice(a, samples);
        }
    }
    const pcm = pcm_list.items;
    // Four recordings: the whole clip, its halves, and the clip again
    // as two windows of one caller.
    const head = pcm[0 .. pcm.len / 2];
    const tail = pcm[pcm.len / 2 ..];
    const Job = struct {
        model: *Model,
        pcm: []const f32,
        next: ?[]const f32 = null,
        owner: u64 = 0,
        then: ?[]const f32 = null,
        text: []u8 = &.{},
        then_text: []u8 = &.{},
        failure: ?anyerror = null,
        fn run(job: *@This()) void {
            job.go() catch |err| {
                job.failure = err;
            };
        }
        fn go(job: *@This()) !void {
            var first = try job.model.transcribePcmWithOptions(std.heap.smp_allocator, job.pcm, 30, .{ .next = job.next, .ahead_owner = job.owner });
            defer first.deinit(std.heap.smp_allocator);
            job.text = try std.heap.smp_allocator.dupe(u8, first.text);
            if (job.then) |then| {
                var second = try job.model.transcribePcmWithOptions(std.heap.smp_allocator, then, 30, .{ .ahead_owner = job.owner });
                defer second.deinit(std.heap.smp_allocator);
                job.then_text = try std.heap.smp_allocator.dupe(u8, second.text);
            }
        }
    };
    var alone: [3][]u8 = undefined;
    for ([_][]const f32{ pcm[0..@min(pcm.len, 30 * @as(usize, model.config.sampling_rate))], head, tail }, &alone) |piece, *text| {
        var result = try model.transcribePcmWithOptions(a, piece, 30, .{ .encode_ahead = false });
        defer result.deinit(a);
        text.* = try a.dupe(u8, result.text);
    }
    defer for (alone) |text| a.free(text);
    for (0..2) |_| {
        var jobs = [_]Job{
            .{ .model = model, .pcm = pcm[0..@min(pcm.len, 30 * @as(usize, model.config.sampling_rate))] },
            .{ .model = model, .pcm = head },
            .{ .model = model, .pcm = tail },
            .{ .model = model, .pcm = head, .next = tail, .owner = 31, .then = tail },
        };
        var threads: [jobs.len]std.Thread = undefined;
        for (&jobs, &threads) |*job, *thread| thread.* = try std.Thread.spawn(.{}, Job.run, .{job});
        for (threads) |thread| thread.join();
        defer for (jobs) |job| {
            std.heap.smp_allocator.free(job.text);
            std.heap.smp_allocator.free(job.then_text);
        };
        for (jobs) |job| if (job.failure) |err| return err;
        try std.testing.expectEqualStrings(alone[0], jobs[0].text);
        try std.testing.expectEqualStrings(alone[1], jobs[1].text);
        try std.testing.expectEqualStrings(alone[2], jobs[2].text);
        try std.testing.expectEqualStrings(alone[1], jobs[3].text);
        try std.testing.expectEqualStrings(alone[2], jobs[3].then_text);
        try std.testing.expect(model.heldAheads() == 0);
        // The scratch kept while the callers overlapped is returned when
        // the last one finishes.
        try std.testing.expectEqual(@as(usize, 0), model.scratch_users);
        if (comptime build_options.enable_metal) try std.testing.expect(model.frame_scratch == null);
    }
}

/// Tokens of `reference`'s native device decoder without a plan: the
/// reference the backends' planned decoders are compared with. It gave the
/// former host step loop's tokens and steps, with and without dictionaries.
fn referenceTokens(reference: *Model, a: std.mem.Allocator, encoded: Model.Encoded, timing: *parakeet_arch.Timing, options: parakeet_arch.TranscribeOptions) ![]parakeet_arch.Token {
    const decoder = &reference.device_decoder.?;
    if (decoder.planned) try decoder.setPlanned(false);
    return decoder.decode(a, encoded.hidden, encoded.frames, timing, options);
}

/// A dictionary as a user would write one for a recording: the words (and
/// word pairs) `words` spells, from another hearing of the same speech, and
/// near spellings of the words `near` spells (a vowel changed, a letter
/// doubled or added). Their pieces sound like the transcript's, so the
/// decoder takes some (and completes the phrase) and starts others that
/// cannot complete (and rewinds).
fn editingDictionary(a: std.mem.Allocator, model: *Model, model_dir: []const u8, words: []const parakeet_arch.Token, near: []const parakeet_arch.Token) ![]i32 {
    var arena_state = std.heap.ArenaAllocator.init(a);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var entries: std.ArrayListUnmanaged([]const u8) = .empty;
    for ([_][]const parakeet_arch.Token{ words, near }, 0..) |tokens, source| {
        const ids = try arena.alloc(u32, tokens.len);
        for (ids, tokens) |*id, token| id.* = token.id;
        const text = try model.vocab.decode(arena, ids);
        var it = std.mem.tokenizeAny(u8, text, " ,.!?;:\"");
        var previous: ?[]const u8 = null;
        while (it.next()) |word| {
            defer previous = word;
            if (source == 0) {
                try entries.append(arena, word);
                if (previous) |before| try entries.append(arena, try std.mem.concat(arena, u8, &.{ before, " ", word }));
                continue;
            }
            if (word.len < 4) continue;
            for (0..word.len) |at| {
                const c = std.ascii.toLower(word[at]);
                if (std.mem.indexOfScalar(u8, "aeiou", c) != null) {
                    const other = try arena.dupe(u8, word);
                    other[at] = if (c == 'e') 'a' else 'e';
                    try entries.append(arena, other);
                } else if (std.ascii.isAlphabetic(c) and at > 0) {
                    try entries.append(arena, try std.mem.concat(arena, u8, &.{ word[0 .. at + 1], word[at..] }));
                }
            }
            try entries.append(arena, try std.mem.concat(arena, u8, &.{ word, "h" }));
        }
    }
    const path = try std.fs.path.join(a, &.{ model_dir, "tokenizer.json" });
    defer a.free(path);
    const bytes = try c_file.readFile(a, path);
    defer a.free(bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, bytes);
    defer tokenizer.deinitSelf();
    const compiled = try @import("architectures/parakeet_dictionary.zig").compile(a, tokenizer.tokenizer(), @intCast(model.config.blank_token_id), entries.items);
    return @constCast(compiled.sequences);
}

test "parakeet biased device TDT decoder gives the eager native decoder's tokens, rewinds and rejected-step limit" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    var reference = try Model.load(a, null, model_dir, weights, .native);
    defer reference.deinit();
    var pcm_list: std.ArrayListUnmanaged(f32) = .empty;
    defer pcm_list.deinit(a);
    for (0..8) |_| {
        inline for (.{ "aac-lc-speech-en.m4a.reference.wav", "aac-lc-music.m4a.reference.wav" }) |name| {
            const bytes = try c_file.readFile(a, "src/testdata/video/codecs/" ++ name);
            defer a.free(bytes);
            var decoded = try audio.decode(a, bytes, .{});
            defer decoded.deinit();
            const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, reference.config.sampling_rate);
            defer a.free(samples);
            try pcm_list.appendSlice(a, samples);
        }
    }
    var checked: usize = 0;
    inline for (.{ Backend.native, Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            if (model.device_decoder) |*device| {
                // The recording and noisy hearings of it (white noise from
                // below to above the speech's level). A noisy hearing decodes
                // with a dictionary of the recording's words, the recording
                // with the noisiest hearing's; each also has near spellings
                // of its own words.
                const rate: usize = reference.config.sampling_rate;
                const clean = pcm_list.items[0 .. 24 * rate];
                // And a 60 s window (the CLI's longest), with the noisiest
                // hearing's words.
                const long = pcm_list.items[0 .. 60 * rate];
                var power: f64 = 0;
                for (clean) |x| power += x * x;
                const rms: f32 = @floatCast(@sqrt(power / @as(f64, @floatFromInt(clean.len))));
                var noisy: [3][]f32 = undefined;
                var noisy_made: usize = 0;
                defer for (noisy[0..noisy_made]) |values| a.free(values);
                for (&noisy, [_]f32{ 2, 4, 8 }) |*values, level| {
                    values.* = try a.alloc(f32, clean.len);
                    noisy_made += 1;
                    var seed: u32 = 12345;
                    for (values.*, clean) |*y, x| {
                        seed = seed *% 1664525 +% 1013904223;
                        y.* = x + level * rms * (@as(f32, @floatFromInt(seed >> 8)) / 16777216.0 - 0.5);
                    }
                }
                const pieces = [_][]const f32{ clean, noisy[0], noisy[1], noisy[2], long };
                var encodings: [pieces.len]Model.Encoded = undefined;
                var dictionaries: [pieces.len][]i32 = undefined;
                var expectations: [pieces.len][]parakeet_arch.Token = undefined;
                var plains: [pieces.len][]parakeet_arch.Token = undefined;
                var expected_rejected: [pieces.len]usize = undefined;
                var made: usize = 0;
                defer for (encodings[0..made], plains[0..made]) |encoded, plain| {
                    a.free(encoded.hidden);
                    a.free(plain);
                };
                for (pieces, 0..) |piece, i| {
                    encodings[i] = try model.encodePcm(a, piece, null);
                    var plain_timing: parakeet_arch.Timing = .{};
                    plains[i] = referenceTokens(&reference, a, encodings[i], &plain_timing, .{}) catch |err| {
                        a.free(encodings[i].hidden);
                        return err;
                    };
                    made += 1;
                }
                var biased_made: usize = 0;
                defer for (dictionaries[0..biased_made], expectations[0..biased_made]) |dictionary, expected| {
                    a.free(dictionary);
                    a.free(expected);
                };
                var rejected_max: usize = 0;
                var edited: usize = 0;
                for (pieces, 0..) |_, i| {
                    const plain = plains[i];
                    dictionaries[i] = try editingDictionary(a, &reference, model_dir, plains[if (i == 0 or i == 4) 3 else 0], plain);
                    var host_timing: parakeet_arch.Timing = .{};
                    expectations[i] = referenceTokens(&reference, a, encodings[i], &host_timing, .{ .dictionary_sequences = dictionaries[i] }) catch |err| {
                        a.free(dictionaries[i]);
                        return err;
                    };
                    biased_made += 1;
                    if (!std.mem.eql(u8, std.mem.sliceAsBytes(plain), std.mem.sliceAsBytes(expectations[i]))) edited += 1;
                    var single: [1]parakeet_arch.DeviceDecoder.Result = .{.{}};
                    for (0..2) |_| {
                        try device.decodeBatch(a, &.{.{ .hidden = encodings[i].hidden, .frames = encodings[i].frames, .dictionary = dictionaries[i] }}, &single, null);
                        const tokens = try single[0].tokens;
                        defer a.free(tokens);
                        try std.testing.expectEqualSlices(parakeet_arch.Token, expectations[i], tokens);
                        try std.testing.expectEqual(host_timing.decode_steps, single[0].steps);
                    }
                    expected_rejected[i] = single[0].rejected_steps;
                    rejected_max = @max(rejected_max, single[0].rejected_steps);
                    std.debug.print("parakeet {s} biased device TDT: {d} frames, {d} phrases' tokens, {d} tokens ({d} plain), {d} rejected steps\n", .{ @tagName(backend), encodings[i].frames, dictionaries[i].len, expectations[i].len, plain.len, single[0].rejected_steps });
                }
                // The dictionary changed a transcript and rewound an edit.
                try std.testing.expect(edited > 0);
                try std.testing.expect(rejected_max > 0);
                // The backend's programs over random dictionaries, which hit
                // the rejected-step limit, against the step loop's rules.
                const seen = try parakeet_arch.checkBiasedWalk(&device.cb, a, 200);
                try std.testing.expect(seen.rewinds > 0 and seen.limits > 0);
                std.debug.print("parakeet {s} biased walk programs: {d} rewinds, {d} windows at the rejected-step limit\n", .{ @tagName(backend), seen.rewinds, seen.limits });
                // A biased window among unbiased ones decodes as it does alone.
                var windows: [3]parakeet_arch.DeviceDecoder.Window = undefined;
                var results: [3]parakeet_arch.DeviceDecoder.Result = undefined;
                windows[0] = .{ .hidden = encodings[1].hidden, .frames = encodings[1].frames };
                windows[1] = .{ .hidden = encodings[0].hidden, .frames = encodings[0].frames, .dictionary = dictionaries[0] };
                windows[2] = .{ .hidden = encodings[1].hidden, .frames = encodings[1].frames, .dictionary = dictionaries[1] };
                try device.decodeBatch(a, &windows, &results, null);
                for (results, [_][]const parakeet_arch.Token{ plains[1], expectations[0], expectations[1] }) |result, expected| {
                    const tokens = try result.tokens;
                    defer a.free(tokens);
                    try std.testing.expectEqualSlices(parakeet_arch.Token, expected, tokens);
                }
                try std.testing.expectEqual(expected_rejected[0], results[1].rejected_steps);
                checked += 1;
            }
        } else |err| if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
    }
    if (checked == 0) return error.SkipZigTest;
}

test "parakeet device TDT decoder gives the eager native decoder's tokens" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    // The reference: the native device decoder without a plan.
    var reference = try Model.load(a, null, model_dir, weights, .native);
    defer reference.deinit();
    var pcm_list: std.ArrayListUnmanaged(f32) = .empty;
    defer pcm_list.deinit(a);
    // 64 s, so one window is the CLI's longest (60 s).
    for (0..8) |_| {
        inline for (.{ "aac-lc-speech-en.m4a.reference.wav", "aac-lc-music.m4a.reference.wav" }) |name| {
            const bytes = try c_file.readFile(a, "src/testdata/video/codecs/" ++ name);
            defer a.free(bytes);
            var decoded = try audio.decode(a, bytes, .{});
            defer decoded.deinit();
            const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, reference.config.sampling_rate);
            defer a.free(samples);
            try pcm_list.appendSlice(a, samples);
        }
    }
    const rate: usize = reference.config.sampling_rate;
    var checked: usize = 0;
    inline for (.{ Backend.native, Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            if (model.device_decoder) |*device| {
                // A served window, a short one, one that ends mid-word and a
                // 60 s one.
                const ranges = [_][2]usize{ .{ 0, 30 * rate }, .{ 3 * rate, 7 * rate }, .{ 10 * rate, 21 * rate + 3333 }, .{ 0, 60 * rate } };
                var encodings: [ranges.len]Model.Encoded = undefined;
                var expectations: [ranges.len][]parakeet_arch.Token = undefined;
                var made: usize = 0;
                defer for (encodings[0..made], expectations[0..made]) |encoded, expected| {
                    a.free(encoded.hidden);
                    a.free(expected);
                };
                for (ranges, 0..) |range, i| {
                    const piece = pcm_list.items[range[0]..@min(pcm_list.items.len, range[1])];
                    encodings[i] = try model.encodePcm(a, piece, null);
                    var host_timing: parakeet_arch.Timing = .{};
                    expectations[i] = referenceTokens(&reference, a, encodings[i], &host_timing, .{}) catch |err| {
                        a.free(encodings[i].hidden);
                        return err;
                    };
                    made += 1;
                }
                // The three windows as one batch, in two orders.
                for ([_][3]usize{ .{ 0, 1, 2 }, .{ 2, 0, 1 } }) |order| {
                    var windows: [3]parakeet_arch.DeviceDecoder.Window = undefined;
                    var results: [3]parakeet_arch.DeviceDecoder.Result = undefined;
                    for (order, &windows) |index, *window| window.* = .{ .hidden = encodings[index].hidden, .frames = encodings[index].frames };
                    try device.decodeBatch(a, &windows, &results, null);
                    for (order, results) |index, result| {
                        const tokens = try result.tokens;
                        defer a.free(tokens);
                        try std.testing.expectEqualSlices(parakeet_arch.Token, expectations[index], tokens);
                    }
                }
                for (ranges) |range| {
                    const piece = pcm_list.items[range[0]..@min(pcm_list.items.len, range[1])];
                    const encoded = try model.encodePcm(a, piece, null);
                    defer a.free(encoded.hidden);
                    var host_timing: parakeet_arch.Timing = .{};
                    const expected = try referenceTokens(&reference, a, encoded, &host_timing, .{});
                    defer a.free(expected);
                    if (range[0] == 0) try std.testing.expect(expected.len > 0);
                    // Twice: the second relaunches the recorded forwards.
                    for (0..2) |_| {
                        var timing: parakeet_arch.Timing = .{};
                        const actual = try device.decode(a, encoded.hidden, encoded.frames, &timing, .{});
                        defer a.free(actual);
                        try std.testing.expectEqualSlices(parakeet_arch.Token, expected, actual);
                        try std.testing.expectEqual(host_timing.decode_steps, timing.decode_steps);
                    }
                    std.debug.print("parakeet {s} device TDT: {d} frames, {d} tokens, {d} steps\n", .{ @tagName(backend), encoded.frames, expected.len, host_timing.decode_steps });
                }
                checked += 1;
            }
        } else |err| if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
    }
    if (checked == 0) return error.SkipZigTest;
}

test "parakeet plan accelerated backends match native eager" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    defer plan_mod.test_override = null;

    const bytes = try c_file.readFile(a, "src/testdata/video/codecs/aac-lc-speech-en.m4a.reference.wav");
    defer a.free(bytes);
    var decoded = try audio.decode(a, bytes, .{});
    defer decoded.deinit();

    plan_mod.test_override = false;
    var reference = try Model.load(a, null, model_dir, weights, .native);
    defer reference.deinit();
    const pcm = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, reference.config.sampling_rate);
    defer a.free(pcm);
    var expected = try reference.transcribePcmWithOptions(a, pcm, 30, .{});
    defer expected.deinit(a);
    try std.testing.expect(expected.text.len > 0);
    const expected_hidden = try reference.encodePcm(a, pcm, null);
    defer a.free(expected_hidden.hidden);

    // Each accelerated backend runs its encoder through a plan (with the
    // device log-mel front end where it has one), against native eager.
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        plan_mod.test_override = true;
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            // Repeat until the forward is guided (its caches fill first)
            // and, where the backend relaunches frames, relaunched.
            for (0..6) |_| {
                const encoded = model.encodePcm(a, pcm, null) catch |err| {
                    std.debug.print("parakeet {s} plan: encode failed: {s}\n", .{ @tagName(backend), @errorName(err) });
                    return err;
                };
                defer a.free(encoded.hidden);
                try std.testing.expectEqual(expected_hidden.hidden.len, encoded.hidden.len);
                var worst: f32 = 0;
                var scale: f32 = 0;
                for (expected_hidden.hidden, encoded.hidden) |e, x| {
                    worst = @max(worst, @abs(e - x));
                    scale = @max(scale, @abs(e));
                }
                std.debug.print("parakeet {s} plan: hidden max |diff| {d} (max |value| {d})\n", .{ @tagName(backend), worst, scale });
                try std.testing.expect(worst <= 2e-2 * @max(1, scale));
            }
            var actual = try model.transcribePcmWithOptions(a, pcm, 30, .{});
            defer actual.deinit(a);
            std.debug.print("parakeet {s} plan: \"{s}\"\n", .{ @tagName(backend), actual.text });
            try std.testing.expectEqualStrings(expected.text, actual.text);
            const plan = model.session.active() orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
            try std.testing.expect(plan.stats.guided_forwards >= 1);
            std.debug.print("parakeet {s} plan: {d} segments, {d} as one submission ({d} relaunched), {d} declined\n", .{ @tagName(backend), plan.stats.segments, plan.stats.frames, plan.stats.relaunched, plan.stats.declined_frames });
            checked += 1;
        } else |err| {
            if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
        }
    }
    if (checked == 0) return error.SkipZigTest;
}

test "parakeet plan encoder matches the eager encoder calls" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    plan_mod.test_override = true;
    defer plan_mod.test_override = null;
    var model = try Model.load(a, null, model_dir, weights, .native);
    defer model.deinit();
    const plan = model.session.plan orelse return error.TestUnexpectedResult;
    // The native backend keeps its host front end unless asked.
    try std.testing.expect(model.frontend == null);

    const bytes = try c_file.readFile(a, "src/testdata/video/codecs/aac-lc-speech-en.m4a.reference.wav");
    defer a.free(bytes);
    var decoded = try audio.decode(a, bytes, .{});
    defer decoded.deinit();
    const pcm = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, model.config.sampling_rate);
    defer a.free(pcm);

    // Eager reference: the encoder's calls straight on the backend, with
    // caches of its own.
    var features = try features_mod.compute(a, model.config, pcm);
    defer features.deinit(a);
    var eager_positions: parakeet_arch.PositionCache = .{ .allocator = a, .max_bytes = Backend.native.positionCacheLimit() };
    defer eager_positions.deinit(&model.compute);
    var eager_convolutions: parakeet_arch.ConvolutionCache = .{ .owner_allocator = a };
    defer eager_convolutions.deinit(&model.compute, a);
    const eager_hidden = try parakeet_arch.encodeHidden(&model.compute, a, model.config, .{ .host = features.data }, features.frames, &eager_positions, &eager_convolutions, null);
    defer a.free(eager_hidden);

    // Planned, from host features: the same operators in the same order.
    for (0..4) |_| {
        const encoded = try model.encodePcm(a, pcm, null);
        defer a.free(encoded.hidden);
        try std.testing.expectEqualSlices(f32, eager_hidden, encoded.hidden);
    }
    try std.testing.expect(model.session.active() != null);
    try std.testing.expect(plan.stats.guided_forwards >= 2);
    var planned = try model.transcribePcmWithOptions(a, pcm, 30, .{});
    defer planned.deinit(a);
    try std.testing.expect(planned.text.len > 0);
    const host_stats = plan.stats;
    const arena = model.arena.?.stats();
    std.debug.print("parakeet plan (host features): {d} forwards, {d} guided, {d} segments, {d} nodes, {d} eager calls, {d} fused, {d} early frees\n", .{ host_stats.forwards, host_stats.guided_forwards, host_stats.segments, host_stats.nodes, host_stats.eager_calls, host_stats.fused_nodes, host_stats.early_frees });
    std.debug.print("parakeet arena: {d} hits ({d} B), {d} misses, buffer {d} B\n", .{ arena.hits, arena.hit_bytes, arena.misses, arena.buffer_bytes });
    try std.testing.expect(arena.hits > arena.misses);
    const breaks = try plan.segmentBreaks(a);
    defer a.free(breaks);
    for (breaks) |entry| std.debug.print("parakeet segment break: {s} x{d}\n", .{ @tagName(entry.op), entry.calls });

    // Planned, from PCM: log-mel runs on the backend inside the plan.
    model.frontend = try log_mel_graph.Frontend.init(&model.compute, a, Model.featureConfig(model.config));
    var worst: f32 = 0;
    {
        const encoded = try model.encodePcm(a, pcm, null);
        defer a.free(encoded.hidden);
        try std.testing.expect(model.frontend != null);
        try std.testing.expectEqual(eager_hidden.len, encoded.hidden.len);
        for (eager_hidden, encoded.hidden) |expected, actual| worst = @max(worst, @abs(expected - actual));
    }
    var from_pcm = try model.transcribePcmWithOptions(a, pcm, 30, .{});
    defer from_pcm.deinit(a);
    std.debug.print("parakeet plan (raw audio): hidden max |diff| {d}; text \"{s}\"\n", .{ worst, from_pcm.text });
    try std.testing.expectEqualStrings(planned.text, from_pcm.text);
    try std.testing.expect(model.session.active() != null);
}

/// Encoder rows of `pieces` in one batched forward against each piece's own
/// forward: the same frames, rows within 1e-3 and the same tokens.
fn checkBatchedPieces(model: *Model, a: std.mem.Allocator, pieces: []const []const f32, label: []const u8) !void {
    var alone: [parakeet_arch.max_encoder_batch]Model.Encoded = undefined;
    var made: usize = 0;
    defer for (alone[0..made]) |value| a.free(value.hidden);
    for (pieces) |piece| {
        alone[made] = try model.encodePcm(a, piece, null);
        made += 1;
    }
    var frames: [parakeet_arch.max_encoder_batch]usize = undefined;
    const batched = try model.encodePcmBatch(a, pieces, frames[0..pieces.len], null);
    defer a.free(batched.hidden);
    const width = model.config.hidden_size;
    var offset: usize = 0;
    var max_diff: f32 = 0;
    const decoder = &model.device_decoder.?;
    for (alone[0..made], frames[0..pieces.len]) |value, count| {
        try std.testing.expectEqual(value.frames, count);
        const rows = batched.hidden[offset * width ..][0 .. count * width];
        for (value.hidden, rows) |want, got| max_diff = @max(max_diff, @abs(want - got));
        var timing: parakeet_arch.Timing = .{};
        const want_tokens = try decoder.decode(a, value.hidden, value.frames, &timing, .{});
        defer a.free(want_tokens);
        const got_tokens = try decoder.decode(a, rows, count, &timing, .{});
        defer a.free(got_tokens);
        try std.testing.expectEqualSlices(parakeet_arch.Token, want_tokens, got_tokens);
        offset += count;
    }
    std.debug.print("parakeet {s} batched encoder ({s}): max |diff| {e} over {d} pieces\n", .{ @tagName(model.compute.kind()), label, max_diff, pieces.len });
    try std.testing.expect(max_diff < 1e-3);
}

test "parakeet batched encoder forward gives each piece of any length its own forward's transcript" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.heap.smp_allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            if (model.frontend != null and model.device_decoder != null) {
                const bytes = try c_file.readFile(a, "src/testdata/video/codecs/aac-lc-speech-en.m4a.reference.wav");
                defer a.free(bytes);
                var decoded = try audio.decode(a, bytes, .{});
                defer decoded.deinit();
                const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, model.config.sampling_rate);
                defer a.free(samples);
                // Three pieces of different lengths.
                const pieces = [_][]const f32{ samples[0 .. samples.len / 2], samples[samples.len / 3 ..], samples[samples.len / 5 ..][0 .. samples.len / 3 + 777] };
                try checkBatchedPieces(&model, a, &pieces, "short");
                // Pieces of one length: their attention and depthwise conv
                // run together (`conformer_ops.attentionCoreGroup`), in
                // groups when the score tiles cannot hold all eight.
                const third = samples.len / 3;
                const equal = [_][]const f32{ samples[0..third], samples[third..][0..third], samples[samples.len - third ..], samples[third / 2 ..][0..third] };
                try checkBatchedPieces(&model, a, &equal, "equal");
                var eight: [8][]const f32 = undefined;
                for (&eight, 0..) |*piece, i| piece.* = samples[i * (samples.len - third) / 8 ..][0..third];
                try checkBatchedPieces(&model, a, &eight, "equal eight");
                // Pieces longer than the position cache holds (the 60 s
                // chunks' 52 s windows): the batch projects positions
                // without it.
                const rate: usize = model.config.sampling_rate;
                const long = try a.alloc(f32, 60 * rate);
                defer a.free(long);
                for (long, 0..) |*x, i| x.* = samples[i % samples.len];
                const long_pieces = [_][]const f32{ long[0 .. 52 * rate], long[3 * rate ..][0 .. 45 * rate + 555] };
                try checkBatchedPieces(&model, a, &long_pieces, "long");
                // The shared queue: three callers at once get their own rows.
                var out: [pieces.len]Model.Encoded = undefined;
                try model.encodeManyGated(a, &pieces, &out, null);
                defer for (out) |value| a.free(value.hidden);
                for (out, pieces) |value, piece| {
                    const alone = try model.encodePcm(a, piece, null);
                    defer a.free(alone.hidden);
                    try std.testing.expectEqual(alone.frames, value.frames);
                }
                checked += 1;
            }
        } else |err| if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
    }
    if (checked == 0) return error.SkipZigTest;
}

test "parakeet plan call with more windows than the decode queue holds finishes" {
    try built_architectures.skipUnless(.parakeet);
    const model_dir = platform.env.getenv("ANTFLY_PARAKEET_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const weights = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights);
    plan_mod.test_override = true;
    defer plan_mod.test_override = null;
    const bytes = try c_file.readFile(a, "src/testdata/video/codecs/aac-lc-speech-en.m4a.reference.wav");
    defer a.free(bytes);
    var decoded = try audio.decode(a, bytes, .{});
    defer decoded.deinit();
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        if (Model.load(a, null, model_dir, weights, backend)) |loaded| {
            var model = loaded;
            defer model.deinit();
            if (model.device_decoder != null) {
                const rate: usize = model.config.sampling_rate;
                const clip = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, model.config.sampling_rate);
                defer a.free(clip);
                // One-second windows, more of them than `decode_queue` holds.
                const windows = model.decode_queue.len + 6;
                const samples = try a.alloc(f32, windows * rate);
                defer a.free(samples);
                for (samples, 0..) |*sample, i| sample.* = clip[i % clip.len];
                var result = try model.transcribePcmWithOptions(a, samples, 1, .{});
                defer result.deinit(a);
                try std.testing.expect(result.tokens > 0);
                checked += 1;
            }
        } else |err| if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
    }
    if (checked == 0) return error.SkipZigTest;
}

const built_architectures = @import("architectures/built.zig");
