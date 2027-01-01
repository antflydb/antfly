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

//! Browser speaker diarization with Nemotron 3 Diarization or NVIDIA's
//! streaming Sortformer (whose GGUF metadata is passed as the config).
//!
//! Loading is streamed like Parakeet: the host creates a model from
//! `config.json` and `processor_config.json`, then registers one tensor at a
//! time from `model.safetensors` or the GGUF export (Q8_0 linears stay
//! quantized). Operations run on `WasmCompute`, which uses
//! WebGPU kernels when the host provides them and WASM SIMD otherwise.
//!
//! Recordings and live streams share the server's incremental speaker
//! analysis (`pipelines/live_speakers.zig`), so a browser timeline is the
//! one the server would compute for the same audio and latency profile.
//! Results are JSON region timelines: contiguous regions, each listing the
//! `SPEAKER_NN` labels active in it (overlapping speech lists several).

const std = @import("std");
const model_config = @import("../models/nemotron3_diarization.zig");
const arch = @import("../architectures/nemotron3_diarization.zig");
const sortformer = @import("../architectures/sortformer.zig");
const analysis = @import("../pipelines/speaker_analysis.zig");
const diarization = @import("../pipelines/speaker_diarization.zig");
const live_mod = @import("../pipelines/live_speakers.zig");
const timeline_mod = @import("inference_chunker").diarization;
const audio = @import("../pipelines/audio.zig");
const wasm_compute = @import("../ops/wasm_compute.zig");
const ops = @import("../ops/ops.zig");
const tensor_types = @import("../gguf/tensor_types.zig");
const WeightPool = @import("weight_pool.zig").WeightPool;
const plan_mod = @import("../plan/root.zig");

pub const abi_version: u32 = 1;
pub const max_models = 2;
pub const max_streams = 4;

pub const Model = struct {
    backing: std.mem.Allocator,
    pool: WeightPool,
    compute: wasm_compute.WasmCompute,
    cb: ops.ComputeBackend = undefined,
    config: model_config.Config,
    silence: []f32 = &.{},
    tensors: usize = 0,
    weight_bytes: usize = 0,
    finalized: bool = false,
    /// Forwards run through a plan when the page asked for plans
    /// (`inference_set_plans`) before `finalize`; otherwise eagerly.
    session: ?plan_mod.Session = null,

    const Forward = struct {
        model: *Model,
        allocator: std.mem.Allocator,
        input: []const f32,
        rows: usize,

        fn discard(self: @This(), result: []f32) void {
            self.allocator.free(result);
        }
    };

    fn embed(context: *anyopaque, allocator: std.mem.Allocator, features: []const f32, frames: usize) anyerror![]f32 {
        const self: *Model = @ptrCast(@alignCast(context));
        const Embed = struct {
            pub fn run(f: Forward, cb: *const ops.ComputeBackend) ![]f32 {
                return arch.embed(cb, f.allocator, f.model.config, f.input, f.rows);
            }
            pub const discard = Forward.discard;
        };
        const forward = Forward{ .model = self, .allocator = allocator, .input = features, .rows = frames };
        if (self.session) |*session| return session.run(plan_mod.key("diarization-embed", &.{frames}), Embed, forward);
        return Embed.run(forward, &self.cb);
    }

    fn step(context: *anyopaque, allocator: std.mem.Allocator, embeds: []const f32, rows: usize) anyerror![]f32 {
        const self: *Model = @ptrCast(@alignCast(context));
        const Step = struct {
            pub fn run(f: Forward, cb: *const ops.ComputeBackend) ![]f32 {
                return arch.stepLogits(cb, f.allocator, f.model.config, f.input, f.rows, null);
            }
            pub const discard = Forward.discard;
        };
        const forward = Forward{ .model = self, .allocator = allocator, .input = embeds, .rows = rows };
        if (self.session) |*session| return session.run(plan_mod.key("diarization-step", &.{rows}), Step, forward);
        return Step.run(forward, &self.cb);
    }

    /// Plan statistics, or null when forwards run eagerly.
    pub fn planStats(self: *const Model) ?plan_mod.Stats {
        const session = self.session orelse return null;
        const plan = session.active() orelse return null;
        return plan.stats;
    }

    fn backend(self: *Model) analysis.Backend {
        return .{ .context = self, .embed = embed, .step = .{ .context = self, .run = step }, .silence = self.silence };
    }
};

const Slot = struct { handle: u32 = 0, model: ?*Model = null };
var slots: [max_models]Slot = @splat(.{});
var next_handle: u32 = 1;

fn findSlot(handle: u32) !*Slot {
    if (handle == 0) return error.InvalidHandle;
    for (&slots) |*slot| if (slot.handle == handle) return slot;
    return error.InvalidHandle;
}

pub fn get(handle: u32) !*Model {
    return (try findSlot(handle)).model.?;
}

fn ready(handle: u32) !*Model {
    const model = try get(handle);
    if (!model.finalized) return error.ModelNotFinalized;
    return model;
}

pub fn create(allocator: std.mem.Allocator, config_json: []const u8, processor_json: []const u8) !u32 {
    const slot = for (&slots) |*entry| {
        if (entry.model == null) break entry;
    } else return error.TooManyModels;
    if (next_handle == 0) return error.ModelHandlesExhausted;
    const config = try model_config.parseConfig(allocator, config_json, if (processor_json.len == 0) null else processor_json);
    const model = try allocator.create(Model);
    model.* = .{ .backing = allocator, .pool = .{ .backing = allocator }, .compute = undefined, .config = config };
    model.compute = wasm_compute.WasmCompute.init(model.pool.allocator());
    model.cb = model.compute.computeBackend();
    const handle = next_handle;
    next_handle +%= 1;
    slot.* = .{ .handle = handle, .model = model };
    return handle;
}

/// Register one tensor. `shape` is outermost-first (PyTorch order);
/// `tensor_type` is a GGML type id (0 F32, 1 F16, 8 Q8_0, 30 BF16). Names
/// follow either the `transformers` safetensors checkpoint or NVIDIA's GGUF
/// export; tensors the forward does not read are accepted and unused.
pub fn registerTensor(handle: u32, name: []const u8, shape: []const i64, tensor_type: u32, bytes: []const u8) !void {
    const model = try get(handle);
    if (model.finalized) return error.ModelFinalized;
    const kind = switch (tensor_types.TensorType.fromRaw(tensor_type)) {
        .known => |known| known,
        else => return error.UnsupportedTensorType,
    };
    var renamed: [256]u8 = undefined;
    const model_name = if (model.config.encoder == .sortformer) blk: {
        if (sortformer.unused(name)) return;
        break :blk sortformer.modelName(&renamed, name) orelse name;
    } else name;
    try model.compute.registerShapedWeight(model_name, shape, bytes, kind);
    model.tensors += 1;
    model.weight_bytes += bytes.len;
}

/// Check that every tensor the architecture reads is present and prepare
/// the learned silence embedding.
pub fn finalize(handle: u32) !void {
    const model = try get(handle);
    if (model.finalized) return;
    const Lookup = struct {
        fn contains(m: *Model, name: []const u8) bool {
            return m.compute.weights.contains(name);
        }
    };
    if (model.config.encoder == .sortformer) {
        // Weights are registered under the forward's names; validation reads
        // checkpoint names.
        const Checkpoint = struct {
            fn contains(m: *Model, name: []const u8) bool {
                var buf: [256]u8 = undefined;
                return m.compute.weights.contains(sortformer.modelName(&buf, name) orelse name);
            }
        };
        model.config.layout = .nemo;
        model.config.sortformer.key_bias = sortformer.hasKeyBias(model, Checkpoint.contains);
        try sortformer.validateWeights(model.config, model, Checkpoint.contains);
    } else {
        model.config.layout = arch.detectLayout(model, Lookup.contains);
        try arch.validateWeights(model.config, model, Lookup.contains);
    }
    model.silence = try arch.silenceEmbedding(&model.cb, model.backing, model.config);
    if (plan_mod.requested()) model.session = plan_mod.Session.init(model.backing, model.cb, true, null);
    model.finalized = true;
    model.pool.packing = false;
}

pub fn unload(handle: u32) void {
    const slot = findSlot(handle) catch return;
    const model = slot.model.?;
    for (&streams) |*entry| if (entry.stream) |stream| if (stream.model == model) closeStream(entry);
    if (model.session) |*session| session.deinit();
    model.cb.deinit();
    if (model.silence.len != 0) model.backing.free(model.silence);
    model.pool.deinit();
    const allocator = model.backing;
    allocator.destroy(model);
    slot.* = .{};
}

pub fn weightBytes(handle: u32) !u64 {
    return (try get(handle)).weight_bytes;
}

fn profileFrom(id: u32) !model_config.ProfileName {
    return switch (id) {
        0 => .offline,
        1 => .low_latency,
        2 => .very_low_latency,
        3 => .ultra_low_latency,
        else => error.InvalidProfile,
    };
}

fn speakerLimit(max_speakers: u32) !u8 {
    if (max_speakers == 0) return model_config.max_speakers;
    if (max_speakers > model_config.max_speakers) return error.InvalidDiarizationConfig;
    return @intCast(max_speakers);
}

/// JSON for regions since `since_ns` of `timeline`:
/// `{"regions":[{"start_ms":0,"end_ms":1200,"speakers":["SPEAKER_00"]}],
///   "covered_ms":1200,"speakers_saturated":false}`. Silence regions are
/// omitted; times are milliseconds from the start of the recording.
fn regionsJson(allocator: std.mem.Allocator, timeline: *const timeline_mod.Timeline, since_ns: i64, covered_ms: u64, saturated: bool) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    const w = &out.writer;
    try w.writeAll("{\"regions\":[");
    var written: usize = 0;
    for (timeline.first(since_ns)..timeline.len()) |i| {
        const region = timeline.at(i);
        if (region.speakers == 0) continue;
        if (written != 0) try w.writeByte(',');
        try w.print("{{\"start_ms\":{d},\"end_ms\":{d},\"speakers\":[", .{ @divFloor(@max(region.start_ns, since_ns), std.time.ns_per_ms), @divFloor(region.end_ns, std.time.ns_per_ms) });
        var bits = region.speakers;
        var n: usize = 0;
        while (bits != 0) : (bits &= bits - 1) {
            if (n != 0) try w.writeByte(',');
            try w.print("\"SPEAKER_{d:0>2}\"", .{@ctz(bits)});
            n += 1;
        }
        try w.writeAll("]}");
        written += 1;
    }
    try w.print("],\"covered_ms\":{d},\"speakers_saturated\":{}}}", .{ covered_ms, saturated });
    return out.toOwnedSlice();
}

/// Diarize a whole recording of mono PCM at `sample_rate` with `profile`
/// (0 offline, 1 low, 2 very low, 3 ultra low latency) and at most
/// `max_speakers` (0 for 8). Caller frees the JSON.
pub fn diarizeAlloc(allocator: std.mem.Allocator, handle: u32, pcm: []const f32, sample_rate: u32, profile: u32, max_speakers: u32) ![]u8 {
    const model = try ready(handle);
    const samples = try audio.copyOrResample(allocator, pcm, sample_rate, model.config.sampling_rate);
    defer allocator.free(samples);
    var live = try live_mod.LiveSpeakers.init(allocator, model.config, model.backend(), try profileFrom(profile), try speakerLimit(max_speakers), null);
    defer live.deinit();
    try live.feed(samples);
    try live.finish();
    return regionsJson(allocator, &live.timeline, 0, live.coveredMs(), live.analyzer.saturated());
}

// ---------------------------------------------------------------------------
// Live streams: 16 kHz audio pushed as it arrives, final regions returned as
// soon as the profile's right context has passed them. Regions are never
// revised once returned.

const Stream = struct {
    model: *Model,
    live: live_mod.LiveSpeakers,
    sent_ns: i64 = 0,
};

const StreamSlot = struct { handle: u32 = 0, stream: ?*Stream = null };
var streams: [max_streams]StreamSlot = @splat(.{});
var next_stream: u32 = 1;

fn findStream(handle: u32) !*StreamSlot {
    if (handle == 0) return error.InvalidHandle;
    for (&streams) |*slot| if (slot.handle == handle) return slot;
    return error.InvalidHandle;
}

pub fn openStream(allocator: std.mem.Allocator, handle: u32, profile: u32, max_speakers: u32) !u32 {
    const model = try ready(handle);
    const slot = for (&streams) |*entry| {
        if (entry.stream == null) break entry;
    } else return error.TooManyStreams;
    if (next_stream == 0) return error.StreamHandlesExhausted;
    const stream = try allocator.create(Stream);
    errdefer allocator.destroy(stream);
    stream.* = .{ .model = model, .live = try live_mod.LiveSpeakers.init(allocator, model.config, model.backend(), try profileFrom(profile), try speakerLimit(max_speakers), null) };
    const id = next_stream;
    next_stream +%= 1;
    slot.* = .{ .handle = id, .stream = stream };
    return id;
}

fn takeRegions(allocator: std.mem.Allocator, stream: *Stream) ![]u8 {
    return drainRegions(allocator, &stream.live.timeline, &stream.sent_ns, stream.live.coveredMs(), stream.live.analyzer.saturated());
}

fn drainRegions(allocator: std.mem.Allocator, timeline: *timeline_mod.Timeline, sent_ns: *i64, covered_ms: u64, saturated: bool) ![]u8 {
    const json = try regionsJson(allocator, timeline, sent_ns.*, covered_ms, saturated);
    // Keep the tail for contiguous appends. A continuing speaker extends
    // it in place, so return only the extension on the next push.
    if (timeline.len() != 0) {
        const tail = timeline.at(timeline.len() - 1);
        sent_ns.* = tail.end_ns;
        timeline.spans.items[0] = tail;
        timeline.spans.shrinkRetainingCapacity(1);
    }
    return json;
}

test "browser diarization emits ongoing speech once and drops delivered history" {
    const a = std.testing.allocator;
    var timeline: timeline_mod.Timeline = .{};
    defer timeline.deinit(a);
    var sent: i64 = 0;
    const ms = std.time.ns_per_ms;
    try timeline.append(a, .{ .start_ns = 0, .end_ns = 100 * ms, .speakers = 1 });
    const first = try drainRegions(a, &timeline, &sent, 100, false);
    defer a.free(first);
    try std.testing.expect(std.mem.indexOf(u8, first, "\"end_ms\":100") != null);
    try timeline.append(a, .{ .start_ns = 100 * ms, .end_ns = 200 * ms, .speakers = 1 });
    try timeline.append(a, .{ .start_ns = 200 * ms, .end_ns = 300 * ms, .speakers = 0 });
    const next = try drainRegions(a, &timeline, &sent, 300, false);
    defer a.free(next);
    try std.testing.expect(std.mem.indexOf(u8, next, "\"start_ms\":100,\"end_ms\":200") != null);
    try std.testing.expectEqual(1, timeline.len());
}

/// Push 16 kHz mono PCM; returns JSON of regions that became final.
pub fn pushStreamAlloc(allocator: std.mem.Allocator, handle: u32, pcm: []const f32) ![]u8 {
    const slot = try findStream(handle);
    // A failed backend step can leave the feature and speaker clocks apart.
    errdefer closeStream(slot);
    const stream = slot.stream.?;
    try stream.live.feed(pcm);
    return takeRegions(allocator, stream);
}

/// The stream ended: returns the remaining regions through the end.
pub fn finishStreamAlloc(allocator: std.mem.Allocator, handle: u32) ![]u8 {
    const slot = try findStream(handle);
    // A failed backend step can leave the feature and speaker clocks apart.
    errdefer closeStream(slot);
    const stream = slot.stream.?;
    try stream.live.finish();
    return takeRegions(allocator, stream);
}

fn closeStream(slot: *StreamSlot) void {
    const stream = slot.stream orelse return;
    const allocator = stream.live.allocator;
    stream.live.deinit();
    allocator.destroy(stream);
    slot.* = .{};
}

pub fn closeStreamHandle(handle: u32) void {
    closeStream(findStream(handle) catch return);
}

// ---------------------------------------------------------------------------
// Tests run the same WasmCompute kernels natively.

const platform = @import("antfly_platform");
const native_model = @import("../native_nemotron3_diarization.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");

test "browser diarization matches the native model and streams final regions" {
    const model_dir = platform.env.getenv("ANTFLY_NEMOTRON3_DIARIZATION_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const read = struct {
        fn file(allocator: std.mem.Allocator, dir: []const u8, name: []const u8) ![]u8 {
            const path = try std.fs.path.join(allocator, &.{ dir, name });
            defer allocator.free(path);
            return std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(1 << 20));
        }
    };
    const config = try read.file(a, model_dir, "config.json");
    defer a.free(config);
    const processor = try read.file(a, model_dir, "processor_config.json");
    defer a.free(processor);
    const handle = try create(a, config, processor);
    defer unload(handle);
    const weights_path = try std.fs.path.join(a, &.{ model_dir, "model.safetensors" });
    defer a.free(weights_path);
    const store = (try tensor_store_mod.SafetensorsStore.initAbsolute(a, weights_path)).tensorStore();
    defer store.deinit();
    const reader = store.singleSafetensorsReader().?;
    var it = reader.header.tensors.iterator();
    while (it.next()) |entry| {
        var ref = try store.describeTensor(a, entry.key_ptr.*);
        defer ref.deinit(a);
        var loaded = try store.loadTensorRef(&ref);
        defer loaded.deinit();
        // The checkpoint is F32, as a browser streams it from safetensors.
        const values = loaded.tensor.asFloat32IfAligned() orelse return error.UnsupportedTensorType;
        try registerTensor(handle, entry.key_ptr.*, loaded.tensor.shape, 0, std.mem.sliceAsBytes(values));
    }
    try finalize(handle);

    // Two voices from the codec fixtures, back to back.
    var pcm: std.ArrayListUnmanaged(f32) = .empty;
    defer pcm.deinit(a);
    inline for (.{ "aac-lc-speech-en.m4a.reference.wav", "aac-lc-music.m4a.reference.wav" }) |name| {
        var decoded = try audio.decode(a, @embedFile("../testdata/video/codecs/" ++ name), .{});
        defer decoded.deinit();
        const samples = try audio.copyOrResample(a, decoded.samples, decoded.sample_rate, 16000);
        defer a.free(samples);
        try pcm.appendSlice(a, samples);
    }

    // Frame probabilities match the native model.
    var native = try native_model.Model.load(a, null, model_dir, .native);
    defer native.deinit();
    var expected = try native.diarizePcm(a, pcm.items, .offline, null);
    defer expected.deinit(a);
    const model = try ready(handle);
    var features = try @import("../pipelines/parakeet_features.zig").computeLogMel(a, native.featureConfig(), pcm.items);
    defer features.deinit(a);
    const embeds = try arch.embed(&model.cb, a, model.config, features.data, features.frames);
    defer a.free(embeds);
    var actual = try diarization.diarizeOffline(a, .{ .context = model, .run = Model.step }, model.config, model.config.profile(.offline), embeds, arch.embedFrames(model.config, features.frames), features.frames, model.silence, null);
    defer actual.deinit(a);
    var disagreements: usize = 0;
    var worst: f32 = 0;
    for (expected.probabilities, actual.probabilities) |e, x| {
        worst = @max(worst, @abs(e - x));
        if ((e > 0.5) != (x > 0.5)) disagreements += 1;
    }
    std.debug.print("wasm compute: max |prob diff| {d}, thresholded disagreements {d}/{d}\n", .{ worst, disagreements, expected.probabilities.len });
    try std.testing.expect(disagreements * 1000 <= expected.probabilities.len);

    // A whole recording and the same audio streamed in pieces agree.
    const whole = try diarizeAlloc(a, handle, pcm.items, 16000, @backingInt(model_config.ProfileName.low_latency), 0);
    defer a.free(whole);
    const stream = try openStream(a, handle, @backingInt(model_config.ProfileName.low_latency), 0);
    defer closeStreamHandle(stream);
    var regions: std.ArrayListUnmanaged(std.json.Value) = .empty;
    defer regions.deinit(a);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var offset: usize = 0;
    while (true) {
        const piece = pcm.items[offset..@min(pcm.items.len, offset + 4000)];
        const json = if (piece.len == 0) try finishStreamAlloc(a, stream) else try pushStreamAlloc(a, stream, piece);
        defer a.free(json);
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), json, .{});
        try regions.appendSlice(a, parsed.object.get("regions").?.array.items);
        if (piece.len == 0) break;
        offset += piece.len;
    }
    const whole_regions = (try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), whole, .{})).object.get("regions").?.array.items;
    try std.testing.expect(whole_regions.len > 0);
    // Streamed regions are returned once each; adjacent equal regions from
    // separate pushes are the whole recording's regions split in two.
    var merged: std.ArrayListUnmanaged([3]i64) = .empty;
    defer merged.deinit(a);
    for (regions.items) |region| {
        const start = region.object.get("start_ms").?.integer;
        const end = region.object.get("end_ms").?.integer;
        const key = std.hash.Wyhash.hash(0, try std.json.Stringify.valueAlloc(arena.allocator(), region.object.get("speakers").?, .{}));
        if (merged.items.len != 0 and merged.items[merged.items.len - 1][1] == start and merged.items[merged.items.len - 1][2] == @as(i64, @bitCast(key))) {
            merged.items[merged.items.len - 1][1] = end;
        } else try merged.append(a, .{ start, end, @bitCast(key) });
    }
    try std.testing.expectEqual(whole_regions.len, merged.items.len);
    for (whole_regions, merged.items) |region, got| {
        try std.testing.expectEqual(region.object.get("start_ms").?.integer, got[0]);
        try std.testing.expectEqual(region.object.get("end_ms").?.integer, got[1]);
    }
}
