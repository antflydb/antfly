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

//! TransNet V2 shot-boundary detection: the loaded model on a compute
//! backend, a video frame source, and the `shots` CLI.
//!
//! Frames come from the same decoder routes and color policy the video
//! embedding tower uses (`embedding_gemma2_video.observeConfigured`), sampled
//! at 25 frames per second, displayed as RGB and resized to 48x27 with
//! Pillow's antialiased bicubic filter.

const std = @import("std");
const platform = @import("antfly_platform");
const image = @import("antfly_image");
const video = @import("antfly_video");
const media = @import("antfly_media");
const build_options = @import("build_options");
const c_file = @import("util/c_file.zig");
const ops = @import("ops/ops.zig");
const native = @import("ops/native_compute.zig");
const compute_factory = @import("backends/compute_factory.zig");
const model_weights = @import("models/transnetv2.zig");
const arch = @import("architectures/transnetv2.zig");
const shots = @import("pipelines/shot_boundaries.zig");
const plan_mod = @import("plan/root.zig");
const embedding_video = @import("pipelines/embedding_gemma2_video.zig");
const Control = @import("execution_control.zig").InferenceExecutionControl;
const MetalWeights = if (build_options.enable_metal) @import("ops/gpu_hosted_store.zig").WeightStore else void;
const CudaCompute = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig").CudaCompute else void;

pub const Timeline = shots.Timeline;
pub const Backend = enum { native, metal, cuda };

/// The ONNX file of a model reference: the path itself, or the export
/// inside a model directory.
pub fn weightsPathAlloc(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    if (std.mem.endsWith(u8, path, ".onnx")) return allocator.dupe(u8, path);
    return std.fs.path.join(allocator, &.{ path, "transnetv2.onnx" });
}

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

/// A loaded model and its backend. One caller detects at a time.
pub const ModelOptions = struct {
    /// Run forwards through plan execution (`plan/compute.zig`): calls are
    /// deferred into segments between readbacks and rewritten per backend.
    /// Off runs every call eagerly, as written. Null follows
    /// `plan.requested()` (on unless a test or the browser host turns it
    /// off).
    plan: ?bool = null,
};

pub const Model = struct {
    allocator: std.mem.Allocator,
    backend_owner: BackendOwner,
    compute: ops.ComputeBackend,
    /// Plan execution over `compute`, when enabled. A window that finds the
    /// plan busy with another runs on `compute`, so one loaded model serves
    /// concurrent requests.
    session: plan_mod.Session,
    /// The network's tensors on `compute`, and the same tensors as the
    /// plan sees them.
    resident: arch.Resident,
    planned_resident: ?arch.Resident = null,
    weight_bytes: usize,

    /// Load `path` (the ONNX export, or a directory holding
    /// `transnetv2.onnx`) onto `backend`.
    pub fn load(allocator: std.mem.Allocator, io: ?std.Io, path: []const u8, backend: Backend) !Model {
        return loadWith(allocator, io, path, backend, .{});
    }

    pub fn loadWith(allocator: std.mem.Allocator, io: ?std.Io, path: []const u8, backend: Backend, options: ModelOptions) !Model {
        const weights_path = try weightsPathAlloc(allocator, path);
        defer allocator.free(weights_path);
        var weights = try model_weights.Weights.load(allocator, weights_path);
        defer weights.deinit();
        return fromWeightsWith(allocator, io, &weights, backend, options);
    }

    /// Load the ONNX export held in `bytes` onto `backend`.
    pub fn loadFromBytes(allocator: std.mem.Allocator, io: ?std.Io, bytes: []const u8, backend: Backend) !Model {
        var weights = try model_weights.Weights.loadFromBytes(allocator, bytes);
        defer weights.deinit();
        return fromWeights(allocator, io, &weights, backend);
    }

    pub fn fromWeights(allocator: std.mem.Allocator, io: ?std.Io, weights: *const model_weights.Weights, backend: Backend) !Model {
        return fromWeightsWith(allocator, io, weights, backend, .{});
    }

    pub fn fromWeightsWith(allocator: std.mem.Allocator, io: ?std.Io, weights: *const model_weights.Weights, backend: Backend, options: ModelOptions) !Model {
        const opened: OpenedBackend = switch (backend) {
            .native => try openNative(allocator, io),
            .metal => try openMetal(allocator, io),
            .cuda => try openCuda(allocator),
        };
        errdefer opened.owner.deinit(allocator, opened.compute);
        var self = Model{
            .allocator = allocator,
            .backend_owner = opened.owner,
            .compute = opened.compute,
            .session = undefined,
            .resident = try arch.Resident.init(&opened.compute, allocator, weights),
            .weight_bytes = weights.byteSize(),
        };
        errdefer self.resident.deinit(&self.compute, allocator);
        self.session = plan_mod.Session.init(allocator, opened.compute, options.plan orelse plan_mod.requested(), null);
        errdefer self.session.deinit();
        if (self.session.plan != null) self.planned_resident = try viewResident(&self.session, &self.resident);
        return self;
    }

    /// `resident` with every tensor adopted by the session's plan. The
    /// session owns the views.
    fn viewResident(session: *plan_mod.Session, resident: *const arch.Resident) !arch.Resident {
        var out = resident.*;
        out.made = .empty;
        inline for (@typeInfo(arch.Resident).@"struct".field_names) |name| {
            if (comptime !std.mem.eql(u8, name, "made")) try viewTensors(session, &@field(out, name));
        }
        return out;
    }

    fn viewTensors(session: *plan_mod.Session, value: anytype) !void {
        const T = @TypeOf(value.*);
        if (T == ops.CT) {
            value.* = try session.view(value.*);
            return;
        }
        switch (@typeInfo(T)) {
            .array => for (value) |*item| try viewTensors(session, item),
            .@"struct" => |info| inline for (info.field_names) |name| try viewTensors(session, &@field(value.*, name)),
            else => @compileError("unexpected resident field type " ++ @typeName(T)),
        }
    }

    const OpenedBackend = struct { owner: BackendOwner, compute: ops.ComputeBackend };

    // The network's parameters are reshaped on the host and uploaded as
    // tensors, so every backend starts with an empty weight store.
    fn openNative(allocator: std.mem.Allocator, io: ?std.Io) !OpenedBackend {
        const store = try allocator.create(native.WeightStore);
        errdefer allocator.destroy(store);
        store.* = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty };
        errdefer store.deinitOwned();
        const cb = try compute_factory.createNative(allocator, store, null, io, .{ .prepare_native_weight_matrices = false });
        return .{ .owner = .{ .native = store }, .compute = cb };
    }

    fn openMetal(allocator: std.mem.Allocator, io: ?std.Io) !OpenedBackend {
        if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
        const store = try allocator.create(MetalWeights);
        errdefer allocator.destroy(store);
        store.* = .{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
        errdefer compute_factory.closeMetalWeights(allocator, store);
        try compute_factory.initializeMetalWeightPrefetch(allocator, store, false);
        const cb = try compute_factory.createMetal(allocator, store, null, io, .{}, .{ .require_f32_linears = true, .prefer_vendor_batched_f32 = true });
        return .{ .owner = .{ .metal = store }, .compute = cb };
    }

    fn openCuda(allocator: std.mem.Allocator) !OpenedBackend {
        if (comptime !build_options.enable_cuda) return error.CudaNotEnabled;
        const compute = try allocator.create(CudaCompute);
        errdefer allocator.destroy(compute);
        try compute.initInPlace(allocator);
        errdefer compute.deinit();
        compute.wide_f32_vendor = true;
        return .{ .owner = .{ .cuda = compute }, .compute = compute.computeBackend() };
    }

    pub fn deinit(self: *Model) void {
        self.session.deinit();
        self.resident.deinit(&self.compute, self.allocator);
        self.backend_owner.deinit(self.allocator, self.compute);
    }

    /// Probabilities `[frames][2]` of one window of 48x27 RGB frames.
    pub fn window(self: *Model, allocator: std.mem.Allocator, pixels: []const u8, frames: usize) ![][2]f32 {
        const Forward = struct {
            model: *Model,
            allocator: std.mem.Allocator,
            pixels: []const u8,
            frames: usize,

            pub fn run(f: @This(), cb: *const ops.ComputeBackend) ![][2]f32 {
                const resident = if (f.model.session.planned(cb)) &f.model.planned_resident.? else &f.model.resident;
                return arch.window(cb, f.allocator, resident, f.pixels, f.frames);
            }

            pub fn discard(f: @This(), result: [][2]f32) void {
                f.allocator.free(result);
            }
        };
        // One plan per window length: the forward's calls depend on nothing else.
        return self.session.run(plan_mod.key("transnetv2", &.{frames}), Forward, Forward{ .model = self, .allocator = allocator, .pixels = pixels, .frames = frames });
    }

    fn runWindow(context: *anyopaque, allocator: std.mem.Allocator, pixels: []const u8, frames: usize) anyerror![][2]f32 {
        const self: *Model = @ptrCast(@alignCast(context));
        return self.window(allocator, pixels, frames);
    }

    pub fn runner(self: *Model) shots.Run {
        return .{ .context = self, .run = runWindow };
    }
};

// ---------------------------------------------------------------------------
// Video frames
// ---------------------------------------------------------------------------

pub const VideoOptions = struct {
    /// Analysis cadence; pictures are sampled at or after each target.
    step_ns: i64 = shots.default_step_ns,
    /// Source interval to analyze; `end_ns` null reads to the end.
    start_ns: i64 = 0,
    end_ns: ?i64 = null,
    pool: ?*media.admission.Pool = null,
};

pub const VideoSummary = struct {
    frames: usize,
    /// Presentation time of the last analyzed frame, or null for none.
    last_ns: ?i64,
};

/// Pictures per decoder call: the timestamp sampler's limit.
const batch_frames = 32;

/// Collects the 48x27 frames of one decoder call, by slot.
const FrameBatch = struct {
    allocator: std.mem.Allocator,
    pixels: [batch_frames][model_weights.frame_bytes]u8 = undefined,
    present: [batch_frames]bool = @splat(false),
    failure: ?anyerror = null,

    fn accept(raw: *anyopaque, slot: usize, frame: video.preparation.BorrowedFrame, options: video.preparation.Options, control: media.source.Control) anyerror!void {
        const self: *FrameBatch = @ptrCast(@alignCast(raw));
        if (slot >= batch_frames) return error.InvalidVideoSelection;
        var displayed = try frame.display(self.allocator, options, control);
        defer displayed.deinit(self.allocator);
        const resized = try image.processing.resizePillowRgb8(self.allocator, displayed.view(), model_weights.frame_width, model_weights.frame_height);
        defer self.allocator.free(resized);
        @memcpy(&self.pixels[slot], resized);
        self.present[slot] = true;
    }
};

/// Visit the 48x27 frames of `bytes` (an MP4 or WebM file) in presentation
/// order: `visitor.frame(pixels, time_ns)`. Times are relative to the first
/// picture. Returns how many frames were visited.
pub fn visitFrames(allocator: std.mem.Allocator, bytes: []const u8, control: Control, options: VideoOptions, visitor: anytype) !VideoSummary {
    if (options.step_ns <= 0 or options.start_ns < 0) return error.InvalidSamplingPolicy;
    var start = options.start_ns;
    var visited: usize = 0;
    var last: ?i64 = null;
    const batch = try allocator.create(FrameBatch);
    defer allocator.destroy(batch);
    while (options.end_ns == null or start < options.end_ns.?) {
        try control.check();
        const span = std.math.mul(i64, options.step_ns, batch_frames) catch return error.TimestampOverflow;
        var end = std.math.add(i64, start, span) catch return error.TimestampOverflow;
        if (options.end_ns) |limit| end = @min(end, limit);
        const policy = video.sampling.TimestampPolicy{ .start_ns = start, .end_ns = end, .step_ns = @intCast(options.step_ns), .max_frames = batch_frames, .hold = false };
        const sampling: embedding_video.Sampling = .{ .timestamps = policy };
        const times_us = embedding_video.selectedConfiguredPresentationUs(allocator, bytes, control, .{ .sampling = sampling, .pool = options.pool }) catch |err| switch (err) {
            // No picture in this interval: past the last picture, or a gap
            // in a variable-rate source. Resume at the next picture, if any.
            error.EmptyVideoWindow => {
                start = (try nextPictureNs(allocator, bytes, control, options, end)) orelse break;
                continue;
            },
            else => return err,
        };
        defer allocator.free(times_us);
        if (times_us.len == 0) break;
        if (times_us.len > batch_frames) return error.InvalidVideoSelection;
        batch.* = .{ .allocator = allocator };
        try embedding_video.observeConfigured(allocator, bytes, null, control, .{ .observer = .{ .context = batch, .accept = FrameBatch.accept }, .sampling = sampling, .pool = options.pool });
        for (times_us, 0..) |time_us, slot| {
            if (!batch.present[slot]) return error.MissingPreparedFrame;
            const time = std.math.mul(i64, time_us, std.time.ns_per_us) catch return error.TimestampOverflow;
            // One picture can answer the last target of a call and the first
            // of the next.
            if (last != null and time <= last.?) continue;
            try visitor.frame(&batch.pixels[slot], time);
            last = time;
            visited += 1;
        }
        start = end;
    }
    return .{ .frames = visited, .last_ns = last };
}

/// The presentation time of the first picture at or after `from_ns`, or
/// null past the last picture (or past `options.end_ns`).
fn nextPictureNs(allocator: std.mem.Allocator, bytes: []const u8, control: Control, options: VideoOptions, from_ns: i64) !?i64 {
    if (options.end_ns) |limit| if (from_ns >= limit) return null;
    // One target at `from_ns`: the earliest picture in [from_ns, end).
    const policy = video.sampling.TimestampPolicy{ .start_ns = from_ns, .end_ns = options.end_ns, .max_frames = 1, .hold = false };
    const times_us = embedding_video.selectedConfiguredPresentationUs(allocator, bytes, control, .{ .sampling = .{ .timestamps = policy }, .pool = options.pool }) catch |err| switch (err) {
        error.EmptyVideoWindow => return null,
        else => return err,
    };
    defer allocator.free(times_us);
    if (times_us.len == 0) return null;
    const time = std.math.mul(i64, times_us[0], std.time.ns_per_us) catch return error.TimestampOverflow;
    // Guarantee progress even if the source reports a picture before `from_ns`.
    return @max(time, from_ns + 1);
}

/// Shot boundaries of one encoded video, analyzed only as far as the
/// questions asked need: `cut(from, before)` decodes and runs the model
/// until every boundary before `before` is final. Media chunking asks for
/// windows in order, so a source is decoded once overall.
pub const Analysis = struct {
    allocator: std.mem.Allocator,
    model: *Model,
    options: VideoOptions,
    detector: shots.Detector,
    timeline: Timeline = .{},
    /// Start of the next interval to decode.
    next_ns: i64,
    last_pushed: ?i64 = null,
    finished: bool = false,

    pub fn init(allocator: std.mem.Allocator, model: *Model, options: VideoOptions) !Analysis {
        if (options.step_ns <= 0 or options.start_ns < 0) return error.InvalidSamplingPolicy;
        return .{ .allocator = allocator, .model = model, .options = options, .detector = try shots.Detector.init(allocator), .next_ns = options.start_ns };
    }

    pub fn deinit(self: *Analysis) void {
        self.detector.deinit();
        self.timeline.deinit(self.allocator);
    }

    /// The first shot boundary in `[from, before)` of `bytes` (the same
    /// source on every call), or null.
    pub fn cut(self: *Analysis, bytes: []const u8, control: Control, from: i64, before: i64) !?i64 {
        // A boundary is the time of the first frame after a transition, so
        // none can appear at or before the last frame below the threshold.
        while (!self.finished and (self.timeline.settled_ns orelse -1) < before) try self.advance(bytes, control);
        return self.timeline.firstCut(from, before);
    }

    fn advance(self: *Analysis, bytes: []const u8, control: Control) !void {
        const span = std.math.mul(i64, self.options.step_ns, batch_frames) catch return error.TimestampOverflow;
        var end = std.math.add(i64, self.next_ns, span) catch return error.TimestampOverflow;
        if (self.options.end_ns) |limit| end = @min(end, limit);
        var options = self.options;
        options.start_ns = self.next_ns;
        options.end_ns = end;
        const sink = shots.TimelineSink{ .allocator = self.allocator, .timeline = &self.timeline };
        const Visitor = struct {
            analysis: *Analysis,
            sink: shots.TimelineSink,
            pub fn frame(visitor: @This(), pixels: []const u8, time_ns: i64) !void {
                const owner = visitor.analysis;
                if (owner.last_pushed) |last| if (time_ns <= last) return;
                try owner.detector.push(pixels, time_ns, owner.model.runner(), visitor.sink);
                owner.last_pushed = time_ns;
            }
        };
        const summary = if (end > self.next_ns) try visitFrames(self.allocator, bytes, control, options, Visitor{ .analysis = self, .sink = sink }) else VideoSummary{ .frames = 0, .last_ns = null };
        self.next_ns = end;
        const at_limit = if (self.options.end_ns) |limit| end >= limit else false;
        if (summary.frames != 0 and !at_limit) return;
        // An empty interval is a gap or the end of the source.
        if (!at_limit) if (try nextPictureNs(self.allocator, bytes, control, self.options, end)) |next| {
            self.next_ns = next;
            return;
        };
        try self.detector.finish(self.model.runner(), sink);
        self.finished = true;
    }
};

/// Detect the shots of `bytes` into `timeline`.
pub fn detectVideo(model: *Model, allocator: std.mem.Allocator, bytes: []const u8, control: Control, options: VideoOptions, timeline: *Timeline) !VideoSummary {
    var detector = try shots.Detector.init(allocator);
    defer detector.deinit();
    const sink = shots.TimelineSink{ .allocator = allocator, .timeline = timeline };
    const Visitor = struct {
        detector: *shots.Detector,
        run: shots.Run,
        sink: shots.TimelineSink,
        pub fn frame(self: @This(), pixels: []const u8, time_ns: i64) !void {
            try self.detector.push(pixels, time_ns, self.run, self.sink);
        }
    };
    const summary = try visitFrames(allocator, bytes, control, options, Visitor{ .detector = &detector, .run = model.runner(), .sink = sink });
    try detector.finish(model.runner(), sink);
    return summary;
}

// ---------------------------------------------------------------------------
// CLI: `antfly-inference shots <video>... --model <onnx|dir> [--backend native|metal|cuda]
//      [--threshold 0.5] [--step-ms 40]`

pub fn shotsMain(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    var paths: std.ArrayListUnmanaged([]const u8) = .empty;
    defer paths.deinit(allocator);
    var model_path: ?[]const u8 = null;
    var backend: Backend = .native;
    var threshold: f32 = shots.default_threshold;
    var step_ms: i64 = @divExact(shots.default_step_ns, std.time.ns_per_ms);
    var options = ModelOptions{};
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
            model_path = try value(args, &i);
        } else if (std.mem.eql(u8, arg, "--backend")) {
            backend = std.meta.stringToEnum(Backend, try value(args, &i)) orelse return error.InvalidBackend;
        } else if (std.mem.eql(u8, arg, "--threshold")) {
            threshold = try std.fmt.parseFloat(f32, try value(args, &i));
            if (!(threshold > 0 and threshold < 1)) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--step-ms")) {
            step_ms = try std.fmt.parseInt(i64, try value(args, &i), 10);
            if (step_ms <= 0) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--plan")) {
            options.plan = true;
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            std.debug.print(
                \\Usage: antfly-inference shots <video>... --model <transnetv2.onnx|dir> [--backend native|metal|cuda]
                \\         [--threshold 0.5] [--step-ms 40] [--plan]
                \\
                \\Shot-boundary detection with TransNet V2. Prints one JSON object per video with
                \\the start time of every shot after the first ("cuts") and the shots as
                \\[start, end) intervals in seconds. With --plan, forwards run through plan
                \\execution and "plan" reports what the executor did.
                \\
            , .{});
            return;
        } else if (std.mem.startsWith(u8, arg, "--")) {
            return error.InvalidArguments;
        } else try paths.append(allocator, arg);
    }
    const path = model_path orelse return error.MissingModel;
    if (paths.items.len == 0) return error.InvalidArguments;

    const load_start = platform.time.monotonicNs();
    var model = try Model.loadWith(allocator, io, path, backend, options);
    defer model.deinit();
    const load_ms = msSince(load_start);

    var stdout_buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(io, &stdout_buffer);
    const out = &stdout.interface;
    for (paths.items) |video_path| {
        const bytes = try c_file.readFile(allocator, video_path);
        defer allocator.free(bytes);
        var timeline = Timeline{ .threshold = threshold };
        defer timeline.deinit(allocator);
        const start = platform.time.monotonicNs();
        const summary = try detectVideo(&model, allocator, bytes, .{}, .{ .step_ns = step_ms * std.time.ns_per_ms }, &timeline);
        const detect_ms = msSince(start);
        const end_ns = (summary.last_ns orelse 0) + step_ms * std.time.ns_per_ms;
        const intervals = try timeline.shots(allocator, 0, end_ns);
        defer allocator.free(intervals);
        try out.print("{{\"file\":{f},\"frames\":{d},\"timing_ms\":{{\"load\":{d:.1},\"detect\":{d:.1}}},\"cuts\":[", .{ std.json.fmt(video_path, .{}), summary.frames, load_ms, detect_ms });
        for (timeline.cuts.items, 0..) |cut, index| {
            if (index != 0) try out.writeAll(",");
            try out.print("{d:.3}", .{seconds(cut)});
        }
        try out.writeAll("],\"shots\":[");
        for (intervals, 0..) |interval, index| {
            if (index != 0) try out.writeAll(",");
            try out.print("[{d:.3},{d:.3}]", .{ seconds(interval[0]), seconds(interval[1]) });
        }
        try out.writeAll("]");
        if (model.session.active()) |plan| {
            const stats = plan.stats;
            try out.print(",\"plan\":{{\"forwards\":{d},\"guided\":{d},\"segments\":{d},\"nodes\":{d},\"eager_calls\":{d},\"dead_nodes\":{d},\"fused_nodes\":{d},\"early_frees\":{d},\"peak_live_bytes\":{d},\"arena_bytes\":{d},\"total_bytes\":{d}}}", .{ stats.forwards, stats.guided_forwards, stats.segments, stats.nodes, stats.eager_calls, stats.dead_nodes, stats.fused_nodes, stats.early_frees, stats.peak_live_bytes, stats.arena_bytes, stats.total_bytes });
        }
        try out.writeAll("}\n");
        try out.flush();
    }
}

fn seconds(ns: i64) f64 {
    return @as(f64, @floatFromInt(ns)) / std.time.ns_per_s;
}

fn msSince(start: u64) f64 {
    return @as(f64, @floatFromInt(platform.time.monotonicNs() -| start)) / std.time.ns_per_ms;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// A three-shot window with cuts after frames 29 and 63, from an integer
/// formula the reference script (`scripts/transnetv2/reference.py`) shares.
fn syntheticWindow(allocator: std.mem.Allocator) ![]u8 {
    const frames = model_weights.window_frames;
    const pixels = try allocator.alloc(u8, frames * model_weights.frame_bytes);
    const bases = [_][3]u32{ .{ 200, 40, 30 }, .{ 20, 160, 220 }, .{ 90, 210, 60 } };
    for (0..frames) |t| {
        const shot: u32 = @as(u32, @intFromBool(t >= 30)) + @intFromBool(t >= 64);
        const base = bases[shot];
        for (0..model_weights.frame_height) |y| for (0..model_weights.frame_width) |x| {
            const xi: u32 = @intCast(x);
            const yi: u32 = @intCast(y);
            const v = (xi * (3 + shot) + yi * (5 - shot) + @as(u32, @intCast(t)) * 2) & 63;
            const at = ((t * model_weights.frame_height + y) * model_weights.frame_width + x) * 3;
            pixels[at] = @intCast(@min(255, base[0] + v));
            pixels[at + 1] = @intCast(@min(255, base[1] + (v >> 1)));
            pixels[at + 2] = @intCast(@min(255, base[2] + ((xi + yi + shot * 7) & 31)));
        };
    }
    return pixels;
}

/// onnxruntime 1.23 on the pinned export for `syntheticWindow`: the
/// cut-frame and transition probabilities of selected frames.
const reference_frames = [_]usize{ 0, 3, 28, 29, 30, 50, 62, 63, 64, 99 };
const reference_cut = [_]f32{ 0.000283, 0.041486, 0.000036, 0.999844, 0.000059, 0.000124, 0.005448, 0.997728, 0.000084, 0.023279 };
const reference_transition = [_]f32{ 0.001131, 0.108882, 0.002689, 0.996857, 0.786708, 0.000390, 0.011428, 0.929860, 0.000677, 0.005888 };

fn testModelPath(allocator: std.mem.Allocator) !?[]u8 {
    if (platform.env.getenv("ANTFLY_TRANSNETV2_MODEL")) |path| return try allocator.dupe(u8, path);
    const path = (try model_weights.defaultModelPath(allocator)) orelse return null;
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch {
        allocator.free(path);
        return null;
    };
    return path;
}

test "transnetv2 matches onnxruntime on a three-shot window" {
    const a = std.testing.allocator;
    const path = (try testModelPath(a)) orelse return error.SkipZigTest;
    defer a.free(path);
    var model = try Model.load(a, null, path, .native);
    defer model.deinit();
    const pixels = try syntheticWindow(a);
    defer a.free(pixels);
    const probabilities = try model.window(a, pixels, model_weights.window_frames);
    defer a.free(probabilities);
    var worst: f32 = 0;
    for (reference_frames, reference_cut, reference_transition) |frame, cut, transition| {
        worst = @max(worst, @abs(probabilities[frame][0] - cut));
        worst = @max(worst, @abs(probabilities[frame][1] - transition));
    }
    try std.testing.expect(worst < 1e-3);
    // Exactly the two cut frames cross the threshold.
    for (probabilities, 0..) |p, frame| try std.testing.expectEqual(frame == 29 or frame == 63, p[0] > 0.5);
}

test "transnetv2 accelerated backends match native" {
    const a = std.testing.allocator;
    const path = (try testModelPath(a)) orelse return error.SkipZigTest;
    defer a.free(path);
    var weights = try model_weights.Weights.load(a, path);
    defer weights.deinit();
    var reference = try Model.fromWeights(a, null, &weights, .native);
    defer reference.deinit();
    const pixels = try syntheticWindow(a);
    defer a.free(pixels);
    const expected = try reference.window(a, pixels, model_weights.window_frames);
    defer a.free(expected);
    var checked: usize = 0;
    // Each backend runs eagerly and through a plan, both against native eager.
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        for ([_]bool{ false, true }) |planned| {
            if (Model.fromWeightsWith(a, null, &weights, backend, .{ .plan = planned })) |loaded| {
                var model = loaded;
                defer model.deinit();
                // Twice, so the planned model also runs a guided forward.
                for (0..2) |_| {
                    const actual = try model.window(a, pixels, model_weights.window_frames);
                    defer a.free(actual);
                    var worst: f32 = 0;
                    for (expected, actual) |e, x| worst = @max(worst, @max(@abs(e[0] - x[0]), @abs(e[1] - x[1])));
                    std.debug.print("transnetv2 {s} {s}: max |prob diff| {d}\n", .{ @tagName(backend), if (planned) "plan" else "eager", worst });
                    try std.testing.expect(worst < 1e-3);
                }
                if (planned) {
                    const plan = model.session.plan orelse return error.TestUnexpectedResult;
                    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
                }
                checked += 1;
            } else |err| {
                if (!std.mem.endsWith(u8, @errorName(err), "NotEnabled")) return err;
            }
        }
    }
    if (checked == 0) return error.SkipZigTest;
}

test "row argmax on Metal and CUDA breaks ties like the host" {
    const a = std.testing.allocator;
    const rowArgmax = @import("architectures/parakeet.zig").rowArgmax;
    const rows = 4;
    const cols = 9;
    var values: [rows * cols]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = @cos(@as(f32, @floatFromInt(i)) * 0.9);
    values[1 * cols + 2] = 5;
    values[1 * cols + 7] = 5;
    values[3 * cols + 0] = 4;
    values[3 * cols + 8] = 4;
    var checked: usize = 0;
    inline for (.{ Backend.metal, Backend.cuda }) |backend| {
        const attempt: anyerror!Model.OpenedBackend = switch (backend) {
            .metal => Model.openMetal(a, null),
            .cuda => Model.openCuda(a),
            else => unreachable,
        };
        const opened: ?Model.OpenedBackend = attempt catch |err| switch (err) {
            error.MetalNotEnabled, error.CudaNotEnabled => null,
            else => return err,
        };
        if (opened) |value| {
            defer value.owner.deinit(a, value.compute);
            const logits = try value.compute.fromFloat32Shape(&values, &.{ rows, cols });
            defer value.compute.free(logits);
            const ids = try rowArgmax(&value.compute, a, logits, rows, cols);
            defer a.free(ids);
            try std.testing.expectEqual(@as(u32, 2), ids[1]);
            try std.testing.expectEqual(@as(u32, 0), ids[3]);
            checked += 1;
        }
    }
    if (checked == 0) return error.SkipZigTest;
}

test "transnetv2 finds the hard cuts of a three-shot clip" {
    const a = std.testing.allocator;
    const path = (try testModelPath(a)) orelse return error.SkipZigTest;
    defer a.free(path);
    var model = try Model.load(a, null, path, .native);
    defer model.deinit();
    var timeline = Timeline{};
    defer timeline.deinit(a);
    // scripts/transnetv2/generate_shot_fixture.sh: 3 s shots, 25 fps.
    const summary = try detectVideo(&model, a, @embedFile("testdata/video/three-shots.webm"), .{}, .{}, &timeline);
    try std.testing.expectEqual(@as(usize, 225), summary.frames);
    try std.testing.expectEqual(summary.frames, timeline.frames);
    try std.testing.expectEqualSlices(i64, &.{ 3 * std.time.ns_per_s, 6 * std.time.ns_per_s }, timeline.cuts.items);
}

test "transnetv2 frame source visits frames in presentation order" {
    const a = std.testing.allocator;
    const Visitor = struct {
        count: usize = 0,
        last: ?i64 = null,
        pub fn frame(self: *@This(), pixels: []const u8, time_ns: i64) !void {
            try std.testing.expectEqual(model_weights.frame_bytes, pixels.len);
            if (self.last) |previous| try std.testing.expect(time_ns > previous);
            self.last = time_ns;
            self.count += 1;
        }
    };
    var visitor = Visitor{};
    const summary = try visitFrames(a, @embedFile("testdata/video/vp9.webm"), .{}, .{}, &visitor);
    try std.testing.expect(summary.frames > 1);
    try std.testing.expectEqual(summary.frames, visitor.count);
    try std.testing.expectEqual(visitor.last, summary.last_ns);
    // A window of the source analyzes only its own frames.
    var windowed = Visitor{};
    const half = @divFloor(summary.last_ns.?, 2);
    const part = try visitFrames(a, @embedFile("testdata/video/vp9.webm"), .{}, .{ .end_ns = half }, &windowed);
    try std.testing.expect(part.frames < summary.frames);
    try std.testing.expect(part.last_ns.? < half);
}

test "transnetv2 incremental analysis matches whole-source detection" {
    const a = std.testing.allocator;
    const path = (try testModelPath(a)) orelse return error.SkipZigTest;
    defer a.free(path);
    var model = try Model.load(a, null, path, .native);
    defer model.deinit();
    const bytes = @embedFile("testdata/video/three-shots.webm");
    var whole = Timeline{};
    defer whole.deinit(a);
    const summary = try detectVideo(&model, a, bytes, .{}, .{}, &whole);
    var analysis = try Analysis.init(a, &model, .{});
    defer analysis.deinit();
    // Early questions analyze only part of the source.
    _ = try analysis.cut(bytes, .{}, 0, shots.default_step_ns);
    try std.testing.expect(!analysis.finished);
    try std.testing.expect(analysis.timeline.frames < summary.frames);
    try std.testing.expectEqual(@as(?i64, 3 * std.time.ns_per_s), try analysis.cut(bytes, .{}, std.time.ns_per_s, 5 * std.time.ns_per_s));
    try std.testing.expect(!analysis.finished);
    try std.testing.expectEqual(@as(?i64, 6 * std.time.ns_per_s), try analysis.cut(bytes, .{}, 4 * std.time.ns_per_s, std.math.maxInt(i64)));
    try std.testing.expectEqual(@as(?i64, null), try analysis.cut(bytes, .{}, 7 * std.time.ns_per_s, std.math.maxInt(i64)));
    try std.testing.expect(analysis.finished);
    try std.testing.expectEqual(summary.frames, analysis.timeline.frames);
    try std.testing.expectEqualSlices(i64, whole.cuts.items, analysis.timeline.cuts.items);
}

test "transnetv2 plan execution matches eager calls" {
    const a = std.testing.allocator;
    const path = (try testModelPath(a)) orelse return error.SkipZigTest;
    defer a.free(path);
    const pixels = try syntheticWindow(a);
    defer a.free(pixels);
    var eager = try Model.loadWith(a, null, path, .native, .{ .plan = false });
    defer eager.deinit();
    try std.testing.expect(eager.session.plan == null);
    const expected = try eager.window(a, pixels, model_weights.window_frames);
    defer a.free(expected);

    var planned = try Model.loadWith(a, null, path, .native, .{ .plan = true });
    defer planned.deinit();
    const plan = planned.session.plan.?;
    const loaded = plan.stats;
    const first = try planned.window(a, pixels, model_weights.window_frames);
    defer a.free(first);
    const second = try planned.window(a, pixels, model_weights.window_frames);
    defer a.free(second);
    for (expected, first, second) |e, x, y| {
        try std.testing.expectEqual(e, x);
        try std.testing.expectEqual(e, y);
    }
    // The second window follows the first one's recorded calls.
    try std.testing.expectEqual(@as(u64, 2), plan.stats.forwards);
    try std.testing.expectEqual(@as(u64, 1), plan.stats.guided_forwards);
    try std.testing.expectEqual(@as(u64, 0), plan.stats.divergences);
    // A window is a few segments: its readbacks are the only host decisions.
    const segments = plan.stats.segments - loaded.segments;
    try std.testing.expect(segments >= 2 and segments <= 8);
    try std.testing.expect(plan.stats.nodes - loaded.nodes > 100);
    try std.testing.expect(plan.stats.early_frees > 0);
    // Planned activation memory: an arena no larger than the sum of every
    // activation, and at least the most that is alive at once.
    try std.testing.expect(plan.stats.peak_live_bytes > 0);
    try std.testing.expect(plan.stats.arena_bytes >= plan.stats.peak_live_bytes);
    try std.testing.expect(plan.stats.arena_bytes < plan.stats.total_bytes);
    std.log.info("transnetv2 plan: {d} segments, {d} nodes, {d} early frees, live peak {d} B, arena {d} B, total {d} B", .{ segments, plan.stats.nodes - loaded.nodes, plan.stats.early_frees, plan.stats.peak_live_bytes, plan.stats.arena_bytes, plan.stats.total_bytes });
}
