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

//! Request-owned strict resident FP32 math shared by the boundary encoder and
//! learned task heads. Transfers use caller-allocated storage, never mirrors.
const std = @import("std");
const platform = @import("antfly_platform");
const compute = @import("../../ops/ops.zig");
const device = compute.gliner_boundary_device;
const Control = @import("../../execution_control.zig").InferenceExecutionControl;
const CT = compute.CT;

/// The reference policy preserves the original synchronous request lifetime.
/// Optimized inference requires a separately admitted immutable model owner.
pub const ExecutionPolicy = enum { reference_v1, optimized_v2 };

pub const Limits = struct {
    max_batch: usize = 8,
    max_text_words: usize = 8192,
    max_queries: usize = 256,
    max_device_bytes: usize = 256 * 1024 * 1024,
    max_proposal_download_bytes: usize = 64 * 1024 * 1024,
    max_result_download_bytes: usize = 64 * 1024 * 1024,
    max_pool_pair_elements: usize = 1024 * 1024,
    query_chunk: usize = 32,
    max_explicit_candidates: usize = 4096,
    max_explicit_elements: usize = 262144,
    explicit_chunk: usize = 256,
};

/// Counters belong to one request, never to a shared backend/global snapshot.
/// Weight bytes are an admission charge: already-resident weights can alias
/// storage and therefore need no physical upload. Peaks include conservative
/// upload staging allowances; they do not measure process/unified-memory RSS.
pub const Stats = struct {
    peak_device_bytes: usize = 0,
    charged_weight_bytes: usize = 0,
    metadata_upload_bytes: usize = 0,
    proposal_download_bytes: usize = 0,
    result_download_bytes: usize = 0,
    proposal_download_calls: usize = 0,
    result_download_calls: usize = 0,
    device_dispatches: usize = 0,
    /// Opt-in request profiling. These remain zero unless
    /// ANTFLY_METAL_TRACE_GLINER_STAGES is enabled for optimized Metal.
    embedding_host_nanos: u64 = 0,
    encoder_layers_host_nanos: u64 = 0,
    routing_host_nanos: u64 = 0,
    dispatch_host_nanos: u64 = 0,
    scope_finish_host_nanos: u64 = 0,
    download_host_nanos: u64 = 0,
    download_transfer_nanos: u64 = 0,
    scope_submissions: u64 = 0,
    scope_wait_nanos: u64 = 0,
    scope_gpu_nanos: u64 = 0,
    scope_readback_drains: u64 = 0,
    scope_workspace_drains: u64 = 0,
};

pub const TraceRole = enum { head, encoder };

const Trace = struct {
    enabled: bool = false,
    layer_stages: bool = false,
    role: TraceRole = .head,
    scope_start: device.ScopeStats = .{},
};

fn count(values: []const usize) !usize {
    var n: usize = 1;
    for (values) |v| n = try std.math.mul(usize, n, v);
    if (n > std.math.maxInt(i32)) return error.ResourceLimitExceeded;
    return n;
}

fn bytes(elements: usize) !usize {
    return std.math.mul(usize, elements, 4);
}

fn dim(n: usize) !u32 {
    return std.math.cast(u32, n) orelse error.InvalidInputShape;
}

const Entry = struct { tensor: CT, bytes: usize };

pub const Context = struct {
    allocator: std.mem.Allocator,
    cb: compute.ComputeBackend,
    limits: Limits,
    control: ?Control = null,
    encoder_precision: device.WeightPrecision = .f32,
    experimental_bf16_heads: bool = false,
    stats: Stats = .{},
    entries: std.ArrayList(Entry) = .empty,
    weights: std.StringHashMapUnmanaged(CT) = .{},
    current_bytes: usize = 0,
    resident_weights: bool = false,
    /// Over a backend without the `relative_boundary` region but with the
    /// boundary entries (a `PlanCompute` that hides regions): every request
    /// is one `ComputeBackend` call, so the forward is recorded and run as a
    /// plan. Segments and frames are then the plan's, not a request scope.
    planned: bool = false,
    /// Planned readbacks staged in the segment that produced them
    /// (`ComputeBackend.stageReadback`), by source tensor.
    staged: [4]?struct { source: CT, copy: CT } = @splat(null),
    scoped_commands: bool = false,
    packed_qkv_enabled: bool = false,
    /// Planned, without a packed resident matrix: the three projections as
    /// one `boundaryQkv` entry (CUDA).
    qkv_composite: bool = false,
    fused_ffn_enabled: bool = false,
    scope_generation: ?u64 = null,
    scope_start_dispatches: u64 = 0,
    trace: Trace = .{},
    /// Dispatches of one segment. A fenced segment (`max_segment_dispatches`)
    /// is submitted and waited for before the host encodes the next one, so
    /// the device idles for every segment's encode. A streamed segment keeps
    /// one scope open up to `streamed_segment_dispatches` and commits its
    /// command stream every `stream_period_dispatches` without waiting; the
    /// request then waits only where it reads results back.
    /// `ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_STREAMED_SEGMENTS=1` restores
    /// fenced segments.
    /// Stage the downloads that follow a segment inside its frame
    /// (`ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_STAGED_DOWNLOADS=1` gives each
    /// download its own command buffer and wait).
    stage_downloads: bool = false,
    segment_dispatches: usize = max_segment_dispatches,
    /// A streamed segment takes a full product workspace again without
    /// draining (`ScopeLimits.recycle_workspace_pending_bytes`). The
    /// workspace holds two encoder layers of products, so without this a
    /// streamed encoder still waited for the device every two layers. The
    /// budget bounds what the undrained scope holds: past it (a passage-sized
    /// input after a few layers) the workspace drains as before, where the
    /// device, not the host, is the limit anyway.
    /// `ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_WORKSPACE_RECYCLE=1` drains at
    /// every full workspace.
    recycle_workspace_pending_bytes: usize = 0,
    stream_period: usize = 0,
    streamed_dispatches: u64 = 0,
    const max_segment_dispatches: usize = 64;
    const streamed_segment_dispatches: usize = 1024;
    const recycle_workspace_budget_bytes: usize = 64 * 1024 * 1024;
    /// The device takes about as long per dispatch as an optimized host takes
    /// to encode several, and a host that falls behind (a Debug build, a busy
    /// machine) starves it: at 16 a Debug passage request took 82 ms against
    /// 62 ms at 4, while 1 to 4 measured the same.
    const stream_period_dispatches: usize = 4;

    /// `ANTFLY_METAL_GLINER_BOUNDARY_STREAM_PERIOD` sets the dispatches
    /// between commits of a streamed segment (1 to 256, default 4).
    fn streamPeriod() usize {
        const value = platform.env.getenv("ANTFLY_METAL_GLINER_BOUNDARY_STREAM_PERIOD") orelse return stream_period_dispatches;
        const period = std.fmt.parseInt(usize, value, 10) catch return stream_period_dispatches;
        return if (period >= 1 and period <= 256) period else stream_period_dispatches;
    }

    pub fn create(allocator: std.mem.Allocator, cb: *const compute.ComputeBackend, limits: Limits, control: ?Control) !*Context {
        return createAfter(allocator, cb, limits, control, null);
    }

    /// `create` for a context that follows `donor` in one request: the only
    /// frame allowed to be open is the donor's own streamed segment, which
    /// `adoptSegment` then continues.
    pub fn createAfter(allocator: std.mem.Allocator, cb: *const compute.ComputeBackend, limits: Limits, control: ?Control, donor: ?*Context) !*Context {
        const planned = plannedBackend(cb);
        if (!planned and cb.decoderRuntimeHasActiveFrame()) {
            const open = if (donor) |context| context.scope_generation else null;
            const generation = open orelse return error.GlinerBoundaryExternalFrame;
            const snapshot = try cb.glinerBoundaryScope(&.snapshot);
            if (!snapshot.active or snapshot.generation != generation) return error.GlinerBoundaryExternalFrame;
        }
        const self = try allocator.create(Context);
        self.* = .{ .allocator = allocator, .cb = cb.*, .limits = limits, .control = control, .planned = planned };
        return self;
    }

    /// See `planned`.
    pub fn plannedBackend(cb: *const compute.ComputeBackend) bool {
        return cb.vtable.regions.relative_boundary.device == null and cb.hasBoundaryOps();
    }

    /// Whether `cb` can run the boundary forward at all: through its region
    /// or through the planned entries.
    pub fn supportedBackend(cb: *const compute.ComputeBackend) bool {
        return (cb.kind() == .metal or cb.kind() == .cuda) and
            (cb.vtable.regions.relative_boundary.device != null or cb.hasBoundaryOps());
    }

    pub fn destroy(self: *Context) void {
        // Pending physical owners must be retired before request wrappers.
        // The backend's managed hard-cancellation guard remains held here.
        if (self.scope_generation) |generation| {
            _ = self.cb.glinerBoundaryScope(&.{ .cancel = .{ .generation = generation } }) catch {};
        }
        self.dropStaged();
        for (self.entries.items) |entry| self.cb.free(entry.tensor);
        self.entries.deinit(self.allocator);
        var it = self.weights.keyIterator();
        while (it.next()) |key| self.allocator.free(key.*);
        self.weights.deinit(self.allocator);
        if (self.trace.enabled) {
            std.debug.print(
                "metal_gliner_boundary_profile role={s} embedding_host_ms={d:.3} encoder_layers_host_ms={d:.3} routing_host_ms={d:.3} dispatch_host_ms={d:.3} scope_finish_host_ms={d:.3} download_host_ms={d:.3} download_transfer_ms={d:.3} dispatches={d} downloads={d} submissions={d} scope_wait_ms={d:.3} scope_gpu_ms={d:.3} readback_drains={d} workspace_drains={d}\n",
                .{
                    @tagName(self.trace.role),
                    @as(f64, @floatFromInt(self.stats.embedding_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.encoder_layers_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.routing_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.dispatch_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.scope_finish_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.download_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.download_transfer_nanos)) / 1.0e6,
                    self.stats.device_dispatches,
                    self.stats.proposal_download_calls + self.stats.result_download_calls,
                    self.stats.scope_submissions,
                    @as(f64, @floatFromInt(self.stats.scope_wait_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.scope_gpu_nanos)) / 1.0e6,
                    self.stats.scope_readback_drains,
                    self.stats.scope_workspace_drains,
                },
            );
        }
        self.allocator.destroy(self);
    }

    pub fn check(self: *const Context) !void {
        // Standalone command completion is part of this owner's lifetime and
        // memory contract. Joining a caller's frame would defer both cleanup
        // and readback, invalidating request-local bounds.
        if (!self.planned and self.cb.decoderRuntimeHasActiveFrame()) {
            if (!self.scoped_commands) return error.GlinerBoundaryExternalFrame;
            const scope = try self.cb.glinerBoundaryScope(&.snapshot);
            if (!scope.active) return error.GlinerBoundaryExternalFrame;
        }
        try self.cb.checkExecutionControl();
        if (self.control) |control| try control.check();
    }

    pub fn configure(self: *Context, policy: ExecutionPolicy) void {
        self.resident_weights = policy == .optimized_v2;
        if (self.planned) {
            // The plan owns segments, frames and readbacks; the scope's
            // workspace and its packed and fused entries do not exist here.
            self.scoped_commands = false;
            self.packed_qkv_enabled = policy == .optimized_v2 and self.cb.kind() == .metal and self.cb.vtable.boundaryPackedQkv != null and
                !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_PACKED_QKV");
            self.fused_ffn_enabled = ((policy == .optimized_v2 and self.cb.kind() == .metal) or self.cb.kind() == .cuda) and
                self.encoder_precision == .f32 and self.cb.boundaryFusedFfnAvailable() and
                !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_FUSED_FFN") and
                !platform.env.getenvBool("ANTFLY_INFERENCE_GLINER_PLAN_SEPARATE_FFN");
            self.qkv_composite = !self.packed_qkv_enabled and self.encoder_precision == .f32 and self.cb.vtable.boundaryQkv != null and
                !platform.env.getenvBool("ANTFLY_INFERENCE_GLINER_PLAN_SEPARATE_QKV");
            self.stage_downloads = self.cb.vtable.stageReadback != null and
                !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_STAGED_DOWNLOADS");
            self.segment_dispatches = max_segment_dispatches;
            self.stream_period = 0;
            self.recycle_workspace_pending_bytes = 0;
            return;
        }
        self.scoped_commands = policy == .optimized_v2;
        // Diagnostic-only same-binary baseline. Packed resident storage stays
        // admitted and allocated so toggling this cannot change ownership.
        self.packed_qkv_enabled = policy == .optimized_v2 and self.cb.kind() == .metal and
            !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_PACKED_QKV");
        self.fused_ffn_enabled = policy == .optimized_v2 and self.cb.kind() == .metal and
            !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_FUSED_FFN");
        const streamed = policy == .optimized_v2 and self.cb.kind() == .metal and
            !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_STREAMED_SEGMENTS") and
            // Layer-stage tracing fences every stage to time it.
            !platform.env.getenvBool("ANTFLY_METAL_TRACE_GLINER_LAYER_STAGES");
        self.stage_downloads = policy == .optimized_v2 and self.cb.kind() == .metal and
            !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_STAGED_DOWNLOADS");
        self.segment_dispatches = if (streamed) streamed_segment_dispatches else max_segment_dispatches;
        self.stream_period = if (streamed) streamPeriod() else 0;
        self.recycle_workspace_pending_bytes = if (streamed and !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_BOUNDARY_WORKSPACE_RECYCLE"))
            @min(recycle_workspace_budget_bytes, self.limits.max_device_bytes)
        else
            0;
        if (policy == .optimized_v2 and self.cb.kind() == .metal and
            (platform.env.getenvBool("ANTFLY_METAL_TRACE_GLINER_STAGES") or
                platform.env.getenvBool("ANTFLY_METAL_TRACE_GLINER_LAYER_STAGES")))
        {
            self.trace.enabled = true;
            self.trace.layer_stages = platform.env.getenvBool("ANTFLY_METAL_TRACE_GLINER_LAYER_STAGES");
        }
    }

    pub fn setTraceRole(self: *Context, role: TraceRole) void {
        self.trace.role = role;
    }

    pub fn traceNow(self: *const Context) u64 {
        return if (self.trace.enabled) platform.time.monotonicNs() else 0;
    }

    pub fn traceStage(self: *Context, comptime stage: enum { embedding, encoder_layers, routing }, started_ns: u64) void {
        if (!self.trace.enabled or started_ns == 0) return;
        const elapsed = platform.time.monotonicNs() -| started_ns;
        switch (stage) {
            .embedding => self.stats.embedding_host_nanos +|= elapsed,
            .encoder_layers => self.stats.encoder_layers_host_nanos +|= elapsed,
            .routing => self.stats.routing_host_nanos +|= elapsed,
        }
    }

    /// Diagnostic-only fence for attributing one encoder layer's GPU work.
    /// Enabling ANTFLY_METAL_TRACE_GLINER_LAYER_STAGES deliberately changes
    /// command-buffer cadence; its output is localization evidence, never a
    /// production latency measurement.
    pub fn traceLayerStage(
        self: *Context,
        layer: usize,
        comptime stage: enum { qkv, attention, output, ffn },
        started_ns: u64,
        started_dispatches: usize,
    ) !void {
        if (!self.trace.layer_stages) return;
        const before = self.stats;
        try self.finishSegment();
        const elapsed = platform.time.monotonicNs() -| started_ns;
        std.debug.print(
            "metal_gliner_boundary_layer_profile altered_cadence=true layer={d} stage={s} host_ms={d:.3} submissions={d} wait_ms={d:.3} gpu_ms={d:.3} dispatches={d}\n",
            .{
                layer,
                @tagName(stage),
                @as(f64, @floatFromInt(elapsed)) / 1.0e6,
                self.stats.scope_submissions -| before.scope_submissions,
                @as(f64, @floatFromInt(self.stats.scope_wait_nanos -| before.scope_wait_nanos)) / 1.0e6,
                @as(f64, @floatFromInt(self.stats.scope_gpu_nanos -| before.scope_gpu_nanos)) / 1.0e6,
                self.stats.device_dispatches -| started_dispatches,
            },
        );
    }

    pub fn finishSegment(self: *Context) !void {
        const started_ns = self.traceNow();
        if (self.scope_generation) |generation| {
            const scope = try self.cb.glinerBoundaryScope(&.{ .finish = .{ .generation = generation } });
            self.updateTraceScope(scope);
            self.scope_generation = null;
        }
        if (started_ns != 0) self.stats.scope_finish_host_nanos +|= platform.time.monotonicNs() -| started_ns;
        try self.check();
    }

    /// A point where the fenced schedule waits for the device. A streamed
    /// segment hands over what is encoded and keeps encoding instead, so the
    /// device never idles behind the host between encoder layers.
    pub fn segmentBoundary(self: *Context) !void {
        if (self.stream_period == 0) return self.finishSegment();
        if (self.scope_generation == null) return self.check();
        const snapshot = try self.cb.glinerBoundaryScope(&.snapshot);
        if (!snapshot.active) return self.finishSegment();
        const used_dispatches = snapshot.dispatches - self.scope_start_dispatches;
        if (used_dispatches > self.streamed_dispatches) {
            self.cb.decoderRuntimeStreamFrame();
            self.streamed_dispatches = used_dispatches;
        }
        try self.check();
    }

    /// Continue `donor`'s open streamed segment in this context: the head
    /// encodes behind the encoder without a wait between them. A donor this
    /// context cannot continue is finished instead.
    pub fn adoptSegment(self: *Context, donor: *Context) !void {
        const generation = donor.scope_generation orelse return;
        if (self.stream_period == 0 or donor.stream_period == 0 or self.scope_generation != null or !self.scoped_commands) return donor.finishSegment();
        self.scope_generation = generation;
        self.scope_start_dispatches = donor.scope_start_dispatches;
        self.streamed_dispatches = donor.streamed_dispatches;
        if (self.trace.enabled) self.trace.scope_start = donor.trace.scope_start;
        donor.scope_generation = null;
    }

    fn updateTraceScope(self: *Context, scope: device.ScopeStats) void {
        if (!self.trace.enabled) return;
        self.stats.scope_submissions +|= scope.submissions -| self.trace.scope_start.submissions;
        self.stats.scope_wait_nanos +|= scope.wait_nanos -| self.trace.scope_start.wait_nanos;
        self.stats.scope_gpu_nanos +|= scope.gpu_nanos -| self.trace.scope_start.gpu_nanos;
        self.stats.scope_readback_drains +|= scope.readback_drains -| self.trace.scope_start.readback_drains;
        self.stats.scope_workspace_drains +|= scope.workspace_drains -| self.trace.scope_start.workspace_drains;
    }

    fn ensureSegmentForDispatches(self: *Context, additional_dispatches: usize) !void {
        if (!self.scoped_commands) return;
        const limit = self.segment_dispatches;
        if (!segmentCanFitDispatches(limit, 0, additional_dispatches)) return error.ResourceLimitExceeded;
        var snapshot = try self.cb.glinerBoundaryScope(&.snapshot);
        if (self.scope_generation) |generation| {
            if (snapshot.active and snapshot.generation != generation) return error.GlinerBoundaryExternalFrame;
            const used_dispatches = snapshot.dispatches - self.scope_start_dispatches;
            if (!snapshot.active or !segmentCanFitDispatches(limit, used_dispatches, additional_dispatches)) {
                try self.finishSegment();
                snapshot = try self.cb.glinerBoundaryScope(&.snapshot);
            } else if (self.stream_period != 0 and used_dispatches - self.streamed_dispatches >= self.stream_period) {
                // Hand the device what is encoded so far; the scope, its
                // buffers and its dispatch budget stay as they are.
                self.cb.decoderRuntimeStreamFrame();
                self.streamed_dispatches = used_dispatches;
            }
        }
        if (self.scope_generation == null) {
            if (snapshot.active) return error.GlinerBoundaryExternalFrame;
            const scope = try self.cb.glinerBoundaryScope(&.{ .begin = .{
                .max_pending_device_bytes = self.limits.max_device_bytes,
                .max_dispatches = limit,
                .recycle_workspace_pending_bytes = self.recycle_workspace_pending_bytes,
            } });
            self.scope_generation = scope.generation;
            self.scope_start_dispatches = scope.dispatches;
            self.streamed_dispatches = 0;
            if (self.trace.enabled) self.trace.scope_start = scope;
        }
    }

    fn segmentCanFitDispatches(limit: usize, used_dispatches: u64, additional_dispatches: usize) bool {
        if (additional_dispatches == 0 or additional_dispatches > limit) return false;
        return used_dispatches <= @as(u64, @intCast(limit - additional_dispatches));
    }

    fn ensureSegment(self: *Context) !void {
        return self.ensureSegmentForDispatches(1);
    }

    pub fn reserve(self: *Context, additional: usize) !void {
        var peak = try std.math.add(usize, self.current_bytes, additional);
        if (self.scoped_commands and self.scope_generation != null) {
            const scope = try self.cb.glinerBoundaryScope(&.snapshot);
            // Conservatively retain every pending allocation's charge, even
            // when some of it also has a live CT in this owner's entries.
            const pending_peak = try std.math.add(usize, peak, scope.pending_device_bytes);
            if (pending_peak > self.limits.max_device_bytes) {
                try self.finishSegment();
            } else peak = pending_peak;
        }
        if (peak > self.limits.max_device_bytes) return error.ResourceLimitExceeded;
        self.stats.peak_device_bytes = @max(self.stats.peak_device_bytes, peak);
    }

    pub fn execute(self: *Context, request: device.Request, elements: usize) !CT {
        return self.executeStorage(request, try bytes(elements));
    }

    fn executeStorage(self: *Context, request: device.Request, allocation_bytes: usize) !CT {
        try self.check();
        const staging_bytes = switch (request) {
            .upload_f32, .upload_i32 => allocation_bytes,
            .resident_f32 => |r| if (r.allow_host_weight) allocation_bytes else 0,
            .linear_reduced => |r| try std.math.add(usize, try r.precision.byteLen(r.out_dim, r.in_dim), try bytes(r.out_dim)),
            .embedding_reduced => |r| try std.math.add(usize, try r.precision.byteLen(r.vocabulary, r.width), try bytes(r.ids.len)),
            else => 0,
        };
        try self.reserve(try std.math.add(usize, allocation_bytes, staging_bytes));
        try self.ensureSegment();
        const dispatch_started_ns = self.traceNow();
        const output = if (self.planned) try self.plannedCall(request) else try self.cb.glinerBoundaryDevice(&request);
        if (dispatch_started_ns != 0) self.stats.dispatch_host_nanos +|= platform.time.monotonicNs() -| dispatch_started_ns;
        errdefer self.cb.free(output);
        try self.check();
        try self.entries.append(self.allocator, .{ .tensor = output, .bytes = allocation_bytes });
        self.current_bytes += allocation_bytes;
        self.stats.device_dispatches += 1;
        return output;
    }

    /// One request as its planned `ComputeBackend` entry.
    fn plannedCall(self: *Context, request: device.Request) !CT {
        const cb = &self.cb;
        return switch (request) {
            .upload_f32 => |r| cb.boundaryUpload(&.{ .float_values = r.values, .shape = r.shape }),
            .upload_i32 => |r| cb.boundaryUpload(&.{ .integer_values = r.values, .shape = r.shape }),
            .resident_f32 => |r| cb.boundaryActivation(&.{ .input = r.input, .half_input = r.source_precision == .f16 }),
            .load_f32_weight => |r| cb.boundaryWeight(&.{ .source = if (self.resident_weights) .resident else .checkpoint, .name = r.name, .shape = r.shape }),
            .load_f32_derived => |r| cb.boundaryWeight(&.{ .source = .derived, .derived = r.key, .shape = r.shape }),
            .load_matrix => |r| cb.boundaryWeight(&.{ .source = .matrix, .name = r.name, .rows = r.rows, .columns = r.columns, .precision = r.precision }),
            .linear => |r| cb.boundaryLinear(&.{ .input = r.input, .weight = r.weight, .bias = r.bias, .rows = r.rows, .in_dim = r.in_dim, .out_dim = r.out_dim }),
            .linear_reduced => |r| cb.boundaryLinear(&.{ .input = r.input, .weight = r.weight, .bias = r.bias, .rows = r.rows, .in_dim = r.in_dim, .out_dim = r.out_dim, .precision = r.precision }),
            .embedding_reduced => |r| cb.boundaryEmbedding(&.{ .weight = r.weight, .ids = r.ids, .vocabulary = r.vocabulary, .width = r.width, .precision = r.precision }),
            .kernel => |k| if (k.kind == .deberta_attention) cb.relativeBoundaryAttention(&.{
                .query = k.inputs[0].?,
                .key = k.inputs[1].?,
                .value = k.inputs[2].?,
                .relative_query = k.inputs[3].?,
                .relative_key = k.inputs[4].?,
                .relative_ids = k.inputs[5].?,
                .mask = k.inputs[6].?,
                .batch = k.dims[0],
                .sequence = k.dims[1],
                .heads = k.dims[2],
                .head_dim = k.dims[3],
                .relative_rows = k.dims[4],
            }) else blk: {
                const layout = try k.layout();
                var used: usize = 0;
                for (layout.input_elements, 0..) |elements, i| {
                    if (elements != 0) used = i + 1;
                }
                break :blk cb.boundaryKernel(&.{ .kind = k.kind, .inputs = k.inputs[0..used], .dims = k.dims, .scalars = k.scalars });
            },
            .publish_f32_derived => error.GlinerBoundaryPreparationRequiresSynchronousExecution,
        };
    }

    /// `tensor` is this context's and holds `elements` F32 values.
    pub fn expectOwned(self: *const Context, tensor: CT, elements: usize) !void {
        const nbytes = try bytes(elements);
        for (self.entries.items) |entry| if (entry.tensor == tensor) {
            if (entry.bytes != nbytes) return error.InvalidInputShape;
            return;
        };
        return error.InvalidInputShape;
    }

    pub fn drop(self: *Context, tensor: CT) void {
        if (self.takeStaged(tensor)) |copy| self.cb.free(copy);
        for (self.entries.items, 0..) |entry, i| if (entry.tensor == tensor) {
            self.current_bytes -= entry.bytes;
            _ = self.entries.swapRemove(i);
            self.cb.free(tensor);
            return;
        };
        unreachable;
    }

    pub fn kernel(self: *Context, kind: device.Kind, dimensions: []const usize, inputs: []const CT, scalar: f32) !CT {
        if (dimensions.len > 8 or inputs.len > device.max_inputs) return error.InvalidInputShape;
        var request = device.Kernel{ .kind = kind };
        for (dimensions, 0..) |n, i| request.dims[i] = try dim(n);
        for (inputs, 0..) |tensor, i| request.inputs[i] = tensor;
        request.scalars[0] = scalar;
        const layout = try request.layout();
        return self.execute(.{ .kernel = request }, layout.output_elements);
    }

    pub fn uploadIntegers(self: *Context, values: []const i32) !CT {
        const output = try self.execute(.{ .upload_i32 = .{ .values = values, .shape = &.{@intCast(values.len)} } }, values.len);
        self.stats.metadata_upload_bytes += try bytes(values.len);
        return output;
    }

    pub fn uploadMask(self: *Context, values: []const bool) !CT {
        const ints = try self.allocator.alloc(i32, values.len);
        defer self.allocator.free(ints);
        for (values, ints) |v, *target| target.* = @intFromBool(v);
        return self.uploadIntegers(ints);
    }

    pub fn weight(self: *Context, name: []const u8, shape: []const i64) !CT {
        if (self.weights.get(name)) |tensor| return tensor;
        try self.check();
        var elements: usize = 1;
        for (shape) |n| {
            if (n <= 0) return error.InvalidGlinerBoundaryWeightShape;
            elements = try std.math.mul(usize, elements, @intCast(n));
        }
        const tensor = if (self.resident_weights)
            // Its physical payload is covered by the model's retained lease.
            // Only the fresh request wrapper belongs to the request heap.
            try self.executeStorage(.{ .load_f32_weight = .{ .name = name, .shape = shape } }, 0)
        else if (self.planned)
            // A checkpoint weight copied to its own F32 device tensor, as
            // `resident_f32` over the session's weight below.
            try self.execute(.{ .load_f32_weight = .{ .name = name, .shape = shape } }, elements)
        else blk: {
            const original = try self.cb.acquireWeight(name);
            defer self.cb.free(original);
            const actual = try self.cb.tensorShape(original, self.allocator);
            defer self.allocator.free(actual);
            if (!std.mem.eql(i64, actual, shape)) return error.InvalidGlinerBoundaryWeightShape;
            break :blk try self.execute(.{ .resident_f32 = .{ .input = original, .allow_host_weight = true } }, elements);
        };
        errdefer self.drop(tensor);
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        try self.weights.put(self.allocator, key, tensor);
        self.stats.charged_weight_bytes += try bytes(elements);
        return tensor;
    }

    pub fn derived(self: *Context, key: device.DerivedKey, shape: []const i64) !CT {
        if (!self.resident_weights) return error.InvalidBoundaryDeviceState;
        var elements: usize = 1;
        for (shape) |n| {
            if (n <= 0) return error.InvalidGlinerBoundaryWeightShape;
            elements = try std.math.mul(usize, elements, @intCast(n));
        }
        _ = try bytes(elements);
        return self.executeStorage(.{ .load_f32_derived = .{ .key = key, .shape = shape } }, 0);
    }

    pub fn publishDerived(self: *Context, key: device.DerivedKey, shape: []const i64, input: CT) !void {
        // Preparation publishes only synchronously completed physical tensors.
        try self.finishSegment();
        const retained = try self.cb.glinerBoundaryDevice(&.{ .publish_f32_derived = .{ .key = key, .shape = shape, .input = input } });
        self.cb.free(retained);
    }

    pub fn linear(self: *Context, input: CT, rows: usize, in_dim: usize, out_dim: usize, prefix: []const u8) !CT {
        var name: [256]u8 = undefined;
        const reduced = self.encoder_precision != .f32 and (std.mem.startsWith(u8, prefix, "encoder.layer.") or (self.experimental_bf16_heads and (std.mem.startsWith(u8, prefix, "boundary_head.") or std.mem.startsWith(u8, prefix, "classifier."))));
        const weight_name = try std.fmt.bufPrint(&name, "{s}.weight", .{prefix});
        const w = if (reduced) try self.encoderMatrix(weight_name, out_dim, in_dim, true) else try self.weight(weight_name, &.{ @intCast(out_dim), @intCast(in_dim) });
        const b = try self.weight(try std.fmt.bufPrint(&name, "{s}.bias", .{prefix}), &.{@intCast(out_dim)});
        const elements = try count(&.{ rows, out_dim });
        // The strict linear owns one GEMM product while adding its bias.
        try self.reserve(try std.math.mul(usize, try bytes(elements), 2));
        if (reduced) return self.execute(.{ .linear_reduced = .{ .input = input, .weight = w, .bias = b, .rows = rows, .in_dim = in_dim, .out_dim = out_dim, .precision = self.encoder_precision } }, elements);
        return self.execute(.{ .linear = .{ .input = input, .weight = w, .bias = b, .rows = rows, .in_dim = in_dim, .out_dim = out_dim } }, elements);
    }

    /// One strict FP32 packed projection for an optimized resident DeBERTa
    /// layer. Unsupported backends and every reference/reduced route decline
    /// before allocating or dispatching so the caller can use three linears.
    /// Explicit CUDA experiment: model weights are BF16 and returned attention
    /// operands retain that storage through the paired BF16 attention callback.
    pub fn bf16AttentionProjections(self: *Context, input: CT, rows: usize, hidden: usize, layer: usize, batch: usize, sequence: usize, projections: usize, relative_policy: ?compute.DebertaBf16RelativePolicy) !?compute.DebertaBf16ProjectionsResult {
        if (self.planned or self.encoder_precision != .bf16 or self.cb.kind() != .cuda or self.cb.vtable.debertaBf16Projections == null) return null;
        var weights: [3]CT = undefined;
        var biases: [3]CT = undefined;
        const names = [_][]const u8{ "query_proj", "key_proj", "value_proj" };
        var name: [192]u8 = undefined;
        for (0..projections) |i| {
            weights[i] = try self.encoderMatrix(try std.fmt.bufPrint(&name, "encoder.layer.{d}.attention.self.{s}.weight", .{ layer, names[i] }), hidden, hidden, true);
            biases[i] = try self.weight(try std.fmt.bufPrint(&name, "encoder.layer.{d}.attention.self.{s}.bias", .{ layer, names[i] }), &.{@intCast(hidden)});
        }
        if (projections == 2) {
            weights[2] = weights[0];
            biases[2] = biases[0];
        }
        const per_output = try std.math.mul(usize, try count(&.{ rows, hidden }), 2);
        const output_bytes = try std.math.mul(usize, per_output, projections);
        // Include the shared conversion and temporary BF16 bias vectors.
        try self.reserve(try std.math.add(usize, output_bytes, try std.math.add(usize, per_output, projections * hidden * 2)));
        try self.entries.ensureUnusedCapacity(self.allocator, projections);
        const result = try self.cb.debertaBf16Projections(&.{ .input = input, .relative_policy = relative_policy, .weights = weights, .biases = biases, .count = projections, .rows = rows, .hidden = hidden, .batch = batch, .sequence = sequence }) orelse return null;
        errdefer for (result) |value| if (value) |tensor| self.cb.free(tensor);
        try self.check();
        for (result[0..projections]) |value| self.entries.appendAssumeCapacity(.{ .tensor = value.?, .bytes = per_output });
        self.current_bytes += output_bytes;
        self.stats.device_dispatches += 1 + 2 * projections;
        return result;
    }

    pub fn linearQkv(self: *Context, input: CT, rows: usize, hidden: usize, layer: usize) !?device.PackedQkvResult {
        if (self.qkv_composite) return try self.qkvComposite(input, rows, hidden, layer);
        if (!self.packed_qkv_enabled or !self.resident_weights or self.encoder_precision != .f32 or self.cb.kind() != .metal or
            (!self.planned and self.cb.vtable.regions.relative_boundary.packedQkv == null)) return null;
        if (layer > std.math.maxInt(u32)) return error.InvalidBoundaryDeviceShape;
        var names: [3][192]u8 = undefined;
        const projections = [_][]const u8{ "query_proj", "key_proj", "value_proj" };
        var biases: [3]CT = undefined;
        for (projections, 0..) |projection, index| {
            biases[index] = try self.weight(
                try std.fmt.bufPrint(&names[index], "encoder.layer.{d}.attention.self.{s}.bias", .{ layer, projection }),
                &.{@intCast(hidden)},
            );
        }
        const packed_weight = try self.derived(.{ .packed_qkv_weight = @intCast(layer) }, &.{ @intCast(try std.math.mul(usize, 3, hidden)), @intCast(hidden) });
        const elements = try count(&.{ rows, hidden });
        const output_bytes = try bytes(elements);
        const total_output_bytes = try std.math.mul(usize, output_bytes, 3);
        // Packed product and three final outputs coexist; the product itself
        // belongs to the separately admitted model workspace.
        try self.reserve(try std.math.mul(usize, total_output_bytes, 2));
        try self.entries.ensureUnusedCapacity(self.allocator, 3);
        try self.ensureSegmentForDispatches(3);
        const dispatch_started_ns = self.traceNow();
        const result = if (self.planned) try self.cb.boundaryPackedQkv(&.{
            .input = input,
            .packed_weight = packed_weight,
            .query_bias = biases[0],
            .key_bias = biases[1],
            .value_bias = biases[2],
            .rows = rows,
            .hidden = hidden,
        }) else try self.cb.glinerBoundaryPackedQkv(&.{
            .input = input,
            .packed_weight = packed_weight,
            .biases = biases,
            .rows = rows,
            .hidden = hidden,
        });
        if (dispatch_started_ns != 0) self.stats.dispatch_host_nanos +|= platform.time.monotonicNs() -| dispatch_started_ns;
        errdefer {
            self.cb.free(result.query);
            self.cb.free(result.key);
            self.cb.free(result.value);
        }
        try self.check();
        self.entries.appendAssumeCapacity(.{ .tensor = result.query, .bytes = output_bytes });
        self.entries.appendAssumeCapacity(.{ .tensor = result.key, .bytes = output_bytes });
        self.entries.appendAssumeCapacity(.{ .tensor = result.value, .bytes = output_bytes });
        self.current_bytes += total_output_bytes;
        // Preserve the logical operation budget and diagnostics of three
        // independent projections even though Metal encodes one GEMM.
        self.stats.device_dispatches += 3;
        return result;
    }

    /// The three projections of one layer as one planned entry. The same
    /// linears as three `linear` calls, so the same values.
    fn qkvComposite(self: *Context, input: CT, rows: usize, hidden: usize, layer: usize) !device.PackedQkvResult {
        if (layer > std.math.maxInt(u32)) return error.InvalidBoundaryDeviceShape;
        var names: [6][192]u8 = undefined;
        const projections = [_][]const u8{ "query_proj", "key_proj", "value_proj" };
        var weights: [3]CT = undefined;
        var biases: [3]CT = undefined;
        for (projections, 0..) |projection, index| {
            weights[index] = try self.weight(try std.fmt.bufPrint(&names[2 * index], "encoder.layer.{d}.attention.self.{s}.weight", .{ layer, projection }), &.{ @intCast(hidden), @intCast(hidden) });
            biases[index] = try self.weight(try std.fmt.bufPrint(&names[2 * index + 1], "encoder.layer.{d}.attention.self.{s}.bias", .{ layer, projection }), &.{@intCast(hidden)});
        }
        const output_bytes = try bytes(try count(&.{ rows, hidden }));
        const total_output_bytes = try std.math.mul(usize, output_bytes, 3);
        // Each strict linear owns one product while it adds its bias.
        try self.reserve(try std.math.add(usize, total_output_bytes, output_bytes));
        try self.entries.ensureUnusedCapacity(self.allocator, 3);
        const result = try self.cb.boundaryQkv(&.{
            .input = input,
            .query_weight = weights[0],
            .query_bias = biases[0],
            .key_weight = weights[1],
            .key_bias = biases[1],
            .value_weight = weights[2],
            .value_bias = biases[2],
            .rows = rows,
            .hidden = hidden,
        });
        errdefer {
            self.cb.free(result.query);
            self.cb.free(result.key);
            self.cb.free(result.value);
        }
        try self.check();
        self.entries.appendAssumeCapacity(.{ .tensor = result.query, .bytes = output_bytes });
        self.entries.appendAssumeCapacity(.{ .tensor = result.key, .bytes = output_bytes });
        self.entries.appendAssumeCapacity(.{ .tensor = result.value, .bytes = output_bytes });
        self.current_bytes += total_output_bytes;
        self.stats.device_dispatches += 3;
        return result;
    }

    /// Optional strict FP32 Metal FFN. Its two GEMM products remain in the
    /// admitted encoder arena and only the normalized hidden state escapes.
    pub fn fusedFfn(self: *Context, input: CT, residual: CT, rows: usize, hidden: usize, intermediate: usize, layer: usize, eps: f32) !?CT {
        const bf16_cuda = !self.planned and self.encoder_precision == .bf16 and self.cb.kind() == .cuda and @import("../../ops/cuda/families/gliner/gliner25_bf16_ffn.zig").plan(rows, hidden, intermediate) != null;
        if ((!bf16_cuda and (!self.fused_ffn_enabled or self.encoder_precision != .f32 or
            (!self.planned and (!self.resident_weights or self.cb.kind() != .metal)))) or
            !(if (self.planned) self.cb.boundaryFusedFfnAvailable() else self.cb.glinerBoundaryFusedFfnAvailable())) return null;
        if (layer > std.math.maxInt(u32) or !std.math.isFinite(eps) or eps <= 0) return error.InvalidBoundaryDeviceShape;
        var names: [6][192]u8 = undefined;
        const first_name = try std.fmt.bufPrint(&names[0], "encoder.layer.{d}.intermediate.dense.weight", .{layer});
        const first_weight = if (bf16_cuda) try self.encoderMatrix(first_name, intermediate, hidden, true) else try self.weight(first_name, &.{ @intCast(intermediate), @intCast(hidden) });
        const first_bias = try self.weight(try std.fmt.bufPrint(&names[1], "encoder.layer.{d}.intermediate.dense.bias", .{layer}), &.{@intCast(intermediate)});
        const second_name = try std.fmt.bufPrint(&names[2], "encoder.layer.{d}.output.dense.weight", .{layer});
        const second_weight = if (bf16_cuda) try self.encoderMatrix(second_name, hidden, intermediate, true) else try self.weight(second_name, &.{ @intCast(hidden), @intCast(intermediate) });
        const second_bias = try self.weight(try std.fmt.bufPrint(&names[3], "encoder.layer.{d}.output.dense.bias", .{layer}), &.{@intCast(hidden)});
        const norm_weight = try self.weight(try std.fmt.bufPrint(&names[4], "encoder.layer.{d}.output.LayerNorm.weight", .{layer}), &.{@intCast(hidden)});
        const norm_bias = try self.weight(try std.fmt.bufPrint(&names[5], "encoder.layer.{d}.output.LayerNorm.bias", .{layer}), &.{@intCast(hidden)});
        const intermediate_elements = try count(&.{ rows, intermediate });
        const hidden_elements = try count(&.{ rows, hidden });
        const output_bytes = try bytes(hidden_elements);
        const products_bytes = if (bf16_cuda) blk: {
            // Full-BF16 qualification may retain an F32 first dot when the
            // immutable bias cache is denied. Cover that wider fallback too;
            // both projections and activation staging share the same bank.
            const worst = @import("../../ops/cuda/families/gliner/gliner25_bf16_ffn.zig").planWithFloatDot(rows, hidden, intermediate, true).?;
            break :blk worst.temporary_bytes;
        } else try bytes(try std.math.add(usize, intermediate_elements, hidden_elements));
        // Both arena products coexist until the epilogue, alongside one final
        // owned output. The arena itself is admitted separately by the model.
        try self.reserve(try std.math.add(usize, products_bytes, output_bytes));
        try self.entries.ensureUnusedCapacity(self.allocator, 1);
        try self.ensureSegmentForDispatches(5);
        const dispatch_started_ns = self.traceNow();
        const ffn_request = device.FusedFfnRequest{
            .input = input,
            .residual = residual,
            .first_weight = first_weight,
            .first_bias = first_bias,
            .second_weight = second_weight,
            .second_bias = second_bias,
            .norm_weight = norm_weight,
            .norm_bias = norm_bias,
            .rows = rows,
            .hidden = hidden,
            .intermediate = intermediate,
            .eps = eps,
        };
        const output = if (self.planned) try self.cb.boundaryFusedFfn(&ffn_request) else try self.cb.glinerBoundaryFusedFfn(&ffn_request);
        if (dispatch_started_ns != 0) self.stats.dispatch_host_nanos +|= platform.time.monotonicNs() -| dispatch_started_ns;
        errdefer self.cb.free(output);
        try self.check();
        self.entries.appendAssumeCapacity(.{ .tensor = output, .bytes = output_bytes });
        self.current_bytes += output_bytes;
        self.stats.device_dispatches += 5;
        return output;
    }

    fn encoderMatrix(self: *Context, name: []const u8, rows: usize, columns: usize, linear_slot: bool) !CT {
        if (self.weights.get(name)) |tensor| return tensor;
        if (self.encoder_precision == .f32) return error.InvalidBoundaryDeviceState;
        const raw_bytes = try self.encoder_precision.byteLen(rows, columns);
        // Prepared linear slots own an FP32 zero bias as well as the exact
        // native weight bytes. The actual checkpoint bias is charged by weight().
        const charged_bytes = try std.math.add(usize, raw_bytes, if (linear_slot) try bytes(rows) else 0);
        const tensor = try self.executeStorage(.{ .load_matrix = .{ .name = name, .rows = rows, .columns = columns, .precision = self.encoder_precision } }, charged_bytes);
        errdefer self.drop(tensor);
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        try self.weights.put(self.allocator, key, tensor);
        self.stats.charged_weight_bytes += charged_bytes;
        return tensor;
    }

    pub fn embedding(self: *Context, ids: []const i64, vocabulary: usize, width: usize) !CT {
        if (self.encoder_precision == .f32) return error.InvalidBoundaryDeviceState;
        const weight_tensor = try self.encoderMatrix("embeddings.word_embeddings.weight", vocabulary, width, false);
        const output = try self.execute(.{ .embedding_reduced = .{ .weight = weight_tensor, .ids = ids, .vocabulary = vocabulary, .width = width, .precision = self.encoder_precision } }, try count(&.{ ids.len, width }));
        self.stats.metadata_upload_bytes += try bytes(ids.len);
        return output;
    }

    pub fn norm(self: *Context, input: CT, rows: usize, width: usize, prefix: []const u8) !CT {
        return self.normEps(input, rows, width, prefix, 1e-5);
    }

    pub fn normEps(self: *Context, input: CT, rows: usize, width: usize, prefix: []const u8, eps: f32) !CT {
        var name: [256]u8 = undefined;
        const w = try self.weight(try std.fmt.bufPrint(&name, "{s}.weight", .{prefix}), &.{@intCast(width)});
        const b = try self.weight(try std.fmt.bufPrint(&name, "{s}.bias", .{prefix}), &.{@intCast(width)});
        return self.kernel(.norm, &.{ rows, width }, &.{ input, w, b }, eps);
    }

    pub fn addNormEps(self: *Context, input: CT, residual: CT, rows: usize, width: usize, prefix: []const u8, eps: f32) !CT {
        if ((self.resident_weights and self.encoder_precision == .f32 and self.cb.kind() == .metal and
            !platform.env.getenvBool("ANTFLY_METAL_DISABLE_GLINER_ADD_NORM")) or
            (self.encoder_precision == .bf16 and self.cb.kind() == .cuda))
        {
            var name: [256]u8 = undefined;
            const w = try self.weight(try std.fmt.bufPrint(&name, "{s}.weight", .{prefix}), &.{@intCast(width)});
            const b = try self.weight(try std.fmt.bufPrint(&name, "{s}.bias", .{prefix}), &.{@intCast(width)});
            return self.kernel(.add_norm_centered, &.{ rows, width, 0 }, &.{ input, residual, w, b }, eps);
        }
        const sum = try self.kernel(.add, &.{rows * width}, &.{ input, residual }, 0);
        defer self.drop(sum);
        return self.normEps(sum, rows, width, prefix, eps);
    }

    fn validateDownload(self: *Context, tensor: CT, elements: usize, proposal: bool) !usize {
        try self.check();
        const nbytes = try bytes(elements);
        var owned = false;
        for (self.entries.items) |entry| if (entry.tensor == tensor) {
            if (entry.bytes != nbytes) return error.InvalidBoundaryDeviceShape;
            owned = true;
            break;
        };
        if (!owned) return error.InvalidBoundaryDeviceState;
        const current = if (proposal) self.stats.proposal_download_bytes else self.stats.result_download_bytes;
        const limit = if (proposal) self.limits.max_proposal_download_bytes else self.limits.max_result_download_bytes;
        if (try std.math.add(usize, current, nbytes) > limit) return error.ResourceLimitExceeded;
        return nbytes;
    }

    /// `tensors` are downloaded next, in any order: copy them to mapped
    /// storage in the open segment so its one wait serves them all.
    pub fn stageDownloads(self: *Context, tensors: []const ?CT) void {
        if (self.planned) return self.stagePlanned(tensors);
        if (!self.stage_downloads or self.scope_generation == null) return;
        var staged: [4]CT = undefined;
        var n: usize = 0;
        for (tensors) |maybe| if (maybe) |tensor| {
            if (n == staged.len) break;
            staged[n] = tensor;
            n += 1;
        };
        if (n != 0) self.cb.glinerBoundaryStageDownloads(staged[0..n]);
    }

    /// Planned staging: each copy is one more node of the pending segment.
    /// A copy that cannot be made leaves its tensor to an ordinary readback.
    fn stagePlanned(self: *Context, tensors: []const ?CT) void {
        if (!self.stage_downloads) return;
        self.dropStaged();
        var slot: usize = 0;
        for (tensors) |maybe| if (maybe) |tensor| {
            if (slot == self.staged.len) break;
            const copy = (self.cb.stageReadback(tensor) catch null) orelse continue;
            self.staged[slot] = .{ .source = tensor, .copy = copy };
            slot += 1;
        };
    }

    fn dropStaged(self: *Context) void {
        for (&self.staged) |*entry| if (entry.*) |value| {
            self.cb.free(value.copy);
            entry.* = null;
        };
    }

    fn takeStaged(self: *Context, tensor: CT) ?CT {
        for (&self.staged) |*entry| if (entry.*) |value| if (value.source == tensor) {
            entry.* = null;
            return value.copy;
        };
        return null;
    }

    pub fn downloadInto(self: *Context, tensor: CT, output: []f32, proposal: bool) !void {
        const download_started_ns = self.traceNow();
        try self.finishSegment();
        const nbytes = try self.validateDownload(tensor, output.len, proposal);
        const transfer_started_ns = self.traceNow();
        if (self.planned) {
            const staged = self.takeStaged(tensor);
            defer if (staged) |copy| self.cb.free(copy);
            const values = try self.cb.toFloat32(staged orelse tensor, self.allocator);
            defer self.allocator.free(values);
            if (values.len != output.len) return error.InvalidBoundaryDeviceShape;
            @memcpy(output, values);
        } else try self.cb.glinerBoundaryDownload(tensor, output);
        if (transfer_started_ns != 0) self.stats.download_transfer_nanos +|= platform.time.monotonicNs() -| transfer_started_ns;
        if (proposal) {
            self.stats.proposal_download_bytes += nbytes;
            self.stats.proposal_download_calls += 1;
        } else {
            self.stats.result_download_bytes += nbytes;
            self.stats.result_download_calls += 1;
        }
        for (output) |v| if (!std.math.isFinite(v)) return error.NonFiniteBoundaryScore;
        try self.check();
        if (download_started_ns != 0) self.stats.download_host_nanos +|= platform.time.monotonicNs() -| download_started_ns;
    }

    pub fn downloadTo(self: *Context, allocator: std.mem.Allocator, tensor: CT, elements: usize, proposal: bool) ![]f32 {
        _ = try self.validateDownload(tensor, elements, proposal);
        const output = try allocator.alloc(f32, elements);
        errdefer allocator.free(output);
        try self.downloadInto(tensor, output, proposal);
        return output;
    }

    pub fn download(self: *Context, tensor: CT, elements: usize, proposal: bool) ![]f32 {
        return self.downloadTo(self.allocator, tensor, elements, proposal);
    }
};

test "gliner boundary packed QKV fences before crossing the logical dispatch limit" {
    try std.testing.expect(Context.segmentCanFitDispatches(Context.max_segment_dispatches, 61, 3));
    try std.testing.expect(!Context.segmentCanFitDispatches(Context.max_segment_dispatches, 62, 3));
    try std.testing.expect(Context.segmentCanFitDispatches(Context.max_segment_dispatches, 59, 5));
    try std.testing.expect(!Context.segmentCanFitDispatches(Context.max_segment_dispatches, 60, 5));
    try std.testing.expect(Context.segmentCanFitDispatches(Context.max_segment_dispatches, 63, 1));
    try std.testing.expect(!Context.segmentCanFitDispatches(Context.max_segment_dispatches, 64, 1));
    try std.testing.expect(!Context.segmentCanFitDispatches(Context.max_segment_dispatches, 0, 0));
    try std.testing.expect(!Context.segmentCanFitDispatches(Context.max_segment_dispatches, 0, 65));
    try std.testing.expect(Context.segmentCanFitDispatches(Context.streamed_segment_dispatches, 1019, 5));
    try std.testing.expect(!Context.segmentCanFitDispatches(Context.streamed_segment_dispatches, 1020, 5));
}
