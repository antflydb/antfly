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
    /// Fused FFN entries run (`fusedFfn`).
    fused_ffn_calls: u64 = 0,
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
    /// Readbacks staged in the segment that produced them
    /// (`ComputeBackend.stageReadback`), by source tensor.
    staged: [4]?struct { source: CT, copy: CT } = @splat(null),
    packed_qkv_enabled: bool = false,
    /// Without a packed resident matrix: the three projections as one
    /// `boundaryQkv` entry (CUDA).
    qkv_composite: bool = false,
    fused_ffn_enabled: bool = false,
    stage_downloads: bool = false,
    trace: Trace = .{},

    pub fn create(allocator: std.mem.Allocator, cb: *const compute.ComputeBackend, limits: Limits, control: ?Control) !*Context {
        return createAfter(allocator, cb, limits, control, null);
    }

    /// `create` for a context that follows `donor` in one request; the two
    /// share the plan's segments.
    pub fn createAfter(allocator: std.mem.Allocator, cb: *const compute.ComputeBackend, limits: Limits, control: ?Control, donor: ?*Context) !*Context {
        _ = donor;
        const self = try allocator.create(Context);
        self.* = .{ .allocator = allocator, .cb = cb.*, .limits = limits, .control = control };
        return self;
    }

    /// Whether `cb` can run the boundary forward: its boundary entries,
    /// called directly or through a plan.
    pub fn supportedBackend(cb: *const compute.ComputeBackend) bool {
        return (cb.kind() == .metal or cb.kind() == .cuda) and cb.hasBoundaryOps();
    }

    pub fn destroy(self: *Context) void {
        self.dropStaged();
        for (self.entries.items) |entry| self.cb.free(entry.tensor);
        self.entries.deinit(self.allocator);
        var it = self.weights.keyIterator();
        while (it.next()) |key| self.allocator.free(key.*);
        self.weights.deinit(self.allocator);
        if (self.trace.enabled) {
            std.debug.print(
                "gliner_boundary_profile role={s} embedding_host_ms={d:.3} encoder_layers_host_ms={d:.3} routing_host_ms={d:.3} dispatch_host_ms={d:.3} download_host_ms={d:.3} download_transfer_ms={d:.3} dispatches={d} downloads={d}\n",
                .{
                    @tagName(self.trace.role),
                    @as(f64, @floatFromInt(self.stats.embedding_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.encoder_layers_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.routing_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.dispatch_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.download_host_nanos)) / 1.0e6,
                    @as(f64, @floatFromInt(self.stats.download_transfer_nanos)) / 1.0e6,
                    self.stats.device_dispatches,
                    self.stats.proposal_download_calls + self.stats.result_download_calls,
                },
            );
        }
        self.allocator.destroy(self);
    }

    pub fn check(self: *const Context) !void {
        try self.cb.checkExecutionControl();
        if (self.control) |control| try control.check();
    }

    pub fn configure(self: *Context, policy: ExecutionPolicy) void {
        self.resident_weights = policy == .optimized_v2;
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
        if (platform.env.getenvBool("ANTFLY_METAL_TRACE_GLINER_STAGES")) self.trace.enabled = true;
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

    /// Per-layer stage attribution belonged to the request scope's fences;
    /// a plan's segments are its own. Kept as a no-op for its call sites.
    pub fn traceLayerStage(
        self: *Context,
        layer: usize,
        comptime stage: enum { qkv, attention, output, ffn },
        started_ns: u64,
        started_dispatches: usize,
    ) !void {
        _ = self;
        _ = layer;
        _ = stage;
        _ = started_ns;
        _ = started_dispatches;
    }

    /// Where the forward needs its results so far: the plan ends a segment
    /// at the readback itself, so this only checks the request's control.
    pub fn finishSegment(self: *Context) !void {
        try self.check();
    }

    pub fn segmentBoundary(self: *Context) !void {
        try self.check();
    }

    pub fn adoptSegment(self: *Context, donor: *Context) !void {
        _ = self;
        _ = donor;
    }

    pub fn reserve(self: *Context, additional: usize) !void {
        const peak = try std.math.add(usize, self.current_bytes, additional);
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
        const dispatch_started_ns = self.traceNow();
        const output = try self.call(request);
        if (dispatch_started_ns != 0) self.stats.dispatch_host_nanos +|= platform.time.monotonicNs() -| dispatch_started_ns;
        errdefer self.cb.free(output);
        try self.check();
        try self.entries.append(self.allocator, .{ .tensor = output, .bytes = allocation_bytes });
        self.current_bytes += allocation_bytes;
        self.stats.device_dispatches += 1;
        return output;
    }

    /// One request as its `ComputeBackend` entry.
    fn call(self: *Context, request: device.Request) !CT {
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
        else
            // A checkpoint weight copied to its own F32 device tensor
            // (`resident_f32` over the session's weight).
            try self.execute(.{ .load_f32_weight = .{ .name = name, .shape = shape } }, elements);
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
        try self.check();
        try self.cb.boundaryPublishDerived(&.{ .key = key, .shape = shape, .input = input });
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
        _ = .{ self, input, rows, hidden, layer, batch, sequence, projections, relative_policy };
        return null;
    }

    pub fn linearQkv(self: *Context, input: CT, rows: usize, hidden: usize, layer: usize) !?device.PackedQkvResult {
        if (self.qkv_composite) return try self.qkvComposite(input, rows, hidden, layer);
        if (!self.packed_qkv_enabled or !self.resident_weights or self.encoder_precision != .f32 or self.cb.kind() != .metal or
            self.cb.vtable.boundaryPackedQkv == null) return null;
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
        const dispatch_started_ns = self.traceNow();
        const result = try self.cb.boundaryPackedQkv(&.{
            .input = input,
            .packed_weight = packed_weight,
            .query_bias = biases[0],
            .key_bias = biases[1],
            .value_bias = biases[2],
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

    /// The strict FP32 FFN with its residual norm as one entry
    /// (`boundaryFusedFfn`), where the backend has it.
    pub fn fusedFfn(self: *Context, input: CT, residual: CT, rows: usize, hidden: usize, intermediate: usize, layer: usize, eps: f32) !?CT {
        if (!self.fused_ffn_enabled or self.encoder_precision != .f32 or !self.cb.boundaryFusedFfnAvailable()) return null;
        if (layer > std.math.maxInt(u32) or !std.math.isFinite(eps) or eps <= 0) return error.InvalidBoundaryDeviceShape;
        var names: [6][192]u8 = undefined;
        const first_weight = try self.weight(try std.fmt.bufPrint(&names[0], "encoder.layer.{d}.intermediate.dense.weight", .{layer}), &.{ @intCast(intermediate), @intCast(hidden) });
        const first_bias = try self.weight(try std.fmt.bufPrint(&names[1], "encoder.layer.{d}.intermediate.dense.bias", .{layer}), &.{@intCast(intermediate)});
        const second_weight = try self.weight(try std.fmt.bufPrint(&names[2], "encoder.layer.{d}.output.dense.weight", .{layer}), &.{ @intCast(hidden), @intCast(intermediate) });
        const second_bias = try self.weight(try std.fmt.bufPrint(&names[3], "encoder.layer.{d}.output.dense.bias", .{layer}), &.{@intCast(hidden)});
        const norm_weight = try self.weight(try std.fmt.bufPrint(&names[4], "encoder.layer.{d}.output.LayerNorm.weight", .{layer}), &.{@intCast(hidden)});
        const norm_bias = try self.weight(try std.fmt.bufPrint(&names[5], "encoder.layer.{d}.output.LayerNorm.bias", .{layer}), &.{@intCast(hidden)});
        const intermediate_elements = try count(&.{ rows, intermediate });
        const hidden_elements = try count(&.{ rows, hidden });
        const output_bytes = try bytes(hidden_elements);
        const products_bytes = try bytes(try std.math.add(usize, intermediate_elements, hidden_elements));
        // Both arena products coexist until the epilogue, alongside one final
        // owned output. The arena itself is admitted separately by the model.
        try self.reserve(try std.math.add(usize, products_bytes, output_bytes));
        try self.entries.ensureUnusedCapacity(self.allocator, 1);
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
        const output = try self.cb.boundaryFusedFfn(&ffn_request);
        if (dispatch_started_ns != 0) self.stats.dispatch_host_nanos +|= platform.time.monotonicNs() -| dispatch_started_ns;
        errdefer self.cb.free(output);
        try self.check();
        self.entries.appendAssumeCapacity(.{ .tensor = output, .bytes = output_bytes });
        self.current_bytes += output_bytes;
        self.stats.device_dispatches += 5;
        self.stats.fused_ffn_calls += 1;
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
        return self.stagePlanned(tensors);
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
        {
            const staged = self.takeStaged(tensor);
            defer if (staged) |copy| self.cb.free(copy);
            const values = try self.cb.toFloat32(staged orelse tensor, self.allocator);
            defer self.allocator.free(values);
            if (values.len != output.len) return error.InvalidBoundaryDeviceShape;
            @memcpy(output, values);
        }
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
