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
const build_options = @import("build_options");
const ml = @import("ml");
const onnx_graph = @import("onnx_graph");
const c_file = @import("../util/c_file.zig");
const native_mod = if (build_options.enable_native) @import("../ops/native_compute.zig") else struct {};
const wasm_compute_mod = if (build_options.enable_wasm) @import("../ops/wasm_compute.zig") else struct {};
const gpu_store_mod = if (build_options.enable_metal) @import("../ops/gpu_hosted_store.zig") else struct {};
const metal_compute_mod = if (build_options.enable_metal) @import("../ops/metal_compute.zig") else struct {};
const graph_interpreter = @import("../graph/interpreter.zig");
const graph_partition = @import("../graph/partition.zig");
const metal_capabilities = @import("../graph/metal_capabilities.zig");
const graph_contracts = @import("../graph/backend_contracts.zig");
const operator_plan = @import("../graph/operator_plan.zig");
const session_mod = @import("session.zig");
const Session = session_mod.Session;
const ResidentInput = session_mod.ResidentInput;
const ResidentOutputs = session_mod.ResidentOutputs;
const Tensor = @import("tensor.zig").Tensor;
const TensorInfo = @import("tensor.zig").TensorInfo;
const DType = @import("tensor.zig").DType;
const BackendType = @import("backends.zig").BackendType;
const InferenceExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;
const ops_mod = @import("../ops/ops.zig");
const graph_runtime_mod = if (build_options.enable_wasm) WasmGraphRuntime else @import("../graph/runtime.zig");

const NativeCompute = if (build_options.enable_native) native_mod.NativeCompute else opaque {};
const WeightStore = if (build_options.enable_native) native_mod.WeightStore else opaque {};
const RuntimeInput = graph_interpreter.RuntimeInput;
const CachedAnalysis = graph_interpreter.CachedAnalysis;
const Graph = ml.graph.Graph;
const Shape = ml.graph.Shape;
const NodeId = ml.graph.NodeId;
const ConstFoldPass = ml.graph.passes.const_fold;
const FusePass = ml.graph.passes.fuse;
const CsePass = ml.graph.passes.cse;
const max_onnx_model_bytes = 2 * 1024 * 1024 * 1024;
const GpuWeightStore = if (build_options.enable_metal) gpu_store_mod.WeightStore else opaque {};
const MetalCompute = if (build_options.enable_metal) metal_compute_mod.MetalCompute else opaque {};
const WasmCompute = if (build_options.enable_wasm) wasm_compute_mod.WasmCompute else opaque {};
const clipclap_audio_input_frames: i64 = 1001;
const clipclap_text_batch: i64 = 1;
const clipclap_text_sequence_length: i64 = 77;

const WasmGraphRuntime = struct {
    pub const Strategy = enum {
        interpreter,
        partitioned,
        compiled_preferred,
        compiled_required,
    };

    pub fn strategyFromEnv() Strategy {
        return .interpreter;
    }

    pub const Runtime = struct {
        default_backend: *const ops_mod.ComputeBackend,

        pub fn init(
            _: std.mem.Allocator,
            _: *const Graph,
            compute_backend: *const ops_mod.ComputeBackend,
            requested_strategy: Strategy,
        ) !Runtime {
            if (requested_strategy != .interpreter) return error.UnsupportedCompiledGraphRuntime;
            return .{ .default_backend = compute_backend };
        }

        pub fn deinit(_: *Runtime) void {}

        pub fn execute(
            self: *Runtime,
            allocator: std.mem.Allocator,
            graph: *const Graph,
            options: graph_interpreter.ExecuteOptions,
        ) !Result {
            var result = try graph_interpreter.execute(allocator, graph, self.default_backend, options);
            errdefer result.deinit(self.default_backend);
            const outputs = result.outputs;
            result.outputs = &.{};
            return .{
                .outputs = outputs,
                .allocator = result.allocator,
            };
        }
    };

    pub const Result = struct {
        outputs: []ops_mod.CT,
        allocator: std.mem.Allocator,

        pub fn deinit(self: *Result, runtime: *const Runtime) void {
            for (self.outputs, 0..) |ct, idx| {
                if (containsCt(self.outputs[0..idx], ct)) continue;
                runtime.default_backend.free(ct);
            }
            self.allocator.free(self.outputs);
            self.outputs = &.{};
        }
    };

    fn containsCt(values: []const ops_mod.CT, value: ops_mod.CT) bool {
        for (values) |candidate| {
            if (candidate == value) return true;
        }
        return false;
    }
};

fn shouldSpecializeClipclapAudioInputTime(path: []const u8) bool {
    const base = std.fs.path.basename(path);
    return std.mem.eql(u8, base, "audio_model.onnx");
}

fn shouldSpecializeClipclapTextInputShape(path: []const u8) bool {
    const base = std.fs.path.basename(path);
    return std.mem.eql(u8, base, "text_model.onnx");
}

const BackendContext = union(enum) {
    native: struct {
        compute: *NativeCompute,
        weight_store: *WeightStore,
    },
    metal_hosted: struct {
        compute: *MetalCompute,
        weight_store: *GpuWeightStore,
    },
    wasm: struct {
        compute: *WasmCompute,
    },

    fn init(allocator: std.mem.Allocator, requested: BackendType, io: ?std.Io) !BackendContext {
        return switch (requested) {
            .native => blk: {
                if (comptime !build_options.enable_native) return error.NativeNotEnabled;
                const compute = try allocator.create(NativeCompute);
                errdefer allocator.destroy(compute);
                const weight_store = try allocator.create(WeightStore);
                errdefer allocator.destroy(weight_store);
                weight_store.* = .{
                    .allocator = allocator,
                    .resident_weights = .empty,
                    .lazy_weights = .empty,
                };
                compute.* = if (io) |runtime|
                    NativeCompute.initWithIo(allocator, weight_store, null, runtime)
                else
                    NativeCompute.init(allocator, weight_store, null);
                break :blk .{
                    .native = .{
                        .compute = compute,
                        .weight_store = weight_store,
                    },
                };
            },
            .wasm => blk: {
                if (comptime !build_options.enable_wasm) return error.WasmNotEnabled;
                const compute = try allocator.create(WasmCompute);
                errdefer allocator.destroy(compute);
                compute.* = wasm_compute_mod.WasmCompute.init(allocator);
                break :blk .{ .wasm = .{ .compute = compute } };
            },
            .metal => blk: {
                if (comptime !build_options.enable_metal) return error.MetalNotEnabled;
                const compute = try allocator.create(MetalCompute);
                errdefer allocator.destroy(compute);
                const weight_store = try allocator.create(GpuWeightStore);
                errdefer allocator.destroy(weight_store);
                weight_store.* = initGpuHostedWeightStore(allocator, .metal);
                errdefer deinitGpuHostedWeightStore(allocator, weight_store, .metal);
                metal_compute_mod.initPrefetchQueue(weight_store, allocator);
                compute.* = if (io) |runtime|
                    try metal_compute_mod.MetalCompute.initWithIo(allocator, weight_store, null, runtime)
                else
                    try metal_compute_mod.MetalCompute.init(allocator, weight_store, null);
                break :blk .{
                    .metal_hosted = .{
                        .compute = compute,
                        .weight_store = weight_store,
                    },
                };
            },
            else => error.UnsupportedOnnxGraphBackend,
        };
    }

    pub fn deinit(self: *BackendContext, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .native => |*ctx| {
                if (comptime build_options.enable_native) {
                    ctx.compute.computeBackend().deinit();
                    ctx.weight_store.deinitOwned();
                    allocator.destroy(ctx.weight_store);
                } else {
                    unreachable;
                }
            },
            .metal_hosted => |*ctx| {
                if (comptime build_options.enable_metal) {
                    ctx.compute.computeBackend().deinit();
                } else {
                    unreachable;
                }
                allocator.destroy(ctx.compute);
                deinitGpuHostedWeightStore(allocator, ctx.weight_store, .metal);
                allocator.destroy(ctx.weight_store);
            },
            .wasm => |*ctx| {
                if (comptime build_options.enable_wasm) {
                    var cb = ctx.compute.computeBackend();
                    cb.deinit();
                    allocator.destroy(ctx.compute);
                } else {
                    unreachable;
                }
            },
        }
    }

    fn computeBackend(self: *BackendContext) ops_mod.ComputeBackend {
        return switch (self.*) {
            .native => |*ctx| if (comptime build_options.enable_native)
                ctx.compute.computeBackend()
            else
                unreachable,
            .metal_hosted => |*ctx| if (comptime build_options.enable_metal)
                ctx.compute.computeBackend()
            else
                unreachable,
            .wasm => |*ctx| if (comptime build_options.enable_wasm)
                ctx.compute.computeBackend()
            else
                unreachable,
        };
    }

    fn backendType(self: *const BackendContext) BackendType {
        return switch (self.*) {
            .native => .native,
            .metal_hosted => .metal,
            .wasm => .wasm,
        };
    }

    fn importHostTensor(self: *BackendContext, allocator: std.mem.Allocator, tensor: *const Tensor) !ops_mod.CT {
        return switch (self.*) {
            .native => |*ctx| if (comptime build_options.enable_native)
                ctx.compute.importHostTensor(tensor)
            else
                unreachable,
            .metal_hosted => |*ctx| return importMetalTensor(allocator, ctx.compute, tensor),
            .wasm => |*ctx| {
                const cb = if (comptime build_options.enable_wasm)
                    ctx.compute.computeBackend()
                else
                    unreachable;
                return importTensorToBackend(allocator, &cb, tensor);
            },
        };
    }

    fn importStaticTensor(self: *BackendContext, allocator: std.mem.Allocator, tensor: Tensor) !ops_mod.CT {
        return switch (self.*) {
            .native => |*ctx| if (comptime build_options.enable_native)
                ctx.compute.importOwnedStaticTensor(tensor)
            else
                unreachable,
            .metal_hosted => |*ctx| {
                var owned_tensor = tensor;
                defer owned_tensor.deinit();
                return importMetalTensor(allocator, ctx.compute, &owned_tensor);
            },
            .wasm => |*ctx| {
                var owned_tensor = tensor;
                defer owned_tensor.deinit();
                const cb = if (comptime build_options.enable_wasm)
                    ctx.compute.computeBackend()
                else
                    unreachable;
                return importTensorToBackend(allocator, &cb, &owned_tensor);
            },
        };
    }

    fn importDenseStaticF32(
        self: *BackendContext,
        allocator: std.mem.Allocator,
        name: []const u8,
        dtype: DType,
        shape: []const i64,
        values: []f32,
    ) !ops_mod.CT {
        return switch (self.*) {
            .native => |*ctx| if (comptime build_options.enable_native) blk: {
                const owner = ctx.compute.allocator;
                if (owner.vtable == allocator.vtable and owner.ptr == allocator.ptr)
                    break :blk ctx.compute.importDenseTensor(name, dtype, shape, values);
                defer allocator.free(values);
                break :blk ctx.compute.importDenseTensor(name, dtype, shape, try owner.dupe(f32, values));
            } else unreachable,
            .metal_hosted => |*ctx| {
                defer allocator.free(values);
                const shape_i32 = try tensorShapeI32(allocator, shape);
                defer allocator.free(shape_i32);
                return if (comptime build_options.enable_metal)
                    ctx.compute.importResidentF32(values, shape_i32)
                else
                    unreachable;
            },
            .wasm => |*ctx| {
                defer allocator.free(values);
                const shape_i32 = try tensorShapeI32(allocator, shape);
                defer allocator.free(shape_i32);
                const cb = if (comptime build_options.enable_wasm)
                    ctx.compute.computeBackend()
                else
                    unreachable;
                return cb.fromFloat32Shape(values, shape_i32);
            },
        };
    }
};

pub const SharedBackendContext = struct {
    workspace: ?*@import("dense_workspace.zig").DenseWorkspace = null,
    allocator: std.mem.Allocator,
    ctx: BackendContext,
    ref_count: std.atomic.Value(usize) = std.atomic.Value(usize).init(1),

    pub fn init(allocator: std.mem.Allocator, requested: BackendType, io: ?std.Io) !*SharedBackendContext {
        const workspace = @import("dense_workspace.zig").DenseWorkspace.forBackend(allocator, requested == .native);
        errdefer if (workspace) |pool| pool.release();
        const effective = if (workspace) |pool| pool.allocator() else allocator;
        const shared = try allocator.create(SharedBackendContext);
        errdefer allocator.destroy(shared);
        shared.* = .{
            .allocator = allocator,
            .ctx = try BackendContext.init(effective, requested, io),
        };
        shared.workspace = workspace;
        return shared;
    }

    pub fn retain(self: *SharedBackendContext) *SharedBackendContext {
        _ = self.ref_count.fetchAdd(1, .monotonic);
        return self;
    }

    pub fn release(self: *SharedBackendContext) void {
        if (self.ref_count.fetchSub(1, .acq_rel) != 1) return;
        self.ctx.deinit(if (self.workspace) |pool| pool.allocator() else self.allocator);
        if (self.workspace) |pool| pool.release();
        self.allocator.destroy(self);
    }

    fn computeBackend(self: *SharedBackendContext) ops_mod.ComputeBackend {
        return self.ctx.computeBackend();
    }

    pub fn backendType(self: *const SharedBackendContext) BackendType {
        return self.ctx.backendType();
    }

    fn importHostTensor(self: *SharedBackendContext, allocator: std.mem.Allocator, tensor: *const Tensor) !ops_mod.CT {
        return self.ctx.importHostTensor(allocator, tensor);
    }

    fn importStaticTensor(self: *SharedBackendContext, allocator: std.mem.Allocator, tensor: Tensor) !ops_mod.CT {
        return self.ctx.importStaticTensor(allocator, tensor);
    }

    fn importDenseStaticF32(
        self: *SharedBackendContext,
        allocator: std.mem.Allocator,
        name: []const u8,
        dtype: DType,
        shape: []const i64,
        values: []f32,
    ) !ops_mod.CT {
        return self.ctx.importDenseStaticF32(allocator, name, dtype, shape, values);
    }
};

fn initGpuHostedWeightStore(allocator: std.mem.Allocator, requested: BackendType) GpuWeightStore {
    if (comptime !build_options.enable_metal) unreachable;
    std.debug.assert(requested == .metal);

    return .{
        .allocator = allocator,
        .prefix = "",
        .lazy_weights = .empty,
    };
}

fn deinitGpuHostedWeightStore(allocator: std.mem.Allocator, weight_store: *GpuWeightStore, hosted_backend: BackendType) void {
    if (comptime !build_options.enable_metal) {
        return;
    }
    std.debug.assert(hosted_backend == .metal);

    if (hosted_backend == .metal) {
        if (comptime build_options.enable_metal) {
            metal_compute_mod.deinitSharedNativeProvider(weight_store);
            metal_compute_mod.deinitPackedExpertViews(weight_store, allocator);
            metal_compute_mod.deinitPrefetchQueue(weight_store);
        }
    }
    weight_store.lazy_weights.deinit(allocator);
    if (weight_store.tensor_store) |*store| store.deinit();
}

test "backend context native uses native compute backend" {
    const allocator = std.testing.allocator;
    var ctx = try BackendContext.init(allocator, .native, null);
    defer ctx.deinit(allocator);

    try std.testing.expectEqual(BackendType.native, ctx.backendType());
    try std.testing.expectEqual(ops_mod.BackendKind.native, ctx.computeBackend().kind());
}

test "native detector initializers respect backend ownership on failure and teardown" {
    const Check = struct {
        fn run(allocator: std.mem.Allocator) !void {
            const shared = try SharedBackendContext.init(allocator, .native, null);
            defer shared.release();
            const data = try allocator.alloc(f32, 24);
            const weight = try shared.importDenseStaticF32(allocator, "w", .f32, &.{ 2, 3, 2, 2 }, data);
            defer shared.computeBackend().free(weight);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
    const shared = try SharedBackendContext.init(std.heap.smp_allocator, .native, null);
    defer shared.release();
    const pool = shared.workspace orelse return error.TestUnexpectedResult;
    const before = pool.refs.load(.monotonic);
    const data = try std.testing.allocator.alloc(f32, 24);
    const weight = try shared.importDenseStaticF32(std.testing.allocator, "w", .f32, &.{ 2, 3, 2, 2 }, data);
    shared.computeBackend().free(weight);
    try std.testing.expectEqual(before, pool.refs.load(.monotonic));
}

test "shared backend context retains exact compute backend identity" {
    const allocator = std.testing.allocator;
    const shared = try SharedBackendContext.init(allocator, .native, null);
    defer shared.release();

    const retained = shared.retain();
    defer retained.release();

    const first = shared.computeBackend();
    const second = retained.computeBackend();
    try std.testing.expectEqual(first.ptr, second.ptr);
    try std.testing.expectEqual(first.vtable, second.vtable);
    try std.testing.expectEqual(BackendType.native, shared.backendType());
}

fn metalShaderValidationEnabledForTest() bool {
    const c_std = std.c;
    return c_std.getenv("MTL_SHADER_VALIDATION") != null;
}

fn expectSimpleAddRoundTrip(ctx: *BackendContext, allocator: std.mem.Allocator) !void {
    var cb = ctx.computeBackend();
    const shape = [_]i32{ 2, 2 };
    const lhs = try cb.fromFloat32Shape(&[_]f32{ 1, 2, 3, 4 }, &shape);
    defer cb.free(lhs);
    const rhs = try cb.fromFloat32Shape(&[_]f32{ 10, 20, 30, 40 }, &shape);
    defer cb.free(rhs);
    const sum = try cb.add(lhs, rhs);
    defer cb.free(sum);
    const host = try cb.toFloat32(sum, allocator);
    defer allocator.free(host);
    try std.testing.expectEqualSlices(f32, &[_]f32{ 11, 22, 33, 44 }, host);
}

test "backend context metal uses metal compute backend" {
    if (!build_options.enable_metal) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    var ctx = try BackendContext.init(allocator, .metal, null);
    defer ctx.deinit(allocator);

    try std.testing.expectEqual(BackendType.metal, ctx.backendType());
    try std.testing.expectEqual(ops_mod.BackendKind.metal, ctx.computeBackend().kind());
}

test "backend context metal executes simple add" {
    if (!build_options.enable_metal) return error.SkipZigTest;

    const allocator = std.testing.allocator;
    var ctx = try BackendContext.init(allocator, .metal, null);
    defer ctx.deinit(allocator);

    try expectSimpleAddRoundTrip(&ctx, allocator);
}

test "tensorShapeI32 rejects oversized dimensions" {
    const allocator = std.testing.allocator;
    try std.testing.expectError(error.UnsupportedShape, tensorShapeI32(allocator, &.{ 1, std.math.maxInt(i64) }));
}

fn tensorToOwnedI32(allocator: std.mem.Allocator, tensor: *const Tensor) ![]i32 {
    const count = tensor.elementCount();
    const out = try allocator.alloc(i32, count);
    errdefer allocator.free(out);
    switch (tensor.dtype) {
        .i8 => {
            const src = tensor.asInt8();
            for (src, 0..) |value, i| out[i] = value;
        },
        .i16 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 2;
                out[i] = std.mem.readInt(i16, src_bytes[offset..][0..2], .little);
            }
        },
        .i32 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 4;
                out[i] = std.mem.readInt(i32, src_bytes[offset..][0..4], .little);
            }
        },
        .i64 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 8;
                const value = std.mem.readInt(i64, src_bytes[offset..][0..8], .little);
                out[i] = std.math.cast(i32, value) orelse return error.UnsupportedTensorDType;
            }
        },
        .u8 => {
            const src = std.mem.bytesAsSlice(u8, tensor.data);
            for (src, 0..) |value, i| out[i] = value;
        },
        .bool_ => {
            const src = std.mem.bytesAsSlice(u8, tensor.data);
            if (src.len == count) {
                for (src, 0..) |value, i| out[i] = if (value == 0) 0 else 1;
            } else if (src.len * 8 >= count) {
                for (0..count) |i| {
                    const byte = src[i / 8];
                    const bit = (byte >> @intCast(i % 8)) & 1;
                    out[i] = if (bit == 0) 0 else 1;
                }
            } else {
                return error.InvalidTensorData;
            }
        },
        else => return error.UnsupportedTensorDType,
    }
    return out;
}

fn tensorToOwnedF32(allocator: std.mem.Allocator, tensor: *const Tensor) ![]f32 {
    const count = tensor.elementCount();
    const out = try allocator.alloc(f32, count);
    switch (tensor.dtype) {
        .f32 => {
            if (tensor.asFloat32IfAligned()) |src| {
                @memcpy(out, src);
            } else {
                const src_bytes: [*]const u8 = tensor.data.ptr;
                for (0..count) |i| {
                    const offset = i * 4;
                    const bits: u32 = @bitCast([4]u8{
                        src_bytes[offset],
                        src_bytes[offset + 1],
                        src_bytes[offset + 2],
                        src_bytes[offset + 3],
                    });
                    out[i] = @bitCast(bits);
                }
            }
        },
        .f16 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 2;
                const half: f16 = @bitCast([2]u8{ src_bytes[offset], src_bytes[offset + 1] });
                out[i] = @floatCast(half);
            }
        },
        .bf16 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 2;
                const bits: u16 = @bitCast([2]u8{ src_bytes[offset], src_bytes[offset + 1] });
                out[i] = @bitCast(@as(u32, bits) << 16);
            }
        },
        .f64 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 8;
                const bits = std.mem.readInt(u64, src_bytes[offset..][0..8], .little);
                const value: f64 = @bitCast(bits);
                out[i] = @floatCast(value);
            }
        },
        .i8 => {
            const src = tensor.asInt8();
            for (src, 0..) |value, i| out[i] = @floatFromInt(value);
        },
        .i16 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 2;
                const value = std.mem.readInt(i16, src_bytes[offset..][0..2], .little);
                out[i] = @floatFromInt(value);
            }
        },
        .i32 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 4;
                const value = std.mem.readInt(i32, src_bytes[offset..][0..4], .little);
                out[i] = @floatFromInt(value);
            }
        },
        .i64 => {
            const src_bytes: [*]const u8 = tensor.data.ptr;
            for (0..count) |i| {
                const offset = i * 8;
                const value = std.mem.readInt(i64, src_bytes[offset..][0..8], .little);
                out[i] = @floatFromInt(value);
            }
        },
        .u8 => {
            const src = std.mem.bytesAsSlice(u8, tensor.data);
            for (src, 0..) |value, i| out[i] = @floatFromInt(value);
        },
        .bool_ => {
            const src = std.mem.bytesAsSlice(u8, tensor.data);
            if (src.len == count) {
                for (src, 0..) |value, i| out[i] = if (value == 0) 0.0 else 1.0;
            } else if (src.len * 8 >= count) {
                for (0..count) |i| {
                    const byte = src[i / 8];
                    const bit = (byte >> @intCast(i % 8)) & 1;
                    out[i] = if (bit == 0) 0.0 else 1.0;
                }
            } else {
                return error.InvalidTensorData;
            }
        },
    }
    return out;
}

fn tensorShapeI32(allocator: std.mem.Allocator, shape: []const i64) ![]i32 {
    const converted = try allocator.alloc(i32, shape.len);
    errdefer allocator.free(converted);
    for (shape, 0..) |dim, i| {
        converted[i] = std.math.cast(i32, dim) orelse return error.UnsupportedShape;
    }
    return converted;
}

fn importMetalTensor(allocator: std.mem.Allocator, compute: *MetalCompute, tensor: *const Tensor) !ops_mod.CT {
    if (comptime !build_options.enable_metal) unreachable;
    const shape = try tensorShapeI32(allocator, tensor.shape);
    defer allocator.free(shape);
    switch (tensor.dtype) {
        .i8, .i16, .i32, .i64, .u8, .bool_ => {
            const cb = compute.computeBackend();
            const dtype: ops_mod.GraphDType = switch (tensor.dtype) {
                inline else => |tag| @field(ops_mod.GraphDType, @tagName(tag)),
            };
            return (try cb.fromConstantBytes(tensor.data, dtype, tensor.shape)) orelse error.UnsupportedTensorType;
        },
        else => {},
    }
    if (tensor.dtype == .f32 and @intFromPtr(tensor.data.ptr) % @alignOf(f32) == 0)
        return compute.importResidentF32(std.mem.bytesAsSlice(f32, @as([]align(@alignOf(f32)) const u8, @alignCast(tensor.data))), shape);
    const values = try tensorToOwnedF32(allocator, tensor);
    defer allocator.free(values);
    return compute.importResidentF32(values, shape);
}

fn importTensorToBackend(allocator: std.mem.Allocator, cb: *const ops_mod.ComputeBackend, tensor: *const Tensor) !ops_mod.CT {
    switch (tensor.dtype) {
        .i8, .i16, .i32, .i64, .u8, .bool_ => {
            const dtype: ops_mod.GraphDType = switch (tensor.dtype) {
                inline else => |tag| @field(ops_mod.GraphDType, @tagName(tag)),
            };
            if (try cb.fromConstantBytes(tensor.data, dtype, tensor.shape)) |value| return value;
            // Backends without typed storage must decline instead of narrowing.
            if (tensor.dtype != .i32) return error.UnsupportedTensorType;
        },
        else => {},
    }
    if (tensorToOwnedI32(allocator, tensor)) |values| {
        defer allocator.free(values);
        const shape = try tensorShapeI32(allocator, tensor.shape);
        defer allocator.free(shape);
        if (try cb.fromInt32Shape(values, shape)) |ct| return ct;
    } else |_| {}
    if (tensor.dtype == .i32) return error.UnsupportedTensorType;

    const values = try tensorToOwnedF32(allocator, tensor);
    defer allocator.free(values);
    const shape = try tensorShapeI32(allocator, tensor.shape);
    defer allocator.free(shape);
    return cb.fromFloat32Shape(values, shape);
}

pub const ImportedOnnxSession = struct {
    allocator: std.mem.Allocator,
    graph: Graph,
    cached_analysis: CachedAnalysis,
    input_node_ids: []NodeId,
    input_info: []TensorInfo,
    output_info: []TensorInfo,
    static_runtime_inputs: []RuntimeInput,
    static_names: [][]const u8 = &.{},
    shared_backend_ctx: *SharedBackendContext,
    cb: @import("../ops/ops.zig").ComputeBackend,
    runtime: graph_runtime_mod.Runtime,
    source_path: ?[]u8 = null,
    logical_source_path: ?[]u8 = null,
    shape_template: ?[]u8 = null,
    requested_strategy: graph_runtime_mod.Strategy = .interpreter,
    io: ?std.Io = null,
    specialization_mutex: std.atomic.Mutex = .unlocked,
    execution_count: std.atomic.Value(u64) = .init(0),
    last_batch: std.atomic.Value(u64) = .init(0),
    specialization_builds: u64 = 0,
    specialization_hits: u64 = 0,
    specializations: std.ArrayListUnmanaged(Specialization) = .empty,
    const Specialization = struct { shapes: []i64, session: *ImportedOnnxSession };
    const max_specializations = 4;

    pub fn deinit(self: *ImportedOnnxSession) void {
        for (self.specializations.items) |entry| {
            self.allocator.free(entry.shapes);
            entry.session.deinit();
        }
        self.specializations.deinit(self.allocator);
        if (self.source_path) |path| self.allocator.free(path);
        if (self.logical_source_path) |path| self.allocator.free(path);
        if (self.shape_template) |bytes| self.allocator.free(bytes);
        for (self.input_info) |info| {
            self.allocator.free(info.name);
            self.allocator.free(info.shape);
        }
        self.allocator.free(self.input_info);

        for (self.output_info) |info| {
            self.allocator.free(info.name);
            self.allocator.free(info.shape);
        }
        self.allocator.free(self.output_info);

        for (self.static_runtime_inputs) |ri| self.cb.free(ri.value);
        self.allocator.free(self.static_runtime_inputs);
        for (self.static_names) |name| self.allocator.free(name);
        self.allocator.free(self.static_names);
        self.allocator.free(self.input_node_ids);
        self.cached_analysis.deinit(self.allocator);
        self.runtime.deinit();
        self.graph.deinit();

        self.shared_backend_ctx.release();
        self.allocator.destroy(self);
    }
};

pub fn createSession(allocator: std.mem.Allocator, onnx_path: []const u8, requested_backend: BackendType) !Session {
    return createSessionWithOptions(allocator, onnx_path, requested_backend, .{});
}

/// Parse and normalize an ONNX graph without constructing backend buffers.
///
/// Discovery uses this as a cached compatibility preflight when no external ONNX
/// Runtime backend is compiled in. It stops before optimization and backend allocation:
/// malformed external-data references, unsupported operators, and invalid graph topology
/// fail early without constant-folding a potentially large model during listing.
pub fn inspectGraphCompatibility(allocator: std.mem.Allocator, onnx_path: []const u8) !void {
    return inspectGraphCompatibilityWithContext(allocator, onnx_path, null, null);
}

pub fn inspectGraphCompatibilityWithContext(allocator: std.mem.Allocator, onnx_path: []const u8, external_base_dir: ?[]const u8, logical_path: ?[]const u8) !void {
    return inspectGraphCompatibilityWithControl(allocator, onnx_path, external_base_dir, logical_path, .{});
}

pub fn inspectGraphCompatibilityWithControl(allocator: std.mem.Allocator, onnx_path: []const u8, external_base_dir: ?[]const u8, logical_path: ?[]const u8, control: InferenceExecutionControl) !void {
    try control.check();
    var mapped = try c_file.MmapRegion.init(allocator, onnx_path);
    defer mapped.deinit();
    if (mapped.data.len > max_onnx_model_bytes) return error.FileTooLarge;
    mapped.adviseSequentialPrefix(@min(mapped.data.len, 16 * 1024 * 1024));

    const model_dir = external_base_dir orelse std.fs.path.dirname(onnx_path) orelse ".";
    var model = try onnx_graph.parseLazyAsModelWithBaseDir(allocator, mapped.data, model_dir);
    defer model.deinit();

    var clipclap_dim_overrides: onnx_graph.DimOverrides = .empty;
    defer clipclap_dim_overrides.deinit(allocator);
    var use_clipclap_dim_overrides = false;
    if (shouldSpecializeClipclapAudioInputTime(logical_path orelse onnx_path)) {
        try clipclap_dim_overrides.put(allocator, "time", clipclap_audio_input_frames);
        use_clipclap_dim_overrides = true;
    }
    if (shouldSpecializeClipclapTextInputShape(logical_path orelse onnx_path)) {
        try clipclap_dim_overrides.put(allocator, "batch_size", clipclap_text_batch);
        try clipclap_dim_overrides.put(allocator, "sequence_length", clipclap_text_sequence_length);
        use_clipclap_dim_overrides = true;
    }
    const dim_overrides: ?*const onnx_graph.DimOverrides = if (use_clipclap_dim_overrides) &clipclap_dim_overrides else null;

    try control.check();
    const Check = struct {
        fn call(raw: *const anyopaque) error{ Timeout, Canceled, Cancelled }!void {
            const active: *const InferenceExecutionControl = @ptrCast(@alignCast(raw));
            active.check() catch |err| switch (err) {
                error.Timeout => return error.Timeout,
                error.Canceled => return error.Canceled,
                else => return error.Cancelled,
            };
        }
    };
    if (control.deadline_ns != null or control.check_fn != null or control.cancellation != null)
        model.conversion_checkpoint = .{ .context = &control, .check = Check.call };
    var converted = try model.convertToGraphWithDims(allocator, dim_overrides);
    defer converted.deinit(allocator);
    try control.check();
    try validateImportedGraph(&converted.graph, "convert");
}

/// Files that participate in one ONNX model load. ONNX stores large tensors in
/// external files, so treating only the protobuf as the model artifact can
/// under-account residency by gigabytes and leaves dependency changes invisible
/// to compatibility caches.
pub const OnnxArtifactSet = struct {
    allocator: std.mem.Allocator,
    external_paths: [][]u8,
    encoded_bytes: usize,

    pub fn deinit(self: *OnnxArtifactSet) void {
        for (self.external_paths) |path| self.allocator.free(path);
        self.allocator.free(self.external_paths);
        self.* = undefined;
    }
};

/// Inspect only declared graph I/O. No tensor data or backend session is loaded.
/// The caller provides an arena so all descriptors have one short-lived owner.
pub fn inspectSignature(arena: std.mem.Allocator, onnx_path: []const u8) !struct { inputs: []TensorInfo, outputs: []TensorInfo } {
    var mapped = try c_file.MmapRegion.init(arena, onnx_path);
    defer mapped.deinit();
    if (mapped.data.len > max_onnx_model_bytes) return error.FileTooLarge;
    var model = try onnx_graph.parseLazyAsModelWithBaseDir(arena, mapped.data, std.fs.path.dirname(onnx_path) orelse ".");
    defer model.deinit();
    const graph = model.graph() orelse return error.InvalidOnnxGraph;
    var inputs = std.ArrayList(TensorInfo).empty;
    for (graph.inputs) |input| {
        if (input.name.len == 0 or !model.input_set.contains(input.name)) continue;
        if (input.type_proto == null or input.type_proto.?.tensor_type == null) return error.IncompatibleModel;
        if (input.type_proto.?.tensor_type.?.shape == null) return error.IncompatibleModel;
        try inputs.append(arena, try tensorInfoFromValueOrShape(arena, input.name, input.type_proto, Shape.init(.f32, &.{})));
    }
    const outputs = try arena.alloc(TensorInfo, graph.outputs.len);
    for (graph.outputs, outputs) |output, *info| {
        if (output.type_proto == null or output.type_proto.?.tensor_type == null) return error.IncompatibleModel;
        if (output.type_proto.?.tensor_type.?.shape == null) return error.IncompatibleModel;
        info.* = try tensorInfoFromValueOrShape(arena, output.name, output.type_proto, Shape.init(.f32, &.{}));
    }
    return .{ .inputs = inputs.items, .outputs = outputs };
}

/// Parse only initializer metadata and return the complete, validated artifact
/// set. External files are deduplicated and conservatively charged at their
/// full file size: runtimes may mmap or cache the complete backing file even
/// when individual tensors reference disjoint ranges.
pub fn inspectArtifactSet(
    allocator: std.mem.Allocator,
    onnx_path: []const u8,
) !OnnxArtifactSet {
    return inspectArtifactSetWithBase(allocator, onnx_path, null);
}

pub fn inspectArtifactSetWithBase(allocator: std.mem.Allocator, onnx_path: []const u8, external_base_dir: ?[]const u8) !OnnxArtifactSet {
    return inspectArtifactSetWithReader(allocator, onnx_path, external_base_dir, null);
}

pub fn inspectArtifactSetWithReader(allocator: std.mem.Allocator, onnx_path: []const u8, external_base_dir: ?[]const u8, reader: ?onnx_graph.tensor.ExternalDataReader) !OnnxArtifactSet {
    return inspectArtifactSetWithControl(allocator, onnx_path, external_base_dir, reader, .{});
}

pub fn inspectArtifactSetWithControl(allocator: std.mem.Allocator, onnx_path: []const u8, external_base_dir: ?[]const u8, reader: ?onnx_graph.tensor.ExternalDataReader, control: InferenceExecutionControl) !OnnxArtifactSet {
    try control.check();
    const opened = if (reader) |source| try source.open(onnx_path) else null;
    defer if (opened) |file| file.deinit();
    var mapped = if (opened) |file|
        try c_file.MmapRegion.initFromFile(file.file, max_onnx_model_bytes)
    else
        try c_file.MmapRegion.init(allocator, onnx_path);
    defer mapped.deinit();
    if (mapped.data.len > max_onnx_model_bytes) return error.FileTooLarge;
    mapped.adviseSequentialPrefix(@min(mapped.data.len, 16 * 1024 * 1024));

    const model_dir = external_base_dir orelse std.fs.path.dirname(onnx_path) orelse ".";
    var model = try onnx_graph.parseLazyAsModelWithBaseDir(allocator, mapped.data, model_dir);
    defer model.deinit();
    try control.check();

    var paths = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (paths.items) |path| allocator.free(path);
        paths.deinit(allocator);
    }
    var encoded_bytes = mapped.data.len;

    var initializer_it = model.initializer_map.iterator();
    while (initializer_it.next()) |entry| {
        try control.check();
        const tensor = try model.initializerAt(entry.value_ptr.*);
        if (!tensor.isExternal()) continue;
        const external = tensor.externalDataInfo();
        if (external.location.len == 0) return error.InvalidExternalPath;
        if (std.fs.path.isAbsolute(external.location)) return error.InvalidExternalPath;
        if (std.mem.indexOfScalar(u8, external.location, 0) != null) return error.InvalidExternalPath;
        if (std.mem.indexOfScalar(u8, external.location, '\\') != null) return error.InvalidExternalPath;
        var component_it = std.mem.splitScalar(u8, external.location, std.fs.path.sep);
        while (component_it.next()) |component| {
            if (std.mem.eql(u8, component, "..")) return error.InvalidExternalPath;
        }
        if (external.offset < 0) return error.InvalidExternalOffset;

        const full_path = try std.fs.path.join(allocator, &.{ model_dir, external.location });
        var duplicate = false;
        for (paths.items) |existing| {
            if (std.mem.eql(u8, existing, full_path)) {
                duplicate = true;
                break;
            }
        }

        const file_size = (if (reader) |source| source.size(full_path) else c_file.fileSize(allocator, full_path)) catch |err| {
            allocator.free(full_path);
            return err;
        };
        const offset: u64 = @intCast(external.offset);
        if (offset > file_size) {
            allocator.free(full_path);
            return error.ExternalRegionOutOfBounds;
        }
        if (external.length >= 0) {
            const end = std.math.add(u64, offset, @as(u64, @intCast(external.length))) catch {
                allocator.free(full_path);
                return error.ExternalRegionOutOfBounds;
            };
            if (end > file_size) {
                allocator.free(full_path);
                return error.ExternalRegionOutOfBounds;
            }
        }

        if (duplicate) {
            allocator.free(full_path);
            continue;
        }
        const size = std.math.cast(usize, file_size) orelse {
            allocator.free(full_path);
            return error.ResourceLimitExceeded;
        };
        encoded_bytes = std.math.add(usize, encoded_bytes, size) catch {
            allocator.free(full_path);
            return error.ResourceLimitExceeded;
        };
        paths.append(allocator, full_path) catch |err| {
            allocator.free(full_path);
            return err;
        };
    }

    if (opened) |file| try file.validate();
    return .{
        .allocator = allocator,
        .external_paths = try paths.toOwnedSlice(allocator),
        .encoded_bytes = encoded_bytes,
    };
}

/// Keep graph structure and shape constants immutable across cache misses, without
/// retaining a second host copy of the model's large weights. All large weights
/// are bound through the parent's resident handles. In particular, replacing a
/// managed model directory must not mix new graph metadata with old weights.
fn snapshotShapeTemplate(allocator: std.mem.Allocator, model: *onnx_graph.Model) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const scratch = arena.allocator();
    var graph = (model.graph() orelse return error.InvalidOnnxGraph).*;
    // Missing unused initializers need no snapshot data. Every referenced shape
    // constant, however, must be captured successfully before publication.
    var referenced: std.StringHashMapUnmanaged(void) = .empty;
    for (graph.nodes) |node| for (node.inputs) |name| {
        try referenced.put(scratch, name, {});
    };
    for (graph.outputs) |output| try referenced.put(scratch, output.name, {});
    graph.initializers = try scratch.alloc(onnx_graph.proto.TensorProto, model.initializer_map.count());
    var names = model.initializer_map.keyIterator();
    var i: usize = 0;
    while (names.next()) |name| : (i += 1) {
        const data = model.getInitializer(name.*) orelse return error.InvalidOnnxGraph;
        const tensor = data.tensor;
        const small_constant = onnx_graph.tensor.numElements(tensor.dims) <= 16 and
            (tensor.data_type == .float32 or tensor.data_type == .int32 or tensor.data_type == .int64);
        graph.initializers[i] = .{ .name = tensor.name, .dims = tensor.dims, .data_type = tensor.data_type };
        if (small_constant) {
            if (!tensor.isExternal()) {
                graph.initializers[i] = tensor.*;
            } else {
                if (!referenced.contains(tensor.name)) {
                    graph.initializers[i].data_location = .external;
                    continue;
                }
                const bytes = try onnx_graph.tensor.extractNativeBytesWithReader(scratch, tensor, model.base_dir, model.external_reader);
                graph.initializers[i].raw_data = bytes;
            }
        }
    }
    var snapshot = model.onnx;
    snapshot.graph = graph;
    return onnx_graph.serializeModel(allocator, &snapshot);
}

pub const ImportedOnnxSessionOptions = struct {
    /// Captured directory of the logical graph; independent of its physical filename.
    external_base_dir: ?[]const u8 = null,
    /// Borrowed only during construction, including small shape constants.
    external_reader: ?onnx_graph.tensor.ExternalDataReader = null,
    /// Logical filename supplies model-specific shape hints, never file IO.
    logical_path: ?[]const u8 = null,
    graph_runtime_strategy: ?graph_runtime_mod.Strategy = null,
    shared_backend_ctx: ?*SharedBackendContext = null,
    dim_overrides: ?*const onnx_graph.DimOverrides = null,
    /// Internal shape-plan construction. Weight handles are retained from the
    /// source session, so cached shapes never duplicate the model's weights.
    input_shapes: ?[]const Tensor = null,
    static_source: ?*const ImportedOnnxSession = null,
    /// Caller's Io runtime, used by the compute backend for parallel GEMM
    /// dispatch via `linalg.sgemm*Io`.  When null, backends fall back to
    /// the void linalg API which uses a process-wide futex pool internally.
    io: ?std.Io = null,
};

pub fn createSessionWithOptions(
    allocator: std.mem.Allocator,
    onnx_path: []const u8,
    requested_backend: BackendType,
    options: ImportedOnnxSessionOptions,
) !Session {
    if (options.shared_backend_ctx) |shared| {
        if (shared.backendType() != requested_backend) return error.SharedBackendContextMismatch;
    }

    if (options.static_source) |source| {
        if (options.shared_backend_ctx != source.shared_backend_ctx) return error.SharedBackendContextMismatch;
    }

    const model_bytes = if (options.static_source) |source|
        source.shape_template orelse return error.MissingOnnxShapeTemplate
    else if (options.external_reader) |source|
        try source.read(allocator, onnx_path, 0, -1, max_onnx_model_bytes)
    else
        try c_file.readFileMax(allocator, onnx_path, max_onnx_model_bytes);
    defer if (options.static_source == null) allocator.free(model_bytes);

    const model_dir = options.external_base_dir orelse std.fs.path.dirname(onnx_path) orelse ".";
    var model = try onnx_graph.parseLazyAsModelWithBaseDir(allocator, model_bytes, if (options.static_source == null) model_dir else null);
    defer model.deinit();
    model.external_reader = if (options.static_source == null) options.external_reader else null;

    const logical_path = options.logical_path orelse onnx_path;
    var clipclap_dim_overrides: onnx_graph.DimOverrides = .empty;
    defer clipclap_dim_overrides.deinit(allocator);
    var use_clipclap_dim_overrides = false;
    if (options.dim_overrides == null and shouldSpecializeClipclapAudioInputTime(logical_path)) {
        try clipclap_dim_overrides.put(allocator, "time", clipclap_audio_input_frames);
        use_clipclap_dim_overrides = true;
    }
    if (options.dim_overrides == null and shouldSpecializeClipclapTextInputShape(logical_path)) {
        try clipclap_dim_overrides.put(allocator, "batch_size", clipclap_text_batch);
        try clipclap_dim_overrides.put(allocator, "sequence_length", clipclap_text_sequence_length);
        use_clipclap_dim_overrides = true;
    }
    const dim_overrides = options.dim_overrides orelse if (use_clipclap_dim_overrides) &clipclap_dim_overrides else null;

    var concrete_inputs: std.StringHashMapUnmanaged(Shape) = .empty;
    defer concrete_inputs.deinit(allocator);
    if (options.input_shapes) |inputs| {
        for (inputs) |input| {
            try concrete_inputs.put(allocator, input.name, Shape.init(std.meta.stringToEnum(ml.graph.DType, @tagName(input.dtype)) orelse return error.UnsupportedTensorType, input.shape));
        }
    }
    var converted = try model.convertWithFusion(allocator, dim_overrides, if (options.input_shapes != null) &concrete_inputs else null, requested_backend == .native);
    errdefer converted.deinit(allocator);

    var folded = try ConstFoldPass.fold(allocator, &converted.graph);
    defer folded.deinit();
    try validateImportedGraph(&folded.graph, "const_fold");

    var fused = try FusePass.fuse(allocator, &folded.graph);
    defer fused.deinit();
    try validateImportedGraph(&fused.graph, "fuse");

    var deduped = try CsePass.eliminate(allocator, &fused.graph);
    defer deduped.deinit();
    try validateImportedGraph(&deduped.graph, "cse");
    if (requested_backend == .native) _ = try @import("../graph/native_image_fusion.zig").run(allocator, &deduped.graph);
    try validateRuntimeShapeBackend(&deduped.graph, requested_backend);

    const folded_to_fused = try composeNodeIdMaps(allocator, folded.id_map, fused.id_map);
    defer allocator.free(folded_to_fused);
    const final_id_map = try composeNodeIdMaps(allocator, folded_to_fused, deduped.id_map);
    defer allocator.free(final_id_map);

    const remapped_params = try remapReachableParameters(
        allocator,
        converted.parameter_names,
        converted.graph.parameters.items,
        final_id_map,
    );
    defer {
        allocator.free(remapped_params.names);
        allocator.free(remapped_params.node_ids);
    }

    converted.graph.deinit();
    converted.graph = Graph.init(allocator);

    const graph = deduped.graph;
    deduped.graph = Graph.init(allocator);
    const parameter_names = remapped_params.names;
    const parameter_node_ids = remapped_params.node_ids;
    if (parameter_names.len != parameter_node_ids.len) {
        std.log.err("onnx graph parameter mismatch names={} nodes={}", .{ parameter_names.len, parameter_node_ids.len });
        for (parameter_node_ids, 0..) |node_id, i| {
            const node = graph.node(node_id);
            const graph_name = if (std.meta.activeTag(node.op) == .parameter) graph.parameterName(node) else "<non-parameter>";
            const converted_name = if (i < parameter_names.len) parameter_names[i] else "<missing>";
            std.log.err("onnx graph parameter[{}] graph={s} converted={s}", .{ i, graph_name, converted_name });
        }
        return error.InvalidOnnxGraph;
    }

    const input_count = model.inputCount();
    if (input_count > parameter_names.len) {
        std.log.err("onnx graph input mismatch inputs={} params={}", .{ input_count, parameter_names.len });
        return error.InvalidOnnxGraph;
    }

    const input_node_ids = try remapModelInputBindings(
        allocator,
        &model,
        parameter_names,
        parameter_node_ids,
    );
    defer allocator.free(input_node_ids);

    const static_params = try filterStaticParameters(allocator, &model, parameter_names, parameter_node_ids);
    defer {
        allocator.free(static_params.names);
        allocator.free(static_params.node_ids);
    }

    const self = try allocator.create(ImportedOnnxSession);
    errdefer allocator.destroy(self);

    // Visibility on whether the GEMM backend is composing with the caller's
    // runtime or falling back to the process-wide futex pool.  The latter is
    // correct but bypasses any cooperative scheduling -- worth flagging once
    // per session so misconfigurations are visible without needing a debugger.
    if (options.io == null) {
        std.log.debug(
            "imported_onnx_session: created without Io; matmul will use lib/linalg's *Sync futex pool",
            .{},
        );
    } else {
        std.log.debug(
            "imported_onnx_session: created with Io; matmul will dispatch through caller's runtime",
            .{},
        );
    }

    self.* = .{
        .allocator = allocator,
        .graph = graph,
        .cached_analysis = undefined,
        .input_node_ids = try allocator.dupe(NodeId, input_node_ids),
        .input_info = undefined,
        .output_info = undefined,
        .static_runtime_inputs = undefined,
        .shared_backend_ctx = if (options.shared_backend_ctx) |shared| shared.retain() else try SharedBackendContext.init(allocator, requested_backend, options.io),
        .cb = undefined,
        .runtime = undefined,
    };
    errdefer {
        allocator.free(self.input_node_ids);
        self.graph.deinit();
        self.shared_backend_ctx.release();
    }

    self.cb = self.shared_backend_ctx.computeBackend();
    self.io = options.io;
    self.requested_strategy = options.graph_runtime_strategy orelse graph_runtime_mod.strategyFromEnv();
    if (requested_backend == .metal and options.graph_runtime_strategy == null and
        @import("antfly_platform").env.getenv("TERMITE_GRAPH_RUNTIME") == null and
        @import("antfly_platform").env.getenv("TERMITE_ONNX_GRAPH_RUNTIME") == null)
        self.requested_strategy = .compiled_preferred;
    if (requested_backend == .metal and options.input_shapes == null) {
        for (self.input_node_ids) |node_id| {
            if (node_id == ml.graph.null_node) continue;
            const shape = self.graph.node(node_id).output_shape;
            for (shape.dims[0..shape.rank()]) |dim| {
                if (dim < 0) {
                    self.source_path = try allocator.dupe(u8, onnx_path);
                    break;
                }
            }
            if (self.source_path != null) break;
        }
    }
    errdefer if (self.source_path) |path| allocator.free(path);
    if (self.source_path != null) self.logical_source_path = try allocator.dupe(u8, logical_path);
    errdefer if (self.logical_source_path) |path| allocator.free(path);
    self.runtime = try graph_runtime_mod.Runtime.init(
        allocator,
        &self.graph,
        &self.cb,
        if (self.source_path != null) .interpreter else self.requested_strategy,
    );
    errdefer self.runtime.deinit();

    self.input_info = buildInputInfo(allocator, &model, &self.graph, self.input_node_ids) catch |err| {
        std.log.err("buildInputInfo failed: {}", .{err});
        return err;
    };
    errdefer freeTensorInfoList(allocator, self.input_info);

    self.output_info = buildOutputInfo(allocator, &model, &self.graph, self.graph.outputs.items) catch |err| {
        std.log.err("buildOutputInfo failed: {} outputs={} converted_outputs={}", .{
            err,
            if (model.graph()) |g| g.outputs.len else 0,
            self.graph.outputs.items.len,
        });
        return err;
    };
    errdefer freeTensorInfoList(allocator, self.output_info);

    self.static_names = try allocator.alloc([]const u8, static_params.names.len);
    var initialized_names: usize = 0;
    errdefer {
        for (self.static_names[0..initialized_names]) |name| allocator.free(name);
        allocator.free(self.static_names);
    }
    for (static_params.names, self.static_names) |name, *owned| {
        owned.* = try allocator.dupe(u8, name);
        initialized_names += 1;
    }
    self.static_runtime_inputs = buildStaticRuntimeInputs(
        allocator,
        &model,
        self.shared_backend_ctx,
        // Named dense weights and all their views must be ineligible for in-place donation.
        self.static_names,
        static_params.node_ids,
        options.static_source,
    ) catch |err| {
        std.log.err("buildStaticRuntimeInputs failed: {}", .{err});
        return err;
    };
    errdefer {
        for (self.static_runtime_inputs) |ri| self.cb.free(ri.value);
        allocator.free(self.static_runtime_inputs);
    }

    if (self.source_path != null) self.shape_template = try snapshotShapeTemplate(allocator, &model);
    errdefer if (self.shape_template) |bytes| allocator.free(bytes);

    self.cached_analysis = CachedAnalysis.compute(allocator, &self.graph) catch |err| {
        std.log.err("CachedAnalysis.compute failed: {}", .{err});
        return err;
    };
    errdefer self.cached_analysis.deinit(allocator);

    logImportedGraphBindings(&self.graph, self.input_node_ids, self.graph.outputs.items);

    allocator.free(converted.output_ids);
    allocator.free(converted.parameter_names);

    return .{
        .ptr = self,
        .vtable = &imported_session_vtable,
    };
}

const imported_session_vtable = Session.VTable{
    .run = run,
    .runWithControl = runWithControl,
    .inputInfo = inputInfo,
    .outputInfo = outputInfo,
    .backend = backend,
    .close = close,
    .runResident = runResident,
    .runResidentInputs = runResidentInputs,
    .runResidentWithControl = runResidentWithControl,
    .runResidentInputsWithControl = runResidentInputsWithControl,
};

fn runWithControl(
    ptr: *anyopaque,
    inputs: []const Tensor,
    allocator: std.mem.Allocator,
    control: InferenceExecutionControl,
) ![]Tensor {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return runImpl(self, inputs, allocator, control);
}

pub fn sharedBackendContext(session: Session) ?*SharedBackendContext {
    if (session.vtable != &imported_session_vtable) return null;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    return self.shared_backend_ctx;
}

pub const ExecutionStats = struct {
    strategy: graph_runtime_mod.Strategy,
    executions: u64,
    last_batch: u64,
    cached_plans: usize,
    plan_builds: u64,
    plan_hits: u64,
    shared_initializers: usize,
};

pub fn executionStats(session: Session) ?ExecutionStats {
    if (session.vtable != &imported_session_vtable) return null;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    @import("antfly_platform").sync.lockYielding(&self.specialization_mutex);
    defer self.specialization_mutex.unlock();
    return .{
        .strategy = self.requested_strategy,
        .executions = self.execution_count.load(.monotonic),
        .last_batch = self.last_batch.load(.monotonic),
        .cached_plans = self.specializations.items.len,
        .plan_builds = self.specialization_builds,
        .plan_hits = self.specialization_hits,
        .shared_initializers = self.static_runtime_inputs.len,
    };
}

fn importedOnnxTraceEnabled() bool {
    if (comptime build_options.enable_wasm or !build_options.link_libc) return false;
    const value = std.c.getenv("TERMITE_ONNX_GRAPH_TRACE") orelse return false;
    return value[0] != 0 and value[0] != '0';
}

fn logImportedGraphBindings(graph: *const Graph, input_node_ids: []const NodeId, output_node_ids: []const NodeId) void {
    if (!importedOnnxTraceEnabled()) return;
    for (input_node_ids, 0..) |input_id, input_idx| {
        std.log.info("termite onnx graph input index={} node_id={d}", .{ input_idx, input_id });
        if (input_id == ml.graph.null_node) continue;
        var consumer_count: usize = 0;
        for (graph.nodes.items, 0..) |node, node_idx| {
            for (node.getInputs()) |dep| {
                if (dep != input_id) continue;
                std.log.info("termite onnx graph input consumer input_index={} input_node={d} consumer_node={d} op={s} shape={any}", .{
                    input_idx,
                    input_id,
                    node_idx,
                    @tagName(std.meta.activeTag(node.op)),
                    node.output_shape,
                });
                consumer_count += 1;
            }
        }
        if (consumer_count == 0) {
            std.log.warn("termite onnx graph input index={} node_id={d} has no direct consumers", .{ input_idx, input_id });
        }
    }
    for (output_node_ids, 0..) |output_id, output_idx| {
        const node = graph.node(output_id);
        std.log.info("termite onnx graph output index={} node_id={d} op={s} inputs={any} shape={any}", .{
            output_idx,
            output_id,
            @tagName(std.meta.activeTag(node.op)),
            node.getInputs(),
            node.output_shape,
        });
    }
}

fn run(ptr: *anyopaque, inputs: []const Tensor, allocator: std.mem.Allocator) anyerror![]Tensor {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return runImpl(self, inputs, allocator, null);
}

fn runImpl(
    self: *ImportedOnnxSession,
    inputs: []const Tensor,
    allocator: std.mem.Allocator,
    control: ?InferenceExecutionControl,
) ![]Tensor {
    var resident_outputs = try runResidentImpl(self, inputs, null, allocator, control);
    defer resident_outputs.deinit();

    const outputs = try allocator.alloc(Tensor, resident_outputs.outputs.len);
    var output_count: usize = 0;
    errdefer {
        for (outputs[0..output_count]) |*tensor| tensor.deinit();
        allocator.free(outputs);
    }

    for (resident_outputs.outputs, 0..) |output_ct, i| {
        if (control) |active| try active.check();
        const info = self.output_info[i];
        const shape = self.cb.tensorShape(output_ct, allocator) catch try allocator.dupe(i64, info.shape);
        defer allocator.free(shape);
        if (try self.cb.exportTensorData(output_ct, allocator)) |exported| {
            outputs[i] = try tensorFromExportedData(allocator, info.name, shape, exported);
        } else {
            const values = try self.cb.toFloat32(output_ct, allocator);
            defer allocator.free(values);
            outputs[i] = try tensorFromNumericValues(allocator, info.name, info.dtype, shape, values);
        }
        output_count += 1;
    }

    return outputs;
}

fn runResident(ptr: *anyopaque, inputs: []const Tensor, allocator: std.mem.Allocator) anyerror!?ResidentOutputs {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return try runResidentImpl(self, inputs, null, allocator, null);
}

fn runResidentInputs(ptr: *anyopaque, inputs: []const ResidentInput, allocator: std.mem.Allocator) anyerror!?ResidentOutputs {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return try runResidentImpl(self, null, inputs, allocator, null);
}

fn runResidentWithControl(
    ptr: *anyopaque,
    inputs: []const Tensor,
    allocator: std.mem.Allocator,
    control: InferenceExecutionControl,
) anyerror!?ResidentOutputs {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return try runResidentImpl(self, inputs, null, allocator, control);
}

fn runResidentInputsWithControl(
    ptr: *anyopaque,
    inputs: []const ResidentInput,
    allocator: std.mem.Allocator,
    control: InferenceExecutionControl,
) anyerror!?ResidentOutputs {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return try runResidentImpl(self, null, inputs, allocator, control);
}

fn specializeForInputs(self: *ImportedOnnxSession, inputs: []const Tensor) !*ImportedOnnxSession {
    if (inputs.len != self.input_info.len) return error.InputArityMismatch;
    var key: std.ArrayListUnmanaged(i64) = .empty;
    defer key.deinit(self.allocator);
    for (inputs, self.input_info) |input, info| {
        if (!std.mem.eql(u8, input.name, info.name) or input.dtype != info.dtype or input.shape.len != info.shape.len or input.shape.len > ml.graph.shape.max_rank)
            return error.InvalidTensorShape;
        try key.append(self.allocator, @intCast(input.shape.len));
        for (input.shape, info.shape) |actual, declared| {
            if (actual <= 0 or (declared > 0 and declared != actual)) return error.InvalidTensorShape;
            try key.append(self.allocator, actual);
        }
    }
    for (self.specializations.items, 0..) |entry, i| {
        if (!std.mem.eql(i64, entry.shapes, key.items)) continue;
        // Move a hit to the MRU end without reallocating or copying tensors.
        self.specialization_hits += 1;
        const hit = self.specializations.orderedRemove(i);
        self.specializations.appendAssumeCapacity(hit);
        return hit.session;
    }
    const session = try createSessionWithOptions(self.allocator, self.source_path.?, .metal, .{
        .logical_path = self.logical_source_path,
        .graph_runtime_strategy = self.requested_strategy,
        .shared_backend_ctx = self.shared_backend_ctx,
        .input_shapes = inputs,
        .static_source = self,
        .io = self.io,
    });
    const specialized: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    errdefer specialized.deinit();
    const owned_key = try self.allocator.dupe(i64, key.items);
    errdefer self.allocator.free(owned_key);
    try self.specializations.ensureUnusedCapacity(self.allocator, 1);
    if (self.specializations.items.len == ImportedOnnxSession.max_specializations) {
        const oldest = self.specializations.orderedRemove(0);
        oldest.session.deinit();
        self.allocator.free(oldest.shapes);
    }
    self.specialization_builds += 1;
    self.specializations.appendAssumeCapacity(.{ .shapes = owned_key, .session = specialized });
    return specialized;
}

fn runResidentImpl(
    self: *ImportedOnnxSession,
    host_inputs: ?[]const Tensor,
    resident_inputs: ?[]const ResidentInput,
    allocator: std.mem.Allocator,
    control: ?InferenceExecutionControl,
) !ResidentOutputs {
    _ = self.execution_count.fetchAdd(1, .monotonic);
    if (host_inputs) |inputs| {
        if (inputs.len > 0 and inputs[0].shape.len > 0 and inputs[0].shape[0] > 0)
            self.last_batch.store(@intCast(inputs[0].shape[0]), .monotonic);
    } else if (resident_inputs) |inputs| {
        if (inputs.len > 0) {
            const shape = try inputs[0].backend.tensorShape(inputs[0].value, allocator);
            defer allocator.free(shape);
            if (shape.len > 0 and shape[0] > 0) self.last_batch.store(@intCast(shape[0]), .monotonic);
        }
    }
    if (control) |active| try active.check();
    if (self.source_path != null) {
        @import("antfly_platform").sync.lockYielding(&self.specialization_mutex);
        defer self.specialization_mutex.unlock();
        // Shape metadata is sufficient to select a plan for device inputs;
        // never download resident tensors merely to bind dynamic dimensions.
        const metadata = if (host_inputs == null) try allocator.alloc(Tensor, if (resident_inputs) |inputs| inputs.len else 0) else null;
        var initialized: usize = 0;
        defer if (metadata) |inputs| {
            for (inputs[0..initialized]) |input| allocator.free(input.shape);
            allocator.free(inputs);
        };
        if (metadata) |inputs| {
            if (inputs.len != self.input_info.len) return error.InputArityMismatch;
            for (resident_inputs.?, self.input_info, inputs) |input, info, *meta| {
                try validateResidentInput(self, input);
                meta.* = .{
                    .name = info.name,
                    .dtype = info.dtype,
                    .shape = try input.backend.tensorShape(input.value, allocator),
                    .data = &.{},
                    .allocator = allocator,
                    .owns_data = false,
                    .owns_shape = false,
                };
                initialized += 1;
            }
        }
        const specialized = try specializeForInputs(self, host_inputs orelse metadata.?);
        var outputs = try runResidentImpl(specialized, host_inputs, resident_inputs, allocator, control);
        // The compute context is shared and owned by the parent; returned
        // buffers remain valid even if the shape plan is subsequently evicted.
        outputs.backend = &self.cb;
        return outputs;
    }
    if (self.shared_backend_ctx.workspace) |pool| pool.begin();
    defer if (self.shared_backend_ctx.workspace) |pool| pool.end();
    const input_len = if (host_inputs) |inputs| inputs.len else if (resident_inputs) |inputs| inputs.len else 0;
    if (input_len != self.input_info.len) return error.InputArityMismatch;

    var live_dynamic_count: usize = 0;
    for (self.input_node_ids) |node_id| {
        if (node_id != ml.graph.null_node) live_dynamic_count += 1;
    }

    const dynamic_inputs = try allocator.alloc(RuntimeInput, live_dynamic_count);
    defer allocator.free(dynamic_inputs);

    var imported_count: usize = 0;
    errdefer {
        if (resident_inputs == null) {
            for (dynamic_inputs[0..imported_count]) |ri| self.cb.free(ri.value);
        }
    }

    for (self.input_node_ids, 0..) |node_id, i| {
        if (control) |active| try active.check();
        if (node_id == ml.graph.null_node) continue;
        const value = if (host_inputs) |inputs|
            try self.shared_backend_ctx.importHostTensor(allocator, &inputs[i])
        else if (resident_inputs) |inputs| blk: {
            try validateResidentInput(self, inputs[i]);
            break :blk inputs[i].value;
        } else unreachable;
        dynamic_inputs[imported_count] = .{
            .node_id = node_id,
            .value = value,
        };
        imported_count += 1;
    }

    const runtime_inputs = try allocator.alloc(RuntimeInput, self.static_runtime_inputs.len + dynamic_inputs.len);
    defer allocator.free(runtime_inputs);
    @memcpy(runtime_inputs[0..self.static_runtime_inputs.len], self.static_runtime_inputs);
    @memcpy(runtime_inputs[self.static_runtime_inputs.len..], dynamic_inputs);
    const sdpa_mask = if (host_inputs) |inputs| findSdpaMask(inputs) else null;

    var exec_result = try self.runtime.execute(allocator, &self.graph, .{
        .runtime_inputs = runtime_inputs,
        .sdpa_mask = sdpa_mask,
        .cached_analysis = self.cached_analysis,
        .planned_device_execution = self.shared_backend_ctx.backendType() == .metal,
        .execution_control = control,
    });
    errdefer exec_result.deinit(&self.runtime);
    if (control) |active| try active.check();

    const outputs = exec_result.outputs;
    exec_result.outputs = &.{};
    for (dynamic_inputs[0..imported_count]) |ri| {
        if (resident_inputs == null) self.cb.free(ri.value);
    }
    return .{
        .outputs = outputs,
        .backend = &self.cb,
        .allocator = exec_result.allocator,
    };
}

fn validateResidentInput(self: *ImportedOnnxSession, input: ResidentInput) !void {
    if (input.backend.ptr == self.cb.ptr and input.backend.vtable == self.cb.vtable) return;
    if (input.backend.kind() == .native and self.cb.kind() == .native) return;
    return error.UnsupportedResidentInputBackend;
}

fn findSdpaMask(inputs: []const Tensor) ?[]const i64 {
    for (inputs) |*input| {
        if (!std.mem.eql(u8, input.name, "attention_mask")) continue;
        if (input.dtype != .i64) return null;
        return input.asInt64();
    }
    return null;
}

fn inputInfo(ptr: *anyopaque) []const TensorInfo {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return self.input_info;
}

fn outputInfo(ptr: *anyopaque) []const TensorInfo {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return self.output_info;
}

fn backend(ptr: *anyopaque) BackendType {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    return self.shared_backend_ctx.backendType();
}

fn close(ptr: *anyopaque) void {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    self.deinit();
}

fn validateImportedGraph(graph: *const Graph, stage: []const u8) !void {
    for (graph.nodes.items, 0..) |node, node_id| {
        for (0..node.num_inputs) |input_idx| {
            const input_id = node.inputs[input_idx];
            if (input_id == ml.graph.null_node) {
                std.log.err("onnx graph invalid after {s}: node_id={} op={s} has null input at index {}", .{
                    stage,
                    node_id,
                    @tagName(std.meta.activeTag(node.op)),
                    input_idx,
                });
                return error.InvalidOnnxGraph;
            }
            if (input_id >= node_id) {
                std.log.err("onnx graph invalid after {s}: node_id={} op={s} input_id={} is not topologically earlier", .{
                    stage,
                    node_id,
                    @tagName(std.meta.activeTag(node.op)),
                    input_id,
                });
                return error.InvalidOnnxGraph;
            }
        }
    }
}

fn validateRuntimeShapeBackend(graph: *const Graph, backend_type: BackendType) !void {
    if (backend_type != .native) {
        for (graph.nodes.items, 0..) |node, node_id| {
            const unsupported = switch (node.op) {
                .conv_general => |attrs| attrs.transposed,
                .average_pool => true,
                else => false,
            };
            if (!unsupported) continue;
            std.log.info(
                "imported onnx backend {s} does not support {s} at node_id={}; falling back",
                .{ @tagName(backend_type), @tagName(node.op), node_id },
            );
            return error.UnsupportedOnnxGraphBackendOperation;
        }
    }

    // Native and Metal execute imported Slice and its consumers using runtime
    // dimensions. Other graph backends still require static downstream shapes.
    if (backend_type == .native or backend_type == .metal) return;

    for (graph.nodes.items, 0..) |node, node_id| {
        const attrs = switch (node.op) {
            .slice => |slice_attrs| slice_attrs,
            else => continue,
        };
        if (!attrs.runtime_starts and !attrs.runtime_limits) continue;

        std.log.info(
            "imported onnx backend {s} does not support runtime-bound Slice at node_id={}; falling back",
            .{ @tagName(backend_type), node_id },
        );
        return error.UnsupportedDynamicOnnxGraphBackend;
    }
}

test "runtime-bound ONNX slices admit native and Metal imported graph backends" {
    var graph = Graph.init(std.testing.allocator);
    defer graph.deinit();

    var attrs: ml.graph.node.SliceAttrs = .{};
    attrs.runtime_limits = true;
    _ = try graph.addNode(.{
        .op = .{ .slice = attrs },
        .output_shape = Shape.init(.f32, &.{ 1, -1 }),
    });

    try validateRuntimeShapeBackend(&graph, .native);
    try validateRuntimeShapeBackend(&graph, .metal);
    try std.testing.expectError(error.UnsupportedDynamicOnnxGraphBackend, validateRuntimeShapeBackend(&graph, .wasm));
}
test "imported ConvTranspose selects only the native graph backend" {
    var graph = Graph.init(std.testing.allocator);
    defer graph.deinit();

    var attrs: ml.graph.node.ConvAttrs = .{};
    attrs.transposed = true;
    attrs.num_spatial = 2;
    _ = try graph.addNode(.{
        .op = .{ .conv_general = attrs },
        .output_shape = Shape.init(.f32, &.{ 1, 1, 4, 4 }),
    });

    try validateRuntimeShapeBackend(&graph, .native);
    try std.testing.expectError(error.UnsupportedOnnxGraphBackendOperation, validateRuntimeShapeBackend(&graph, .metal));
    try std.testing.expectError(error.UnsupportedOnnxGraphBackendOperation, validateRuntimeShapeBackend(&graph, .cuda));
    try std.testing.expectError(error.UnsupportedOnnxGraphBackendOperation, validateRuntimeShapeBackend(&graph, .wasm));
}

fn composeNodeIdMaps(
    allocator: std.mem.Allocator,
    prior: []const NodeId,
    next: []const NodeId,
) ![]NodeId {
    const composed = try allocator.alloc(NodeId, prior.len);
    errdefer allocator.free(composed);

    for (prior, 0..) |mid, i| {
        if (mid == ml.graph.null_node or mid >= next.len) {
            composed[i] = ml.graph.null_node;
            continue;
        }
        composed[i] = next[mid];
    }
    return composed;
}

fn buildInputInfo(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    graph: *const Graph,
    input_node_ids: []const NodeId,
) ![]TensorInfo {
    const onnx_model_graph = model.graph() orelse return error.InvalidOnnxGraph;
    const infos = try allocator.alloc(TensorInfo, input_node_ids.len);
    var initialized: usize = 0;
    errdefer {
        for (infos[0..initialized]) |info| {
            allocator.free(info.name);
            allocator.free(info.shape);
        }
        allocator.free(infos);
    }

    var out_idx: usize = 0;
    for (onnx_model_graph.inputs) |input| {
        if (input.name.len == 0 or !model.input_set.contains(input.name)) continue;
        const node_id = input_node_ids[out_idx];
        const shape = if (node_id != ml.graph.null_node) graph.node(node_id).output_shape else Shape.init(.f32, &.{});
        infos[out_idx] = try tensorInfoFromValueOrShape(
            allocator,
            input.name,
            input.type_proto,
            shape,
        );
        initialized += 1;
        out_idx += 1;
    }
    if (out_idx != infos.len) return error.InvalidOnnxGraph;
    return infos;
}

test "composeNodeIdMaps preserves reachable nodes across passes" {
    const allocator = std.testing.allocator;
    const prior = [_]NodeId{ 4, 2, ml.graph.null_node, 1 };
    const next = [_]NodeId{ 9, 7, 5, 3, 1 };

    const composed = try composeNodeIdMaps(allocator, &prior, &next);
    defer allocator.free(composed);

    try std.testing.expectEqualSlices(NodeId, &.{ 1, 5, ml.graph.null_node, 7 }, composed);
}

fn buildOutputInfo(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    graph: *const Graph,
    output_node_ids: []const NodeId,
) ![]TensorInfo {
    const onnx_model_graph = model.graph() orelse return error.InvalidOnnxGraph;
    if (onnx_model_graph.outputs.len != output_node_ids.len) return error.InvalidOnnxGraph;

    const infos = try allocator.alloc(TensorInfo, output_node_ids.len);
    var initialized: usize = 0;
    errdefer {
        for (infos[0..initialized]) |info| {
            allocator.free(info.name);
            allocator.free(info.shape);
        }
        allocator.free(infos);
    }

    for (onnx_model_graph.outputs, output_node_ids, 0..) |output, node_id, i| {
        infos[i] = try tensorInfoFromValueOrShape(
            allocator,
            output.name,
            output.type_proto,
            graph.node(node_id).output_shape,
        );
        initialized += 1;
    }
    return infos;
}

fn buildStaticRuntimeInputs(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    backend_ctx: *SharedBackendContext,
    parameter_names: [][]const u8,
    parameter_node_ids: []const NodeId,
    source: ?*const ImportedOnnxSession,
) ![]RuntimeInput {
    if (parameter_names.len != parameter_node_ids.len) return error.InvalidOnnxGraph;
    const runtime_inputs = try allocator.alloc(RuntimeInput, parameter_names.len);
    var initialized: usize = 0;
    errdefer {
        for (runtime_inputs[0..initialized]) |ri| backend_ctx.computeBackend().free(ri.value);
        allocator.free(runtime_inputs);
    }

    for (parameter_names, parameter_node_ids, 0..) |name, node_id, i| {
        if (source) |parent| {
            var retained: ?ops_mod.CT = null;
            for (parent.static_runtime_inputs, parent.static_names) |input, original_name| {
                if (!std.mem.eql(u8, name, original_name)) continue;
                const dims = try parent.cb.tensorShape(input.value, allocator);
                defer allocator.free(dims);
                const shape = try tensorShapeI32(allocator, dims);
                defer allocator.free(shape);
                retained = try parent.cb.cloneTensorShape(input.value, shape);
                break;
            }
            if (retained) |value| {
                runtime_inputs[i] = .{ .node_id = node_id, .value = value };
                initialized += 1;
                continue;
            }
            return error.MissingSharedOnnxInitializer;
        }
        const init = model.getInitializer(name) orelse return error.MissingWeight;
        if (try maybeDirectStaticTensor(allocator, model, init)) |tensor| {
            runtime_inputs[i] = .{
                .node_id = node_id,
                .value = try backend_ctx.importStaticTensor(allocator, tensor),
            };
            initialized += 1;
            continue;
        }

        const init_dtype = dtypeFromShape(init.shape);
        const init_shape = try shapeSliceFromOwnedShape(allocator, init.shape);
        defer allocator.free(init_shape);
        // Native buffers own their allocations. Load directly into their
        // allocator when the session and the backend share the same budget.
        const owner = if (backend_ctx.workspace) |pool| blk: {
            if (pool.backing.vtable == allocator.vtable and pool.backing.ptr == allocator.ptr)
                break :blk pool.allocator();
            break :blk allocator;
        } else allocator;
        const values = try model.loadInitializerData(owner, name);
        const imported = backend_ctx.importDenseStaticF32(
            owner,
            name,
            init_dtype,
            init_shape,
            values,
        ) catch |err| {
            std.log.err("importDenseStaticF32 failed name={s} dtype={s} shape={any} err={}", .{
                name,
                @tagName(init_dtype),
                init_shape,
                err,
            });
            return err;
        };
        runtime_inputs[i] = .{
            .node_id = node_id,
            .value = imported,
        };
        initialized += 1;
    }

    return runtime_inputs;
}

const RemappedParameters = struct {
    names: [][]const u8,
    node_ids: []NodeId,
};

fn remapModelInputBindings(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    remapped_parameter_names: [][]const u8,
    remapped_parameter_node_ids: []const NodeId,
) ![]NodeId {
    const onnx_model_graph = model.graph() orelse return error.InvalidOnnxGraph;
    const input_count = model.inputCount();
    const input_node_ids = try allocator.alloc(NodeId, input_count);
    var out_idx: usize = 0;

    for (onnx_model_graph.inputs) |input| {
        if (input.name.len == 0 or !model.input_set.contains(input.name)) continue;
        input_node_ids[out_idx] = ml.graph.null_node;

        for (remapped_parameter_names, remapped_parameter_node_ids) |remapped_name, remapped_node_id| {
            if (std.mem.eql(u8, remapped_name, input.name)) {
                input_node_ids[out_idx] = remapped_node_id;
                break;
            }
        }

        out_idx += 1;
    }

    if (out_idx != input_count) {
        allocator.free(input_node_ids);
        return error.InvalidOnnxGraph;
    }
    return input_node_ids;
}

fn filterStaticParameters(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    parameter_names: [][]const u8,
    parameter_node_ids: []const NodeId,
) !RemappedParameters {
    if (parameter_names.len != parameter_node_ids.len) return error.InvalidOnnxGraph;

    var count: usize = 0;
    for (parameter_names) |name| {
        if (!model.input_set.contains(name)) count += 1;
    }

    const names = try allocator.alloc([]const u8, count);
    errdefer allocator.free(names);
    const node_ids = try allocator.alloc(NodeId, count);
    errdefer allocator.free(node_ids);

    var out_idx: usize = 0;
    for (parameter_names, parameter_node_ids) |name, node_id| {
        if (model.input_set.contains(name)) continue;
        names[out_idx] = name;
        node_ids[out_idx] = node_id;
        out_idx += 1;
    }

    return .{ .names = names, .node_ids = node_ids };
}

fn remapReachableParameters(
    allocator: std.mem.Allocator,
    parameter_names: [][]const u8,
    parameter_node_ids: []const NodeId,
    id_map: []const NodeId,
) !RemappedParameters {
    if (parameter_names.len != parameter_node_ids.len) return error.InvalidOnnxGraph;

    var count: usize = 0;
    for (parameter_node_ids) |old_id| {
        if (old_id < id_map.len and id_map[old_id] != ml.graph.null_node) count += 1;
    }

    const names = try allocator.alloc([]const u8, count);
    errdefer allocator.free(names);
    const node_ids = try allocator.alloc(NodeId, count);
    errdefer allocator.free(node_ids);

    var out_idx: usize = 0;
    for (parameter_names, parameter_node_ids) |name, old_id| {
        if (old_id >= id_map.len) continue;
        const new_id = id_map[old_id];
        if (new_id == ml.graph.null_node) continue;
        names[out_idx] = name;
        node_ids[out_idx] = new_id;
        out_idx += 1;
    }

    return .{ .names = names, .node_ids = node_ids };
}

fn maybeDirectStaticTensor(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    init: onnx_graph.InitializerData,
) !?Tensor {
    const dtype = dtypeFromShape(init.shape);
    if (init.shape.rank() != 2) return null;
    if (dtype != .f32 and dtype != .f16 and dtype != .bf16) return null;

    if (init.tensor.raw_data.len > 0) {
        const bytes = try allocator.dupe(u8, init.tensor.raw_data);
        errdefer allocator.free(bytes);
        return .{
            .data = bytes,
            .dtype = dtype,
            .shape = try shapeSliceFromOwnedShape(allocator, init.shape),
            .name = init.name,
            .allocator = allocator,
            .owns_data = true,
            .owns_shape = true,
        };
    }

    if (init.external) |external| {
        const base_dir = model.base_dir orelse return null;
        if (external.location.len == 0) return null;
        if (std.fs.path.isAbsolute(external.location)) return error.InvalidExternalPath;
        if (std.mem.indexOf(u8, external.location, "..") != null) return error.InvalidExternalPath;

        const full_path = try std.fs.path.join(allocator, &.{ base_dir, external.location });
        defer allocator.free(full_path);

        if (external.offset < 0) return error.InvalidExternalOffset;
        const offset: u64 = @intCast(external.offset);
        const len: usize = if (external.length < 0) blk: {
            const size = if (model.external_reader) |source| try source.size(full_path) else try c_file.fileSize(allocator, full_path);
            if (offset > size) return error.ExternalRegionOutOfBounds;
            break :blk @intCast(size - offset);
        } else @intCast(external.length);

        const bytes = if (model.external_reader) |source|
            try source.read(allocator, full_path, @intCast(offset), @intCast(len), std.math.maxInt(usize))
        else
            try c_file.readRegion(allocator, full_path, offset, len);
        errdefer allocator.free(bytes);
        return .{
            .data = bytes,
            .dtype = dtype,
            .shape = try shapeSliceFromOwnedShape(allocator, init.shape),
            .name = init.name,
            .allocator = allocator,
            .owns_data = true,
            .owns_shape = true,
        };
    }

    return null;
}

fn tensorInfoFromValueOrShape(
    allocator: std.mem.Allocator,
    name: []const u8,
    type_proto: ?onnx_graph.proto.TypeProto,
    fallback_shape: Shape,
) !TensorInfo {
    const owned_name = try allocator.dupe(u8, name);
    errdefer allocator.free(owned_name);

    if (type_proto) |tp| {
        if (tp.tensor_type) |tt| {
            const dtype = try onnxDataTypeToBackend(tt.elem_type);
            const dims = if (tt.shape) |shape| try dimsFromTensorShapeProto(allocator, shape) else try allocator.dupe(i64, &.{});
            return .{ .name = owned_name, .dtype = dtype, .shape = dims };
        }
    }

    return .{
        .name = owned_name,
        .dtype = dtypeFromShape(fallback_shape),
        .shape = try shapeSliceFromOwnedShape(allocator, fallback_shape),
    };
}

fn dimsFromTensorShapeProto(
    allocator: std.mem.Allocator,
    shape: onnx_graph.proto.TensorShapeProto,
) ![]i64 {
    const dims = try allocator.alloc(i64, shape.dims.len);
    for (shape.dims, 0..) |dim, i| {
        dims[i] = dim.dim_value orelse -1;
    }
    return dims;
}

fn shapeSliceFromOwnedShape(allocator: std.mem.Allocator, shape: Shape) ![]i64 {
    const rank = shape.rank();
    const dims = try allocator.alloc(i64, rank);
    for (0..rank) |i| dims[i] = shape.dim(@intCast(i));
    return dims;
}

fn shapeSliceFromShape(shape: Shape) []const i64 {
    return shape.dims[0..shape.rank()];
}

fn dtypeFromShape(shape: Shape) DType {
    return switch (shape.dtype) {
        .f32 => .f32,
        .f16 => .f16,
        .bf16 => .bf16,
        .f64 => .f64,
        .i8 => .i8,
        .i16 => .i16,
        .i32 => .i32,
        .i64 => .i64,
        .u8 => .u8,
        .bool_ => .bool_,
    };
}

fn onnxDataTypeToBackend(dtype: onnx_graph.proto.DataType) !DType {
    return switch (dtype) {
        .float32 => .f32,
        .float16 => .f16,
        .bfloat16 => .bf16,
        .float64 => .f64,
        .int8 => .i8,
        .int16 => .i16,
        .int32 => .i32,
        .int64 => .i64,
        .uint8 => .u8,
        .bool_ => .bool_,
        else => error.UnsupportedDType,
    };
}

fn tensorFromNumericValues(
    allocator: std.mem.Allocator,
    name: []const u8,
    dtype: DType,
    shape: []const i64,
    values: []const f32,
) !Tensor {
    return switch (dtype) {
        .f32 => Tensor.initFloat32(allocator, name, shape, values),
        .f64 => blk: {
            const data = try allocator.alloc(f64, values.len);
            defer allocator.free(data);
            for (values, 0..) |value, i| data[i] = value;
            break :blk Tensor.initFloat64(allocator, name, shape, data);
        },
        .i64 => blk: {
            const data = try allocator.alloc(i64, values.len);
            defer allocator.free(data);
            for (values, 0..) |value, i| data[i] = @intFromFloat(@round(value));
            break :blk Tensor.initInt64(allocator, name, shape, data);
        },
        .i16 => blk: {
            const data = try allocator.alloc(i16, values.len);
            defer allocator.free(data);
            for (values, 0..) |value, i| data[i] = @intFromFloat(@round(value));
            break :blk Tensor.initInt16(allocator, name, shape, data);
        },
        .i8 => blk: {
            const data = try allocator.alloc(i8, values.len);
            defer allocator.free(data);
            for (values, 0..) |value, i| data[i] = @intFromFloat(@round(value));
            break :blk Tensor.initInt8(allocator, name, shape, data);
        },
        .i32 => initInt32Tensor(allocator, name, shape, values),
        .u8 => initU8Tensor(allocator, name, shape, values),
        .bool_ => initBoolTensor(allocator, name, shape, values),
        .f16 => initF16Tensor(allocator, name, shape, values),
        .bf16 => initBf16Tensor(allocator, name, shape, values),
    };
}

fn tensorFromExportedData(
    allocator: std.mem.Allocator,
    name: []const u8,
    shape: []const i64,
    exported: @import("../ops/ops.zig").ExportTensorData,
) !Tensor {
    errdefer freeExportedTensorData(allocator, exported);

    return switch (exported.payload) {
        .bytes => |bytes| .{
            .data = bytes,
            .dtype = exported.dtype,
            .shape = try allocator.dupe(i64, shape),
            .name = name,
            .allocator = allocator,
            .owns_data = true,
            .owns_shape = true,
        },
        .quantized_f32 => |quantized| blk: {
            const values = try allocator.alloc(f32, countElements(shape));
            errdefer allocator.free(values);
            try @import("../gguf/quant_codec.zig").dequantizeToFloat32(
                quantized.tensor_type,
                quantized.raw_bytes,
                values,
            );
            defer allocator.free(values);
            defer allocator.free(quantized.raw_bytes);
            defer allocator.free(quantized.shape);
            break :blk Tensor.initFloat32(allocator, name, shape, values);
        },
    };
}

fn freeExportedTensorData(
    allocator: std.mem.Allocator,
    exported: @import("../ops/ops.zig").ExportTensorData,
) void {
    switch (exported.payload) {
        .bytes => |bytes| allocator.free(bytes),
        .quantized_f32 => |quantized| {
            allocator.free(quantized.raw_bytes);
            allocator.free(quantized.shape);
        },
    }
}

fn countElements(shape: []const i64) usize {
    var total: usize = 1;
    for (shape) |dim| total *= @intCast(dim);
    return total;
}

fn initInt32Tensor(
    allocator: std.mem.Allocator,
    name: []const u8,
    shape: []const i64,
    values: []const f32,
) !Tensor {
    const bytes = try allocator.alloc(u8, values.len * @sizeOf(i32));
    errdefer allocator.free(bytes);
    for (values, 0..) |value, i| {
        const casted: i32 = @intFromFloat(@round(value));
        std.mem.writeInt(i32, bytes[i * 4 ..][0..4], casted, .little);
    }
    const owned_shape = try allocator.dupe(i64, shape);
    return .{
        .data = bytes,
        .dtype = .i32,
        .shape = owned_shape,
        .name = name,
        .allocator = allocator,
        .owns_data = true,
        .owns_shape = true,
    };
}

fn initU8Tensor(
    allocator: std.mem.Allocator,
    name: []const u8,
    shape: []const i64,
    values: []const f32,
) !Tensor {
    const bytes = try allocator.alloc(u8, values.len);
    errdefer allocator.free(bytes);
    for (values, 0..) |value, i| {
        const rounded = @round(value);
        const clamped = @max(@as(f32, 0), @min(@as(f32, 255), rounded));
        bytes[i] = @intFromFloat(clamped);
    }
    const owned_shape = try allocator.dupe(i64, shape);
    return .{
        .data = bytes,
        .dtype = .u8,
        .shape = owned_shape,
        .name = name,
        .allocator = allocator,
        .owns_data = true,
        .owns_shape = true,
    };
}

fn initBoolTensor(
    allocator: std.mem.Allocator,
    name: []const u8,
    shape: []const i64,
    values: []const f32,
) !Tensor {
    const bytes = try allocator.alloc(u8, values.len);
    errdefer allocator.free(bytes);
    for (values, 0..) |value, i| bytes[i] = if (@round(value) == 0) 0 else 1;
    const owned_shape = try allocator.dupe(i64, shape);
    return .{
        .data = bytes,
        .dtype = .bool_,
        .shape = owned_shape,
        .name = name,
        .allocator = allocator,
        .owns_data = true,
        .owns_shape = true,
    };
}

fn initF16Tensor(
    allocator: std.mem.Allocator,
    name: []const u8,
    shape: []const i64,
    values: []const f32,
) !Tensor {
    const bytes = try allocator.alloc(u8, values.len * @sizeOf(f16));
    errdefer allocator.free(bytes);
    for (values, 0..) |value, i| {
        const casted: f16 = @floatCast(value);
        const bits: u16 = @bitCast(casted);
        std.mem.writeInt(u16, bytes[i * 2 ..][0..2], bits, .little);
    }
    const owned_shape = try allocator.dupe(i64, shape);
    return .{
        .data = bytes,
        .dtype = .f16,
        .shape = owned_shape,
        .name = name,
        .allocator = allocator,
        .owns_data = true,
        .owns_shape = true,
    };
}

fn initBf16Tensor(
    allocator: std.mem.Allocator,
    name: []const u8,
    shape: []const i64,
    values: []const f32,
) !Tensor {
    const bytes = try allocator.alloc(u8, values.len * @sizeOf(u16));
    errdefer allocator.free(bytes);
    for (values, 0..) |value, i| {
        const bits: u32 = @bitCast(value);
        const bf16_bits: u16 = @truncate(bits >> 16);
        std.mem.writeInt(u16, bytes[i * 2 ..][0..2], bf16_bits, .little);
    }
    const owned_shape = try allocator.dupe(i64, shape);
    return .{
        .data = bytes,
        .dtype = .bf16,
        .shape = owned_shape,
        .name = name,
        .allocator = allocator,
        .owns_data = true,
        .owns_shape = true,
    };
}

fn freeTensorInfoList(allocator: std.mem.Allocator, infos: []TensorInfo) void {
    for (infos) |info| {
        allocator.free(info.name);
        allocator.free(info.shape);
    }
    allocator.free(infos);
}

test "imported onnx session runs simple add model" {
    const allocator = std.testing.allocator;

    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    const bias = try builder.tensorConst(&.{ 0.1, 0.2, 0.3, 0.4 }, Shape.init(.f32, &.{4}));
    const sum = try builder.add(x, bias);
    try graph.markOutput(sum);

    const model_bytes = try onnx_graph.exportGraph(allocator, &graph, .{});
    defer allocator.free(model_bytes);

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = model_bytes });

    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer allocator.free(path);

    var session = try createSessionWithOptions(allocator, path, .native, .{
        .graph_runtime_strategy = .partitioned,
    });
    defer session.close();

    const input = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    var input_tensor = try Tensor.initFloat32(allocator, "x", &.{4}, &input);
    defer input_tensor.deinit();

    var outputs = try session.run(&.{input_tensor}, allocator);
    defer {
        for (outputs) |*tensor| tensor.deinit();
        allocator.free(outputs);
    }

    try std.testing.expectEqual(@as(usize, 1), outputs.len);
    try std.testing.expectEqual(DType.f32, outputs[0].dtype);
    try std.testing.expectEqualSlices(i64, &.{4}, outputs[0].shape);
    const actual = outputs[0].asFloat32();
    const expected = [_]f32{ 1.1, 2.2, 3.3, 4.4 };
    for (expected, actual) |want, got| {
        try std.testing.expectApproxEqAbs(want, got, 1e-5);
    }
}

test "imported Reshape copies dynamic axes before inferring and transposing" {
    const allocator = std.testing.allocator;
    const proto = onnx_graph.proto;
    var input_dims = [_]proto.TensorShapeProto.Dimension{
        .{ .dim_param = "batch" }, .{ .dim_param = "sequence" }, .{ .dim_value = 12 },
    };
    var output_dims = [_]proto.TensorShapeProto.Dimension{
        .{ .dim_value = 2 },          .{ .dim_param = "batch" }, .{ .dim_value = 2 },
        .{ .dim_param = "sequence" }, .{ .dim_value = 3 },
    };
    var inputs = [_]proto.ValueInfoProto{.{
        .name = "x",
        .type_proto = .{ .tensor_type = .{
            .elem_type = .float32,
            .shape = .{ .dims = &input_dims },
        } },
    }};
    var outputs = [_]proto.ValueInfoProto{.{
        .name = "y",
        .type_proto = .{ .tensor_type = .{
            .elem_type = .float32,
            .shape = .{ .dims = &output_dims },
        } },
    }};
    var target_values = [_]i64{ 0, -1, 2, 2, 3 };
    for (&target_values) |*value| value.* = std.mem.nativeToLittle(i64, value.*);
    var target_dims = [_]i64{5};
    var initializers = [_]proto.TensorProto{.{
        .name = "target",
        .dims = &target_dims,
        .data_type = .int64,
        .raw_data = std.mem.sliceAsBytes(&target_values),
    }};
    var reshape_inputs = [_][]const u8{ "x", "target" };
    var reshape_outputs = [_][]const u8{"reshaped"};
    var transpose_inputs = [_][]const u8{"reshaped"};
    var transpose_outputs = [_][]const u8{"y"};
    var perm = [_]i64{ 2, 0, 3, 1, 4 };
    var transpose_attributes = [_]proto.AttributeProto{
        .{ .name = "perm", .ints = &perm, .attr_type = .ints },
    };
    var nodes = [_]proto.NodeProto{
        .{ .op_type = "Reshape", .inputs = &reshape_inputs, .outputs = &reshape_outputs },
        .{ .op_type = "Transpose", .inputs = &transpose_inputs, .outputs = &transpose_outputs, .attributes = &transpose_attributes },
    };
    var opsets = [_]proto.OpsetImport{.{ .domain = "", .version = 14 }};
    const model = proto.ModelProto{
        .ir_version = 7,
        .opset_import = &opsets,
        .graph = .{ .name = "dynamic_reshape", .nodes = &nodes, .inputs = &inputs, .outputs = &outputs, .initializers = &initializers },
    };
    const model_bytes = try onnx_graph.serializeModel(allocator, &model);
    defer allocator.free(model_bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = model_bytes });
    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer allocator.free(path);
    var session = try createSessionWithOptions(allocator, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    for ([_][2]usize{ .{ 1, 5 }, .{ 2, 3 } }) |case| {
        const batch, const sequence = case;
        const count = batch * sequence * 12;
        const values = try allocator.alloc(f32, count);
        defer allocator.free(values);
        for (values, 0..) |*value, index| value.* = @floatFromInt(index);
        const shape = [_]i64{ @intCast(batch), @intCast(sequence), 12 };
        var input = try Tensor.initFloat32(allocator, "x", &shape, values);
        defer input.deinit();
        const actual = try session.run(&.{input}, allocator);
        defer {
            for (actual) |*tensor| tensor.deinit();
            allocator.free(actual);
        }
        try std.testing.expectEqualSlices(i64, &.{ 2, @intCast(batch), 2, @intCast(sequence), 3 }, actual[0].shape);
        for (0..2) |group| {
            for (0..batch) |b| {
                for (0..2) |head| {
                    for (0..sequence) |s| {
                        for (0..3) |d| {
                            const source = (b * sequence + s) * 12 + (group * 2 + head) * 3 + d;
                            const destination = (((group * batch + b) * 2 + head) * sequence + s) * 3 + d;
                            try std.testing.expectEqual(@as(f32, @floatFromInt(source)), actual[0].asFloat32()[destination]);
                        }
                    }
                }
            }
        }
    }
}

test "imported AveragePool preserves local windows and dynamic image dimensions" {
    const allocator = std.testing.allocator;
    const proto = onnx_graph.proto;
    var input_dims = [_]proto.TensorShapeProto.Dimension{
        .{ .dim_param = "batch" },
        .{ .dim_value = 2 },
        .{ .dim_param = "height" },
        .{ .dim_param = "width" },
    };
    var output_dims = [_]proto.TensorShapeProto.Dimension{
        .{ .dim_param = "batch" },
        .{ .dim_value = 2 },
        .{ .dim_param = "pooled_height" },
        .{ .dim_param = "pooled_width" },
    };
    var inputs = [_]proto.ValueInfoProto{.{
        .name = "x",
        .type_proto = .{ .tensor_type = .{
            .elem_type = .float32,
            .shape = .{ .dims = &input_dims },
        } },
    }};
    var outputs = [_]proto.ValueInfoProto{.{
        .name = "y",
        .type_proto = .{ .tensor_type = .{
            .elem_type = .float32,
            .shape = .{ .dims = &output_dims },
        } },
    }};
    var kernel = [_]i64{ 3, 2 };
    var strides = [_]i64{ 3, 2 };
    var attributes = [_]proto.AttributeProto{
        .{ .name = "kernel_shape", .ints = &kernel, .attr_type = .ints },
        .{ .name = "strides", .ints = &strides, .attr_type = .ints },
    };
    var node_inputs = [_][]const u8{"x"};
    var node_outputs = [_][]const u8{"y"};
    var nodes = [_]proto.NodeProto{.{
        .op_type = "AveragePool",
        .inputs = &node_inputs,
        .outputs = &node_outputs,
        .attributes = &attributes,
    }};
    var opsets = [_]proto.OpsetImport{.{ .domain = "", .version = 12 }};
    const model = proto.ModelProto{
        .ir_version = 7,
        .opset_import = &opsets,
        .graph = .{ .name = "local_average_pool", .nodes = &nodes, .inputs = &inputs, .outputs = &outputs },
    };
    const model_bytes = try onnx_graph.serializeModel(allocator, &model);
    defer allocator.free(model_bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = model_bytes });
    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer allocator.free(path);
    var session = try createSessionWithOptions(allocator, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();

    const cases = .{
        .{ .shape = [_]i64{ 1, 2, 3, 4 }, .pooled_shape = [_]i64{ 1, 2, 1, 2 }, .expected = [_]f32{ 4.5, 6.5, 16.5, 18.5 } },
        .{ .shape = [_]i64{ 2, 2, 6, 6 }, .pooled_shape = [_]i64{ 2, 2, 2, 3 }, .expected = [_]f32{
            6.5,   8.5,   10.5,  24.5,  26.5,  28.5,
            42.5,  44.5,  46.5,  60.5,  62.5,  64.5,
            78.5,  80.5,  82.5,  96.5,  98.5,  100.5,
            114.5, 116.5, 118.5, 132.5, 134.5, 136.5,
        } },
    };
    inline for (cases) |case| {
        const input_shape = case.shape;
        const pooled_shape = case.pooled_shape;
        const expected = case.expected;
        const count = case.shape[0] * case.shape[1] * case.shape[2] * case.shape[3];
        var values: [count]f32 = undefined;
        for (&values, 0..) |*value, index| value.* = @floatFromInt(index);
        var input = try Tensor.initFloat32(allocator, "x", &input_shape, &values);
        defer input.deinit();
        var actual = try session.run(&.{input}, allocator);
        defer {
            for (actual) |*tensor| tensor.deinit();
            allocator.free(actual);
        }
        try std.testing.expectEqual(@as(usize, 1), actual.len);
        try std.testing.expectEqualSlices(i64, &pooled_shape, actual[0].shape);
        try std.testing.expectEqualSlices(f32, &expected, actual[0].asFloat32());
    }
}

test "imported AveragePool roundtrip preserves padding divisors alignment and dilation" {
    const allocator = std.testing.allocator;
    const PoolAttrs = ml.graph.node.AveragePoolAttrs;
    var excluded = PoolAttrs{ .num_spatial = 1 };
    excluded.kernel[0] = 3;
    excluded.strides[0] = 2;
    excluded.padding[0][0] = 1;
    var included = excluded;
    included.count_include_pad = true;
    var upper = excluded;
    upper.auto_pad = .same_upper;
    upper.padding[0] = .{ 0, 0 };
    var lower = upper;
    lower.auto_pad = .same_lower;
    var dilated = PoolAttrs{ .num_spatial = 3 };
    for (0..3) |axis| {
        dilated.kernel[axis] = 2;
        dilated.dilations[axis] = 2;
    }
    var volume = @as([27]f32, @splat(0));
    volume[0] = 8;
    volume[26] = 16;
    volume[13] = 999; // A dilated window must not sample its center.
    const Case = struct {
        attrs: PoolAttrs,
        shape: []const i64,
        values: []const f32,
        output_shape: []const i64,
        expected: []const f32,
    };
    const cases = [_]Case{
        .{ .attrs = excluded, .shape = &.{ 1, 1, 4 }, .values = &.{ 1, 3, 5, 7 }, .output_shape = &.{ 1, 1, 2 }, .expected = &.{ 2, 5 } },
        .{ .attrs = included, .shape = &.{ 1, 1, 4 }, .values = &.{ 1, 3, 5, 7 }, .output_shape = &.{ 1, 1, 2 }, .expected = &.{ 4.0 / 3.0, 5 } },
        .{ .attrs = upper, .shape = &.{ 1, 1, 4 }, .values = &.{ 1, 3, 5, 7 }, .output_shape = &.{ 1, 1, 2 }, .expected = &.{ 3, 6 } },
        .{ .attrs = lower, .shape = &.{ 1, 1, 4 }, .values = &.{ 1, 3, 5, 7 }, .output_shape = &.{ 1, 1, 2 }, .expected = &.{ 2, 5 } },
        .{ .attrs = dilated, .shape = &.{ 1, 1, 3, 3, 3 }, .values = &volume, .output_shape = &.{ 1, 1, 1, 1, 1 }, .expected = &.{3} },
    };
    for (cases) |case| {
        var graph = Graph.init(allocator);
        defer graph.deinit();
        var builder = ml.graph.Builder.init(&graph);
        const x = try builder.parameter("x", Shape.init(.f32, case.shape));
        const pooled = try graph.addNode(.{
            .op = .{ .average_pool = case.attrs },
            .output_shape = Shape.init(.f32, case.output_shape),
            .inputs = .{ x, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node },
            .num_inputs = 1,
        });
        try graph.markOutput(pooled);
        const bytes = try onnx_graph.exportGraph(allocator, &graph, .{});
        defer allocator.free(bytes);
        var dir = std.testing.tmpDir(.{});
        defer dir.cleanup();
        try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
        const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
        defer allocator.free(path);
        var session = try createSessionWithOptions(allocator, path, .native, .{ .graph_runtime_strategy = .partitioned });
        defer session.close();
        var input = try Tensor.initFloat32(allocator, "x", case.shape, case.values);
        defer input.deinit();
        var actual = try session.run(&.{input}, allocator);
        defer {
            for (actual) |*tensor| tensor.deinit();
            allocator.free(actual);
        }
        try std.testing.expectEqual(@as(usize, 1), actual.len);
        try std.testing.expectEqualSlices(i64, case.output_shape, actual[0].shape);
        for (case.expected, actual[0].asFloat32()) |expected, value| try std.testing.expectApproxEqAbs(expected, value, 1e-6);
    }
}

test "imported onnx session matches dynamic quantized integer matmul semantics" {
    const allocator = std.testing.allocator;
    const proto = onnx_graph.proto;

    var matrix_dims = [_]proto.TensorShapeProto.Dimension{
        .{ .dim_value = 2 },
        .{ .dim_value = 2 },
    };
    var input_infos = [_]proto.ValueInfoProto{
        .{
            .name = "x",
            .type_proto = .{ .tensor_type = .{
                .elem_type = .float32,
                .shape = .{ .dims = &matrix_dims },
            } },
        },
    };
    var output_infos = [_]proto.ValueInfoProto{
        .{
            .name = "q",
            .type_proto = .{ .tensor_type = .{
                .elem_type = .uint8,
                .shape = .{ .dims = &matrix_dims },
            } },
        },
        .{
            .name = "scale",
            .type_proto = .{ .tensor_type = .{
                .elem_type = .float32,
                .shape = .{ .dims = &.{} },
            } },
        },
        .{
            .name = "zp",
            .type_proto = .{ .tensor_type = .{
                .elem_type = .uint8,
                .shape = .{ .dims = &.{} },
            } },
        },
        .{
            .name = "out",
            .type_proto = .{ .tensor_type = .{
                .elem_type = .float32,
                .shape = .{ .dims = &matrix_dims },
            } },
        },
    };

    const weight_values = [_]i8{ 1, -2, 3, 4 };
    const weight_zero_points = [_]i8{ 0, 0 };
    var weight_dims = [_]i64{ 2, 2 };
    var zero_point_dims = [_]i64{2};
    var initializers = [_]proto.TensorProto{
        .{
            .name = "w",
            .dims = &weight_dims,
            .data_type = .int8,
            .raw_data = std.mem.sliceAsBytes(&weight_values),
        },
        .{
            .name = "wzp",
            .dims = &zero_point_dims,
            .data_type = .int8,
            .raw_data = std.mem.sliceAsBytes(&weight_zero_points),
        },
    };

    var dql_inputs = [_][]const u8{"x"};
    var dql_outputs = [_][]const u8{ "q", "scale", "zp" };
    var mm_inputs = [_][]const u8{ "q", "w", "zp", "wzp" };
    var mm_outputs = [_][]const u8{"mm"};
    var cast_inputs = [_][]const u8{"mm"};
    var cast_outputs = [_][]const u8{"out"};
    var cast_attrs = [_]proto.AttributeProto{
        .{ .name = "to", .i = @backingInt(proto.DataType.float32), .attr_type = .int },
    };
    var nodes = [_]proto.NodeProto{
        .{ .op_type = "DynamicQuantizeLinear", .inputs = &dql_inputs, .outputs = &dql_outputs },
        .{ .op_type = "MatMulInteger", .inputs = &mm_inputs, .outputs = &mm_outputs },
        .{ .op_type = "Cast", .inputs = &cast_inputs, .outputs = &cast_outputs, .attributes = &cast_attrs },
    };
    var opsets = [_]proto.OpsetImport{.{ .domain = "", .version = 12 }};
    const graph_proto = proto.GraphProto{
        .name = "dynamic_quantized_matmul",
        .nodes = &nodes,
        .initializers = &initializers,
        .inputs = &input_infos,
        .outputs = &output_infos,
    };
    const model = proto.ModelProto{
        .ir_version = 7,
        .opset_import = &opsets,
        .graph = graph_proto,
    };
    const model_bytes = try onnx_graph.serializeModel(allocator, &model);
    defer allocator.free(model_bytes);

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = model_bytes });
    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer allocator.free(path);

    var session = try createSessionWithOptions(allocator, path, .native, .{
        .graph_runtime_strategy = .partitioned,
    });
    defer session.close();

    const input = [_]f32{ -2.0, -1.0, 0.0, 1.0 };
    var input_tensor = try Tensor.initFloat32(allocator, "x", &.{ 2, 2 }, &input);
    defer input_tensor.deinit();

    var outputs = try session.run(&.{input_tensor}, allocator);
    defer {
        for (outputs) |*tensor| tensor.deinit();
        allocator.free(outputs);
    }

    try std.testing.expectEqual(@as(usize, 4), outputs.len);
    // Graph outputs preserve their declared integer storage dtype, matching
    // ONNX's DynamicQuantizeLinear contract and the typed intermediate values.
    try std.testing.expectEqual(DType.u8, outputs[0].dtype);
    try std.testing.expectEqualSlices(u8, &.{ 0, 85, 170, 255 }, outputs[0].data);
    try std.testing.expectEqual(DType.f32, outputs[1].dtype);
    try std.testing.expectApproxEqAbs(@as(f32, 0.011764706), outputs[1].asFloat32()[0], 1e-8);
    try std.testing.expectEqual(DType.u8, outputs[2].dtype);
    try std.testing.expectEqualSlices(u8, &.{170}, outputs[2].data);
    try std.testing.expectEqual(DType.f32, outputs[3].dtype);
    try std.testing.expectEqualSlices(f32, &.{ -425.0, 0.0, 255.0, 340.0 }, outputs[3].asFloat32());
}

test "ONNX artifact inspection includes and validates external tensor files" {
    const allocator = std.testing.allocator;

    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const weight = try builder.parameter("weight", Shape.init(.f32, &.{4}));
    try graph.markOutput(weight);
    const values = [_]f32{ 1, 2, 3, 4 };
    const initializer = onnx_graph.ParameterInitializer{
        .name = "weight",
        .shape = Shape.init(.f32, &.{4}),
        .data = .{ .raw_bytes = std.mem.asBytes(&values) },
    };
    var exported = try onnx_graph.exportGraphWithExternalData(
        allocator,
        &graph,
        .{ .parameter_initializers = &.{initializer} },
        "model.data",
    );
    defer exported.deinit(allocator);

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "model.onnx",
        .data = exported.model_bytes,
    });
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "model.data",
        .data = exported.external_data.?.bytes,
    });
    const path = try std.fs.path.join(
        allocator,
        &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" },
    );
    defer allocator.free(path);

    var artifacts = try inspectArtifactSet(allocator, path);
    defer artifacts.deinit();
    try std.testing.expectEqual(@as(usize, 1), artifacts.external_paths.len);
    try std.testing.expectEqual(
        exported.model_bytes.len + exported.external_data.?.bytes.len,
        artifacts.encoded_bytes,
    );

    try dir.dir.deleteFile(std.testing.io, "model.data");
    try std.testing.expectError(error.FileNotFound, inspectArtifactSet(allocator, path));
}

test "imported onnx l2 normalize tail plans to metal without device" {
    const allocator = std.testing.allocator;

    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);

    const batch: i64 = 4;
    const dim: i64 = 768;
    const x = try builder.parameter("projected", Shape.init(.f32, &.{ batch, dim }));
    const squared = try builder.mul(x, x);
    const sum_sq = try builder.reduceSum(squared, &.{1});
    const norm = try builder.sqrt(sum_sq);
    const norm_bc = try graph.addNode(.{
        .op = .{ .broadcast_in_dim = .{
            .target_shape = Shape.init(.f32, &.{ batch, dim }),
            .broadcast_axes = .{ 0, 1, 0, 0, 0, 0, 0, 0 },
            .num_axes = 2,
        } },
        .output_shape = Shape.init(.f32, &.{ batch, dim }),
        .inputs = .{ norm, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node },
        .num_inputs = 1,
    });
    const normalized = try builder.div(x, norm_bc);
    try graph.markOutput(normalized);

    const model_bytes = try onnx_graph.exportGraph(allocator, &graph, .{});
    defer allocator.free(model_bytes);

    var model = try onnx_graph.parseLazyAsModel(allocator, model_bytes);
    defer model.deinit();
    var converted = try model.convertToGraph(allocator);
    defer converted.deinit(allocator);
    var folded = try ConstFoldPass.fold(allocator, &converted.graph);
    defer folded.deinit();
    var fused = try FusePass.fuse(allocator, &folded.graph);
    defer fused.deinit();
    var deduped = try CsePass.eliminate(allocator, &fused.graph);
    defer deduped.deinit();

    try expectNormalizeTailPlansForMetal(&deduped.graph);
}

fn defaultClipclapTextModelPath(allocator: std.mem.Allocator) ![]u8 {
    return defaultClipclapModelPath(allocator, "text_model.onnx");
}

fn defaultClipclapModelPath(allocator: std.mem.Allocator, file_name: []const u8) ![]u8 {
    if (std.c.getenv("ANTFLY_TEST_CLIPCLAP_ONNX_DIR")) |dir| {
        return std.fs.path.join(allocator, &.{ std.mem.span(dir), file_name });
    }
    const home = std.c.getenv("HOME") orelse return error.SkipZigTest;
    const preferred = try std.fs.path.join(allocator, &.{ std.mem.span(home), ".antfly", "models", "antflydb", "clipclap", file_name });
    if (c_file.fileExists(allocator, preferred)) return preferred;
    allocator.free(preferred);
    return std.fs.path.join(allocator, &.{ std.mem.span(home), ".antfly", "inference", "models", "antflydb", "clipclap", file_name });
}

test "imported onnx session executes clipclap text model natively with padded mask" {
    try expectClipclapTextExecution(.native, null);
}

test "imported onnx session executes clipclap text model on metal across graph runtimes" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    for ([_]graph_runtime_mod.Strategy{ .interpreter, .partitioned, .compiled_preferred }) |strategy| {
        try expectClipclapTextExecution(.metal, strategy);
    }
}

fn expectClipclapTextExecution(requested_backend: BackendType, strategy: ?graph_runtime_mod.Strategy) !void {
    const allocator = std.testing.allocator;
    const path = try defaultClipclapTextModelPath(allocator);
    defer allocator.free(path);

    var session = createSessionWithOptions(allocator, path, requested_backend, .{ .graph_runtime_strategy = strategy }) catch |err| switch (err) {
        error.FileNotFound => return error.SkipZigTest,
        else => return err,
    };
    defer session.close();

    const seq_len = 77;
    var input_ids_data: [seq_len]i64 = undefined;
    var attention_mask_data: [seq_len]i64 = undefined;
    @memset(input_ids_data[0..], 1);
    // Pool from a nonzero EOS position, as real CLIP-tokenized text does.
    input_ids_data[0] = 49406;
    input_ids_data[8] = 49407;
    @memset(attention_mask_data[0..], 0);
    @memset(attention_mask_data[0..9], 1);

    var compact_ids: [seq_len]i32 = undefined;
    for (input_ids_data, &compact_ids) |id, *compact| compact.* = @intCast(id);
    // The embedding pipeline uploads compact i32 token IDs. Exercise its
    // identity cast and cross-partition lifetime, alongside native i64 input.
    var input_ids = if (requested_backend == .metal)
        try Tensor.initInt32(allocator, "input_ids", &.{ 1, seq_len }, &compact_ids)
    else
        try Tensor.initInt64(allocator, "input_ids", &.{ 1, seq_len }, &input_ids_data);
    defer input_ids.deinit();
    var attention_mask = try Tensor.initInt64(allocator, "attention_mask", &.{ 1, seq_len }, &attention_mask_data);
    defer attention_mask.deinit();

    var outputs = try session.run(&.{ input_ids, attention_mask }, allocator);
    defer {
        for (outputs) |*tensor| tensor.deinit();
        allocator.free(outputs);
    }

    try std.testing.expect(outputs.len > 0);
    if (std.c.getenv("ANTFLY_TEST_DUMP_CLIPCLAP_OUTPUTS") != null) {
        std.debug.print("clipclap outputs={d}\n", .{outputs.len});
        for (outputs, 0..) |*output, idx| {
            const values = output.asFloat32();
            std.debug.print("  output[{d}] name={s} shape={any} first=", .{ idx, output.name, output.shape });
            for (values[0..@min(values.len, 8)]) |value| {
                std.debug.print("{d:.6} ", .{value});
            }
            std.debug.print("\n", .{});
        }
    }
    try std.testing.expectEqual(DType.f32, outputs[0].dtype);
    try std.testing.expect(outputs[0].elementCount() > 0);
    for (outputs[0].asFloat32()) |value| {
        try std.testing.expect(std.math.isFinite(value));
    }
}

test "imported onnx session loads clipclap audio model natively with cubic resize" {
    const allocator = std.testing.allocator;
    const path = try defaultClipclapModelPath(allocator, "audio_model.onnx");
    defer allocator.free(path);

    var session = createSession(allocator, path, .native) catch |err| switch (err) {
        error.FileNotFound => return error.SkipZigTest,
        else => return err,
    };
    defer session.close();

    const imported: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    var found_input_features = false;
    for (session.inputInfo(), 0..) |info, i| {
        if (!std.mem.eql(u8, info.name, "input_features")) continue;
        found_input_features = true;
        const input_shape = imported.graph.node(imported.input_node_ids[i]).output_shape;
        try std.testing.expect(input_shape.rank() >= 3);
        try std.testing.expectEqual(@as(i64, clipclap_audio_input_frames), input_shape.dim(2));
    }
    try std.testing.expect(found_input_features);
}

test "imported onnx session plans local clipclap text projections and transposes for metal without device" {
    try expectClipclapOnnxPlansForMetal("text_model.onnx", .{
        .require_sdpa = true,
        .require_transpose = true,
        .require_matmul = true,
    });
    try expectClipclapOnnxPlansForMetal("text_projection.onnx", .{
        .require_matmul = true,
    });
}

test "imported onnx session plans local clipclap visual model and projection for metal without device" {
    try expectClipclapOnnxPlansForMetal("visual_model.onnx", .{
        .require_transpose = true,
        .require_matmul = true,
    });
    try expectClipclapOnnxPlansForMetal("visual_projection.onnx", .{
        .require_matmul = true,
    });
}

test "imported onnx session plans local clipclap audio model and projection for metal without device" {
    try expectClipclapOnnxPlansForMetal("audio_model.onnx", .{
        .require_transpose = true,
        .require_matmul = true,
    });
    try expectClipclapOnnxPlansForMetal("audio_projection.onnx", .{
        .require_matmul = true,
    });
}

const ClipclapPlannerExpectations = struct {
    require_sdpa: bool = false,
    require_transpose: bool = false,
    require_matmul: bool = false,
};

fn expectNormalizeTailPlansForMetal(graph: *const Graph) !void {
    const allocator = std.testing.allocator;
    const seeds = try graph_partition.allocTensorDescriptorSeeds(allocator, graph);
    defer allocator.free(seeds);
    try seedF32GraphResidencyForMetal(seeds, graph);

    const caps = [_]graph_partition.Capability{
        .{ .backend = .metal, .priority = 20, .decide = &metal_capabilities.decideMetalEagerGraph },
        .{ .backend = .native, .priority = 0, .decide = &graph_partition.decideNative },
    };
    var diagnostics = graph_partition.CapabilityDiagnostics{};
    var plan = try graph_partition.partitionWithOptions(allocator, graph, &caps, .{
        .tensor_descs = seeds,
        .diagnostics = &diagnostics,
    });
    defer plan.deinit();

    var reduce_count: usize = 0;
    var metal_reduce_count: usize = 0;
    var unary_count: usize = 0;
    var metal_unary_count: usize = 0;
    var broadcast_count: usize = 0;
    var metal_broadcast_count: usize = 0;
    var normalize_binary_count: usize = 0;
    var metal_normalize_binary_count: usize = 0;

    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const node = graph.node(node_id);
        const planned_backend = plan.partitions[plan.node_assignment[node_id]].backend;
        switch (node.op) {
            .reduce_sum, .reduce_mean, .reduce_max => {
                if (!clipclapNodeIsLastDimF32Reduce(graph, node_id)) continue;
                reduce_count += 1;
                if (planned_backend == .metal) metal_reduce_count += 1;
            },
            .sqrt, .rsqrt => {
                if (node.output_shape.dtype != .f32) continue;
                unary_count += 1;
                if (planned_backend == .metal) metal_unary_count += 1;
            },
            .broadcast_in_dim => {
                if (!clipclapNodeIsNormalizeBroadcastTail(graph, node_id)) continue;
                broadcast_count += 1;
                if (planned_backend == .metal) metal_broadcast_count += 1;
            },
            .mul, .div => {
                if (!clipclapNodeConsumesNormalizeBroadcastTail(graph, node_id)) continue;
                normalize_binary_count += 1;
                if (planned_backend == .metal) metal_normalize_binary_count += 1;
            },
            else => {},
        }
    }

    if (reduce_count != metal_reduce_count or
        unary_count != metal_unary_count or
        broadcast_count != metal_broadcast_count or
        normalize_binary_count != metal_normalize_binary_count)
    {
        dumpNormalizePlannerMismatches(graph, &plan, seeds);
    }
    try std.testing.expect(reduce_count > 0);
    try std.testing.expect(unary_count > 0);
    try std.testing.expect(broadcast_count > 0);
    try std.testing.expect(normalize_binary_count > 0);
    try std.testing.expectEqual(reduce_count, metal_reduce_count);
    try std.testing.expectEqual(unary_count, metal_unary_count);
    try std.testing.expectEqual(broadcast_count, metal_broadcast_count);
    try std.testing.expectEqual(normalize_binary_count, metal_normalize_binary_count);
    try std.testing.expectEqual(@as(usize, 0), diagnostics.count(.missing_quant_kernel));
}

fn expectClipclapOnnxPlansForMetal(file_name: []const u8, expectations: ClipclapPlannerExpectations) !void {
    const allocator = std.testing.allocator;
    const path = try defaultClipclapModelPath(allocator, file_name);
    defer allocator.free(path);

    const model_bytes = c_file.readFileMax(allocator, path, max_onnx_model_bytes) catch |err| switch (err) {
        error.FileNotFound => return error.SkipZigTest,
        else => return err,
    };
    defer allocator.free(model_bytes);

    const model_dir = std.fs.path.dirname(path) orelse ".";
    var model = try onnx_graph.parseLazyAsModelWithBaseDir(allocator, model_bytes, model_dir);
    defer model.deinit();

    var clipclap_dim_overrides: onnx_graph.DimOverrides = .empty;
    defer clipclap_dim_overrides.deinit(allocator);
    var use_clipclap_dim_overrides = false;
    if (shouldSpecializeClipclapAudioInputTime(path)) {
        try clipclap_dim_overrides.put(allocator, "time", clipclap_audio_input_frames);
        use_clipclap_dim_overrides = true;
    }
    if (shouldSpecializeClipclapTextInputShape(path)) {
        try clipclap_dim_overrides.put(allocator, "batch_size", clipclap_text_batch);
        try clipclap_dim_overrides.put(allocator, "sequence_length", clipclap_text_sequence_length);
        use_clipclap_dim_overrides = true;
    }
    const dim_overrides: ?*const onnx_graph.DimOverrides = if (use_clipclap_dim_overrides) &clipclap_dim_overrides else null;

    var converted = try model.convertToGraphWithDims(allocator, dim_overrides);
    defer converted.deinit(allocator);
    var folded = try ConstFoldPass.fold(allocator, &converted.graph);
    defer folded.deinit();
    var fused = try FusePass.fuse(allocator, &folded.graph);
    defer fused.deinit();
    var deduped = try CsePass.eliminate(allocator, &fused.graph);
    defer deduped.deinit();
    specializeGraphDynamicDimsForPlanner(&deduped.graph, 1);

    const graph = &deduped.graph;
    const seeds = try graph_partition.allocTensorDescriptorSeeds(allocator, graph);
    defer allocator.free(seeds);
    try seedF32GraphResidencyForMetal(seeds, graph);

    const caps = [_]graph_partition.Capability{
        .{ .backend = .metal, .priority = 20, .decide = &metal_capabilities.decideMetalEagerGraph },
        .{ .backend = .native, .priority = 0, .decide = &graph_partition.decideNative },
    };
    var diagnostics = graph_partition.CapabilityDiagnostics{};
    var plan = try graph_partition.partitionWithOptions(allocator, graph, &caps, .{
        .tensor_descs = seeds,
        .diagnostics = &diagnostics,
    });
    defer plan.deinit();

    var sdpa_count: usize = 0;
    var metal_sdpa_count: usize = 0;
    var transpose_count: usize = 0;
    var metal_transpose_count: usize = 0;
    var matmul_count: usize = 0;
    var metal_matmul_count: usize = 0;
    var equal_binary_count: usize = 0;
    var metal_equal_binary_count: usize = 0;
    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const node = graph.node(node_id);
        const planned_backend = plan.partitions[plan.node_assignment[node_id]].backend;
        switch (node.op) {
            .fused_sdpa => {
                sdpa_count += 1;
                if (planned_backend == .metal) {
                    metal_sdpa_count += 1;
                    try std.testing.expectEqual(operator_plan.Operator.attention_flash, plan.operatorPlanForNode(node_id).?.operator());
                }
            },
            .transpose => {
                if (node.output_shape.dtype != .f32) continue;
                transpose_count += 1;
                if (planned_backend == .metal) metal_transpose_count += 1;
            },
            .dot_general, .fused_linear, .fused_linear_no_bias => {
                if (node.output_shape.dtype != .f32) continue;
                matmul_count += 1;
                if (planned_backend == .metal) metal_matmul_count += 1;
            },
            .add, .mul, .sub, .div, .less_than, .fused_elem_add, .fused_elem_multiply => {
                if (!clipclapNodeHasEqualSizeF32BinaryInputs(graph, node_id)) continue;
                equal_binary_count += 1;
                if (planned_backend == .metal) metal_equal_binary_count += 1;
            },
            else => {},
        }
    }

    if (expectations.require_sdpa) try std.testing.expect(sdpa_count > 0);
    if (expectations.require_transpose) try std.testing.expect(transpose_count > 0);
    if (expectations.require_matmul) try std.testing.expect(matmul_count > 0);
    if (sdpa_count != metal_sdpa_count or
        transpose_count != metal_transpose_count or
        matmul_count != metal_matmul_count or
        equal_binary_count != metal_equal_binary_count)
    {
        dumpClipclapPlannerMismatches(file_name, graph, &plan, seeds);
    }
    try std.testing.expectEqual(sdpa_count, metal_sdpa_count);
    try std.testing.expectEqual(transpose_count, metal_transpose_count);
    try std.testing.expectEqual(matmul_count, metal_matmul_count);
    try std.testing.expectEqual(equal_binary_count, metal_equal_binary_count);
    try std.testing.expectEqual(@as(usize, 0), diagnostics.count(.missing_quant_kernel));
}

fn clipclapNodeHasEqualSizeF32BinaryInputs(graph: *const Graph, node_id: NodeId) bool {
    const node = graph.node(node_id);
    if (node.output_shape.dtype != .f32) return false;
    const inputs = node.getInputs();
    if (inputs.len < 2) return false;
    if (inputs[0] == ml.graph.null_node or inputs[1] == ml.graph.null_node) return false;
    const lhs_shape = graph.node(inputs[0]).output_shape;
    const rhs_shape = graph.node(inputs[1]).output_shape;
    if (lhs_shape.dtype != .f32 or rhs_shape.dtype != .f32) return false;
    const lhs_elems = lhs_shape.numElements() orelse return false;
    const rhs_elems = rhs_shape.numElements() orelse return false;
    const out_elems = node.output_shape.numElements() orelse return false;
    return lhs_elems > 0 and lhs_elems == rhs_elems and lhs_elems == out_elems;
}

fn clipclapNodeIsLastDimF32Reduce(graph: *const Graph, node_id: NodeId) bool {
    const node = graph.node(node_id);
    if (node.output_shape.dtype != .f32) return false;
    const attrs = switch (node.op) {
        .reduce_sum, .reduce_mean, .reduce_max => |attrs| attrs,
        else => return false,
    };
    if (attrs.num_axes != 1) return false;
    const inputs = node.getInputs();
    if (inputs.len == 0 or inputs[0] == ml.graph.null_node) return false;
    const input_shape = graph.node(inputs[0]).output_shape;
    if (input_shape.dtype != .f32 or input_shape.rank() == 0) return false;
    return attrs.axes[0] == input_shape.rank() - 1;
}

fn clipclapNodeIsNormalizeBroadcastTail(graph: *const Graph, node_id: NodeId) bool {
    const node = graph.node(node_id);
    const attrs = switch (node.op) {
        .broadcast_in_dim => |attrs| attrs,
        else => return false,
    };
    if (node.output_shape.dtype != .f32) return false;
    const inputs = node.getInputs();
    if (inputs.len == 0 or inputs[0] == ml.graph.null_node) return false;
    const input_shape = graph.node(inputs[0]).output_shape;
    const output_shape = node.output_shape;
    const rank = output_shape.rank();
    if (rank == 0 or input_shape.rank() != rank or attrs.num_axes != rank) return false;
    for (0..rank) |axis| {
        if (attrs.broadcast_axes[axis] != axis) return false;
        const in_dim = input_shape.dim(@intCast(axis));
        const out_dim = output_shape.dim(@intCast(axis));
        if (in_dim <= 0 or out_dim <= 0) return false;
        if (axis == rank - 1) {
            if (in_dim != 1 or out_dim <= 1) return false;
        } else if (in_dim != out_dim) return false;
    }
    return true;
}

fn clipclapNodeConsumesNormalizeBroadcastTail(graph: *const Graph, node_id: NodeId) bool {
    const node = graph.node(node_id);
    if (node.output_shape.dtype != .f32) return false;
    switch (node.op) {
        .mul, .div => {},
        else => return false,
    }
    for (node.getInputs()) |input_id| {
        if (input_id == ml.graph.null_node) continue;
        if (clipclapNodeIsNormalizeBroadcastTail(graph, input_id)) return true;
    }
    return false;
}

fn dumpClipclapPlannerMismatches(
    file_name: []const u8,
    graph: *const Graph,
    plan: *const graph_partition.PartitionPlan,
    seeds: []const ?graph_contracts.TensorDesc,
) void {
    std.debug.print("clipclap metal planner mismatches for {s}\n", .{file_name});
    var printed: usize = 0;
    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const node = graph.node(node_id);
        const planned_backend = plan.partitions[plan.node_assignment[node_id]].backend;
        const interesting = switch (node.op) {
            .fused_sdpa, .transpose, .dot_general, .fused_linear, .fused_linear_no_bias => node.output_shape.dtype == .f32,
            .reduce_sum, .reduce_mean, .reduce_max => clipclapNodeIsLastDimF32Reduce(graph, node_id),
            .sqrt, .rsqrt => node.output_shape.dtype == .f32,
            .broadcast_in_dim => clipclapNodeIsNormalizeBroadcastTail(graph, node_id),
            .mul, .div => clipclapNodeConsumesNormalizeBroadcastTail(graph, node_id) or clipclapNodeHasEqualSizeF32BinaryInputs(graph, node_id),
            .add, .sub, .less_than, .fused_elem_add, .fused_elem_multiply => clipclapNodeHasEqualSizeF32BinaryInputs(graph, node_id),
            else => false,
        };
        if (!interesting or planned_backend == .metal) continue;
        const decision = metal_capabilities.decideMetalEagerGraph(.{
            .graph = graph,
            .node_id = node_id,
            .op = node.op,
            .tensor_descs = seeds,
        });
        std.debug.print("  node={d} op={s} backend={s} reason={s} shape={any}\n", .{
            node_id,
            @tagName(std.meta.activeTag(node.op)),
            @tagName(planned_backend),
            @tagName(decision.reason),
            node.output_shape,
        });
        printed += 1;
        if (printed >= 16) break;
    }
}

fn dumpNormalizePlannerMismatches(
    graph: *const Graph,
    plan: *const graph_partition.PartitionPlan,
    seeds: []const ?graph_contracts.TensorDesc,
) void {
    std.debug.print("normalize tail metal planner mismatches\n", .{});
    var printed: usize = 0;
    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const node = graph.node(node_id);
        const planned_backend = plan.partitions[plan.node_assignment[node_id]].backend;
        const interesting = switch (node.op) {
            .reduce_sum, .reduce_mean, .reduce_max => clipclapNodeIsLastDimF32Reduce(graph, node_id),
            .sqrt, .rsqrt => node.output_shape.dtype == .f32,
            .broadcast_in_dim => clipclapNodeIsNormalizeBroadcastTail(graph, node_id),
            .mul, .div => clipclapNodeConsumesNormalizeBroadcastTail(graph, node_id),
            else => false,
        };
        if (!interesting or planned_backend == .metal) continue;
        const decision = metal_capabilities.decideMetalEagerGraph(.{
            .graph = graph,
            .node_id = node_id,
            .op = node.op,
            .tensor_descs = seeds,
        });
        std.debug.print("  node={d} op={s} backend={s} reason={s} shape={any}\n", .{
            node_id,
            @tagName(std.meta.activeTag(node.op)),
            @tagName(planned_backend),
            @tagName(decision.reason),
            node.output_shape,
        });
        printed += 1;
        if (printed >= 16) break;
    }
}

fn seedF32GraphResidencyForMetal(seeds: []?graph_contracts.TensorDesc, graph: *const Graph) !void {
    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const shape = graph.node(node_id).output_shape;
        if (shape.dtype != .f32) continue;
        var desc = graph_contracts.TensorDesc.init(shape, .metal_buffer);
        desc.resident_backend = .metal;
        try graph_partition.seedTensorDescriptor(seeds, graph, node_id, desc);
    }
}

fn specializeGraphDynamicDimsForPlanner(graph: *Graph, fallback_dim: i64) void {
    std.debug.assert(fallback_dim > 0);
    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const node = graph.nodeMut(node_id);
        specializeShapeDynamicDimsForPlanner(&node.output_shape, fallback_dim);
        switch (node.op) {
            .reshape => |*attrs| specializeShapeDynamicDimsForPlanner(&attrs.new_shape, fallback_dim),
            .broadcast_in_dim => |*attrs| specializeShapeDynamicDimsForPlanner(&attrs.target_shape, fallback_dim),
            .fused_sdpa => |*attrs| specializeSdpaAttrsForPlanner(graph, node_id, attrs),
            else => {},
        }
    }
    reconcileDotGeneralPlannerShapes(graph);
}

fn specializeShapeDynamicDimsForPlanner(shape: *ml.graph.Shape, fallback_dim: i64) void {
    for (0..shape.rank()) |axis| {
        if (shape.dims[axis] >= 0) continue;
        shape.dims[axis] = if (shape.bounds[axis] > 0) @min(shape.bounds[axis], fallback_dim) else fallback_dim;
        shape.bounds[axis] = 0;
    }
}

fn specializeSdpaAttrsForPlanner(graph: *const Graph, node_id: NodeId, attrs: *ml.graph.node.AttentionAttrs) void {
    const node = graph.node(node_id);
    if (node.num_inputs < 3) return;
    const q_shape = graph.node(node.inputs[0]).output_shape;
    const k_shape = graph.node(node.inputs[1]).output_shape;

    if (q_shape.rank() == 4) {
        const batch = positivePlannerDim(q_shape, 0) orelse return;
        const num_heads = positivePlannerDim(q_shape, 1) orelse return;
        const seq_len = positivePlannerDim(q_shape, 2) orelse return;
        const head_dim = positivePlannerDim(q_shape, 3) orelse return;
        attrs.batch = @intCast(batch);
        attrs.num_heads = @intCast(num_heads);
        attrs.seq_len = @intCast(seq_len);
        attrs.head_dim = @intCast(head_dim);
        if (k_shape.rank() == 4) {
            if (positivePlannerDim(k_shape, 1)) |num_kv_heads| attrs.num_kv_heads = @intCast(num_kv_heads);
            if (positivePlannerDim(k_shape, 2)) |kv_seq_len| attrs.kv_seq_len = @intCast(kv_seq_len);
        }
        return;
    }

    if (q_shape.rank() == 3) {
        const bh = positivePlannerDim(q_shape, 0) orelse return;
        const seq_len = positivePlannerDim(q_shape, 1) orelse return;
        const head_dim = positivePlannerDim(q_shape, 2) orelse return;
        const num_heads = if (attrs.num_heads > 0) attrs.num_heads else 1;
        attrs.num_heads = num_heads;
        attrs.batch = @intCast(@max(@as(usize, 1), bh / num_heads));
        attrs.seq_len = @intCast(seq_len);
        attrs.head_dim = @intCast(head_dim);
        if (k_shape.rank() == 3) {
            if (positivePlannerDim(k_shape, 1)) |kv_seq_len| attrs.kv_seq_len = @intCast(kv_seq_len);
        }
    }
}

fn positivePlannerDim(shape: ml.graph.Shape, axis: u8) ?usize {
    if (axis >= shape.rank()) return null;
    const dim = shape.dim(axis);
    if (dim <= 0) return null;
    return @intCast(dim);
}

fn reconcileDotGeneralPlannerShapes(graph: *Graph) void {
    for (0..graph.nodeCount()) |idx| {
        const node_id: NodeId = @intCast(idx);
        const node = graph.node(node_id);
        const attrs = switch (node.op) {
            .dot_general => |attrs| attrs,
            else => continue,
        };
        if (attrs.num_batch != 0 or attrs.num_contracting != 1 or node.num_inputs < 2) continue;

        const lhs_id = node.inputs[0];
        const rhs_id = node.inputs[1];
        if (lhs_id == ml.graph.null_node or rhs_id == ml.graph.null_node) continue;
        const lhs_shape = graph.node(lhs_id).output_shape;
        const rhs_shape = graph.node(rhs_id).output_shape;
        if (lhs_shape.rank() != 2 or rhs_shape.rank() != 2) continue;

        const lhs_axis = attrs.lhs_contracting[0];
        const rhs_axis = attrs.rhs_contracting[0];
        if (lhs_axis >= lhs_shape.rank() or rhs_axis >= rhs_shape.rank()) continue;
        const rhs_dim = rhs_shape.dim(rhs_axis);
        if (rhs_dim <= 0 or lhs_shape.dim(lhs_axis) == rhs_dim) continue;
        setPlannerShapeDim(graph, lhs_id, lhs_axis, rhs_dim);
    }
}

fn setPlannerShapeDim(graph: *Graph, node_id: NodeId, axis: u8, dim: i64) void {
    const node = graph.nodeMut(node_id);
    if (axis >= node.output_shape.rank()) return;
    node.output_shape.dims[axis] = dim;
    switch (node.op) {
        .reshape => |*attrs| {
            if (axis < attrs.new_shape.rank()) attrs.new_shape.dims[axis] = dim;
        },
        .broadcast_in_dim => |*attrs| {
            if (axis < attrs.target_shape.rank()) attrs.target_shape.dims[axis] = dim;
        },
        else => {},
    }
}

test "findSdpaMask returns borrowed attention_mask input" {
    const allocator = std.testing.allocator;
    const mask = [_]i64{ 1, 1, 0, 0 };
    var attention_mask = try Tensor.initInt64(allocator, "attention_mask", &.{ 1, 4 }, &mask);
    defer attention_mask.deinit();
    const token_ids = [_]i64{ 10, 11, 0, 0 };
    var input_ids = try Tensor.initInt64(allocator, "input_ids", &.{ 1, 4 }, &token_ids);
    defer input_ids.deinit();

    const found = findSdpaMask(&.{ input_ids, attention_mask }).?;
    try std.testing.expectEqualSlices(i64, &mask, found);
}

test "imported ONNX preserves integer input storage on CPU and Metal" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var weights = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer weights.lazy_weights.deinit(a);
    var metal = try MetalCompute.init(a, &weights, null);
    defer metal.deinit();
    var native_weights = WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    var native = NativeCompute.init(a, &native_weights, null);
    defer native.deinit();
    inline for (.{ i8, i16, i32, i64, u8 }) |T| {
        const values = [_]T{ if (T == i64) 9007199254740993 else std.math.maxInt(T), std.math.minInt(T) };
        const tensor = Tensor{ .name = "input", .data = @constCast(std.mem.sliceAsBytes(&values)), .dtype = @field(@import("tensor.zig").DType, @typeName(T)), .shape = &.{ 1, 2 }, .allocator = a, .owns_data = false, .owns_shape = false };
        for ([_]bool{ false, true }) |gpu| {
            const cb = if (gpu) metal.computeBackend() else native.computeBackend();
            const ct = if (gpu) try importMetalTensor(a, &metal, &tensor) else try native.importHostTensor(&tensor);
            defer cb.free(ct);
            const raw = (try cb.exportTensorData(ct, a)).?;
            defer a.free(raw.payload.bytes);
            try std.testing.expectEqual(tensor.dtype, raw.dtype);
            try std.testing.expectEqualSlices(u8, tensor.data, raw.payload.bytes);
        }
    }
}

test "imported ONNX Metal shape cache shares weights and survives eviction" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ -1, 32 }));
    const bias = try builder.parameter("bias", Shape.init(.f32, &.{32}));
    const sum = try builder.add(x, bias);
    try graph.markOutput(sum);
    const bias_values = @as([32]f32, @splat(2));
    const bytes = try onnx_graph.exportGraph(allocator, &graph, .{ .parameter_initializers = &.{.{ .name = "bias", .shape = Shape.init(.f32, &.{32}), .data = .{ .f32 = &bias_values } }} });
    defer allocator.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer allocator.free(path);
    var session = try createSessionWithOptions(allocator, path, .metal, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    const parent: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    try std.testing.expect(parent.source_path != null);
    // A new shape must keep working even after an atomic model replacement.
    // The cache owns a compact immutable graph, not a path to reload later.
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = "replaced model" });
    var template = try onnx_graph.parseLazyAsModel(allocator, parent.shape_template.?);
    defer template.deinit();
    try std.testing.expectEqual(@as(usize, 0), template.getInitializer("bias").?.tensor.raw_data.len);
    try std.testing.expectEqual(@as(usize, 1), parent.static_runtime_inputs.len);
    // Revisit a cached shape, exceed capacity, then revisit the evicted shape.
    for ([_]usize{ 1, 2, 1, 3, 4, 5, 1 }, 0..) |batch, iteration| {
        const values = try allocator.alloc(f32, batch * 32);
        defer allocator.free(values);
        @memset(values, @floatFromInt(iteration));
        var input = try Tensor.initFloat32(allocator, "x", &.{ @intCast(batch), 32 }, values);
        defer input.deinit();
        var outputs = try session.run(&.{input}, allocator);
        defer {
            for (outputs) |*output| output.deinit();
            allocator.free(outputs);
        }
        for (outputs[0].asFloat32()) |value| try std.testing.expectEqual(@as(f32, @floatFromInt(iteration)) + 2, value);
        try std.testing.expect(parent.specializations.items.len <= ImportedOnnxSession.max_specializations);
        const child = parent.specializations.items[parent.specializations.items.len - 1].session;
        try std.testing.expectEqual(parent.shared_backend_ctx, child.shared_backend_ctx);
        try std.testing.expectEqual(@as(usize, 1), child.static_runtime_inputs.len);
        // Runtime.init returns by value: the mesh must retain a heap-stable
        // fallback backend, not an address in its initializer's stack frame.
        try std.testing.expectEqual(&child.runtime.fallback_native.?.backend, child.runtime.mesh.?.device(1).?.backend);
        const transfer = @import("../graph/multi_executor.zig").transferTensor;
        const fallback = &child.runtime.fallback_native.?.backend;
        const exact = (try parent.cb.fromInt32Shape(&.{ 16777217, -16777217 }, &.{2})) orelse return error.TestUnexpectedResult;
        defer parent.cb.free(exact);
        const host = try transfer(allocator, exact, &parent.cb, fallback);
        defer fallback.free(host);
        const roundtrip = try transfer(allocator, host, fallback, &parent.cb);
        defer parent.cb.free(roundtrip);
        const exported = (try parent.cb.exportTensorData(roundtrip, allocator)) orelse return error.TestUnexpectedResult;
        defer allocator.free(exported.payload.bytes);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&[_]i32{ 16777217, -16777217 }), exported.payload.bytes);
        const resident = try parent.shared_backend_ctx.importHostTensor(allocator, &input);
        defer parent.cb.free(resident);
        var resident_outputs = try runResidentImpl(parent, null, &.{.{ .value = resident, .backend = &parent.cb }}, allocator, null);
        defer resident_outputs.deinit();
        const result = try parent.cb.toFloat32(resident_outputs.outputs[0], allocator);
        defer allocator.free(result);
        try std.testing.expectEqualSlices(f32, outputs[0].asFloat32(), result);
    }
}

test "imported onnx bound source preserves logical filename shape hints" {
    const a = std.testing.allocator;
    const proto = onnx_graph.proto;
    var dims = [_]proto.TensorShapeProto.Dimension{ .{ .dim_param = "batch_size" }, .{ .dim_param = "sequence_length" } };
    var inputs = [_]proto.ValueInfoProto{.{ .name = "x", .type_proto = .{ .tensor_type = .{ .elem_type = .float32, .shape = .{ .dims = &dims } } } }};
    var outputs = [_]proto.ValueInfoProto{.{ .name = "y", .type_proto = .{ .tensor_type = .{ .elem_type = .float32, .shape = .{ .dims = &dims } } } }};
    var node_inputs = [_][]const u8{"x"};
    var node_outputs = [_][]const u8{"y"};
    var nodes = [_]proto.NodeProto{.{ .op_type = "Identity", .inputs = &node_inputs, .outputs = &node_outputs }};
    var opsets = [_]proto.OpsetImport{.{ .domain = "", .version = 14 }};
    const model = proto.ModelProto{ .ir_version = 7, .opset_import = &opsets, .graph = .{ .name = "symbolic", .nodes = &nodes, .inputs = &inputs, .outputs = &outputs } };
    const bytes = try onnx_graph.serializeModel(a, &model);
    defer a.free(bytes);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "blob", .data = bytes });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "blob", a);
    defer a.free(path);
    const session = try createSessionWithOptions(a, path, .native, .{ .logical_path = "text_model.onnx" });
    defer session.close();
    const implementation: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const shape = implementation.graph.node(implementation.input_node_ids[0]).output_shape;
    try std.testing.expectEqualSlices(i64, &.{ 1, 77 }, shape.dims[0..shape.rank()]);
    const input_values: [77]f32 = @splat(1);
    var input = try Tensor.initFloat32(a, "x", &.{ 1, 77 }, &input_values);
    defer input.deinit();
    const actual = try session.run(&.{input}, a);
    defer {
        for (actual) |*tensor| tensor.deinit();
        a.free(actual);
    }
    try std.testing.expectEqualSlices(f32, &input_values, actual[0].asFloat32());
}

fn retainedOnnxTensorAllocationScenario(a: std.mem.Allocator, model: *onnx_graph.Model, init: onnx_graph.InitializerData) !void {
    var tensor = (try maybeDirectStaticTensor(a, model, init)) orelse return error.TestUnexpectedResult;
    defer tensor.deinit();
    try std.testing.expectEqual(@as(usize, 32), tensor.asFloat32().len);
}

test "retained ONNX tensor ownership unwinds allocation failures after reading data" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const input = try builder.parameter("input", Shape.init(.f32, &.{ 4, 8 }));
    const weight = try builder.parameter("weight", Shape.init(.f32, &.{ 4, 8 }));
    try graph.markOutput(try builder.add(input, weight));
    const values: [32]f32 = @splat(1);
    const options = onnx_graph.ExportOptions{ .parameter_initializers = &.{.{ .name = "weight", .shape = Shape.init(.f32, &.{ 4, 8 }), .data = .{ .raw_bytes = std.mem.asBytes(&values) } }} };
    var exported = try onnx_graph.exportGraphWithExternalData(a, &graph, options, "data");
    defer exported.deinit(a);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "data", .data = exported.external_data.?.bytes });
    const file = try tmp.dir.openFile(io, "data", .{});
    defer file.close(io);
    const Context = struct {
        file: std.Io.File,
        fn open(raw: *anyopaque, _: []const u8) !onnx_graph.tensor.ExternalDataReader.OpenedFile {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .file = self.file, .io = std.testing.io, .size = 128 };
        }
    };
    var context = Context{ .file = file };
    const inline_bytes = try onnx_graph.exportGraph(a, &graph, options);
    defer a.free(inline_bytes);
    for ([_][]const u8{ exported.model_bytes, inline_bytes }) |bytes| {
        var model = try onnx_graph.parseLazyAsModelWithBaseDir(a, bytes, "/not-a-real-model");
        defer model.deinit();
        model.external_reader = .{ .context = &context, .open_fn = Context.open };
        const init = model.getInitializer("weight") orelse return error.MissingWeight;
        try @import("antfly_platform").allocator.checkAllAllocationFailures(a, retainedOnnxTensorAllocationScenario, .{ &model, init });
    }
}

test "retained ONNX integer shape constants and templates consume captured handles" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const proto = onnx_graph.proto;
    var input_dims = [_]proto.TensorShapeProto.Dimension{.{ .dim_value = 4 }};
    var inputs = [_]proto.ValueInfoProto{.{ .name = "input", .type_proto = .{ .tensor_type = .{ .elem_type = .float32, .shape = .{ .dims = &input_dims } } } }};
    var outputs = [_]proto.ValueInfoProto{.{ .name = "output", .type_proto = inputs[0].type_proto }};
    var shape_dims = [_]i64{1};
    var external = [_]proto.ExternalDataEntry{ .{ .key = "location", .value = "shape.data" }, .{ .key = "length", .value = "8" } };
    var constants = [_]proto.TensorProto{.{ .name = "shape", .dims = &shape_dims, .data_type = .int64, .data_location = .external, .external_data = &external }};
    var node_inputs = [_][]const u8{ "input", "shape" };
    var node_outputs = [_][]const u8{"output"};
    var nodes = [_]proto.NodeProto{.{ .op_type = "Reshape", .inputs = &node_inputs, .outputs = &node_outputs }};
    var opsets = [_]proto.OpsetImport{.{ .domain = "", .version = 14 }};
    const bytes = try onnx_graph.serializeModel(a, &.{ .ir_version = 7, .opset_import = &opsets, .graph = .{ .name = "shape-reader", .nodes = &nodes, .initializers = &constants, .inputs = &inputs, .outputs = &outputs } });
    defer a.free(bytes);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const selected_shape: i64 = 4;
    const other_shape: i64 = 2;
    try tmp.dir.writeFile(io, .{ .sub_path = "graph.onnx", .data = bytes });
    try tmp.dir.writeFile(io, .{ .sub_path = "selected", .data = std.mem.asBytes(&selected_shape) });
    try tmp.dir.writeFile(io, .{ .sub_path = "shape.data", .data = std.mem.asBytes(&other_shape) });
    const path = try tmp.dir.realPathFileAlloc(io, "graph.onnx", a);
    defer a.free(path);
    const session = blk: {
        const graph_file = try tmp.dir.openFile(io, "graph.onnx", .{});
        defer graph_file.close(io);
        const shape_file = try tmp.dir.openFile(io, "selected", .{});
        defer shape_file.close(io);
        const Context = struct {
            graph: std.Io.File,
            shape: std.Io.File,
            graph_size: u64,
            fn open(raw: *anyopaque, name: []const u8) !onnx_graph.tensor.ExternalDataReader.OpenedFile {
                const self: *@This() = @ptrCast(@alignCast(raw));
                const is_graph = std.mem.endsWith(u8, name, "graph.onnx");
                return .{ .file = if (is_graph) self.graph else self.shape, .io = std.testing.io, .size = if (is_graph) self.graph_size else 8 };
            }
        };
        var context = Context{ .graph = graph_file, .shape = shape_file, .graph_size = bytes.len };
        const reader = onnx_graph.tensor.ExternalDataReader{ .context = &context, .open_fn = Context.open };
        var model = try onnx_graph.parseLazyAsModelWithBaseDir(a, bytes, std.fs.path.dirname(path));
        defer model.deinit();
        model.external_reader = reader;
        const template = try snapshotShapeTemplate(a, &model);
        defer a.free(template);
        var frozen = try onnx_graph.parseLazyAsModelWithBaseDir(a, template, null);
        defer frozen.deinit();
        const shape = frozen.getInitializer("shape") orelse return error.MissingWeight;
        try std.testing.expect(!shape.tensor.isExternal());
        try std.testing.expectEqualSlices(u8, std.mem.asBytes(&selected_shape), shape.tensor.raw_data);
        break :blk try createSessionWithOptions(a, path, .native, .{ .external_reader = reader });
    };
    defer session.close();
    var input = try Tensor.initFloat32(a, "input", &.{4}, &.{ 1, 2, 3, 4 });
    defer input.deinit();
    const actual = try session.run(&.{input}, a);
    defer {
        for (actual) |*output| output.deinit();
        a.free(actual);
    }
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, actual[0].asFloat32());
}

fn shapeSnapshotAllocationScenario(a: std.mem.Allocator, model: *onnx_graph.Model) !void {
    const bytes = try snapshotShapeTemplate(a, model);
    defer a.free(bytes);
    // Inject failures into snapshot construction, not the verification parser.
    var snapshot = try onnx_graph.parseLazyAsModel(std.testing.allocator, bytes);
    defer snapshot.deinit();
    const shape = snapshot.getInitializer("shape") orelse return error.MissingWeight;
    try std.testing.expectEqual(@as(usize, 8), shape.tensor.raw_data.len);
    try std.testing.expectEqual(@as(i64, 4), std.mem.readInt(i64, shape.tensor.raw_data[0..8], .little));
}

test "retained ONNX shape snapshot propagates reader failures" {
    const a = std.testing.allocator;
    const proto = onnx_graph.proto;
    var shape_dims = [_]i64{1};
    var external = [_]proto.ExternalDataEntry{ .{ .key = "location", .value = "shape.data" }, .{ .key = "length", .value = "8" } };
    var constants = [_]proto.TensorProto{.{ .name = "shape", .dims = &shape_dims, .data_type = .int64, .data_location = .external, .external_data = &external }};
    var input_dims = [_]proto.TensorShapeProto.Dimension{.{ .dim_param = "N" }};
    var output_dims = [_]proto.TensorShapeProto.Dimension{.{ .dim_value = 4 }};
    var inputs = [_]proto.ValueInfoProto{.{ .name = "input", .type_proto = .{ .tensor_type = .{ .elem_type = .float32, .shape = .{ .dims = &input_dims } } } }};
    var outputs = [_]proto.ValueInfoProto{.{ .name = "output", .type_proto = .{ .tensor_type = .{ .elem_type = .float32, .shape = .{ .dims = &output_dims } } } }};
    var ni = [_][]const u8{ "input", "shape" };
    var no = [_][]const u8{"output"};
    var nodes = [_]proto.NodeProto{.{ .op_type = "Reshape", .inputs = &ni, .outputs = &no }};
    var opsets = [_]proto.OpsetImport{.{ .domain = "", .version = 14 }};
    const bytes = try onnx_graph.serializeModel(a, &.{ .ir_version = 7, .opset_import = &opsets, .graph = .{ .name = "failed-shape", .nodes = &nodes, .initializers = &constants, .inputs = &inputs, .outputs = &outputs } });
    defer a.free(bytes);
    var model = try onnx_graph.parseLazyAsModelWithBaseDir(a, bytes, "/selected");
    defer model.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const value: i64 = 4;
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "shape.data", .data = std.mem.asBytes(&value) });
    const file = try tmp.dir.openFile(std.testing.io, "shape.data", .{});
    defer file.close(std.testing.io);
    const Context = struct {
        file: std.Io.File,
        failure: ?anyerror = null,
        fn open(raw: *anyopaque, _: []const u8) !onnx_graph.tensor.ExternalDataReader.OpenedFile {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.failure) |err| return err;
            return .{ .file = self.file, .io = std.testing.io, .size = 8 };
        }
    };
    var context = Context{ .file = file };
    model.external_reader = .{ .context = &context, .open_fn = Context.open };
    for ([_]anyerror{ error.OutOfMemory, error.Canceled, error.ModelArtifactsChanging, error.ChecksumMismatch, error.ReadFailed }) |err| {
        context.failure = err;
        try std.testing.expectError(err, snapshotShapeTemplate(a, &model));
    }
    context.failure = null;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, shapeSnapshotAllocationScenario, .{&model});

    // Unused external initializers remain optional and do not perform IO.
    context.failure = error.ReadFailed;
    const unused_bytes = try onnx_graph.serializeModel(a, &.{ .ir_version = 7, .graph = .{ .name = "unused-shape", .initializers = &constants, .inputs = &inputs, .outputs = &inputs } });
    defer a.free(unused_bytes);
    var unused_model = try onnx_graph.parseLazyAsModelWithBaseDir(a, unused_bytes, "/selected");
    defer unused_model.deinit();
    unused_model.external_reader = model.external_reader;
    const unused = try snapshotShapeTemplate(a, &unused_model);
    defer a.free(unused);
}

// Optional NCHW conformance and warm latency fixture. Reference files
// contain little-endian dense f32 values, with one probability per pixel.
test "native detector ONNX conformance" {
    const a = @import("antfly_platform").allocator.processAllocator(std.heap.smp_allocator);
    const env = @import("antfly_platform").env;
    const path = env.getenv("ANTFLY_PROFILE_DB_MODEL") orelse return error.SkipZigTest;
    // Exercise the Io-aware serving path. The sync fallback has no
    // parallel executor on platforms without the Linux kernel pool.
    var workers = std.Io.Threaded.init(a, .{});
    defer workers.deinit();
    var session = try createSessionWithOptions(a, path, .native, .{ .io = workers.io() });
    defer session.close();
    const buf = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, env.getenv("ANTFLY_PROFILE_DB_INPUT") orelse return error.MissingInput, a, .limited(4 * 1024 * 1024));
    defer a.free(buf);
    const expected = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, env.getenv("ANTFLY_PROFILE_DB_REF") orelse return error.MissingReference, a, .limited(4 * 1024 * 1024));
    defer a.free(expected);
    try std.testing.expectEqual(3 * 512 * 384 * 4, buf.len);
    try std.testing.expectEqual(512 * 384 * 4, expected.len);
    var input = try Tensor.initFloat32(a, "x", &.{ 1, 3, 512, 384 }, @alignCast(std.mem.bytesAsSlice(f32, buf)));
    defer input.deinit();
    const threshold: f32 = if (env.getenv("ANTFLY_PROFILE_DB_THRESHOLD")) |t| try std.fmt.parseFloat(f32, t) else 0.3;
    if (!std.math.isFinite(threshold) or threshold <= 0 or threshold >= 1) return error.InvalidThreshold;
    for (0..16) |idx| {
        const start = std.Io.Clock.awake.now(std.testing.io);
        const outputs = try session.run(&.{input}, a);
        defer {
            for (outputs) |*out| out.deinit();
            a.free(outputs);
        }
        const ns = start.durationTo(std.Io.Clock.awake.now(std.testing.io)).toNanoseconds();
        var diff: f32 = 0;
        var flips: usize = 0;
        try std.testing.expectEqual(1, outputs.len);
        try std.testing.expectEqual(512 * 384, outputs[0].asFloat32().len);
        for (outputs[0].asFloat32(), std.mem.bytesAsSlice(f32, expected)) |actual, want| {
            try std.testing.expect(std.math.isFinite(actual) and std.math.isFinite(want));
            diff = @max(diff, @abs(actual - want));
            flips += @intFromBool((actual > threshold) != (want > threshold));
        }
        if (!std.mem.eql(u8, buf, std.mem.sliceAsBytes(input.asFloat32()))) return error.ModifiedInput;
        if (!(diff < 0.0001)) std.debug.print("max diff {d}, flips {d}\n", .{ diff, flips });
        try std.testing.expect(diff < 0.0001);
        try std.testing.expectEqual(0, flips);
        std.debug.print("DB run {d} ns {d} diff {d} flips {d}\n", .{ idx, ns, diff, flips });
    }
}
