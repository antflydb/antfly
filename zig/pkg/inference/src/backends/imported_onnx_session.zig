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
const antfly_platform = @import("antfly_platform");
const build_options = @import("build_options");
const ml = @import("ml");
const onnx_graph = @import("onnx_graph");
const c_file = @import("../util/c_file.zig");
const native_mod = if (build_options.enable_native) @import("../ops/native_compute.zig") else struct {};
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
const executable_mod = @import("../execution/executable.zig");
const prepared_mod = @import("../execution/prepared_invocation.zig");
const storage_admission = @import("../execution/storage_admission.zig");
const graph_runtime_mod = executable_mod.runtime_module;
const onnx_projection_pack = @import("onnx_projection_pack.zig");
const ModelProgram = @import("../execution/program.zig").ModelProgram;
const ProgramBinding = @import("../execution/program.zig").Binding;

const NativeCompute = if (build_options.enable_native) native_mod.NativeCompute else opaque {};
const WeightStore = if (build_options.enable_native) native_mod.WeightStore else opaque {};
const RuntimeInput = graph_interpreter.RuntimeInput;
const Graph = ml.graph.Graph;
const Shape = ml.graph.Shape;
const NodeId = ml.graph.NodeId;
const Pipeline = ml.graph.passes.pipeline.Pipeline;
const max_onnx_model_bytes = 2 * 1024 * 1024 * 1024;
const MetalCompute = if (build_options.enable_metal) metal_compute_mod.MetalCompute else opaque {};
const clipclap_audio_input_frames: i64 = 1001;
const clipclap_text_batch: i64 = 1;
const clipclap_text_sequence_length: i64 = 77;

fn shouldSpecializeClipclapAudioInputTime(path: []const u8) bool {
    const base = std.fs.path.basename(path);
    return std.mem.eql(u8, base, "audio_model.onnx");
}

fn shouldSpecializeClipclapTextInputShape(path: []const u8) bool {
    const base = std.fs.path.basename(path);
    return std.mem.eql(u8, base, "text_model.onnx");
}

// Compatibility export for callers retaining shared contexts across stages.
pub const SharedBackendContext = @import("compute_context.zig").SharedBackendContext;
const tensorShapeI32 = @import("compute_context.zig").tensorShapeI32;
const importMetalTensor = @import("compute_context.zig").importMetalTensor;

pub const ImportedOnnxSession = struct {
    model_lifetime: Session.ModelLifetime,
    allocator: std.mem.Allocator,
    program: ModelProgram,
    input_node_ids: []NodeId,
    input_info: []TensorInfo,
    output_info: []TensorInfo,
    static_runtime_inputs: []RuntimeInput,
    static_names: [][]const u8 = &.{},
    shared_backend_ctx: *SharedBackendContext,
    cb: @import("../ops/ops.zig").ComputeBackend,
    executable: executable_mod.Executable,
    source_path: ?[]u8 = null,
    logical_source_path: ?[]u8 = null,
    shape_template: ?[]u8 = null,
    packed_projections: onnx_projection_pack.Registry = .{},
    cache_branch: bool = false,
    cached_encoder_shape_only: bool = false,
    requested_strategy: graph_runtime_mod.Strategy = .interpreter,
    io: ?std.Io = null,
    specialization_mutex: std.atomic.Mutex = .unlocked,
    shape_key: ?[]i64 = null,
    execution_count: std.atomic.Value(u64) = .init(0),
    last_batch: std.atomic.Value(u64) = .init(0),
    specializations: @import("../execution/specialization_cache.zig").Cache([]const i64, Specialization, Specialization.keyOf, Specialization.equal) = .init(max_specializations),
    const Specialization = struct {
        shapes: []i64,
        session: *ImportedOnnxSession,
        fn keyOf(self: @This()) []const i64 {
            return self.shapes;
        }
        fn equal(a: []const i64, b: []const i64) bool {
            return std.mem.eql(i64, a, b);
        }
    };
    const max_specializations = 4;

    pub fn deinit(self: *ImportedOnnxSession) void {
        self.deinitWithCleanup(.{ .outside_execution = true });
    }
    pub fn deinitWithCleanup(self: *ImportedOnnxSession, cleanup: @import("../execution/cleanup_context.zig").Context) void {
        self.model_lifetime.releaseWithCleanup(cleanup);
    }

    fn destroy(self: *ImportedOnnxSession) void {
        self.destroyWithCleanup(.{ .outside_execution = true });
    }
    fn destroyWithCleanup(self: *ImportedOnnxSession, cleanup: @import("../execution/cleanup_context.zig").Context) void {
        self.model_lifetime.discardUnpublishedFinalResources();
        for (self.specializations.entries.items) |entry| {
            entry.session.deinitWithCleanup(cleanup);
        }
        self.specializations.deinit(self.allocator);
        if (self.shape_key) |key| self.allocator.free(key);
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

        // Captures/executors retire before releasing initializer addresses.
        self.executable.deinitWithCleanup(cleanup);
        self.packed_projections.deinit(self.allocator, &self.cb, cleanup);
        for (self.static_runtime_inputs) |ri| self.cb.freeWithCleanup(ri.value, cleanup);
        self.allocator.free(self.static_runtime_inputs);
        for (self.static_names) |name| self.allocator.free(name);
        self.allocator.free(self.static_names);
        self.allocator.free(self.input_node_ids);
        self.program.deinit();

        self.shared_backend_ctx.releaseWithCleanup(cleanup);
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
    const boolean = try cacheBranchBinding(&model, null);
    var converted = try model.convertToGraphWithBindings(allocator, dim_overrides, null, boolean);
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
    try collectShapeTemplateReferences(scratch, graph, &referenced);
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

fn collectShapeTemplateReferences(allocator: std.mem.Allocator, graph: onnx_graph.proto.GraphProto, names: *std.StringHashMapUnmanaged(void)) !void {
    for (graph.nodes) |node| {
        for (node.inputs) |name| try names.put(allocator, name, {});
        for (node.attributes) |attribute| {
            if (attribute.g) |body| try collectShapeTemplateReferences(allocator, body, names);
            for (attribute.graphs) |body| try collectShapeTemplateReferences(allocator, body, names);
        }
    }
    for (graph.outputs) |output| try names.put(allocator, output.name, {});
}

const cache_branch_name = "use_cache_branch";

/// The cached selector is bound on the top-level graph. Every other subgraph
/// can execute, including lexical captures inside a nested If or Loop.
fn cachedEncoderUsesOnlyShape(graph: *const onnx_graph.GraphProto) bool {
    var found_cache_branch = false;
    return graphUsesOnlyEncoderShape(graph, &found_cache_branch) and found_cache_branch;
}

fn graphUsesOnlyEncoderShape(graph: *const onnx_graph.GraphProto, top_level_cache: ?*bool) bool {
    const encoder = "encoder_hidden_states";
    for (graph.outputs) |output| if (std.mem.eql(u8, output.name, encoder)) return false;
    for (graph.nodes) |node| {
        for (node.inputs) |input| {
            if (!std.mem.eql(u8, input, encoder)) continue;
            // Both operators fold to constants once the input dimensions bind.
            if (node.inputs.len != 1 or node.domain.len != 0 or
                !(std.mem.eql(u8, node.op_type, "Shape") or std.mem.eql(u8, node.op_type, "Size"))) return false;
        }
        const cached = top_level_cache != null and std.mem.eql(u8, node.op_type, "If") and node.domain.len == 0 and
            node.inputs.len == 1 and std.mem.eql(u8, node.inputs[0], cache_branch_name);
        var saw_then = false;
        for (node.attributes) |*attr| {
            if (attr.g) |*nested| {
                if (cached) {
                    if (std.mem.eql(u8, attr.name, "else_branch")) continue;
                    if (!std.mem.eql(u8, attr.name, "then_branch") or saw_then) return false;
                    saw_then = true;
                }
                if (!graphUsesOnlyEncoderShape(nested, null)) return false;
            }
            for (attr.graphs) |*nested| if (!graphUsesOnlyEncoderShape(nested, null)) return false;
        }
        if (cached) {
            if (!saw_then) return false;
            top_level_cache.?.* = true;
        }
    }
    return true;
}

test "cached ONNX decoder retires shape-only nested captures and retains payload users" {
    const proto = onnx_graph.proto;
    var encoder = [_][]const u8{"encoder_hidden_states"};
    var selector = [_][]const u8{cache_branch_name};
    var fresh_nodes = [_]proto.NodeProto{.{ .op_type = "Identity", .inputs = &encoder }};
    var inner_nodes = [_]proto.NodeProto{.{ .op_type = "Size", .inputs = &encoder }};
    var inner = [_]proto.AttributeProto{.{ .name = "body", .g = .{ .nodes = &inner_nodes } }};
    var nested = [_]proto.NodeProto{.{ .op_type = "Loop", .attributes = &inner }};
    var branches = [_]proto.AttributeProto{
        .{ .name = "then_branch", .g = .{ .nodes = &nested } },
        .{ .name = "else_branch", .g = .{ .nodes = &fresh_nodes } },
    };
    var nodes = [_]proto.NodeProto{.{ .op_type = "If", .inputs = &selector, .attributes = &branches }};
    const graph = proto.GraphProto{ .nodes = &nodes };
    try std.testing.expect(cachedEncoderUsesOnlyShape(&graph));
    inner_nodes[0].op_type = "Identity";
    try std.testing.expect(!cachedEncoderUsesOnlyShape(&graph));
    inner_nodes[0].op_type = "Shape";
    inner_nodes[0].domain = "vendor";
    try std.testing.expect(!cachedEncoderUsesOnlyShape(&graph));
    inner_nodes[0].domain = "";
    var outputs = [_]proto.ValueInfoProto{.{ .name = encoder[0] }};
    inner[0].g.?.outputs = &outputs;
    try std.testing.expect(!cachedEncoderUsesOnlyShape(&graph));
}

/// Only the declared ONNX decoder control is specialized. A runtime data
/// condition cannot be bound by a shape-only or resident-only caller.
fn cacheBranchBinding(model: *onnx_graph.Model, inputs: ?session_mod.ShapeInputs) !?onnx_graph.Model.BooleanBinding {
    const graph = model.graph() orelse return null;
    for (graph.nodes) |node| {
        if (!std.mem.eql(u8, node.op_type, "If") or node.inputs.len != 1 or !std.mem.eql(u8, node.inputs[0], cache_branch_name)) continue;
        if (!model.input_set.contains(cache_branch_name)) return null;
        return .{ .name = cache_branch_name, .value = if (inputs) |actual| try cacheBranchValue(actual) else false };
    }
    return null;
}

fn cacheBranchValue(inputs: session_mod.ShapeInputs) !bool {
    for (0..inputs.len()) |index| {
        if (!std.mem.eql(u8, inputs.get(index).name, cache_branch_name)) continue;
        const host = switch (inputs) {
            .tensors => |values| values[index],
            .stage_inputs => |stage| switch (stage.values[index]) {
                .host => |value| value,
                .resident => return error.MissingOnnxCacheBranch,
            },
            else => return error.MissingOnnxCacheBranch,
        };
        if (host.dtype != .bool_ or host.data.len != 1 or host.data[0] > 1 or host.shape.len > 1 or
            (host.shape.len == 1 and host.shape[0] != 1)) return error.InvalidOnnxCacheBranch;
        return host.data[0] == 1;
    }
    return error.MissingOnnxCacheBranch;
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
    /// Observe native backend-owner allocations from construction.
    observe_native_allocations: bool = false,
    dim_overrides: ?*const onnx_graph.DimOverrides = null,
    /// Internal shape-plan construction. Weight handles are retained from the
    /// source session, so cached shapes never duplicate the model's weights.
    input_shapes: ?session_mod.ShapeInputs = null,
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
        for (0..inputs.len()) |index| {
            const input = inputs.get(index);
            try concrete_inputs.put(allocator, input.name, Shape.init(std.meta.stringToEnum(ml.graph.DType, @tagName(input.dtype)) orelse return error.UnsupportedTensorType, input.shape));
        }
    }
    const boolean = try cacheBranchBinding(&model, options.input_shapes);
    var converted = try model.convertWithFusion(allocator, dim_overrides, if (options.input_shapes != null) &concrete_inputs else null, boolean, requested_backend == .native);
    errdefer converted.deinit(allocator);
    var parameter_names_arena = std.heap.ArenaAllocator.init(allocator);
    defer parameter_names_arena.deinit();
    if (options.static_source) |parent| {
        try parent.packed_projections.rewrite(allocator, parameter_names_arena.allocator(), &model, &converted);
    }
    const pack_projections = options.static_source == null and requested_backend == .cuda and
        @import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_CUDA_GRAPH_PACK_STATIC_PROJECTIONS");
    var projection_plan = if (pack_projections)
        try onnx_projection_pack.Plan.init(allocator, &model, &converted.graph)
    else
        onnx_projection_pack.Plan{};
    defer projection_plan.deinit(allocator);

    var bindings: std.ArrayListUnmanaged(ProgramBinding) = .empty;
    defer bindings.deinit(allocator);
    for (converted.parameter_names, converted.graph.parameters.items) |name, node_id| {
        try bindings.append(allocator, .{ .name = name, .node_id = node_id, .kind = if (model.input_set.contains(name)) .input else .weight });
    }
    const model_graph = model.graph() orelse return error.InvalidOnnxGraph;
    for (model_graph.outputs, converted.output_ids) |output, node_id| {
        try bindings.append(allocator, .{ .name = output.name, .node_id = node_id, .kind = .output });
    }
    var program = try ModelProgram.init(allocator, &converted.graph, bindings.items);
    var program_owned = true;
    errdefer if (program_owned) program.deinit();
    try validateImportedGraph(&program.graph, "shared_preparation");
    if (requested_backend == .native and try @import("../graph/native_image_fusion.zig").run(allocator, &program.graph)) {
        const analysis = try graph_interpreter.CachedAnalysis.compute(allocator, &program.graph);
        program.analysis.deinit(allocator);
        program.analysis = analysis;
    }
    try validateRuntimeShapeBackend(&program.graph, requested_backend);

    const remapped_params = try remapReachableParameters(
        allocator,
        converted.parameter_names,
        converted.graph.parameters.items,
        program.id_map,
    );
    defer {
        allocator.free(remapped_params.names);
        allocator.free(remapped_params.node_ids);
    }

    converted.graph.deinit();
    converted.graph = Graph.init(allocator);

    const graph = program.graph;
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

    const owned_input_ids = try allocator.dupe(NodeId, input_node_ids);
    errdefer allocator.free(owned_input_ids);
    const shared_backend = if (options.shared_backend_ctx) |shared| shared.retain() else try SharedBackendContext.initWithOptions(allocator, requested_backend, options.io, .{ .observe_native_allocations = options.observe_native_allocations });
    errdefer shared_backend.release();
    self.* = .{
        .model_lifetime = .{ .owner = self, .destroy_fn = close, .destroy_with_boundary_fn = closeWithBoundary },
        .allocator = allocator,
        .program = program,
        .input_node_ids = owned_input_ids,
        .cache_branch = boolean != null,
        .cached_encoder_shape_only = boolean != null and cachedEncoderUsesOnlyShape(model.graph() orelse return error.InvalidOnnxGraph),
        .input_info = undefined,
        .output_info = undefined,
        .static_runtime_inputs = undefined,
        .shared_backend_ctx = shared_backend,
        .cb = undefined,
        .executable = undefined,
    };
    try self.model_lifetime.prepareFinalResources();
    errdefer self.model_lifetime.discardUnpublishedFinalResources();
    program_owned = false;
    errdefer self.program.deinit();

    self.cb = self.shared_backend_ctx.computeBackend();
    var construction_operation: @import("../execution/backend_operation.zig").Scope = undefined;
    try @import("../execution/backend_operation.zig").enterInto(&self.cb, &self.program.graph, null, .managed, &construction_operation);
    var construction_succeeded = false;
    var construction_active = true;
    defer if (construction_active) {
        if (construction_succeeded) construction_operation.finish() catch @import("antfly_platform").inference_process_supervisor.restartWorker() else construction_operation.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    };
    self.io = options.io;
    self.requested_strategy = options.graph_runtime_strategy orelse graph_runtime_mod.strategyFromEnv();
    if ((requested_backend == .native or requested_backend == .metal or requested_backend == .cuda) and options.graph_runtime_strategy == null and
        @import("antfly_platform").env.getenv("ANTFLY_GRAPH_RUNTIME") == null and
        @import("antfly_platform").env.getenv("ANTFLY_ONNX_GRAPH_RUNTIME") == null)
        // Short imported decoder steps benefit from the low setup cost of
        // native primitives. Respect explicit strategy choices above.
        self.requested_strategy = if (requested_backend == .native and boolean != null) .interpreter else .compiled_preferred;
    if ((requested_backend == .native or requested_backend == .metal or requested_backend == .cuda) and options.input_shapes == null) {
        for (self.input_node_ids) |node_id| {
            if (node_id == ml.graph.null_node) continue;
            const shape = self.program.graph.node(node_id).output_shape;
            for (shape.dims[0..shape.rank()]) |dim| {
                if (dim < 0) {
                    self.source_path = try allocator.dupe(u8, onnx_path);
                    break;
                }
            }
            if (self.source_path != null) break;
        }
    }
    if (boolean != null and options.static_source == null and self.source_path == null) self.source_path = try allocator.dupe(u8, onnx_path);
    errdefer if (self.source_path) |path| allocator.free(path);
    if (self.source_path != null) self.logical_source_path = try allocator.dupe(u8, logical_path);
    errdefer if (self.logical_source_path) |path| allocator.free(path);
    if (requested_backend == .cuda and self.requested_strategy == .interpreter and self.source_path == null) {
        for (self.program.graph.nodes.items, 0..) |node, id| {
            if (!@import("../graph/cuda_capabilities.zig").decide(.{ .graph = &self.program.graph, .node_id = @intCast(id), .op = node.op }).can_execute)
                return error.UnsupportedOnnxGraphBackendOperation;
        }
    }
    self.input_info = buildInputInfo(allocator, &model, &self.program.graph, self.input_node_ids) catch |err| {
        if (err != error.OutOfMemory) std.log.err("buildInputInfo failed: {}", .{err});
        return err;
    };
    errdefer freeTensorInfoList(allocator, self.input_info);

    self.output_info = buildOutputInfo(allocator, &model, &self.program.graph, self.program.graph.outputs.items) catch |err| {
        if (err != error.OutOfMemory) std.log.err("buildOutputInfo failed: {} outputs={} converted_outputs={}", .{
            err,
            if (model.graph()) |g| g.outputs.len else 0,
            self.program.graph.outputs.items.len,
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
    if (comptime build_options.enable_cuda) {
        if (options.shared_backend_ctx == null and self.shared_backend_ctx.ctx == .cuda)
            try self.shared_backend_ctx.ctx.cuda.enableGraphBlas(hasDenseGraphProjections(&self.program.graph));
    }
    self.static_runtime_inputs = buildStaticRuntimeInputs(
        allocator,
        &model,
        self.shared_backend_ctx,
        static_params.names,
        static_params.node_ids,
        options.static_source,
        construction_operation.token(),
    ) catch |err| {
        std.log.err("buildStaticRuntimeInputs failed: {}", .{err});
        return err;
    };
    errdefer {
        for (self.static_runtime_inputs) |ri| self.cb.free(ri.value);
        allocator.free(self.static_runtime_inputs);
    }

    errdefer self.packed_projections.deinit(allocator, &self.cb, .{ .outside_execution = true });
    if (self.source_path != null and pack_projections) {
        try self.packed_projections.import(allocator, &model, &projection_plan, self.shared_backend_ctx, construction_operation.token());
    }
    const immutable_facts = try immutableRouteBindings(allocator, self.static_runtime_inputs, self.input_node_ids, &self.cb);
    defer allocator.free(immutable_facts);
    // With no static SDK values left to transfer, executable construction
    // owns only CPU graph metadata. Literal staging now describes immutable
    // geometry; its live-frame gate belongs to proof and actual receiving.
    // End the managed phase before independent metadata exclusion, exactly as
    // for the existing literal-free constructor. Static model inputs keep the
    // original operation and compatibility floor through ownership transfer.
    if (self.cb.kind() == .metal and self.static_runtime_inputs.len == 0 and self.source_path == null and self.requested_strategy != .interpreter) {
        try construction_operation.finish();
        construction_active = false;
    }
    self.executable = try executable_mod.prepareWithOptions(
        allocator,
        &self.program,
        &self.cb,
        if (self.source_path != null) .interpreter else self.requested_strategy,
        .{ .input_bindings = self.static_runtime_inputs, .immutable_input_bindings = immutable_facts },
    );
    errdefer self.executable.deinit();

    if (self.source_path != null) self.shape_template = try snapshotShapeTemplate(allocator, &model);
    errdefer if (self.shape_template) |bytes| allocator.free(bytes);

    logImportedGraphBindings(&self.program.graph, self.input_node_ids, self.program.graph.outputs.items);

    allocator.free(converted.output_ids);
    allocator.free(converted.parameter_names);

    construction_succeeded = true;
    return .{
        .ptr = self,
        .model_lifetime = &self.model_lifetime,
        .invocation_diagnostics = .{ .diagnostics = &self.executable.diagnostics, .stable_backend = self.shared_backend_ctx.stableBackend().*, .context_sampling = .provider_metadata },
        .invocation_services = &invocation_services,
        .vtable = &imported_session_vtable,
        .model_contract = .{ .resident_text_embeddings = switch (self.cb.kind()) {
            .native, .metal, .cuda => true,
            else => false,
        } },
        .shared_compute_context = self.shared_backend_ctx,
    };
}

/// Managed loader attachment for the actual imported model and shared provider.
/// Shape specializations share this cache; they never invent another Domain.
pub fn configureManagedCacheAdmission(session: Session, allocator: std.mem.Allocator, controller: *@import("../runtime/tier/memory.zig").AdmissionController, backend_class: @import("../runtime/tier/memory.zig").BackendClass, limits: @import("../runtime/tier/memory.zig").Limits, resident: @import("../runtime/tier/memory.zig").AdmissionAmounts) !bool {
    _ = allocator; // managed cache retirement metadata uses its canonical owner
    if (session.vtable != &imported_session_vtable) return false;
    const model = session.model_lifetime orelse return error.ForeignManagedCacheModel;
    if (model.owner != session.ptr) return error.ForeignManagedCacheModel;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (session.model_lifetime != &self.model_lifetime or session.shared_compute_context != self.shared_backend_ctx) return error.ForeignManagedCacheModel;
    return self.shared_backend_ctx.configureManagedMetalCache(controller, backend_class, limits, resident);
}
pub fn installCacheRetirementDomain(session: Session, pin: *const @import("../runtime/tier/admission_domain.zig").Pin) !bool {
    if (session.vtable != &imported_session_vtable) return false;
    const model = session.model_lifetime orelse return error.ForeignManagedCacheModel;
    if (model.owner != session.ptr) return error.ForeignManagedCacheModel;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (session.model_lifetime != &self.model_lifetime or session.shared_compute_context != self.shared_backend_ctx) return error.ForeignManagedCacheModel;
    return self.shared_backend_ctx.installManagedMetalCacheDomain(pin);
}
/// Complete root-model/provider relationship for the explicit cold phase.
/// A shape specialization may borrow its shared provider, never another model.
pub fn managedProjectionPackReceiver(session: Session, receiver: *const ops_mod.ComputeBackend) !bool {
    if (session.vtable != &imported_session_vtable) return false;
    const model = session.model_lifetime orelse return error.ForeignManagedCacheModel;
    if (model.owner != session.ptr) return error.ForeignManagedCacheModel;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (session.model_lifetime != &self.model_lifetime or session.shared_compute_context != self.shared_backend_ctx) return error.ForeignManagedCacheModel;
    const admission = session.run_admission orelse return false;
    if (admission.backend_class != .gpu) return false;
    const shared = self.shared_backend_ctx;
    const cache = (try shared.managedMetalCache()) orelse return false;
    const actual = shared.computeBackend();
    if (receiver.ptr != actual.ptr or receiver.vtable != actual.vtable) return error.ForeignManagedCacheBackend;
    _ = cache;
    const pin = model.retainAdmissionDomain(admission.controller) orelse return false;
    defer pin.release();
    return shared.matchesManagedMetalCache(&pin, admission.limits);
}

/// Compatibility amount view; callers aggregating Models must deduplicate
/// sharedCacheAdmissionSnapshot identities while keeping those Models alive.
pub fn managedCacheAdmissionAmounts(session: Session) ?@import("../runtime/tier/memory.zig").AdmissionAmounts {
    return if (managedCacheAdmissionSnapshot(session)) |snapshot| snapshot.amounts else null;
}

pub fn managedCacheAdmissionSnapshot(session: Session) ?@import("../runtime/tier/cache.zig").AdmissionSnapshot {
    if (session.vtable != &imported_session_vtable) return null;
    const model = session.model_lifetime orelse return null;
    if (model.owner != session.ptr) return null;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (session.model_lifetime != &self.model_lifetime or session.shared_compute_context != self.shared_backend_ctx) return null;
    const admission = session.run_admission orelse return null;
    const pin = model.retainAdmissionDomain(admission.controller) orelse return null;
    defer pin.release();
    const cache = (self.shared_backend_ctx.managedMetalCache() catch return null) orelse return null;
    if (!cache.retirementDomainMatches(&pin)) return null;
    return cache.admissionSnapshot();
}

const invocation_services = prepared_mod.Services{ .accepts = acceptsPreparedInvocation, .prepare = prepareInvocation, .prepare_into = prepareInvocationInto, .prepare_into_with_cleanup = prepareInvocationIntoWithCleanup, .needs_before_execution = needsBeforeExecution };

fn needsBeforeExecution(session: Session) !bool {
    if (comptime !build_options.enable_metal) return false;
    if (!acceptsPreparedInvocation(session)) return false;
    const model = session.model_lifetime orelse return false;
    if (model.owner != session.ptr) return error.ForeignManagedCacheModel;
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    // Fixed graphs with cold packs need an opportunity to fund them before
    // model entry. Dynamic shapes use their specialized Source preparation.
    const graph = self.executable.graph;
    if (@import("../ops/kernel_descriptor.zig").metalProjectionHead(graph)) |head| {
        if (head.linears[0].operation.linear.rows > 1) return managedProjectionPackReceiver(session, &self.cb);
    }
    const pool = self.executable.runtime.physical_pool orelse return false;
    for (pool.metal_dispatch_requirements) |requirement| {
        if (requirement == .qkv and graph.node(requirement.qkv.outputs[0]).output_shape.dim(0) > 1)
            return managedProjectionPackReceiver(session, &self.cb);
    }
    return false;
}

fn acceptsPreparedInvocation(session: Session) bool {
    // An inherited hook may never bypass an altered public callback table.
    return session.vtable == &imported_session_vtable;
}

fn prepareInvocation(session: Session, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, control: ?InferenceExecutionControl) !prepared_mod.PreparedInvocation {
    var prepared: prepared_mod.PreparedInvocation = undefined;
    try prepareInvocationInto(&session, shapes, allocator, control, &prepared);
    return prepared;
}

fn prepareInvocationInto(session: *const Session, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, control: ?InferenceExecutionControl, prepared: *prepared_mod.PreparedInvocation) !void {
    return prepareInvocationIntoWithCleanup(session, shapes, allocator, control, prepared, .{});
}

fn prepareInvocationIntoWithCleanup(session: *const Session, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, control: ?InferenceExecutionControl, prepared: *prepared_mod.PreparedInvocation, cleanup: @import("../execution/cleanup_context.zig").Context) !void {
    if (!acceptsPreparedInvocation(session.*)) return error.UnsupportedPreparedInvocation;
    const root: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const root_owner = root.model_lifetime.retain();
    prepared.* = .{
        .published = session.*,
        .target = root,
        .root_lifetime = root_owner,
        .dispatch = dispatchPreparedInvocation,
        .reclaim_idle = reclaimIdleSpecializations,
        .reclaim_idle_with_cleanup = reclaimIdleSpecializationsWithCleanup,
    };
    errdefer prepared.deinitWithCleanup(cleanup);
    if (control) |active| try active.check();
    var target = root;
    var events: usize = 0;
    var detached: ?*ImportedOnnxSession = null;
    defer if (detached) |old| old.deinitWithCleanup(cleanup);
    if (root.source_path != null) {
        if (control) |active| try active.lock(&root.specialization_mutex) else @import("antfly_platform").sync.lockYielding(&root.specialization_mutex);
        defer root.specialization_mutex.unlock();
        const before = root.specializations.stats;
        target = try specializeForInputsDetached(root, shapes, &detached, cleanup.boundary != null);
        const delta = root.specializations.stats.since(before);
        events = @as(usize, @intFromBool(delta.hits != 0)) |
            (@as(usize, @intFromBool(delta.builds != 0)) << 1) |
            (@as(usize, @intFromBool(delta.evictions != 0)) << 2);
        // Pin while lookup is serialized: subsequent eviction drops only its
        // cache reference, never the exact program promised to admission.
        _ = target.model_lifetime.retain();
    } else try validatePreparedShapes(root, shapes);
    prepared.target = target;
    prepared.host_stage_binding = preparedHostStageBinding;
    if (target.cache_branch) prepared.validate_stage_controls = validateStageCacheBranch;
    prepared.target_lifetime = if (target != root) &target.model_lifetime else null;
    prepared.backend_cookie = events;
    if (comptime !build_options.enable_wasm) {
        if (target.executable.runtime.physical_pool) |root_pool| {
            if (!InvocationInputFacts.needsResidentStorage(shapes) and (@import("../execution/device_owned_coverage.zig").cudaServices(target.cb) != null or root_pool.metal_frame_dispatch))
                try prepareDevicePhysicalInvocation(prepared, session, target, root_pool, shapes, allocator, cleanup, if (control) |*value| value else null)
            else
                try preparePhysicalInvocationWithCleanup(prepared, session, target, root_pool, shapes, allocator, cleanup, control);
        }
    }
    return;
}

fn validatePreparedShapes(target: *const ImportedOnnxSession, shapes: session_mod.ShapeInputs) !void {
    if (shapes.len() != target.input_info.len) return error.InputArityMismatch;
    for (target.input_info, 0..) |expected, index| {
        const actual = shapes.get(index);
        // Dynamic specialization keys retain their original strict signature.
        // Static imported graphs have always bound host inputs by position.
        // Static Native host callbacks already support reduced-float input
        // conversion. Preserve that contract on the compatibility path; these
        // inputs never acquire an exact F32 storage or workspace proof.
        const reduced_host = target.shape_key == null and target.cb.kind() == .native and
            expected.dtype == .f32 and (actual.dtype == .f16 or actual.dtype == .bf16) and
            switch (shapes) {
                .tensors, .host_shapes => true,
                else => false,
            };
        if ((target.shape_key != null and !std.mem.eql(u8, expected.name, actual.name)) or
            (expected.dtype != actual.dtype and !reduced_host) or expected.shape.len != actual.shape.len) return error.PreparedInvocationShapeMismatch;
        for (expected.shape, actual.shape) |declared, concrete| {
            if (!validConcreteExtent(declared, concrete)) return error.PreparedInvocationShapeMismatch;
        }
    }
    if (target.shape_key) |key| {
        const branch = if (target.cache_branch) try cacheBranchValue(shapes) else null;
        if (!shapeKeyMatches(key, shapes, branch)) return error.PreparedInvocationShapeMismatch;
    }
}

fn validateStageCacheBranch(prepared: *prepared_mod.PreparedInvocation, inputs: []const session_mod.StageInput) !void {
    const target: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.target));
    const key = target.shape_key orelse return error.MissingOnnxCacheBranch;
    const value = try cacheBranchValue(.{ .stage_inputs = .{ .info = target.input_info, .values = inputs } });
    if (key.len == 0 or key[0] != @intFromBool(value)) return error.PreparedInvocationShapeMismatch;
}

/// Reuse a stage's borrowed shape only after the provider attests its actual
/// metadata. Other providers and stale hints retain the ordinary shape query.
fn residentInputShapeAllocation(input: ResidentInput, allocator: std.mem.Allocator) !?[]i64 {
    if ((try input.backend.tensorShapeMatches(input.value, input.shape)) == true) return null;
    return try input.backend.tensorShape(input.value, allocator);
}

test "ONNX cache shape reuses attested metadata and queries a stale hint" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    const shared = try SharedBackendContext.init(allocator, .native, std.testing.io);
    defer shared.release();
    const compute = shared.stableBackend();
    const value = try compute.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
    defer compute.free(value);
    var input: ResidentInput = .{ .value = value, .backend = compute, .shape = &.{ 2, 2 } };
    var fail = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    try std.testing.expect((try residentInputShapeAllocation(input, fail.allocator())) == null);

    input.shape = &.{ 1, 4 };
    const actual = (try residentInputShapeAllocation(input, allocator)) orelse return error.StaleShapeHintAccepted;
    defer allocator.free(actual);
    try std.testing.expectEqualSlices(i64, &.{ 2, 2 }, actual);
}

fn preparedHostStageBinding(prepared: *const prepared_mod.PreparedInvocation, index: usize) prepared_mod.PreparedInvocation.HostStageBinding {
    const target: *const ImportedOnnxSession = @ptrCast(@alignCast(prepared.target));
    if (index >= target.input_node_ids.len) return .import;
    const node = target.input_node_ids[index];
    if (node == ml.graph.null_node) return .omitted;
    const routes = prepared.routes orelse return .import;
    return if (routes.pool.hostInputIndex(node) != null) .planned_host else .import;
}

fn validatePreparedInputs(target: *ImportedOnnxSession, inputs: prepared_mod.Inputs, allocator: std.mem.Allocator) !void {
    switch (inputs) {
        .host => |host| try validatePreparedShapes(target, .{ .tensors = host }),
        .resident => |resident| {
            if (resident.len != target.input_info.len) return error.InputArityMismatch;
            var cursor: usize = @intFromBool(target.cache_branch);
            for (resident, target.input_info, target.input_node_ids) |input, expected, node| {
                switch (input.binding) {
                    .provider_tensor => {
                        try validateResidentInput(target, input);
                        if (try input.backend.tensorDType(input.value) != expected.dtype) return error.PreparedInvocationShapeMismatch;
                    },
                    .omitted => if (node != ml.graph.null_node) return error.UnpreparedStagePayload,
                    .planned_host => |host| {
                        if (node == ml.graph.null_node or host.dtype != expected.dtype or !std.mem.eql(u8, host.name, expected.name) or !std.mem.eql(i64, host.shape, input.shape)) return error.UnpreparedStagePayload;
                    },
                }
                // Verify real tensor metadata; estimates never authorize stale
                // shape reuse. This does not download tensor payloads.
                const owned_shape = if (input.binding == .provider_tensor) try residentInputShapeAllocation(input, allocator) else null;
                defer if (owned_shape) |value| allocator.free(value);
                const shape = owned_shape orelse input.shape;
                if (shape.len != expected.shape.len) return error.PreparedInvocationShapeMismatch;
                for (expected.shape, shape) |declared, concrete| {
                    if (!validConcreteExtent(declared, concrete)) return error.PreparedInvocationShapeMismatch;
                }
                if (target.shape_key) |key| {
                    if (cursor >= key.len or key[cursor] != @as(i64, @intCast(shape.len))) return error.PreparedInvocationShapeMismatch;
                    cursor += 1;
                    if (shape.len > key.len - cursor or !std.mem.eql(i64, shape, key[cursor..][0..shape.len])) return error.PreparedInvocationShapeMismatch;
                    cursor += shape.len;
                }
            }
        },
    }
}

fn dispatchPreparedInvocation(prepared: *prepared_mod.PreparedInvocation, inputs: prepared_mod.Inputs, placement: prepared_mod.Placement, allocator: std.mem.Allocator, control: ?InferenceExecutionControl, capability: ?storage_admission.Capability) !prepared_mod.Result {
    const root: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.published.ptr));
    const target: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.target));
    if (target.cache_branch and inputs == .resident and !prepared.stage_controls_validated) return error.MissingOnnxCacheBranch;
    try validatePreparedInputs(target, inputs, allocator);
    if (prepared.routes) |routes| {
        try validatePreparedRouteFacts(target, routes, inputs, allocator, if (prepared.region_claims) |*claims| claims else null);
    }
    if (prepared.immutable_claim) |*claim| {
        const pool = if (prepared.routes) |routes| routes.pool else target.executable.runtime.physical_pool orelse return error.InvalidImmutableStorageClaim;
        try claim.validate(pool.literal_store orelse return error.InvalidImmutableStorageClaim, capability);
    }
    // Historically dynamic execution held this lock through numerical dispatch.
    // Metadata preselection must not silently widen shared-backend concurrency.
    const dynamic = target != root;
    if (dynamic) {
        if (control) |active| try active.lock(&root.specialization_mutex) else @import("antfly_platform").sync.lockYielding(&root.specialization_mutex);
    }
    defer if (dynamic) root.specialization_mutex.unlock();
    const diagnostic_metadata: ?@import("../execution/diagnostics.zig").ProgramMetadata = if (dynamic) .{ .fixed = .{
        .hits = @intFromBool(prepared.backend_cookie & 1 != 0),
        .misses = @intFromBool(prepared.backend_cookie & 2 != 0),
        .builds = @intFromBool(prepared.backend_cookie & 2 != 0),
        .evictions = @intFromBool(prepared.backend_cookie & 4 != 0),
    } } else null;
    const host = switch (inputs) {
        .host => |values| values,
        .resident => null,
    };
    const resident = switch (inputs) {
        .resident => |values| values,
        .host => null,
    };
    _ = root.execution_count.fetchAdd(1, .monotonic);
    if (dynamic) _ = target.execution_count.fetchAdd(1, .monotonic);
    if (target.input_info.len != 0 and target.input_info[0].shape.len != 0 and target.input_info[0].shape[0] > 0) {
        const batch: u64 = @intCast(target.input_info[0].shape[0]);
        root.last_batch.store(batch, .monotonic);
        if (dynamic) target.last_batch.store(batch, .monotonic);
    }
    const claim = if (prepared.frame_claim) |*value| value else null;
    const region_claims = if (prepared.region_claims) |*value| value else null;
    const profile = if (prepared.region_execution_profile) |*value| value else null;
    return switch (placement) {
        .host => .{ .host = try root.executable.diagnostics.callProgram(&target.executable.diagnostics, diagnostic_metadata, runConcreteWithOutputs, .{ target, host, resident, allocator, control, false, capability, claim, prepared.routes, region_claims, profile }) },
        .resident => .{ .resident = try root.executable.diagnostics.callProgram(&target.executable.diagnostics, diagnostic_metadata, runConcreteWithOutputs, .{ target, host, resident, allocator, control, true, capability, claim, prepared.routes, region_claims, profile }) },
    };
}

fn reclaimIdleSpecializationsWithCleanup(prepared: *prepared_mod.PreparedInvocation, control: ?InferenceExecutionControl, cleanup: @import("../execution/cleanup_context.zig").Context) !bool {
    const root: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.published.ptr));
    const target: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.target));
    var retired: [ImportedOnnxSession.max_specializations]*ImportedOnnxSession = undefined;
    var count: usize = 0;
    if (control) |active| try active.check();
    @import("antfly_platform").sync.lockYielding(&root.specialization_mutex);
    var index: usize = 0;
    while (index < root.specializations.entries.items.len) {
        const entry = root.specializations.entries.items[index];
        if (entry.session == target or entry.session.model_lifetime.references.load(.acquire) != 1) {
            index += 1;
            continue;
        }
        retired[count] = root.specializations.entries.orderedRemove(index).session;
        count += 1;
        root.specializations.stats.evictions +%= 1;
    }
    root.specialization_mutex.unlock();
    // No cancellation can strand already-detached ownership.
    for (retired[0..count]) |owner| owner.deinitWithCleanup(cleanup);
    const pool = if (prepared.routes) |routes| routes.pool else target.executable.runtime.physical_pool;
    const reclaimed = if (pool) |selected| try selected.reclaimRetiredFramesWithCleanup(cleanup) else false;
    return reclaimed or count != 0;
}

fn reclaimIdleSpecializations(prepared: *prepared_mod.PreparedInvocation, control: ?InferenceExecutionControl) !bool {
    const root: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.published.ptr));
    const target: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.target));
    if (control) |active| try active.lock(&root.specialization_mutex) else @import("antfly_platform").sync.lockYielding(&root.specialization_mutex);
    defer root.specialization_mutex.unlock();
    var scope = prepared.published.beginClose();
    defer scope.deinit();
    var reclaimed = false;
    if (comptime !build_options.enable_wasm) {
        const pool = if (prepared.routes) |routes| routes.pool else target.executable.runtime.physical_pool;
        if (pool) |selected| reclaimed = try selected.reclaimRetiredFrames();
    }
    var index: usize = 0;
    // Bounded by the model's fixed cache capacity, with no retried execution.
    while (index < root.specializations.entries.items.len) {
        if (control) |active| try active.check();
        const entry = root.specializations.entries.items[index];
        if (entry.session == target or entry.session.model_lifetime.references.load(.acquire) != 1) {
            index += 1;
            continue;
        }
        const removed = root.specializations.entries.orderedRemove(index);
        removed.session.deinit();
        root.specializations.stats.evictions +%= 1;
        reclaimed = true;
    }
    return reclaimed;
}

const imported_close_services: Session.CloseBoundaryServices = .{ .accepts = acceptsImportedClose, .close = closeWithBoundary };
fn acceptsImportedClose(table: *const Session.VTable) bool {
    return table == &imported_session_vtable;
}
fn closeWithBoundary(ptr: *anyopaque, boundary: ?*const @import("../execution/retirement_sink.zig").Epoch) void {
    const self: *ImportedOnnxSession = @ptrCast(@alignCast(ptr));
    self.destroyWithCleanup(.{ .boundary = boundary });
}

const imported_session_vtable = Session.VTable{
    .run = run,
    .runWithControl = runWithControl,
    .inputInfo = inputInfo,
    .outputInfo = outputInfo,
    .backend = backend,
    .close = close,
    .close_boundary_services = &imported_close_services,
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

/// Branch lowering can build shape programs that still require dynamic
/// execution support. Keep the ordinary decoder available for those exports.
pub fn cachedEncoderShapeOnly(session: Session) bool {
    if (session.vtable != &imported_session_vtable) return false;
    const self: *const ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    return self.cached_encoder_shape_only;
}

/// A resident stage may retain this exact provider through its output holder.
pub fn residentStageContext(session: Session) ?*SharedBackendContext {
    if (!acceptsPreparedInvocation(session)) return null;
    const owner: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (session.model_lifetime != &owner.model_lifetime or session.shared_compute_context != owner.shared_backend_ctx) return null;
    return owner.shared_backend_ctx;
}

/// Resident CUDA execution uses the stable shared compute context stream,
/// including prepared graph replay and stream-ordered host reads.
pub fn acceptsStreamOrderedStageInputs(session: Session) bool {
    return acceptsPreparedInvocation(session) and session.backend() == .cuda;
}

pub fn cachedEncoderStageInputIsShapeOnly(session: Session, inputs: []const session_mod.StageInput, index: usize) bool {
    if (!cachedEncoderShapeOnly(session)) return false;
    const info = session.inputInfo();
    if (inputs.len != info.len or index >= info.len) return false;
    const host = switch (inputs[index]) {
        .host => |value| value,
        .resident => return false,
    };
    if (!std.mem.eql(u8, info[index].name, "encoder_hidden_states") or host.dtype != .f32 or host.shape.len != 3 or host.data.len != 0) return false;
    for (host.shape) |dim| if (dim <= 0) return false;
    return cacheBranchValue(.{ .stage_inputs = .{ .info = info, .values = inputs } }) catch false;
}

pub fn supportsMergedCacheBranch(session: Session) bool {
    if (session.vtable != &imported_session_vtable) return true;
    const self: *const ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (!self.cache_branch) return true;
    switch (self.cb.kind()) {
        .native, .metal => return true,
        .cuda => if (self.requested_strategy != .interpreter) return true,
        else => {},
    }
    for (self.program.graph.nodes.items) |node| {
        switch (node.op) {
            .broadcast_in_dim => if (node.num_inputs > 1) return false,
            .reshape => |attrs| if (attrs.runtime_shape) return false,
            .slice => |attrs| if (attrs.runtime_starts or attrs.runtime_limits) return false,
            else => {},
        }
    }
    return true;
}

pub fn sharedBackendContext(session: Session) ?*SharedBackendContext {
    return session.shared_compute_context;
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
        .cached_plans = self.specializations.entries.items.len,
        .plan_builds = self.specializations.stats.builds,
        .plan_hits = self.specializations.stats.hits,
        .shared_initializers = self.static_runtime_inputs.len,
    };
}

fn importedOnnxTraceEnabled() bool {
    if (comptime build_options.enable_wasm or !build_options.link_libc) return false;
    const value = std.c.getenv("ANTFLY_ONNX_GRAPH_TRACE") orelse return false;
    return value[0] != 0 and value[0] != '0';
}

fn logImportedGraphBindings(graph: *const Graph, input_node_ids: []const NodeId, output_node_ids: []const NodeId) void {
    if (!importedOnnxTraceEnabled()) return;
    for (input_node_ids, 0..) |input_id, input_idx| {
        std.log.info("inference onnx graph input index={} node_id={d}", .{ input_idx, input_id });
        if (input_id == ml.graph.null_node) continue;
        var consumer_count: usize = 0;
        for (graph.nodes.items, 0..) |node, node_idx| {
            for (node.getInputs()) |dep| {
                if (dep != input_id) continue;
                std.log.info("inference onnx graph input consumer input_index={} input_node={d} consumer_node={d} op={s} shape={any}", .{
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
            std.log.warn("inference onnx graph input index={} node_id={d} has no direct consumers", .{ input_idx, input_id });
        }
    }
    for (output_node_ids, 0..) |output_id, output_idx| {
        const node = graph.node(output_id);
        std.log.info("inference onnx graph output index={} node_id={d} op={s} inputs={any} shape={any}", .{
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
    return runWithOutputs(self, inputs, null, allocator, control, false);
}

fn exportOutputs(self: *ImportedOnnxSession, result: *graph_runtime_mod.Result, allocator: std.mem.Allocator, control: ?InferenceExecutionControl) ![]Tensor {
    const outputs = try allocator.alloc(Tensor, result.outputs.len);
    var output_count: usize = 0;
    errdefer {
        for (outputs[0..output_count]) |*tensor| tensor.deinit();
        allocator.free(outputs);
    }
    for (result.outputs, 0..) |output_ct, i| {
        if (control) |active| try active.check();
        const owner = result.backendFor(&self.executable.runtime, i);
        const info = self.output_info[i];
        const shape = owner.tensorShape(output_ct, allocator) catch try allocator.dupe(i64, info.shape);
        defer allocator.free(shape);
        if (try owner.exportTensorData(output_ct, allocator)) |exported| {
            outputs[i] = try tensorFromExportedData(allocator, info.name, shape, exported);
        } else {
            const values = try owner.toFloat32(output_ct, allocator);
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

fn shapeKeyMatches(key: []const i64, inputs: session_mod.ShapeInputs, branch: ?bool) bool {
    var cursor: usize = 0;
    if (branch) |value| {
        if (key.len == 0 or key[0] != @as(i64, @intFromBool(value))) return false;
        cursor = 1;
    }
    for (0..inputs.len()) |index| {
        const shape = inputs.get(index).shape;
        if (cursor >= key.len or key[cursor] != @as(i64, @intCast(shape.len))) return false;
        cursor += 1;
        if (shape.len > key.len - cursor or !std.mem.eql(i64, shape, key[cursor..][0..shape.len])) return false;
        cursor += shape.len;
    }
    return cursor == key.len;
}

fn validConcreteExtent(declared: i64, actual: i64) bool {
    // Zero is a concrete extent. Empty and populated shapes use distinct
    // specialization keys, including for incremental cache inputs.
    return actual >= 0 and (declared < 0 or declared == actual);
}

fn specializeForInputs(self: *ImportedOnnxSession, inputs: session_mod.ShapeInputs) !*ImportedOnnxSession {
    var detached: ?*ImportedOnnxSession = null;
    defer if (detached) |old| old.deinit();
    return specializeForInputsDetached(self, inputs, &detached, false);
}

fn specializeForInputsDetached(self: *ImportedOnnxSession, inputs: session_mod.ShapeInputs, detached: *?*ImportedOnnxSession, allow_admitted_eviction: bool) !*ImportedOnnxSession {
    if (inputs.len() != self.input_info.len) return error.InputArityMismatch;
    for (self.input_info, 0..) |info, index| {
        const input = inputs.get(index);
        if (!std.mem.eql(u8, input.name, info.name) or input.dtype != info.dtype or input.shape.len != info.shape.len or input.shape.len > ml.graph.shape.max_rank)
            return error.InvalidTensorShape;
        for (input.shape, info.shape) |actual, declared| {
            if (!validConcreteExtent(declared, actual)) return error.InvalidTensorShape;
        }
    }
    const branch = if (self.cache_branch) try cacheBranchValue(inputs) else null;
    for (self.specializations.entries.items) |entry| {
        if (shapeKeyMatches(entry.shapes, inputs, branch)) return self.specializations.get(entry.shapes).?.session;
    }
    if (!allow_admitted_eviction and self.specializations.entries.items.len == ImportedOnnxSession.max_specializations) {
        const victim = self.specializations.entries.items[0].session;
        if (victim.executable.runtime.physical_pool) |pool| if (pool.requiresCleanupContext()) return error.PreparedEvictionRequiresCleanupContext;
    }
    var key: std.ArrayListUnmanaged(i64) = .empty;
    defer key.deinit(self.allocator);
    if (branch) |value| try key.append(self.allocator, @intFromBool(value));
    for (0..inputs.len()) |index| {
        const input = inputs.get(index);
        try key.append(self.allocator, @intCast(input.shape.len));
        try key.appendSlice(self.allocator, input.shape);
    }
    if (self.specializations.get(key.items)) |entry| return entry.session;
    const session = try createSessionWithOptions(self.allocator, self.source_path.?, self.shared_backend_ctx.backendType(), .{
        .logical_path = self.logical_source_path,
        .graph_runtime_strategy = self.requested_strategy,
        .shared_backend_ctx = self.shared_backend_ctx,
        .input_shapes = inputs,
        .static_source = self,
        .io = self.io,
    });
    const specialized: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    errdefer specialized.deinit();
    try self.specializations.reserve(self.allocator);
    const owned_key = try key.toOwnedSlice(self.allocator);
    specialized.shape_key = owned_key;
    if (self.specializations.insert(.{ .shapes = owned_key, .session = specialized })) |oldest| {
        std.debug.assert(detached.* == null);
        detached.* = oldest.session;
    }
    return specialized;
}

fn runResidentImpl(
    self: *ImportedOnnxSession,
    host_inputs: ?[]const Tensor,
    resident_inputs: ?[]const ResidentInput,
    allocator: std.mem.Allocator,
    control: ?InferenceExecutionControl,
) !ResidentOutputs {
    return runWithOutputs(self, host_inputs, resident_inputs, allocator, control, true);
}

fn runWithOutputs(
    self: *ImportedOnnxSession,
    host_inputs: ?[]const Tensor,
    resident_inputs: ?[]const ResidentInput,
    allocator: std.mem.Allocator,
    control: ?InferenceExecutionControl,
    comptime resident: bool,
) anyerror!(if (resident) ResidentOutputs else []Tensor) {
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
            for (inputs[0..initialized]) |input| if (input.owns_shape) allocator.free(input.shape);
            allocator.free(inputs);
        };
        if (metadata) |inputs| {
            if (inputs.len != self.input_info.len) return error.InputArityMismatch;
            for (resident_inputs.?, self.input_info, inputs) |input, info, *meta| {
                try validateResidentInput(self, input);
                const owned_shape = try residentInputShapeAllocation(input, allocator);
                meta.* = .{
                    .name = info.name,
                    .dtype = info.dtype,
                    .shape = owned_shape orelse input.shape,
                    .data = &.{},
                    .allocator = allocator,
                    .owns_data = false,
                    .owns_shape = owned_shape != null,
                };
                initialized += 1;
            }
        }
        const cache_before = self.specializations.stats;
        const specialized = try specializeForInputs(self, .{ .tensors = host_inputs orelse metadata.? });
        const diagnostic_metadata = @import("../execution/diagnostics.zig").ProgramMetadata{ .since = .{ .counters = &self.specializations.stats, .before = cache_before } };
        if (resident) {
            var outputs = try self.executable.diagnostics.callProgram(&specialized.executable.diagnostics, diagnostic_metadata, runWithOutputs, .{ specialized, host_inputs, resident_inputs, allocator, control, true });
            // Normalized resident values use the shared context and survive
            // eviction. Producer-owned host exports finish inside this lock.
            outputs.backend = self.shared_backend_ctx.stableBackend();
            return outputs;
        } else return self.executable.diagnostics.callProgram(&specialized.executable.diagnostics, diagnostic_metadata, runWithOutputs, .{ specialized, host_inputs, resident_inputs, allocator, control, false });
    }
    return runConcreteWithOutputs(self, host_inputs, resident_inputs, allocator, control, resident, null, null, null, null, null);
}

fn runConcreteWithOutputs(
    self: *ImportedOnnxSession,
    host_inputs: ?[]const Tensor,
    resident_inputs: ?[]const ResidentInput,
    allocator: std.mem.Allocator,
    control: ?InferenceExecutionControl,
    comptime resident: bool,
    storage_capability: ?storage_admission.Capability,
    frame_claim: ?*@import("../execution/physical_buffers.zig").FrameClaim,
    prepared_routes: ?*PreparedRoutes,
    region_claims: ?*@import("../execution/region_claims.zig").Set,
    region_execution_profile: ?*@import("../execution/region_execution_profile.zig").Claim,
) !if (resident) ResidentOutputs else []Tensor {
    if (prepared_routes) |routes| try routes.pool.validateExecutionPolicy();
    const profile_owned = if (region_execution_profile) |profile| try profile.ensureScope(.{ .operation = .graph_execution, .implementation = .{ .context = self.cb.ptr, .table = self.cb.vtable }, .program = self.executable.graph }) else false;
    var profile_succeeded = false;
    defer if (profile_owned) {
        const profile = region_execution_profile.?;
        if (profile_succeeded) profile.finishSubmission() catch @import("antfly_platform").inference_process_supervisor.restartWorker() else profile.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    };
    if (profile_owned) if (storage_capability) |capability| if (capability.currentCleanupEpoch()) |epoch| {
        try region_execution_profile.?.bindOwnedCleanupEpoch(epoch);
    };
    var operation_scope: @import("../execution/backend_operation.zig").Scope = undefined;
    try @import("../execution/backend_operation.zig").enterInto(&self.cb, self.executable.graph, if (region_execution_profile) |profile| profile.operation_lease else self.cb.operationToken(), if (region_execution_profile != null or (if (prepared_routes) |routes| routes.pool.requiresManagedExecution() else false)) .managed else .legacy_unknown_frame, &operation_scope);
    var operation_succeeded = false;
    defer {
        if (operation_succeeded) operation_scope.finish() catch @import("antfly_platform").inference_process_supervisor.restartWorker() else operation_scope.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    }
    // Bind before the first numerical dispatch, including a completely warm
    // pool with no new Set entries. Nested borrows may only confirm their
    // existing exact owner; a creation epoch grants no future authority.
    if (storage_capability) |capability| if (capability.currentCleanupEpoch()) |epoch| {
        if (!try operation_scope.bindCleanupEpoch(epoch)) return error.BackendOperationCleanupUnavailable;
    };
    var device_owners: @import("../execution/device_owner_registry.zig").Registry = undefined;
    const observing = self.executable.diagnostics.isEnabled();
    if (observing) device_owners.begin(@import("../execution/allocation_registry.zig").metadataAllocator());
    defer if (observing) {
        _ = device_owners.end();
    };
    var diagnostics_before: ?@import("../execution/diagnostics.zig").Start = if (observing) self.executable.diagnostics.beginEnabled(&self.cb) else null;
    if (diagnostics_before) |*start| start.device_owners = &device_owners;
    if (observing) if (resident_inputs) |inputs| for (inputs) |input| if (input.binding == .provider_tensor) input.backend.registerTensorOwnershipObservation(input.value);
    defer if (observing) @import("../execution/diagnostics.zig").Diagnostics.end(diagnostics_before);
    const outputs = runConcreteObservedWithOutputs(self, host_inputs, resident_inputs, allocator, control, resident, storage_capability, frame_claim, prepared_routes, region_claims, region_execution_profile, operation_scope.token(), if (diagnostics_before) |*before| before else null) catch |err| {
        if (observing) self.executable.diagnostics.recordFailure(&self.cb, diagnostics_before, err);
        return err;
    };
    operation_succeeded = true;
    profile_succeeded = true;
    return outputs;
}

fn runConcreteObservedWithOutputs(
    self: *ImportedOnnxSession,
    host_inputs: ?[]const Tensor,
    resident_inputs: ?[]const ResidentInput,
    allocator: std.mem.Allocator,
    control: ?InferenceExecutionControl,
    comptime resident: bool,
    storage_capability: ?storage_admission.Capability,
    frame_claim: ?*@import("../execution/physical_buffers.zig").FrameClaim,
    prepared_routes: ?*PreparedRoutes,
    region_claims: ?*@import("../execution/region_claims.zig").Set,
    region_execution_profile: ?*@import("../execution/region_execution_profile.zig").Claim,
    backend_operation: ?@import("../execution/backend_operation.zig").Borrowed,
    diagnostics_before: ?*const @import("../execution/diagnostics.zig").Start,
) !if (resident) ResidentOutputs else []Tensor {
    if (self.shared_backend_ctx.workspace) |pool| pool.begin();
    defer if (self.shared_backend_ctx.workspace) |pool| pool.end();
    const input_len = if (host_inputs) |inputs| inputs.len else if (resident_inputs) |inputs| inputs.len else 0;
    if (input_len != self.input_info.len) return error.InputArityMismatch;

    var live_dynamic_count: usize = 0;
    for (self.input_node_ids) |node_id| {
        if (node_id != ml.graph.null_node) live_dynamic_count += 1;
    }

    const ingress = @import("../execution/host_ingress.zig");
    const owns_host_inputs = if (prepared_routes) |routes| routes.pool.host_input_plans.len != 0 else false;
    var host_storage: [8]ingress.Input = undefined;
    var allocated_host_inputs: ?[]ingress.Input = null;
    defer if (allocated_host_inputs) |inputs| allocator.free(inputs);
    const declared_inputs: ?[]const ingress.Input = if (owns_host_inputs) declared: {
        const pool = prepared_routes.?.pool;
        const host_count = pool.host_input_plans.len;
        const inputs = if (host_count <= host_storage.len) host_storage[0..host_count] else allocated: {
            allocated_host_inputs = try allocator.alloc(ingress.Input, host_count);
            break :allocated allocated_host_inputs.?;
        };
        var index: usize = 0;
        for (self.input_node_ids, 0..) |node, i| {
            if (node == ml.graph.null_node or pool.hostInputIndex(node) == null) continue;
            const value = if (host_inputs) |source| &source[i] else if (resident_inputs) |source| switch (source[i].binding) {
                .planned_host => |host| host,
                else => return error.MissingPreparedHostInputs,
            } else return error.MissingPreparedHostInputs;
            inputs[index] = .{ .node_id = node, .value = value };
            index += 1;
        }
        if (index != inputs.len or !pool.supportsHostInputs(inputs)) return error.InvalidHostIngressBinding;
        break :declared inputs;
    } else null;
    const host_count = if (declared_inputs) |values| values.len else 0;
    const dynamic_count = live_dynamic_count - host_count;
    const static_count = self.static_runtime_inputs.len;
    var stack_inputs: [32]RuntimeInput = undefined;
    var heap_inputs: ?[]RuntimeInput = null;
    defer if (heap_inputs) |inputs| allocator.free(inputs);
    const merged_inputs: ?[]RuntimeInput = if (dynamic_count == 0) null else merged: {
        const count = try std.math.add(usize, static_count, dynamic_count);
        const inputs = if (count <= stack_inputs.len) stack_inputs[0..count] else heap: {
            heap_inputs = try allocator.alloc(RuntimeInput, count);
            break :heap heap_inputs.?;
        };
        @memcpy(inputs[0..static_count], self.static_runtime_inputs);
        break :merged inputs;
    };
    const dynamic_inputs = if (merged_inputs) |inputs| inputs[static_count..] else stack_inputs[0..0];

    var imported_count: usize = 0;
    errdefer {
        if (resident_inputs == null) {
            for (dynamic_inputs[0..imported_count]) |ri| self.cb.free(ri.value);
        }
    }

    for (self.input_node_ids, 0..) |node_id, i| {
        if (control) |active| try active.check();
        if (node_id == ml.graph.null_node or (owns_host_inputs and prepared_routes.?.pool.hostInputIndex(node_id) != null)) continue;
        const value = if (host_inputs) |inputs|
            try self.shared_backend_ctx.importHostTensorWithOperation(allocator, &inputs[i], backend_operation)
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

    const runtime_inputs: []const RuntimeInput = merged_inputs orelse self.static_runtime_inputs;
    const sdpa_mask = if (host_inputs) |inputs| findSdpaMask(inputs) else null;

    var exec_result: graph_runtime_mod.Result = undefined;
    try self.executable.runInto(allocator, &.{
        .runtime_inputs = runtime_inputs,
        .host_inputs = declared_inputs,
        .sdpa_mask = sdpa_mask,
        .execution_control = control,
        .output_placement = if (resident) .default_backend else .producer,
        .storage_admission = storage_capability,
        .physical_frame_claim = frame_claim,
        .region_claims = region_claims,
        .region_execution_profile = region_execution_profile,
        .backend_operation = backend_operation,
        .prepared_routes = prepared_routes,
        .collect_partition_stats = self.executable.diagnostics.isEnabled(),
    }, &exec_result);
    errdefer exec_result.deinit(&self.executable.runtime);
    if (control) |active| try active.check();

    if (!resident) {
        const outputs = try exportOutputs(self, &exec_result, allocator, control);
        if (diagnostics_before) |before| self.executable.diagnostics.record(exec_result.stats, &self.cb, before.*);
        exec_result.deinit(&self.executable.runtime);
        for (dynamic_inputs[0..imported_count]) |ri| {
            if (resident_inputs == null) self.cb.free(ri.value);
        }
        return outputs;
    }
    if (diagnostics_before) |before| self.executable.diagnostics.record(exec_result.stats, &self.cb, before.*);
    const outputs = exec_result.outputs;
    exec_result.outputs = &.{};
    for (dynamic_inputs[0..imported_count]) |ri| {
        if (resident_inputs == null) self.cb.free(ri.value);
    }
    return self.shared_backend_ctx.ownOutputs(outputs, exec_result.allocator);
}

fn validateResidentInput(self: *ImportedOnnxSession, input: ResidentInput) !void {
    if (input.binding != .provider_tensor) return error.UnpreparedStagePayload;
    if (!ResidentInput.backendCompatible(input.backend, &self.cb)) return error.UnsupportedResidentInputBackend;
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
    self.destroy();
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

fn hasDenseGraphProjections(graph: *const Graph) bool {
    var count: usize = 0;
    for (graph.nodes.items) |node| {
        if (node.op != .dot_general or node.num_inputs != 2 or node.output_shape.dtype != .f32 or node.output_shape.rank() != 2) continue;
        const dot = node.op.dot_general;
        if (dot.num_batch != 0 or dot.num_contracting != 1 or dot.lhs_contracting[0] != 1 or dot.rhs_contracting[0] != 0) continue;
        const weight = graph.node(node.inputs[1]).output_shape;
        if (weight.dtype != .f32 or weight.rank() != 2 or weight.dim(0) < 128 or weight.dim(1) < 256) continue;
        count += 1;
        if (count == 2) return true;
    }
    return false;
}

fn buildStaticRuntimeInputs(
    allocator: std.mem.Allocator,
    model: *onnx_graph.Model,
    backend_ctx: *SharedBackendContext,
    parameter_names: [][]const u8,
    parameter_node_ids: []const NodeId,
    source: ?*const ImportedOnnxSession,
    backend_operation: ?@import("../execution/backend_operation.zig").Borrowed,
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
                retained = try parent.cb.retainImmutableTensor(input.value, allocator);
                break;
            }
            if (retained == null) if (parent.packed_projections.get(name)) |packed_tensor| {
                retained = try parent.cb.retainImmutableTensor(packed_tensor, allocator);
            };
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
                .value = try backend_ctx.importStaticTensorWithOperation(allocator, tensor, backend_operation),
            };
            initialized += 1;
            continue;
        }

        const init_dtype = dtypeFromShape(init.shape);
        const init_shape = try shapeSliceFromOwnedShape(allocator, init.shape);
        defer allocator.free(init_shape);
        const values = try model.loadInitializerData(allocator, name);
        const imported = backend_ctx.importDenseStaticF32WithOperation(
            allocator,
            init_dtype,
            init_shape,
            values,
            backend_operation,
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

    const exported_bytes = try onnx_graph.exportGraph(allocator, &graph, .{});
    defer allocator.free(exported_bytes);
    var model = try onnx_graph.parse(allocator, exported_bytes);
    defer model.deinit();
    var snapshot = model.onnx;
    var abi_graph = snapshot.graph.?;
    var declared_inputs = [_]onnx_graph.proto.ValueInfoProto{ abi_graph.inputs[0], abi_graph.inputs[0] };
    declared_inputs[1].name = "unused";
    abi_graph.inputs = &declared_inputs;
    snapshot.graph = abi_graph;
    const model_bytes = try onnx_graph.serializeModel(allocator, &snapshot);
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

    var unused = try Tensor.initFloat32(allocator, "unused", &.{4}, &input);
    defer unused.deinit();
    var outputs = try session.run(&.{ input_tensor, unused }, allocator);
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
    var optimized = try Pipeline.default.run(allocator, &converted.graph);
    defer optimized.deinit();

    try expectNormalizeTailPlansForMetal(&optimized.graph);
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
        const input_shape = imported.program.graph.node(imported.input_node_ids[i]).output_shape;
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
    var optimized = try Pipeline.default.run(allocator, &converted.graph);
    defer optimized.deinit();
    specializeGraphDynamicDimsForPlanner(&optimized.graph, 1);

    const graph = &optimized.graph;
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
        shape.dims[axis] = if (shape.bound(@intCast(axis))) |limit| @min(limit, fallback_dim) else fallback_dim;
        shape.clearBound(@intCast(axis));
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

test "imported ONNX CPU shape cache shares weights and survives eviction" {
    try expectShapeCacheReuse(.native);
}

test "imported ONNX Metal shape cache shares weights and survives eviction" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    try expectShapeCacheReuse(.metal);
}

test "imported ONNX CUDA shape cache shares weights and survives eviction" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    var context = @import("compute_context.zig").BackendContext.init(std.testing.allocator, .cuda, null) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer context.deinit(std.testing.allocator);
    try expectShapeCacheReuse(.cuda);
}

fn expectShapeCacheReuse(kind: BackendType) !void {
    const allocator = std.testing.allocator;
    var graph = Graph.init(allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ -1, 32 }));
    const bias = try builder.parameter("bias", Shape.init(.f32, &.{ 1, 32 }));
    const sum = try builder.add(x, bias);
    try graph.markOutput(sum);
    const bias_values = @as([32]f32, @splat(2));
    const bytes = try onnx_graph.exportGraph(allocator, &graph, .{ .parameter_initializers = &.{.{ .name = "bias", .shape = Shape.init(.f32, &.{ 1, 32 }), .data = .{ .f32 = &bias_values } }} });
    defer allocator.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer allocator.free(path);
    var session = try createSessionWithOptions(allocator, path, kind, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    const parent: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    try std.testing.expect(parent.source_path != null);
    try std.testing.expect(session.configureExecutionDiagnostics(true));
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
        const measured_cache = session.executionDiagnostics().?.specializations.?;
        try std.testing.expectEqual(@as(u64, if (iteration == 2 or iteration == 6) 0 else 1), measured_cache.builds);
        try std.testing.expectEqual(@as(u64, if (iteration == 2 or iteration == 6) 1 else 0), measured_cache.hits);
        try std.testing.expectEqual(@as(u64, if (iteration == 5) 1 else 0), measured_cache.evictions);
        try std.testing.expect(parent.specializations.entries.items.len <= ImportedOnnxSession.max_specializations);
        const child = parent.specializations.entries.items[parent.specializations.entries.items.len - 1].session;
        try std.testing.expectEqual(parent.shared_backend_ctx, child.shared_backend_ctx);
        try std.testing.expectEqual(@as(usize, 1), child.static_runtime_inputs.len);
        const fallback = if (kind == .native) &child.cb else &child.executable.runtime.fallback_native.?.backend;
        if (kind != .native) try std.testing.expectEqual(fallback, child.executable.runtime.mesh.?.device(1).?.backend);
        if (kind == .native or kind == .cuda) try std.testing.expectEqual(parent.static_runtime_inputs[0].value, child.static_runtime_inputs[0].value);
        const transfer = @import("../graph/multi_executor.zig").transferTensor;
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

test "ONNX host outputs export directly from a final CPU fallback" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const table = try b.parameter("table", Shape.init(.f32, &.{ 2, 3 }));
    const indices = try b.parameter("indices", Shape.init(.i64, &.{ 2, 2 }));
    // Metal's resident gather accepts every axis, but GatherElements stays a
    // CPU boundary, so the activation between two of them runs in an actual
    // native fallback with the final output already on the host.
    const gathered = try b.gather(table, indices, Shape.init(.f32, &.{ 2, 2 }));
    graph.nodeMut(gathered).op.gather.axis = 1;
    graph.nodeMut(gathered).op.gather.elements = true;
    const activated = try b.relu(gathered);
    const final = try b.gather(activated, indices, Shape.init(.f32, &.{ 2, 2 }));
    graph.nodeMut(final).op.gather.axis = 1;
    graph.nodeMut(final).op.gather.elements = true;
    try graph.markOutput(final);
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    var saw_activation = false;
    for (impl.program.graph.nodes.items, 0..) |node, id| {
        if (node.op != .fused_relu) continue;
        saw_activation = true;
        const plan = &impl.executable.runtime.plan.?.base;
        try std.testing.expectEqual(graph_contracts.BackendKind.native, plan.partitions[plan.node_assignment[id]].backend);
    }
    try std.testing.expect(saw_activation);
    const Probe = struct {
        var original: @FieldType(ops_mod.ComputeBackend.VTable, "copyTensorFromBackend") = null;
        var copies: usize = 0;
        var native_relu_calls: usize = 0;
        fn nativeAssigned(ctx: *anyopaque, request: ops_mod.kernel_descriptor.Invocation) anyerror!bool {
            const accepted = try native_mod.vtable_impl.kernels.?.runAssignedKernel.?(ctx, request);
            if (accepted and request.output != null and request.descriptor.operation == .unary and request.descriptor.operation.unary == .relu) native_relu_calls += 1;
            return accepted;
        }
        fn nativeRelu(ctx: *anyopaque, input: ops_mod.CT) anyerror!ops_mod.CT {
            native_relu_calls += 1;
            return native_mod.vtable_impl.relu(ctx, input);
        }

        fn copy(ctx: *anyopaque, src: *const ops_mod.ComputeBackend, tensor: ops_mod.CT) anyerror!?ops_mod.CT {
            copies += 1;
            return original.?(ctx, src, tensor);
        }
        // The instrumented copy owns its Native buffers under its own table.
        fn physicalView(ctx: *anyopaque, request: ops_mod.physical_storage.View) anyerror!?ops_mod.CT {
            const owner = request.storage.backend.vtable;
            const kernels = owner.kernels orelse return error.ForeignPhysicalExecutionScope;
            if (kernels.implementation_table != @as(?*const anyopaque, @ptrCast(owner))) return error.ForeignPhysicalExecutionScope;
            return native_mod.physicalTensorViewForTestTable(ctx, request, owner);
        }
    };
    const fallback = impl.executable.runtime.fallback_native.?;
    var native_vtable = fallback.backend.vtable.*;
    native_vtable.relu = &Probe.nativeRelu;
    var functions = native_vtable.kernels.?.*;
    functions.runAssignedKernel = &Probe.nativeAssigned;
    functions.physicalTensorView = &Probe.physicalView;
    functions.implementation_table = &native_vtable;
    functions.acceptsImplementation = null;
    native_vtable.kernels = &functions;
    fallback.backend.vtable = &native_vtable;
    // The instrumentation preserves the implementation, so bind its vtable
    // identity to the already-prepared physical plan too.
    for (impl.executable.runtime.physical_pool.?.backends) |*bound_backend| {
        if (bound_backend.ptr == fallback.backend.ptr) bound_backend.* = fallback.backend;
    }
    Probe.native_relu_calls = 0;
    var vtable = impl.cb.vtable.*;
    Probe.original = vtable.copyTensorFromBackend;
    Probe.copies = 0;
    vtable.copyTensorFromBackend = &Probe.copy;
    impl.cb.vtable = &vtable;
    var values = try Tensor.initFloat32(a, "table", &.{ 2, 3 }, &.{ -1, 2, -3, 4, -5, 6 });
    defer values.deinit();
    var index_values = try Tensor.initInt64(a, "indices", &.{ 2, 2 }, &.{ 1, 0, 1, 0 });
    defer index_values.deinit();
    var outputs = try session.run(&.{ values, index_values }, a);
    defer {
        for (outputs) |*tensor| tensor.deinit();
        a.free(outputs);
    }
    try std.testing.expectEqualSlices(f32, &.{ 0, 2, 4, 0 }, outputs[0].asFloat32());
    try std.testing.expectEqual(@as(usize, 0), Probe.copies);
    try std.testing.expectEqual(@as(usize, 1), Probe.native_relu_calls);
    const first_stats = session.executionDiagnostics().?.execution.?;
    // GatherElements reads the host inputs directly; no physical transfer.
    try std.testing.expectEqual(@as(u64, 0), first_stats.physical_transfer_dispatches);
    try std.testing.expectEqual(@as(u64, 0), first_stats.physical_transfer_bytes);
    var resident = (try session.runResident(&.{ values, index_values }, a)).?;
    defer resident.deinit();
    try std.testing.expect(Probe.copies > 0);
    try std.testing.expectEqual(@as(usize, 2), Probe.native_relu_calls);
    const warm_stats = session.executionDiagnostics().?.execution.?;
    try std.testing.expectEqual(@as(u64, 0), warm_stats.physical_transfer_dispatches);
    try std.testing.expectEqual(@as(u64, 0), warm_stats.physical_storage_allocations);
}

test "imported onnx session preserves exported contractions and reports warm physical reuse" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |lower_fused| {
        var graph = Graph.init(a);
        defer graph.deinit();
        var b = ml.graph.Builder.init(&graph);
        const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 3 }));
        const weights = [_]f32{ 1, 0, -1, 0, 2, 0, 1, 1, 1, -2, 0, 1 };
        var initializers: [3]onnx_graph.ParameterInitializer = undefined;
        for ([_][]const u8{ "w0", "w1", "w2" }, &initializers) |name, *initializer| {
            const w = try b.parameter(name, Shape.init(.f32, &.{ 4, 3 }));
            const output = try b.linearNoBias(x, w, 2, 3, 4);
            try graph.markOutput(output);
            initializer.* = .{ .name = name, .shape = graph.node(w).output_shape, .data = .{ .f32 = &weights } };
        }
        const bytes = try onnx_graph.exportGraph(a, &graph, .{ .lower_fused = lower_fused, .parameter_initializers = &initializers });
        defer a.free(bytes);
        var directory = std.testing.tmpDir(.{});
        defer directory.cleanup();
        try directory.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
        const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "model.onnx" });
        defer a.free(path);
        var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .compiled_preferred });
        defer session.close();
        try std.testing.expect(session.configureExecutionDiagnostics(true));
        var input = try Tensor.initFloat32(a, "x", &.{ 2, 3 }, &.{ 1, 2, 3, 4, 5, 6 });
        defer input.deinit();
        for (0..3) |iteration| {
            const outputs = try session.run(&.{input}, a);
            defer {
                for (outputs) |*tensor| tensor.deinit();
                a.free(outputs);
            }
            try std.testing.expectEqual(@as(usize, 3), outputs.len);
            for (outputs) |tensor| try std.testing.expectEqualSlices(f32, &.{ -2, 4, 6, 1, -2, 10, 15, -2 }, tensor.asFloat32());
            const diagnostics = session.executionDiagnostics().?;
            try std.testing.expect(diagnostics.specializations == null);
            try std.testing.expectEqual(@as(?u64, 0), diagnostics.runtime.counters.graph_submissions);
            const stats = diagnostics.execution.?;
            try std.testing.expect(stats.assigned_kernel_dispatches > 0);
            if (iteration != 0) {
                try std.testing.expectEqual(@as(u64, 0), stats.physical_storage_allocations);
                try std.testing.expect(stats.physical_storage_reuses > 0);
            }
        }
        try std.testing.expect(session.configureExecutionDiagnostics(false));
        try std.testing.expect(session.executionDiagnostics() == null);
    }
}

test "resident staged execution retains its common context after publishing sessions close" {
    const a = std.testing.allocator;
    for ([_]BackendType{ .native, .metal }) |kind| {
        if (kind == .metal) {
            if (comptime !build_options.enable_metal) continue;
            if (!@import("metal_runtime.zig").metalDeviceAvailable()) continue;
        }
        var directory = std.testing.tmpDir(.{});
        defer directory.cleanup();
        for ([_][]const u8{ "encoder.onnx", "projection.onnx" }, 0..) |name, index| {
            var graph = Graph.init(a);
            defer graph.deinit();
            var b = ml.graph.Builder.init(&graph);
            const x = try b.parameter("x", Shape.init(.f32, &.{ 1, 4 }));
            const out = if (index == 0) try b.relu(x) else try b.neg(x);
            try graph.markOutput(out);
            const bytes = try onnx_graph.exportGraph(a, &graph, .{});
            defer a.free(bytes);
            try directory.dir.writeFile(std.testing.io, .{ .sub_path = name, .data = bytes });
        }
        const encoder_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "encoder.onnx" });
        defer a.free(encoder_path);
        const projection_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "projection.onnx" });
        defer a.free(projection_path);
        var encoder = try createSessionWithOptions(a, encoder_path, kind, .{ .graph_runtime_strategy = .compiled_preferred });
        var encoder_open = true;
        defer if (encoder_open) encoder.close();
        const common = sharedBackendContext(encoder).?;
        var input = try Tensor.initFloat32(a, "x", &.{ 1, 4 }, &.{ -2, 1, 2, -1 });
        defer input.deinit();
        var encoded = (try encoder.runResident(&.{input}, a)).?;
        var encoded_open = true;
        defer if (encoded_open) encoded.deinit();
        var next_input = try Tensor.initFloat32(a, "x", &.{ 1, 4 }, &.{ 7, 8, -9, 10 });
        defer next_input.deinit();
        var next_encoded = (try encoder.runResident(&.{next_input}, a)).?;
        defer next_encoded.deinit();
        const original_values = try encoded.backend.toFloat32(encoded.outputs[0], a);
        defer a.free(original_values);
        const next_values = try next_encoded.backend.toFloat32(next_encoded.outputs[0], a);
        defer a.free(next_values);
        try std.testing.expectEqualSlices(f32, &.{ 0, 1, 2, 0 }, original_values);
        try std.testing.expectEqualSlices(f32, &.{ 7, 8, 0, 10 }, next_values);
        encoder.close();
        encoder_open = false;
        // The output retains both storage and a stable backend handle, so a
        // subsequent stage can be prepared after its producer has retired.
        var projection = try createSessionWithOptions(a, projection_path, kind, .{ .graph_runtime_strategy = .compiled_preferred, .shared_backend_ctx = common });
        var projection_open = true;
        defer if (projection_open) projection.close();
        var projected = (try projection.runResidentInputs(&.{.{ .value = encoded.outputs[0], .backend = encoded.backend, .shape = &.{ 1, 4 }, .estimated_bytes = 16 }}, a)).?;
        defer projected.deinit();
        projection.close();
        projection_open = false;
        encoded.deinit();
        encoded_open = false;
        const values = try projected.backend.toFloat32(projected.outputs[0], a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 0, -1, -2, 0 }, values);
        if (kind == .metal) try std.testing.expect(@import("../graph/metal_partition_executor.zig").isMetalDeviceResident(projected.backend, projected.outputs[0]));
    }
}

test "imported ONNX CUDA assigned graph captures and replays with changing public inputs" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var context_probe = @import("compute_context.zig").BackendContext.init(a, .cuda, null) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    context_probe.deinit(a);
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("x", Shape.init(.f32, &.{ 1, 8 }));
    const positive = try b.absOp(x);
    var out = positive;
    for (0..8) |_| out = try b.relu(try b.add(out, positive));
    try graph.markOutput(out);
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .cuda, .{ .graph_runtime_strategy = .compiled_preferred });
    defer session.close();
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const pool = impl.executable.runtime.physical_pool.?;
    if (pool.replay_backend == null) {
        std.debug.print("ONNX replay admission={s} parameters={d} static_inputs={d}\n", .{ @tagName(pool.replay_decision), impl.program.graph.parameters.items.len, impl.static_runtime_inputs.len });
        for (impl.program.graph.nodes.items, 0..) |node, id| std.debug.print("ONNX replay node={d} op={s}\n", .{ id, @tagName(node.op) });
    }
    try std.testing.expect(pool.replay_backend != null);
    for (0..4) |iteration| {
        var values: [8]f32 = undefined;
        for (&values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i)) - 4)) * @as(f32, @floatFromInt(iteration + 1));
        var input = try Tensor.initFloat32(a, "x", &.{ 1, 8 }, &values);
        defer input.deinit();
        const outputs = try session.run(&.{input}, a);
        defer {
            for (outputs) |*output| output.deinit();
            a.free(outputs);
        }
        for (outputs[0].asFloat32(), values) |value, original| try std.testing.expectEqual(@abs(original) * 9, value);
        const snapshot = session.executionDiagnostics().?;
        if (iteration >= 2) {
            if (snapshot.execution.?.physical_graph_replays == 0) std.debug.print("ONNX replay decision={s}\n", .{@tagName(snapshot.execution.?.physical_replay)});
            try std.testing.expectEqual(@as(u64, 1), snapshot.execution.?.physical_graph_replays);
        }
    }
    // Canonicalization replaces the first add(x, x) with a scalar multiply.
    // An explicit override must use ordinary execution without changing shared
    // immutable storage; the next captured request sees the original literal.
    var literal_id: ?NodeId = null;
    for (impl.program.graph.nodes.items, 0..) |node, id| if (node.op == .constant) {
        try std.testing.expectEqual(@as(u32, 1), node.op.constant.data_len);
        try std.testing.expectEqual(@as(f32, 2), impl.program.graph.constantData(node.op.constant.data_offset, 1)[0]);
        literal_id = @intCast(id);
        break;
    };
    const original = [_]f32{ -4, -3, -2, -1, 0, 1, 2, 3 };
    const public = try impl.cb.fromFloat32Shape(&original, &.{ 1, 8 });
    defer impl.cb.free(public);
    const replacement = try impl.cb.fromFloat32Shape(&.{3}, &.{});
    defer impl.cb.free(replacement);
    {
        var overridden = try impl.executable.run(a, .{
            .runtime_inputs = &.{ .{ .node_id = impl.input_node_ids[0], .value = public }, .{ .node_id = literal_id.?, .value = replacement } },
            .activation_readbacks = .forbidden,
            .output_placement = .producer,
        });
        defer overridden.deinit(&impl.executable.runtime);
        try std.testing.expectEqual(@as(u64, 0), overridden.stats.physical_graph_replays);
        try std.testing.expectEqual(@import("../execution/stats.zig").PhysicalReplayDecision.literal_override, overridden.stats.physical_replay);
        const actual = try impl.cb.toFloat32(overridden.outputs[0], a);
        defer a.free(actual);
        for (actual, original) |value, source| try std.testing.expectEqual(@abs(source) * 10, value);
    }
    var input = try Tensor.initFloat32(a, "x", &.{ 1, 8 }, &original);
    defer input.deinit();
    const restored = try session.run(&.{input}, a);
    defer {
        for (restored) |*output| output.deinit();
        a.free(restored);
    }
    for (restored[0].asFloat32(), original) |value, source| try std.testing.expectEqual(@abs(source) * 9, value);
    try std.testing.expectEqual(@as(u64, 1), session.executionDiagnostics().?.execution.?.physical_graph_replays);
    const public_inputs = [_]RuntimeInput{.{ .node_id = impl.input_node_ids[0], .value = public }};
    var held = try impl.executable.run(a, .{ .runtime_inputs = &public_inputs, .output_placement = .producer });
    defer held.deinit(&impl.executable.runtime);
    var competing = try impl.executable.run(a, .{ .runtime_inputs = &public_inputs, .output_placement = .producer });
    defer competing.deinit(&impl.executable.runtime);
    try std.testing.expectEqual(@as(usize, 2), pool.frames.items.len);
    for (pool.replay_inputs) |binding| if (binding.constant_index != null) {
        const allocation = binding.allocation.?;
        try std.testing.expect(pool.frames.items[0].storages[allocation].? == pool.frames.items[1].storages[allocation].?);
        try std.testing.expect(pool.literal_store.?.owners[binding.constant_index.?].lease.? == pool.frames.items[0].storages[allocation].?);
    };
}

test "mixed resident stages import host controls without reading resident activations" {
    const a = std.testing.allocator;
    const stage = @import("session.zig");
    const audit_mod = @import("../execution/transfer_audit.zig");
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ 1, 4 }));
    const y = try builder.parameter("y", Shape.init(.f32, &.{ 1, 4 }));
    try graph.markOutput(try builder.add(x, y));
    try graph.markOutput(x);
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    try directory.dir.writeFile(std.testing.io, .{ .sub_path = "stage.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "stage.onnx" });
    defer a.free(path);
    var host = try Tensor.initFloat32(a, "y", &.{ 1, 4 }, &.{ 10, 20, 30, 40 });
    defer host.deinit();
    for ([_]BackendType{ .native, .metal, .cuda }) |kind| {
        if (kind == .metal) {
            if (comptime !build_options.enable_metal) continue;
            if (!@import("metal_runtime.zig").metalDeviceAvailable()) continue;
        }
        if (kind == .cuda and comptime !build_options.enable_cuda) continue;
        var session = createSessionWithOptions(a, path, kind, .{ .graph_runtime_strategy = .compiled_preferred }) catch |err| switch (err) {
            error.CudaUnavailable, error.NoCudaDevices => continue,
            else => return err,
        };
        var session_open = true;
        defer if (session_open) session.close();
        const common = sharedBackendContext(session).?;
        const stage_backend = common.stableBackend();
        const source = try stage_backend.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 1, 4 });
        // Keep the source context alive independently of the destination session.
        _ = common.retain();
        defer common.release();
        defer stage_backend.free(source);
        const inputs = [_]stage.StageInput{
            .{ .resident = .{ .value = source, .backend = stage_backend, .shape = &.{ 1, 4 }, .estimated_bytes = 16 } },
            .{ .host = host },
        };
        try std.testing.expect(session.supportsStageInputs(&inputs));
        try std.testing.expect(session.configureExecutionDiagnostics(true));
        if (kind != .native) {
            var denied_audit = audit_mod.Audit{};
            try audit_mod.begin(&denied_audit);
            defer audit_mod.end();
            // A controlled uninterruptible call cannot import even host inputs
            // until the caller supplies its explicit execution policy.
            try std.testing.expectError(error.ProcessIsolationRequired, session.runStageInputsWithControl(&inputs, a, .{}));
            try std.testing.expectEqual(@as(u64, 0), denied_audit.upload_calls);
            try std.testing.expectEqual(@as(u64, 0), executionStats(session).?.executions);
        }
        var outputs = blk: {
            var audit = audit_mod.Audit{ .forbid_activation_readbacks = true };
            try audit_mod.begin(&audit);
            defer audit_mod.end();
            const result = (try session.runStageInputsWithControl(&inputs, a, .{ .native_call_policy = .in_process })).?;
            errdefer {
                var owned = result;
                owned.deinit();
            }
            try std.testing.expectEqual(@as(u64, 0), audit.download_bytes);
            try std.testing.expectEqual(@as(u64, 0), audit.host_access_bytes);
            break :blk result;
        };
        defer outputs.deinit();
        const measured = session.executionDiagnostics() orelse return error.MissingResidentDiagnostics;
        try std.testing.expect(measured.execution.?.assigned_kernel_dispatches > 0);
        const alias_values = try outputs.backend.toFloat32(outputs.outputs[1], a);
        defer a.free(alias_values);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, alias_values);
        const values = try outputs.backend.toFloat32(outputs.outputs[0], a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 11, 22, 33, 44 }, values);
        if (kind == .native) {
            const Case = struct {
                fn run(allocator: std.mem.Allocator, target: Session, values_in: []const stage.StageInput) !void {
                    var result = (try target.runStageInputsWithControl(values_in, allocator, .{})).?;
                    defer result.deinit();
                    const row = try result.backend.toFloat32(result.outputs[0], allocator);
                    defer allocator.free(row);
                    try std.testing.expectEqualSlices(f32, &.{ 11, 22, 33, 44 }, row);
                }
            };
            try antfly_platform.allocator.checkAllAllocationFailures(a, Case.run, .{ session, @as([]const stage.StageInput, &inputs) });
        }
        session.close();
        session_open = false;
        const held = try outputs.backend.toFloat32(outputs.outputs[0], a);
        defer a.free(held);
        try std.testing.expectEqualSlices(f32, &.{ 11, 22, 33, 44 }, held);
        const unchanged = try stage_backend.toFloat32(source, a);
        defer a.free(unchanged);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, unchanged);
    }
}

test "imported ONNX prepared shape pins evicted program and returns warm charged storage" {
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ -1, 16 }));
    try graph.markOutput(try builder.neg(x));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "prepared.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "prepared.onnx" });
    defer a.free(path);
    const Admission = struct {
        controller: memory.AdmissionController = .{},
        source: memory.AdmissionLease,
        fn reserve(raw: *anyopaque, allocator: std.mem.Allocator, kind: @import("../graph/backend_contracts.zig").BackendKind, class: @import("../execution/storage_accounting.zig").Class, count: usize) !storage_admission.Reservation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return storage_admission.fromRunLease(allocator, &self.source, .{ .controller = &self.controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 1024 * 1024 }, .check_live_memory = false }, kind, class, count);
        }
    };
    var owner = Admission{ .source = undefined };
    owner.source = try owner.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 1024 * 1024 }, .{}, false);
    defer owner.controller.deinit();
    defer owner.source.release();
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    var session_alive = true;
    defer if (session_alive) session.close();
    session.run_admission = .{ .controller = &owner.controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false };
    const cap = storage_admission.Capability{ .identity = .{ .controller = &owner.controller, .backend_class = .cpu }, .context = &owner, .services = &.{ .reserve = Admission.reserve } };
    // This original quota/eviction canary exercises owned input banks. Actual
    // unaligned host storage cannot select the separate borrowed-input variant.
    var input_storage: [65]u8 align(4) = undefined;
    @memcpy(input_storage[1..], std.mem.sliceAsBytes(&@as([16]f32, @splat(3))));
    const input = Tensor{ .data = input_storage[1..], .dtype = .f32, .shape = &.{ 1, 16 }, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
    {
        var cold = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer cold.deinit();
        try std.testing.expect(cold.frame_claim == null);
        var result = try cold.run(.{ .host = &.{input} }, .host, a, null, cap);
        defer {
            for (result.host) |*output| output.deinit();
            a.free(result.host);
        }
        try std.testing.expectEqualSlices(f32, &@as([16]f32, @splat(-3)), result.host[0].asFloat32());
    }
    {
        const Policy = struct {
            fn reject(_: *anyopaque, _: []const Tensor, _: std.mem.Allocator) ![]Tensor {
                return error.WrapperPolicyRejected;
            }
        };
        var table = session.vtable.*;
        table.run = Policy.reject;
        var wrapped = session;
        wrapped.vtable = &table;
        try std.testing.expect((try prepared_mod.prepare(wrapped, .{ .tensors = &.{input} }, a, null)) == null);
        try std.testing.expectError(error.WrapperPolicyRejected, wrapped.run(&.{input}, a));
    }
    {
        var reusable = try session.admitInputs(&.{input}, a, null);
        defer reusable.deinit();
        for (0..2) |_| {
            // Direct synchronous execution owns no outer gate. Retire its
            // consumed program at an explicit current boundary before reuse.
            var cleanup = try @import("../execution/cleanup_owner.zig").Owner.beginAdmitted(session);
            defer cleanup.finishAfterUnlock();
            const outputs = try reusable.run(&.{input}, a);
            defer {
                for (outputs) |*output| output.deinit();
                a.free(outputs);
            }
            try std.testing.expectEqualSlices(f32, &@as([16]f32, @splat(-3)), outputs[0].asFloat32());
            reusable.retireExecutionWithCleanup(.{ .boundary = cleanup.epoch() });
            try std.testing.expect(reusable.prepared == null);
        }
        var larger_storage: [129]u8 align(4) = undefined;
        @memcpy(larger_storage[1..], std.mem.sliceAsBytes(&@as([32]f32, @splat(7))));
        const larger = Tensor{ .data = larger_storage[1..], .dtype = .f32, .shape = &.{ 2, 16 }, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
        const outputs = try reusable.runWithControl(&.{larger}, a, null);
        defer {
            for (outputs) |*output| output.deinit();
            a.free(outputs);
        }
        try std.testing.expectEqualSlices(f32, &@as([32]f32, @splat(-7)), outputs[0].asFloat32());
    }
    {
        var proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer proof.deinit();
        // Protected IO plus independently planned input and output banks.
        const full = memory.AdmissionAmounts{ .host_scratch_bytes = 5 * 16 * 4 };
        try std.testing.expect(proof.hasCompleteOwnedPayload());
        const selected_before: *ImportedOnnxSession = @ptrCast(@alignCast(proof.target));
        proof.deinit();
        var limited = session;
        limited.run_admission.?.limits.host_limit_bytes = full.hostTotalBytes();
        const parent_before: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
        const evictions = parent_before.specializations.stats.evictions;
        // A previously warmed second shape fills quota before the cache reaches
        // its count limit. Admission can retire only unrelated cache owners.
        var admitted = try limited.admitInputs(&.{input}, a, null);
        try std.testing.expect(parent_before.specializations.stats.evictions > evictions);
        try std.testing.expect(admitted.prepared.?.target == @as(*anyopaque, selected_before));
        admitted.deinit();
        const refs = parent_before.model_lifetime.references.load(.acquire);
        const executions = parent_before.execution_count.load(.acquire);
        var peer = try owner.controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 1 }, false);
        defer peer.release();
        if (limited.admitInputs(&.{input}, a, null)) |value| {
            var unexpected = value;
            unexpected.deinit();
            return error.ExpectedWarmOwnedBankQuotaPressure;
        } else |err| try std.testing.expectEqual(error.ResourceTemporarilyUnavailable, err);
        try std.testing.expectEqual(refs, parent_before.model_lifetime.references.load(.acquire));
        try std.testing.expectEqual(executions, parent_before.execution_count.load(.acquire));
        var warmed_routes = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer warmed_routes.deinit();
        if (warmed_routes.frame_claim) |*claim| claim.release();
        warmed_routes.frame_claim = null;
        const pool = warmed_routes.routes.?.pool;
        var released_claim = (try pool.claimWarm(cap.identity)).?;
        released_claim.release();
        var impossible = limited;
        impossible.run_admission.?.limits.host_limit_bytes -= 1;
        if (impossible.admitInputs(&.{input}, a, null)) |value| {
            var unexpected = value;
            unexpected.deinit();
            return error.ExpectedOwnedBankHardLimit;
        } else |err| try std.testing.expectEqual(error.ResourceLimitExceeded, err);
    }
    const charged_before = owner.controller.snapshot();
    {
        var mismatch = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer mismatch.deinit();
        try std.testing.expect(mismatch.frame_claim != null);
        var wrong = try Tensor.initFloat32(a, "x", &.{ 2, 8 }, &@as([16]f32, @splat(3)));
        defer wrong.deinit();
        try std.testing.expectError(error.PreparedInvocationShapeMismatch, mismatch.run(.{ .host = &.{wrong} }, .host, a, null, cap));
        try std.testing.expectEqualDeep(charged_before, owner.controller.snapshot());
    }
    {
        const Cancellation = struct {
            cancelled: bool = false,
            fn check(raw: ?*anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                if (self.cancelled) return error.Cancelled;
            }
        };
        var cancellation = Cancellation{};
        const control = InferenceExecutionControl{ .ptr = &cancellation, .check_fn = Cancellation.check };
        var cancelled = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, control)).?;
        defer cancelled.deinit();
        try std.testing.expect(cancelled.frame_claim != null);
        cancellation.cancelled = true;
        try std.testing.expectError(error.Cancelled, cancelled.run(.{ .host = &.{input} }, .host, a, control, cap));
        try std.testing.expectEqualDeep(charged_before, owner.controller.snapshot());
    }
    var warm = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
    defer warm.deinit();
    try std.testing.expect(warm.frame_claim != null);
    try std.testing.expect(warm.requirement.warm_credit.host_scratch_bytes > 0);
    const selected: *ImportedOnnxSession = @ptrCast(@alignCast(warm.target));
    const root: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    // Four new shapes evict the exact prepared child, without resolving a new
    // child under its already-issued physical storage credit.
    for (2..7) |batch| {
        const info = [_]TensorInfo{.{ .name = "x", .dtype = .f32, .shape = &.{ @intCast(batch), 16 } }};
        var other = (try prepared_mod.prepare(session, .{ .shapes = &info }, a, null)).?;
        other.deinit();
    }
    for (root.specializations.entries.items) |entry| try std.testing.expect(entry.session != selected);
    try std.testing.expectEqual(@as(usize, 1), selected.model_lifetime.references.load(.acquire));
    // The caller's owning handle may retire while this pre-admitted invocation
    // still pins both its public policy owner and exact selected program.
    session.close();
    session_alive = false;
    var result = try warm.run(.{ .host = &.{input} }, .resident, a, null, cap);
    defer result.resident.deinit();
    try std.testing.expect(warm.frame_claim.?.frame == null);
    try std.testing.expectError(error.PreparedInvocationAlreadyConsumed, warm.run(.{ .host = &.{input} }, .resident, a, null, cap));
    warm.deinit();
    const actual = try result.resident.backend.toFloat32(result.resident.outputs[0], a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, &@as([16]f32, @splat(-3)), actual);
    try std.testing.expect(owner.controller.snapshot().host_scratch_bytes > 0);
    result.resident.deinit();
    try std.testing.expectEqualDeep(memory.AdmissionAmounts{}, owner.controller.snapshot());
}

test "imported ONNX static positional alias matches its legacy callback route" {
    try expectPositionalInputCompatibility(&.{ 1, 4 }, &.{ 1, 4 }, "caller_alias", &.{ 1, 2, 3, 4 });
}

test "imported ONNX static empty identity matches its legacy callback route" {
    try expectPositionalInputCompatibility(&.{ 0, 4 }, &.{ 0, 4 }, "x", &.{});
}

test "imported ONNX can specialize an empty symbolic input without reusing its nonempty plan" {
    try expectPositionalInputCompatibility(&.{ -1, 4 }, &.{ 0, 4 }, "x", &.{});
}

fn expectPositionalInputCompatibility(declared_dimensions: []const i64, dimensions: []const i64, input_name: []const u8, values: []const f32) !void {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    try graph.markOutput(try b.parameter("x", Shape.init(.f32, declared_dimensions)));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "positional.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "positional.onnx" });
    defer a.free(path);
    const session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .interpreter });
    defer session.close();
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const symbolic = !std.mem.eql(i64, declared_dimensions, dimensions);
    try std.testing.expectEqual(symbolic, impl.source_path != null);
    var input = try Tensor.initFloat32(a, input_name, dimensions, values);
    defer input.deinit();
    // Compare the retained legacy callback and the normal prepared route.
    const legacy = try session.vtable.run(session.ptr, &.{input}, a);
    defer {
        for (legacy) |*output| output.deinit();
        a.free(legacy);
    }
    try std.testing.expectEqualSlices(f32, values, legacy[0].asFloat32());
    const prepared = try session.run(&.{input}, a);
    defer {
        for (prepared) |*output| output.deinit();
        a.free(prepared);
    }
    try std.testing.expectEqual(legacy[0].dtype, prepared[0].dtype);
    try std.testing.expectEqualSlices(i64, legacy[0].shape, prepared[0].shape);
    try std.testing.expectEqualSlices(u8, legacy[0].data, prepared[0].data);
    if (symbolic) {
        try std.testing.expectEqual(@as(usize, 1), impl.specializations.entries.items.len);
        var source = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        defer source.deinit();
        const resident_input = ResidentInput{ .value = source.outputs[0], .backend = source.backend, .shape = dimensions };
        var empty = (try session.runResidentInputs(&.{resident_input}, a)) orelse return error.MissingResidentResult;
        defer empty.deinit();
        const empty_shape = try empty.backend.tensorShape(empty.outputs[0], a);
        defer a.free(empty_shape);
        try std.testing.expectEqualSlices(i64, dimensions, empty_shape);
        var nonempty = try Tensor.initFloat32(a, input_name, &.{ 1, 4 }, &.{ 1, 2, 3, 4 });
        defer nonempty.deinit();
        const output = try session.run(&.{nonempty}, a);
        defer {
            for (output) |*tensor| tensor.deinit();
            a.free(output);
        }
        try std.testing.expectEqualSlices(f32, nonempty.asFloat32(), output[0].asFloat32());
        try std.testing.expectEqual(@as(usize, 2), impl.specializations.entries.items.len);
    }
}

const kernel_routes = @import("../execution/kernel_route.zig");
const storage_ownership = @import("../execution/storage_ownership.zig");
const PreparedRoutes = @import("../execution/prepared_routes.zig").PreparedRoutes;

/// Synchronous borrowed facts. Common text/stage signatures need no metadata
/// allocation; arbitrary larger signatures keep the same explicit ownership.
/// A provider with more physical planes remains unknown until this bounded
/// collector supports its representation, rather than truncating a proof.
const InvocationInputFacts = struct {
    const inline_inputs = 8;
    const planes_per_input = 8;
    const ResidentStorage = [inline_inputs][planes_per_input]storage_ownership.Plane;
    fixed_inputs: [inline_inputs]kernel_routes.InputBinding = undefined,
    borrowed_planes: ?*ResidentStorage = null,
    inputs: []kernel_routes.InputBinding = &.{},
    extra_inputs: ?[]kernel_routes.InputBinding = null,
    extra_planes: ?[][planes_per_input]storage_ownership.Plane = null,
    allocator: std.mem.Allocator,

    fn init(self: *InvocationInputFacts, target: *const ImportedOnnxSession, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, planes: ?*ResidentStorage) !void {
        // Do not copy or initialize inactive fixed buffers on every hot call.
        self.inputs = &.{};
        self.extra_inputs = null;
        self.extra_planes = null;
        self.borrowed_planes = planes;
        self.allocator = allocator;
        errdefer self.deinit();
        try shapes.validate();
        if (shapes.len() != target.input_node_ids.len) return error.InputArityMismatch;
        if (shapes.len() <= inline_inputs) {
            self.inputs = self.fixed_inputs[0..shapes.len()];
        } else {
            self.extra_inputs = try allocator.alloc(kernel_routes.InputBinding, shapes.len());
            if (planes != null) self.extra_planes = try allocator.alloc([planes_per_input]storage_ownership.Plane, shapes.len());
            self.inputs = self.extra_inputs.?;
        }
        const owned_ingress = try supportsOwnedHostIngress(target, shapes);
        const borrowable_host = if (comptime build_options.enable_native) (if (shapes == .tensors and target.cb.vtable == &native_mod.vtable_impl) aligned: {
            for (shapes.tensors) |tensor| if (tensor.dtype != .f32 or @intFromPtr(tensor.data.ptr) % @alignOf(f32) != 0) break :aligned false;
            break :aligned true;
        } else false) else false;
        var live_count: usize = 0;
        for (0..shapes.len()) |index| {
            const node_id = target.input_node_ids[index];
            if (node_id == ml.graph.null_node) continue;
            const fact = &self.inputs[live_count];
            live_count += 1;
            if (node_id >= target.program.graph.nodeCount()) return error.InvalidRuntimeInputNode;
            const logical = target.program.graph.node(node_id).output_shape;
            fact.* = .{ .node_id = node_id, .value = .unknown };
            // An empty tensor has shape and dtype but no backing to prove.
            // Preserve the same fact when a mixed stage imports it from host.
            if (logical.numElements() == 0) continue;
            switch (shapes.source(index)) {
                .unknown => {},
                .host_dense => {
                    const source = shapes.get(index);
                    if (source.dtype != dtypeFromShape(logical) or !std.mem.eql(i64, source.shape, logical.dims[0..logical.rank()])) continue;
                    fact.value = .{ .imported_host = .{ .logical = logical, .target = target.cb.kind(), .owned_ingress = owned_ingress, .borrowable_host = borrowable_host } };
                },
                .resident => |resident| {
                    const functions = resident.backend.vtable.kernels orelse continue;
                    if (!functions.accepts(resident.backend.vtable)) continue;
                    const query = functions.storageOwnership orelse continue;
                    const resident_planes = if (self.extra_planes) |values| &values[index] else &(self.borrowed_planes orelse return error.MissingResidentFactsStorage)[index];
                    var collector = Planes{ .storage = resident_planes };
                    _ = try query(resident.backend.ptr, resident.value, .{ .context = &collector, .visit = Planes.add });
                    if (collector.overflow or collector.count == 0) continue;
                    // Public logical dtype and real shape facts are checked
                    // independently of any packed/reduced primary plane dtype.
                    const info = shapes.get(index);
                    if (try resident.backend.tensorDType(resident.value) != info.dtype) return error.PreparedInvocationShapeMismatch;
                    var primary = false;
                    for (resident_planes[0..collector.count]) |plane| {
                        if (plane.role != .primary) continue;
                        if (!std.mem.eql(i64, plane.descriptor.shape.dims[0..plane.descriptor.shape.rank()], info.shape)) return error.PreparedInvocationShapeMismatch;
                        if (plane.descriptor.current_backend != resident.backend.kind()) return error.PreparedInvocationShapeMismatch;
                        primary = true;
                    }
                    if (!primary) continue;
                    fact.value = .{ .resident = .{
                        .logical = logical,
                        .planes = resident_planes[0..collector.count],
                        .implementation = .{ .context = resident.backend.ptr, .table = resident.backend.vtable },
                    } };
                },
            }
        }
        self.inputs = self.inputs[0..live_count];
    }

    fn needsResidentStorage(shapes: session_mod.ShapeInputs) bool {
        return switch (shapes) {
            .resident_inputs => |value| value.values.len != 0,
            .stage_inputs => |value| found: {
                for (value.values) |input| if (input == .resident) break :found true;
                break :found false;
            },
            else => false,
        };
    }

    /// Eligibility is a whole-entry metadata proof. Stage controls already
    /// enter through resident dispatch, so they retain their existing contract.
    fn supportsOwnedHostIngress(target: *const ImportedOnnxSession, shapes: session_mod.ShapeInputs) !bool {
        if (target.cb.kind() == .metal) {
            const pool = target.executable.runtime.physical_pool orelse return false;
            if (!pool.metal_frame_dispatch or !@import("../graph/metal_partition_executor.zig").ownedFramePolicyAvailable()) return false;
        }
        switch (shapes) {
            .tensors, .host_shapes => {},
            .stage_inputs, .resident_inputs => if (target.cb.kind() != .metal) return false,
            else => return false,
        }
        const functions = target.cb.vtable.kernels orelse return false;
        if (!functions.accepts(target.cb.vtable) or functions.hostInputRequirements == null or functions.createHostInput == null) return false;
        var live = false;
        for (target.input_node_ids, 0..) |node, i| {
            if (node == ml.graph.null_node) continue;
            // Public initializer overrides keep the legacy last-input-wins
            // path until their defaults have a distinct cold binding table.
            for (target.static_runtime_inputs) |input| if (input.node_id == node) return false;
            live = true;
            if (shapes.source(i) != .host_dense) continue;
            const shape = target.program.graph.node(node).output_shape;
            const actual = shapes.get(i);
            if (!@import("../execution/host_ingress.zig").rawDType(shape.dtype) or actual.dtype != dtypeFromShape(shape) or !std.mem.eql(i64, actual.shape, shape.dims[0..shape.rank()])) return false;
            const count = shape.numElements() orelse return false;
            if (count <= 0) return false;
            const requirements = (try functions.hostInputRequirements.?(target.cb.ptr, shape)) orelse return false;
            if (requirements.bytes != try std.math.mul(usize, @intCast(count), shape.dtype.byteSize()) or requirements.alignment == 0 or !std.math.isPowerOfTwo(requirements.alignment)) return false;
        }
        return live;
    }

    fn promoteOwnedDeviceInputs(self: *InvocationInputFacts, target: *const ImportedOnnxSession, selected: ?*const PreparedRoutes, shapes: session_mod.ShapeInputs) void {
        const pool = target.executable.runtime.physical_pool orelse return;
        const cuda_strict = target.cb.kind() == .cuda and target.requested_strategy == .compiled_required;
        // An all-CUDA preferred graph can capture when its typed stage
        // controls have stable banks. Keep existing F32 inputs on their
        // original route and retain ordinary placement for mixed graphs.
        const cuda_typed = target.cb.kind() == .cuda and target.requested_strategy == .compiled_preferred and pool.cuda_frame_dispatch and !pool.mixed_frame_dispatch;
        const metal = target.cb.kind() == .metal and pool.metal_frame_dispatch and !pool.mixed_frame_dispatch and !pool.metal_projection_region_candidate;
        if (!cuda_strict and !cuda_typed and !metal) return;
        for (self.inputs) |*input| {
            const logical = switch (input.value) {
                .resident => |resident| resident.logical,
                .imported_host => |host| if ((cuda_strict or cuda_typed) and shapes == .stage_inputs and selected == null) host.logical else continue,
                else => continue,
            };
            if (selected) |routes| {
                const selection = if (routes.pool.selection) |*value| value else continue;
                const saved = selection.inputs.find(input.node_id) orelse continue;
                if (saved != .imported_device) continue;
            }
            if (logical.dtype != .f32 and logical.dtype != .i32 and logical.dtype != .i64) continue;
            if (cuda_typed and logical.dtype == .f32) continue;

            if (!@import("../execution/assigned_kernel_route.zig").bindingDense(target.cb, input.value, logical)) continue;
            if (metal) {
                const service = @import("../execution/device_owned_coverage.zig").services(target.cb) orelse continue;
                const planes = input.value.resident.planes;
                if (planes.len != 1 or planes[0].descriptor.storage != .metal_buffer or planes[0].backing == null) continue;
                // Keep the exact backing when the provider can attest its root.
                if (selected == null and (service.input(target.cb.ptr, input.value, logical) catch continue)) continue;
                if (logical.dtype != .f32) {
                    const index = std.mem.indexOfScalar(ml.graph.NodeId, target.input_node_ids, input.node_id) orelse continue;
                    const source = switch (shapes.source(index)) {
                        .resident => |present| present.value,
                        else => continue,
                    };
                    const validate = target.cb.vtable.kernels.?.validatePhysicalIndexInput orelse continue;
                    validate(target.cb.ptr, source, @min(std.math.maxInt(usize), std.math.maxInt(i64))) catch continue;
                }
            }

            input.value = .{ .imported_device = .{ .logical = logical, .implementation = .{ .context = target.cb.ptr, .table = target.cb.vtable } } };
        }
    }

    /// Stage controls are uploaded before resident dispatch. Re-establish the
    /// declared dense-import contract from actual storage, rather than treating
    /// their changed union tag as a different program or trusting shape alone.
    fn satisfyImportedInputs(self: *InvocationInputFacts, target: *const ImportedOnnxSession, routes: *const PreparedRoutes) void {
        const selected = if (routes.pool.selection) |*value| value else return;
        for (self.inputs) |*actual| {
            const saved = selected.inputs.find(actual.node_id) orelse continue;
            if (saved != .imported_host or actual.value != .resident) continue;
            const host = saved.imported_host;
            if (host.owned_ingress) continue;
            const resident = actual.value.resident;
            const functions = target.cb.vtable.kernels orelse continue;
            if (resident.implementation.context != target.cb.ptr or !functions.accepts(resident.implementation.table) or host.target != target.cb.kind() or !host.logical.eq(resident.logical)) continue;
            var primary: ?storage_ownership.Plane = null;
            for (resident.planes) |plane| if (plane.role == .primary) {
                primary = plane;
            };
            const plane = primary orelse continue;
            const descriptor = plane.descriptor;
            if (plane.backing == null or plane.byte_offset != 0 or descriptor.quant_format != null or descriptor.view_source != null or descriptor.current_backend != host.target or !descriptor.shape.eq(host.logical)) continue;
            const ordinary = switch (host.target) {
                .native => descriptor.storage == .host_f32 or descriptor.storage == .host_dense,
                .metal => descriptor.storage == .metal_buffer,
                .cuda => descriptor.storage == .cuda_buffer,
                else => false,
            };
            if (!ordinary) continue;
            const dense = @import("../graph/backend_contracts.zig").TensorStrides.dense(host.logical);
            if (descriptor.strides.rank != dense.rank or !std.mem.eql(i64, descriptor.strides.values[0..dense.rank], dense.values[0..dense.rank])) continue;
            const elements = host.logical.numElements() orelse continue;
            if (elements <= 0) continue;
            const bytes = std.math.mul(usize, @intCast(elements), host.logical.dtype.byteSize()) catch continue;
            if (plane.logical_bytes != bytes or plane.readable_bytes < bytes) continue;
            actual.value = saved;
        }
    }

    const Planes = struct {
        storage: *[planes_per_input]storage_ownership.Plane,
        count: usize = 0,
        overflow: bool = false,
        fn add(raw: *anyopaque, report: storage_ownership.Report) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            switch (report) {
                .backing => {},
                .plane => |plane| {
                    if (self.count == self.storage.len) {
                        self.overflow = true;
                        return;
                    }
                    self.storage[self.count] = plane;
                    self.count += 1;
                },
            }
        }
    };

    fn deinit(self: *InvocationInputFacts) void {
        if (self.extra_planes) |values| self.allocator.free(values);
        if (self.extra_inputs) |values| self.allocator.free(values);
        self.inputs = &.{};
        self.extra_inputs = null;
        self.extra_planes = null;
        self.borrowed_planes = null;
    }
};

/// Initializers that are also public ONNX inputs remain overrideable. Only
/// model-owned non-input nodes acquire the immutable preparation contract.
fn immutableRouteBindings(allocator: std.mem.Allocator, values: []const RuntimeInput, public_inputs: []const NodeId, target_backend: *const @import("../ops/ops.zig").ComputeBackend) ![]kernel_routes.InputBinding {
    var count: usize = 0;
    for (values) |value| if (std.mem.indexOfScalar(NodeId, public_inputs, value.node_id) == null) {
        count += 1;
    };
    const facts = try allocator.alloc(kernel_routes.InputBinding, count);
    var index: usize = 0;
    for (values) |value| {
        if (std.mem.indexOfScalar(NodeId, public_inputs, value.node_id) != null) continue;
        const source = value.source_backend orelse target_backend;
        facts[index] = .{ .node_id = value.node_id, .value = .{ .tensor = .{
            .value = value.value,
            .implementation = .{ .context = source.ptr, .table = source.vtable },
        } } };
        index += 1;
    }
    return facts;
}

test "imported prepared input facts distinguish geometry dense host and actual resident before numerical work" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ 2, 2 }));
    try graph.markOutput(try builder.neg(x));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "facts.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "facts.onnx" });
    defer a.free(path);
    const session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    var host = try Tensor.initFloat32(a, "x", &.{ 2, 2 }, &.{ 1, 2, 3, 4 });
    defer host.deinit();
    const target: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const info = [_]TensorInfo{.{ .name = "x", .shape = &.{ 2, 2 }, .dtype = .f32 }};
    var metadata = (try prepared_mod.prepare(session, .{ .shapes = &info }, a, null)).?;
    defer metadata.deinit();
    try std.testing.expect(metadata.routes == null);
    var selected = (try prepared_mod.prepare(session, .{ .host_shapes = &info }, a, null)).?;
    defer selected.deinit();
    try std.testing.expect(selected.routes != null);
    {
        const routes = selected.routes.?;
        try std.testing.expect(frozenOwnedHostFacts(target, &.{host}, routes) != null);
        try std.testing.expect(frozenOwnedHostFacts(target, &.{}, routes) == null);
        try std.testing.expect(frozenOwnedHostFacts(target, &.{ host, host }, routes) == null);
        var changed = host;
        changed.name = "static-position-alias";
        try validatePreparedInputs(target, .{ .host = &.{changed} }, a);
        try std.testing.expect(frozenOwnedHostFacts(target, &.{changed}, routes) != null);
        changed = host;
        changed.dtype = .i32;
        try std.testing.expect(frozenOwnedHostFacts(target, &.{changed}, routes) == null);
        try std.testing.expectError(error.PreparedInvocationShapeMismatch, validatePreparedInputs(target, .{ .host = &.{changed} }, a));
        changed = host;
        changed.shape = &.{4};
        try std.testing.expect(frozenOwnedHostFacts(target, &.{changed}, routes) == null);
        try std.testing.expectError(error.PreparedInvocationShapeMismatch, validatePreparedInputs(target, .{ .host = &.{changed} }, a));
        changed = host;
        changed.data = host.data[0..4];
        try std.testing.expect(frozenOwnedHostFacts(target, &.{changed}, routes) == null);
        var malformed = (try prepared_mod.prepare(session, .{ .tensors = &.{changed} }, a, null)).?;
        defer malformed.deinit();
        const before_frames = routes.pool.frames.items.len;
        if (malformed.run(.{ .host = &.{changed} }, .host, a, null, null)) |unexpected| {
            for (unexpected.host) |*tensor| tensor.deinit();
            a.free(unexpected.host);
            return error.ExpectedHostBytesRejection;
        } else |err| try std.testing.expectEqual(error.InvalidHostIngressBinding, err);
        try std.testing.expectEqual(before_frames, routes.pool.frames.items.len);
        var live = (try prepared_mod.prepare(session, .{ .tensors = &.{host} }, a, null)).?;
        defer live.deinit();
        host.asFloat32Mut()[0] = 9;
        const outputs = try live.run(.{ .host = &.{host} }, .host, a, null, null);
        defer {
            for (outputs.host) |*tensor| tensor.deinit();
            a.free(outputs.host);
        }
        try std.testing.expectEqualSlices(f32, &.{ -9, -2, -3, -4 }, outputs.host[0].asFloat32());
        host.asFloat32Mut()[0] = 1;
    }

    const source_backend = target.shared_backend_ctx.stableBackend();
    const tensor = try source_backend.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
    defer source_backend.free(tensor);
    const resident = [_]ResidentInput{.{ .value = tensor, .backend = source_backend }};
    {
        const other = try source_backend.fromFloat32Shape(&.{ 5, 6, 7, 8 }, &.{ 2, 2 });
        defer source_backend.free(other);
        const replacement = [_]ResidentInput{.{ .value = other, .backend = source_backend }};
        var first_storage: InvocationInputFacts.ResidentStorage = undefined;
        var second_storage: InvocationInputFacts.ResidentStorage = undefined;
        var first_facts: InvocationInputFacts = undefined;
        try first_facts.init(target, .{ .resident_inputs = .{ .info = &info, .values = &resident } }, a, &first_storage);
        defer first_facts.deinit();
        var second_facts: InvocationInputFacts = undefined;
        try second_facts.init(target, .{ .resident_inputs = .{ .info = &info, .values = &replacement } }, a, &second_storage);
        defer second_facts.deinit();
        try std.testing.expect(first_facts.inputs[0].value == .resident and second_facts.inputs[0].value == .resident);
        const original = first_facts.inputs[0].value.resident.planes[0].backing orelse return error.MissingOriginalBacking;
        const changed = second_facts.inputs[0].value.resident.planes[0].backing orelse return error.MissingReplacementBacking;
        try std.testing.expect(!std.meta.eql(original, changed));
        // Both queries remain live together and the first borrowed plane is
        // unchanged by the second query's independent stack storage.
        try std.testing.expectEqualDeep(original, first_facts.inputs[0].value.resident.planes[0].backing.?);
    }

    const strided = try source_backend.primTranspose(tensor, &.{ 1, 0 }, &.{ 2, 2 });
    defer source_backend.free(strided);
    const incompatible = [_]ResidentInput{.{ .value = strided, .backend = source_backend }};
    const before = target.execution_count.load(.acquire);
    if (selected.run(.{ .resident = &incompatible }, .resident, a, null, null)) |unexpected| {
        var owned = unexpected.resident;
        owned.deinit();
        return error.ExpectedStridedBindingRejection;
    } else |err| try std.testing.expectEqual(error.PreparedKernelBindingChanged, err);
    try std.testing.expectEqual(before, target.execution_count.load(.acquire));
    // An owned raw-host bank cannot be fulfilled by a different resident
    // tensor, even with equal dense geometry. Reject before numerical work.
    var owned_host = (try prepared_mod.prepare(session, .{ .host_shapes = &info }, a, null)).?;
    defer owned_host.deinit();
    if (owned_host.run(.{ .resident = &resident }, .resident, a, null, null)) |unexpected| {
        var output = unexpected.resident;
        output.deinit();
        return error.ExpectedOwnedHostBindingRejection;
    } else |failure| try std.testing.expectEqual(error.PreparedKernelBindingChanged, failure);
    try std.testing.expectEqual(before, target.execution_count.load(.acquire));
    // Stage controls have already been imported when resident dispatch starts.
    // Their declared contract intentionally retains that ordinary handoff.
    const controls = [_]session_mod.StageInput{.{ .host = host }};
    var imported = (try prepared_mod.prepare(session, .{ .stage_inputs = .{ .info = &info, .values = &controls } }, a, null)).?;
    defer imported.deinit();
    var imported_result = try imported.run(.{ .resident = &resident }, .resident, a, null, null);
    defer imported_result.resident.deinit();
    const imported_values = try source_backend.toFloat32(imported_result.resident.outputs[0], a);
    defer a.free(imported_values);
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, imported_values);
    var known = (try prepared_mod.prepare(session, .{ .resident_inputs = .{ .info = &info, .values = &resident } }, a, null)).?;
    defer known.deinit();
    try std.testing.expect(known.routes != null);
    var result = try known.run(.{ .resident = &resident }, .resident, a, null, null);
    defer result.resident.deinit();
    const actual = try source_backend.toFloat32(result.resident.outputs[0], a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, actual);
    const Case = struct {
        fn run(allocator: std.mem.Allocator, value: Session, infos: []const TensorInfo, values: []const ResidentInput) !void {
            var invocation = (try prepared_mod.prepare(value, .{ .resident_inputs = .{ .info = infos, .values = values } }, allocator, null)).?;
            defer invocation.deinit();
            var output = try invocation.run(.{ .resident = values }, .resident, allocator, null, null);
            defer output.resident.deinit();
        }
    };
    try antfly_platform.allocator.checkAllAllocationFailures(a, Case.run, .{ session, @as([]const TensorInfo, &info), @as([]const ResidentInput, &resident) });
}

test "imported ONNX CUDA prepared host ingress uses declared buffers through replay and producer retirement" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var context_probe = @import("compute_context.zig").BackendContext.init(a, .cuda, null) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    context_probe.deinit(a);
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("x", Shape.init(.f32, &.{ 1, 8 }));
    var out = try b.absOp(x);
    for (0..8) |_| out = try b.neg(try b.absOp(out));
    try graph.markOutput(out);
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "model.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "model.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .cuda, .{ .graph_runtime_strategy = .compiled_preferred });
    var session_open = true;
    defer if (session_open) session.close();
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const audit_mod = @import("../execution/transfer_audit.zig");
    // Raw byte ingress must not require caller payload alignment.
    var raw: [33]u8 align(@alignOf(f32)) = undefined;
    const input = Tensor{ .data = raw[1..], .dtype = .f32, .shape = &.{ 1, 8 }, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
    var held: ?ResidentOutputs = null;
    defer if (held) |*value| value.deinit();
    for (0..4) |iteration| {
        var expected: [8]f32 = undefined;
        for (&expected, 0..) |*value, index| {
            const signed = @as(f32, @floatFromInt(@as(i32, @intCast(index)) - 4)) * @as(f32, @floatFromInt(iteration + 1));
            std.mem.writeInt(u32, raw[1 + index * 4 ..][0..4], @bitCast(signed), .little);
            value.* = -@abs(signed);
        }
        var invocation = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer invocation.deinit();
        const routes = invocation.routes orelse return error.MissingPreparedKernelRoute;
        try std.testing.expectEqual(@as(usize, 1), routes.pool.host_input_plans.len);
        var audit = audit_mod.Audit{ .forbid_device_host_access = true };
        const d2d_before = impl.shared_backend_ctx.ctx.cuda.stats.d2d_bytes;
        try audit_mod.begin(&audit);
        var result = invocation.run(.{ .host = &.{input} }, .resident, a, null, null) catch |err| {
            audit_mod.end();
            return err;
        };
        audit_mod.end();
        var result_open = true;
        defer if (result_open) result.resident.deinit();
        try std.testing.expectEqual(@as(u64, 1), audit.upload_calls);
        try std.testing.expectEqual(@as(u64, 32), audit.upload_bytes);
        try std.testing.expectEqual(@as(u64, 0), audit.download_calls);
        try std.testing.expectEqual(d2d_before, impl.shared_backend_ctx.ctx.cuda.stats.d2d_bytes);
        try std.testing.expectEqual(@as(u64, 0), session.executionDiagnostics().?.execution.?.physical_input_copies);
        if (iteration >= 2) try std.testing.expectEqual(@as(u64, 1), session.executionDiagnostics().?.execution.?.physical_graph_replays);
        const actual = try result.resident.backend.toFloat32(result.resident.outputs[0], a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, &expected, actual);
        if (iteration == 3) {
            held = result.resident;
            result_open = false;
        }
    }
    session.close();
    session_open = false;
    const after_close = try held.?.backend.toFloat32(held.?.outputs[0], a);
    defer a.free(after_close);
    try std.testing.expectEqualSlices(f32, &.{ -16, -12, -8, -4, 0, -4, -8, -12 }, after_close);
}

fn expectStaticReducedHostCompatibility(comptime dtype: DType) !void {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    try graph.markOutput(try builder.neg(x));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "typed-host.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "typed-host.onnx" });
    defer a.free(path);
    const session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    var values: [4]u16 = if (dtype == .f16) .{ 0x3c00, 0x4000, 0x4200, 0x4400 } else .{ 0x3f80, 0x4000, 0x4040, 0x4080 };
    const input = Tensor{ .data = std.mem.sliceAsBytes(&values), .dtype = dtype, .shape = &.{4}, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false, .data_alignment = .of(u16) };
    // First establish the old numerical behavior without the new prepared
    // boundary. The baseline never needs to touch invalid or freed memory.
    const legacy = try session.vtable.run(session.ptr, &.{input}, a);
    defer {
        for (legacy) |*output| output.deinit();
        a.free(legacy);
    }
    try std.testing.expectEqual(@as(usize, 1), legacy.len);
    const expected = try legacy[0].toOwnedF32(a);
    defer a.free(expected);
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, expected);
    const actual = try session.run(&.{input}, a);
    defer {
        for (actual) |*output| output.deinit();
        a.free(actual);
    }
    try std.testing.expectEqual(legacy[0].dtype, actual[0].dtype);
    try std.testing.expectEqualSlices(i64, legacy[0].shape, actual[0].shape);
    try std.testing.expectEqualSlices(u8, legacy[0].data, actual[0].data);
}

test "imported static Native F16 host coercion matches legacy callback" {
    try expectStaticReducedHostCompatibility(.f16);
}
test "imported static Native BF16 host coercion matches legacy callback" {
    try expectStaticReducedHostCompatibility(.bf16);
}

test "complete Native Neg payload admits exact cold warm and retained input peaks without legacy guesses" {
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    try graph.markOutput(try builder.neg(x));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "tight-native.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "tight-native.onnx" });
    defer a.free(path);
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    var session_live = true;
    defer if (session_live) session.close();
    session.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 80, .combined_limit_bytes = 80 }, .static_workspace_bytes = 1024, .check_live_memory = false };
    var unaligned_input: [17]u8 align(4) = undefined;
    @memcpy(unaligned_input[1..], std.mem.sliceAsBytes(&[_]f32{ 1, 2, 3, 4 }));
    const input = Tensor{ .data = unaligned_input[1..], .dtype = .f32, .shape = &.{4}, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
    var proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
    try std.testing.expect(proof.hasCompleteOwnedPayload());
    try std.testing.expectEqual(@as(usize, 32), proof.requirement.physical.host_scratch_bytes);
    proof.deinit();
    // A complete physical program cannot reinterpret a caller's explicit
    // reservation as a replaceable guess. Only its producer can opt in.
    try std.testing.expectEqual(.mandatory, session.run_admission.?.static_workspace_kind);
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitInputs(&.{input}, a, null));
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
    session.run_admission.?.static_workspace_kind = .estimate;
    // Declared peak preserves 48B protected IO plus 16B input and16B output banks.
    const request = try session.planRun(&.{input}, null);
    const plan = try session.run_admission.?.planRequest(request, session.outputInfo());
    try std.testing.expectEqual(@as(usize, 48), plan.protected.host_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 1024), plan.compatibility.host_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 0), plan.opaque_compatibility.host_scratch_bytes);
    var too_small = session;
    too_small.run_admission.?.limits.host_limit_bytes = 79;
    try std.testing.expectError(error.ResourceLimitExceeded, too_small.admitInputs(&.{input}, a, null));
    const first = try session.run(&.{input}, a);
    var first_live = true;
    defer if (first_live) {
        for (first) |*value| value.deinit();
        a.free(first);
    };
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, first[0].asFloat32());
    const retained = try session_mod.retainedOutputAmounts(first, false);
    try std.testing.expectEqual(@as(usize, 32) + retained.host_scratch_bytes, controller.snapshot().host_scratch_bytes);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, session.admitInputs(&.{input}, a, null));
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, first[0].asFloat32());
    for (first) |*value| value.deinit();
    a.free(first);
    first_live = false;
    try std.testing.expectEqual(@as(usize, 32), controller.snapshot().host_scratch_bytes);
    {
        var peer = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 1 }, false);
        defer peer.release();
        try std.testing.expectError(error.ResourceTemporarilyUnavailable, session.admitInputs(&.{input}, a, null));
        try std.testing.expectEqual(@as(usize, 33), controller.snapshot().host_scratch_bytes);
    }
    for (0..3) |_| {
        var permit = try session.admitInputs(&.{input}, a, null);
        defer permit.deinit();
        try std.testing.expect(permit.prepared.?.hasCompleteOwnedPayload());
        try std.testing.expectEqual(@as(usize, 48), permit.lease.?.amounts.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, 80), controller.snapshot().host_scratch_bytes);
        const outputs = try permit.run(&.{input}, a);
        defer {
            for (outputs) |*value| value.deinit();
            a.free(outputs);
        }
        try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, outputs[0].asFloat32());
    }
    try std.testing.expectEqual(@as(usize, 32), controller.snapshot().host_scratch_bytes);
    {
        var preprocessing = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 16 }, false);
        defer preprocessing.release();
        var credited = request;
        credited.pre_admitted_host_bytes = 16;
        var permit = try session.admitShapeRequest(.{ .tensors = &.{input} }, credited, a, null);
        defer permit.deinit();
        try std.testing.expectEqual(@as(usize, 32), permit.lease.?.amounts.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, 80), controller.snapshot().host_scratch_bytes);
    }
    const infos = [_]TensorInfo{.{ .name = "x", .dtype = .f32, .shape = &.{4} }};
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapes(&infos, 4, a, null));
    var explicit = request;
    explicit.workspace_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapeRequest(.{ .tensors = &.{input} }, explicit, a, null));
    explicit.workspace_planned = true;
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapeRequest(.{ .tensors = &.{input} }, explicit, a, null));
    var opaque_session = session;
    opaque_session.run_admission.?.opaque_workspace_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, opaque_session.admitInputs(&.{input}, a, null));
    var profiled = session;
    profiled.run_admission.?.model_profile.hidden_size = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, profiled.admitInputs(&.{input}, a, null));
    try std.testing.expectEqual(@as(usize, 32), controller.snapshot().host_scratch_bytes);
    const held = try session.run(&.{input}, a);
    defer {
        for (held) |*value| value.deinit();
        a.free(held);
    }
    const held_amounts = try session_mod.retainedOutputAmounts(held, false);
    session.close();
    session_live = false;
    try std.testing.expectEqual(held_amounts.host_scratch_bytes, controller.snapshot().host_scratch_bytes);
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, held[0].asFloat32());
}

test "complete Native host shape permit accepts unaligned F32 through declared input bank at 80 bytes" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    try graph.markOutput(try b.neg(x));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "unaligned-native.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "unaligned-native.onnx" });
    defer a.free(path);
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer controller.deinit();
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    session.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 80, .combined_limit_bytes = 80 }, .static_workspace_bytes = 1024, .static_workspace_kind = .estimate, .check_live_memory = false };
    var storage: [17]u8 = undefined;
    const offset: usize = if (@intFromPtr(&storage) % 4 == 0) 1 else 0;
    const raw = storage[offset..][0..16];
    const values = [_]f32{ 1, 2, 3, 4 };
    @memcpy(raw, std.mem.sliceAsBytes(&values));
    try std.testing.expect(@intFromPtr(raw.ptr) % 4 != 0);
    const input = Tensor{ .data = raw, .dtype = .f32, .shape = &.{4}, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
    const infos = [_]TensorInfo{.{ .name = "x", .dtype = .f32, .shape = &.{4} }};
    for (0..3) |iteration| {
        var permit = try session.admitHostShapes(&infos, 4, a, null);
        defer permit.deinit();
        try std.testing.expect(permit.prepared.?.hasCompleteOwnedPayload());
        try std.testing.expectEqual(@as(usize, 32), permit.prepared.?.requirement.physical.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, if (iteration == 0) 80 else 48), permit.lease.?.amounts.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, 80), controller.snapshot().host_scratch_bytes);
        const outputs = try permit.run(&.{input}, a);
        defer {
            for (outputs) |*output| output.deinit();
            a.free(outputs);
        }
        try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, outputs[0].asFloat32());
    }
}

test "complete Native scalar reduction declares the large input bank and rejects one byte below its full peak" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("x", Shape.init(.f32, &.{16}));
    try graph.markOutput(try b.reduceSum(x, &.{0}));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "scalar-native.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "scalar-native.onnx" });
    defer a.free(path);
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer controller.deinit();
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    session.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 140, .combined_limit_bytes = 140 }, .static_workspace_bytes = 4096, .static_workspace_kind = .estimate, .check_live_memory = false };
    var values: [16]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = @floatFromInt(i + 1);
    var input = try Tensor.initFloat32(a, "x", &.{16}, &values);
    defer input.deinit();
    const infos = [_]TensorInfo{.{ .name = "x", .dtype = .f32, .shape = &.{16} }};
    var proof = (try prepared_mod.prepare(session, .{ .host_shapes = &infos }, a, null)).?;
    try std.testing.expect(proof.hasCompleteOwnedPayload());
    try std.testing.expectEqual(@as(usize, 68), proof.requirement.physical.host_scratch_bytes);
    proof.deinit();
    const request = try session.planRun(&.{input}, null);
    const plan = try session.run_admission.?.planRequest(request, session.outputInfo());
    try std.testing.expectEqual(@as(usize, 72), plan.protected.host_scratch_bytes);
    var short = session;
    short.run_admission.?.limits.host_limit_bytes = 139;
    try std.testing.expectError(error.ResourceLimitExceeded, short.admitHostShapes(&infos, 16, a, null));
    for (0..3) |iteration| {
        var permit = try session.admitHostShapes(&infos, 16, a, null);
        defer permit.deinit();
        try std.testing.expect(permit.prepared.?.hasCompleteOwnedPayload());
        try std.testing.expectEqual(@as(usize, if (iteration == 0) 140 else 72), permit.lease.?.amounts.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, 140), controller.snapshot().host_scratch_bytes);
        const output = try permit.run(&.{input}, a);
        defer {
            for (output) |*tensor| tensor.deinit();
            a.free(output);
        }
        try std.testing.expectEqualSlices(f32, &.{136}, output[0].asFloat32());
    }
    try std.testing.expectEqual(@as(usize, 68), controller.snapshot().host_scratch_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, short.admitHostShapes(&infos, 16, a, null));
}

/// Observe the real Native payload allocations and real export/adoption path.
/// Runtime metadata uses the independent test allocator, so equal-sized graph
/// value tables are not mislabeled as tensor payloads.
const NativePayloadPeakTrace = struct {
    backing: std.mem.Allocator,
    active: bool = false,
    input_bytes: usize,
    output_bytes: usize,
    live: usize = 0,
    peak: usize = 0,
    allocations: usize = 0,
    records: [32]struct { address: usize = 0, bytes: usize = 0, live: bool = false } = @splat(.{}),
    fn allocator(self: *@This()) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &table };
    }
    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, address: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const pointer = self.backing.rawAlloc(len, alignment, address) orelse return null;
        if (self.active and (len == self.input_bytes or len == self.output_bytes)) {
            for (&self.records) |*record| if (!record.live) {
                record.* = .{ .address = @intFromPtr(pointer), .bytes = len, .live = true };
                self.live += len;
                self.peak = @max(self.peak, self.live);
                self.allocations += 1;
                return pointer;
            };
            self.backing.rawFree(pointer[0..len], alignment, address);
            return null;
        }
        return pointer;
    }
    fn resize(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize, _: usize) bool {
        return false;
    }
    fn remap(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize, _: usize) ?[*]u8 {
        return null;
    }
    fn free(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, address: usize) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        for (&self.records) |*record| if (record.live and record.address == @intFromPtr(bytes.ptr)) {
            std.debug.assert(record.bytes == bytes.len);
            self.live -= record.bytes;
            record.live = false;
            break;
        };
        self.backing.rawFree(bytes, alignment, address);
    }
    fn owns(self: *const @This(), address: usize, bytes: usize) bool {
        for (self.records) |record| if (record.live and record.address == address and record.bytes == bytes) return true;
        return false;
    }
    const table = std.mem.Allocator.VTable{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };
};
fn nativeIngressObservedPeak(comptime unaligned: bool, comptime reduce: bool) !void {
    const a = std.testing.allocator;
    const count = if (reduce) 16 else 4;
    const output_count = if (reduce) 1 else count;
    const source_bytes = count * 4;
    const output_bytes = output_count * 4;
    var trace = NativePayloadPeakTrace{ .backing = a, .input_bytes = source_bytes, .output_bytes = output_bytes };
    const observed = trace.allocator();
    var context = try @import("compute_context.zig").BackendContext.init(observed, .native, null);
    defer context.deinit(observed);
    const cb = context.computeBackend();
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("x", Shape.init(.f32, &.{count}));
    const output = if (reduce) try b.reduceSum(x, &.{0}) else try b.neg(x);
    try graph.markOutput(output);
    var program = try @import("../execution/program.zig").ModelProgram.init(a, &graph, &.{.{ .name = "x", .node_id = x, .kind = .input }});
    defer program.deinit();
    var executable = try @import("../execution/executable.zig").prepare(a, &program, &cb, .partitioned);
    var executable_live = true;
    defer if (executable_live) executable.deinit();
    const node = program.id_map[x];
    const pool = executable.runtime.physical_pool orelse return error.MissingPhysicalPool;
    const routes = (try pool.prepareRoutes(&.{.{ .node_id = node, .value = .{ .imported_host = .{ .logical = program.graph.node(node).output_shape, .target = .native, .owned_ingress = true } } }})) orelse return error.MissingPreparedKernelRoute;
    var routes_live = true;
    defer if (routes_live) routes.release();
    try std.testing.expect(routes.pool.completeOwnedPayload() != null);
    var values: [count]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = @floatFromInt(i + 1);
    var raw_storage: [source_bytes + 1]u8 = undefined;
    const offset: usize = if (@intFromPtr(&raw_storage) % 4 == 0) 1 else 0;
    const source = if (unaligned) source: {
        const bytes = raw_storage[offset..][0..source_bytes];
        @memcpy(bytes, std.mem.sliceAsBytes(&values));
        break :source bytes;
    } else std.mem.sliceAsBytes(&values);
    if (unaligned) try std.testing.expect(@intFromPtr(source.ptr) % 4 != 0);
    const input = Tensor{ .data = source, .dtype = .f32, .shape = &.{count}, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
    trace.active = true;
    var result = try executable.run(a, .{ .host_inputs = &.{.{ .node_id = node, .value = &input }}, .prepared_routes = routes });
    var result_live = true;
    defer if (result_live) result.deinit(&executable.runtime);
    try std.testing.expectEqual(source_bytes + output_bytes, trace.live);
    try std.testing.expectEqual(@as(usize, 2), trace.allocations);
    // Verify both counted allocations are the actual admitted tensor banks,
    // not two convenient allocator events having the expected byte lengths.
    const Collector = struct {
        trace: *const NativePayloadPeakTrace,
        count: usize = 0,
        fn add(raw: *anyopaque, report: storage_ownership.Report) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (report == .backing) {
                const bytes = report.backing.requested_bytes orelse return error.UnknownPayloadBacking;
                if (!self.trace.owns(report.backing.identity.base, bytes)) return error.UnobservedPayloadBacking;
                self.count += 1;
            }
        }
    };
    var collector = Collector{ .trace = &trace };
    for (routes.pool.frames.items[0].storages) |maybe| if (maybe) |lease| {
        _ = try cb.vtable.kernels.?.storageOwnership.?(cb.ptr, lease.tensor, .{ .context = &collector, .visit = Collector.add });
    };
    try std.testing.expectEqual(@as(usize, 2), collector.count);
    const exported = (try cb.exportTensorData(result.outputs[0], observed)) orelse return error.MissingNativeExport;
    const logical = program.graph.node(program.id_map[output]).output_shape;
    const shape = logical.dims[0..logical.rank()];
    var host = try tensorFromExportedData(observed, "output", shape, exported);
    var host_live = true;
    defer if (host_live) host.deinit();
    try std.testing.expect(trace.owns(@intFromPtr(host.data.ptr), output_bytes));
    try std.testing.expectEqual(source_bytes + 2 * output_bytes, trace.live);
    try std.testing.expectEqual(@as(usize, 3), trace.allocations);
    // Caller input remains live for the complete interval. Native exports one
    // independent payload and adopts it; the protected 2-output policy stays
    // conservative rather than being borrowed to fund input normalization.
    try std.testing.expectEqual(@as(usize, 2 * source_bytes + 2 * output_bytes), source_bytes + trace.peak);
    const numeric = try host.toOwnedF32(a);
    defer a.free(numeric);
    if (reduce) {
        try std.testing.expectEqualSlices(f32, &.{136}, numeric);
    } else {
        try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4 }, numeric);
    }
    host.deinit();
    host_live = false;
    result.deinit(&executable.runtime);
    result_live = false;
    routes.release();
    routes_live = false;
    executable.deinit();
    executable_live = false;
    try std.testing.expectEqual(@as(usize, 0), trace.live);
}
test "Native planned ingress observed aligned Neg payload peak includes live caller and export" {
    try nativeIngressObservedPeak(false, false);
}
test "Native planned ingress observed unaligned Neg payload peak includes live caller and export" {
    try nativeIngressObservedPeak(true, false);
}
test "Native planned ingress observed scalar reduction peak includes its large live input bank" {
    try nativeIngressObservedPeak(true, true);
}

// Opt-in same-binary timing of public prepared entry versus the raw callback.
const NativeOwnedPerf = struct {
    const samples = 21;
    const Arm = enum { raw, owned };
    const Phase = enum { AApre, AB, BA, AApost };
    fn now() !u64 {
        var ts: std.posix.timespec = undefined;
        if (std.posix.errno(std.posix.system.clock_gettime(.MONOTONIC, &ts)) != .SUCCESS) return error.PerformanceClockUnavailable;
        return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec);
    }
    fn invoke(session: Session, arm: Arm, inputs: []const Tensor, a: std.mem.Allocator) ![]Tensor {
        return switch (arm) {
            .raw => session.vtable.run(session.ptr, inputs, a),
            .owned => session.run(inputs, a),
        };
    }
    fn dispose(outputs: []Tensor, a: std.mem.Allocator) void {
        for (outputs) |*tensor| tensor.deinit();
        a.free(outputs);
    }
    fn verify(session: Session, arm: Arm, input: Tensor, expected: []const f32, rows: i64, cols: i64, a: std.mem.Allocator) !void {
        const outputs = try invoke(session, arm, &.{input}, a);
        defer dispose(outputs, a);
        try std.testing.expectEqual(@as(usize, 1), outputs.len);
        try std.testing.expectEqual(DType.f32, outputs[0].dtype);
        try std.testing.expectEqualSlices(i64, &.{ rows, cols }, outputs[0].shape);
        try std.testing.expectEqualSlices(f32, expected, outputs[0].asFloat32());
    }
    fn batch(session: Session, arm: Arm, input: Tensor, iterations: usize, a: std.mem.Allocator, checksum: *f64) !u64 {
        const begin = try now();
        for (0..iterations) |_| {
            const outputs = try invoke(session, arm, &.{input}, a);
            const values = outputs[0].asFloat32();
            checksum.* += @as(f64, values[0]) + @as(f64, values[values.len - 1]);
            // Both APIs publish an independent fully materialized host Tensor.
            // Cleanup stays inside the timed loop so output leases never force
            // extra frames and both arms have identical object lifetimes.
            dispose(outputs, a);
        }
        return (try now()) - begin;
    }
    fn sorted(values: [samples]u64) [samples]u64 {
        var result = values;
        std.mem.sort(u64, &result, {}, std.sort.asc(u64));
        return result;
    }
    fn runCase(a: std.mem.Allocator, layouts: bool, rows: usize, cols: usize, admitted: bool) !void {
        const count = try std.math.mul(usize, rows, cols);
        const shape = [_]i64{ @intCast(rows), @intCast(cols) };
        var graph = Graph.init(a);
        defer graph.deinit();
        var b = ml.graph.Builder.init(&graph);
        const x = try b.parameter("x", Shape.init(.f32, &shape));
        const out = if (layouts) chain: {
            const joined = try b.concat(x, x, 1);
            const cut = try b.sliceLastDim(joined, @intCast(cols / 2), @intCast(cols / 2 + cols));
            const selection = try a.alloc(f32, rows);
            defer a.free(selection);
            for (selection, 0..) |*value, i| value.* = @floatFromInt(rows - 1 - i);
            const indices = try b.tensorConst(selection, Shape.init(.f32, &.{@intCast(rows)}));
            break :chain try b.gather(cut, indices, Shape.init(.f32, &shape));
        } else try b.neg(x);
        try graph.markOutput(out);
        const model = try onnx_graph.exportGraph(a, &graph, .{});
        defer a.free(model);
        var dir = std.testing.tmpDir(.{});
        defer dir.cleanup();
        try dir.dir.writeFile(std.testing.io, .{ .sub_path = "native-owned-perf.onnx", .data = model });
        const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "native-owned-perf.onnx" });
        defer a.free(path);
        var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
        defer controller.deinit();
        var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
        defer session.close();
        if (admitted) session.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{}, .static_workspace_bytes = 4096, .static_workspace_kind = .estimate, .check_live_memory = false };
        const values = try a.alloc(f32, count);
        defer a.free(values);
        for (values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 251)) - 125)) / 16;
        const expected = try a.alloc(f32, count);
        defer a.free(expected);
        for (expected, 0..) |*value, i| {
            const row = i / cols;
            const col = i % cols;
            value.* = if (layouts) values[(rows - 1 - row) * cols + (col + cols / 2) % cols] else -values[i];
        }
        var input = try Tensor.initFloat32(a, "x", &shape, values);
        defer input.deinit();
        // This cold assertion records which implementation the public entry
        // will execute. A compatibility fallback must not be timed as owned.
        {
            var prepared = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
            defer prepared.deinit();
            const routes = prepared.routes orelse return error.MissingPreparedKernelRoute;
            try std.testing.expectEqual(@as(usize, 1), routes.pool.host_input_plans.len);
            if (!prepared.hasCompleteOwnedPayload()) {
                std.debug.print("NATIVE_PERF_COLD graph={s} rows={d} cols={d} coverage={s} reason={s} frame_dispatch={} regions={d}\n", .{ if (layouts) "layouts" else "neg", rows, cols, @tagName(std.meta.activeTag(routes.pool.payload_coverage)), if (routes.pool.payload_coverage == .compatibility) @tagName(routes.pool.payload_coverage.compatibility) else "none", routes.pool.native_frame_dispatch, routes.pool.regions.len });
                return error.NativePerfMissingCompletePayloadWitness;
            }
            var operations: [3]bool = @splat(false);
            for (routes.pool.kernels) |maybe| if (maybe) |kernel| switch (kernel.descriptor.operation) {
                .concat => operations[0] = true,
                .slice => operations[1] = true,
                .gather => operations[2] = true,
                else => {},
            };
            if (layouts) try std.testing.expect(operations[0] and operations[1] and operations[2]);
        }
        try verify(session, .raw, input, expected, shape[0], shape[1], a);
        try verify(session, .owned, input, expected, shape[0], shape[1], a);
        const iterations: usize = if (count <= 64) 128 else if (count <= 32768) 16 else 4;
        var checksum: f64 = 0;
        for (0..8) |_| {
            _ = try batch(session, .raw, input, 1, a, &checksum);
            _ = try batch(session, .owned, input, 1, a, &checksum);
        }
        inline for (.{ Phase.AApre, Phase.AB, Phase.BA, Phase.AApost }) |phase| {
            const arms: [2]Arm = switch (phase) {
                .AApre, .AApost => .{ .raw, .raw },
                .AB => .{ .raw, .owned },
                .BA => .{ .owned, .raw },
            };
            var timings: [2][samples]u64 = undefined;
            for (0..samples) |sample| {
                timings[0][sample] = try batch(session, arms[0], input, iterations, a, &checksum);
                timings[1][sample] = try batch(session, arms[1], input, iterations, a, &checksum);
            }
            // Full payload parity is deliberately outside timing. The timed
            // loop still fully exports/deinitializes identical host outputs.
            try verify(session, arms[0], input, expected, shape[0], shape[1], a);
            try verify(session, arms[1], input, expected, shape[0], shape[1], a);
            inline for (0..2) |arm| {
                const ordered = sorted(timings[arm]);
                std.debug.print("NATIVE_OWNED_PERF {{\"graph\":\"{s}\",\"rows\":{d},\"cols\":{d},\"admitted\":{},\"phase\":\"{s}\",\"arm\":{d},\"route\":\"{s}\",\"samples\":{d},\"iterations\":{d},\"p50_batch_ns\":{d},\"p95_batch_ns\":{d},\"parity\":true}}\n", .{ if (layouts) "concat_slice_gather" else "neg", rows, cols, admitted, @tagName(phase), arm, @tagName(arms[arm]), samples, iterations, ordered[samples / 2], ordered[samples * 95 / 100] });
            }
        }
        std.debug.print("NATIVE_OWNED_CHECKSUM graph={s} rows={d} cols={d} checksum={d}\n", .{ if (layouts) "concat_slice_gather" else "neg", rows, cols, checksum });
    }
};
test "Native owned input banks and layout same-binary AA AB BA performance evidence" {
    if (std.c.getenv("ANTFLY_NATIVE_OWNED_PERF") == null) return error.SkipZigTest;
    const admitted = std.c.getenv("ANTFLY_NATIVE_OWNED_PERF_ADMISSION") != null;
    inline for (.{ false, true }) |layouts| {
        try NativeOwnedPerf.runCase(std.heap.smp_allocator, layouts, 2, 8, admitted);
        try NativeOwnedPerf.runCase(std.heap.smp_allocator, layouts, 32, 1024, admitted);
        try NativeOwnedPerf.runCase(std.heap.smp_allocator, layouts, 256, 1024, admitted);
    }
}

fn prepareProjectionPackBeforeProfile(session: *const Session, target: *ImportedOnnxSession, root_pool: *@import("../execution/physical_buffers.zig").Pool, cleanup: @import("../execution/cleanup_context.zig").Context, control: ?InferenceExecutionControl) !?@import("../execution/region_execution_profile.zig").Claim {
    if (comptime !build_options.enable_metal) return null;
    if (!try managedProjectionPackReceiver(session.*, &target.cb)) return null;
    if (root_pool.immutable_bindings == null) return null;
    var cold: std.ArrayList(@import("dense_projection_pack.zig").Request) = .empty;
    defer cold.deinit(target.allocator);
    const request = collected: {
        var metadata = try @import("../execution/backend_operation.zig").enter(target.cb, target.executable.graph, null, .metadata);
        defer metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const head = try metal_compute_mod.MetalCompute.collectProjectionPackRequest(&target.cb, target.executable.graph, root_pool);
        if (head == null) try metal_compute_mod.MetalCompute.collectColdFramePacks(&target.cb, target.executable.graph, root_pool, target.allocator, &cold);
        break :collected head;
    };
    if (request) |value| return try session.prepareProjectionPacksBeforeExecution(&target.cb, target.executable.graph, .{ .head = value }, target.allocator, cleanup, control);
    if (cold.items.len != 0) return try session.prepareProjectionPacksBeforeExecution(&target.cb, target.executable.graph, .{ .frame = cold.items }, target.allocator, cleanup, control);
    return null;
}

fn projectionHostIngress(target: *const ImportedOnnxSession, inputs: []const kernel_routes.InputBinding) ?kernel_routes.InputBinding {
    if (inputs.len != 1 or inputs[0].value != .imported_host) return null;
    var binding = inputs[0];
    const host = &binding.value.imported_host;
    if (host.target != .metal or host.owned_ingress) return null;
    for (target.static_runtime_inputs) |input| if (input.node_id == binding.node_id) return null;
    const kernels = target.cb.vtable.kernels orelse return null;
    if (!kernels.accepts(target.cb.vtable) or kernels.createHostInput == null or kernels.hostInputRequirements == null) return null;
    host.owned_ingress = true;
    return binding;
}

fn selectPhysicalInvocationControlled(prepared: *prepared_mod.PreparedInvocation, session: *const Session, target: *ImportedOnnxSession, root_pool: *@import("../execution/physical_buffers.zig").Pool, inputs: []const kernel_routes.InputBinding, allocator: std.mem.Allocator, cleanup: @import("../execution/cleanup_context.zig").Context, control: ?InferenceExecutionControl) !void {
    var known = true;
    for (inputs) |fact| if (fact.value == .unknown) {
        known = false;
    };
    // Source preparation is outside Model/lane/FIFO/backend gates here.
    // Retire metadata authority before supplier callbacks, then acquire a NEW
    // profile and revalidate native source generations during region selection.
    prepared.region_execution_profile = if (known) try prepareProjectionPackBeforeProfile(session, target, root_pool, cleanup, control) else null;
    if (known and prepared.region_execution_profile == null)
        prepared.region_execution_profile = try @import("../execution/region_execution_profile.zig").acquire(target.cb, target.executable.graph);
    const profile = if (prepared.region_execution_profile) |claim| claim.profile else .unknown;
    var selection_policy: @import("../execution/region_route.zig").SelectionPolicy = .select_regions;
    while (true) {
        var selected_inputs = inputs;
        var promoted: [1]kernel_routes.InputBinding = undefined;
        if (known) {
            if (root_pool.metal_projection_region_candidate and profile == .synchronous and selection_policy == .select_regions) {
                if (projectionHostIngress(target, inputs)) |binding| {
                    promoted[0] = binding;
                    // Bank requirements are queried under the candidate's
                    // actual Metal metadata operation. An unavailable bank
                    // leaves the original admitted import in service.
                    prepared.routes = root_pool.prepareRoutesWithProfileAndCleanup(&promoted, selection_policy, profile, cleanup) catch |err| switch (err) {
                        error.PreparedHostIngressBindingChanged => null,
                        else => return err,
                    };
                    if (prepared.routes) |route| {
                        if (route.pool.completeOwnedPayload() != null) {
                            selected_inputs = &promoted;
                        } else {
                            prepared.routes = null;
                            route.releaseWithCleanup(cleanup);
                        }
                    }
                }
            }
            if (prepared.routes == null) prepared.routes = try root_pool.prepareRoutesWithProfileAndCleanup(inputs, selection_policy, profile, cleanup);
        } else prepared.routes = null;
        const pool = if (prepared.routes) |routes| routes.pool else root_pool;
        if (pool.requires_region_cleanup_epoch and !try managedProjectionPackReceiver(session.*, &target.cb)) {
            prepared.releasePhysicalPreparationWithCleanup(cleanup);
            if (selection_policy == .compatibility_regions) return error.InvalidPreparedRegionClaim;
            selection_policy = .compatibility_regions;
            continue;
        }
        if (session.run_admission) |admission| prepared.frame_claim = try pool.claimWarm(.{ .controller = admission.controller, .backend_class = admission.backend_class });
        const acquisition = try pool.claimRegions(allocator, if (prepared.frame_claim) |*claim| claim else null, selected_inputs);
        switch (acquisition) {
            .no_regions => {
                // A private packed prefill frame is meaningful only when its
                // exact complete region was selected. Compatibility work must
                // keep the original frame/selector policy.
                if (prepared.region_execution_profile) |*claim| if (claim.policy_key == 2) {
                    try claim.deinitChecked();
                    prepared.region_execution_profile = null;
                };
            },
            .ready => |claims| prepared.region_claims = claims,
            .reprepare => {
                // Exact warm payload disappeared before quota. Choose
                // a distinct compatibility variant BEFORE recomputing
                // full fit; never use credit for a numerical fallback.
                prepared.releasePhysicalPreparationWithCleanup(cleanup);
                if (selection_policy == .compatibility_regions) return error.InvalidPreparedRegionClaim;
                selection_policy = .compatibility_regions;
                continue;
            },
        }
        prepared.physical_pool = pool;
        prepared.requirement.physical = try pool.storageRequirement();
        prepared.requirement.owned_payload = pool.completeOwnedPayload();
        if (session.run_admission) |admission| {
            const identity = storage_admission.Identity{ .controller = admission.controller, .backend_class = admission.backend_class };
            if (prepared.frame_claim) |claim| {
                prepared.requirement.warm_credit = claim.credit;
                if (claim.requirement) |refined| prepared.requirement.physical = refined;
            }
            if (pool.literal_store) |store| {
                prepared.immutable_claim = try store.claimImmutableFor(identity, if (pool.selection) |selection| selection.literal_claim_selection else null);
                const totals = prepared.immutable_claim.?.totals;
                prepared.requirement.physical.host_scratch_bytes -= @min(prepared.requirement.physical.host_scratch_bytes, totals.capacity_reduction.host_scratch_bytes);
                prepared.requirement.physical.backend_scratch_bytes -= @min(prepared.requirement.physical.backend_scratch_bytes, totals.capacity_reduction.backend_scratch_bytes);
                prepared.requirement.warm_credit = try prepared.requirement.warm_credit.merge(totals.credit);
            }
        }
        break;
    }
}

// Generic preparation can run lazily while an outer caller owns a model lane.
// It must never wait for another provider owner. Only Session's explicit
// BeforeExecution admission contract may retry the failure-atomic preparation.
noinline fn prepareDevicePhysicalInvocation(prepared: *prepared_mod.PreparedInvocation, session: *const Session, target: *ImportedOnnxSession, root_pool: *@import("../execution/physical_buffers.zig").Pool, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, cleanup: @import("../execution/cleanup_context.zig").Context, control: ?*const InferenceExecutionControl) !void {
    var facts: InvocationInputFacts = undefined;
    {
        if (control) |active| try active.check();
        var metadata = try @import("../execution/backend_operation.zig").enter(target.cb, target.executable.graph, null, .metadata);
        defer metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (metadata.token() == null) return error.PreparedMetadataAuthorityUnavailable;
        // Inline entries live in this caller, never the scope helper's frame.
        try facts.init(target, shapes, allocator, null);
    }
    defer facts.deinit();
    facts.promoteOwnedDeviceInputs(target, null, shapes);
    return selectPhysicalInvocationControlled(prepared, session, target, root_pool, facts.inputs, allocator, cleanup, if (control) |active| active.* else null);
}

fn preparePhysicalInvocationWithCleanup(prepared: *prepared_mod.PreparedInvocation, session: *const Session, target: *ImportedOnnxSession, root_pool: *@import("../execution/physical_buffers.zig").Pool, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, cleanup: @import("../execution/cleanup_context.zig").Context, control: ?InferenceExecutionControl) !void {
    if (InvocationInputFacts.needsResidentStorage(shapes)) return preparePhysicalResidentInvocationWithCleanup(prepared, session, target, root_pool, shapes, allocator, cleanup, control);
    var facts: InvocationInputFacts = undefined;
    try facts.init(target, shapes, allocator, null);
    defer facts.deinit();
    facts.promoteOwnedDeviceInputs(target, null, shapes);
    try selectPhysicalInvocationControlled(prepared, session, target, root_pool, facts.inputs, allocator, cleanup, control);
}

// Resident planes remain allocation-free for ordinary small input sets, but
// their large scratch frame is never entered for a dense host invocation.
noinline fn preparePhysicalResidentInvocationWithCleanup(prepared: *prepared_mod.PreparedInvocation, session: *const Session, target: *ImportedOnnxSession, root_pool: *@import("../execution/physical_buffers.zig").Pool, shapes: session_mod.ShapeInputs, allocator: std.mem.Allocator, cleanup: @import("../execution/cleanup_context.zig").Context, control: ?InferenceExecutionControl) !void {
    var storage: InvocationInputFacts.ResidentStorage = undefined;
    var facts: InvocationInputFacts = undefined;
    try facts.init(target, shapes, allocator, &storage);
    defer facts.deinit();
    facts.promoteOwnedDeviceInputs(target, null, shapes);
    try selectPhysicalInvocationControlled(prepared, session, target, root_pool, facts.inputs, allocator, cleanup, control);
}

/// Borrow the variant's already-owned host signature only after matching the
/// complete actual input set. Payload values remain mutable and are copied by
/// the existing admitted ingress; this caches no caller Tensor or data pointer.
fn frozenOwnedHostFacts(target: *const ImportedOnnxSession, inputs: []const Tensor, routes: *const PreparedRoutes) ?[]const kernel_routes.InputBinding {
    if (inputs.len != target.input_node_ids.len) return null;
    const selected = if (routes.pool.selection) |*value| value else return null;
    const saved = selected.inputs.entries;
    var cursor: usize = 0;
    const kind = target.cb.kind();
    for (target.input_node_ids, inputs) |node, *input| {
        if (node == ml.graph.null_node) continue;
        if (cursor >= saved.len or saved[cursor].node_id != node) return null;
        const fact = &saved[cursor].value;
        if (fact.* != .imported_host or !fact.imported_host.owned_ingress) return null;
        const expected = &fact.imported_host;
        if (expected.borrowable_host and @intFromPtr(input.data.ptr) % @alignOf(f32) != 0) return null;
        if (expected.target != kind or input.dtype != dtypeFromShape(expected.logical) or input.shape.len != expected.logical.rank() or !std.mem.eql(i64, input.shape, expected.logical.dims[0..expected.logical.rank()])) return null;
        const elements = expected.logical.numElements() orelse return null;
        if (elements <= 0) return null;
        const bytes = std.math.mul(usize, @intCast(elements), expected.logical.dtype.byteSize()) catch return null;
        if (input.data.len != bytes) return null;
        cursor += 1;
    }
    if (cursor != saved.len) return null;
    return saved;
}

fn validatePreparedRouteFacts(target: *ImportedOnnxSession, routes: *const PreparedRoutes, inputs: prepared_mod.Inputs, allocator: std.mem.Allocator, claims: ?*const @import("../execution/region_claims.zig").Set) !void {
    if (inputs == .host and @import("../execution/device_owned_coverage.zig").cudaServices(target.cb) != null)
        return validateCudaPreparedFacts(target, routes, inputs, allocator, claims);
    return validatePreparedRouteFactsImpl(target, routes, inputs, allocator, claims);
}
// Dispatch already owns its model lane: preserve nonblocking provider-busy
// semantics here. Waiting belongs exclusively to the pre-admission helpers.
noinline fn validateCudaPreparedFacts(target: *ImportedOnnxSession, routes: *const PreparedRoutes, inputs: prepared_mod.Inputs, allocator: std.mem.Allocator, claims: ?*const @import("../execution/region_claims.zig").Set) !void {
    var metadata = try @import("../execution/backend_operation.zig").enter(target.cb, target.executable.graph, null, .metadata);
    defer metadata.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    if (metadata.token() == null) return error.PreparedMetadataAuthorityUnavailable;
    return validatePreparedRouteFactsImpl(target, routes, inputs, allocator, claims);
}
fn validatePreparedRouteFactsImpl(target: *ImportedOnnxSession, routes: *const PreparedRoutes, inputs: prepared_mod.Inputs, allocator: std.mem.Allocator, claims: ?*const @import("../execution/region_claims.zig").Set) !void {
    if (inputs == .host) if (frozenOwnedHostFacts(target, inputs.host, routes)) |facts| {
        // Mutable provider policies and live regional claims still validate.
        // Runtime rechecks declared upload requirements before frame allocation.
        return routes.validateWithClaims(facts, claims);
    };
    return validateFreshPreparedRouteFacts(target, routes, inputs, allocator, claims);
}

noinline fn validateFreshPreparedRouteFacts(target: *ImportedOnnxSession, routes: *const PreparedRoutes, inputs: prepared_mod.Inputs, allocator: std.mem.Allocator, claims: ?*const @import("../execution/region_claims.zig").Set) !void {
    var stack_info: [8]TensorInfo = undefined;
    var heap_info: ?[]TensorInfo = null;
    defer if (heap_info) |info| allocator.free(info);
    const shapes: session_mod.ShapeInputs = switch (inputs) {
        .host => |host| .{ .tensors = host },
        .resident => |resident| blk: {
            const key = target.shape_key orelse break :blk .{ .resident_inputs = .{ .info = target.input_info, .values = resident } };
            const info = if (resident.len <= stack_info.len) stack_info[0..resident.len] else allocated: {
                heap_info = try allocator.alloc(TensorInfo, resident.len);
                break :allocated heap_info.?;
            };
            // validatePreparedInputs already matched every actual CT to this
            // specialization key. The original ONNX signature may still
            // contain symbolic axes, which cannot describe concrete planes.
            var offset: usize = @intFromBool(target.cache_branch);
            for (target.input_info, info) |declared, *concrete| {
                const rank = declared.shape.len;
                concrete.* = declared;
                concrete.shape = key[offset + 1 ..][0..rank];
                offset += rank + 1;
            }
            break :blk .{ .resident_inputs = .{ .info = info, .values = resident } };
        },
    };
    var storage: InvocationInputFacts.ResidentStorage = undefined;
    var facts: InvocationInputFacts = undefined;
    try facts.init(target, shapes, allocator, if (InvocationInputFacts.needsResidentStorage(shapes)) &storage else null);
    defer facts.deinit();
    facts.promoteOwnedDeviceInputs(target, routes, shapes);
    facts.satisfyImportedInputs(target, routes);
    try routes.validateWithClaims(facts.inputs, claims);
}

test "Native planned integer concat slice gather and reshape through imported ONNX" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("values", Shape.init(.i64, &.{ 2, 2 }));
    const joined = try b.concat(x, x, 1);
    const sliced = try b.sliceLastDim(joined, 1, 3);
    const idx = try b.tensorConstBytes(std.mem.asBytes(&[_]i64{ -1, 0 }), Shape.init(.i64, &.{2}));
    const gathered = try b.gather(sliced, idx, Shape.init(.i64, &.{ 2, 2 }));
    try graph.markOutput(try b.reshape(gathered, Shape.init(.i64, &.{4})));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "integer-layout.onnx", .data = bytes });
    const path = try dir.dir.realPathFileAlloc(std.testing.io, "integer-layout.onnx", a);
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    const n: i64 = 9_007_199_254_740_993;
    var input = try Tensor.initInt64(a, "values", &.{ 2, 2 }, &.{ n, -n, n + 2, -(n + 2) });
    defer input.deinit();
    var request = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)) orelse return error.MissingPreparedIntegerInvocation;
    const complete = request.hasCompleteOwnedPayload();
    request.deinit();
    try std.testing.expect(complete);
    const outputs = try session.run(&.{input}, a);
    defer {
        for (outputs) |*output| output.deinit();
        a.free(outputs);
    }
    try std.testing.expectEqual(@as(usize, 1), outputs.len);
    try std.testing.expectEqual(.i64, outputs[0].dtype);
    try std.testing.expectEqualSlices(i64, &.{4}, outputs[0].shape);
    try std.testing.expectEqualSlices(u8, std.mem.asBytes(&[_]i64{ -(n + 2), n + 2, -n, n }), outputs[0].data);
    try std.testing.expectEqual(@as(u64, 3), session.executionDiagnostics().?.execution.?.assigned_kernel_dispatches);
}

fn importedTypedHostIngress(comptime backend_type: BackendType, comptime Index: type, comptime axis: u8, comptime live_add: bool) !void {
    const a = std.testing.allocator;
    if (backend_type == .cuda) {
        var probe = @import("compute_context.zig").BackendContext.init(a, .cuda, null) catch |err| switch (@as(anyerror, err)) {
            error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
            else => return err,
        };
        probe.deinit(a);
    }
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const dtype = @field(ml.graph.DType, @typeName(Index));
    const wire_type = @field(@import("tensor.zig").DType, @typeName(Index));
    const indices = try b.parameter("indices", Shape.init(dtype, &.{2}));
    const table_shape = Shape.init(.f32, if (axis == 0) &.{ 3, 2 } else &.{ 2, 3 });
    const base = try b.tensorConst(&.{ 1, 2, 3, 4, 5, 6 }, table_shape);
    const table = if (live_add)
        try b.add(base, try b.parameter("table_delta", table_shape))
    else
        base;
    const output_node = try b.gather(table, indices, Shape.init(.f32, &.{ 2, 2 }));
    graph.nodeMut(output_node).op.gather.axis = axis;
    try graph.markOutput(output_node);
    const first_expected: []const f32 = if (axis == 0) &.{ 5, 6, 1, 2 } else if (live_add) &.{ 4, 2, 7, 5 } else &.{ 3, 1, 6, 4 };
    const second_expected: []const f32 = if (axis == 0) &.{ 3, 4, 1, 2 } else if (live_add) &.{ 3, 2, 6, 5 } else &.{ 2, 1, 5, 4 };
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "typed-ingress.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "typed-ingress.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, backend_type, .{ .graph_runtime_strategy = .partitioned });
    var open = true;
    defer if (open) session.close();
    if (backend_type == .metal) {
        const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
        const runtime = impl.shared_backend_ctx.ctx.metal_hosted.compute.provider_impl.raw_decode_runtime;
        if (!@import("metal_runtime.zig").antfly_metal_host_input_shared_supported(runtime)) return error.SkipZigTest;
        try std.testing.expect(session.configureExecutionDiagnostics(true));
    }
    const bytes_per_pair = @sizeOf([2]Index);
    var storage: [bytes_per_pair + 1]u8 align(@alignOf(Index)) = undefined;
    const raw = storage[1..];
    const selected = [_]Index{ 2, 0 };
    @memcpy(raw, std.mem.sliceAsBytes(&selected));
    const input = Tensor{ .data = raw, .dtype = wire_type, .shape = &.{2}, .name = "indices", .allocator = a, .owns_data = false, .owns_shape = false };
    var table_delta = try Tensor.initFloat32(a, "table_delta", &.{ 2, 3 }, &.{ 1, 1, 1, 1, 1, 1 });
    defer table_delta.deinit();
    const inputs: []const Tensor = if (live_add) &.{ input, table_delta } else &.{input};
    {
        var invocation = (try prepared_mod.prepare(session, .{ .tensors = inputs }, a, null)).?;
        defer invocation.deinit();
        const routes = invocation.routes orelse return error.MissingPreparedKernelRoute;
        try std.testing.expectEqual(@as(usize, if (live_add) 2 else 1), routes.pool.host_input_plans.len);
        try std.testing.expectEqual(dtype, routes.pool.host_input_plans[0].shape.dtype);
        try std.testing.expectEqual(bytes_per_pair, routes.pool.host_input_plans[0].requirements.bytes);
        if (backend_type != .cuda and !invocation.hasCompleteOwnedPayload()) {
            std.debug.print("typed gather coverage={any}, metal_frame={}\n", .{ routes.pool.payload_coverage, routes.pool.metal_frame_dispatch });
            return error.MissingOwnedGatherPayload;
        }
    }
    const legacy = try session.vtable.run(session.ptr, inputs, a);
    defer {
        for (legacy) |*value| value.deinit();
        a.free(legacy);
    }
    try std.testing.expectEqualSlices(f32, first_expected, legacy[0].asFloat32());
    for (0..3) |iteration| {
        const current = [_]Index{ if (iteration % 2 == 0) 2 else 1, 0 };
        @memcpy(raw, std.mem.sliceAsBytes(&current));
        const output = try session.run(inputs, a);
        defer {
            for (output) |*value| value.deinit();
            a.free(output);
        }
        try std.testing.expectEqualSlices(f32, if (iteration % 2 == 0) first_expected else second_expected, output[0].asFloat32());
    }
    if (backend_type == .metal) {
        @memcpy(raw, std.mem.sliceAsBytes(&[_]Index{ -1, 0 }));
        var resident = (try session.runResident(inputs, a)) orelse return error.MissingResidentResult;
        defer resident.deinit();
        const stats = session.executionDiagnostics().?.execution.?;
        try std.testing.expectEqual(@as(u64, if (live_add) 2 else 1), stats.assigned_kernel_dispatches);
        try std.testing.expectEqual(@as(u64, 0), stats.actual_download_bytes);
        @memcpy(raw, std.mem.sliceAsBytes(&[_]Index{ if (Index == i64) 9_007_199_254_740_993 else 16_777_217, 0 }));
        try std.testing.expectError(error.IndexOutOfBounds, session.run(inputs, a));
        @memcpy(raw, std.mem.sliceAsBytes(&[_]Index{ 1, 0 }));
        var next = (try session.runResident(inputs, a)) orelse return error.MissingResidentResult;
        defer next.deinit();
        const second = try next.backend.toFloat32(next.outputs[0], a);
        defer a.free(second);
        try std.testing.expectEqualSlices(f32, second_expected, second);
        const first = try resident.backend.toFloat32(resident.outputs[0], a);
        defer a.free(first);
        try std.testing.expectEqualSlices(f32, first_expected, first);
        @memcpy(raw, std.mem.sliceAsBytes(&selected));
        const stage_backend = session.shared_compute_context.?.stableBackend();
        const control: InferenceExecutionControl = .{ .native_call_policy = .in_process };
        const source = (try stage_backend.fromReadOnlyBytes(raw, dtype, &.{2})) orelse return error.MissingResidentIndices;
        defer stage_backend.free(source);
        const stage_input: session_mod.StageInput = .{ .resident = .{ .backend = stage_backend, .value = source, .shape = &.{2}, .estimated_bytes = bytes_per_pair } };
        var stage_inputs = [_]session_mod.StageInput{ stage_input, .{ .host = table_delta } };
        var device_result = (try session.runStageInputsWithControl(stage_inputs[0..inputs.len], a, control)) orelse return error.MissingResidentResult;
        defer device_result.deinit();
        const ingress_stats = session.executionDiagnostics().?.execution.?;
        if (live_add) {
            try std.testing.expectEqual(@as(u64, 2), ingress_stats.assigned_kernel_dispatches);
        } else try std.testing.expectEqual(@as(u64, bytes_per_pair), ingress_stats.physical_input_copy_bytes);
        try std.testing.expectEqual(@as(u64, 0), ingress_stats.actual_download_bytes);
        const found = try device_result.backend.toFloat32(device_result.outputs[0], a);
        defer a.free(found);
        try std.testing.expectEqualSlices(f32, first_expected, found);
        const invalid = [_]Index{ if (Index == i64) 9_007_199_254_740_993 else 16_777_217, 0 };
        const invalid_source = (try stage_backend.fromReadOnlyBytes(std.mem.sliceAsBytes(&invalid), dtype, &.{2})) orelse return error.MissingResidentIndices;
        defer stage_backend.free(invalid_source);
        stage_inputs[0].resident.value = invalid_source;
        try std.testing.expectError(error.IndexOutOfBounds, session.runStageInputsWithControl(stage_inputs[0..inputs.len], a, control));
    }
    @memcpy(raw, std.mem.sliceAsBytes(&selected));
    const held = try session.run(inputs, a);
    defer {
        for (held) |*value| value.deinit();
        a.free(held);
    }
    session.close();
    open = false;
    try std.testing.expectEqualSlices(f32, first_expected, held[0].asFloat32());
}
test "Imported Metal provider qualified typed host ingress preserves public gather semantics" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    try importedTypedHostIngress(.metal, i32, 1, false);
    try importedTypedHostIngress(.metal, i32, 1, true);
    try importedTypedHostIngress(.metal, i64, 0, false);
}

test "Imported Native provider qualified typed host ingress preserves public gather semantics" {
    try importedTypedHostIngress(.native, i64, 0, false);
}
test "Imported CUDA provider qualified typed host ingress preserves public gather semantics" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    try importedTypedHostIngress(.cuda, i64, 0, false);
}
test "Imported mixed unsupported boolean entries retain whole entry legacy import" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const table = try b.parameter("table", Shape.init(.f32, &.{2}));
    const condition = try b.parameter("condition", Shape.init(.bool_, &.{2}));
    const zero = try b.tensorConst(&.{ 0, 0 }, Shape.init(.f32, &.{2}));
    const output = try graph.addNode(.{ .op = .{ .where_select = {} }, .output_shape = Shape.init(.f32, &.{2}), .inputs = .{ condition, table, zero, ml.graph.null_node }, .num_inputs = 3 });
    try graph.markOutput(output);
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "mixed-legacy.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "mixed-legacy.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    var x = try Tensor.initFloat32(a, "table", &.{2}, &.{ 1, 2 });
    defer x.deinit();
    const exact = [_]u8{ 1, 0 };
    const cond = Tensor{ .data = @constCast(&exact), .dtype = .bool_, .shape = &.{2}, .name = "condition", .allocator = a, .owns_data = false, .owns_shape = false };
    var prepared = (try prepared_mod.prepare(session, .{ .tensors = &.{ x, cond } }, a, null)).?;
    defer prepared.deinit();
    try std.testing.expectEqual(@as(usize, 0), prepared.routes.?.pool.host_input_plans.len);
    try std.testing.expect(!prepared.hasCompleteOwnedPayload());
    const outputs = try session.run(&.{ x, cond }, a);
    defer {
        for (outputs) |*value| value.deinit();
        a.free(outputs);
    }
    try std.testing.expectEqualSlices(f32, &.{ 1, 0 }, outputs[0].asFloat32());
}

test "Imported CUDA changing typed host indices replay without readback and reject every bound before upload" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var probe = @import("compute_context.zig").BackendContext.init(a, .cuda, null) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    probe.deinit(a);
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const idx = try b.parameter("indices", Shape.init(.i64, &.{2}));
    const first_table = try b.tensorConst(&.{ 1, 2, 3, 4, 5, 6 }, Shape.init(.f32, &.{ 3, 2 }));
    const second_table = try b.tensorConst(&.{ 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 }, Shape.init(.f32, &.{ 5, 2 }));
    const g1 = try b.gather(first_table, idx, Shape.init(.f32, &.{ 2, 2 }));
    const g2 = try b.gather(second_table, idx, Shape.init(.f32, &.{ 2, 2 }));
    var out = try b.add(g1, g2);
    for (0..8) |_| out = try b.neg(try b.absOp(out));
    try graph.markOutput(out);
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "host-index-proof.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "host-index-proof.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .cuda, .{ .graph_runtime_strategy = .compiled_preferred });
    var open = true;
    defer if (open) session.close();
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const compute = impl.shared_backend_ctx.ctx.cuda;
    var storage: [17]u8 = undefined;
    const offset: usize = if (@intFromPtr(&storage) % 8 == 0) 1 else 0;
    const raw = storage[offset..][0..16];
    const initial = [_]i64{ 0, -1 };
    @memcpy(raw, std.mem.sliceAsBytes(&initial));
    const input = Tensor{ .data = raw, .dtype = .i64, .shape = &.{2}, .name = "indices", .allocator = a, .owns_data = false, .owns_shape = false };
    {
        var prepared = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer prepared.deinit();
        const routes = prepared.routes orelse return error.MissingPreparedKernelRoute;
        try std.testing.expectEqual(@as(usize, 1), routes.pool.host_input_plans.len);
        try std.testing.expectEqual(@as(usize, 3), routes.pool.host_input_plans[0].index_bounds.?.extent);
        try std.testing.expect(routes.pool.replay_backend != null);
    }
    // Literal banks and the first numerical run warm outside transfer counts.
    {
        var warm = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        defer warm.deinit();
        const values = try warm.backend.toFloat32(warm.outputs[0], a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ -11, -13, -23, -25 }, values);
    }
    const audit_mod = @import("../execution/transfer_audit.zig");
    var captures: u64 = 0;
    var replays: u64 = 0;
    for (0..4) |iteration| {
        const selection = [_]i64{ @intCast(iteration % 3), -1 };
        @memcpy(raw, std.mem.sliceAsBytes(&selection));
        var audit = audit_mod.Audit{ .forbid_device_host_access = true };
        const d2d = compute.stats.d2d_bytes;
        try audit_mod.begin(&audit);
        var result = (session.runResident(&.{input}, a) catch |err| {
            audit_mod.end();
            return err;
        }) orelse {
            audit_mod.end();
            return error.MissingResidentResult;
        };
        audit_mod.end();
        defer result.deinit();
        try std.testing.expectEqual(@as(u64, 1), audit.upload_calls);
        try std.testing.expectEqual(@as(u64, 16), audit.upload_bytes);
        try std.testing.expectEqual(@as(u64, 0), audit.download_calls);
        try std.testing.expectEqual(@as(u64, 0), audit.host_accesses);
        try std.testing.expectEqual(d2d, compute.stats.d2d_bytes);
        const stats = session.executionDiagnostics().?.execution.?;
        captures += stats.physical_graph_captures;
        replays += stats.physical_graph_replays;
        try std.testing.expectEqual(@as(u64, 0), stats.physical_input_copies);
        const expected = [_]f32{ -@as(f32, @floatFromInt(11 + 4 * (iteration % 3))), -@as(f32, @floatFromInt(13 + 4 * (iteration % 3))), -23, -25 };
        const values = try result.backend.toFloat32(result.outputs[0], a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &expected, values);
    }
    try std.testing.expectEqual(@as(u64, 1), captures);
    try std.testing.expect(replays >= 2);
    for ([_]graph_runtime_mod.Strategy{ .compiled_required, .compiled_preferred }) |strategy| {
        const device_session = try createSessionWithOptions(a, path, .cuda, .{
            .graph_runtime_strategy = strategy,
            .shared_backend_ctx = impl.shared_backend_ctx,
        });
        defer device_session.close();
        try std.testing.expect(device_session.configureExecutionDiagnostics(true));
        const device_backend = impl.shared_backend_ctx.stableBackend();
        const control: InferenceExecutionControl = .{ .native_call_policy = .in_process };
        var device_replays: u64 = 0;
        for (0..4) |iteration| {
            const index = iteration % 3;
            const raw_indices = [_]i64{ @intCast(index), -1 };
            const value = (try device_backend.fromReadOnlyBytes(std.mem.sliceAsBytes(&raw_indices), .i64, &.{2})).?;
            defer device_backend.free(value);
            const device_input: session_mod.StageInput = .{ .resident = .{ .value = value, .backend = device_backend, .shape = &.{2}, .estimated_bytes = 16 } };
            var result = (try device_session.runStageInputsWithControl(&.{device_input}, a, control)).?;
            defer result.deinit();
            const stats = device_session.executionDiagnostics().?.execution.?;
            device_replays += stats.physical_graph_replays;
            try std.testing.expectEqual(@as(u64, 16), stats.physical_input_copy_bytes);
            const actual = try result.backend.toFloat32(result.outputs[0], a);
            defer a.free(actual);
            const expected = [_]f32{ -@as(f32, @floatFromInt(11 + 4 * index)), -@as(f32, @floatFromInt(13 + 4 * index)), -23, -25 };
            try std.testing.expectEqualSlices(f32, &expected, actual);
        }
        try std.testing.expect(device_replays >= 2);
        {
            const invalid = [_]i64{ 3, -1 };
            const value = (try device_backend.fromReadOnlyBytes(std.mem.sliceAsBytes(&invalid), .i64, &.{2})).?;
            defer device_backend.free(value);
            const device_input: session_mod.StageInput = .{ .resident = .{ .value = value, .backend = device_backend, .shape = &.{2}, .estimated_bytes = 16 } };
            const before = compute.stats.d2d_bytes;
            try std.testing.expectError(error.IndexOutOfBounds, device_session.runStageInputsWithControl(&.{device_input}, a, control));
            try std.testing.expectEqual(before, compute.stats.d2d_bytes);
        }
    }

    {
        var prepared = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
        defer prepared.deinit();
        const target: *ImportedOnnxSession = @ptrCast(@alignCast(prepared.target));
        const routes = prepared.routes orelse return error.MissingPreparedKernelRoute;
        var captured = false;
        for (routes.pool.frames.items) |frame| captured = captured or frame.replay_ready;
        try std.testing.expect(captured);
        const host = [_]@import("../execution/host_ingress.zig").Input{.{ .node_id = target.input_node_ids[0], .value = &input }};
        const launches = compute.ctx.stats.kernel_launches;
        const graphs = compute.ctx.stats.graph_submissions;
        // Invalidate a real selected kernel without changing host ingress
        // eligibility, so only the central mutable-program guard can reject.
        const previous = compute.kernels.primitive_gather_f32_i64;
        try std.testing.expect(previous != null);
        compute.kernels.primitive_gather_f32_i64 = null;
        var audit = audit_mod.Audit{ .forbid_device_host_access = true };
        try audit_mod.begin(&audit);
        const rejected = target.executable.run(a, .{ .host_inputs = &host, .runtime_inputs = target.static_runtime_inputs, .prepared_routes = routes, .activation_readbacks = .forbidden });
        audit_mod.end();
        compute.kernels.primitive_gather_f32_i64 = previous;
        if (rejected) |unexpected| {
            var cleanup = unexpected;
            cleanup.deinit(&target.executable.runtime);
            return error.ExpectedMutableCapturePolicyRejection;
        } else |err| try std.testing.expectEqual(error.PreparedKernelBindingChanged, err);
        try std.testing.expectEqual(@as(u64, 0), audit.upload_calls);
        try std.testing.expectEqual(@as(u64, 0), audit.download_calls);
        try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        try std.testing.expectEqual(graphs, compute.ctx.stats.graph_submissions);
        var retired = false;
        for (routes.pool.frames.items) |frame| if (frame.replay_ready and frame.retired) {
            retired = true;
        };
        try std.testing.expect(retired);
        try std.testing.expect(try routes.pool.reclaimRetiredFrames());
    }

    for ([_]i64{ -4, 9_007_199_254_740_993 }) |invalid| {
        const values = [_]i64{ 0, invalid };
        @memcpy(raw, std.mem.sliceAsBytes(&values));
        var audit = audit_mod.Audit{ .forbid_device_host_access = true };
        const launches = compute.ctx.stats.kernel_launches;
        const d2d = compute.stats.d2d_bytes;
        try audit_mod.begin(&audit);
        const attempted = session.runResident(&.{input}, a);
        audit_mod.end();
        if (attempted) |unexpected| {
            if (unexpected) |value| {
                var owned = value;
                owned.deinit();
            }
            return error.ExpectedIndexRejection;
        } else |err| try std.testing.expectEqual(error.IndexOutOfBounds, err);
        try std.testing.expectEqual(@as(u64, 0), audit.upload_calls);
        try std.testing.expectEqual(@as(u64, 0), audit.download_calls);
        try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        try std.testing.expectEqual(d2d, compute.stats.d2d_bytes);
    }
    @memcpy(raw, std.mem.sliceAsBytes(&initial));
    // The changed-kernel guard retired and reclaimed the previous capture.
    // Rewarm and recapture its replacement before asserting steady replay.
    var recaptures: u64 = 0;
    for (0..2) |_| {
        var recovered = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        defer recovered.deinit();
        recaptures += session.executionDiagnostics().?.execution.?.physical_graph_captures;
        const values = try recovered.backend.toFloat32(recovered.outputs[0], a);
        defer a.free(values);
        try std.testing.expectEqualSlices(f32, &.{ -11, -13, -23, -25 }, values);
    }
    try std.testing.expectEqual(@as(u64, 1), recaptures);
    var held = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
    defer held.deinit();
    try std.testing.expectEqual(@as(u64, 1), session.executionDiagnostics().?.execution.?.physical_graph_replays);
    session.close();
    open = false;
    const values = try held.backend.toFloat32(held.outputs[0], a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ -11, -13, -23, -25 }, values);
}
test "Imported CUDA prevalidates later host indices and cancellation before any earlier upload" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var probe = @import("compute_context.zig").BackendContext.init(a, .cuda, null) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    probe.deinit(a);
    var graph = Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const activation = try b.parameter("activation", Shape.init(.f32, &.{ 2, 2 }));
    const indices = try b.parameter("indices", Shape.init(.i64, &.{2}));
    const table = try b.tensorConst(&.{ 1, 2, 3, 4, 5, 6 }, Shape.init(.f32, &.{ 3, 2 }));
    try graph.markOutput(try b.add(activation, try b.gather(table, indices, Shape.init(.f32, &.{ 2, 2 }))));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "all-host-checks.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "all-host-checks.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .cuda, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer controller.deinit();
    session.run_admission = .{ .controller = &controller, .backend_class = .gpu, .limits = .{ .host_limit_bytes = 1024 * 1024, .backend_limit_bytes = 1024 * 1024, .combined_limit_bytes = 2 * 1024 * 1024 }, .static_workspace_bytes = 0, .check_live_memory = false };
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const compute = impl.shared_backend_ctx.ctx.cuda;
    var x = try Tensor.initFloat32(a, "activation", &.{ 2, 2 }, &.{ 1, 2, 3, 4 });
    defer x.deinit();
    var values = [_]i64{ 0, 9_007_199_254_740_993 };
    const idx = Tensor{ .data = std.mem.sliceAsBytes(&values), .dtype = .i64, .shape = &.{2}, .name = "indices", .allocator = a, .owns_data = false, .owns_shape = false };
    const audit_mod = @import("../execution/transfer_audit.zig");
    var audit = audit_mod.Audit{ .forbid_device_host_access = true };
    const launches = compute.ctx.stats.kernel_launches;
    try audit_mod.begin(&audit);
    const attempted = session.runResident(&.{ x, idx }, a);
    audit_mod.end();
    if (attempted) |unexpected| {
        if (unexpected) |value| {
            var owned = value;
            owned.deinit();
        }
        return error.ExpectedIndexRejection;
    } else |err| try std.testing.expectEqual(error.IndexOutOfBounds, err);
    try std.testing.expectEqual(@as(u64, 0), audit.upload_calls);
    try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
    try std.testing.expectEqual(@import("../runtime/tier/memory.zig").AdmissionAmounts{}, controller.snapshot());
    values[1] = 1;
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var marker: u8 = 0;
    const control = InferenceExecutionControl{ .ptr = &marker, .check_fn = Cancel.check, .native_call_policy = .in_process };
    audit = .{};
    try audit_mod.begin(&audit);
    const cancelled = blk: {
        var permit = try session.admitInputs(&.{ x, idx }, a, null);
        defer permit.deinit();
        try permit.prepareResidentOutputRetirement();
        break :blk permit.runResidentWithControl(&.{ x, idx }, a, control);
    };
    audit_mod.end();
    if (cancelled) |unexpected| {
        if (unexpected) |value| {
            var owned = value;
            owned.deinit();
        }
        return error.ExpectedCancellation;
    } else |err| try std.testing.expectEqual(error.Cancelled, err);
    try std.testing.expectEqual(@as(u64, 0), audit.upload_calls);
    try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
    try std.testing.expectEqual(@import("../runtime/tier/memory.zig").AdmissionAmounts{}, controller.snapshot());
}

test "complete Native aligned host borrowing uses a 64 byte bound and preserves independent outputs" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{4}));
    try graph.markOutput(try builder.neg(x));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "borrowed-native.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "borrowed-native.onnx" });
    defer a.free(path);
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer controller.deinit();
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    var session_live = true;
    defer if (session_live) session.close();
    session.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 64, .combined_limit_bytes = 64 }, .static_workspace_bytes = 1024, .static_workspace_kind = .estimate, .check_live_memory = false };
    var values = [_]f32{ 1, 2, 3, 4 };
    const input = Tensor{ .data = std.mem.sliceAsBytes(&values), .dtype = .f32, .shape = &.{4}, .name = "x", .allocator = a, .owns_data = false, .owns_shape = false };
    var denied = session;
    denied.run_admission.?.limits.host_limit_bytes = 63;
    denied.run_admission.?.limits.combined_limit_bytes = 63;
    try std.testing.expectError(error.ResourceLimitExceeded, denied.admitInputs(&.{input}, a, null));
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
    for (0..3) |iteration| {
        values[0] = @floatFromInt(iteration + 1);
        var permit = try session.admitInputs(&.{input}, a, null);
        defer permit.deinit();
        try std.testing.expect(permit.prepared.?.hasCompleteOwnedPayload());
        try std.testing.expectEqual(@as(usize, 16), permit.prepared.?.requirement.physical.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, if (iteration == 0) 64 else 48), permit.lease.?.amounts.host_scratch_bytes);
        const output = try permit.run(&.{input}, a);
        defer {
            for (output) |*value| value.deinit();
            a.free(output);
        }
        try std.testing.expectEqual(-values[0], output[0].asFloat32()[0]);
        try std.testing.expectEqualSlices(f32, &.{ 2, 3, 4 }, values[1..]);
    }
    // Metadata-only and unaligned sources select the independently admitted
    // owned bank, rather than silently borrowing under the smaller authority.
    const infos = [_]TensorInfo{.{ .name = "x", .dtype = .f32, .shape = &.{4} }};
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitHostShapes(&infos, 4, a, null));
    var unaligned: [17]u8 align(4) = undefined;
    @memcpy(unaligned[1..], input.data);
    var other = input;
    other.data = unaligned[1..];
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitInputs(&.{other}, a, null));
    values[0] = 7;
    const held = try session.run(&.{input}, a);
    defer {
        for (held) |*value| value.deinit();
        a.free(held);
    }
    values[0] = 99;
    session.close();
    session_live = false;
    try std.testing.expectEqualSlices(f32, &.{ -7, -2, -3, -4 }, held[0].asFloat32());
}

test "Native typed slice owns exact integer output and preserves 112 byte cold warm held admission" {
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const input_node = try builder.parameter("x", Shape.init(.i64, &.{ 2, 2 }));
    try graph.markOutput(try builder.sliceLastDim(input_node, 1, 2));
    const bytes = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "typed-slice.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "typed-slice.onnx" });
    defer a.free(path);
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer controller.deinit();
    var session = try createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    var open = true;
    defer if (open) session.close();
    session.run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 111, .combined_limit_bytes = 111 }, .static_workspace_bytes = 1024, .static_workspace_kind = .estimate, .check_live_memory = false };
    const values = [_]i64{ 9_007_199_254_740_993, -9_007_199_254_740_993, 1 << 60, -(1 << 60) };
    var input = try Tensor.initInt64(a, "x", &.{ 2, 2 }, &values);
    defer input.deinit();
    var proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
    defer proof.deinit();
    try std.testing.expect(proof.hasCompleteOwnedPayload());
    try std.testing.expectEqual(@as(usize, 48), proof.requirement.physical.host_scratch_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, session.run(&.{input}, a));
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
    session.run_admission.?.limits = .{ .host_limit_bytes = 112, .combined_limit_bytes = 112 };
    for (0..2) |_| {
        const outputs = try session.run(&.{input}, a);
        defer {
            for (outputs) |*tensor| tensor.deinit();
            a.free(outputs);
        }
        try std.testing.expectEqual(DType.i64, outputs[0].dtype);
        try std.testing.expectEqualSlices(i64, &.{ values[1], values[3] }, outputs[0].asInt64());
        // The host export retains both16 payload bytes and its2-axis shape.
        const retained = try session_mod.retainedOutputAmounts(outputs, false);
        try std.testing.expectEqual(@as(usize, 32), retained.host_scratch_bytes);
        try std.testing.expectEqual(@as(usize, 48) + retained.host_scratch_bytes, controller.snapshot().host_scratch_bytes);
    }
    try std.testing.expectEqual(@as(usize, 48), controller.snapshot().host_scratch_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapes(&.{.{ .name = "x", .shape = &.{ 2, 2 }, .dtype = .i64 }}, 2, a, null));
    try std.testing.expectEqual(@as(usize, 48), controller.snapshot().host_scratch_bytes);
    var held = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentOutput;
    var held_live = true;
    defer if (held_live) held.deinit();
    if (session.runResident(&.{input}, a)) |unexpected| {
        if (unexpected) |value| {
            var cleanup = value;
            cleanup.deinit();
        }
        return error.ExpectedHeldOutputQuotaDenial;
    } else |err| try std.testing.expectEqual(error.ResourceTemporarilyUnavailable, err);
    try std.testing.expectEqual(@as(usize, 112), controller.snapshot().host_scratch_bytes);
    proof.deinit();
    session.close();
    open = false;
    const exported = (try held.backend.exportTensorData(held.outputs[0], a)) orelse return error.MissingTypedExport;
    defer a.free(exported.payload.bytes);
    const expected = [_]i64{ values[1], values[3] };
    try std.testing.expectEqual(DType.i64, exported.dtype);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&expected), exported.payload.bytes);
    held.deinit();
    held_live = false;
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_scratch_bytes);
}

test "complete Imported CUDA assigned chain preserves host IO opaque floors exact device caps held outputs and capture" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    const rows = 128;
    const width = 64;
    const payload = rows * width * @sizeOf(f32);
    const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    const controller = &domain.controller;

    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ rows, width }));
    const weight = try builder.parameter("w", Shape.init(.f32, &.{ width, width }));
    var out = try builder.linearNoBias(try builder.absOp(try builder.linearNoBias(x, weight, rows, width, width)), weight, rows, width, width);
    for (0..8) |_| out = try builder.add(out, x);
    try graph.markOutput(out);
    var identity: [width * width]f32 = @splat(0);
    for (0..width) |index| identity[index * width + index] = 1;
    const bytes = try onnx_graph.exportGraph(a, &graph, .{ .parameter_initializers = &.{.{ .name = "w", .shape = Shape.init(.f32, &.{ width, width }), .data = .{ .f32 = &identity } }} });
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "complete-cuda.onnx", .data = bytes });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..], "complete-cuda.onnx" });
    defer a.free(path);
    var session = createSessionWithOptions(a, path, .cuda, .{ .graph_runtime_strategy = .partitioned }) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    var session_open = true;
    defer if (session_open) session.close();
    // Actual managed backing owners retain only the matching pure domain for
    // quota; their separate SharedBackendContext pin protects SDK destruction.
    try std.testing.expect(session.model_lifetime.?.admission_domain == null);
    session.model_lifetime.?.admission_domain = domain.pin();
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const compute = impl.shared_backend_ctx.ctx.cuda;
    if (compute.ctx.info.compute_major < 8 or compute.cublaslt == null) return error.SkipZigTest;
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    var values: [rows * width]f32 = undefined;
    for (&values, 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 9)) - 4)) / 8;
    var input = try Tensor.initFloat32(a, "x", &.{ rows, width }, &values);
    defer input.deinit();
    // The old generic estimate is deliberately much larger than this program.
    session.run_admission = .{ .controller = controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 1024 * 1024 * 1024, .static_workspace_kind = .estimate, .check_live_memory = false };
    var proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
    var proof_open = true;
    defer if (proof_open) proof.deinit();
    if (!proof.hasCompleteOwnedPayload()) {
        const declined_pool = proof.routes.?.pool;
        std.debug.print("CUDA_WITNESS_DECLINE case=imported reason={s} root_cuda={} child_cuda={} native={} regions={d} transfers={d} host_inputs={d} replay={}\n", .{ if (declined_pool.payload_coverage == .compatibility) @tagName(declined_pool.payload_coverage.compatibility) else "complete", impl.executable.runtime.physical_pool.?.cuda_frame_dispatch, declined_pool.cuda_frame_dispatch, declined_pool.native_frame_dispatch, declined_pool.regions.len, declined_pool.plan.transfers.len, declined_pool.host_input_plans.len, declined_pool.replay_backend != null });
        if (impl.executable.runtime.plan) |dispatch_plan| for (dispatch_plan.base.partitions, 0..) |part, part_index| {
            std.debug.print("CUDA_WITNESS_PART index={d} backend={s} executor={} device={d} nodes={any}\n", .{ part_index, @tagName(part.backend), part.executor != null, dispatch_plan.device_assignment[part_index], part.node_ids });
        };
        return error.MissingImportedCompleteCudaPayload;
    }
    try std.testing.expectEqual(.device, proof.requirement.owned_payload.?.accounting_class);
    const physical = proof.requirement.physical;
    const warm_root = proof.routes.?.pool.root_pool.?;
    try std.testing.expect(physical.backend_scratch_bytes >= 2 * payload);
    // Requested page-locked upload payload is separate host admission; its
    // unknown SDK-private OS backing is never relabelled as known physical.
    try std.testing.expectEqual(@as(usize, payload), physical.host_scratch_bytes);
    try std.testing.expect(!proof.routes.?.pool.hostIngressBackingKnown());
    const request = try session.planRun(&.{input}, null);
    const plan = try session.run_admission.?.planRequest(request, session.outputInfo());
    try std.testing.expectEqual(@as(usize, 3 * payload), plan.protected.host_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 0), plan.opaque_compatibility.backend_scratch_bytes);
    const cap = try plan.protected.merge(physical);
    proof.deinit();
    proof_open = false;
    {
        const Worker = struct {
            session: Session,
            input: *const Tensor,
            allocator: std.mem.Allocator,
            checks: std.atomic.Value(usize) = .init(0),
            cancel: std.atomic.Value(bool) = .init(false),
            done: std.atomic.Value(bool) = .init(false),
            failure: ?anyerror = null,
            complete: bool = false,
            fn check(raw: ?*anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                _ = self.checks.fetchAdd(1, .acq_rel);
                if (self.cancel.load(.acquire)) return error.Cancelled;
            }
            fn run(self: *@This()) void {
                self.prepare() catch |err| {
                    self.failure = err;
                };
                self.done.store(true, .release);
            }
            fn prepare(self: *@This()) !void {
                const inputs = [_]Tensor{self.input.*};
                const control = InferenceExecutionControl{ .ptr = self, .check_fn = check, .native_call_policy = .in_process, .deadline_ns = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s };
                // This worker owns no numerical/provider/model lane. The named
                // admission entry is the explicit authority to wait, bounded by
                // the request deadline, rather than by merely having control.
                var permit = try self.session.admitInputsBeforeExecution(&inputs, self.allocator, control);
                defer permit.deinit();
                self.complete = if (permit.prepared) |*prepared| prepared.hasCompleteOwnedPayload() else false;
            }
        };
        var numerical = try @import("../execution/backend_operation.zig").enter(impl.cb, impl.executable.graph, null, .managed);
        defer numerical.deinitChecked() catch unreachable;
        const builds_before = warm_root.variant_cache.?.stats.builds;
        const semantic_before = impl.execution_count.load(.acquire);
        const misses_before = warm_root.variant_cache.?.stats.misses;
        const before_busy = compute.ctx.device_allocations.snapshot();
        // Generic/lazy preparation is nonblocking even if it has control. It
        // may already be called under an external model lane, so waiting here
        // could deadlock the owner responsible for completing the busy work.
        {
            const actual_model_gate = &session.model_lifetime.?.execution_gate;
            @import("antfly_platform").sync.lockYielding(actual_model_gate);
            defer actual_model_gate.unlock();
            try std.testing.expectError(error.QueueFull, prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null));
            try std.testing.expectError(error.QueueFull, prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, .{ .native_call_policy = .in_process, .deadline_ns = @import("antfly_platform").time.monotonicNs() + std.time.ns_per_s }));
        }
        try std.testing.expectError(error.QueueFull, session.admitInputsBeforeExecution(&.{input}, a, null));
        try std.testing.expectError(error.QueueFull, session.admitInputsBeforeExecution(&.{input}, a, .{ .native_call_policy = .in_process }));
        try std.testing.expectError(error.Timeout, session.admitInputsBeforeExecution(&.{input}, a, .{ .native_call_policy = .in_process, .deadline_ns = 0 }));
        try std.testing.expectEqualDeep(before_busy, compute.ctx.device_allocations.snapshot());
        try std.testing.expectEqual(builds_before, warm_root.variant_cache.?.stats.builds);
        try std.testing.expectEqual(misses_before, warm_root.variant_cache.?.stats.misses);
        var worker = Worker{ .session = session, .input = &input, .allocator = a };
        const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
        var joined = false;
        defer if (!joined) {
            worker.cancel.store(true, .release);
            numerical.finish() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            thread.join();
        };
        const deadline = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s;
        while (worker.checks.load(.acquire) < 8 and !worker.done.load(.acquire)) {
            if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
            std.Thread.yield() catch {};
        }
        try std.testing.expect(!worker.done.load(.acquire));
        try std.testing.expectEqualDeep(before_busy, compute.ctx.device_allocations.snapshot());
        try std.testing.expectEqual(semantic_before, impl.execution_count.load(.acquire));
        try std.testing.expectEqual(builds_before, warm_root.variant_cache.?.stats.builds);
        try std.testing.expectEqual(misses_before, warm_root.variant_cache.?.stats.misses);
        try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
        try numerical.finish();
        while (!worker.done.load(.acquire)) {
            if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
            std.Thread.yield() catch {};
        }
        thread.join();
        joined = true;
        if (worker.failure) |err| return err;
        try std.testing.expect(worker.complete);
        try std.testing.expectEqual(builds_before, warm_root.variant_cache.?.stats.builds);
        try std.testing.expectEqualDeep(before_busy, compute.ctx.device_allocations.snapshot());
        try std.testing.expectEqual(semantic_before, impl.execution_count.load(.acquire));
    }

    session.run_admission.?.limits = .{ .host_limit_bytes = cap.hostTotalBytes(), .backend_limit_bytes = cap.backendTotalBytes(), .combined_limit_bytes = try std.math.add(usize, cap.hostTotalBytes(), cap.backendTotalBytes()) };
    const before = compute.ctx.device_allocations.snapshot();
    var below = session;
    below.run_admission.?.limits.backend_limit_bytes -= 1;
    if (below.admitInputs(&.{input}, a, null)) |unexpected| {
        var owned = unexpected;
        owned.deinit();
        return error.ExpectedOneByteBelowDenial;
    } else |err| try std.testing.expectEqual(error.ResourceLimitExceeded, err);
    try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
    var mandatory = session;
    mandatory.run_admission.?.static_workspace_kind = .mandatory;
    try std.testing.expectError(error.ResourceLimitExceeded, mandatory.admitInputs(&.{input}, a, null));
    var opaque_session = session;
    opaque_session.run_admission.?.opaque_workspace_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, opaque_session.admitInputs(&.{input}, a, null));
    var explicit = request;
    explicit.workspace_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapeRequest(.{ .tensors = &.{input} }, explicit, a, null));
    explicit.workspace_planned = true;
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapeRequest(.{ .tensors = &.{input} }, explicit, a, null));
    var profiled = session;
    profiled.run_admission.?.model_profile.hidden_size = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, profiled.admitInputs(&.{input}, a, null));
    var preprocess = request;
    preprocess.host_preprocess_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapeRequest(.{ .tensors = &.{input} }, preprocess, a, null));
    const unknown_info = [_]@import("tensor.zig").TensorInfo{.{ .name = "x", .dtype = .f32, .shape = &.{ rows, width } }};
    try std.testing.expectError(error.ResourceLimitExceeded, session.admitShapes(&unknown_info, rows, a, null));
    {
        var earlier_host = try controller.tryAcquire(.gpu, .{}, .{ .host_scratch_bytes = 1 }, false);
        defer earlier_host.release();
        var credited = request;
        credited.pre_admitted_host_bytes = 1;
        var permit = try session.admitShapeRequest(.{ .tensors = &.{input} }, credited, a, null);
        defer permit.deinit();
        try std.testing.expectEqual(cap.host_scratch_bytes, controller.snapshot().host_scratch_bytes);
        try std.testing.expectEqual(cap.backend_scratch_bytes, controller.snapshot().backend_scratch_bytes);
    }
    var captures: u64 = 0;
    var replays: u64 = 0;
    for (0..5) |iteration| {
        for (input.asFloat32Mut(), 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 9)) - 4 + @as(i32, @intCast(iteration)))) / 8;
        var result = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        var result_open = true;
        defer if (result_open) result.deinit();
        const stats = session.executionDiagnostics().?.execution.?;
        captures += stats.physical_graph_captures;
        replays += stats.physical_graph_replays;
        if (iteration == 0) try std.testing.expect(stats.assigned_kernel_dispatches >= 3);
        const actual = try result.backend.toFloat32(result.outputs[0], a);
        defer a.free(actual);
        for (actual, input.asFloat32()) |value, original| try std.testing.expectApproxEqAbs(@abs(original) + 8 * original, value, 0.002);
        if (iteration == 4) {
            // Public retained result pins its real frame; the exact cap cannot
            // admit a second frame while that backing remains externally held.
            if (session.admitInputs(&.{input}, a, null)) |unexpected| {
                var owned = unexpected;
                owned.deinit();
                return error.ExpectedHeldFramePressure;
            } else |err| try std.testing.expectEqual(error.ResourceTemporarilyUnavailable, err);
            session.close();
            session_open = false;
            const after_close = try result.backend.toFloat32(result.outputs[0], a);
            defer a.free(after_close);
            try std.testing.expectEqualSlices(f32, actual, after_close);
        }
        result.deinit();
        result_open = false;
    }
    try std.testing.expectEqual(@as(u64, 1), captures);
    try std.testing.expect(replays >= 2);
    _ = @import("../execution/resource_retirement.zig").poll();
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
}

test "complete Imported Metal Frame encoder owns shared ingress aliases outputs and exact device caps" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    const rows = 128;
    const width = 64;
    const payload = rows * width * @sizeOf(f32);
    const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    const controller = &domain.controller;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ rows, width }));
    const negative = try builder.neg(x);
    const flat = try builder.reshape(negative, Shape.init(.f32, &.{rows * width}));
    const absolute = try builder.absOp(flat);
    const restored = try builder.reshape(absolute, Shape.init(.f32, &.{ rows, width }));
    var out = try builder.add(restored, x);
    for (0..4) |_| out = try builder.add(out, x);
    try graph.markOutput(try builder.reshape(out, Shape.init(.f32, &.{rows * width})));
    const encoded = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(encoded);
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    try directory.dir.writeFile(std.testing.io, .{ .sub_path = "complete-metal-frame.onnx", .data = encoded });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "complete-metal-frame.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned });
    var session_open = true;
    defer if (session_open) session.close();
    session.model_lifetime.?.admission_domain = domain.pin();
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (!@import("../backends/metal_runtime.zig").antfly_metal_host_input_shared_supported(impl.shared_backend_ctx.ctx.metal_hosted.compute.provider_impl.raw_decode_runtime)) return error.SkipZigTest;
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    var values: [rows * width]f32 = undefined;
    for (&values, 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 11)) - 5)) / 8;
    var input = try Tensor.initFloat32(a, "x", &.{ rows, width }, &values);
    defer input.deinit();
    session.run_admission = .{ .controller = controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 1024 * 1024 * 1024, .static_workspace_kind = .estimate, .check_live_memory = false };
    // Exercise the actual managed loader delegation for this real imported
    // model/provider before any prepared profile is acquired.
    const architecture = @import("../execution/architecture_session.zig");
    try architecture.configureSharedCacheAdmissionForSession(session, a, controller, .gpu, session.run_admission.?.limits, .{});
    const cache_domain = session.model_lifetime.?.retainAdmissionDomain(controller) orelse return error.MissingCacheRetirementDomain;
    defer cache_domain.release();
    try architecture.installNativeCacheRetirementDomainForSession(session, &cache_domain);
    const managed_cache = (try impl.shared_backend_ctx.managedMetalCache()) orelse return error.MissingImportedManagedCache;
    try std.testing.expect(managed_cache.admission != null);
    try std.testing.expect(managed_cache.admission.?.controller == controller);
    try std.testing.expectEqual(@as(usize, 0), managedCacheAdmissionAmounts(session).?.backend_weight_bytes);
    var proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
    var proof_open = true;
    defer if (proof_open) proof.deinit();
    if (!proof.hasCompleteOwnedPayload()) {
        std.debug.print("METAL_FRAME_WITNESS_DECLINE root={} child={} reason={s}\n", .{ impl.executable.runtime.physical_pool.?.metal_frame_dispatch, proof.routes.?.pool.metal_frame_dispatch, if (proof.routes.?.pool.payload_coverage == .compatibility) @tagName(proof.routes.?.pool.payload_coverage.compatibility) else "complete" });
        const dispatch = impl.executable.runtime.plan orelse return error.MissingGraphRuntimePlan;
        std.debug.print("METAL_ATTEST_DIAG policy={} services={} nodes={d} transfers={d} compiled={}\n", .{ @import("../graph/metal_partition_executor.zig").ownedFramePolicyAvailable(), @import("../execution/device_owned_coverage.zig").services(impl.cb) != null, impl.executable.graph.nodeCount(), impl.executable.runtime.physical_pool.?.plan.transfers.len, impl.executable.runtime.runtime_cache_entry != null });
        for (impl.executable.runtime.mesh.?.devices) |device| std.debug.print("METAL_ATTEST_DEVICE id={d} kind={s} target={} table={}\n", .{ device.id, @tagName(device.kind), device.backend.ptr == impl.cb.ptr, device.backend.vtable == impl.cb.vtable });
        var diagnosis_metadata = @import("../execution/backend_operation.zig").enter(impl.cb, impl.executable.graph, null, .metadata) catch |err| {
            std.debug.print("METAL_ATTEST_POST_CONSTRUCTION_METADATA error={s}\n", .{@errorName(err)});
            return error.MissingCompleteMetalFramePayload;
        };
        defer diagnosis_metadata.deinitChecked() catch unreachable;
        for (dispatch.base.partitions, 0..) |part, part_index| {
            std.debug.print("METAL_ATTEST_PART index={d} backend={s} executor={} device={d} nodes={any}\n", .{ part_index, @tagName(part.backend), part.executor != null, dispatch.device_assignment[part_index], part.node_ids });
            if (part.backend == .metal) if (part.executor) |actual| {
                const decline = try @import("../graph/metal_partition_executor.zig").MetalPartitionExecutor.ownedFrameDispatchDecline(actual, impl.executable.graph, &impl.cb, part.node_ids, impl.executable.analysis.reachable, impl.executable.runtime.partition_last_use orelse return error.MissingGraphRuntimePlan, null);
                std.debug.print("METAL_ATTEST_POST_CONSTRUCTION part={d} decline={s}\n", .{ part_index, if (decline) |reason| @tagName(reason) else "none" });
            };
            for (part.node_ids) |id| {
                const node = impl.executable.graph.node(id);
                const descriptor = @import("../ops/kernel_descriptor.zig").lower(impl.executable.graph, id);
                const alias = @import("../execution/metadata_alias.zig").Plan.lower(impl.executable.graph, id, .metal);
                const slot = impl.executable.runtime.physical_pool.?.plan.slotForNode(id);
                std.debug.print("METAL_ATTEST_NODE id={d} op={s} dtype={s} dims={any} inputs={any} reachable={} assigned={d} descriptor={s} alias={s} slot={s}\n", .{ id, @tagName(node.op), @tagName(node.output_shape.dtype), node.output_shape.dims[0..node.output_shape.rank()], node.getInputs(), impl.executable.analysis.reachable[id], dispatch.base.node_assignment[id], if (descriptor) |value| @tagName(value.operation) else "none", if (alias) |value| @tagName(value.kind) else "none", if (slot) |value| @tagName(value.kind) else "none" });
            }
        }
        return error.MissingCompleteMetalFramePayload;
    }
    const owned = proof.requirement.owned_payload.?;
    try std.testing.expectEqual(.device, owned.accounting_class);
    try std.testing.expect(owned.aliases >= 1);
    const physical = proof.requirement.physical;
    try std.testing.expectEqual(@as(usize, 0), physical.host_scratch_bytes);
    try std.testing.expect(physical.backend_scratch_bytes >= 2 * payload);
    try std.testing.expect(proof.routes.?.pool.hostIngressBackingKnown());
    const request = try session.planRun(&.{input}, null);
    const admission_plan = try session.run_admission.?.planRequest(request, session.outputInfo());
    try std.testing.expectEqual(@as(usize, 3 * payload), admission_plan.protected.host_scratch_bytes);
    const cap = try admission_plan.protected.merge(physical);
    proof.deinit();
    proof_open = false;
    {
        const Worker = struct {
            session: Session,
            input: *const Tensor,
            allocator: std.mem.Allocator,
            checks: std.atomic.Value(usize) = .init(0),
            done: std.atomic.Value(bool) = .init(false),
            failure: ?anyerror = null,
            fn check(raw: ?*anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                _ = self.checks.fetchAdd(1, .acq_rel);
            }
            fn run(self: *@This()) void {
                self.prepare() catch |err| {
                    self.failure = err;
                };
                self.done.store(true, .release);
            }
            fn prepare(self: *@This()) !void {
                const control = InferenceExecutionControl{ .ptr = self, .check_fn = check, .native_call_policy = .in_process, .deadline_ns = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s };
                var permit = try self.session.admitInputsBeforeExecution(&.{self.input.*}, self.allocator, control);
                defer permit.deinit();
                if (!permit.prepared.?.hasCompleteOwnedPayload()) return error.MissingWarmMetalWitness;
            }
        };
        var numerical = try @import("../execution/backend_operation.zig").enter(impl.cb, impl.executable.graph, null, .managed);
        defer numerical.deinitChecked() catch unreachable;
        const cache = impl.executable.runtime.physical_pool.?.variant_cache.?;
        const builds = cache.stats.builds;
        const misses = cache.stats.misses;
        const count = impl.execution_count.load(.acquire);
        const sdk = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
        // Generic admission may already own an unknown external lane: it is
        // nonblocking and cannot allocate/build another semantic variant.
        if (session.admitInputs(&.{input}, a, null)) |unexpected| {
            var permit = unexpected;
            permit.deinit();
            return error.ExpectedBusyMetalMetadata;
        } else |err| try std.testing.expectEqual(error.QueueFull, err);
        try std.testing.expectEqual(builds, cache.stats.builds);
        try std.testing.expectEqual(misses, cache.stats.misses);
        var worker = Worker{ .session = session, .input = &input, .allocator = a };
        const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
        var joined = false;
        defer if (!joined) thread.join();
        const deadline = @import("antfly_platform").time.monotonicNs() + 4 * std.time.ns_per_s;
        while (worker.checks.load(.acquire) < 2 and !worker.done.load(.acquire)) {
            if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
            std.Thread.yield() catch {};
        }
        try numerical.finish();
        thread.join();
        joined = true;
        if (worker.failure) |err| return err;
        try std.testing.expectEqual(builds, cache.stats.builds);
        try std.testing.expectEqual(misses, cache.stats.misses);
        try std.testing.expectEqual(count, impl.execution_count.load(.acquire));
        try std.testing.expectEqual(sdk.device_owned_buffers_created, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
    }
    for ([_]bool{ false, true }) |offset_view| {
        // Each variant retains a different warm frame. Keep it outside the
        // original session's exact-cap exercise and give it its own lifetime.
        const stage_domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
        defer stage_domain.release();
        var stage_session = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned });
        defer stage_session.close();
        stage_session.model_lifetime.?.admission_domain = stage_domain.pin();
        stage_session.run_admission = session.run_admission;
        stage_session.run_admission.?.controller = &stage_domain.controller;
        try std.testing.expect(stage_session.configureExecutionDiagnostics(true));
        const stage_impl: *ImportedOnnxSession = @ptrCast(@alignCast(stage_session.ptr));
        const stage_backend = stage_impl.shared_backend_ctx.stableBackend();
        var padded: [(rows + 1) * width]f32 = undefined;
        @memset(padded[0..width], 7);
        @memcpy(padded[width..], &values);
        const root = if (offset_view)
            try stage_backend.ensureDeviceResidentOwned(try stage_backend.fromFloat32Shape(&padded, &.{ rows + 1, width }))
        else
            try stage_backend.ensureDeviceResidentOwned(try stage_backend.fromFloat32Shape(&values, &.{ rows, width }));
        defer stage_backend.free(root);
        const value = if (offset_view) try stage_backend.sliceRows2D(a, root, 1, rows, width) else root;
        defer if (offset_view) stage_backend.free(value);

        const device_input: session_mod.StageInput = .{ .resident = .{ .value = value, .backend = stage_backend, .shape = &.{ rows, width }, .estimated_bytes = payload } };
        var observation = @import("../execution/runtime_observation.zig").Scope.init();
        defer observation.deinit();
        var result = (stage_session.runStageInputsWithControl(&.{device_input}, a, .{ .native_call_policy = .in_process }) catch |err| {
            std.debug.print("Metal resident input offset_view={} failed: {s}\n", .{ offset_view, @errorName(err) });
            return err;
        }) orelse return error.MissingResidentResult;
        defer result.deinit();
        const stats = stage_session.executionDiagnostics().?.execution.?;
        // The slice holds the allocation and reports its exact readable range.
        // Both inputs bind directly; the sentinel first row must stay excluded.
        try std.testing.expectEqual(@as(u64, 0), stats.physical_input_copy_bytes);
        try std.testing.expectEqual(@as(u64, 0), stats.actual_download_bytes);
        try std.testing.expectEqual(@as(?u64, 1), observation.snapshot().metal_command_submissions);
        const actual = try result.backend.toFloat32(result.outputs[0], a);
        defer a.free(actual);
        for (actual, values) |found, original| try std.testing.expectApproxEqAbs(@abs(original) + 5 * original, found, 0.00001);
    }
    session.run_admission.?.limits = .{ .host_limit_bytes = cap.hostTotalBytes(), .backend_limit_bytes = cap.backendTotalBytes(), .combined_limit_bytes = try std.math.add(usize, cap.hostTotalBytes(), cap.backendTotalBytes()) };
    const tensors = @import("../backends/metal_tensor.zig");
    const before = tensors.memoryStatsSnapshot();
    var below = session;
    below.run_admission.?.limits.backend_limit_bytes -= 1;
    if (below.admitInputs(&.{input}, a, null)) |unexpected| {
        var permit = unexpected;
        permit.deinit();
        return error.ExpectedOneByteBelowMetalFrameDenial;
    } else |err| try std.testing.expectEqual(error.ResourceLimitExceeded, err);
    try std.testing.expectEqual(before.device_owned_buffers_created, tensors.memoryStatsSnapshot().device_owned_buffers_created);
    var mandatory = session;
    mandatory.run_admission.?.static_workspace_kind = .mandatory;
    try std.testing.expectError(error.ResourceLimitExceeded, mandatory.admitInputs(&.{input}, a, null));
    var private_policy = session;
    private_policy.run_admission.?.opaque_workspace_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, private_policy.admitInputs(&.{input}, a, null));
    var warm_creations: ?u64 = null;
    for (0..4) |iteration| {
        for (input.asFloat32Mut(), 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 11)) - 5 + @as(i32, @intCast(iteration)))) / 8;
        var result = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        var result_open = true;
        defer if (result_open) result.deinit();
        const stats = session.executionDiagnostics().?.execution.?;
        try std.testing.expect(stats.assigned_kernel_dispatches >= 3);
        try std.testing.expectEqual(@as(u64, 0), stats.graph_plan_slots_reserved);
        try std.testing.expectEqual(@as(u64, 0), stats.graph_output_owned_copies);
        try std.testing.expectEqual(@as(u64, 0), stats.physical_graph_captures);
        const creations = tensors.memoryStatsSnapshot().device_owned_buffers_created;
        if (warm_creations) |expected| try std.testing.expectEqual(expected, creations) else warm_creations = creations;
        const actual = try result.backend.toFloat32(result.outputs[0], a);
        defer a.free(actual);
        for (actual, input.asFloat32()) |value, original| try std.testing.expectApproxEqAbs(@abs(original) + 5 * original, value, 0.00001);
        if (iteration == 3) {
            if (session.admitInputs(&.{input}, a, null)) |unexpected| {
                var permit = unexpected;
                permit.deinit();
                return error.ExpectedHeldMetalFramePressure;
            } else |err| try std.testing.expectEqual(error.ResourceTemporarilyUnavailable, err);
            session.close();
            session_open = false;
            try std.testing.expect(controller.snapshot().backend_scratch_bytes > 0);
            const retained = try result.backend.toFloat32(result.outputs[0], a);
            defer a.free(retained);
            try std.testing.expectEqualSlices(f32, actual, retained);
        }
        result.deinit();
        result_open = false;
    }
    _ = @import("../execution/resource_retirement.zig").poll();
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
}

test "empty Metal Imported construction ends numerical phase before owned Frame metadata and unwinds every OOM" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ 128, 64 }));
    const negative = try builder.neg(x);
    const flat = try builder.reshape(negative, Shape.init(.f32, &.{8192}));
    try graph.markOutput(try builder.absOp(flat));
    const encoded = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(encoded);
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    try directory.dir.writeFile(std.testing.io, .{ .sub_path = "empty-metal-construction.onnx", .data = encoded });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "empty-metal-construction.onnx" });
    defer a.free(path);
    const shared = try SharedBackendContext.init(a, .metal, std.testing.io);
    defer shared.release();
    const Case = struct {
        fn run(allocator: std.mem.Allocator, model_path: []const u8, shared_owner: *SharedBackendContext) !void {
            const session = try createSessionWithOptions(allocator, model_path, .metal, .{ .shared_backend_ctx = shared_owner, .graph_runtime_strategy = .partitioned });
            defer session.close();
            const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
            try std.testing.expectEqual(@as(usize, 0), impl.static_runtime_inputs.len);
            try std.testing.expect(impl.executable.runtime.physical_pool.?.metal_frame_dispatch);
            // Actual provider metadata admission proves the numerical ticket is
            // gone on return; this is not a synthetic lock/flag assertion.
            var metadata = try @import("../execution/backend_operation.zig").enter(impl.cb, impl.executable.graph, null, .metadata);
            defer metadata.deinitChecked() catch unreachable;
            try std.testing.expect(metadata.token() != null);
        }
    };
    const before = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Case.run, .{ path, shared });
    try std.testing.expectEqual(before.device_owned_buffers_created, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
}

test "complete Imported Metal constant chain admits Shared staging Private literals exact cold warm caps and held outputs" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const memory = @import("../runtime/tier/memory.zig");
    const rows = 8;
    const width = 1024;
    const payload = rows * width * @sizeOf(f32);
    const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    const controller = &domain.controller;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ rows, width }));
    const negative = try builder.neg(x);
    const flat = try builder.reshape(negative, Shape.init(.f32, &.{rows * width}));
    const absolute = try builder.absOp(flat);
    const restored = try builder.reshape(absolute, Shape.init(.f32, &.{ rows, width }));
    // ONNX keeps small authored constants in the graph; large initializers
    // intentionally remain model parameters. Exercise that ACTUAL contract.
    var literal_values: [rows]f32 = undefined;
    @memset(&literal_values, 0.25);
    const literal = try builder.tensorConst(&literal_values, Shape.init(.f32, &.{ rows, 1 }));
    const expanded_literal = try graph.addNode(.{
        .op = .{ .broadcast_in_dim = .{ .target_shape = Shape.init(.f32, &.{ rows, width }), .broadcast_axes = .{ 0, 1, 0, 0, 0, 0, 0, 0 }, .num_axes = 2 } },
        .output_shape = Shape.init(.f32, &.{ rows, width }),
        .inputs = .{ literal, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node },
        .num_inputs = 1,
    });
    const shifted = try builder.add(restored, expanded_literal);
    var out = try builder.add(shifted, x);
    for (0..4) |_| out = try builder.add(out, x);
    try graph.markOutput(try builder.reshape(out, Shape.init(.f32, &.{rows * width})));
    try graph.markOutput(literal);
    const encoded = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(encoded);
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    try directory.dir.writeFile(std.testing.io, .{ .sub_path = "complete-metal-literal.onnx", .data = encoded });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "complete-metal-literal.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned });
    var session_open = true;
    defer if (session_open) session.close();
    session.model_lifetime.?.admission_domain = domain.pin();
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const shared_supported = @import("../backends/metal_runtime.zig").antfly_metal_host_input_shared_supported(impl.shared_backend_ctx.ctx.metal_hosted.compute.provider_impl.raw_decode_runtime);
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    var values: [rows * width]f32 = undefined;
    for (&values, 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 11)) - 5)) / 8;
    var input = try Tensor.initFloat32(a, "x", &.{ rows, width }, &values);
    defer input.deinit();
    session.run_admission = .{ .controller = controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 1024 * 1024 * 1024, .static_workspace_kind = .estimate, .check_live_memory = false };
    var proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
    var proof_open = true;
    defer if (proof_open) proof.deinit();
    if (!shared_supported) {
        // Real unsupported storage policy retains its original compatibility
        // floor and output path; this branch is conditional on actual hardware.
        try std.testing.expect(!proof.hasCompleteOwnedPayload());
        try std.testing.expect(proof.requirement.owned_payload == null);
        proof.deinit();
        proof_open = false;
        var fallback = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        defer fallback.deinit();
        const actual = try fallback.backend.toFloat32(fallback.outputs[0], a);
        defer a.free(actual);
        for (actual, input.asFloat32()) |value, original| try std.testing.expectApproxEqAbs(@abs(original) + 0.25 + 5 * original, value, 0.00001);
        return;
    }
    if (!proof.hasCompleteOwnedPayload()) {
        const pool = if (proof.routes) |routes| routes.pool else proof.physical_pool orelse return error.MissingMetalLiteralPool;
        std.debug.print("Metal literal payload unavailable: coverage={any}, owned frame={}, literal store={}\n", .{ pool.payload_coverage, pool.metal_frame_dispatch, pool.literal_store != null });
        if (pool.literal_store) |store| {
            for (store.literals) |entry| for (entry.consumers) |consumer| {
                const node = impl.executable.graph.node(consumer);
                std.debug.print("  consumer {d} {s} output={any} kernel={} slot={}\n", .{ consumer, @tagName(node.op), node.output_shape.dims[0..node.output_shape.rank()], pool.kernels[consumer] != null, pool.plan.slotForNode(consumer) != null });
                for (node.getInputs()) |input_node| {
                    const source_node = impl.executable.graph.node(input_node);
                    std.debug.print("    input {d} {s} shape={any}\n", .{ input_node, @tagName(source_node.op), source_node.output_shape.dims[0..source_node.output_shape.rank()] });
                }
            };
        }
        return error.MissingCompleteMetalLiteralPayload;
    }
    // Frames/banks belong to this exact selected variant, not the root Pool.
    // Keep its existing owner alive while observing it; this takes no credit.
    const selected_routes = proof.routes.?.retain();
    var selected_routes_open = true;
    defer if (selected_routes_open) selected_routes.releaseWithCleanup(.{ .outside_execution = true });
    const selected_pool = selected_routes.pool;
    const store = selected_pool.literal_store orelse return error.MissingMetalLiteralStore;
    try std.testing.expect(store.literals.len > 0);
    var stage_bytes: usize = 0;
    for (store.literals) |item| {
        try std.testing.expect(item.staging_bound > 0);
        stage_bytes = try std.math.add(usize, stage_bytes, item.staging_bound);
    }
    {
        const pool = proof.routes.?.pool;
        const frame = (try pool.acquire()) orelse return error.MissingLiteralGuardFrame;
        defer _ = frame.finish() catch @panic("literal guard frame cleanup");
        const literal_node = store.literals[0].node;
        const cb = impl.cb;
        const functions = cb.vtable.kernels.?;
        const physical_storage = @import("../ops/physical_storage.zig");
        const copy_source = (try physical_storage.Lease.createAdmittedWithUsage(a, cb, 16, null, .activation, null, .host_input)).?;
        defer copy_source.release();
        const copy_destination = (try physical_storage.Lease.createTracked(a, cb, 16, null, .activation)).?;
        defer copy_destination.release();
        const source_view = (try functions.physicalTensorView.?(cb.ptr, .{ .storage = copy_source, .shape = &.{4} })).?;
        defer cb.free(source_view);
        const destination_view = (try functions.physicalTensorView.?(cb.ptr, .{ .storage = copy_destination, .shape = &.{4} })).?;
        defer cb.free(destination_view);
        try functions.writePhysicalFloat32.?(cb.ptr, source_view, &.{ 1, 2, 3, 4 });
        try std.testing.expect(try cb.decoderRuntimeBeginFrame());
        var active = true;
        defer if (active) cb.decoderRuntimeCancelFrame() catch @panic("literal active guard cancel");
        const before_active = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
        try std.testing.expect(pool.completeOwnedPayload() != null);
        try std.testing.expectError(error.PreparedPhysicalLiteralChanged, frame.materializeLiteral(&cb, literal_node));
        try std.testing.expectEqual(before_active.device_owned_buffers_created, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
        try std.testing.expect(store.owners[0].lease == null);
        try functions.copyPhysicalInput.?(cb.ptr, destination_view, source_view);
        try cb.decoderRuntimeSubmitFrame();
        active = false;
        var submitted = true;
        defer if (submitted) cb.decoderRuntimeWaitSubmittedFrame() catch @panic("literal submitted guard wait");
        try std.testing.expect(cb.decoderRuntimeHasSubmittedFrame() and !cb.decoderRuntimeHasActiveFrame());
        const before_submitted = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
        try std.testing.expect(pool.completeOwnedPayload() != null);
        try std.testing.expectError(error.PreparedPhysicalLiteralChanged, frame.materializeLiteral(&cb, literal_node));
        try std.testing.expectEqual(before_submitted.device_owned_buffers_created, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
        try std.testing.expect(store.owners[0].lease == null);
        try cb.decoderRuntimeWaitSubmittedFrame();
        submitted = false;
    }
    const owned = proof.requirement.owned_payload.?;
    try std.testing.expectEqual(.device, owned.accounting_class);
    try std.testing.expect(owned.aliases >= 1 and owned.literals >= 1);
    const physical = proof.requirement.physical;
    try std.testing.expectEqual(@as(usize, 0), physical.host_scratch_bytes);
    try std.testing.expect(physical.backend_scratch_bytes >= stage_bytes + 3 * payload);
    try std.testing.expect(proof.routes.?.pool.hostIngressBackingKnown());
    const request = try session.planRun(&.{input}, null);
    const admission_plan = try session.run_admission.?.planRequest(request, session.outputInfo());
    try std.testing.expect(admission_plan.protected.host_scratch_bytes >= 3 * payload);
    const cap = try admission_plan.protected.merge(physical);
    proof.deinit();
    proof_open = false;
    {
        const Worker = struct {
            session: Session,
            input: *const Tensor,
            allocator: std.mem.Allocator,
            checks: std.atomic.Value(usize) = .init(0),
            done: std.atomic.Value(bool) = .init(false),
            failure: ?anyerror = null,
            fn check(raw: ?*anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                _ = self.checks.fetchAdd(1, .acq_rel);
            }
            fn run(self: *@This()) void {
                self.prepare() catch |err| {
                    self.failure = err;
                };
                self.done.store(true, .release);
            }
            fn prepare(self: *@This()) !void {
                const control = InferenceExecutionControl{ .ptr = self, .check_fn = check, .native_call_policy = .in_process, .deadline_ns = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s };
                var permit = try self.session.admitInputsBeforeExecution(&.{self.input.*}, self.allocator, control);
                defer permit.deinit();
                if (!permit.prepared.?.hasCompleteOwnedPayload()) return error.MissingWarmMetalWitness;
            }
        };
        var numerical = try @import("../execution/backend_operation.zig").enter(impl.cb, impl.executable.graph, null, .managed);
        defer numerical.deinitChecked() catch unreachable;
        const cache = impl.executable.runtime.physical_pool.?.variant_cache.?;
        const builds = cache.stats.builds;
        const misses = cache.stats.misses;
        const count = impl.execution_count.load(.acquire);
        const sdk = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
        // Generic admission may already own an unknown external lane: it is
        // nonblocking and cannot allocate/build another semantic variant.
        if (session.admitInputs(&.{input}, a, null)) |unexpected| {
            var permit = unexpected;
            permit.deinit();
            return error.ExpectedBusyMetalMetadata;
        } else |err| try std.testing.expectEqual(error.QueueFull, err);
        try std.testing.expectEqual(builds, cache.stats.builds);
        try std.testing.expectEqual(misses, cache.stats.misses);
        var worker = Worker{ .session = session, .input = &input, .allocator = a };
        const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
        var joined = false;
        defer if (!joined) thread.join();
        const deadline = @import("antfly_platform").time.monotonicNs() + 4 * std.time.ns_per_s;
        while (worker.checks.load(.acquire) < 2 and !worker.done.load(.acquire)) {
            if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
            std.Thread.yield() catch {};
        }
        try numerical.finish();
        thread.join();
        joined = true;
        if (worker.failure) |err| return err;
        try std.testing.expectEqual(builds, cache.stats.builds);
        try std.testing.expectEqual(misses, cache.stats.misses);
        try std.testing.expectEqual(count, impl.execution_count.load(.acquire));
        try std.testing.expectEqual(sdk.device_owned_buffers_created, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
    }
    session.run_admission.?.limits = .{ .host_limit_bytes = cap.hostTotalBytes(), .backend_limit_bytes = cap.backendTotalBytes(), .combined_limit_bytes = try std.math.add(usize, cap.hostTotalBytes(), cap.backendTotalBytes()) };
    const tensors = @import("../backends/metal_tensor.zig");
    const before = tensors.memoryStatsSnapshot();
    var below = session;
    below.run_admission.?.limits.backend_limit_bytes -= 1;
    if (below.admitInputs(&.{input}, a, null)) |unexpected| {
        var permit = unexpected;
        permit.deinit();
        return error.ExpectedOneByteBelowMetalFrameDenial;
    } else |err| try std.testing.expectEqual(error.ResourceLimitExceeded, err);
    try std.testing.expectEqual(before.device_owned_buffers_created, tensors.memoryStatsSnapshot().device_owned_buffers_created);
    var mandatory = session;
    mandatory.run_admission.?.static_workspace_kind = .mandatory;
    try std.testing.expectError(error.ResourceLimitExceeded, mandatory.admitInputs(&.{input}, a, null));
    var private_policy = session;
    private_policy.run_admission.?.opaque_workspace_bytes = 1;
    try std.testing.expectError(error.ResourceLimitExceeded, private_policy.admitInputs(&.{input}, a, null));
    var warm_creations: ?u64 = null;
    for (0..4) |iteration| {
        if (iteration > 0) {
            var warm_proof = (try prepared_mod.prepare(session, .{ .tensors = &.{input} }, a, null)).?;
            defer warm_proof.deinit();
            try std.testing.expect(warm_proof.hasCompleteOwnedPayload());
            try std.testing.expect(warm_proof.routes.? == selected_routes);
            try std.testing.expect(warm_proof.requirement.physical.backend_scratch_bytes + stage_bytes <= physical.backend_scratch_bytes);
        }
        for (input.asFloat32Mut(), 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 11)) - 5 + @as(i32, @intCast(iteration)))) / 8;
        var result = (try session.runResident(&.{input}, a)) orelse return error.MissingResidentResult;
        var result_open = true;
        defer if (result_open) result.deinit();
        const stats = session.executionDiagnostics().?.execution.?;
        try std.testing.expect(stats.assigned_kernel_dispatches >= 3);
        try std.testing.expectEqual(@as(u64, 0), stats.graph_plan_slots_reserved);
        try std.testing.expectEqual(@as(u64, 1), stats.graph_output_owned_copies);
        try std.testing.expectEqual(@as(u64, 1), stats.planned_literal_output_copies);
        try std.testing.expectEqual(@as(u64, 0), stats.opaque_graph_output_copies);
        // The independent declared literal output bank must actually be used;
        // a matching legacy opaque copy does not discharge this requirement.
        const ownership = @import("../execution/storage_ownership.zig");
        const PrimaryIdentity = struct {
            value: ?ownership.Identity = null,
            fn visit(raw: *anyopaque, report: ownership.Report) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (report == .plane and report.plane.role == .primary) self.value = report.plane.backing;
            }
            fn visitor(self: *@This()) ownership.Visitor {
                return .{ .context = self, .visit = visit };
            }
        };
        try std.testing.expectEqual(@as(usize, 2), result.outputs.len);
        var actual_publication: PrimaryIdentity = .{};
        const query = result.backend.vtable.kernels.?.storageOwnership.?;
        try std.testing.expectEqual(ownership.Coverage.complete, try query(result.backend.ptr, result.outputs[1], actual_publication.visitor()));
        const actual_identity = actual_publication.value orelse return error.MissingPublishedLiteralIdentity;
        try std.testing.expect(actual_identity.kind == .metal and actual_identity.base != 0);
        var published_literal = false;
        for (selected_pool.frames.items) |frame| {
            if (frame.stats.output_copies == 0) continue;
            for (store.publications) |maybe| {
                if (maybe) |publication| {
                    if (frame.storages[publication.allocation]) |bank| {
                        var declared_bank: PrimaryIdentity = .{};
                        try std.testing.expectEqual(ownership.Coverage.complete, try query(result.backend.ptr, bank.tensor, declared_bank.visitor()));
                        if (declared_bank.value) |identity| {
                            if (std.meta.eql(identity, actual_identity)) published_literal = true;
                        }
                    }
                }
            }
        }
        try std.testing.expect(published_literal);
        try std.testing.expectEqual(@as(u64, 0), stats.physical_graph_captures);
        const creations = tensors.memoryStatsSnapshot().device_owned_buffers_created;
        if (warm_creations) |expected| try std.testing.expectEqual(expected, creations) else warm_creations = creations;
        const actual = try result.backend.toFloat32(result.outputs[0], a);
        defer a.free(actual);
        for (actual, input.asFloat32()) |value, original| try std.testing.expectApproxEqAbs(@abs(original) + 0.25 + 5 * original, value, 0.00001);
        try std.testing.expectEqual(@as(usize, 2), result.outputs.len);
        const literal_actual = try result.backend.toFloat32(result.outputs[1], a);
        defer a.free(literal_actual);
        try std.testing.expectEqualSlices(f32, &literal_values, literal_actual);
        if (iteration == 3) {
            if (session.admitInputs(&.{input}, a, null)) |unexpected| {
                var permit = unexpected;
                permit.deinit();
                return error.ExpectedHeldMetalFramePressure;
            } else |err| try std.testing.expectEqual(error.ResourceTemporarilyUnavailable, err);
            // Observation must not prolong the plan past the original final
            // Model close/held-output SDK death and quota assertions below.
            selected_routes.releaseWithCleanup(.{ .outside_execution = true });
            selected_routes_open = false;
            session.close();
            session_open = false;
            try std.testing.expect(controller.snapshot().backend_scratch_bytes > 0);
            const retained = try result.backend.toFloat32(result.outputs[0], a);
            defer a.free(retained);
            try std.testing.expectEqualSlices(f32, actual, retained);
        }
        result.deinit();
        result_open = false;
    }
    _ = @import("../execution/resource_retirement.zig").poll();
    try std.testing.expectEqual(memory.AdmissionAmounts{}, controller.snapshot());
}

test "imported managed cache attachment rejects copied public tables before invalid owner access" {
    var copied = imported_session_vtable;
    std.mem.doNotOptimizeAway(&copied);
    try std.testing.expect(@intFromPtr(&copied) != @intFromPtr(&imported_session_vtable));
    const foreign = Session{ .ptr = @ptrFromInt(16), .vtable = &copied };
    var controller: @import("../runtime/tier/memory.zig").AdmissionController = .{};
    try std.testing.expect(!try configureManagedCacheAdmission(foreign, std.testing.allocator, &controller, .gpu, .{}, .{}));
    try std.testing.expect(managedCacheAdmissionAmounts(foreign) == null);
    const unused_backend: ops_mod.ComputeBackend = .{ .ptr = @ptrFromInt(16), .vtable = undefined };
    try std.testing.expect(!try managedProjectionPackReceiver(foreign, &unused_backend));
}

test "actual Imported Metal cache attachment is concurrent idempotent and rejects foreign model headers" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const x = try builder.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    try graph.markOutput(try builder.neg(x));
    const encoded = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(encoded);
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    try directory.dir.writeFile(std.testing.io, .{ .sub_path = "managed-cache.onnx", .data = encoded });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "managed-cache.onnx" });
    defer a.free(path);
    const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    const pin = domain.pin();
    defer pin.release();
    var session = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned });
    var session_open = true;
    defer if (session_open) session.close();
    session.model_lifetime.?.admission_domain = domain.pin();
    session.run_admission = .{ .controller = &domain.controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 0, .check_live_memory = false };
    const Attach = struct {
        session: Session,
        pin: *const @import("../runtime/tier/admission_domain.zig").Pin,
        start: std.atomic.Value(bool) = .init(false),
        errors: [2]?anyerror = @splat(null),
        fn run(self: *@This(), index: usize) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.attach() catch |err| {
                self.errors[index] = err;
            };
        }
        fn attach(self: *@This()) !void {
            if (!try configureManagedCacheAdmission(self.session, std.testing.allocator, self.pin.controller(), .gpu, .{}, .{})) return error.MissingImportedManagedCache;
            // Acquire publication must never expose a partially initialized
            // binding, including when the other attachment is still running.
            const actual: *ImportedOnnxSession = @ptrCast(@alignCast(self.session.ptr));
            const published = (try actual.shared_backend_ctx.managedMetalCache()) orelse return; // competing first attach may conservatively decline
            const installed = published.admission orelse return error.MissingImportedManagedCache;
            if (!installed.pure_final_metadata or installed.controller != self.pin.controller() or installed.backend_class != .gpu or !std.meta.eql(installed.limits, @as(@import("../runtime/tier/memory.zig").Limits, .{}))) return error.IncompleteImportedManagedCache;
            if (!try installCacheRetirementDomain(self.session, self.pin)) return error.MissingImportedManagedCache;
        }
    };
    const initial: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    try std.testing.expect((try initial.shared_backend_ctx.managedMetalCache()) == null);
    try std.testing.expect(!try prepared_mod.needsBeforeExecution(session));
    var attach = Attach{ .session = session, .pin = &pin };
    const first = try std.Thread.spawn(.{}, Attach.run, .{ &attach, 0 });
    const second = std.Thread.spawn(.{}, Attach.run, .{ &attach, 1 }) catch |err| {
        attach.start.store(true, .release);
        first.join();
        return err;
    };
    attach.start.store(true, .release);
    first.join();
    second.join();
    for (attach.errors) |failure| if (failure) |err| return err;
    try attach.attach(); // retry after the competing cold owner has released
    const actual: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const cache = (try actual.shared_backend_ctx.managedMetalCache()) orelse return error.MissingImportedManagedCache;
    const binding = cache.admission.?;
    try attach.attach();
    try std.testing.expect(cache.admission.? == binding and cache.retirementDomainMatches(&pin));
    try std.testing.expect(try managedProjectionPackReceiver(session, &actual.cb));
    try std.testing.expect(!try prepared_mod.needsBeforeExecution(session)); // unrelated Neg graph keeps its ordinary entry
    const other = try @import("../runtime/tier/admission_domain.zig").Domain.create();
    defer other.release();
    const other_pin = other.pin();
    defer other_pin.release();
    try std.testing.expect(try installCacheRetirementDomain(session, &other_pin));
    try std.testing.expect(cache.retirementDomainMatches(&pin) and !cache.retirementDomainMatches(&other_pin));
    // An operator policy change neither rebinds cache credit nor licenses a
    // packed source. The original owner still reports its real live amounts.
    session.run_admission.?.limits.backend_limit_bytes = 1;
    try std.testing.expect(try configureManagedCacheAdmission(session, a, &domain.controller, .gpu, session.run_admission.?.limits, .{}));
    try std.testing.expect(cache.admission.? == binding);
    try std.testing.expect(!try managedProjectionPackReceiver(session, &actual.cb));
    try std.testing.expect(managedCacheAdmissionAmounts(session) != null);
    var forged = session;
    forged.ptr = @ptrFromInt(16); // real canonical table+Model, wrong opaque owner
    try std.testing.expectError(error.ForeignManagedCacheModel, configureManagedCacheAdmission(forged, a, &domain.controller, .gpu, .{}, .{}));
    try std.testing.expectError(error.ForeignManagedCacheModel, installCacheRetirementDomain(forged, &pin));
    try std.testing.expectError(error.ForeignManagedCacheModel, managedProjectionPackReceiver(forged, &actual.cb));
    try std.testing.expect(managedCacheAdmissionAmounts(forged) == null);

    // A second actual imported Model shares this provider but owns a foreign
    // Domain. It remains usable without adopting that cache admission view.
    var sibling = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned, .shared_backend_ctx = actual.shared_backend_ctx });
    var sibling_open = true;
    defer if (sibling_open) sibling.close();
    sibling.model_lifetime.?.admission_domain = other.pin();
    sibling.run_admission = .{ .controller = &other.controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 0, .check_live_memory = false };
    try std.testing.expect(try configureManagedCacheAdmission(sibling, a, &other.controller, .gpu, .{}, .{}));
    try std.testing.expect(try installCacheRetirementDomain(sibling, &other_pin));
    const sibling_impl: *ImportedOnnxSession = @ptrCast(@alignCast(sibling.ptr));
    try std.testing.expect(sibling_impl.shared_backend_ctx == actual.shared_backend_ctx);
    try std.testing.expect(!try managedProjectionPackReceiver(sibling, &sibling_impl.cb));
    try std.testing.expect(managedCacheAdmissionAmounts(sibling) == null);
    // Actual managers may give multiple Models the SAME resource Domain. That
    // is legitimate shared-cache ownership, and its census identity appears once.
    var same = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned, .shared_backend_ctx = actual.shared_backend_ctx });
    defer same.close();
    same.model_lifetime.?.admission_domain = domain.pin();
    same.run_admission = .{ .controller = &domain.controller, .backend_class = .gpu, .limits = .{}, .static_workspace_bytes = 0, .check_live_memory = false };
    try std.testing.expect(try configureManagedCacheAdmission(same, a, &domain.controller, .gpu, .{}, .{}));
    try std.testing.expect(try installCacheRetirementDomain(same, &pin));
    const same_impl: *ImportedOnnxSession = @ptrCast(@alignCast(same.ptr));
    try std.testing.expect(try managedProjectionPackReceiver(same, &same_impl.cb));
    const original_snapshot = managedCacheAdmissionSnapshot(session) orelse return error.MissingImportedManagedCache;
    const same_snapshot = managedCacheAdmissionSnapshot(same) orelse return error.MissingImportedManagedCache;
    try std.testing.expectEqual(original_snapshot.identity, same_snapshot.identity);
    try std.testing.expectEqualDeep(original_snapshot.amounts, same_snapshot.amounts);
    try std.testing.expect(managedCacheAdmissionSnapshot(sibling) == null);
    session.close();
    session_open = false;
    try std.testing.expect(cache.retirementDomainMatches(&pin));
    var input = try Tensor.initFloat32(a, "x", &.{ 2, 4 }, &.{ 1, 2, 3, 4, 5, 6, 7, 8 });
    defer input.deinit();
    const outputs = try sibling.run(&.{input}, a);
    defer {
        for (outputs) |*value| value.deinit();
        a.free(outputs);
    }
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4, -5, -6, -7, -8 }, outputs[0].asFloat32());
    try std.testing.expect(cache.retirementDomainMatches(&pin));
    sibling.close();
    sibling_open = false;
    const final_snapshot = managedCacheAdmissionSnapshot(same) orelse return error.MissingImportedManagedCache;
    try std.testing.expectEqual(original_snapshot.identity, final_snapshot.identity);
    const same_outputs = try same.run(&.{input}, a);
    defer {
        for (same_outputs) |*value| value.deinit();
        a.free(same_outputs);
    }
    try std.testing.expectEqualSlices(f32, &.{ -1, -2, -3, -4, -5, -6, -7, -8 }, same_outputs[0].asFloat32());
    // This fixture owns no packed payload. The combined packed fixture checks
    // real SDK/Charge retention across the same two-Model lifetime boundary.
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
    const shape = implementation.program.graph.node(implementation.input_node_ids[0]).output_shape;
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

test "imported ONNX If specializes the cache branch independently of input shape" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const proto = onnx_graph.proto;
    var dims = [_]proto.TensorShapeProto.Dimension{.{ .dim_value = 1 }};
    const f32_type: proto.TypeProto = .{ .tensor_type = .{ .elem_type = .float32, .shape = .{ .dims = &dims } } };
    var input_info = [_]proto.ValueInfoProto{
        .{ .name = cache_branch_name, .type_proto = .{ .tensor_type = .{ .elem_type = .bool_, .shape = .{ .dims = &dims } } } },
        .{ .name = "x", .type_proto = f32_type },
    };
    var output_info = [_]proto.ValueInfoProto{.{ .name = "y", .type_proto = f32_type }};
    var branch_inputs = [_][]const u8{ "x", "bias" };
    var branch_outputs = [_][]const u8{"selected"};
    var branch_info = [_]proto.ValueInfoProto{.{ .name = "selected", .type_proto = f32_type }};
    var plus = [_]proto.NodeProto{.{ .op_type = "Add", .inputs = &branch_inputs, .outputs = &branch_outputs }};
    var minus = [_]proto.NodeProto{.{ .op_type = "Sub", .inputs = &branch_inputs, .outputs = &branch_outputs }};
    var attrs = [_]proto.AttributeProto{
        .{ .name = "then_branch", .attr_type = .graph, .g = .{ .nodes = &plus, .outputs = &branch_info } },
        .{ .name = "else_branch", .attr_type = .graph, .g = .{ .nodes = &minus, .outputs = &branch_info } },
    };
    var condition = [_][]const u8{cache_branch_name};
    var output_names = [_][]const u8{"y"};
    var nodes = [_]proto.NodeProto{.{ .op_type = "If", .inputs = &condition, .outputs = &output_names, .attributes = &attrs }};
    var bias_shape = [_]i64{1};
    var bias = [_]f32{2};
    var initializers = [_]proto.TensorProto{.{ .name = "bias", .data_type = .float32, .dims = &bias_shape, .raw_data = std.mem.asBytes(&bias) }};
    const model = proto.ModelProto{ .ir_version = 7, .graph = .{ .name = "cache-branch", .nodes = &nodes, .inputs = &input_info, .outputs = &output_info, .initializers = &initializers } };
    const bytes = try onnx_graph.serializeModel(a, &model);
    defer a.free(bytes);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "if.onnx", .data = bytes });
    const path = try dir.dir.realPathFileAlloc(std.testing.io, "if.onnx", a);
    defer a.free(path);
    try inspectGraphCompatibility(a, path);
    try checkCacheBranchIngress(a, path, .native);
    if (comptime build_options.enable_metal) {
        if (@import("metal_runtime.zig").metalDeviceAvailable()) try checkCacheBranchIngress(a, path, .metal);
    }
}

fn checkCacheBranchIngress(a: std.mem.Allocator, path: []const u8, kind: BackendType) !void {
    const session = try createSessionWithOptions(a, path, kind, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    const inspect_ingress = if (comptime build_options.enable_metal) if (kind == .metal) ingress: {
        const root: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
        const runtime = root.shared_backend_ctx.ctx.metal_hosted.compute.provider_impl.raw_decode_runtime;
        if (!@import("metal_runtime.zig").antfly_metal_host_input_shared_supported(runtime)) break :ingress false;
        try std.testing.expect(session.configureExecutionDiagnostics(true));
        break :ingress true;
    } else false else false;
    var x = try Tensor.initFloat32(a, "x", &.{1}, &.{9});
    defer x.deinit();
    for ([_]u8{ 0, 1, 0, 1 }) |branch| {
        var flag = [_]u8{branch};
        const control_tensor: Tensor = .{ .name = cache_branch_name, .dtype = .bool_, .shape = &.{1}, .data = &flag, .allocator = a, .owns_data = false, .owns_shape = false };
        const inputs = [_]session_mod.StageInput{ .{ .host = control_tensor }, .{ .host = x } };
        if (inspect_ingress) {
            var plan = (try prepared_mod.prepare(session, .{ .stage_inputs = .{ .info = session.inputInfo(), .values = &inputs } }, a, .{ .native_call_policy = .in_process })) orelse return error.MissingPreparedKernelRoute;
            defer plan.deinit();
            try std.testing.expectEqual(.omitted, plan.hostStageBinding(0));
            try std.testing.expectEqual(.planned_host, plan.hostStageBinding(1));
            try std.testing.expectEqual(@as(usize, 1), plan.routes.?.pool.host_input_plans.len);
        }
        var owned = (try session.runStageInputsWithControl(&inputs, a, .{ .native_call_policy = .in_process })) orelse return error.MissingOnnxCacheBranch;
        defer owned.deinit();
        if (inspect_ingress) {
            const stats = session.executionDiagnostics().?.execution orelse return error.MissingPreparedExecutionDiagnostics;
            try std.testing.expectEqual(@as(u64, 1), stats.assigned_kernel_dispatches);
            try std.testing.expectEqual(@as(u64, 0), stats.actual_download_bytes);
        }
        const actual = try owned.backend.toFloat32(owned.outputs[0], a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, if (branch == 1) &.{11} else &.{7}, actual);
    }
}

test "imported ONNX If cached decoding matches full prefix on optional T5-small" {
    if (comptime !build_options.enable_native) return error.SkipZigTest;
    const path = @import("antfly_platform").env.getenv("ANTFLY_ONNX_T5_MERGED_DECODER") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const platform = @import("antfly_platform");
    const selected = platform.env.getenv("ANTFLY_ONNX_T5_BACKEND") orelse "native";
    const requested_backend = std.meta.stringToEnum(BackendType, selected) orelse return error.InvalidBackend;
    const setup_started = platform.time.monotonicNs();
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    defer std.testing.expectEqualDeep(memory.AdmissionAmounts{}, controller.snapshot()) catch @panic("T5 cache admission leak");
    var session = try createSession(a, path, requested_backend);
    if (platform.env.getenvBool("ANTFLY_ONNX_T5_CACHE_OWNERSHIP")) {
        session.run_admission = .{
            .controller = &controller,
            .backend_class = if (requested_backend == .native) .cpu else .gpu,
            .limits = .{},
            .static_workspace_bytes = 1,
            .check_live_memory = false,
        };
    }
    std.debug.print("t5 backend={s} model_setup_ns={d}\n", .{ selected, platform.time.monotonicNs() - setup_started });
    defer session.close();
    const root: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    const diagnose_replay = platform.env.getenvBool("ANTFLY_ONNX_T5_REPLAY_DIAGNOSTICS");
    const prefill_sweep = platform.env.getenvBool("ANTFLY_ONNX_T5_PREFILL_SWEEP");
    const require_replay = !prefill_sweep and requested_backend == .cuda and root.requested_strategy == .compiled_preferred and root.packed_projections.entries.items.len == 0;
    if (diagnose_replay or require_replay) try std.testing.expect(session.configureExecutionDiagnostics(true));
    if (prefill_sweep) return profileT5Prefill(a, session, selected);
    try qualifyT5CachedRows(a, session, selected, diagnose_replay, require_replay);
    if (comptime build_options.enable_cuda) {
        if (root.shared_backend_ctx.ctx == .cuda) {
            const stats = &root.shared_backend_ctx.ctx.cuda.stats;
            var packed_bindings: usize = 0;
            for (root.specializations.entries.items) |entry| {
                for (entry.session.static_names) |name| {
                    if (root.packed_projections.get(name) != null) packed_bindings += 1;
                }
            }
            std.debug.print("t5 cuda rectangular_attention={d} projection_relu={d} packed_weights={d} packed_variant_bindings={d}\n", .{
                stats.head_major_attention_fused,
                stats.projection_relu_fused,
                root.packed_projections.entries.items.len,
                packed_bindings,
            });
        }
    }
    const info = try a.dupe(TensorInfo, session.inputInfo());
    defer a.free(info);
    const values = try a.alloc(session_mod.StageInput, info.len);
    defer a.free(values);
    const cache_shapes = try a.alloc([4]i64, info.len);
    defer a.free(cache_shapes);
    for ([_]bool{ false, true }) |cached| {
        var flag = [_]u8{@intFromBool(cached)};
        for (session.inputInfo(), info, values, cache_shapes) |declared, *actual, *value, *cache| {
            actual.* = declared;
            actual.shape = if (std.mem.eql(u8, declared.name, "input_ids")) &.{ 1, 1 } else if (std.mem.eql(u8, declared.name, "encoder_attention_mask")) &.{ 1, 4 } else if (std.mem.eql(u8, declared.name, "encoder_hidden_states")) &.{ 1, 4, 512 } else if (std.mem.eql(u8, declared.name, cache_branch_name)) declared.shape else blk: {
                const cross = std.mem.indexOf(u8, declared.name, ".encoder.") != null;
                cache.* = .{ 1, 8, if (!cached) 0 else if (cross) 4 else 1, 64 };
                break :blk cache;
            };
            value.* = .{ .host = .{
                .name = actual.name,
                .dtype = actual.dtype,
                .shape = actual.shape,
                .data = if (std.mem.eql(u8, actual.name, cache_branch_name)) &flag else &.{},
                .allocator = a,
                .owns_data = false,
                .owns_shape = false,
            } };
        }
        const specialized = try specializeForInputs(root, .{ .stage_inputs = .{ .info = info, .values = values } });
        try std.testing.expectEqual(@as(usize, 25), specialized.program.graph.outputs.items.len);
        try std.testing.expectEqual(@as(i64, @intFromBool(cached)), specialized.shape_key.?[0]);
        for (specialized.program.graph.nodes.items) |node| switch (node.op) {
            .broadcast_in_dim => try std.testing.expectEqual(@as(u8, 1), node.num_inputs),
            .reshape => |attrs| try std.testing.expect(!attrs.runtime_shape),
            .slice => |attrs| try std.testing.expect(!attrs.runtime_starts and !attrs.runtime_limits),
            else => {},
        };
    }
}

fn qualifyT5CachedRows(a: std.mem.Allocator, session: Session, selected: []const u8, diagnose_replay: bool, require_replay: bool) !void {
    const platform = @import("antfly_platform");
    const runtime = @import("../execution/seq2seq_runtime.zig");
    const vocab = 32128;
    var hidden = try Tensor.initFloat32(a, "encoder_hidden_states", &.{ 1, 4, 512 }, &(@as([2048]f32, @splat(0.01))));
    defer hidden.deinit();
    const control: InferenceExecutionControl = .{ .native_call_policy = .in_process };
    // ONNX Runtime CPU reference for google-t5/t5-small at revision
    // df1b051c49625cf57a3d0d8d3863ed4d13564fe4, using token IDs 0..len.
    const Case = struct { prefix: usize, sample: [4][4]f32, greedy: [4]usize };
    const cases = [_]Case{
        .{ .prefix = 1, .sample = .{
            .{ -33.93827438, -20.12522507, -29.79670525, -12.76477337 },
            .{ -17.49194527, -12.17225170, -11.22461414, -6.39384699 },
            .{ -12.16430187, -6.19818735, -4.30723286, 0.17622055 },
            .{ -25.06263542, -16.89302826, -0.98279798, -14.44580269 },
        }, .greedy = .{ 32099, 3, 3, 2 } },
        .{ .prefix = 8, .sample = .{
            .{ -17.64667130, -9.35439968, -7.14395618, -3.96411180 },
            .{ -22.54990959, -9.42711544, -6.75107241, -1.99726093 },
            .{ -16.22362328, -10.87580776, -3.89143872, -2.64019608 },
            .{ -20.34036255, -5.50432014, -3.94880056, -1.52778518 },
        }, .greedy = .{ 15, 3, 929, 3 } },
        .{ .prefix = 32, .sample = .{
            .{ -33.86716843, -12.58306408, -10.92571259, -7.18844080 },
            .{ -21.63209152, -9.29550934, -5.30314875, -1.93281758 },
            .{ -26.34893990, -9.07049847, -8.19791126, -2.26858974 },
            .{ -25.57821465, -11.38073349, -6.99592400, -3.20702434 },
        }, .greedy = .{ 17, 3, 3, 58 } },
        .{ .prefix = 64, .sample = .{
            .{ -18.35554504, -9.80014801, -6.43746948, -3.34300971 },
            .{ -16.49677086, -9.62594414, -7.66168690, -2.10093284 },
            .{ -27.50853920, -9.25602150, -8.12774563, -2.18910623 },
            .{ -25.24548531, -9.37337875, -9.10076714, -3.53217244 },
        }, .greedy = .{ 41, 3, 3, 8 } },
    };
    var tokens: [67]i64 = undefined;
    for (&tokens, 0..) |*token, index| token.* = @intCast(index);
    const observe_replay = diagnose_replay or require_replay;
    for (cases) |case| {
        var rows: [4][]f32 = undefined;
        var row_count: usize = 0;
        var captures: u64 = 0;
        var replays: u64 = 0;
        defer for (rows[0..row_count]) |row| a.free(row);
        var timings: [3][4]u64 = undefined;
        for (timings[0..if (observe_replay) 3 else 2], 0..) |*measurements, repeat| {
            var state = (try runtime.State.init(a, session, .{ .host = hidden }, &.{ 1, 1, 1, 1 }, vocab)) orelse return error.UnqualifiedMergedDecoder;
            defer state.deinit();
            for (measurements, 0..) |*elapsed, offset| {
                const end = case.prefix + offset;
                const start = if (offset == 0) 0 else end - 1;
                const before = platform.time.monotonicNs();
                var profile: ?std.DynLib = if (repeat == 1 and case.prefix == 32 and offset == 2 and
                    std.mem.eql(u8, selected, "cuda") and platform.env.getenvBool("ANTFLY_ONNX_T5_CUDA_PROFILE"))
                    try startT5CudaProfile()
                else
                    null;
                defer stopT5CudaProfile(&profile);
                const row = try state.stepResident(.{ .position = start, .tokens = tokens[start..end] }, control);
                if (offset == 0 and session.run_admission != null) try std.testing.expect(state.detachEncoderPayload());
                elapsed.* = platform.time.monotonicNs() - before;
                stopT5CudaProfile(&profile);
                if (observe_replay) {
                    if (session.executionDiagnostics()) |snapshot| {
                        if (snapshot.execution) |stats| {
                            captures += stats.physical_graph_captures;
                            replays += stats.physical_graph_replays;
                            if (diagnose_replay) std.debug.print("t5 replay prefix={d} step={d} decision={s}\n", .{ case.prefix, offset, @tagName(stats.physical_replay) });
                            if (stats.physical_replay_blocker) |blocker| std.debug.print("t5 CUDA replay blocker node={d} op={s} dtype={s} reason={s}\n", .{ blocker.node, if (blocker.operation) |op| @tagName(op) else "unknown", if (blocker.dtype) |dtype| @tagName(dtype) else "unknown", @tagName(blocker.reason) });
                        }
                    }
                }
                if (repeat == 0) {
                    rows[offset] = row;
                    row_count += 1;
                    if (session.run_admission != null) {
                        const slots = state.publishedCacheSlots() orelse return error.MissingResidentT5Cache;
                        var independent_self: usize = 0;
                        var independent_cross: usize = 0;
                        for (state.roles, slots) |role, slot| switch (role) {
                            .past => |past| {
                                const owner = slot orelse return error.MissingResidentT5Cache;
                                if (owner.independent) {
                                    if (past.cross) independent_cross += 1 else independent_self += 1;
                                }
                            },
                            else => {},
                        };
                        std.debug.print("t5 cache prefix={d} step={d} independent_self={d} independent_cross={d}\n", .{ case.prefix, offset, independent_self, independent_cross });
                        try std.testing.expectEqual(@as(usize, 12), independent_self);
                        try std.testing.expectEqual(@as(usize, 12), independent_cross);
                    }
                } else {
                    defer a.free(row);
                    try expectT5Logits(rows[offset], row);
                }
            }
        }
        std.debug.print("t5 backend={s} prefix={d} cold_ns={any} warm_ns={any}\n", .{ selected, case.prefix, timings[0], timings[1] });
        if (observe_replay) {
            std.debug.print("t5 physical prefix={d} captures={d} replays={d}\n", .{ case.prefix, captures, replays });
        }
        if (require_replay) {
            try std.testing.expect(captures != 0);
            try std.testing.expect(replays != 0);
        }
        const root: *const ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
        const encoder_index = for (session.inputInfo(), 0..) |info, index| {
            if (std.mem.eql(u8, info.name, "encoder_hidden_states")) break index;
        } else return error.UnqualifiedMergedDecoder;
        var cached_variants: usize = 0;
        for (root.specializations.entries.items) |entry| {
            if (entry.shapes[0] != 1) continue;
            cached_variants += 1;
            try std.testing.expectEqual(ml.graph.null_node, entry.session.input_node_ids[encoder_index]);
        }
        try std.testing.expect(cached_variants != 0);
        for (rows, 0..) |row, offset| {
            var full = (try runtime.State.init(a, session, .{ .host = hidden }, &.{ 1, 1, 1, 1 }, vocab)) orelse return error.UnqualifiedMergedDecoder;
            defer full.deinit();
            const reference = try full.stepResident(.{ .position = 0, .tokens = tokens[0 .. case.prefix + offset] }, control);
            defer a.free(reference);
            try std.testing.expectEqual(@as(usize, vocab), row.len);
            try expectT5Logits(reference, row);
            for (case.sample[offset], row[0..4]) |want, actual| try std.testing.expectApproxEqAbs(want, actual, 1e-3);
            var greedy: usize = 0;
            for (row, 0..) |value, index| if (value > row[greedy]) {
                greedy = index;
            };
            try std.testing.expectEqual(case.greedy[offset], greedy);
        }
    }
}

fn expectT5Logits(expected: []const f32, actual: []const f32) !void {
    try std.testing.expectEqual(expected.len, actual.len);
    for (expected, actual) |want, value| try std.testing.expectApproxEqAbs(want, value, 1e-3);
}

fn profileT5Prefill(a: std.mem.Allocator, session: Session, backend_name: []const u8) !void {
    const platform = @import("antfly_platform");
    const values = try a.alloc(session_mod.StageInput, session.inputInfo().len);
    defer a.free(values);
    const shapes = try a.alloc([4]i64, values.len);
    defer a.free(shapes);
    const control: InferenceExecutionControl = .{ .native_call_policy = .in_process };
    const vocab = 32128;
    const logits_index = for (session.outputInfo(), 0..) |output, index| {
        if (std.mem.eql(u8, output.name, "logits")) break index;
    } else return error.MissingOutput;
    var reference_rows: [4]?[]f32 = @splat(null);
    defer for (reference_rows) |reference| if (reference) |row| a.free(row);
    var flag = [_]u8{0};
    for ([_]usize{ 1, 2, 4, 8 }) |batch| {
        for ([_]usize{ 1, 8, 32, 64 }, &reference_rows) |tokens, *reference| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            const ids = try scratch.alloc(i64, batch * tokens);
            for (ids, 0..) |*id, index| id.* = @intCast(index % tokens);
            const hidden = try scratch.alloc(f32, batch * 4 * 512);
            @memset(hidden, 0.01);
            const mask = try scratch.alloc(i64, batch * 4);
            @memset(mask, 1);
            const b: i64 = @intCast(batch);
            const t: i64 = @intCast(tokens);
            for (session.inputInfo(), values, shapes) |declared, *value, *shape| {
                const dims, const bytes = blk: {
                    if (std.mem.eql(u8, declared.name, "input_ids")) {
                        shape.* = .{ b, t, 0, 0 };
                        break :blk .{ shape[0..2], std.mem.sliceAsBytes(ids) };
                    }
                    if (std.mem.eql(u8, declared.name, "encoder_hidden_states")) {
                        shape.* = .{ b, 4, 512, 0 };
                        break :blk .{ shape[0..3], std.mem.sliceAsBytes(hidden) };
                    }
                    if (std.mem.eql(u8, declared.name, "encoder_attention_mask")) {
                        shape.* = .{ b, 4, 0, 0 };
                        break :blk .{ shape[0..2], std.mem.sliceAsBytes(mask) };
                    }
                    if (std.mem.eql(u8, declared.name, cache_branch_name)) break :blk .{ declared.shape, flag[0..] };
                    shape.* = .{ b, declared.shape[1], 0, declared.shape[3] };
                    break :blk .{ shape[0..4], @as([]u8, @constCast(&.{})) };
                };
                value.* = .{ .host = .{ .name = declared.name, .dtype = declared.dtype, .shape = dims, .data = bytes, .allocator = scratch, .owns_data = false, .owns_shape = false } };
            }
            var elapsed: [4]u64 = undefined;
            for (&elapsed) |*measurement| {
                const start = platform.time.monotonicNs();
                var outputs = (session.runStageInputsWithControl(values, a, control) catch |err| {
                    std.debug.print("t5 prefill backend={s} batch={d} tokens={d} error={s}\n", .{ backend_name, batch, tokens, @errorName(err) });
                    return err;
                }) orelse return error.UnexpectedResidentStageDecline;
                defer outputs.deinit();
                const shape = try outputs.backend.tensorShape(outputs.outputs[logits_index], scratch);
                try std.testing.expectEqualSlices(i64, &.{ b, t, vocab }, shape);
                const last = try outputs.backend.sliceRows2D(a, outputs.outputs[logits_index], batch * tokens - 1, 1, vocab);
                defer outputs.backend.free(last);
                const row = try outputs.backend.toFloat32(last, a);
                defer a.free(row);
                measurement.* = platform.time.monotonicNs() - start;
                if (reference.*) |expected| {
                    try expectT5Logits(expected, row);
                } else {
                    for (row) |logit| try std.testing.expect(std.math.isFinite(logit));
                    reference.* = try a.dupe(f32, row);
                }
            } else {
                std.debug.print("t5 prefill backend={s} batch={d} tokens={d} elapsed_ns={any}\n", .{ backend_name, batch, tokens, elapsed });
            }
        }
    }
}

fn startT5CudaProfile() !std.DynLib {
    var lib = try std.DynLib.open("libcuda.so.1");
    errdefer lib.close();
    const start = lib.lookup(*const fn () callconv(.c) c_int, "cuProfilerStart") orelse return error.ProfilerUnavailable;
    if (start() != 0) return error.ProfilerStartFailed;
    return lib;
}

fn stopT5CudaProfile(profile: *?std.DynLib) void {
    if (profile.*) |*lib| {
        const stop = lib.lookup(*const fn () callconv(.c) c_int, "cuProfilerStop") orelse unreachable;
        _ = stop();
        lib.close();
        profile.* = null;
    }
}

test "complete Imported Metal RMS scope uses assigned output beside layout and elementwise ops" {
    try qualifyCompleteMetalPrimitive(.rms, false);
}

test "complete Imported Metal standalone dot publishes assigned output" {
    try qualifyCompleteMetalPrimitive(.dot, false);
}

test "complete Imported Metal dot and its downstream consumer publish independent assigned outputs" {
    try qualifyCompleteMetalPrimitive(.dot, true);
}

test "complete Imported Metal fused scalar publishes assigned output" {
    try qualifyCompleteMetalPrimitive(.fused_scalar, false);
}

test "complete Imported Metal LayerNorm binds affine operands without prepared slots" {
    try qualifyCompleteMetalPrimitive(.layer_norm, false);
}

fn qualifyCompleteMetalPrimitive(comptime kind: enum { rms, layer_norm, dot, fused_scalar }, comptime consumed: bool) !void {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    const runtime = @import("../backends/metal_runtime.zig");
    if (!runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const input_shape: []const i64 = if (kind == .layer_norm) &.{ 2, 4, 64 } else &.{ 8, 64 };
    const shape = Shape.init(.f32, input_shape);
    const input_node = try builder.parameter("x", shape);
    const rhs_shape: []const i64 = switch (kind) {
        .dot => &.{ 64, 4 },
        .rms, .layer_norm => &.{64},
        .fused_scalar => &.{ 8, 64 },
    };
    const rhs_node = try builder.parameter("gamma", Shape.init(.f32, rhs_shape));
    if (kind == .dot) {
        const product = try builder.matmul2DLayout(input_node, rhs_node, false, false);
        try graph.markOutput(product);
        if (consumed) try graph.markOutput(try builder.neg(product));
    } else if (kind == .fused_scalar) {
        const sum = try builder.add(input_node, rhs_node);
        const scalar = try builder.parameter("scale", Shape.init(.f32, &.{1}));
        try graph.markOutput(try builder.mul(sum, scalar));
    } else {
        const normalized = if (kind == .layer_norm)
            try builder.layerNorm(input_node, rhs_node, try builder.parameter("beta", Shape.init(.f32, &.{64})), 64, 1e-5)
        else
            try builder.rmsNorm(input_node, rhs_node, 64, 1e-5);
        const activated = try builder.neg(normalized);
        try graph.markOutput(try builder.reshape(activated, Shape.init(.f32, &.{512})));
    }
    const encoded = try onnx_graph.exportGraph(a, &graph, .{});
    defer a.free(encoded);
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    try directory.dir.writeFile(std.testing.io, .{ .sub_path = "rms-scope.onnx", .data = encoded });
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", directory.sub_path[0..], "rms-scope.onnx" });
    defer a.free(path);
    var session = try createSessionWithOptions(a, path, .metal, .{ .graph_runtime_strategy = .partitioned });
    defer session.close();
    const impl: *ImportedOnnxSession = @ptrCast(@alignCast(session.ptr));
    if (!runtime.antfly_metal_host_input_shared_supported(impl.shared_backend_ctx.ctx.metal_hosted.compute.provider_impl.raw_decode_runtime)) return error.SkipZigTest;
    try std.testing.expect(session.configureExecutionDiagnostics(true));
    const values: [512]f32 = @splat(2);
    const gains: [
        switch (kind) {
            .dot => 64 * 4,
            .rms, .layer_norm => 64,
            .fused_scalar => 512,
        }
    ]f32 = @splat(3);
    var input = try Tensor.initFloat32(a, "x", input_shape, &values);
    defer input.deinit();
    var gamma = try Tensor.initFloat32(a, "gamma", rhs_shape, &gains);
    defer gamma.deinit();
    const biases: [64]f32 = @splat(0.25);
    var extra: ?Tensor = switch (kind) {
        .fused_scalar => try Tensor.initFloat32(a, "scale", &.{1}, &.{2}),
        .layer_norm => try Tensor.initFloat32(a, "beta", &.{64}, &biases),
        else => null,
    };
    defer if (extra) |*value| value.deinit();
    const inputs: []const Tensor = if (extra) |value| &.{ input, gamma, value } else &.{ input, gamma };
    var proof = (try prepared_mod.prepare(session, .{ .tensors = inputs }, a, null)) orelse return error.MissingPreparedMetalFrame;
    defer proof.deinit();
    if (kind == .fused_scalar and !proof.hasCompleteOwnedPayload()) {
        const pool = if (proof.routes) |routes| routes.pool else return error.MissingPreparedKernelRoute;
        std.debug.print("Metal fused scalar frame unavailable: coverage={any}, owned frame={}\n", .{ pool.payload_coverage, pool.metal_frame_dispatch });
        for (impl.executable.graph.nodes.items, impl.executable.analysis.reachable, 0..) |node, active, index| {
            if (active) std.debug.print("Metal fused scalar node {d}: {s} {any}\n", .{ index, @tagName(node.op), node.output_shape });
        }
    }
    try std.testing.expect(proof.hasCompleteOwnedPayload());
    var result = (try session.runResident(inputs, a)) orelse return error.MissingResidentResult;
    defer result.deinit();
    if (kind == .fused_scalar) {
        for (impl.executable.graph.nodes.items, impl.executable.analysis.reachable) |node, active| {
            if (active and node.op == .fused_add_mul_scalar) break;
        } else return error.MissingFusedScalar;
    }
    const stats = session.executionDiagnostics().?.execution.?;
    try std.testing.expect(stats.assigned_kernel_dispatches >= (if (kind == .rms or kind == .layer_norm or consumed) @as(u64, 2) else 1));
    try std.testing.expectEqual(@as(u64, 0), stats.graph_plan_slots_reserved);
    try std.testing.expectEqual(@as(u64, 0), stats.actual_download_bytes);
    const actual = try result.backend.toFloat32(result.outputs[0], a);
    defer a.free(actual);
    const expected: f32 = switch (kind) {
        .dot => 384,
        .rms => -6.0 / @sqrt(@as(f32, 4.0 + 1e-5)),
        .fused_scalar => 10,
        .layer_norm => -0.25,
    };
    for (actual) |item| try std.testing.expectApproxEqAbs(expected, item, 2e-5);
    if (consumed) {
        try std.testing.expectEqual(@as(usize, 2), result.outputs.len);
        const negative = try result.backend.toFloat32(result.outputs[1], a);
        defer a.free(negative);
        try std.testing.expectEqual(actual.len, negative.len);
        for (negative) |item| try std.testing.expectApproxEqAbs(-expected, item, 2e-5);
    }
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
