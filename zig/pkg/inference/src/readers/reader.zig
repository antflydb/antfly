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
const platform = @import("antfly_platform");
const backends = @import("../backends/backends.zig");
const donut_mod = @import("donut.zig");
const moondream_mod = @import("moondream.zig");
const moondream_reader_mod = @import("moondream_reader.zig");
const model_manager_mod = @import("../server/model_manager.zig");
const generation = @import("../pipelines/generation.zig");
const multistage_metadata = @import("multistage_metadata.zig");
const multistage_reader_mod = @import("multistage_reader.zig");
const pix2struct_mod = @import("pix2struct.zig");
const vision_reader_mod = @import("vision_reader.zig");
const enc_dec_mod = @import("../pipelines/encoder_decoder.zig");
const session_factory = @import("../architectures/session_factory.zig");
const manifest_mod = @import("../models/manifest.zig");
const reader_types = @import("types.zig");
const metal_generated_quant_stats = @import("../metal_generated_quant_stats.zig");
const antfly_image = @import("antfly_image");
const InferenceExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;

pub const Field = reader_types.Field;
pub const Region = reader_types.Region;
pub const Result = reader_types.Result;
pub const ReadOptions = reader_types.ReadOptions;
pub const resolveOutputTokens = reader_types.resolveOutputTokens;
pub const StructuredValue = reader_types.StructuredValue;
pub const nativeFlorenceReadBatchSize = @import("../pipelines/reading.zig").nativeFlorenceReadBatchSize;

pub const BatchExecutionMode = enum { native, serial, fallback };

pub const BatchResult = struct {
    results: []Result,
    mode: BatchExecutionMode,
    native_batches: usize = 0,
    fallback_reason: ?[]const u8 = null,
};

const ParserKind = enum {
    default,
    donut,
    florence,
    moondream,
    pix2struct,
};

const VisionLoadedReader = struct {
    allocator: std.mem.Allocator,
    parser_kind: ParserKind,
    core: vision_reader_mod.LoadedVisionReader,

    pub fn loadFromDir(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        session_manager: *backends.SessionManager,
        model_manager: *model_manager_mod.ModelManager,
    ) !VisionLoadedReader {
        return loadFromDirWithControl(allocator, model_path, session_manager, model_manager, null);
    }

    pub fn loadFromDirWithControl(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        session_manager: *backends.SessionManager,
        model_manager: *model_manager_mod.ModelManager,
        control: ?InferenceExecutionControl,
    ) !VisionLoadedReader {
        return .{
            .allocator = allocator,
            .parser_kind = try detectParserKind(allocator, model_path),
            .core = try vision_reader_mod.LoadedVisionReader.loadFromDirWithControl(
                allocator,
                model_path,
                session_manager,
                model_manager,
                control,
            ),
        };
    }

    /// Construct the Florence wrapper for an already generation-fenced native
    /// model. The core loader validates that the borrowed session is Florence;
    /// avoiding another path-based parser probe also prevents a concurrent
    /// model publication from changing this wrapper's parser semantics.
    pub fn loadFromBorrowedModel(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        model: *model_manager_mod.LoadedModel,
    ) !VisionLoadedReader {
        return .{
            .allocator = allocator,
            .parser_kind = .florence,
            .core = try vision_reader_mod.LoadedVisionReader.loadFromBorrowedModel(
                allocator,
                model_path,
                model,
            ),
        };
    }

    pub fn deinit(self: *VisionLoadedReader) void {
        self.core.deinit();
    }

    pub fn read(self: *VisionLoadedReader, image_data: []const u8, options: ReadOptions) !Result {
        try validateVisionReadOptions(self.parser_kind, options);
        const normalized_prompt = normalizePromptForFamily(self.parser_kind, options.prompt);
        // Normalize only the family-specific field; retain the complete
        // request contract, including cancellation and future option fields.
        var forwarded = options;
        forwarded.prompt = normalized_prompt;
        var raw = try self.core.readRaw(image_data, forwarded);
        defer raw.deinit();

        return self.parseRaw(&raw, normalized_prompt);
    }

    pub fn readBatch(self: *VisionLoadedReader, image_datas: []const []const u8, options: ReadOptions) ![]Result {
        return (try self.readBatchReported(image_datas, options)).results;
    }

    pub fn readBatchReported(self: *VisionLoadedReader, image_datas: []const []const u8, options: ReadOptions) !BatchResult {
        try validateVisionReadOptions(self.parser_kind, options);
        const normalized_prompt = normalizePromptForFamily(self.parser_kind, options.prompt);
        var forwarded = options;
        forwarded.prompt = normalized_prompt;
        const raw_batch = try self.core.readRawBatchReported(image_datas, forwarded);
        return self.parseRawBatch(raw_batch, normalized_prompt);
    }

    pub fn readBorrowedRasterBatchReported(
        self: *VisionLoadedReader,
        rasters: []const antfly_image.BorrowedRasterAttachment,
        options: ReadOptions,
    ) !BatchResult {
        try validateVisionReadOptions(self.parser_kind, options);
        if (self.parser_kind != .florence) return error.BorrowedRasterUnsupported;
        const normalized_prompt = normalizePromptForFamily(self.parser_kind, options.prompt);
        var forwarded = options;
        forwarded.prompt = normalized_prompt;
        const raw_batch = try self.core.readBorrowedRasterBatchReported(rasters, forwarded);
        return self.parseRawBatch(raw_batch, normalized_prompt);
    }

    fn parseRaw(self: *VisionLoadedReader, raw: *@import("../pipelines/reading.zig").ReadResult, normalized_prompt: ?[]const u8) !Result {
        const allocator = if (raw.storage != null) raw.allocator else self.allocator;
        var parsed = parseOutput(allocator, self.parser_kind, raw.text, normalized_prompt) catch |err| return if (raw.storage) |storage| storage.scope.failure(err) else err;
        parsed.completion = raw.completion;
        parsed.completion_tokens = raw.completion_tokens;
        if (raw.storage) |storage| {
            const Owned = @import("../pipelines/preprocessing_memory.zig").Owned;
            allocator.free(raw.text);
            raw.text = &.{};
            raw.storage = null;
            parsed.lifetime = .{ .context = storage, .release = Owned.release, .detach_preparation = Owned.detachPreparation };
        }
        return parsed;
    }

    fn parseRawBatch(
        self: *VisionLoadedReader,
        raw_batch: @import("../pipelines/reading.zig").ReadBatchResult,
        normalized_prompt: ?[]const u8,
    ) !BatchResult {
        const raw_results = raw_batch.results;
        defer {
            for (raw_results) |raw| {
                var tmp = raw;
                tmp.deinit();
            }
            self.allocator.free(raw_results);
        }

        const out = try self.allocator.alloc(Result, raw_results.len);
        var filled: usize = 0;
        errdefer {
            for (out[0..filled]) |*result| result.deinit();
            self.allocator.free(out);
        }

        for (raw_results, 0..) |*raw, i| {
            out[i] = try self.parseRaw(raw, normalized_prompt);
            filled += 1;
        }
        return .{
            .results = out,
            .mode = switch (raw_batch.mode) {
                .native => .native,
                .serial => .serial,
                .fallback => .fallback,
            },
            .native_batches = raw_batch.native_batches,
            .fallback_reason = raw_batch.fallback_reason,
        };
    }

    pub fn inputTokenCount(self: *VisionLoadedReader, options: ReadOptions) !usize {
        try validateVisionReadOptions(self.parser_kind, options);
        const normalized_prompt = normalizePromptForFamily(self.parser_kind, options.prompt);
        return self.core.inputTokenCount(.{
            .prompt = normalized_prompt,
            .max_tokens = options.max_tokens,
            .cache_dtype = options.cache_dtype,
            .source_fingerprint = options.source_fingerprint,
        });
    }
};

/// Native Moondream reader seam, backed by `moondream_reader.zig` (no ONNX
/// Runtime). See models/moondream/MOONDREAM.md.
///
/// 1. `probe` reports whether a model directory holds a `moondream1`
///    config, tokenizer, and safetensors checkpoint (no weights are loaded).
/// 2. `load` builds the `moondream` `LoadedReader` variant. Directories that
///    look like Moondream by name but lack native artifacts (for example the
///    removed ONNX exports) fail with `error.UnsupportedMoondreamArtifacts`,
///    which the HTTP read path reports as a 400 `INVALID_MODEL` response.
const native_moondream = struct {
    fn probe(allocator: std.mem.Allocator, model_path: []const u8) !bool {
        return moondream_reader_mod.probeModelDir(allocator, model_path);
    }

    fn load(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        session_manager: *backends.SessionManager,
        model_manager: *model_manager_mod.ModelManager,
        control: ?InferenceExecutionControl,
    ) !LoadedReader {
        if (control) |active| try active.check();
        if (!try probe(allocator, model_path)) return error.UnsupportedMoondreamArtifacts;
        const execution_io = session_manager.io;
        // Model execution borrows only the manager's runtime. Request and
        // debug I/O serve metadata access and cannot become model ownership.
        const io = if (control) |active| active.io orelse execution_io orelse std.Options.debug_io else execution_io orelse std.Options.debug_io;
        var artifacts = try @import("../registry/published_artifacts.zig").PublishedArtifacts.init(allocator, io, model_path, if (control) |active| if (active.model_selection) |selected| .{ .publication = selected.publication } else null else null);
        defer artifacts.deinit();
        const weights_path = (try artifacts.resolve(@import("../pipelines/moondream.zig").weights_file)) orelse return error.NoDenseWeightSource;
        defer allocator.free(weights_path);
        const file = try std.Io.Dir.openFileAbsolute(io, weights_path, .{});
        defer file.close(io);
        const weight_bytes = std.math.cast(usize, try file.length(io)) orelse return error.ResourceLimitExceeded;
        var lease = try model_manager.admitHostWeights(weight_bytes);
        errdefer lease.release();
        const owner = @import("../backends/admitted_allocator.zig").AdmittedAllocator.fromAllocator(allocator);
        var binding = if (owner) |o| if (lease.controller) |controller| try o.requireResidency(controller, .fromLease(lease)) else null else null;
        errdefer if (binding) |*held| held.deinit();
        var reader = try NativeMoondreamLoadedReader.loadFromDirWithControl(allocator, model_path, control, execution_io);
        reader.preparation_residency = binding;
        reader.weight_lease = lease;
        return .{ .moondream = reader };
    }
};

const NativeMoondreamLoadedReader = struct {
    allocator: std.mem.Allocator,
    core: moondream_reader_mod.LoadedMoondreamReader,
    weight_lease: ?@import("../runtime/tier/memory.zig").AdmissionLease = null,
    preparation_residency: ?@import("../backends/admitted_allocator.zig").AdmittedAllocator.ResidencyBinding = null,

    pub fn loadFromDirWithControl(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        control: ?InferenceExecutionControl,
        io: ?std.Io,
    ) !NativeMoondreamLoadedReader {
        return .{
            .allocator = allocator,
            .core = try moondream_reader_mod.LoadedMoondreamReader.loadFromDirWithControl(allocator, model_path, control, io),
        };
    }

    pub fn deinit(self: *NativeMoondreamLoadedReader) void {
        self.core.deinit();
        if (self.preparation_residency) |*binding| binding.deinit();
        if (self.weight_lease) |*lease| lease.release();
    }

    pub fn read(self: *NativeMoondreamLoadedReader, image_data: []const u8, options: ReadOptions) !Result {
        var raw = try self.core.readRaw(image_data, options);
        defer raw.deinit();
        var parsed = try parseOutput(self.allocator, .moondream, raw.text, options.prompt);
        parsed.completion = if (std.mem.eql(u8, raw.finish_reason, "length")) .length else .complete;
        parsed.completion_tokens = raw.tokens_used;
        return parsed;
    }

    pub fn readBatch(self: *NativeMoondreamLoadedReader, image_datas: []const []const u8, options: ReadOptions) ![]Result {
        return readBatchSerial(NativeMoondreamLoadedReader, self, image_datas, options);
    }

    pub fn inputTokenCount(self: *NativeMoondreamLoadedReader, options: ReadOptions) !usize {
        return self.core.inputTokenCount(options);
    }
};

/// Cheap immutable model-generation lease used while a request waits in the
/// cross-request broker. The broker leader builds one reader wrapper for the
/// executed batch; followers retain only this model-manager handle.
pub const ExecutionFence = struct {
    handle: model_manager_mod.ModelHandle,

    pub fn deinit(self: *ExecutionFence) void {
        self.handle.release();
        self.* = undefined;
    }

    pub fn backend(self: *const ExecutionFence) backends.BackendType {
        return self.handle.get().session.backend();
    }

    pub fn generationIdentity(self: *const ExecutionFence) usize {
        return @intFromPtr(self.handle.get());
    }

    pub fn manifest(self: *const ExecutionFence) *const manifest_mod.ModelManifest {
        return &self.handle.get().manifest;
    }
};

pub const LoadedReader = union(enum) {
    vision: VisionLoadedReader,
    moondream: NativeMoondreamLoadedReader,
    multistage: multistage_reader_mod.LoadedMultiStageReader,

    pub fn loadFromDir(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        session_manager: *backends.SessionManager,
        model_manager: *model_manager_mod.ModelManager,
    ) !LoadedReader {
        return loadFromDirWithControl(allocator, model_path, session_manager, model_manager, null);
    }

    pub fn loadFromDirWithControl(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        session_manager: *backends.SessionManager,
        model_manager: *model_manager_mod.ModelManager,
        control: ?InferenceExecutionControl,
    ) !LoadedReader {
        const io = if (control) |active| active.io orelse session_manager.io orelse std.Options.debug_io else session_manager.io orelse std.Options.debug_io;
        var publication_lease = try @import("../registry/publication_lease.zig").Lease.shared(allocator, io, model_path);
        defer publication_lease.deinit(io);
        if (control) |active| try active.verifyModelSelection(allocator, io, model_path);
        var result = try loadSelectedReader(allocator, model_path, session_manager, model_manager, control);
        errdefer result.deinit();
        if (control) |active| try active.verifyModelSelection(allocator, io, model_path);
        return result;
    }

    fn loadSelectedReader(
        allocator: std.mem.Allocator,
        model_path: []const u8,
        session_manager: *backends.SessionManager,
        model_manager: *model_manager_mod.ModelManager,
        control: ?InferenceExecutionControl,
    ) !LoadedReader {
        if (try multistage_metadata.isMultiStageModelDir(allocator, model_path)) {
            return .{ .multistage = try multistage_reader_mod.LoadedMultiStageReader.loadFromDirWithControl(
                allocator,
                model_path,
                session_manager,
                model_manager,
                control,
            ) };
        }

        const parser_kind = try detectParserKind(allocator, model_path);
        if (parser_kind == .moondream) {
            return native_moondream.load(allocator, model_path, session_manager, model_manager, control);
        }
        if (parser_kind == .pix2struct and !try vision_reader_mod.isSupportedModelDir(allocator, model_path)) {
            return error.NativePix2StructNotYetSupported;
        }

        return .{ .vision = try VisionLoadedReader.loadFromDirWithControl(
            allocator,
            model_path,
            session_manager,
            model_manager,
            control,
        ) };
    }

    /// A reusable model incarnation, when this reader borrows the shared cache.
    /// Split-component, multistage, and request-owned readers have no aggregate
    /// cache entry and must not advertise a persistent model instance.
    pub fn cachedModelHandle(self: *LoadedReader) ?*model_manager_mod.ModelHandle {
        return switch (self.*) {
            .vision => |*reader| if (reader.core.loaded_model_handle) |*handle| handle else null,
            else => null,
        };
    }

    /// Acquire the minimum lifetime fence needed for safe read microbatching.
    /// Split-component and multistage readers do not yet expose one immutable
    /// aggregate generation, so they bypass cross-request coalescing. The
    /// loaded session is the authority here: repeating path-name and sidecar
    /// probes on every request is both racy with publication and unnecessary.
    pub fn acquireExecutionFence(
        model_path: []const u8,
        model_manager: *model_manager_mod.ModelManager,
        control: InferenceExecutionControl,
    ) !?ExecutionFence {
        var handle = model_manager.acquireFromDirWithControl(model_path, control) catch |err| switch (err) {
            error.OutOfMemory, error.ModelArtifactsChanging, error.IncompleteManagedDownload, error.ModelInventoryChanged, error.Canceled, error.Cancelled, error.Timeout => return err,
            // The direct typed loader remains responsible for reporting model
            // layout and publication failures. Broker eligibility is optional.
            else => return null,
        };
        errdefer handle.release();
        if (session_factory.getFlorenceConfig(handle.get().session) == null) {
            handle.release();
            return null;
        }
        return .{ .handle = handle };
    }

    /// Build the single per-executed-batch wrapper while `fence` keeps its
    /// exact model generation alive. The returned reader does not own the
    /// fence and must be destroyed before it.
    pub fn loadFromExecutionFence(
        allocator: std.mem.Allocator,
        fence: *const ExecutionFence,
    ) !LoadedReader {
        const model = fence.handle.get();
        return .{ .vision = try VisionLoadedReader.loadFromBorrowedModel(
            allocator,
            model.model_dir,
            model,
        ) };
    }

    pub fn deinit(self: *LoadedReader) void {
        switch (self.*) {
            .vision => |*reader| reader.deinit(),
            .moondream => |*reader| reader.deinit(),
            .multistage => |*reader| reader.deinit(),
        }
    }

    pub fn read(self: *LoadedReader, image_data: []const u8, options: ReadOptions) !Result {
        try validateReadOptions(options);
        if (options.task == .detect and self.* != .multistage) return error.InvalidModelForReading;
        var result = try switch (self.*) {
            .vision => |*reader| reader.read(image_data, options),
            .moondream => |*reader| reader.read(image_data, options),
            .multistage => |*reader| reader.read(image_data, options),
        };
        errdefer result.deinit();
        try sanitizeResultUtf8(&result);
        result.detachPreparation();
        return result;
    }

    pub fn snapshotMetalGeneratedQuantStats(self: *LoadedReader, allocator: std.mem.Allocator) metal_generated_quant_stats.Stats {
        return switch (self.*) {
            .vision => |*reader| reader.core.snapshotMetalGeneratedQuantStats(allocator),
            .moondream, .multistage => .{},
        };
    }

    pub fn readBatch(self: *LoadedReader, image_datas: []const []const u8, options: ReadOptions) ![]Result {
        return (try self.readBatchReported(image_datas, options)).results;
    }

    pub fn readBatchReported(self: *LoadedReader, image_datas: []const []const u8, options: ReadOptions) !BatchResult {
        if (options.execution_control) |control| try control.check();
        try validateReadOptions(options);
        if (options.task == .detect and self.* != .multistage) return error.InvalidModelForReading;
        const allocator = self.resultAllocator();
        const batch = try switch (self.*) {
            .vision => |*reader| reader.readBatchReported(image_datas, options),
            .moondream => |*reader| BatchResult{ .results = try reader.readBatch(image_datas, options), .mode = .serial },
            .multistage => |*reader| BatchResult{ .results = try readBatchSerial(@TypeOf(reader.*), reader, image_datas, options), .mode = .serial },
        };
        errdefer {
            for (batch.results) |*result| result.deinit();
            allocator.free(batch.results);
        }
        for (batch.results) |*result| try sanitizeResultUtf8(result);
        if (options.execution_control) |control| try control.check();
        for (batch.results) |*result| result.detachPreparation();
        return batch;
    }

    /// Metadata belongs to the loaded reader's allocator. Session-backed work
    /// has its own admission lease and uses a reclaiming execution allocator.
    /// Moondream has no session lease, so its allocation owner remains active.
    pub const WorkspaceBatch = struct {
        batch: BatchResult,
        allocator: std.mem.Allocator,

        pub fn deinit(self: *@This()) void {
            for (self.batch.results) |*result| result.deinit();
            self.allocator.free(self.batch.results);
        }
    };

    pub fn readBatchInWorkspace(self: *LoadedReader, work: std.mem.Allocator, image_datas: []const []const u8, options: ReadOptions, preparation: ?*const @import("../backends/admitted_allocator.zig").AdmittedAllocator) !WorkspaceBatch {
        // A borrowed execution view must never be deinitialized as a model:
        // model/tokenizer/dictionary ownership remains with the original reader.
        var execution = self.*;
        switch (execution) {
            .vision => |*reader| {
                reader.allocator = work;
                reader.core.allocator = work;
                reader.core.preparation_owner = preparation;
            },
            .multistage => |*reader| {
                reader.allocator = work;
                reader.pipeline = reader.pipeline.executionView(work);
                reader.pipeline.preparation_owner = preparation;
            },
            .moondream => {},
        }
        return .{ .batch = try execution.readBatchReported(image_datas, options), .allocator = execution.resultAllocator() };
    }

    pub fn readBorrowedRasterBatchReported(
        self: *LoadedReader,
        rasters: []const antfly_image.BorrowedRasterAttachment,
        options: ReadOptions,
    ) !BatchResult {
        try validateReadOptions(options);
        if (options.task == .detect and self.* != .multistage) return error.InvalidModelForReading;
        const allocator = self.resultAllocator();
        const batch = try switch (self.*) {
            .vision => |*reader| reader.readBorrowedRasterBatchReported(rasters, options),
            .moondream, .multistage => return error.BorrowedRasterUnsupported,
        };
        errdefer {
            for (batch.results) |*result| result.deinit();
            allocator.free(batch.results);
        }
        if (batch.results.len != rasters.len) return error.InvalidReadResultCount;
        for (batch.results) |*result| {
            try sanitizeResultUtf8(result);
            result.detachPreparation();
        }
        return batch;
    }

    /// The same completion budget used by each reader when max_tokens is omitted.
    pub fn defaultMaxTokens(self: *LoadedReader) !?usize {
        return switch (self.*) {
            .vision => |*reader| blk: {
                const prefix: usize = if (reader.core.dec_config.forced_bos_token_id == null) 1 else 2;
                if (reader.core.dec_config.max_length <= prefix) return error.InvalidMaxTokens;
                break :blk reader.core.dec_config.max_length - prefix;
            },
            .moondream => moondream_reader_mod.default_max_tokens,
            .multistage => null,
        };
    }

    /// Resolve once and pass the same effective options to validation and execution.
    /// Explicit values remain unchanged so callers can reject values over policy.
    pub fn resolveMaxTokens(self: *LoadedReader, requested: ?usize, ceiling: ?usize) !?usize {
        if (requested) |value| return value;
        return resolveOutputTokens(requested, try self.defaultMaxTokens(), ceiling);
    }

    /// Return the exact per-item textual input length produced by this loaded
    /// reader. Multi-stage OCR has no text input; every generative reader uses
    /// the same prompt builder and tokenizer as execution.
    pub fn inputTokenCount(self: *LoadedReader, options: ReadOptions) !usize {
        try validateReadOptions(options);
        if (options.task == .detect and self.* != .multistage) return error.InvalidModelForReading;
        return switch (self.*) {
            .vision => |*reader| reader.inputTokenCount(options),
            .moondream => |*reader| reader.inputTokenCount(options),
            .multistage => 0,
        };
    }

    fn resultAllocator(self: *LoadedReader) std.mem.Allocator {
        return switch (self.*) {
            inline else => |*reader| reader.allocator,
        };
    }
};

/// Takes ownership of the batch, transferring it to the caller only after all
/// fallible publication work succeeds. Every error has the same cleanup owner.
fn finishReadBatch(allocator: std.mem.Allocator, results: []Result, control: ?InferenceExecutionControl) ![]Result {
    errdefer {
        for (results) |*result| result.deinit();
        allocator.free(results);
    }
    for (results) |*result| try sanitizeResultUtf8(result);
    if (control) |active| try active.check();
    return results;
}

test "batch publication owns cleanup on cancellation and timeout" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    for ([_]InferenceExecutionControl{
        .{ .check_fn = Cancel.check },
        .{ .deadline_ns = 0 },
    }, [_]anyerror{ error.Cancelled, error.Timeout }) |control, expected| {
        const results = try std.testing.allocator.alloc(Result, 2);
        for (results) |*result| result.* = .{
            .text = try std.testing.allocator.dupe(u8, "finished"),
            .allocator = std.testing.allocator,
        };
        try std.testing.expectError(expected, finishReadBatch(std.testing.allocator, results, control));
    }
}

test "batch publication transfers successful results to caller" {
    const results = try std.testing.allocator.alloc(Result, 1);
    results[0] = .{ .text = try std.testing.allocator.dupe(u8, "finished"), .allocator = std.testing.allocator };
    const published = try finishReadBatch(std.testing.allocator, results, .{});
    defer std.testing.allocator.free(published);
    defer published[0].deinit();
    try std.testing.expectEqualStrings("finished", published[0].text);
}

fn readBatchSerial(comptime ReaderType: type, reader: *ReaderType, image_datas: []const []const u8, options: ReadOptions) ![]Result {
    const allocator = reader.allocator;
    const out = try allocator.alloc(Result, image_datas.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*result| result.deinit();
        allocator.free(out);
    }

    for (image_datas, 0..) |image_data, i| {
        out[i] = try reader.read(image_data, options);
        filled += 1;
    }
    return out;
}

test "vision option normalization preserves cancellation for single and batch reads" {
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    for ([_]InferenceExecutionControl{
        .{ .deadline_ns = 0 },
        .{ .check_fn = Cancel.check },
    }, [_]anyerror{ error.Timeout, error.Cancelled }) |control, expected| {
        // Expired requests must stop before consulting the loaded sessions or
        // tokenizer. This also covers the wrapper, not just the raw pipeline.
        var reader = VisionLoadedReader{
            .allocator = std.testing.allocator,
            .parser_kind = .florence,
            .core = undefined,
        };
        const options = ReadOptions{ .prompt = "", .execution_control = control };
        try std.testing.expectError(expected, reader.read("unused", options));
        try std.testing.expectError(expected, reader.readBatch(&.{ "unused", "unused" }, options));
    }
}

fn validateReadOptions(options: ReadOptions) !void {
    if (options.max_tokens) |max_tokens| {
        if (max_tokens == 0) return error.InvalidMaxTokens;
    }
}

fn validateVisionReadOptions(parser_kind: ParserKind, options: ReadOptions) !void {
    if (parser_kind != .florence) return;
    if (options.cache_dtype) |cache_dtype| {
        if (!std.mem.eql(u8, cache_dtype, "f32")) return error.UnsupportedCacheDtype;
    }
}

pub const ReaderKind = enum { multistage, moondream, encoder_decoder, native_vision };
pub const UnsupportedReason = enum { no_reader_artifacts, invalid_metadata, unsupported_moondream_artifacts };
pub const ReaderSupport = union(enum) {
    supported: ReaderKind,
    unsupported: UnsupportedReason,

    pub fn isLoadable(self: ReaderSupport, manifest: manifest_mod.ModelManifest) bool {
        return self == .supported and (self.supported == .multistage or model_manager_mod.isManifestPotentiallyLoadableInCurrentBuild(manifest));
    }

    pub fn isSupported(self: ReaderSupport) bool {
        return self == .supported;
    }
};

pub fn isSupportedModelDir(allocator: std.mem.Allocator, model_path: []const u8) !bool {
    var man = try manifest_mod.loadListingFromDir(allocator, model_path);
    defer man.deinit();
    return (try probeManifest(allocator, model_path, man)).isSupported();
}

/// Fallible capability probe; no weights or GGUF tokenizer tables are loaded.
/// Unsupported artifacts are a normal result. Operational failures remain errors.
pub fn probeManifest(
    allocator: std.mem.Allocator,
    model_path: []const u8,
    man: manifest_mod.ModelManifest,
) !ReaderSupport {
    const multistage = multistage_metadata.probeModelDir(allocator, model_path) catch |err| switch (err) {
        error.InvalidMetadata, error.InvalidModelArtifactKind, error.ModelArtifactOutsideRoot, error.InvalidModelArtifactPath, error.FileTooLarge, error.IsDir, error.SymLinkLoop, error.ChecksumMismatch => return .{ .unsupported = .invalid_metadata },
        error.FileNotFound, error.NotDir => false,
        else => return err,
    };
    if (multistage) return .{ .supported = .multistage };
    const parser_kind = try detectParserKind(allocator, model_path);
    if (parser_kind == .moondream) {
        return if (try native_moondream.probe(allocator, model_path))
            .{ .supported = .moondream }
        else
            .{ .unsupported = .unsupported_moondream_artifacts };
    }
    if (try enc_dec_mod.hasEncoderDecoderPaths(allocator, model_path, man))
        return .{ .supported = .encoder_decoder };
    if (vision_reader_mod.isSupportedManifest(man)) return .{ .supported = .native_vision };
    return .{ .unsupported = .no_reader_artifacts };
}

fn detectParserKind(allocator: std.mem.Allocator, model_path: []const u8) !ParserKind {
    _ = allocator;
    inline for (.{ "donut", "florence", "moondream", "pix2struct" }) |name| {
        if (@import("../util/ascii_compat.zig").indexOfIgnoreCase(model_path, name) != null) return @field(ParserKind, name);
    }
    return .default;
}

fn parseOutput(allocator: std.mem.Allocator, parser_kind: ParserKind, text: []const u8, prompt: ?[]const u8) !Result {
    // Generation cut off at max_tokens can end mid-multibyte character, leaving
    // invalid UTF-8. std.json serializes such slices as arrays of byte integers
    // instead of strings, breaking API clients — drop invalid sequences first.
    const sanitized = try sanitizeUtf8Alloc(allocator, text);
    defer if (sanitized) |s| allocator.free(s);
    const clean_text = sanitized orelse text;

    return switch (parser_kind) {
        .default => .{
            .text = try allocator.dupe(u8, std.mem.trim(u8, clean_text, " \t\r\n")),
            .allocator = allocator,
        },
        .florence => .{
            .text = try parseFlorenceText(allocator, clean_text),
            .allocator = allocator,
        },
        .donut => try parseDonutResult(allocator, clean_text, prompt),
        .moondream => try parseMoondreamResult(allocator, clean_text),
        .pix2struct => .{
            .text = try allocator.dupe(u8, std.mem.trim(u8, clean_text, " \t\r\n")),
            .allocator = allocator,
        },
    };
}

/// Returns a copy of `text` with invalid UTF-8 byte sequences removed, or null
/// when `text` is already valid (no allocation needed).
fn sanitizeUtf8Alloc(allocator: std.mem.Allocator, text: []const u8) !?[]u8 {
    if (std.unicode.utf8ValidateSlice(text)) return null;
    var out = try std.ArrayListUnmanaged(u8).initCapacity(allocator, text.len);
    errdefer out.deinit(allocator);
    var i: usize = 0;
    while (i < text.len) {
        const seq_len = std.unicode.utf8ByteSequenceLength(text[i]) catch {
            i += 1; // invalid lead byte
            continue;
        };
        if (i + seq_len > text.len) break; // sequence truncated at end of text
        if (std.unicode.utf8ValidateSlice(text[i .. i + seq_len])) {
            out.appendSliceAssumeCapacity(text[i .. i + seq_len]);
            i += seq_len;
        } else {
            i += 1; // invalid continuation byte; resync on next byte
        }
    }
    return try out.toOwnedSlice(allocator);
}

fn sanitizeOwnedUtf8(allocator: std.mem.Allocator, value: *[]const u8) !void {
    const replacement = sanitizeUtf8Alloc(allocator, value.*) catch |err| {
        const owner = @import("../backends/admitted_allocator.zig").AdmittedAllocator.fromAllocator(allocator);
        return if (err == error.OutOfMemory and owner != null) owner.?.admission_error orelse err else err;
    };
    if (replacement) |sanitized| {
        allocator.free(value.*);
        value.* = sanitized;
    }
}

fn sanitizeResultUtf8(result: *Result) !void {
    try sanitizeOwnedUtf8(result.allocator, &result.text);
    for (result.fields) |*field| {
        try sanitizeOwnedUtf8(result.allocator, &field.name);
        try sanitizeOwnedUtf8(result.allocator, &field.value);
    }
    for (result.regions) |*region| {
        try sanitizeOwnedUtf8(result.allocator, &region.text);
        if (region.label) |label| {
            var sanitized_label = label;
            try sanitizeOwnedUtf8(result.allocator, &sanitized_label);
            region.label = sanitized_label;
        }
    }
}

pub fn normalizePromptForFamily(parser_kind: ParserKind, prompt: ?[]const u8) ?[]const u8 {
    return switch (parser_kind) {
        .pix2struct => if (prompt) |p| pix2struct_mod.docVqaPrompt(p) else null,
        else => prompt,
    };
}

fn parseMoondreamResult(allocator: std.mem.Allocator, text: []const u8) !Result {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    const json_text = extractMoondreamJson(trimmed) orelse {
        return .{
            .text = try allocator.dupe(u8, trimmed),
            .allocator = allocator,
        };
    };

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    const parsed = std.json.parseFromSlice(std.json.Value, arena.allocator(), json_text, .{}) catch {
        return .{
            .text = try allocator.dupe(u8, trimmed),
            .allocator = allocator,
        };
    };
    defer parsed.deinit();

    if (parsed.value != .object) {
        return .{
            .text = try allocator.dupe(u8, trimmed),
            .allocator = allocator,
        };
    }

    const description = jsonObjectGetString(parsed.value.object, "description");
    const structured = try StructuredValue.cloneFromJsonValue(allocator, parsed.value);
    var fields = std.ArrayListUnmanaged(Field).empty;
    errdefer {
        var structured_copy = structured;
        structured_copy.deinit(allocator);
        for (fields.items) |*field| field.deinit(allocator);
        fields.deinit(allocator);
    }

    try appendMoondreamField(allocator, &fields, parsed.value.object, "mood");
    try appendMoondreamField(allocator, &fields, parsed.value.object, "possible_source");
    try appendMoondreamField(allocator, &fields, parsed.value.object, "temporal_flow");
    if (jsonObjectGetStringArrayJoined(allocator, parsed.value.object, "tags")) |tags| {
        errdefer allocator.free(tags);
        try fields.append(allocator, .{
            .name = try allocator.dupe(u8, "tags"),
            .value = tags,
        });
    }

    return .{
        .text = if (description) |value|
            try allocator.dupe(u8, value)
        else
            try allocator.dupe(u8, trimmed),
        .fields = try fields.toOwnedSlice(allocator),
        .structured = structured,
        .allocator = allocator,
    };
}

fn appendMoondreamField(
    allocator: std.mem.Allocator,
    fields: *std.ArrayListUnmanaged(Field),
    obj: anytype,
    key: []const u8,
) !void {
    const value = jsonObjectGetString(obj, key) orelse return;
    try fields.append(allocator, .{
        .name = try allocator.dupe(u8, key),
        .value = try allocator.dupe(u8, value),
    });
}

fn jsonObjectGetString(obj: anytype, key: []const u8) ?[]const u8 {
    const value = obj.get(key) orelse return null;
    return switch (value) {
        .string => |s| if (std.mem.trim(u8, s, " \t\r\n").len > 0) s else null,
        else => null,
    };
}

fn jsonObjectGetStringArrayJoined(
    allocator: std.mem.Allocator,
    obj: anytype,
    key: []const u8,
) ?[]u8 {
    const value = obj.get(key) orelse return null;
    if (value != .array) return null;

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    var count: usize = 0;
    for (value.array.items) |item| {
        if (item != .string) continue;
        const s = std.mem.trim(u8, item.string, " \t\r\n");
        if (s.len == 0) continue;
        if (count > 0) out.appendSlice(allocator, ",") catch return null;
        out.appendSlice(allocator, s) catch return null;
        count += 1;
    }
    if (count == 0) {
        out.deinit(allocator);
        return null;
    }
    return out.toOwnedSlice(allocator) catch null;
}

fn extractMoondreamJson(text: []const u8) ?[]const u8 {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    if (trimmed.len == 0) return null;

    if (extractJsonFromCodeBlock(trimmed)) |json_block| return json_block;
    if (trimmed[0] == '{') return extractBalancedJson(trimmed);

    var start: usize = 0;
    while (start < trimmed.len) {
        const open_rel = std.mem.indexOfScalarPos(u8, trimmed, start, '{') orelse break;
        if (extractBalancedJson(trimmed[open_rel..])) |json_text| return json_text;
        start = open_rel + 1;
    }

    return null;
}

fn extractJsonFromCodeBlock(text: []const u8) ?[]const u8 {
    const open = std.mem.indexOf(u8, text, "```") orelse return null;
    const rest = text[open + 3 ..];
    const close_rel = std.mem.indexOf(u8, rest, "```") orelse return null;
    var block = std.mem.trim(u8, rest[0..close_rel], " \t\r\n");
    if (std.mem.startsWith(u8, block, "json")) {
        block = std.mem.trim(u8, block[4..], " \t\r\n");
    }
    if (block.len == 0 or block[0] != '{') return null;
    return extractBalancedJson(block);
}

fn extractBalancedJson(text: []const u8) ?[]const u8 {
    if (text.len == 0 or text[0] != '{') return null;

    var depth: usize = 0;
    var in_string = false;
    var escaped = false;

    for (text, 0..) |ch, i| {
        if (escaped) {
            escaped = false;
            continue;
        }

        if (ch == '\\' and in_string) {
            escaped = true;
            continue;
        }

        if (ch == '"') {
            in_string = !in_string;
            continue;
        }

        if (in_string) continue;

        switch (ch) {
            '{' => depth += 1,
            '}' => {
                if (depth == 0) return null;
                depth -= 1;
                if (depth == 0) return text[0 .. i + 1];
            },
            else => {},
        }
    }

    return null;
}

fn parseFlorenceText(allocator: std.mem.Allocator, text: []const u8) ![]const u8 {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    if (trimmed.len == 0) return allocator.dupe(u8, trimmed);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(allocator);

    for (trimmed, 0..) |ch, i| {
        try out.append(allocator, ch);
        if (i + 1 >= trimmed.len) continue;
        const next = trimmed[i + 1];
        if (std.ascii.isLower(ch) and std.ascii.isUpper(next) and lowerRunLenEndingAt(trimmed, i) >= 5) {
            try out.append(allocator, '\n');
        } else if ((ch == '.' or ch == '!' or ch == '?') and std.ascii.isUpper(next)) {
            try out.append(allocator, '\n');
        }
    }

    return allocator.dupe(u8, out.items);
}

fn lowerRunLenEndingAt(text: []const u8, end: usize) usize {
    var len: usize = 0;
    var idx = end + 1;
    while (idx > 0) {
        idx -= 1;
        if (!std.ascii.isLower(text[idx])) break;
        len += 1;
    }
    return len;
}

fn parseDonutResult(allocator: std.mem.Allocator, text: []const u8, prompt: ?[]const u8) !Result {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    const prompt_text = prompt orelse "";

    const result_text = if (std.mem.indexOf(u8, prompt_text, "<s_docvqa>") != null)
        try donut_mod.parseDocVqaAnswer(allocator, trimmed)
    else
        try allocator.dupe(u8, trimmed);

    const fields = try donutParseFields(allocator, trimmed);
    const structured = try reader_types.structuredFromFields(allocator, fields);

    return .{
        .text = result_text,
        .fields = fields,
        .structured = structured,
        .allocator = allocator,
    };
}

fn donutParseFields(allocator: std.mem.Allocator, text: []const u8) ![]Field {
    var fields = std.ArrayListUnmanaged(Field).empty;
    errdefer {
        for (fields.items) |*field| field.deinit(allocator);
        fields.deinit(allocator);
    }

    try donutParseFieldsWithPrefix(allocator, &fields, text, "");
    return try fields.toOwnedSlice(allocator);
}

fn donutParseFieldsWithPrefix(
    allocator: std.mem.Allocator,
    fields: *std.ArrayListUnmanaged(Field),
    text: []const u8,
    prefix: []const u8,
) !void {
    var pos: usize = 0;
    while (pos < text.len) {
        const open_rel = std.mem.indexOf(u8, text[pos..], "<s_") orelse break;
        const open_idx = pos + open_rel;
        const name_start = open_idx + 3;
        const name_end_rel = std.mem.indexOfScalar(u8, text[name_start..], '>') orelse break;
        const name_end = name_start + name_end_rel;
        const name = text[name_start..name_end];
        pos = name_end + 1;

        if (!isDonutFieldName(name)) continue;

        const close_tag = try std.fmt.allocPrint(allocator, "</s_{s}>", .{name});
        defer allocator.free(close_tag);
        const close_rel = std.mem.indexOf(u8, text[pos..], close_tag) orelse continue;
        const value = std.mem.trim(u8, text[pos .. pos + close_rel], " \t\r\n");
        const full_name = if (prefix.len == 0)
            try allocator.dupe(u8, name)
        else
            try std.fmt.allocPrint(allocator, "{s}.{s}", .{ prefix, name });
        errdefer allocator.free(full_name);

        if (std.mem.indexOf(u8, value, "<s_") != null) {
            try donutParseFieldsWithPrefix(allocator, fields, value, full_name);
            allocator.free(full_name);
        } else {
            try fields.append(allocator, .{
                .name = full_name,
                .value = try allocator.dupe(u8, value),
            });
        }

        pos += close_rel + close_tag.len;
    }
}

fn isDonutFieldName(name: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |ch| {
        if ((ch >= 'a' and ch <= 'z') or
            (ch >= 'A' and ch <= 'Z') or
            (ch >= '0' and ch <= '9') or
            ch == '_')
        {
            continue;
        }
        return false;
    }
    return true;
}

test "donut parser flattens nested fields" {
    const allocator = std.testing.allocator;
    const input = "<s_menu><s_nm>Coffee</s_nm><s_price>$3.50</s_price></s_menu>";
    const fields = try donutParseFields(allocator, input);
    defer {
        for (fields) |*field| field.deinit(allocator);
        allocator.free(fields);
    }

    try std.testing.expectEqual(@as(usize, 2), fields.len);
    try std.testing.expectEqualStrings("menu.nm", fields[0].name);
    try std.testing.expectEqualStrings("Coffee", fields[0].value);
    try std.testing.expectEqualStrings("menu.price", fields[1].name);
    try std.testing.expectEqualStrings("$3.50", fields[1].value);
}

test "detectParserKind recognizes pix2struct models" {
    const allocator = std.testing.allocator;
    try std.testing.expectEqual(ParserKind.pix2struct, try detectParserKind(allocator, "/tmp/models/readers/google/pix2struct-docvqa-base"));
}

test "pix2struct prompt normalization preserves natural language" {
    try std.testing.expectEqualStrings(
        "What type of document is this?",
        normalizePromptForFamily(.pix2struct, "What type of document is this?").?,
    );
}

test "pix2struct output trims plain text answers" {
    const allocator = std.testing.allocator;
    var result = try parseOutput(allocator, .pix2struct, "  invoice  \n", "What type of document is this?");
    defer result.deinit();

    try std.testing.expectEqualStrings("invoice", result.text);
}

test "donut result preserves structured object" {
    const allocator = std.testing.allocator;
    var result = try parseDonutResult(allocator, "<s_menu><s_nm>Coffee</s_nm><s_price>$3.50</s_price></s_menu>", null);
    defer result.deinit();

    try std.testing.expect(result.structured != null);
    try std.testing.expect(result.structured.? == .object);
    try std.testing.expectEqual(@as(usize, 1), result.structured.?.object.len);
}

test "florence parser inserts likely line breaks" {
    const allocator = std.testing.allocator;
    const parsed = try parseFlorenceText(allocator, "headingThis is next.LineTwo");
    defer allocator.free(parsed);

    try std.testing.expectEqualStrings("heading\nThis is next.\nLineTwo", parsed);
}

test "sanitizeUtf8Alloc passes valid text through without allocating" {
    const allocator = std.testing.allocator;
    try std.testing.expectEqual(@as(?[]u8, null), try sanitizeUtf8Alloc(allocator, "hello 世界"));
}

test "sanitizeUtf8Alloc drops sequence truncated at end of text" {
    const allocator = std.testing.allocator;
    // "世" is E4 B8 96; cut after two bytes to simulate a max_tokens cutoff.
    const sanitized = (try sanitizeUtf8Alloc(allocator, "abc\xE4\xB8")).?;
    defer allocator.free(sanitized);
    try std.testing.expectEqualStrings("abc", sanitized);
}

test "sanitizeUtf8Alloc drops interior invalid bytes and resyncs" {
    const allocator = std.testing.allocator;
    const sanitized = (try sanitizeUtf8Alloc(allocator, "a\xFFb\xE4\xB8\x96c")).?;
    defer allocator.free(sanitized);
    try std.testing.expectEqualStrings("ab世c", sanitized);
}

test "parseOutput sanitizes truncated utf8 for florence" {
    const allocator = std.testing.allocator;
    var result = try parseOutput(allocator, .florence, "5月普\xE8\xA7", null);
    defer result.deinit();
    try std.testing.expectEqualStrings("5月普", result.text);
    try std.testing.expect(std.unicode.utf8ValidateSlice(result.text));
}

test "LoadedReader options reject zero tokens and Florence cache dtypes" {
    try std.testing.expectError(error.InvalidMaxTokens, validateReadOptions(.{ .max_tokens = 0 }));
    try validateVisionReadOptions(.florence, .{});
    try validateVisionReadOptions(.florence, .{ .cache_dtype = "f32" });
    try std.testing.expectError(error.UnsupportedCacheDtype, validateVisionReadOptions(.florence, .{ .cache_dtype = "f16" }));
    try std.testing.expectError(error.UnsupportedCacheDtype, validateVisionReadOptions(.florence, .{ .cache_dtype = "F32" }));
    try validateVisionReadOptions(.default, .{ .cache_dtype = "f16" });
}

test "vision reader validates max tokens against the model limit" {
    try std.testing.expectEqual(@as(usize, 512), try vision_reader_mod.resolveMaxLength(512, null, 1));
    try std.testing.expectEqual(@as(usize, 3), try vision_reader_mod.resolveMaxLength(512, 2, 1));
    try std.testing.expectEqual(@as(usize, 4), try vision_reader_mod.resolveMaxLength(512, 2, 2));
    try std.testing.expectEqual(@as(usize, 512), try vision_reader_mod.resolveMaxLength(512, 511, 1));
    try std.testing.expectEqual(@as(usize, 512), try vision_reader_mod.resolveMaxLength(512, 510, 2));
    try std.testing.expectError(error.InvalidMaxTokens, vision_reader_mod.resolveMaxLength(512, 0, 1));
    try std.testing.expectError(error.InvalidMaxTokens, vision_reader_mod.resolveMaxLength(512, 512, 1));
    try std.testing.expectError(error.InvalidMaxTokens, vision_reader_mod.resolveMaxLength(512, 511, 2));
    try std.testing.expectError(error.InvalidMaxTokens, vision_reader_mod.resolveMaxLength(512, std.math.maxInt(usize), 1));
}

test "sanitizeResultUtf8 covers text fields and regions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    const fields = try allocator.alloc(Field, 1);
    fields[0] = .{
        .name = try allocator.dupe(u8, "na\xFFme"),
        .value = try allocator.dupe(u8, "va\xFFlue"),
    };
    const regions = try allocator.alloc(Region, 1);
    regions[0] = .{
        .text = try allocator.dupe(u8, "re\xFFgion"),
        .bbox = .{ 0, 0, 1, 1 },
        .label = try allocator.dupe(u8, "la\xFFbel"),
    };
    var result = Result{
        .text = try allocator.dupe(u8, "te\xFFxt"),
        .fields = fields,
        .regions = regions,
        .allocator = allocator,
    };

    try sanitizeResultUtf8(&result);
    try std.testing.expectEqualStrings("text", result.text);
    try std.testing.expectEqualStrings("name", result.fields[0].name);
    try std.testing.expectEqualStrings("value", result.fields[0].value);
    try std.testing.expectEqualStrings("region", result.regions[0].text);
    try std.testing.expectEqualStrings("label", result.regions[0].label.?);
}

test "moondream prompt uses default instruction" {
    const allocator = std.testing.allocator;
    const prompt = try moondream_mod.buildSingleImagePrompt(allocator, null);
    defer allocator.free(prompt);

    try std.testing.expect(std.mem.indexOf(u8, prompt, "Describe this image.") != null);
    try std.testing.expect(std.mem.indexOf(u8, prompt, "\"description\"") != null);
}

test "moondream parser extracts description and fields from json" {
    const allocator = std.testing.allocator;
    var result = try parseMoondreamResult(allocator,
        \\```json
        \\{"description":"A receipt on a table","mood":"neutral","possible_source":"photo","tags":["receipt","table"]}
        \\```
    );
    defer result.deinit();

    try std.testing.expectEqualStrings("A receipt on a table", result.text);
    try std.testing.expectEqual(@as(usize, 3), result.fields.len);
    try std.testing.expectEqualStrings("mood", result.fields[0].name);
    try std.testing.expectEqualStrings("neutral", result.fields[0].value);
    try std.testing.expectEqualStrings("possible_source", result.fields[1].name);
    try std.testing.expectEqualStrings("photo", result.fields[1].value);
    try std.testing.expectEqualStrings("tags", result.fields[2].name);
    try std.testing.expectEqualStrings("receipt,table", result.fields[2].value);
    try std.testing.expect(result.structured != null);
    try std.testing.expect(result.structured.? == .object);
}

test "reader capability probe distinguishes unsupported metadata and preserves allocation failures" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(model_dir);
    const man = manifest_mod.ModelManifest{ .allocator = allocator };
    try std.testing.expect(!(try probeManifest(allocator, model_dir, man)).isSupported());
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "antfly_metadata.json", .data = "[]" });
    try std.testing.expectEqual(UnsupportedReason.invalid_metadata, (try probeManifest(allocator, model_dir, man)).unsupported);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "antfly_metadata.json", .data = "{}" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "encoder_model.onnx", .data = "encoder" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "decoder_model.onnx", .data = "decoder" });
    const Check = struct {
        fn run(a: std.mem.Allocator, path: []const u8) !void {
            const manifest = manifest_mod.ModelManifest{ .allocator = a };
            const support = try probeManifest(a, path, manifest);
            try std.testing.expect(support.isSupported());
            try std.testing.expectEqual(ReaderKind.encoder_decoder, support.supported);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{model_dir});
}

test "Moondream readers route natively only with native checkpoint artifacts" {
    const allocator = std.testing.allocator;
    const man = manifest_mod.ModelManifest{ .allocator = allocator };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(parent);
    const model_dir = try std.fs.path.join(allocator, &.{ parent, "moondream2" });
    defer allocator.free(model_dir);
    // Missing or ONNX-only Moondream directories stay unsupported and fail
    // closed without loading anything.
    const support = try probeManifest(allocator, model_dir, man);
    try std.testing.expectEqual(UnsupportedReason.unsupported_moondream_artifacts, support.unsupported);
    if (comptime @import("build_options").enable_native) {
        // Absence is an unsupported capability, but allocation/operational
        // failures at the same publication boundary must remain errors.
        var fail0 = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, moondream_reader_mod.probeModelDir(fail0.allocator(), model_dir));
        try std.testing.expect(fail0.has_induced_failure);
    }
    const non_directory = try std.fs.path.join(allocator, &.{ parent, "moondream-file" });
    defer allocator.free(non_directory);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "moondream-file", .data = "not a model directory" });
    try std.testing.expectEqual(UnsupportedReason.unsupported_moondream_artifacts, (try probeManifest(allocator, non_directory, man)).unsupported);
    var session_manager = backends.SessionManager.init(allocator);
    try std.testing.expectError(
        error.UnsupportedMoondreamArtifacts,
        LoadedReader.loadFromDirWithControl(allocator, model_dir, &session_manager, undefined, null),
    );

    // The missing model's REAL parent exists for the publication lease;
    // only native checkpoint presence changes across the original route checks.
    try tmp.dir.createDirPath(std.testing.io, "moondream2");
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "moondream2/config.json", .data = "{\"model_type\":\"moondream1\"}" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "moondream2/decoder_model_merged.onnx", .data = "onnx" });
    try std.testing.expectEqual(UnsupportedReason.unsupported_moondream_artifacts, (try probeManifest(allocator, model_dir, man)).unsupported);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "moondream2/tokenizer.json", .data = "{}" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "moondream2/model.safetensors", .data = "" });
    try std.testing.expectEqual(ReaderKind.moondream, (try probeManifest(allocator, model_dir, man)).supported);
}

test "reader effective output options bound omitted defaults and preserve explicit values" {
    var reader: LoadedReader = .{ .moondream = undefined };
    try std.testing.expectEqual(@as(?usize, 64), try reader.resolveMaxTokens(null, 64));
    try std.testing.expectEqual(@as(?usize, 256), try reader.resolveMaxTokens(null, null));
    try std.testing.expectEqual(@as(?usize, 65), try reader.resolveMaxTokens(65, 64));
}

test "OCR reader families retain decoder budgets and manual overrides" {
    // No inference sessions are needed to resolve immutable decoder metadata.
    for ([_]ParserKind{ .default, .donut, .florence, .pix2struct }) |kind| {
        var reader: LoadedReader = .{ .vision = .{ .allocator = std.testing.allocator, .parser_kind = kind, .core = undefined } };
        reader.vision.core.dec_config = .{ .max_length = 2048 };
        try std.testing.expectEqual(@as(?usize, 2047), try reader.resolveMaxTokens(null, null));
        try std.testing.expectEqual(@as(?usize, 1024), try reader.resolveMaxTokens(null, 1024));
        reader.vision.core.dec_config.forced_bos_token_id = 0;
        try std.testing.expectEqual(@as(?usize, 2046), try reader.resolveMaxTokens(null, null));
        try std.testing.expectEqual(@as(?usize, 4096), try reader.resolveMaxTokens(4096, 1024));
        reader.vision.core.dec_config.max_length = 2;
        try std.testing.expectError(error.InvalidMaxTokens, reader.resolveMaxTokens(null, null));
    }
    var multistage: LoadedReader = .{ .multistage = undefined };
    try std.testing.expectEqual(@as(?usize, null), try multistage.resolveMaxTokens(null, 4096));
    try std.testing.expectEqual(@as(?usize, 128), try multistage.resolveMaxTokens(128, 64));
}

test "reader execution workspace leaves metadata ownership and session teardown with loader" {
    const a = std.testing.allocator;
    const Fake = struct {
        closes: usize = 0,
        calls: usize = 0,
        fn run(raw: *anyopaque, _: []const backends.Tensor, alloc: std.mem.Allocator) ![]backends.Tensor {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return alloc.alloc(backends.Tensor, 0);
        }
        fn controlled(raw: *anyopaque, inputs: []const backends.Tensor, alloc: std.mem.Allocator, control: InferenceExecutionControl) ![]backends.Tensor {
            try control.check();
            return run(raw, inputs, alloc);
        }
        fn info(_: *anyopaque) []const backends.TensorInfo {
            return &.{};
        }
        fn backend(_: *anyopaque) backends.BackendType {
            return .native;
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closes += 1;
        }
    };
    var fake = Fake{};
    var metadata = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    var reader = LoadedReader{ .multistage = .{
        .allocator = metadata.allocator(),
        .pipeline = .{
            .allocator = metadata.allocator(),
            .detector = .{ .ptr = &fake, .vtable = &.{ .run = Fake.run, .runWithControl = Fake.controlled, .inputInfo = Fake.info, .outputInfo = Fake.info, .backend = Fake.backend, .close = Fake.close } },
            .detection_preprocess = .{ .width = 2, .height = 2 },
            .post_processor = .{ .db = .{ .threshold = 0.3, .box_threshold = 0.5, .unclip_ratio = 1.5, .min_box_area = 1, .max_candidates = 10 } },
        },
    } };
    // An unavailable optional stage must never run for a detection pass.
    reader.multistage.pipeline.layout = reader.multistage.pipeline.detector;
    var detection = try reader.readBatchInWorkspace(a, &.{ @import("antfly_documents").fixtures.get("one-pixel.png"), @import("antfly_documents").fixtures.get("one-pixel.png") }, .{ .task = .detect }, null);
    defer detection.deinit();
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
    try std.testing.expect(reader.multistage.pipeline.layout != null);
    reader.multistage.pipeline.layout = null;
    fake.calls = 0;
    var batch = try reader.readBatchInWorkspace(a, &.{@import("antfly_documents").fixtures.get("one-pixel.png")}, .{}, null);
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expectEqual(@as(usize, 0), fake.closes);
    try std.testing.expectEqual(@as(usize, 1), batch.batch.results.len);
    try std.testing.expectEqualStrings("", batch.batch.results[0].text);
    reader.deinit();
    try std.testing.expectEqual(@as(usize, 1), fake.closes);
    // Compact results have independent lifetime after loader teardown.
    batch.deinit();
}

test "reader Moondream mapped weights are admitted before checkpoint construction" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"moondream1\"}" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "tokenizer.json", .data = "{}" });
    const weights = try a.alloc(u8, 4096);
    defer a.free(weights);
    @memset(weights, 0);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = weights });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var manager = model_manager_mod.ModelManager.init(a, backends.SessionManager.init(a));
    defer manager.deinit();
    var initial = try manager.admitHostPreflight(1);
    initial.release();
    manager.resource_domain.?.admission_limits = .{ .host_limit_bytes = 1024, .scratch_limit_bytes = 1024 };
    // Invalid checkpoint bytes must never be parsed: the mapping itself cannot
    // fit, even though these metadata allocations use an unrestricted test heap.
    try std.testing.expectError(error.ResourceLimitExceeded, native_moondream.load(a, path, &manager.session_manager, &manager, .{ .io = std.testing.io }));
    try std.testing.expectEqual(@as(usize, 0), manager.resource_domain.?.admission.snapshot().hostTotalBytes());
}

test "reader sanitation preserves admitted result policy failure" {
    const memory = @import("../runtime/tier/memory.zig");
    var controller = memory.AdmissionController{};
    var owner = @import("../backends/admitted_allocator.zig").AdmittedAllocator{ .backing = std.testing.allocator, .session = .{ .ptr = undefined, .vtable = undefined, .run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 1600, .scratch_limit_bytes = 1600 }, .static_workspace_bytes = 1, .check_live_memory = false } } };
    defer owner.deinit();
    const a = owner.allocator();
    const text = try a.alloc(u8, 1024);
    @memset(text, 0xff);
    var result = Result{ .text = text, .allocator = a };
    defer result.deinit();
    try std.testing.expectError(error.ResourceLimitExceeded, sanitizeResultUtf8(&result));
    try std.testing.expect(result.text.ptr == text.ptr);
}

fn checkVisionOwnedParsing(a: std.mem.Allocator) !void {
    const Preparation = @import("../pipelines/preprocessing_memory.zig");
    var controller = @import("../runtime/tier/memory.zig").AdmissionController{};
    defer std.debug.assert(controller.snapshot().hostTotalBytes() == 0);
    const session = backends.Session{ .ptr = undefined, .vtable = undefined, .run_admission = .{ .controller = &controller, .backend_class = .cpu, .limits = .{ .host_limit_bytes = 64 * 1024, .scratch_limit_bytes = 64 * 1024 }, .static_workspace_bytes = 1, .check_live_memory = false } };
    const storage = try Preparation.Owned.create(a, session, null, null);
    var raw = @import("../pipelines/reading.zig").ReadResult{ .allocator = try storage.scope.allocator(), .text = &.{}, .storage = storage };
    defer raw.deinit();
    raw.text = try raw.allocator.dupe(u8, "hello");
    try storage.publish();
    var reader = VisionLoadedReader{ .allocator = a, .parser_kind = .pix2struct, .core = undefined };
    var result = try reader.parseRaw(&raw, null);
    defer result.deinit();
    result.detachPreparation();
    try std.testing.expect(raw.storage == null);
    try std.testing.expect(result.lifetime != null);
    try std.testing.expectEqualStrings("hello", result.text);
}

test "reader vision parsing transfers admitted output storage and unwinds all failures" {
    try checkVisionOwnedParsing(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, checkVisionOwnedParsing, .{});
}
