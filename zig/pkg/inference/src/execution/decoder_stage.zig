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

//! Request-owned decoder route and outputs. Tasks choose suppression/grammar,
//! temperature, language, timestamps, acceptance and token publication.
const std = @import("std");
const backends = @import("../backends/backends.zig");
const ops = @import("../ops/ops.zig");
const Native = architecture.IncrementalDecoderAdapter;
const architecture = @import("architecture_session.zig");
const stages = @import("encoder_decoder_runtime.zig");
const merged = @import("seq2seq_runtime.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;

pub const Row = struct {
    allocator: std.mem.Allocator,
    logits: []const f32 = &.{},
    vocab_size: usize = 0,
    stats: ?ops.WhisperLogitsStatsRaw = null,
    token: ?u32 = null,
    owned_logits: ?[]f32 = null,
    host_outputs: []backends.Tensor = &.{},
    host_logits: ?backends.Tensor = null,

    pub fn deinit(self: *Row) void {
        if (self.owned_logits) |values| self.allocator.free(values);
        if (self.host_logits) |*output| output.deinit();
        for (self.host_outputs) |*value| value.deinit();
        if (self.host_outputs.len != 0) self.allocator.free(self.host_outputs);
        self.* = undefined;
    }

    fn selectHostRow(self: *Row, session: backends.Session, output: backends.Tensor, full_prefix_rows: ?usize) !void {
        if (output.dtype != .f32 or output.shape.len < 3 or output.shape[2] <= 0) return error.InvalidLogitsShape;
        const count = output.denseElementCount() catch return error.InvalidLogitsShape;
        const vocab = std.math.cast(usize, output.shape[2]) orelse return error.InvalidLogitsShape;
        const end = if (full_prefix_rows) |rows| std.math.mul(usize, rows, vocab) catch return error.InvalidLogitsShape else count;
        if (end < vocab or end > count) return error.InvalidLogitsShape;
        self.vocab_size = vocab;
        if (output.asFloat32IfAligned()) |logits| {
            self.logits = logits[end - vocab .. end];
            return;
        }
        // An external provider may publish an unaligned mapped byte window.
        // Only the selected row needs aligned storage after dispatch returns.
        const row_bytes = vocab * @sizeOf(f32);
        var permit = try session.admitRetainedMedia(try std.math.add(usize, row_bytes, @sizeOf(i64)), 0);
        defer permit.deinit();
        const aligned = try self.allocator.alloc(f32, vocab);
        var result = [_]backends.Tensor{backends.Tensor.initFloat32Owned(self.allocator, "logits", &.{@intCast(vocab)}, aligned) catch |err| {
            self.allocator.free(aligned);
            return err;
        }};
        errdefer result[0].deinit();
        @memcpy(std.mem.sliceAsBytes(aligned), output.data[end * @sizeOf(f32) - row_bytes .. end * @sizeOf(f32)]);
        _ = try permit.attachHostOutputs(&result, self.allocator);
        self.host_logits = result[0];
        self.logits = aligned;
    }
};

pub const RetainedEncoderSource = Native.Source;

/// The caller owns the mutable encoder holder during promotion. The source
/// owns its shape snapshot and an independent complete storage/provider pin.
pub fn retainIncrementalSource(allocator: std.mem.Allocator, encoded: *stages.EncoderOutputs, decoder: backends.Session) !?RetainedEncoderSource {
    const receiver = (try encoded.incrementalReceiverFor(decoder)) orelse return null;
    const resident = &encoded.resident;
    const pin = try resident.values.retainResources(allocator);
    return .{ .receiver = receiver, .value = resident.values.outputs[0], .backend = resident.values.backend, .shape = resident.shape, .resources = pin };
}

pub const Decoder = struct {
    pub const Options = struct {
        allow_native: bool = true,
        allow_merged: bool = true,
        compiled_cache: ?bool = null,
        output_rows: enum { final_available, full_prefix } = .final_available,
        expected_initial_query_rows: ?usize = null,
    };
    allocator: std.mem.Allocator,
    session: backends.Session,
    encoder: *const stages.EncoderOutputs,
    encoder_mask: []const i64,
    vocab_size: usize,
    control: ?Control,
    route: union(enum) {
        native_incremental: Native.State,
        compiled_incremental: @import("resident_decoder.zig").Decoder,
        merged_incremental: merged.State,
        full_prefix: stages.DecoderInputPlan,
    },
    output_rows: @FieldType(Options, "output_rows"),

    pub fn nativeDecoder(self: *Decoder) ?*Native.State {
        return if (self.route == .native_incremental) &self.route.native_incremental else null;
    }

    pub fn init(allocator: std.mem.Allocator, session: backends.Session, encoder: *const stages.EncoderOutputs, encoder_length: usize, encoder_mask: []const i64, vocab_size: usize, control: ?Control) !Decoder {
        return initWithOptions(allocator, session, encoder, encoder_length, encoder_mask, vocab_size, control, .{});
    }

    /// Promote a qualified resident encoder source under runtime ownership.
    /// The task supplies its initial-query contract and keeps only token policy.
    pub fn initForEncoder(allocator: std.mem.Allocator, session: backends.Session, encoder: *stages.EncoderOutputs, encoder_length: usize, encoder_mask: []const i64, vocab_size: usize, control: ?Control, options: Options) !Decoder {
        if (control) |active| active.check() catch |err| {
            observeRoute(session, encoder, options, .failed, null, err);
            return err;
        };
        var source = if (options.allow_native) retainIncrementalSource(allocator, encoder, session) catch |err| {
            observeRoute(session, encoder, options, .failed, null, err);
            return err;
        } else null;
        defer if (source) |*value| value.deinit();
        return initWithSource(allocator, session, encoder, encoder_length, encoder_mask, vocab_size, control, options, if (source) |*value| value else null);
    }

    pub fn initWithOptions(allocator: std.mem.Allocator, session: backends.Session, encoder: *const stages.EncoderOutputs, encoder_length: usize, encoder_mask: []const i64, vocab_size: usize, control: ?Control, options: Options) !Decoder {
        return initWithSource(allocator, session, encoder, encoder_length, encoder_mask, vocab_size, control, options, null);
    }

    pub fn initWithSource(allocator: std.mem.Allocator, session: backends.Session, encoder: *const stages.EncoderOutputs, encoder_length: usize, encoder_mask: []const i64, vocab_size: usize, control: ?Control, options: Options, source: ?*const Native.Source) !Decoder {
        return prepareSource(allocator, session, encoder, encoder_length, encoder_mask, vocab_size, control, options, source) catch |err| {
            observeRoute(session, encoder, options, .failed, null, err);
            return err;
        };
    }

    fn prepareSource(allocator: std.mem.Allocator, session: backends.Session, encoder: *const stages.EncoderOutputs, encoder_length: usize, encoder_mask: []const i64, vocab_size: usize, control: ?Control, options: Options, source: ?*const Native.Source) !Decoder {
        const host: ?backends.Tensor = switch (encoder.*) {
            .host => |outputs| if (outputs.len != 0) outputs[0] else return error.NoEncoderOutput,
            .resident => null,
        };
        const route: @FieldType(Decoder, "route") = selected: {
            if (source) |resident| {
                if (!options.allow_native) return error.InvalidIncrementalSource;
                break :selected .{ .native_incremental = try Native.fromResidentPrepared(session, allocator, control, try resident.retained(), .{ .expected_initial_query_rows = options.expected_initial_query_rows }) };
            }
            if (options.allow_native) if (host) |hidden| {
                if (try Native.fromHostTensorPrepared(session, allocator, control, hidden, encoder_length, .{ .expected_initial_query_rows = options.expected_initial_query_rows })) |value|
                    break :selected .{ .native_incremental = value };
                if (try @import("resident_decoder.zig").Decoder.initEncoderDecoder(allocator, session, encoder_length, options.compiled_cache, control)) |value|
                    break :selected .{ .compiled_incremental = value };
            };
            if (options.allow_merged) {
                if (try merged.State.init(allocator, session, try stages.decoderHiddenInput(encoder, encoder_mask.len), encoder_mask, vocab_size)) |value|
                    break :selected .{ .merged_incremental = value };
            }
            break :selected .{ .full_prefix = try stages.DecoderInputPlan.init(allocator, try session.inputInfoForStage(.decoder)) };
        };
        observeRoute(session, encoder, options, switch (route) {
            inline else => |_, tag| @field(@import("diagnostics.zig").DecoderRoute.Selection, @tagName(tag)),
        }, if (route == .native_incremental) &route.native_incremental else null, null);
        return .{
            .allocator = allocator,
            .session = session,
            .encoder = encoder,
            .encoder_mask = encoder_mask,
            .vocab_size = vocab_size,
            .control = control,
            .route = route,
            .output_rows = options.output_rows,
        };
    }

    fn observeRoute(session: backends.Session, encoder: *const stages.EncoderOutputs, options: Options, selected: @import("diagnostics.zig").DecoderRoute.Selection, native: ?*const Native.State, failure: ?anyerror) void {
        const binding = session.invocation_diagnostics orelse return;
        if (!binding.diagnostics.isEnabled()) return;
        publishRoute(binding.diagnostics, .{
            .selected = selected,
            .host_input = if (native) |value| value.host_input else null,
            .backend = session.backend(),
            .encoder_storage = switch (encoder.*) {
                .host => .host,
                .resident => .resident,
            },
            .cache_custody = switch (selected) {
                .failed => .unavailable,
                .full_prefix => .none,
                .merged_incremental => .merged_resident,
                .native_incremental => .native_runtime,
                .compiled_incremental => .compiled_runtime,
            },
            .native_allowed = options.allow_native,
            .merged_allowed = options.allow_merged,
            .compiled_cache_requested = options.compiled_cache,
            .expected_initial_query_rows = options.expected_initial_query_rows,
            .requested_rows = if (options.output_rows == .full_prefix) .full_prefix else .final_available,
        }, if (native) |value| value.stage_placement else null, failure);
    }
    noinline fn publishRoute(publisher: *@import("diagnostics.zig").Diagnostics, route: @import("diagnostics.zig").DecoderRoute, placement: ?@import("diagnostics.zig").StagePlacement, failure: ?anyerror) void {
        publisher.publish(.{
            .scope = .session_preparation,
            .operation = .decoder_init,
            .decoder_route = route,
            .stage_placement = placement,
            .outcome = if (failure != null) .failed else .success,
            .error_name = if (failure) |err| @import("diagnostics.zig").Text.init(@errorName(err)) else null,
        });
    }

    pub fn encoderRetirement(self: *Decoder, encoder: *const stages.EncoderOutputs) ?@import("cleanup_context.zig").Context {
        if (self.encoder != encoder) return null;
        return switch (self.route) {
            .native_incremental => |*state| state.encoderRetirementContext(),
            .compiled_incremental => |*state| if (state.ownsEncoderCache()) .{ .outside_execution = true } else null,
            .merged_incremental => |*state| if (state.detachEncoderPayload()) .{ .outside_execution = true } else null,
            .full_prefix => null,
        };
    }

    pub fn retireEncoderAfterPrefill(self: *Decoder, encoder: *stages.EncoderOutputs) void {
        const current = self.encoderRetirement(encoder) orelse return;
        encoder.deinitWithCleanup(self.allocator, current);
        encoder.* = .{ .host = &.{} };
    }

    pub fn deinit(self: *Decoder) void {
        switch (self.route) {
            inline else => |*value| value.deinit(),
        }
        self.* = undefined;
    }

    /// Dispatch stays a synchronous borrowed capability; no task pointer or
    /// tokenizer is retained. Rows preserve provider ownership without copies.
    pub fn stepSuffix(self: *Decoder, suffix: @import("decoder_position.zig").Suffix, stats_request: ?Native.StatsRequest, dispatch: anytype) !Row {
        return self.stepSuffixSelecting(suffix, stats_request, dispatch, null);
    }

    fn stepSuffixSelecting(self: *Decoder, suffix: @import("decoder_position.zig").Suffix, stats_request: ?Native.StatsRequest, dispatch: anytype, token_policy: ?stages.FinalTokenPolicy) !Row {
        var row = Row{ .allocator = self.allocator, .vocab_size = self.vocab_size };
        errdefer row.deinit();
        switch (self.route) {
            .native_incremental => |*decoder| {
                _ = try suffix.endAt(decoder.positions());
                const pending = suffix.tokens;
                if (stats_request) |request| {
                    switch (try decoder.stepWith(pending, .{ .stats = request })) {
                        .stats => |stats| row.stats = stats,
                        .logits => |logits| {
                            row.owned_logits = logits;
                            row.logits = logits;
                        },
                        .none, .encoded => return error.NoDecoderOutput,
                    }
                } else {
                    row.owned_logits = try decoder.step(pending);
                    row.logits = row.owned_logits.?;
                }
                return row;
            },
            .compiled_incremental => |*decoder| {
                const outputs = self.encoder.host;
                row.host_logits = try decoder.encoderDecoderSuffix(suffix, if (outputs.len == 0) null else outputs[0], self.encoder_mask, self.allocator, self.control);
                row.logits = row.host_logits.?.asFloat32();
                return row;
            },
            .merged_incremental => |*state| {
                const adapters = @import("tensor_dispatch.zig");
                const stage = adapters.stageDispatcher(dispatch);
                if (adapters.hasDispatcher(dispatch) and stage == null) return error.DecoderDispatchChanged;
                switch (try state.stepResidentSelecting(suffix, self.control, stage, token_policy)) {
                    .row => |logits| {
                        row.owned_logits = logits;
                        row.logits = logits;
                    },
                    .token => |token| row.token = token,
                }
                return row;
            },
            .full_prefix => return error.InvalidDecoderPosition,
        }
    }

    /// Append-only callers already own their history. Full-prefix routes
    /// still need the whole slice, while incremental routes consume only
    /// the explicitly positioned suffix.
    pub fn step(self: *Decoder, prefix: []const i64, position: usize, stats_request: ?Native.StatsRequest, dispatch: anytype) !Row {
        return self.stepSelecting(prefix, position, stats_request, dispatch, null);
    }

    pub fn stepSelecting(self: *Decoder, prefix: []const i64, position: usize, stats_request: ?Native.StatsRequest, dispatch: anytype, token_policy: ?stages.FinalTokenPolicy) !Row {
        if (position >= prefix.len) return error.InvalidDecoderPosition;
        if (self.route != .full_prefix) return self.stepSuffixSelecting(.{ .position = position, .tokens = prefix[position..] }, stats_request, dispatch, token_policy);
        return self.stepFullPrefixSelecting(prefix, dispatch, token_policy);
    }

    pub fn stepFullPrefix(self: *Decoder, prefix: []const i64, dispatch: anytype) !Row {
        return self.stepFullPrefixSelecting(prefix, dispatch, null);
    }

    pub fn stepFullPrefixSelecting(self: *Decoder, prefix: []const i64, dispatch: anytype, token_policy: ?stages.FinalTokenPolicy) !Row {
        var row = Row{ .allocator = self.allocator, .vocab_size = self.vocab_size };
        errdefer row.deinit();
        var inputs: stages.DecoderInputs = undefined;
        const plan = if (self.route == .full_prefix) &self.route.full_prefix else return error.InvalidDecoderInput;
        const hidden = try stages.decoderHiddenInput(self.encoder, self.encoder_mask.len);
        try plan.bind(&inputs, prefix, self.encoder_mask, hidden);
        const selected = switch (hidden) {
            .resident => resident: {
                const adapters = @import("tensor_dispatch.zig");
                const stage = adapters.stageDispatcher(dispatch);
                if (adapters.hasDispatcher(dispatch) and stage == null) return error.DecoderDispatchChanged;
                break :resident try stages.finalVocabularyResult(self.allocator, self.session, inputs.stageInputs(), prefix.len, self.vocab_size, self.control, stage, token_policy);
            },
            .host => host: {
                const host_inputs = try inputs.hostInputs();
                const rows: stages.VocabularyRows = if (self.output_rows == .full_prefix) .{ .prefix = prefix.len } else .last;
                if (try stages.hostVocabularyResult(self.allocator, self.session, host_inputs, rows, self.vocab_size, self.control, dispatch, token_policy)) |result|
                    break :host result;
                row.host_outputs = try @import("tensor_dispatch.zig").run(self.allocator, self.session, null, null, host_inputs, self.control, dispatch);
                if (row.host_outputs.len == 0) return error.NoDecoderOutput;
                try row.selectHostRow(self.session, row.host_outputs[0], if (self.output_rows == .full_prefix) prefix.len else null);
                return row;
            },
        };
        switch (selected) {
            .row => |logits| {
                row.owned_logits = logits;
                row.logits = logits;
            },
            .token => |token| row.token = token,
        }
        return row;
    }
};

test "decoder route retains actual host output rows without copies and cancels before dispatch" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try @import("testing/encoder_decoder.zig").write(a, temp.dir, "decoder.onnx", false);
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..], "decoder.onnx" });
    defer a.free(path);
    const imported = @import("../backends/imported_onnx_session.zig");
    var session = try imported.createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .compiled_preferred });
    var diagnostics = @import("diagnostics.zig").Diagnostics{};
    diagnostics.configure(true);
    session.invocation_diagnostics = .{ .diagnostics = &diagnostics };
    var session_open = true;
    defer if (session_open) session.close();
    var hidden = try backends.Tensor.initFloat32(a, "encoder_hidden_states", &.{ 1, 2, 4 }, &.{ -2, 1, 2, -1, 3, -1, 1, 0 });
    defer hidden.deinit();
    {
        var mapped = hidden.borrowedView("logits");
        var bytes: [33]u8 align(@alignOf(f32)) = undefined;
        @memcpy(bytes[1..], mapped.data);
        mapped.data = bytes[1..];
        var selected = Row{ .allocator = a };
        defer selected.deinit();
        try selected.selectHostRow(session, mapped, 1);
        try std.testing.expectEqualSlices(f32, &.{ -2, 1, 2, -1 }, selected.logits);
        try std.testing.expectEqual(@as(usize, 4 * @sizeOf(f32)), selected.host_logits.?.data.len);
        mapped.data = bytes[1..32];
        try std.testing.expectError(error.InvalidLogitsShape, selected.selectHostRow(session, mapped, null));
    }
    var tensors = [_]backends.Tensor{hidden};
    var encoder = stages.EncoderOutputs{ .host = &tensors };
    var decoder = try Decoder.init(a, session, &encoder, 2, &.{ 1, 1 }, 4, null);
    var decoder_open = true;
    defer if (decoder_open) decoder.deinit();
    try std.testing.expect(decoder.route == .full_prefix);
    const route = diagnostics.snapshot().?.report.?.decoder_route.?;
    try std.testing.expectEqual(@import("diagnostics.zig").DecoderRoute.Selection.full_prefix, route.selected);
    try std.testing.expectEqual(backends.BackendType.native, route.backend);
    try std.testing.expectEqual(.none, route.cache_custody);
    try std.testing.expect(diagnostics.snapshot().?.execution == null);
    const missing = stages.EncoderOutputs{ .host = &.{} };
    try std.testing.expectError(error.NoEncoderOutput, Decoder.init(a, session, &missing, 2, &.{ 1, 1 }, 4, null));
    const failed = diagnostics.snapshot().?;
    try std.testing.expectEqual(@import("diagnostics.zig").DecoderRoute.Selection.failed, failed.report.?.decoder_route.?.selected);
    try std.testing.expectEqualStrings("NoEncoderOutput", failed.report.?.failure.bytes[0..failed.report.?.failure.len]);
    try std.testing.expect(failed.execution == null and failed.report.?.transfers == null);
    var row = try decoder.step(&.{ 0, 1 }, 0, null, null);
    defer row.deinit();
    try std.testing.expect(row.owned_logits == null);
    try std.testing.expectEqualSlices(f32, &.{ -3, 1, -1, 0 }, row.logits);
    const data = row.host_outputs[0].asFloat32();
    try std.testing.expect(row.logits.ptr == data[data.len - 4 ..].ptr);
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    decoder.control = .{ .check_fn = Cancel.check };
    try std.testing.expectError(error.Cancelled, Decoder.initForEncoder(a, session, &encoder, 2, &.{ 1, 1 }, 4, decoder.control, .{}));
    const cancelled = diagnostics.snapshot().?;
    try std.testing.expectEqual(@import("diagnostics.zig").DecoderRoute.Selection.failed, cancelled.report.?.decoder_route.?.selected);
    try std.testing.expectEqualStrings("Cancelled", cancelled.report.?.failure.bytes[0..cancelled.report.?.failure.len]);
    try std.testing.expect(cancelled.execution == null and cancelled.report.?.transfers == null);
    try std.testing.expectError(error.Cancelled, decoder.step(&.{ 0, 1 }, 0, null, null));
    decoder.deinit();
    decoder_open = false;
    session.close();
    session_open = false;
    try std.testing.expectEqualSlices(f32, &.{ -3, 1, -1, 0 }, row.logits);
}
