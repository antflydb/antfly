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

//! Encoder/decoder stage placement. Tasks keep token acceptance, stopping and
//! text publication; this owner keeps hidden activations in a shared context.
const std = @import("std");
const platform = @import("antfly_platform");
const backends = @import("../backends/backends.zig");
const session_mod = @import("../backends/session.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Incremental = @import("architecture_session.zig").IncrementalDecoderAdapter;

pub const EncoderOutputs = union(enum) {
    host: []backends.Tensor,
    resident: struct { values: session_mod.ResidentOutputs, shape: [3]i64, incremental_receiver: ?Incremental.Receiver = null },

    /// Validate the destination and publication before a consumer retains
    /// the encoder resources or detaches the producer's physical output.
    pub fn incrementalReceiverFor(self: *const EncoderOutputs, destination: backends.Session) !?Incremental.Receiver {
        const resident = switch (self.*) {
            .host => return null,
            .resident => |*value| value,
        };
        const receiver = resident.incremental_receiver orelse return null;
        if (receiver.destination_ptr != destination.ptr or receiver.destination_vtable != destination.vtable or resident.values.outputs.len != 1)
            return error.InvalidIncrementalReceiver;
        return receiver;
    }

    pub fn deinit(self: *EncoderOutputs, allocator: std.mem.Allocator) void {
        self.deinitWithCleanup(allocator, .{ .outside_execution = true });
    }
    pub fn deinitWithBoundary(self: *EncoderOutputs, allocator: std.mem.Allocator, boundary: ?*const @import("retirement_sink.zig").Epoch) void {
        self.deinitWithCleanup(allocator, .{ .boundary = boundary });
    }
    pub fn deinitWithCleanup(self: *EncoderOutputs, allocator: std.mem.Allocator, current: @import("cleanup_context.zig").Context) void {
        switch (self.*) {
            .host => |values| {
                for (values) |*value| value.deinit();
                allocator.free(values);
            },
            .resident => |*value| if (current.outside_execution) value.values.deinit() else value.values.deinitWithBoundary(current.boundary),
        }
    }
};

/// Qualification precedes encoder execution: a rejected pair takes its host
/// reference once. Merged-cache decoders have a separate stateful contract.
const PlacementReason = @import("diagnostics.zig").StagePlacement.Reason;

fn supportsSingletonStageShape(shape: []const i64, rank: usize) bool {
    if (shape.len != rank or shape[0] > 1) return false;
    return std.mem.indexOfScalar(i64, shape, 0) == null;
}

fn stagePlacement(encoder: backends.Session, decoder: backends.Session, controlled: bool) PlacementReason {
    const transfer = @import("stage_transfer.zig");
    const target = decoder.shared_compute_context orelse return if (encoder.shared_compute_context == null) .no_source_context else .no_destination_context;
    if (decoder.vtable.runResidentInputs == null) return .missing_resident_entry;
    if (controlled and decoder.vtable.runResidentInputsWithControl == null) return .missing_controlled_entry;
    if (target.stableBackend().vtable.sliceRows2D == null) return .missing_resident_row_selection;
    const outputs = encoder.outputInfo();
    if (outputs.len != 1 or outputs[0].dtype != .f32 or !supportsSingletonStageShape(outputs[0].shape, 3)) return .unsupported_encoder_signature;
    const reason: PlacementReason = source: {
        const source = encoder.shared_compute_context orelse break :source .no_source_context;
        if (encoder.vtable.runResident == null) break :source .missing_resident_entry;
        if (controlled and encoder.vtable.runResidentWithControl == null) break :source .missing_controlled_entry;
        if (session_mod.ResidentInput.backendCompatible(source.stableBackend(), target.stableBackend()) or
            transfer.supported(source.stableBackend(), target.stableBackend())) return .resident_pair;
        break :source .foreign_context;
    };
    return if (transfer.acceptsHostPublication(target.stableBackend())) .host_encoder_upload else reason;
}

fn compatibleResidentEncoderShape(produced: []const i64, consumed: []const i64) bool {
    if (produced.len != consumed.len) return false;
    for (produced, consumed) |source, destination| {
        if (source >= 0 and destination >= 0 and source != destination) return false;
    }
    return true;
}

pub fn residentPairPlacement(encoder: backends.Session, decoder: backends.Session, controlled: bool) PlacementReason {
    const placement = stagePlacement(encoder, decoder, controlled);
    if (placement != .resident_pair and placement != .host_encoder_upload) return placement;
    const outputs = encoder.outputInfo();
    const logits = decoder.outputInfo();
    if (logits.len != 1 or logits[0].dtype != .f32 or !supportsSingletonStageShape(logits[0].shape, 3)) return .unsupported_decoder_signature;
    const inputs = decoder.inputInfo();
    const signature = DecoderInputPlan.Signature.resolve(inputs) catch return .unsupported_decoder_signature;
    var tokens = false;
    var hidden = false;
    for (inputs, signature.roles[0..signature.count]) |input, role| {
        switch (role) {
            .input_ids, .encoder_attention_mask, .decoder_attention_mask => {
                if (input.dtype != .i64 or !supportsSingletonStageShape(input.shape, 2)) return .unsupported_decoder_signature;
                if (role == .input_ids) tokens = true;
            },
            .encoder_hidden_states => {
                if (input.dtype != .f32 or !supportsSingletonStageShape(input.shape, 3)) return .unsupported_decoder_signature;
                if (!compatibleResidentEncoderShape(outputs[0].shape, input.shape)) return .unsupported_decoder_signature;
                hidden = true;
            },
        }
    }
    return if (tokens and hidden) placement else .unsupported_decoder_signature;
}

fn residentMergedPlacement(encoder: backends.Session, decoder: backends.Session, controlled: bool, vocabulary: ?usize) ?PlacementReason {
    const vocab = vocabulary orelse for (decoder.outputInfo()) |output| {
        if (std.mem.eql(u8, output.name, "logits") and output.shape.len == 3 and output.shape[2] > 0) {
            break std.math.cast(usize, output.shape[2]) orelse return null;
        }
    } else return null;
    if (!@import("seq2seq_runtime.zig").qualified(decoder, vocab)) return null;
    const placement = stagePlacement(encoder, decoder, controlled);
    if (placement != .resident_pair and placement != .host_encoder_upload) return placement;
    const produced = encoder.outputInfo()[0].shape;
    for (decoder.inputInfo()) |input| {
        if (std.mem.eql(u8, input.name, "encoder_hidden_states")) {
            if (!supportsSingletonStageShape(input.shape, 3) or !compatibleResidentEncoderShape(produced, input.shape))
                return .unsupported_decoder_signature;
            return if (placement == .host_encoder_upload) placement else .resident_merged_decoder;
        }
    }
    return .unsupported_decoder_signature;
}

/// The optional synchronous dispatch capability has the existing run method;
/// its task classification stays in its caller and is never stored here.
pub fn encode(allocator: std.mem.Allocator, encoder: backends.Session, decoder: backends.Session, inputs: []const backends.Tensor, dispatch: anytype, control: ?Control) !EncoderOutputs {
    return encodeWithPermit(allocator, encoder, decoder, inputs, dispatch, control, null);
}

/// A preprocessing permit may transfer its lease into resident encoder outputs.
/// Host reference execution preserves the caller's existing permit lifetime.
pub fn encodeWithPermit(allocator: std.mem.Allocator, encoder: backends.Session, decoder: backends.Session, inputs: []const backends.Tensor, dispatch: anytype, control: ?Control, supplied: ?*session_mod.RunPermit) !EncoderOutputs {
    return encodeWithIntent(allocator, encoder, decoder, inputs, dispatch, control, supplied, .resident);
}

/// An incremental consumer explicitly opts into its typed cache receiver. A
/// stateless full-prefix task must never inherit a native KV route implicitly.
pub fn encodeForIncrementalWithPermit(allocator: std.mem.Allocator, encoder: backends.Session, decoder: backends.Session, inputs: []const backends.Tensor, dispatch: anytype, control: ?Control, supplied: ?*session_mod.RunPermit) !EncoderOutputs {
    return encodeWithIntent(allocator, encoder, decoder, inputs, dispatch, control, supplied, .incremental);
}

pub const EncoderIntent = union(enum) {
    resident,
    incremental,
    incremental_with_vocabulary: struct { vocabulary: usize, allow_native: bool },
    vocabulary_row,
};

const EncoderRoute = struct {
    dispatcher: ?@import("tensor_dispatch.zig").Dispatch = null,
    incremental: ?Incremental.Receiver = null,
    placement: PlacementReason,

    fn isResident(self: EncoderRoute) bool {
        return self.placement == .resident_pair or self.placement == .resident_incremental or self.placement == .resident_merged_decoder;
    }
};
fn encoderRoute(encoder: backends.Session, decoder: backends.Session, dispatch: anytype, control: ?Control, intent: EncoderIntent) EncoderRoute {
    const stages = @import("tensor_dispatch.zig");
    if (intent == .vocabulary_row and outputVocabulary(decoder) == null) {
        return .{ .placement = .unknown_decoder_vocabulary };
    }
    const dispatcher = stages.stageDispatcher(dispatch);
    if (stages.hasDispatcher(dispatch) and (dispatcher == null or !dispatcher.?.supportsResident())) {
        return .{ .placement = .dispatcher_host_only };
    }
    if (intent == .incremental or intent == .incremental_with_vocabulary) {
        const configured = if (intent == .incremental_with_vocabulary) intent.incremental_with_vocabulary else null;
        if (configured == null or configured.?.allow_native) {
            if (Incremental.qualify(encoder, decoder)) |receiver| {
                return .{ .dispatcher = dispatcher, .incremental = receiver, .placement = .resident_incremental };
            }
        }
        const vocabulary = if (configured) |options| options.vocabulary else null;
        if (residentMergedPlacement(encoder, decoder, control != null, vocabulary)) |placement| return .{ .dispatcher = dispatcher, .placement = placement };
    }
    const placement = residentPairPlacement(encoder, decoder, control != null);
    return .{ .dispatcher = dispatcher, .placement = placement };
}

/// The owning task calls this before its model/provider lane. Qualification is
/// shared with execution; host fallbacks allocate no resident metadata. A typed
/// dispatcher prepares its own exact execution, so its preprocessing permit is
/// left unchanged. Supplied execution itself only validates this prepayment.
pub fn prepareEncoderPermit(encoder: backends.Session, decoder: backends.Session, dispatch: anytype, control: ?Control, intent: EncoderIntent, permit: *session_mod.RunPermit) !void {
    if (permit.session.ptr != encoder.ptr or permit.session.vtable != encoder.vtable) return error.InvalidStagePermit;
    const selected = encoderRoute(encoder, decoder, dispatch, control, intent);
    if (selected.isResident() and selected.dispatcher == null) try permit.prepareResidentOutputRetirement();
}

pub fn encodeWithIntent(allocator: std.mem.Allocator, encoder: backends.Session, decoder: backends.Session, inputs: []const backends.Tensor, dispatch: anytype, control: ?Control, supplied: ?*session_mod.RunPermit, intent: EncoderIntent) !EncoderOutputs {
    if (supplied) |permit| if (permit.session.ptr != encoder.ptr or permit.session.vtable != encoder.vtable) return error.InvalidStagePermit;
    const selected = encoderRoute(encoder, decoder, dispatch, control, intent);
    observePlacement(encoder, decoder, selected.placement, null);
    const incremental = selected.incremental;
    if (selected.isResident()) {
        var own_permit: ?session_mod.RunPermit = null;
        defer if (own_permit) |*owned| owned.deinit();
        const permit: ?*session_mod.RunPermit = if (selected.dispatcher != null) supplied else supplied orelse blk: {
            own_permit = try encoder.admitInputs(inputs, allocator, control);
            break :blk &own_permit.?;
        };
        if (selected.dispatcher == null) if (permit) |owner| {
            if (own_permit != null) try owner.prepareResidentOutputRetirement() else try owner.validateResidentOutputRetirement();
        };
        var values = if (selected.dispatcher) |dispatcher|
            (try dispatcher.runResident(allocator, encoder, permit, null, inputs, control)) orelse return error.UnexpectedResidentStageDecline
        else
            (try permit.?.runResidentWithControl(inputs, allocator, control)) orelse return error.UnexpectedResidentStageDecline;
        errdefer values.deinit();
        if (values.resource_lease == null) if (permit) |owner| {
            values.resource_lease = owner.lease;
            owner.lease = null;
        };
        const shape = try residentEncoderShape(encoder.outputInfo(), &values);
        if (incremental == null) try validateDecoderHiddenShape(decoder, &shape);
        if (incremental == null) if (decoder.shared_compute_context) |target| {
            if (!session_mod.ResidentInput.backendCompatible(values.backend, target.stableBackend())) {
                switch (try @import("stage_transfer.zig").copy(allocator, .{ .resident = &values }, &shape, encoder, decoder, control)) {
                    .transferred => |copy| {
                        values.deinit();
                        observePlacement(encoder, decoder, selected.placement, copy.transfer);
                        return .{ .resident = .{ .values = copy.values, .shape = shape } };
                    },
                    .declined => |reason| return materializeEncoder(allocator, encoder, decoder, &values, shape, control, reason),
                }
            }
        };
        if (incremental == null and @import("stage_transfer.zig").observer(encoder, decoder) != null) {
            if (session_mod.estimatedOutputBytes(&shape, encoder.outputInfo())) |bytes| {
                observePlacement(encoder, decoder, selected.placement, .{ .transport = .retained, .logical_bytes = bytes, .receiver_backing_bytes = 0, .temporary_host_bytes = 0 });
            } else |_| {}
        }
        return .{ .resident = .{ .values = values, .shape = shape, .incremental_receiver = incremental } };
    }
    const outputs = try @import("tensor_dispatch.zig").run(allocator, encoder, supplied, null, inputs, control, dispatch);
    var host: EncoderOutputs = .{ .host = outputs };
    errdefer host.deinit(allocator);
    var reason = selected.placement;
    if (reason == .host_encoder_upload) {
        if (outputs.len != 1 or outputs[0].dtype != .f32) return error.InvalidEncoderOutput;
        const shape = outputs[0].shape;
        if (shape.len != 3 or shape[0] != 1 or shape[1] <= 0 or shape[2] <= 0 or
            !compatibleResidentEncoderShape(shape, encoder.outputInfo()[0].shape)) return error.InvalidEncoderOutput;
        try validateDecoderHiddenShape(decoder, shape);
        const dims: [3]i64 = shape[0..3].*;
        switch (try @import("stage_transfer.zig").copy(allocator, .{ .host = &outputs[0] }, &dims, encoder, decoder, control)) {
            .transferred => |published| {
                host.deinit(allocator);
                observePlacement(encoder, decoder, reason, published.transfer);
                return .{ .resident = .{ .values = published.values, .shape = dims } };
            },
            .declined => |declined| reason = declined,
        }
    }
    if (@import("stage_transfer.zig").observer(encoder, decoder) != null)
        observePlacement(encoder, decoder, reason, hostPublication(outputs));
    return host;
}

fn materializeEncoder(allocator: std.mem.Allocator, encoder: backends.Session, decoder: backends.Session, values: *session_mod.ResidentOutputs, shape: [3]i64, control: ?Control, reason: PlacementReason) !EncoderOutputs {
    if (control) |active| try active.check();
    const bytes = try session_mod.estimatedOutputBytes(&shape, encoder.outputInfo());
    var permit = try encoder.admitRetainedMedia(bytes, 0);
    defer permit.deinit();
    var guard = if (control) |active| try active.enterUninterruptible(encoder.interruption()) else null;
    defer if (guard) |*scope| scope.deinit();
    const audit = @import("transfer_audit.zig");
    var movements: audit.Audit = .{};
    const observe = @import("stage_transfer.zig").observer(encoder, decoder) != null;
    const host = read: {
        if (observe) try audit.begin(&movements);
        defer if (observe) audit.end();
        break :read try values.materializeFloat32(allocator, encoder.outputInfo(), null);
    };
    var result: EncoderOutputs = .{ .host = host };
    errdefer result.deinit(allocator);
    if (control) |active| try active.check();
    result.host = try permit.attachHostOutputs(result.host, allocator);
    values.deinit();
    observePlacement(encoder, decoder, reason, .{ .transport = .host_publication, .logical_bytes = bytes, .receiver_backing_bytes = bytes, .temporary_host_bytes = null, .observed_transfers = if (observe) movements.measurements() else null });
    return result;
}

// A dynamic encoder dimension becomes concrete after the single encoder run.
fn validateDecoderHiddenShape(decoder: backends.Session, actual: []const i64) !void {
    for (decoder.inputInfo()) |input| {
        if (!std.mem.eql(u8, input.name, "encoder_hidden_states")) continue;
        if (!compatibleResidentEncoderShape(actual, input.shape)) return error.InvalidEncoderOutput;
        return;
    }
    return error.InvalidDecoderInputs;
}

fn residentEncoderShape(outputs: []const backends.TensorInfo, values: *const session_mod.ResidentOutputs) ![3]i64 {
    if (values.outputs.len != 1 or outputs.len != 1) return error.InvalidEncoderOutput;
    const value = values.outputs[0];
    const declared = outputs[0].shape;
    if (!supportsSingletonStageShape(declared, 3)) return error.InvalidEncoderOutput;
    if (declared[0] == 1 and declared[1] > 0 and declared[2] > 0) {
        if (try values.backend.tensorShapeMatches(value, declared)) |matches| {
            if (!matches) return error.InvalidEncoderOutput;
            return declared[0..3].*;
        }
    }

    const actual = (try values.backend.tensorShapeFixed(3, value)) orelse return error.InvalidEncoderOutput;
    if (actual[0] != 1 or actual[1] <= 0 or actual[2] <= 0) return error.InvalidEncoderOutput;
    if (!compatibleResidentEncoderShape(&actual, declared)) return error.InvalidEncoderOutput;
    return actual;
}

fn observePlacement(encoder: backends.Session, decoder: backends.Session, reason: PlacementReason, transfer: ?@import("diagnostics.zig").StagePlacement.Transfer) void {
    const publisher = @import("stage_transfer.zig").observer(encoder, decoder) orelse return;
    publishPlacement(publisher, encoder.backend(), decoder.backend(), reason, transfer);
}

noinline fn publishPlacement(publisher: *@import("diagnostics.zig").Diagnostics, source: backends.BackendType, destination: backends.BackendType, reason: PlacementReason, transfer: ?@import("diagnostics.zig").StagePlacement.Transfer) void {
    publisher.publish(.{
        .scope = .session_preparation,
        .operation = .encoder,
        .stage_placement = .{ .source_backend = source, .destination_backend = destination, .reason = reason, .transfer = transfer },
    });
}

fn hostPublication(outputs: []const backends.Tensor) ?@import("diagnostics.zig").StagePlacement.Transfer {
    if (outputs.len == 0) return null;
    var logical: usize = 0;
    var owned = true;
    for (outputs) |output| {
        logical = std.math.add(usize, logical, output.data.len) catch return null;
        owned = owned and output.owns_data;
    }
    return .{ .transport = .host_publication, .logical_bytes = logical, .receiver_backing_bytes = if (owned) logical else null, .temporary_host_bytes = null };
}

/// Full-prefix decoder ABI resolved once for a request. Token and encoder
/// mask slices are borrowed synchronously; the optional query mask grows only
/// when the next prefix exceeds the current capacity.
pub const DecoderInputPlan = struct {
    const Role = enum { input_ids, encoder_attention_mask, decoder_attention_mask, encoder_hidden_states };
    const Signature = struct {
        roles: [4]Role = undefined,
        count: usize,

        fn resolve(inputs: []const backends.TensorInfo) !Signature {
            var signature: Signature = .{ .count = inputs.len };
            if (inputs.len > signature.roles.len) return error.InvalidDecoderInput;
            var seen: std.EnumSet(Role) = .empty;
            for (inputs, signature.roles[0..signature.count]) |info, *role| {
                role.* = std.meta.stringToEnum(Role, info.name) orelse return error.InvalidDecoderInput;
                if (seen.contains(role.*)) return error.InvalidDecoderInput;
                seen.insert(role.*);
            }
            return signature;
        }
    };
    allocator: std.mem.Allocator,
    signature: Signature,
    query_mask: std.ArrayList(i64) = .empty,

    pub fn init(allocator: std.mem.Allocator, inputs: []const backends.TensorInfo) !DecoderInputPlan {
        return .{ .allocator = allocator, .signature = try Signature.resolve(inputs) };
    }

    pub fn deinit(self: *DecoderInputPlan) void {
        self.query_mask.deinit(self.allocator);
        self.* = undefined;
    }

    fn borrow(self: *const DecoderInputPlan, role: Role, shape: []const i64, data: []const i64) session_mod.StageInput {
        return .{ .host = .{
            .name = @tagName(role),
            .data = @constCast(std.mem.sliceAsBytes(data)),
            .shape = shape,
            .dtype = .i64,
            .allocator = self.allocator,
            .owns_data = false,
            .owns_shape = false,
        } };
    }

    /// Initialize output in place. Its shape arrays remain valid until the
    /// stage returns. No borrowed pointer escapes into the request plan.
    pub fn bind(self: *DecoderInputPlan, result: *DecoderInputs, tokens: []const i64, mask: []const i64, hidden: session_mod.StageInput) !void {
        result.* = .{
            .count = self.signature.count,
            .token_shape = .{ 1, std.math.cast(i64, tokens.len) orelse return error.ResourceLimitExceeded },
            .encoder_mask_shape = .{ 1, std.math.cast(i64, mask.len) orelse return error.ResourceLimitExceeded },
        };
        for (self.signature.roles[0..result.count], result.storage[0..result.count]) |role, *input| {
            input.* = switch (role) {
                .input_ids => self.borrow(role, &result.token_shape, tokens),
                .encoder_attention_mask => self.borrow(role, &result.encoder_mask_shape, mask),
                .decoder_attention_mask => blk: {
                    if (self.query_mask.items.len < tokens.len) {
                        const old_len = self.query_mask.items.len;
                        try self.query_mask.resize(self.allocator, tokens.len);
                        @memset(self.query_mask.items[old_len..], 1);
                    }
                    break :blk self.borrow(role, &result.token_shape, self.query_mask.items[0..tokens.len]);
                },
                .encoder_hidden_states => switch (hidden) {
                    .host => |value| .{ .host = value.borrowedView(@tagName(role)) },
                    .resident => hidden,
                },
            };
        }
    }
};

pub const DecoderInputs = struct {
    storage: [4]session_mod.StageInput = undefined,
    host_storage: [4]backends.Tensor = undefined,
    count: usize,
    token_shape: [2]i64,
    encoder_mask_shape: [2]i64,

    pub fn stageInputs(self: *const DecoderInputs) []const session_mod.StageInput {
        return self.storage[0..self.count];
    }

    pub fn hostInputs(self: *DecoderInputs) ![]const backends.Tensor {
        for (self.stageInputs(), self.host_storage[0..self.count]) |value, *host| host.* = switch (value) {
            .host => |tensor| tensor,
            .resident => return error.ExpectedHostEncoder,
        };
        return self.host_storage[0..self.count];
    }
};

pub fn decoderHiddenInput(encoder: *const EncoderOutputs, mask_len: usize) !session_mod.StageInput {
    return switch (encoder.*) {
        .host => |outputs| if (outputs.len == 0) error.NoEncoderOutput else .{ .host = outputs[0] },
        .resident => |*resident| blk: {
            if (resident.values.outputs.len != 1 or resident.shape[1] != mask_len) return error.InvalidInputShape;
            break :blk .{ .resident = .{ .value = resident.values.outputs[0], .backend = resident.values.backend, .shape = &resident.shape } };
        },
    };
}

/// A reading task without an artifact vocabulary hint keeps its existing host
/// output contract. Qualification happens before the encoder is dispatched.
pub fn outputVocabulary(decoder: backends.Session) ?usize {
    const outputs = decoder.outputInfo();
    if (outputs.len != 1 or outputs[0].dtype != .f32 or outputs[0].shape.len != 3 or outputs[0].shape[2] <= 0) return null;
    return std.math.cast(usize, outputs[0].shape[2]);
}

pub fn encodeForFinalRowWithPermit(allocator: std.mem.Allocator, encoder: backends.Session, decoder: backends.Session, inputs: []const backends.Tensor, dispatch: anytype, control: ?Control, supplied: ?*session_mod.RunPermit) !EncoderOutputs {
    return encodeWithIntent(allocator, encoder, decoder, inputs, dispatch, control, supplied, .vocabulary_row);
}

/// Only the final vocabulary row crosses the output boundary. The encoder and
/// every preceding decoder activation remain with their producing backend.
fn finalGreedyToken(allocator: std.mem.Allocator, decoder: backends.Session, encoder: *const EncoderOutputs, tokens: []const i64, mask: []const i64, vocab: usize, control: ?Control) !i32 {
    var plan = try DecoderInputPlan.init(allocator, try decoder.inputInfoForStage(.decoder));
    defer plan.deinit();
    var inputs: DecoderInputs = undefined;
    try plan.bind(&inputs, tokens, mask, try decoderHiddenInput(encoder, mask.len));
    const values = try finalVocabularyRow(allocator, decoder, inputs.stageInputs(), tokens.len, vocab, control, null);
    defer allocator.free(values);
    // Preserve the reference's first-index tie and NaN comparison behavior.
    var best: usize = 0;
    for (values[1..], 1..) |value, index| if (value > values[best]) {
        best = index;
    };
    return std.math.cast(i32, best) orelse error.LogitsSizeMismatch;
}

pub const FinalTokenPolicy = struct {
    context: *const anyopaque,
    accepts: *const fn (*const anyopaque, u32) bool,
    /// Preserve the strict scan whose initial winner is logits[0].
    seed_with_first: bool = false,
};

pub const VocabularyResult = union(enum) { row: []f32, token: u32 };

pub fn finalVocabularyRow(allocator: std.mem.Allocator, decoder: backends.Session, inputs: []const session_mod.StageInput, query_rows: usize, vocab: usize, control: ?Control, dispatch: ?@import("tensor_dispatch.zig").Dispatch) ![]f32 {
    return (try finalVocabularyResult(allocator, decoder, inputs, .{ .exact = query_rows }, vocab, control, dispatch, null)).row;
}

/// A GPU vocabulary result always crosses the host boundary as a token or
/// row. Reject forbidden transfers before launching the decoder stage.
pub fn preflightVocabularyReadback(decoder: backends.Session) !void {
    switch (decoder.backend()) {
        .cuda, .metal => try @import("transfer_audit.zig").checkDeviceHostAccess(),
        else => {},
    }
}

pub fn finalVocabularyResult(allocator: std.mem.Allocator, decoder: backends.Session, inputs: []const session_mod.StageInput, rows: VocabularyRows, vocab: usize, control: ?Control, dispatch: ?@import("tensor_dispatch.zig").Dispatch, token_policy: ?FinalTokenPolicy) !VocabularyResult {
    if (vocab == 0 or (rows == .exact and rows.exact == 0) or (rows == .prefix and rows.prefix == 0)) return error.InvalidInputShape;
    try preflightVocabularyReadback(decoder);
    var outputs = try @import("tensor_dispatch.zig").runStage(allocator, decoder, inputs, control, dispatch);
    defer outputs.deinit();
    if (outputs.outputs.len != 1) return error.InvalidDecoderOutput;
    return selectResidentVocabulary(allocator, decoder, &outputs, 0, rows, vocab, control, dispatch != null, token_policy);
}

/// A host encoder or a declined persistent upload does not require returning
/// the decoder's whole logits tensor. Publish through the same scheduler and
/// consume one row from this invocation after the numerical lane is released.
pub fn hostVocabularyResult(allocator: std.mem.Allocator, decoder: backends.Session, inputs: []const backends.Tensor, rows: VocabularyRows, vocab: usize, control: ?Control, dispatch: anytype, token_policy: ?FinalTokenPolicy) !?VocabularyResult {
    if (decoder.backend() != .cuda and decoder.backend() != .metal) return null;
    if (vocab == 0 or outputVocabulary(decoder) != vocab or !supportsSingletonStageShape(decoder.outputInfo()[0].shape, 3)) return null;
    const shared = decoder.shared_compute_context orelse return null;
    if (shared.stableBackend().vtable.sliceRows2D == null or decoder.vtable.runResident == null or
        (control != null and decoder.vtable.runResidentWithControl == null)) return null;
    const adapters = @import("tensor_dispatch.zig");
    const selected = adapters.typedDispatcher(dispatch);
    if (adapters.hasDispatcher(dispatch) and (selected == null or !selected.?.supportsResident())) return null;
    try preflightVocabularyReadback(decoder);
    var outputs = if (selected) |scheduler|
        (try scheduler.runResident(allocator, decoder, null, decoder.execution_gate, inputs, control)) orelse return error.UnexpectedResidentStageDecline
    else direct: {
        const scratch = @import("../backends/admitted_allocator.zig").AdmittedAllocator.fromAllocator(allocator);
        if (scratch) |owner| try owner.trim();
        const work = if (scratch != null) @import("antfly_platform").allocator.concurrentFallback() else allocator;
        break :direct (try decoder.runBeforeExecutionResident(.{ .host = inputs }, try decoder.planRun(inputs, null), work, control)) orelse return null;
    };
    defer outputs.deinit();
    if (outputs.outputs.len != 1) return error.InvalidDecoderOutput;
    return try selectResidentVocabulary(allocator, decoder, &outputs, 0, rows, vocab, control, true, token_policy);
}

/// The result retains the provider's admission and tensor custody across the
/// readback. Only the requested row crosses the device boundary.
pub fn residentVocabularyRow(allocator: std.mem.Allocator, decoder: backends.Session, outputs: *const session_mod.ResidentOutputs, logits_index: usize, query_rows: usize, vocab: usize, control: ?Control, published: bool) ![]f32 {
    return (try residentVocabularyResult(allocator, decoder, outputs, logits_index, query_rows, vocab, control, published, null)).row;
}

pub fn residentVocabularyResult(allocator: std.mem.Allocator, decoder: backends.Session, outputs: *const session_mod.ResidentOutputs, logits_index: usize, query_rows: usize, vocab: usize, control: ?Control, published: bool, token_policy: ?FinalTokenPolicy) !VocabularyResult {
    return selectResidentVocabulary(allocator, decoder, outputs, logits_index, .{ .exact = query_rows }, vocab, control, published, token_policy);
}

/// Resident suffix execution fixes an exact output shape. Full-prefix decoders
/// may return a padded prefix or just the final row.
pub const VocabularyRows = union(enum) { exact: usize, prefix: usize, last };

pub fn selectResidentVocabulary(allocator: std.mem.Allocator, decoder: backends.Session, outputs: *const session_mod.ResidentOutputs, logits_index: usize, rows: VocabularyRows, vocab: usize, control: ?Control, published: bool, token_policy: ?FinalTokenPolicy) !VocabularyResult {
    if (vocab == 0 or logits_index >= outputs.outputs.len) return error.InvalidDecoderOutput;
    const logits = outputs.outputs[logits_index];
    var operation_scope: @import("backend_operation.zig").Scope = undefined;
    const operation = @import("backend_operation.zig");
    if (published)
        try operation.enterPublishedInto(outputs.backend, control, &operation_scope)
    else
        try operation.enterInto(outputs.backend, null, outputs.backend.operationToken(), .legacy_unknown_frame, &operation_scope);
    errdefer operation_scope.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    const width = std.math.cast(i64, vocab) orelse return error.ResourceLimitExceeded;
    const available: usize = geometry: {
        if (rows != .last) {
            const requested = if (rows == .exact) rows.exact else rows.prefix;
            if (requested == 0) return error.InvalidDecoderOutput;
            const expected = [_]i64{ 1, std.math.cast(i64, requested) orelse return error.ResourceLimitExceeded, width };
            if (try outputs.backend.tensorShapeMatches(logits, &expected)) |matches| {
                if (matches) break :geometry requested;
                if (rows == .exact) return error.InvalidDecoderOutput;
            }
        }
        const actual = (try outputs.backend.tensorShapeFixed(3, logits)) orelse return error.InvalidDecoderOutput;
        if (actual[0] != 1 or actual[1] <= 0 or actual[2] != width) return error.InvalidDecoderOutput;
        const count = std.math.cast(usize, actual[1]) orelse return error.ResourceLimitExceeded;
        if (rows == .exact and rows.exact != count) return error.InvalidDecoderOutput;
        break :geometry count;
    };
    const selected = if (rows == .prefix) rows.prefix else available;
    if (selected == 0 or selected > available) return error.InvalidDecoderOutput;
    const knows_dtype = outputs.backend.vtable.tensorDType != null;
    if (knows_dtype and try outputs.backend.tensorDType(logits) != .f32) return error.InvalidDecoderOutput;
    if (control) |active| try active.check();
    if (token_policy) |policy| {
        const backend = outputs.backend;
        if (selected == available and knows_dtype and (backend.kind() == .cuda or backend.kind() == .metal)) {
            // The token reduction performs a synchronous scalar download.
            // Admit that transfer before either provider encodes the kernel.
            try @import("transfer_audit.zig").checkDeviceHostAccess();
            const candidate = candidate: {
                var guard = if (control) |active| try active.enterUninterruptible(decoder.interruption()) else null;
                defer if (guard) |*scope| scope.deinit();
                break :candidate if (policy.seed_with_first)
                    try backend.argmaxLastRowFirstSeeded(logits, selected, vocab)
                else
                    try backend.argmaxLastRow(logits, selected, vocab);
            };
            if (control) |active| try active.check();
            if (candidate) |token| {
                if (token >= vocab) return error.InvalidDecoderOutput;
                // Only the ordinary reduction uses zero as an ambiguous sentinel.
                if ((policy.seed_with_first or token != 0) and policy.accepts(policy.context, token)) {
                    try operation_scope.finish();
                    return .{ .token = token };
                }
            }
        }
    }
    const values = readback: {
        var guard = if (control) |active| try active.enterUninterruptible(decoder.interruption()) else null;
        defer if (guard) |*scope| scope.deinit();
        const result = try readResidentVocabularyRow(allocator, outputs.backend, logits, selected - 1, available, vocab, knows_dtype);
        errdefer allocator.free(result);
        if (result.len != vocab) return error.InvalidDecoderOutput;
        if (control) |active| try active.check();
        break :readback result;
    };
    errdefer allocator.free(values);
    try operation_scope.finish();
    return .{ .row = values };
}

fn readResidentVocabularyRow(allocator: std.mem.Allocator, backend: *const @import("../ops/ops.zig").ComputeBackend, logits: @import("../ops/ops.zig").CT, index: usize, rows: usize, vocab: usize, knows_dtype: bool) ![]f32 {
    const kernels = if (backend.vtable.kernels) |table|
        if (table.accepts(backend.vtable)) table else null
    else
        null;
    var destination: ?[]f32 = null;
    defer if (destination) |buffer| allocator.free(buffer);
    if (rows > 1 and knows_dtype) {
        if (kernels) |table| if (table.readFloat32Into != null) {
            const offset = try std.math.mul(usize, index, vocab);
            const buffer = try allocator.alloc(f32, vocab);
            destination = buffer;
            if (try backend.readFloat32RangeInto(logits, offset, buffer)) {
                destination = null;
                return buffer;
            }
        };
    }

    // A single typed row already describes the complete requested output.
    const direct = rows == 1 and knows_dtype;
    const row = if (direct) logits else selected: {
        const slice = backend.vtable.sliceRows2D orelse return error.UnexpectedResidentStageDecline;
        break :selected try slice(backend.ptr, logits, index, 1, vocab);
    };
    defer if (!direct) backend.free(row);
    if (kernels) |table| if (table.readFloat32Into != null) {
        const buffer = destination orelse try allocator.alloc(f32, vocab);
        destination = buffer;
        if (try backend.readFloat32Into(row, buffer)) {
            destination = null;
            return buffer;
        }
    };
    if (destination) |buffer| allocator.free(buffer);
    destination = null;
    return backend.toFloat32(row, allocator);
}

test "encoder decoder resident stages retain hidden state and materialize only the final vocabulary row" {
    const a = std.testing.allocator;
    const build = @import("build_options");
    const imported = @import("../backends/imported_onnx_session.zig");
    const audit_mod = @import("transfer_audit.zig");
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try @import("testing/encoder_decoder.zig").write(a, temp.dir, "encoder.onnx", true);
    try @import("testing/encoder_decoder.zig").writeConfigured(a, temp.dir, "dynamic.onnx", true, .{ .dynamic_hidden_output = true });
    const dynamic_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..], "dynamic.onnx" });
    defer a.free(dynamic_path);
    try @import("testing/encoder_decoder.zig").writeConfigured(a, temp.dir, "decoder.onnx", false, .{ .dynamic_token_input = true });
    const encoder_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..], "encoder.onnx" });
    defer a.free(encoder_path);
    const decoder_path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..], "decoder.onnx" });
    defer a.free(decoder_path);
    var input = try backends.Tensor.initFloat32(a, "features", &.{ 1, 2, 4 }, &.{ -2, 1, 2, -1, 3, -1, 1, 0 });
    defer input.deinit();
    for ([_]backends.BackendType{ .native, .metal, .cuda }) |kind| {
        if (kind == .metal) {
            if (comptime !build.enable_metal) continue;
            if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) continue;
        }
        if (kind == .cuda and comptime !build.enable_cuda) continue;
        const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
        defer domain.release();
        defer {
            _ = @import("resource_retirement.zig").poll();
            std.testing.expectEqualDeep(@import("../runtime/tier/memory.zig").AdmissionAmounts{}, domain.controller.snapshot()) catch @panic("stage storage outlived model teardown");
        }
        var encoder = imported.createSessionWithOptions(a, encoder_path, kind, .{ .graph_runtime_strategy = .compiled_preferred }) catch |err| switch (err) {
            error.CudaUnavailable, error.NoCudaDevices => continue,
            else => return err,
        };
        var encoder_open = true;
        defer if (encoder_open) encoder.close();
        var decoder = try imported.createSessionWithOptions(a, decoder_path, kind, .{ .graph_runtime_strategy = .compiled_preferred, .shared_backend_ctx = encoder.shared_compute_context });
        defer decoder.close();
        // Managed serving binds every physical model to the controller's
        // independently retained domain. Receiver storage can outlive the encoder.
        encoder.model_lifetime.?.admission_domain = domain.pin();
        decoder.model_lifetime.?.admission_domain = domain.pin();
        encoder.run_admission = .{ .controller = &domain.controller, .backend_class = if (kind == .native) .cpu else .gpu, .limits = .{}, .static_workspace_bytes = 1, .check_live_memory = false };
        const control = Control{ .native_call_policy = .in_process };
        try std.testing.expectEqual(PlacementReason.resident_pair, residentPairPlacement(encoder, decoder, true));
        if (kind != .native) {
            // Expose only the host publication ABI of the real encoder. The
            // independent decoder must own its copy before that result retires.
            const HostEncoder = struct {
                inner: backends.Session,
                calls: usize = 0,
                fn self(raw: *anyopaque) *@This() {
                    return @ptrCast(@alignCast(raw));
                }
                fn backend(raw: *anyopaque) backends.BackendType {
                    return self(raw).inner.backend();
                }
                fn inputs(raw: *anyopaque) []const backends.TensorInfo {
                    return self(raw).inner.inputInfo();
                }
                fn outputs(raw: *anyopaque) []const backends.TensorInfo {
                    return self(raw).inner.outputInfo();
                }
                fn run(raw: *anyopaque, values: []const backends.Tensor, work: std.mem.Allocator) ![]backends.Tensor {
                    self(raw).calls += 1;
                    return self(raw).inner.run(values, work);
                }
                fn close(_: *anyopaque) void {}
                const table = backends.Session.VTable{ .backend = backend, .inputInfo = inputs, .outputInfo = outputs, .run = run, .close = close };
            };
            var external = HostEncoder{ .inner = encoder };
            const host_encoder = backends.Session{ .ptr = &external, .vtable = &HostEncoder.table };
            var observed = @import("diagnostics.zig").Diagnostics{};
            observed.configure(true);
            var receiver = decoder;
            receiver.invocation_diagnostics = .{ .diagnostics = &observed };
            receiver.run_admission = encoder.run_admission;
            try std.testing.expectEqual(PlacementReason.host_encoder_upload, residentPairPlacement(host_encoder, receiver, false));
            const banks = @import("stage_transfer.zig").bankLedger(kind, kind);
            const before = banks.snapshot().activation;
            var imported_hidden = try encode(a, host_encoder, receiver, &.{input}, null, null);
            var hidden_owned = true;
            defer if (hidden_owned) imported_hidden.deinit(a);
            try std.testing.expect(imported_hidden == .resident);
            const receipt = observed.snapshot().?.report.?.stage_placement.?;
            try std.testing.expectEqual(PlacementReason.host_encoder_upload, receipt.reason);
            try std.testing.expectEqual(.upload, receipt.transfer.?.transport);
            try std.testing.expectEqual(@as(usize, 32), receipt.transfer.?.logical_bytes);
            try std.testing.expect(receipt.transfer.?.receiver_backing_bytes.? >= 32);
            const host = try imported_hidden.resident.values.materializeFloat32(a, encoder.outputInfo(), null);
            defer {
                for (host) |*tensor| tensor.deinit();
                a.free(host);
            }
            try std.testing.expectEqualSlices(f32, &.{ 0, 1, 2, 0, 3, 0, 1, 0 }, host[0].asFloat32());
            const during = receipt.transfer.?.observed_process_pair_banks.?;
            try std.testing.expectEqual(before.leases_created + 1, during.leases_created);
            try std.testing.expectEqual(before.backing_live_bytes.? + receipt.transfer.?.receiver_backing_bytes.?, during.backing_live_bytes.?);
            const retained = try imported_hidden.resident.values.retainResources(a);
            imported_hidden.deinit(a);
            hidden_owned = false;
            const still_live = banks.snapshot().activation;
            retained.release();
            const after = observed.snapshot().?.report.?.stage_placement.?.transfer.?.observed_process_pair_banks.?;
            try std.testing.expectEqual(during.leases_released, still_live.leases_released);
            try std.testing.expectEqual(before.leases_released + 1, after.leases_released);
            try std.testing.expectEqual(before.backing_live_bytes, after.backing_live_bytes);
            receiver.run_admission.?.limits.backend_limit_bytes = 1;
            var refused = try encode(a, host_encoder, receiver, &.{input}, null, null);
            defer refused.deinit(a);
            try std.testing.expectEqual(@as(usize, 2), external.calls);
            try std.testing.expect(refused == .host);
            try std.testing.expectEqualSlices(f32, host[0].asFloat32(), refused.host[0].asFloat32());
            try std.testing.expectEqual(PlacementReason.stage_storage, observed.snapshot().?.report.?.stage_placement.?.reason);

            receiver.run_admission = encoder.run_admission;
            var numerical = try @import("decoder_stage.zig").Decoder.initWithOptions(a, receiver, &refused, 2, &.{ 1, 1 }, 4, control, .{ .allow_native = false, .allow_merged = false });
            defer numerical.deinit();
            {
                var strict = audit_mod.Audit{ .forbid_activation_readbacks = true };
                try audit_mod.begin(&strict);
                defer audit_mod.end();
                try std.testing.expectError(error.DeviceReadbackForbidden, numerical.stepFullPrefix(&.{ 0, 1 }, null));
                try std.testing.expectEqual(@as(u64, 0), strict.upload_calls);
            }
            {
                var probe = audit_mod.Audit{};
                try audit_mod.begin(&probe);
                defer audit_mod.end();
                var selected_row = try numerical.stepFullPrefix(&.{ 0, 1 }, null);
                defer selected_row.deinit();
                try std.testing.expectEqualSlices(f32, &.{ -3, 0, -1, 0 }, selected_row.logits);
                try std.testing.expectEqual(@as(usize, 0), selected_row.host_outputs.len);
                try std.testing.expectEqual(@as(u64, 4 * @sizeOf(f32)), probe.download_bytes);
            }
        }
        const Mismatched = struct {
            fn outputInfo(_: *anyopaque) []const backends.TensorInfo {
                return &.{.{ .name = "encoder_hidden_states", .dtype = .f32, .shape = &.{ 2, -1, 4 } }};
            }
            fn inputInfo(_: *anyopaque) []const backends.TensorInfo {
                return &.{
                    .{ .name = "input_ids", .dtype = .i64, .shape = &.{ 1, 2 } },
                    .{ .name = "encoder_hidden_states", .dtype = .f32, .shape = &.{ 1, 2, 5 } },
                };
            }
        };
        var bad_decoder = decoder;
        var bad_table = decoder.vtable.*;
        bad_table.inputInfo = Mismatched.inputInfo;
        bad_decoder.vtable = &bad_table;
        try std.testing.expectEqual(PlacementReason.unsupported_decoder_signature, residentPairPlacement(encoder, bad_decoder, true));
        var bad_encoder = encoder;
        var bad_encoder_table = encoder.vtable.*;
        bad_encoder_table.outputInfo = Mismatched.outputInfo;
        bad_encoder.vtable = &bad_encoder_table;
        try std.testing.expectEqual(PlacementReason.unsupported_encoder_signature, residentPairPlacement(bad_encoder, decoder, true));
        {
            var dynamic_encoder = try imported.createSessionWithOptions(a, dynamic_path, kind, .{ .graph_runtime_strategy = .compiled_preferred, .shared_backend_ctx = encoder.shared_compute_context });
            defer dynamic_encoder.close();
            dynamic_encoder.model_lifetime.?.admission_domain = domain.pin();
            dynamic_encoder.run_admission = encoder.run_admission;
            try std.testing.expectEqual(PlacementReason.resident_pair, residentPairPlacement(dynamic_encoder, bad_decoder, true));
            try std.testing.expectError(error.InvalidEncoderOutput, encode(a, dynamic_encoder, bad_decoder, &.{input}, null, control));
        }
        const Broker = struct {
            calls: usize = 0,
            encoder_calls: usize = 0,
            fn resident(raw: *anyopaque, _: @import("tensor_dispatch.zig").Task, work: std.mem.Allocator, _: backends.Session, supplied: ?*session_mod.RunPermit, _: ?*std.atomic.Mutex, inputs: []const backends.Tensor, active: ?Control) !?session_mod.ResidentOutputs {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.encoder_calls += 1;
                const permit = supplied orelse return error.InvalidStagePermit;
                try permit.prepareResidentOutputRetirement();
                return permit.runResidentWithControl(inputs, work, active);
            }
            fn host(_: *anyopaque, _: @import("tensor_dispatch.zig").Task, _: std.mem.Allocator, _: backends.Session, _: ?*session_mod.RunPermit, _: ?*std.atomic.Mutex, _: []const backends.Tensor, _: ?Control) ![]backends.Tensor {
                return error.UnexpectedHostDecoder;
            }
            fn stage(raw: *anyopaque, _: @import("tensor_dispatch.zig").Task, work: std.mem.Allocator, target: backends.Session, bindings: []const session_mod.StageInput, active: ?Control) !session_mod.ResidentOutputs {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.calls += 1;
                for (bindings) |binding| if (binding == .resident) {
                    return (try target.runStageInputsWithControl(bindings, work, active)) orelse error.UnexpectedResidentStageDecline;
                };
                return error.ExpectedResidentEncoder;
            }
        };
        var broker = Broker{};
        const dispatch = @import("tensor_dispatch.zig").Dispatch{ .ptr = &broker, .task = .generate, .run_stage_fn = Broker.stage, .run_resident_fn = Broker.resident, .run_fn = Broker.host };
        var encoded = blk: {
            var audit = audit_mod.Audit{ .forbid_activation_readbacks = true };
            try audit_mod.begin(&audit);
            defer audit_mod.end();
            var permit = try encoder.admitInputs(&.{input}, a, null);
            defer permit.deinit();
            try prepareEncoderPermit(encoder, decoder, null, control, .resident, &permit);
            var result = try encodeWithPermit(a, encoder, decoder, &.{input}, null, control, &permit);
            errdefer result.deinit(a);
            try std.testing.expect(permit.lease == null);
            try std.testing.expect(result.resident.values.resource_lease != null);
            try std.testing.expect(result == .resident);
            try std.testing.expectEqual([3]i64{ 1, 2, 4 }, try residentEncoderShape(encoder.outputInfo(), &result.resident.values));
            const dynamic = [_]backends.TensorInfo{.{ .name = encoder.outputInfo()[0].name, .dtype = .f32, .shape = &.{ 1, -1, 4 } }};
            try std.testing.expectEqual(result.resident.shape, try residentEncoderShape(&dynamic, &result.resident.values));
            var wrong_width = dynamic;
            wrong_width[0].shape = &.{ 1, -1, 5 };
            try std.testing.expectError(error.InvalidEncoderOutput, residentEncoderShape(&wrong_width, &result.resident.values));
            try std.testing.expectEqual(@as(u64, 0), audit.download_bytes);
            try std.testing.expectEqual(@as(u64, 0), audit.host_access_bytes);
            break :blk result;
        };
        defer encoded.deinit(a);
        // The decoder always emits two rows, even for a single query token.
        // Full-prefix tasks choose the requested position. Other decoder APIs
        // consume the final available row from the same resident invocation.
        const Decoder = @import("decoder_stage.zig").Decoder;
        for ([_]@FieldType(Decoder.Options, "output_rows"){ .full_prefix, .final_available }) |convention| {
            var padded = try Decoder.initWithOptions(a, decoder, &encoded, 2, &.{ 1, 1 }, 4, control, .{ .allow_native = false, .allow_merged = false, .output_rows = convention });
            defer padded.deinit();
            var selected = try padded.stepFullPrefix(&.{0}, null);
            defer selected.deinit();
            const expected: []const f32 = if (convention == .full_prefix) &.{ 0, -1, -2, 0 } else &.{ -3, 0, -1, 0 };
            try std.testing.expectEqualSlices(f32, expected, selected.logits);
            try std.testing.expectEqual(@as(usize, 0), selected.host_outputs.len);
        }
        try std.testing.expectError(error.InvalidDecoderOutput, residentVocabularyRow(a, decoder, &encoded.resident.values, 0, 1, 4, control, false));

        {
            var permit = try encoder.admitInputs(&.{input}, a, null);
            defer permit.deinit();
            try prepareEncoderPermit(encoder, decoder, dispatch, control, .resident, &permit);
            try std.testing.expect(permit.output_retirement_shell == null);
            var scheduled = try encodeWithPermit(a, encoder, decoder, &.{input}, dispatch, control, &permit);
            defer scheduled.deinit(a);
            try std.testing.expect(scheduled == .resident);
            try std.testing.expectEqual(@as(usize, 1), broker.encoder_calls);
        }
        encoder.close();
        encoder_open = false;
        for (0..3) |_| {
            var audit = audit_mod.Audit{};
            const token = blk: {
                try audit_mod.begin(&audit);
                defer audit_mod.end();
                break :blk try finalGreedyToken(a, decoder, &encoded, &.{ 0, 1 }, &.{ 1, 1 }, 4, control);
            };
            try std.testing.expectEqual(@as(i32, 1), token);
            if (kind != .native) try std.testing.expectEqual(@as(u64, 4 * @sizeOf(f32)), audit.download_bytes);
        }
        var numerical = try @import("decoder_stage.zig").Decoder.initWithOptions(a, decoder, &encoded, 2, &.{ 1, 1 }, 4, control, .{ .allow_native = false });
        defer numerical.deinit();
        var row = try numerical.stepFullPrefix(&.{ 0, 1 }, dispatch);
        defer row.deinit();
        try std.testing.expectEqual(@as(usize, 1), broker.calls);
        try std.testing.expectEqual(@as(usize, 4), row.logits.len);
        try std.testing.expect(row.logits[1] > row.logits[0]);
        const Policy = struct {
            fn accepts(raw: *const anyopaque, token: u32) bool {
                const expected: *const u32 = @ptrCast(@alignCast(raw));
                return token == expected.*;
            }
        };
        const accepted: u32 = 1;
        const rejected: u32 = 2;
        var choice = try numerical.stepFullPrefixSelecting(&.{ 0, 1 }, dispatch, .{
            .context = &accepted,
            .accepts = Policy.accepts,
        });
        defer choice.deinit();
        if (kind == .native) {
            try std.testing.expectEqualSlices(f32, row.logits, choice.logits);
        } else {
            try std.testing.expectEqual(@as(?u32, 1), choice.token);
            try std.testing.expectEqual(@as(usize, 0), choice.logits.len);
        }
        if (kind != .native) {
            const strict = FinalTokenPolicy{
                .context = &accepted,
                .accepts = struct {
                    fn accept(_: *const anyopaque, _: u32) bool {
                        return true;
                    }
                }.accept,
                .seed_with_first = true,
            };
            var actual = try numerical.stepFullPrefixSelecting(&.{ 0, 1 }, null, strict);
            defer actual.deinit();
            try std.testing.expectEqual(@as(?u32, 1), actual.token);

            const nan = std.math.nan(f32);
            const inf = std.math.inf(f32);
            const lowest = -std.math.floatMax(f32);
            const cases = [_]struct { values: [4]f32, winner: u32 }{
                .{ .values = .{ nan, 7, 7, -1 }, .winner = 0 },
                .{ .values = .{ nan, nan, nan, nan }, .winner = 0 },
                .{ .values = .{ 0, nan, inf, inf }, .winner = 2 },
                .{ .values = .{ 1, 9, 9, 3 }, .winner = 1 },
                .{ .values = .{ 9, 9, nan, -inf }, .winner = 0 },
                .{ .values = .{ -inf, lowest, nan, -inf }, .winner = 1 },
            };
            for (cases) |fixture| {
                var seeded = encoded.resident.values;
                const logits = try seeded.backend.fromFloat32Shape(&fixture.values, &.{ 1, 1, 4 });
                defer seeded.backend.free(logits);
                var handles = [_]@import("../ops/ops.zig").CT{logits};
                seeded.outputs = &handles;
                switch (try residentVocabularyResult(a, decoder, &seeded, 0, 1, 4, control, false, strict)) {
                    .token => |token| try std.testing.expectEqual(fixture.winner, token),
                    .row => |scores| {
                        defer a.free(scores);
                        // The CUDA scalar reduction uses -FLT_MAX as a
                        // sentinel. Only its ambiguous zero needs the row.
                        try std.testing.expect(kind == .cuda and fixture.values[0] == -inf);
                        try std.testing.expectEqualSlices(u8, std.mem.asBytes(&fixture.values), std.mem.sliceAsBytes(scores));
                    },
                }
            }
        }
        var fallback = try numerical.stepFullPrefixSelecting(&.{ 0, 1 }, dispatch, .{
            .context = &rejected,
            .accepts = Policy.accepts,
        });
        defer fallback.deinit();
        try std.testing.expectEqual(@as(?u32, null), fallback.token);
        try std.testing.expectEqualSlices(f32, row.logits, fallback.logits);
        try std.testing.expectEqual(@as(usize, 3), broker.calls);
        const retained = try encoded.resident.values.backend.toFloat32(encoded.resident.values.outputs[0], a);
        defer a.free(retained);
        try std.testing.expectEqualSlices(f32, &.{ 0, 1, 2, 0, 3, 0, 1, 0 }, retained);
        if (kind == .native) {
            var invalid = encoded.resident.values;
            const integer_logits = (try invalid.backend.fromInt32Shape(&.{ 0, 1, 2, 3, 4, 5, 6, 7 }, &.{ 1, 2, 4 })) orelse return error.TestUnexpectedResult;
            defer invalid.backend.free(integer_logits);
            var invalid_values = [_]@import("../ops/ops.zig").CT{integer_logits};
            invalid.outputs = &invalid_values;
            try std.testing.expectError(error.InvalidDecoderOutput, residentVocabularyRow(a, decoder, &invalid, 0, 2, 4, control, false));

            const Case = struct {
                fn run(allocator: std.mem.Allocator, target: backends.Session, values: *const EncoderOutputs) !void {
                    const token = try finalGreedyToken(allocator, target, values, &.{ 0, 1 }, &.{ 1, 1 }, 4, null);
                    try std.testing.expectEqual(@as(i32, 1), token);
                }
            };
            try platform.allocator.checkAllAllocationFailures(a, Case.run, .{ decoder, @as(*const EncoderOutputs, &encoded) });
        }
    }
}

test "decoder input owner borrows real token hidden and encoder mask storage and owns only query mask" {
    const a = std.testing.allocator;
    const shape = [_]i64{ 1, 2 };
    const signature = [_]backends.TensorInfo{
        .{ .name = "input_ids", .dtype = .i64, .shape = &shape },
        .{ .name = "encoder_attention_mask", .dtype = .i64, .shape = &shape },
        .{ .name = "decoder_attention_mask", .dtype = .i64, .shape = &shape },
        .{ .name = "encoder_hidden_states", .dtype = .f32, .shape = &.{ 1, 2, 4 } },
    };
    const tokens = [_]i64{ 7, 9 };
    const mask = [_]i64{ 1, 0 };
    var hidden = try backends.Tensor.initFloat32(a, "original_hidden", &.{ 1, 2, 4 }, &.{ 1, 2, 3, 4, 5, 6, 7, 8 });
    defer hidden.deinit();
    const Case = struct {
        fn run(allocator: std.mem.Allocator, infos: []const backends.TensorInfo, ids: []const i64, encoder_mask: []const i64, encoded: backends.Tensor) !void {
            var plan = try DecoderInputPlan.init(allocator, infos);
            defer plan.deinit();
            var inputs: DecoderInputs = undefined;
            try plan.bind(&inputs, ids, encoder_mask, .{ .host = encoded });
            const host = try inputs.hostInputs();
            try std.testing.expect(host[0].data.ptr == std.mem.sliceAsBytes(ids).ptr);
            try std.testing.expect(host[1].data.ptr == std.mem.sliceAsBytes(encoder_mask).ptr);
            try std.testing.expect(host[3].data.ptr == encoded.data.ptr);
            try std.testing.expectEqualSlices(i64, &.{ 1, 1 }, host[2].asInt64());
            try std.testing.expectEqualSlices(i64, &.{ 1, 2 }, host[0].shape);
            try std.testing.expectEqualStrings("encoder_hidden_states", host[3].name);
            const mask_storage = host[2].data.ptr;
            try plan.bind(&inputs, ids[0..1], encoder_mask, .{ .host = encoded });
            const rebound = try inputs.hostInputs();
            try std.testing.expectEqual(mask_storage, rebound[2].data.ptr);
            try std.testing.expectEqualSlices(i64, &.{1}, rebound[2].asInt64());
            try std.testing.expectEqualSlices(i64, &.{ 1, 1 }, rebound[0].shape);
        }
    };
    try platform.allocator.checkAllAllocationFailures(a, Case.run, .{ @as([]const backends.TensorInfo, &signature), @as([]const i64, &tokens), @as([]const i64, &mask), hidden });
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 5, 6, 7, 8 }, hidden.asFloat32());
    try std.testing.expectEqualSlices(i64, &.{ 7, 9 }, &tokens);
    try std.testing.expectEqualSlices(i64, &.{ 1, 0 }, &mask);
}

test "encoder cold preparation shares host fallback and typed dispatcher qualification" {
    const Fixture = struct {
        fn kind(_: *anyopaque) backends.BackendType {
            return .native;
        }
        fn info(_: *anyopaque) []const backends.TensorInfo {
            return &.{};
        }
        fn run(_: *anyopaque, _: []const backends.Tensor, _: std.mem.Allocator) ![]backends.Tensor {
            return error.UnexpectedRun;
        }
        fn close(_: *anyopaque) void {}
        const table = backends.Session.VTable{ .backend = kind, .inputInfo = info, .outputInfo = info, .run = run, .close = close };
    };
    const Dispatch = struct {
        fn supportsResident(_: *@This()) bool {
            return false;
        }
        fn runResident(_: *@This(), _: std.mem.Allocator, _: backends.Session, _: ?*session_mod.RunPermit, _: ?*std.atomic.Mutex, _: []const backends.Tensor, _: ?Control) !?session_mod.ResidentOutputs {
            return error.UnexpectedRun;
        }
    };
    var marker: u8 = 0;
    const session = backends.Session{ .ptr = &marker, .vtable = &Fixture.table };
    var permit = session_mod.RunPermit{ .session = session, .lease = null };
    defer permit.deinit();
    try prepareEncoderPermit(session, session, null, null, .resident, &permit);
    try std.testing.expect(permit.output_retirement_shell == null);
    var dispatcher = Dispatch{};
    try prepareEncoderPermit(session, session, &dispatcher, null, .incremental, &permit);
    try std.testing.expect(permit.output_retirement_shell == null);
    try std.testing.expect(!encoderRoute(session, session, &dispatcher, null, .incremental).isResident());
    try std.testing.expectEqual(PlacementReason.dispatcher_host_only, encoderRoute(session, session, &dispatcher, null, .incremental).placement);
    try std.testing.expectEqual(PlacementReason.no_source_context, residentPairPlacement(session, session, false));
    try prepareEncoderPermit(session, session, null, null, .vocabulary_row, &permit);
    try std.testing.expect(permit.output_retirement_shell == null);
    try std.testing.expectEqual(PlacementReason.unknown_decoder_vocabulary, encoderRoute(session, session, null, null, .vocabulary_row).placement);
    var diagnostics = @import("diagnostics.zig").Diagnostics{};
    diagnostics.configure(true);
    publishPlacement(&diagnostics, .native, .cuda, .foreign_context, null);
    const observed = diagnostics.snapshot().?;
    try std.testing.expectEqual(PlacementReason.foreign_context, observed.report.?.stage_placement.?.reason);
    try std.testing.expect(observed.execution == null);
    try std.testing.expect(observed.report.?.transfers == null);
}
