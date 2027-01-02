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

//! What the plan executor may assume about `ComputeBackend` entries, by
//! name. Everything else about an entry comes from its signature.

const std = @import("std");

pub const Op = std.meta.FieldEnum(@import("../ops/ops.zig").ComputeBackend.VTable);

/// The signature determines whether a call can be deferred. This catalog
/// records the exceptions and the corresponding graph lowering together.
/// Unlisted entries retain effects and have no optional trace callback.
pub const Entry = struct {
    behavior: enum {
        ordinary,
        pure, // An unread tensor can be dropped.
        write, // Ordered mutation with no result.
        query, // Fixed backend property, no segment boundary.
        // Device math fed from and returned to host memory only (a loss
        // gradient over downloaded logits): no tensor operand, so it runs at
        // once on the wrapped backend, untranslated, without ending the
        // pending segment.
        host,
        readback, // Shared immutable weights can bypass pending work.
        stateful, // Optional answer depends on residency, never predict.
        borrowed, // Settle producers before translating nested operands.
        free,
        weight,
        // Reads host data only, no tensor: runs at once on the wrapped
        // backend without ending the pending segment, so a host upload never
        // lands inside a segment's frame (a CUDA graph refuses host copies).
        // On a backend whose frames hold buffers (Metal) it stays a node of
        // the segment, where the frame takes the copy.
        immediate,
        // An immutable model tensor named by host data only (a weight, a
        // derived table): the plan's first call runs it and later calls with
        // the same operands, in this forward or later ones, get the same
        // handle, without a node. Freed when the plan is unbound.
        persistent,
    } = .ordinary,
    trace: ?[]const u8 = null,
    tensor: ?@import("ml").graph.calls.Instruction = null,
    /// Exempts an entry `borrowsOperands` would otherwise catch by name
    /// (its signature holds no host memory the segment arena would need to
    /// copy; it returns a retained device view, refcounted the same as any
    /// other tensor). Checked once by name instead of loosening the marker
    /// list itself.
    device_view: bool = false,
};

pub fn entry(comptime op: Op) Entry {
    return switch (op) {
        .backendKind => .{ .behavior = .query, .trace = "backendKind" },
        .deinitBackend => .{ .trace = "deinitBackend" },
        .freeTensor => .{ .behavior = .free, .trace = "freeTensor" },
        .getWeight => .{ .behavior = .weight, .trace = "getWeight" },
        .acquireWeight => .{ .trace = "getWeight" },
        // A host-side hint by name: it reads no tensor, so it runs at once
        // without ending the pending segment.
        .prefetchWeightHint => .{ .behavior = .query, .trace = "prefetchWeightHint" },
        // A model's scalar clamp bounds by name, looked up or published as
        // host values: it reads no tensor, so it runs at once without ending
        // the pending segment (the USM audio layers ask for them per layer).
        .modelScalarBounds => .{ .behavior = .query },
        .drainPrefetchBudget => .{ .trace = "drainPrefetchBudget" },
        .embeddingLookupTensor => .{ .tensor = .fused_embedding_lookup },
        .scaledDotProductAttentionFull => .{ .tensor = .fused_sdpa },
        .embeddingLookup => .{ .tensor = .fused_embedding_lookup, .trace = "embeddingLookup" },
        .linear => .{ .tensor = .fused_linear, .behavior = .pure, .trace = "linearOp" },
        .linearNoBias => .{ .tensor = .fused_linear_no_bias, .behavior = .pure, .trace = "linearNoBiasOp" },
        .layerNorm => .{ .tensor = .fused_layer_norm, .behavior = .pure, .trace = "layerNormOp" },
        .rmsNorm => .{ .tensor = .fused_rms_norm, .behavior = .pure, .trace = "rmsNormOp" },
        .gelu => .{ .tensor = .fused_gelu, .behavior = .pure, .trace = "geluOp" },
        .geluExact => .{ .tensor = .fused_gelu_exact, .behavior = .pure, .trace = "geluExactOp" },
        .relu => .{ .tensor = .fused_relu, .behavior = .pure, .trace = "reluOp" },
        .silu => .{ .tensor = .fused_silu, .trace = "siluOp" },
        .quickGelu => .{ .tensor = .fused_quick_gelu, .behavior = .pure, .trace = "quickGeluOp" },
        .sigmoid => .{ .tensor = .fused_sigmoid, .behavior = .pure, .trace = "sigmoidOp" },
        .tanh_act => .{ .tensor = .fused_tanh_act, .trace = "tanhActOp" },
        .concat => .{ .behavior = .pure, .trace = "concatOp" },
        .add => .{ .tensor = .fused_elem_add, .behavior = .pure, .trace = "addOp" },
        .residual => .{ .behavior = .borrowed, .trace = "residualOp" },
        .addMultiplyScalarTensor => .{ .trace = "addMultiplyScalarTensorOp" },
        .scaledDotProductAttention => .{ .tensor = .fused_sdpa, .trace = "sdpaOp" },
        .causalSelfAttention => .{ .tensor = .fused_causal_self_attention, .trace = "causalSelfAttentionOp" },
        .localRelativeAttention => .{ .trace = "localRelativeOp" },
        .crossAttention => .{ .trace = "crossAttentionOp" },
        .relativePositionBias => .{ .trace = "relativePositionBiasOp" },
        .disentangledRelativeAttention => .{ .trace = "debertaOp" },
        .disentangledRelativeAttentionBackward => .{ .trace = "debertaBackwardOp" },
        .compactDebertaRelativeProjectionEnabled => .{ .behavior = .query },
        .boundaryUpload => .{ .behavior = .immediate },
        .boundaryWeight => .{ .behavior = .persistent },
        .boundaryActivation, .boundaryLinear, .boundaryEmbedding, .boundaryKernel, .relativeBoundaryAttention, .boundaryFusedFfn => .{ .behavior = .pure },
        .boundaryFusedFfnAvailable => .{ .behavior = .query },
        .boundaryResidentPreparation, .boundaryPublishDerived => .{ .behavior = .write },
        .boundaryQkv => .{},
        .stageReadback => .{ .behavior = .pure },
        .windowedSelfAttention => .{ .trace = "windowedSelfAttentionOp" },
        .channelSelfAttention => .{ .trace = "channelSelfAttentionOp" },
        .segmentAttention => .{ .behavior = .borrowed, .tensor = .fused_segment_attention, .trace = "segmentAttentionOp" },
        .segmentAttentionGrouped => .{ .behavior = .borrowed, .tensor = .fused_segment_attention, .trace = "segmentAttentionGroupedOp" },
        .tokenGridConv2d => .{ .trace = "tokenGridConv2dOp" },
        .multiply => .{ .tensor = .fused_elem_multiply, .trace = "multiplyOp" },
        .conv1d => .{ .behavior = .pure, .trace = "conv1dOp" },
        .conv2d => .{ .behavior = .pure, .trace = "conv2dOp" },
        .channelLayerNormRelu => .{ .trace = "channelNormReluOp" },
        .flattenChannelsTimeFreq => .{ .trace = "flattenChannelsOp" },
        .gluRows => .{ .trace = "gluRowsOp" },
        .clampScalar => .{ .trace = "clampScalarOp" },
        .depthwiseCausalConv1d => .{ .trace = "depthwiseCausalOp" },
        .depthwiseGatedDelta => .{ .trace = "depthwiseGatedDeltaOp" },
        .rope => .{ .tensor = .fused_rope, .trace = "ropeOp" },
        .ropePerItem => .{ .trace = "ropePerItemOp" },
        .visionRope => .{ .trace = "visionRopeOp" },
        .mrope => .{ .trace = "mropeOp" },
        .gqaCausalAttention => .{ .tensor = .fused_gqa_causal_attention, .trace = "gqaCausalAttentionOp" },
        .gqaPagedAttention => .{ .tensor = .fused_gqa_causal_attention, .behavior = .borrowed, .trace = "gqaPagedAttentionOp" },
        .fromFloat32 => .{ .trace = "fromFloat32Op" },
        .fromFloat32Shape => .{ .behavior = .pure, .trace = "fromFloat32ShapeOp" },
        .toFloat32 => .{ .behavior = .readback, .trace = "toFloat32Op" },
        .multiplyScalar => .{ .trace = "multiplyScalarOp" },
        .maskedMeanBatch => .{ .trace = "maskedMeanBatchOp" },
        .tensorShape => .{ .trace = "tensorShapeOp" },
        .tensorShapeMatches => .{ .trace = "tensorShapeMatchesOp" },
        .tensorDType => .{ .trace = "tensorDTypeOp" },
        .roundBf16F32 => .{ .tensor = .convert_dtype, .trace = "roundBf16F32Op" },
        .convertDType => .{ .tensor = .convert_dtype, .trace = "convertDTypeOp" },
        .takeRows => .{ .trace = "takeRowsOp" },
        .zeroTensor => .{ .behavior = .pure, .trace = "zeroTensorOp" },
        .reshape2d => .{ .trace = "reshape2dOp" },
        .cloneTensorShape => .{ .trace = "cloneTensorShapeOp" },
        .sliceLastDim => .{ .trace = "sliceLastDimOp" },
        .linearNoBiasPair => .{ .trace = "linearNoBiasPairOp" },
        .linearNoBiasQkv => .{ .trace = "linearNoBiasQkvOp" },
        .mulMatId => .{ .trace = "moeLinearNoBiasOp" },
        .moeLinearNoBias => .{ .trace = "moeLinearNoBiasOp" },
        .moeLinearNoBiasPair => .{ .trace = "moeLinearNoBiasPairOp" },
        .moeScatterAdd => .{ .trace = "moeScatterAddOp" },
        .moeSelectRoutes => .{ .trace = "moeSelectRoutesOp" },
        .moeSelectRoutesTensor => .{ .trace = "moeSelectRoutesTensorOp" },
        .moeRoutedExperts => .{ .trace = "moeRoutedExpertsOp" },
        .setMoeExpertScale => .{ .trace = "setMoeExpertScaleOp" },
        .evalTensor => .{ .trace = "evalTensorOp" },
        .argmaxLastRow => .{ .trace = "argmaxLastRowOp" },
        .negate => .{ .tensor = .neg, .trace = "primitiveNegate" },
        .sqrtOp => .{ .tensor = .sqrt, .trace = "primitiveSqrtOp" },
        .rsqrtOp => .{ .tensor = .rsqrt, .trace = "primitiveRsqrtOp" },
        .expOp => .{ .tensor = .exp, .trace = "primitiveExpOp" },
        .logOp => .{ .tensor = .log, .trace = "primitiveLogOp" },
        .sinOp => .{ .tensor = .sin, .trace = "primitiveSinOp" },
        .cosOp => .{ .tensor = .cos, .trace = "primitiveCosOp" },
        .tanhOp => .{ .tensor = .tanh, .trace = "primitiveTanhOp" },
        .erfOp => .{ .tensor = .erf, .trace = "primitiveErfOp" },
        .absOp => .{ .tensor = .abs, .trace = "primitiveAbsOp" },
        .subtract => .{ .tensor = .sub, .trace = "primitiveSubtract" },
        .divide => .{ .tensor = .div, .trace = "primitiveDivide" },
        .reduceSumOp => .{ .trace = "primitiveReduceSumOp" },
        .reduceMaxOp => .{ .trace = "primitiveReduceMaxOp" },
        .reduceMeanOp => .{ .trace = "primitiveReduceMeanOp" },
        .sliceRows2D => .{ .behavior = .pure, .trace = "sliceRows2DOp" },
        .fromInt32Shape => .{ .behavior = .pure, .trace = "fromInt32ShapeOp" },
        .fromConstantBytes => .{ .trace = "fromConstantBytesOp" },
        .gatherOp => .{ .trace = "primitiveGather" },
        .lessThan => .{ .trace = "primitiveLessThan" },
        .whereSelect => .{ .trace = "primitiveWhereSelect" },
        .reshapeOp => .{ .trace = "primitiveReshape" },
        .transposeOp => .{ .trace = "primitiveTranspose" },
        .broadcastInDimOp => .{ .trace = "primitiveBroadcast" },
        .concatPrimOp => .{ .trace = "primitiveConcat" },
        .backendTraits => .{ .behavior = .query },
        .cacheWrite => .{ .behavior = .write },
        .copyElements => .{ .behavior = .write },
        .encodeLogitsChoice => .{ .behavior = .write },
        .softcappedSumArgmax => .{ .behavior = .write },
        .copyRows => .{ .behavior = .write },
        .transducerGreedyAdvance => .{ .behavior = .write },
        .transducerBiasedAdvance => .{ .behavior = .write },
        .transducerCheckpointRows => .{ .behavior = .write },
        .lstmStepMasked => .{ .behavior = .write },
        .transducerJointInput => .{ .behavior = .pure },
        .transducerJointHead => .{ .behavior = .pure },
        // `ElementViewRequest` holds a tensor and three scalars, nothing
        // host-borrowed; Metal and CUDA both answer a device view that
        // retains its own reference to the parent's backing (metal_tensor's
        // `ref_count`, cuda_compute's `resident_references`/leases), so a
        // parent freed later keeps the view's bytes alive and every
        // existing "is this buffer uniquely owned" check before an in-place
        // reuse already sees the extra reference and declines to reuse it.
        .elementView => .{ .device_view = true },
        .gatedDeltaStep => .{ .behavior = .write },
        .kvCacheWrite => .{ .behavior = .write },
        .residentStage => .{ .behavior = .write },
        .ensureDeviceResident => .{ .behavior = .stateful },
        .linearRelu => .{ .behavior = .pure },
        .linearGelu => .{ .behavior = .pure },
        .linearGeluExact => .{ .behavior = .pure },
        .linearResidual => .{ .behavior = .pure },
        .linearQuickGelu => .{ .behavior = .pure },
        .linearSilu => .{ .behavior = .pure },
        .linearStrictF32 => .{ .behavior = .pure },
        .convReluDepthwise2d => .{ .behavior = .pure },
        .geluNew => .{ .behavior = .pure },
        .concatRows2D => .{ .behavior = .pure },
        .reshape2D => .{ .behavior = .pure },
        .addLayerNorm => .{ .behavior = .pure },
        .bf16SourceLinear => .{ .behavior = .pure },
        .wideRowSoftmax => .{ .behavior = .pure },
        // Optimizer state updates write their tensor operands in place (or
        // the caller's fresh outputs) and return nothing: ordered writes a
        // plan defers. The tracer rebinds each written tensor to its new
        // value. The sum of squares reads back to the host and runs eagerly.
        .trainingFreshF32 => .{ .trace = "trainingFreshF32Op" },
        .trainingAccumulateF32 => .{ .behavior = .write, .trace = "trainingAccumulateF32Op" },
        .trainingAdamWManyF32 => .{ .behavior = .write, .trace = "trainingAdamWManyF32Op" },
        .trainingAccumulateIntoManyF32 => .{ .behavior = .write, .trace = "trainingAccumulateIntoManyF32Op" },
        .trainingAdamWIntoManyF32 => .{ .behavior = .write, .trace = "trainingAdamWIntoManyF32Op" },
        .trainingGemmF32, .trainingVocabularyLossF32, .trainingNormsF32, .trainingAdamWStepF32, .trainingAllReduceF32 => .{ .behavior = .write },
        .elementwiseLossGradient, .consistencyLossGradient, .listwiseLossGradient, .recordLossGradient => .{ .behavior = .host },
        else => .{},
    };
}

/// The integer operands of an entry that change from one decode step to the
/// next under one plan key: a cache position, a live length, a window
/// start. In a forward begun with dynamic scalars (`PlanCompute.beginDynamic`)
/// only these can stand for one, so a plan recorded at one step guides the
/// next; every other scalar is part of the call's identity by value. Named
/// as the request's field (`range.start` inside a nested struct) or `#n` for
/// the entry's nth parameter after the backend pointer. An entry whose
/// per-step operand is missing here re-records every step:
/// `ANTFLY_INFERENCE_PLAN_STEP_MATCH=any` with plan stats on lists them.
pub fn stepOperands(comptime op: Op) []const []const u8 {
    return switch (op) {
        // position_offset
        .rope => &.{"#7"},
        .ropeScaled => &.{"#8"},
        .rmsNormHeadsRope => &.{"#10"},
        .rmsNormQkvHeadsRope => &.{"position_offset"},
        // row
        .cacheWrite => &.{"#3"},
        .kvCacheWrite => &.{"#5"},
        .cacheAppendAttention => &.{"#6"},
        .cacheAppendAttentionSpans => &.{"#6"},
        // The decode row a fused Q/K/V projection writes its K and V to.
        .qkvIntoCache => &.{"#2"},
        // The table row a decode step reads.
        .embeddingRow => &.{"#2"},
        // length
        .cacheAttention => &.{"#4"},
        // A view or copy of a cache's live rows: first row, row count.
        .sliceRows2D => &.{ "#2", "#3" },
        .copyRows2D => &.{ "#2", "#4" },
        // rows_a: the rows already cached
        .concatRows2D => &.{"#3"},
        // enc_seq: the live key rows of a cached prefix
        .crossAttention => &.{"#7"},
        // The step's cache row, the visible key range and its pages: a
        // backend that reads the row from the device plans from the whole
        // page table, so a new page changes no launch.
        .pagedRelativeAttention => &.{ "attention.start", "range.visible_start", "range.visible_end", "range.first_page", "range.page_count" },
        .logScaledHeadNorm => &.{"position"},
        // A block drafter's position and its live key count.
        .headRmsRope => &.{"start"},
        .blockGqaAttention => &.{ "key_count", "first_key" },
        .copyRows => &.{ "dst_row", "src_row" },
        else => &.{},
    };
}

pub fn stepOperand(comptime op: Op, comptime path: []const u8) bool {
    for (stepOperands(op)) |name| if (std.mem.eql(u8, name, path)) return true;
    return false;
}

/// These signatures can keep caller memory after return. Never defer a
/// borrowed slice by copying it to a segment.
pub fn borrowsOperands(comptime name: []const u8) bool {
    for ([_][]const u8{ "Borrowed", "ReadOnly", "Mapped", "Alias", "View" }) |marker| {
        if (std.mem.indexOf(u8, name, marker) != null) return true;
    }
    return false;
}

/// `first` feeding only `second` runs as `fused` when the backend has that
/// entry and it accepts the operands (a null result declines). `fused`
/// takes the operands of `first`, then those of `second` after its input
/// tensor; the wrapper checks this at comptime. This is where
/// a backend-specific fusion goes instead of a backend check in
/// architecture code: the backend opts in by implementing `fused`.
pub const FusionRule = struct { first: []const u8, second: []const u8, fused: []const u8 };

pub const fusion_rules = [_]FusionRule{
    .{ .first = "linear", .second = "relu", .fused = "linearRelu" },
    .{ .first = "linear", .second = "gelu", .fused = "linearGelu" },
    .{ .first = "linear", .second = "geluExact", .fused = "linearGeluExact" },
    .{ .first = "linear", .second = "add", .fused = "linearResidual" },
    .{ .first = "linear", .second = "quickGelu", .fused = "linearQuickGelu" },
    .{ .first = "linear", .second = "silu", .fused = "linearSilu" },
    .{ .first = "add", .second = "layerNorm", .fused = "addLayerNorm" },
};
