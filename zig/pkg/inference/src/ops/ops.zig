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

// Abstract compute operations for neural network inference.
//
// Provides a backend-agnostic interface over tensor operations. Model
// architectures (BERT, T5, GPT) call these ops without knowing whether
// the underlying execution uses native CPU math or other execution backends.
//
// Inspired by llama.cpp's GGML: models build computation, backends execute.

const std = @import("std");
const platform = @import("antfly_platform");
const InferenceExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;
const runtime = @import("../runtime/root.zig");
const backend_contracts = @import("../graph/backend_contracts.zig");
const quant_matmul = @import("../graph/quant_matmul.zig");
const operator_plan = @import("../graph/operator_plan.zig");
const tensor_mod = @import("../backends/tensor.zig");
const gguf_tensor_types = @import("../gguf/tensor_types.zig");
const gpt_model = @import("../models/gpt.zig");
const ml = @import("ml");

/// Opaque tensor handle. The concrete type depends on the compute backend
/// (native CPU uses f32 slices, device backends use opaque handles). Tensors are always
/// freed via the ComputeBackend that created them.
pub const CT = backend_contracts.CT;
pub const GatedDeltaParams = ml.graph.node.GatedDeltaAttrs;
/// Zero-state Gated DeltaNet over `geometry.rows` packed tokens: the causal
/// convolution, the recurrence and the gated RMS norm (`z * sigmoid(z)`).
/// Returns the normalized core `[rows, value_heads * value_dim]`, or with
/// `projection` the layer output `residual + core * projection^T`
/// (`[rows, hidden]`).
pub const DepthwiseGatedDeltaRequest = struct {
    mixed: CT,
    z: CT,
    beta: CT,
    a: CT,
    conv_weight: CT,
    a_log: CT,
    dt_bias: CT,
    norm_weight: CT,
    geometry: GatedDeltaParams,
    kernel: u32,
    eps: f32,
    /// Independent sequences packed back to back as (start, length) pairs
    /// covering `geometry.rows`: each starts from a zero history and its
    /// convolution taps stop at its first token. Empty: one sequence.
    segments: []const u32 = &.{},
    /// Output projection `[hidden, value_heads * value_dim]` and the
    /// residual `[rows, hidden]` it is added to; both or neither.
    projection: ?CT = null,
    residual: ?CT = null,
    hidden: usize = 0,
    /// The caller grants `mixed`'s storage to the backend once the
    /// convolution has read it (it has no other reader).
    consume_mixed: bool = false,

    /// Sequence `i`'s (start, length).
    pub fn segment(self: *const DepthwiseGatedDeltaRequest, i: usize) [2]usize {
        if (self.segments.len == 0) return .{ 0, self.geometry.rows };
        return .{ self.segments[2 * i], self.segments[2 * i + 1] };
    }

    pub fn segmentCount(self: *const DepthwiseGatedDeltaRequest) usize {
        return if (self.segments.len == 0) 1 else self.segments.len / 2;
    }

    /// The segments tile `[0, rows)` in order, none empty, and the
    /// projection and residual come together.
    pub fn validate(self: *const DepthwiseGatedDeltaRequest) !void {
        if (self.segments.len % 2 != 0 or (self.projection == null) != (self.residual == null) or
            (self.projection != null and self.hidden == 0)) return error.InvalidTensorShape;
        var next: usize = 0;
        for (0..self.segmentCount()) |i| {
            const start, const len = self.segment(i);
            if (start != next or len == 0) return error.InvalidTensorShape;
            next = start + len;
        }
        if (next != self.geometry.rows) return error.InvalidTensorShape;
    }
};

/// Per-head RMS norm (`(weight + offset)` scale over `head_dim`) and
/// partial M-RoPE (`sections`, axis-major `positions` `[3, rows]`) of the
/// first `head_dim` values of every `stride`-wide head of `input`
/// (`[rows, heads * stride]`): `stride == 2 * head_dim` reads the query half
/// of a projection that interleaves query and gate per head. Returns
/// `[rows, heads * head_dim]`.
pub const HeadNormMropeRequest = struct {
    input: CT,
    norm_weight: CT,
    rows: usize,
    heads: usize,
    head_dim: usize,
    stride: usize,
    positions: []const u32,
    sections: [3]u32,
    theta: f32,
    eps: f32,
    offset: f32,
};

/// `residual + (input * sigmoid(gate)) * weight^T` for gated attention:
/// `gate` is the second `head_dim` half of each head of `gates`
/// (`[rows, heads * 2 * head_dim]`, the query projection that interleaves
/// query and gate per head), `input` is `[rows, heads * head_dim]` and
/// `weight` `[hidden, heads * head_dim]`.
pub const InterleavedGateProjectionRequest = struct {
    input: CT,
    gates: CT,
    weight: CT,
    residual: CT,
    rows: usize,
    heads: usize,
    head_dim: usize,
    hidden: usize,
};

/// Results of `linearNoBiasQuad`, in weight order.
pub const LinearNoBiasQuadResult = struct {
    first: CT,
    second: CT,
    third: CT,
    fourth: CT,
};
/// One Gated DeltaNet step over `rows` new tokens (Qwen 3.5's linear
/// attention) with its causal-conv history (`conv_state`,
/// `[conv_dim, kernel]`, the last `kernel` inputs per channel) and recurrent
/// state (`recurrent_state`, `[value_heads, key_head_dim, value_head_dim]`)
/// carried in tensors and updated in place. Zero-filled states are a fresh
/// sequence. Returns the gated-normalized core output `[rows, value_dim]`.
/// One Gated DeltaNet step over `rows` tokens. The state before the step
/// is read from `conv_in`/`recurrent_in` and the state after it written to
/// `conv_out`/`recurrent_out`: with distinct operands the inputs survive, so
/// running the same step again gives the same result.
pub const GatedDeltaStepRequest = struct {
    mixed: CT,
    z: CT,
    beta: CT,
    a: CT,
    conv_weight: CT,
    a_log: CT,
    dt_bias: CT,
    norm_weight: CT,
    conv_in: CT,
    conv_out: CT,
    recurrent_in: CT,
    recurrent_out: CT,
    rows: usize,
    key_heads: usize,
    value_heads: usize,
    key_head_dim: usize,
    value_head_dim: usize,
    kernel: usize,
    eps: f32,
    /// Which key head value head `h` reads: `h / (value_heads / key_heads)`
    /// (Qwen 3.5) or `h % key_heads` (Qwen4).
    head_map: HeadMap = .grouped,
    /// The output gate on the normalized core: `z * sigmoid(z)` (Qwen 3.5)
    /// or `sigmoid(z)` (Qwen4).
    gate: Gate = .silu,

    pub const HeadMap = enum { grouped, tiled };
    pub const Gate = enum { silu, sigmoid };
};
pub const kernel_descriptor = @import("kernel_descriptor.zig");
pub const physical_storage = @import("physical_storage.zig");
pub const KernelBackend = @import("kernel_backend.zig").VTable;

/// Result of an optional backend lookup for immutable scalar model metadata.
/// `unsupported` lets callers retain their existing weight-loading path;
/// `missing` is a supported, cached negative lookup.
pub const ImmutableScalarF32Lookup = union(enum) {
    unsupported,
    missing,
    value: f32,
};
pub const gliner_boundary_device = @import("gliner_boundary_device_ops.zig");
pub const resident_training = @import("resident_training_ops.zig");
pub const rope_table = @import("rope_table.zig");
pub const geglu = @import("geglu.zig");
pub const dropout_mask = @import("dropout_mask.zig");
pub const record_loss_math = @import("record_loss_math.zig");
pub const elementwise_loss_math = @import("elementwise_loss_math.zig");
pub const consistency_loss_math = @import("consistency_loss_math.zig");
pub const listwise_loss_math = @import("listwise_loss_math.zig");
pub const deberta_training_attention = @import("deberta_training_attention.zig");
pub const segment_training_attention = @import("segment_training_attention.zig");

pub const UnaryConsumeOp = enum {
    gelu,
    relu,
    silu,
    quick_gelu,
    sigmoid,
    tanh_act,
    negate,
    sqrt,
    rsqrt,
    exp,
    log,
    sin,
    cos,
    tanh_prim,
    erf,
    abs,
};

pub const BackendKind = backend_contracts.BackendKind;

/// What a backend prefers, for model code that would otherwise branch on
/// `BackendKind`. A backend answers `backendTraits`; one that does not gets
/// its kind's defaults (`forKind`).
pub const BackendTraits = struct {
    /// Host tensors read by several device operators are worth uploading
    /// once (`ensureDeviceResident`) instead of per operator.
    prefers_resident_inputs: bool = false,
    /// Command frames batch submission (`decoderRuntimeBeginFrame`), so
    /// encoders may open one per group of layers.
    command_frames: bool = false,
    /// Commands keep their buffers until their frame is submitted, so long
    /// loops should submit as they go to bound memory.
    frames_hold_buffers: bool = false,
    /// Relative attention runs as batched dot products with an online
    /// softmax over key tiles rather than one dense bias plus attention.
    batched_relative_attention: bool = false,
    /// Per-input caches keep room for at least `warm_frames` rows...
    cache_warm_rows: bool = false,
    /// ...rounded up to this many rows, so nearby lengths share a cache.
    cache_row_alignment: u32 = 1,
    /// A plan frame is a device recording (a CUDA graph), which cannot hold
    /// an operator's host copy: host values go up as uploads before it.
    frames_are_recordings: bool = false,
    /// One sequence decodes faster as planned steps over its paged KV than
    /// through the backend's own decode loop.
    /// Paged attention takes visible spans with each call
    /// (`AttentionContext.visible_spans`).
    attention_visible_spans: bool = false,
    /// `cacheAppendAttentionSpans` applies visible spans over paged KV views.
    cache_attention_visible_spans: bool = false,
    planned_decode: bool = false,
    /// Prompt chunks and media prompts run as planned forwards over the
    /// sequence's paged KV views (`plannedPrefillChunk`): the backend's
    /// `kvCacheWrite`, `cacheAppendAttention` (and its visible spans where
    /// `cache_attention_visible_spans`) and `cacheAttention` take paged views
    /// of several rows.
    planned_prefill: bool = false,
    /// Qwen 3.5 prompt chunks also run planned (`plannedPrefillChunk` with
    /// the recurrent slot pair). Needs `planned_prefill`. On where measured
    /// no slower than eager chunks: Metal (LightOnOCR-3 0.8B and 4B pages
    /// and 3k-token text, same text, 0 to 3% faster) and CUDA (LightOnOCR-3
    /// 0.8B and 4B pages up to 16,398 rows, same text; the 4B full-size page
    /// 107.4 against 112.5 s to its first token, GB10) and native
    /// (LightOnOCR-3 0.8B text, same ids, 460 against 458 ms short and 1,292
    /// against 1,301 ms at 1k tokens, M4 Max CPU; plan-execution.md, "Native
    /// CPU kernels, round 8"). Native takes them with no process switch.
    planned_recurrent_prefill: bool = false,
    /// A planned decode reserves paged KV ahead of the live length, to the
    /// next multiple of this many tokens: device KV then grows once per
    /// multiple instead of once per page, and a step's recording
    /// (`frames_are_recordings`) stays valid in between. On Metal a step
    /// hands its successor to the device only when the successor's row is
    /// reserved; without it the pipeline drained once per page (Gemma 4 E2B
    /// 135.3 -> 139.0 tok/s at 4k, same tokens). 0 reserves nothing.
    planned_step_reserve_tokens: usize = 0,
    /// Unmasked F32 attention over more than 256 rows has a query-tile
    /// schedule (`scaledDotProductAttentionEmbeddingGemma2Vision`) faster
    /// than the dense one's row per threadgroup.
    tiled_unmasked_attention: bool = false,
    /// A 1x1 convolution is faster as a linear over channel-last rows than
    /// through `conv2d`.
    pointwise_conv_as_linear: bool = false,
    /// The most rows one dense projection serves; a longer input projects
    /// in chunks of this many rows. 0 is unbounded. Metal's resident
    /// projections are qualified to 16,384 rows.
    projection_row_limit: usize = 0,

    pub fn forKind(backend_kind: BackendKind) BackendTraits {
        return switch (backend_kind) {
            .native => .{ .planned_decode = true, .planned_prefill = true, .planned_recurrent_prefill = true },
            .metal => .{ .prefers_resident_inputs = true, .cache_attention_visible_spans = true, .command_frames = true, .frames_hold_buffers = true, .batched_relative_attention = true, .cache_warm_rows = true, .cache_row_alignment = 64, .planned_decode = true, .planned_prefill = true, .planned_recurrent_prefill = true, .planned_step_reserve_tokens = 256, .tiled_unmasked_attention = true, .pointwise_conv_as_linear = true, .projection_row_limit = 16_384 },
            .cuda => .{ .attention_visible_spans = true, .cache_attention_visible_spans = true, .batched_relative_attention = true, .cache_warm_rows = true, .cache_row_alignment = 64, .frames_are_recordings = true, .planned_decode = true, .planned_prefill = true, .planned_recurrent_prefill = true, .planned_step_reserve_tokens = 256 },
            .wasm => .{ .command_frames = true, .cache_warm_rows = true },
            .webgpu => .{ .command_frames = true },
            else => .{},
        };
    }
};

/// Attention in which query `i` may see key `k` only when `k` lies in one of
/// its three half-open ranges `ranges[i*6 .. i*6+6]` (`start, end` pairs;
/// empty when equal) and, unless `window == maxInt(u32)`, the logical
/// distance `|query_positions[i] - key_positions[k]|` is at most `window`.
/// Tree-packed rows (pipelines/laya_tree.zig) use it instead of a dense
/// `[L, L]` mask, so work is proportional to the keys each query can see.
pub const SegmentAttention = struct {
    ranges: []const u32,
    query_positions: []const i32,
    key_positions: []const i32,
    window: u32 = std.math.maxInt(u32),
    queries: usize,
    keys: usize,
    num_heads: usize,
    head_dim: usize,
};
/// Grouped K/V rows retain their original head count. Optional compact-head
/// contract: a declined request uses the caller's existing expanded-head path.
pub const SegmentAttentionGrouped = struct {
    /// Explicit unnormalized BF16 probability storage, with an F32 denominator.
    bf16_probability: bool = false,
    visibility: SegmentAttention,
    /// Request-owned i32 ranges/positions in the aligned device layout.
    metadata: ?CT = null,
    num_kv_heads: usize,
    score_scale: f32,
    workspace_limit_bytes: usize = 256 * 1024 * 1024,
    /// Qualification overrides still obey workspace/capability limits. Normal
    /// serving uses automatic; Native ignores the Metal strategy preference.
    metal_strategy: enum { automatic, gemm, flash } = .automatic,
    metal_query_tile: ?usize = null,
    /// The Metal GEMM route's workspace bound, in place of the 256 MiB that
    /// `workspace_limit_bytes` is held to there. Past it Metal takes the
    /// flash route, about twice as slow on long bidirectional rows.
    metal_workspace_limit_bytes: ?usize = null,
    /// Qualification override for fused global attention (1, 8, 32 or 64 keys).
    metal_key_block: ?usize = null,
    control: ?@import("../execution_control.zig").InferenceExecutionControl = null,
};

pub const GraphDType = ml.graph.DType;
/// Source-visible storage is a numerical contract, independent of the physical
/// F32 representation used by the generic eager operators.
pub const SourceScalarStorage = enum { full_f32, bf16 };
/// Cold actual program availability selects an entire row phase, before its
/// producer materializes input. This grants no allocation or execution credit.
/// Project contiguous row ranges using their individual reduction geometry.
/// The backend publishes one output in partition order.
pub const PartitionedProjection = struct {
    input: CT,
    weight: union(enum) {
        tensor: CT,
        named: struct { names: []const []const u8, widths: []const usize },
    },
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    segments: []const usize,
};

pub const SourceVisionGeometry = enum { legacy_dense, source_padded };
pub const SourceScalarProgram = enum { linear, audio };
pub const SourceMatrixLayout = enum { row_major, column_major };
pub const SourceRmsLayout = enum { contiguous, channel_major };
pub const SourceConvReduction = enum { direct_fma, tensorcore, vendor_f32 };
pub const SourceBiasAddition = enum { gemm_addend, lt_epilogue };
pub const SourceClampBounds = struct {
    min: ?f32 = null,
    max: ?f32 = null,
};
pub const SourceProjectionEpilogue = struct {
    bounds: SourceClampBounds = .{},
    silu: bool = false,
};
/// One source-layout projection with BF16 operands and BF16 publication
/// (`Bf16SourceOperation.linear`, `ComputeBackend.tryBf16SourceLinear`).
pub const Bf16SourceLinear = struct {
    input: CT,
    /// Optional exact F32 destination, borrowed and returned unchanged.
    /// No result allocation or ownership transfer occurs in this case;
    /// success, failure and optional decline never retire the destination.
    output: ?CT = null,
    weight: CT,
    bias: ?CT = null,
    bias_addition: SourceBiasAddition = .lt_epilogue,
    input_bounds: SourceClampBounds = .{},
    epilogue: SourceProjectionEpilogue = .{},
    rows: usize,
    /// Full source-operator M. Null retains rows exactly. Every physical
    /// input row must already exist; all physical output rows remain owned.
    source_rows: ?usize = null,
    /// Preserve each logical matrix's GEMM geometry in a shared bank.
    segments: []const usize = &.{},
    /// A contiguous BF16 weight matrix per entry. Zero rows skip that
    /// matrix. Each nonempty entry retains its individual GEMM geometry.
    weight_bank_rows: []const usize = &.{},
    /// Permit the ordinary backend scratch pool to retain the temporary
    /// packed operands and vendor workspace between eager submissions.
    cache_workspace: bool = false,
    width: usize,
    columns: usize,
    /// Largest packed projection geometry expected in a shared scratch
    /// scope with the same row count. Individual workspace stays exact.
    reuse_projection: ?struct { width: usize, columns: usize } = null,
    reference_input_layout: SourceMatrixLayout = .row_major,
    reference_weight_layout: SourceMatrixLayout = .row_major,
};

/// Softmax over each row of a `[rows, width]` F32 matrix whose rows are too
/// wide for one ordinary row reduction (a vocabulary). The backend keeps its
/// own wide-row schedule; null declines and the caller keeps `primSoftmax`.
pub const WideRowSoftmaxRequest = struct {
    input: CT,
    width: usize,
};

pub const Bf16SourceOperation = union(enum) {
    /// Dense head-major batches with BF16 operands and BF16 publication.
    batched_matmul: struct { lhs: CT, rhs: CT, transpose_rhs: bool },
    clamp: struct {
        input: CT,
        min: ?f32 = null,
        max: ?f32 = null,
        /// The caller may consume its unique F32 input as the output.
        reuse_owned_input: bool = false,
    },
    sinusoidal: struct { frequencies: CT, positions: usize, components: usize, reverse: bool = false, frequency_storage: SourceScalarStorage = .full_f32 },
    softplus: struct { input: CT },
    linear: Bf16SourceLinear,
    rms_norm: struct {
        input: CT,
        weight: ?CT,
        rows: usize,
        width: usize,
        epsilon: f32,
        reference_layout: SourceRmsLayout = .contiguous,
        /// Original [batch,time,channels] time extent; channel-major reduction
        /// vectorization depends on this stride, not the flattened row count.
        reference_rows_per_batch: usize = 0,
        /// Unequal channel-major clips partition the rows in source order.
        segments: []const usize = &.{},
    },
    channel_layer_norm_relu: struct {
        input: CT,
        batch: usize = 1,
        weight: CT,
        positions: usize,
        channels: usize,
        epsilon: f32,
    },
    conv3x3_stride2: struct {
        input: CT,
        reduction: SourceConvReduction,
        weight: CT,
        /// Null means a genuinely bias-free convolution, not an added zero tensor.
        bias: ?CT,
        batch: usize,
        inputs: usize,
        outputs: usize,
        height: usize,
        width: usize,
    },
};

pub const OperatorPlan = operator_plan.OperatorPlan;

pub const LinearNoBiasPairResult = struct {
    first: CT,
    second: CT,
};

pub const LinearPairResult = struct {
    first: CT,
    second: CT,
};

pub const LinearTripleResult = struct {
    first: CT,
    second: CT,
    third: CT,
};

/// One token's attention inputs after their head norms: Q and K each
/// `rope(rms_norm_heads(x, weight, eps))` (Q then times `q_scale`), V a bare
/// per-head RMS norm. The three results are new tensors.
pub const QkvHeadsNormRopeRequest = struct {
    q: CT,
    k: CT,
    v: CT,
    q_weight: CT,
    k_weight: CT,
    heads: usize,
    kv_heads: usize,
    head_dim: usize,
    rope_dim: usize,
    eps: f32,
    theta: f32,
    freq_scale: f32,
    position_offset: usize,
    q_scale: f32,
};

pub const LinearNoBiasTripleResult = struct {
    first: CT,
    second: CT,
    third: CT,
};

/// `a + b` alongside `layer_norm(a + b)`; see `ComputeBackend.addLayerNormSum`.
pub const AddLayerNormSumResult = struct {
    sum: CT,
    normed: CT,
};

/// Constraints for `whisperLogitsStatsEncode`: which tokens may be chosen
/// this step. Text tokens are `[0, ts_begin)`; timestamps `[ts_begin,
/// out_dim)` are allowed within `[ts_min, ts_max)`; `eot` is always
/// allowed; `suppress_count` explicit ids are removed; `probe_id`'s raw
/// logit is reported (`out_dim` or more disables the probe).
pub const WhisperLogitsParams = extern struct {
    out_dim: u32,
    suppress_count: u32,
    ts_begin: u32,
    text_allowed: u32,
    ts_min: u32,
    ts_max: u32,
    eot: u32,
    probe_id: u32,
    /// Bit set of `whisper_logits_mode_*`.
    mode: u32 = 0,
    /// Token buffer slot the device writes the chosen token to.
    token_slot: u32 = 0,
    /// Which of the two statistics slots receives this step's output.
    stats_slot: u32 = 0,
    /// Noise seed of a sampled choice (`whisper_logits_mode_sample`); zero otherwise.
    reserved: u32 = 0,
};

/// Take the timestamp window from the device grammar state.
pub const whisper_logits_mode_device_window: u32 = 1;
/// Choose the token on the device, publish it to the token buffer slot and
/// advance the grammar state; the stats then carry the choice in
/// positions 14 (token bits) and 15 (log-probability).
pub const whisper_logits_mode_choose: u32 = 2;
/// Timestamps are on: the timestamp-mass rule applies to the choice.
pub const whisper_logits_mode_timestamps: u32 = 4;
/// End-of-text may be chosen.
pub const whisper_logits_mode_eot_allowed: u32 = 8;
/// With `whisper_logits_mode_choose`: the choice is a draw from
/// softmax(logits / temperature) under the same rules instead of the best
/// token. Bits 16 to 31 hold the temperature in thousandths and `reserved`
/// the step's noise seed (`whisperLogitsSampleMode`).
pub const whisper_logits_mode_sample: u32 = 16;

/// The mode bits of a sampled choice at `temperature` (0 < t <= 65).
pub fn whisperLogitsSampleMode(temperature: f32) ?u32 {
    if (!(temperature > 0) or temperature > 65.0) return null;
    const thousandths: u32 = @intFromFloat(@round(temperature * 1000.0));
    if (thousandths == 0) return null;
    return whisper_logits_mode_sample | (thousandths << 16);
}

/// Device grammar state: window for the next step (text_allowed, ts_min,
/// ts_max), then last_is_ts, penult_is_ts, has_last_ts, last_ts, and the
/// last chosen token.
pub const WhisperGrammarState = [8]u32;

/// Sixteen floats written by the Whisper logits kernel. Ids are u32 bit
/// patterns; 0xffffffff means "no candidate".
pub const WhisperLogitsStatsRaw = [16]f32;

pub const RmsNormTripleResult = struct {
    first: CT,
    second: CT,
    third: CT,
};

/// Exact NCHW transposed-convolution request. Weights use the ONNX layout
/// [in_channels, out_channels / groups, kernel...]. Only the first
/// `num_spatial` entries of each spatial array are used.
/// Metadata for optional device unfold. A provider advertising this contract
/// must decide capability before the caller commits the unfold or dense body.
pub const Conv1dUnfoldRequest = struct {
    batch: usize,
    channels: usize,
    time: usize,
    kernel: usize,
    stride: usize,
    padding: usize,
    time_major: bool,
};

pub const ConvTransposeRequest = struct {
    input: CT,
    weight: CT,
    batch: usize,
    in_channels: usize,
    out_channels: usize,
    input_spatial: [2]usize,
    kernel: [2]usize,
    strides: [2]usize,
    padding: [2][2]i32,
    dilations: [2]usize,
    output_padding: [2]usize,
    output_spatial: [2]usize,
    groups: usize,
    num_spatial: u8,
};
pub fn convTransposeOutputDim(
    input: usize,
    kernel: usize,
    stride: usize,
    padding: [2]i32,
    dilation: usize,
    output_padding: usize,
) ?usize {
    if (input == 0 or kernel == 0 or stride == 0 or dilation == 0) return null;
    if (output_padding >= stride and output_padding >= dilation) return null;

    const expanded_input = std.math.mul(i128, @as(i128, @intCast(input)) - 1, @intCast(stride)) catch return null;
    const expanded_kernel = std.math.mul(i128, @intCast(dilation), @as(i128, @intCast(kernel)) - 1) catch return null;
    var value = std.math.add(i128, expanded_input, expanded_kernel) catch return null;
    value = std.math.sub(i128, value, padding[0]) catch return null;
    value = std.math.sub(i128, value, padding[1]) catch return null;
    value = std.math.add(i128, value, @intCast(output_padding)) catch return null;
    value = std.math.add(i128, value, 1) catch return null;
    if (value <= 0 or value > @as(i128, @intCast(std.math.maxInt(usize)))) return null;
    return @intCast(value);
}

test "transposed convolution dimensions reject arithmetic overflow" {
    const maximum = std.math.maxInt(usize);
    try std.testing.expectEqual(@as(?usize, null), convTransposeOutputDim(maximum, maximum, maximum, .{ 0, 0 }, maximum, 0));
}

/// Scalar clip bounds, each side optional.
pub const ScalarBounds = struct {
    min: ?f32 = null,
    max: ?f32 = null,

    pub fn any(self: ScalarBounds) bool {
        return self.min != null or self.max != null;
    }
};

/// `clip(activation(clip(gate, gate_bounds)) * clip(up, up_bounds),
/// output_bounds)`, elementwise over equal-shaped F32 rows. Each clip is
/// `min(max(x, lo), hi)` for the sides present, as a separate clip pass
/// computes it.
pub const ActivationMultiplyBoundedRequest = struct {
    gate: CT,
    up: CT,
    activation: DecoderRuntimeActivationKind,
    gate_bounds: ScalarBounds = .{},
    up_bounds: ScalarBounds = .{},
    output_bounds: ScalarBounds = .{},
};

/// Gemma 4's parallel FFN epilogue normalizes the shared and routed branches,
/// adds them, normalizes the sum, then adds the attention residual. Backends
/// may execute the full chain without materializing its four intermediates.
pub const ParallelFfnPostResidualRequest = struct {
    shared: CT,
    shared_weight: CT,
    routed: CT,
    routed_weight: CT,
    combined_weight: CT,
    residual: CT,
    dim: usize,
    eps: f32,
    /// The layer's output scale, one F32 multiplying the result (the
    /// `parallel-ffn-post-residual-scale` rewrite sets it). A backend that
    /// does not apply it declines the request.
    output_scale: ?CT = null,
};

/// The multi-stream hyper-connection read: normalize each of `streams`
/// `hidden`-wide sub-rows of `res` by itself times `stream_weight`, project
/// down to `low_width` (`down_weight`, unchanged linear call), scale by
/// `scale` and SiLU the first `gate_width` columns, project back up to
/// `streams * hidden` (`up_weight`, unchanged linear call), sigmoid-gate the
/// normalized streams, sum them and scale by `1 / streams`. `inject_width`
/// 0 means the down projection has no trailing inject columns (the output
/// head's hyper-connection has none). Backends may fuse the per-stream
/// norm, the SiLU gate-input stage and the sigmoid/sum/scale stage around
/// the two projections; see `qwen4_ops.zig`'s `mix`.
pub const MultiStreamGatedReadRequest = struct {
    res: CT,
    stream_weight: CT,
    down_weight: CT,
    up_weight: CT,
    rows: usize,
    streams: usize,
    hidden: usize,
    low_width: usize,
    gate_width: usize,
    inject_width: usize,
    scale: f32,
    eps: f32,
};

pub const MultiStreamGatedReadResult = struct {
    mixed: CT,
    inject: ?CT,
};

/// The multi-stream hyper-connection write: for every residual column
/// `i = stream * hidden + col`, `res[i] + update[col] * (2 *
/// sigmoid(inject[stream]))`. Backends may fuse the sigmoid, the
/// stream-to-residual-width expand, the update broadcast, the multiply and
/// the residual add; see `qwen4_ops.zig`'s `addStreams`.
pub const MultiStreamGatedWriteRequest = struct {
    res: CT,
    update: CT,
    inject: CT,
    rows: usize,
    streams: usize,
    hidden: usize,
};

pub const DotGeneral2DManyRequest = struct {
    allocator: std.mem.Allocator,
    lhs: []const CT,
    rhs: []const CT,
    m: usize,
    n: usize,
    k: usize,
    rhs_contract_axis: u32,
};

pub const DotGeneral2DManyResult = struct {
    outputs: []CT,
};

/// Checked device frontend ABI shared by accelerator implementations.
pub const AudioFrontendParams = extern struct {
    // 0: window PCM; 1: complex magnitude; 2: log floor and row mask.
    // 3: channel norm/ReLU (rows=positions, width=channels, floor=eps).
    // 4: NCHW flatten (rows=time, width=freq, hop=channels).
    mode: u32,
    rows: u32,
    width: u32,
    hop: u32 = 0,
    floor: f32 = 0,
    batch: u32 = 1,
    pub fn counts(p: @This()) !struct { input: usize, auxiliary: usize, output: usize } {
        if (p.batch == 0 or (p.batch != 1 and p.mode < 3) or p.mode > 4 or p.rows == 0 or p.width == 0 or ((p.mode == 0 or p.mode == 4) and p.hop == 0) or ((p.mode == 2 or p.mode == 3) and (!std.math.isFinite(p.floor) or p.floor <= 0))) return error.InvalidTensorShape;
        const n = try std.math.mul(usize, try std.math.mul(usize, try std.math.mul(usize, p.rows, p.width), if (p.mode == 4) p.hop else 1), p.batch);
        if (n > std.math.maxInt(u32) or (p.mode == 1 and n > std.math.maxInt(u32) / 2)) return error.InvalidTensorShape;
        const input = switch (p.mode) {
            0 => try std.math.add(usize, try std.math.mul(usize, p.rows - 1, p.hop), p.width),
            1 => try std.math.mul(usize, n, 2),
            else => n,
        };
        if (input > std.math.maxInt(u32)) return error.InvalidTensorShape;
        return .{ .input = input, .auxiliary = if (p.mode == 0 or p.mode == 3) p.width else if (p.mode == 2) p.rows else 0, .output = n };
    }
};

/// Spatial merge in row-major dy/dx addition order, followed by optional
/// per-channel (pooled-bias)*scale. RMS stays on the backend's qualified route.
pub const SpatialPoolParams = struct {
    batch: u32,
    grid_x: u32,
    grid_y: u32,
    merge: u32,
    dim: u32,
    /// Explicit eager BF16 mean and final publication; F32 retains its original schedule.
    publication: enum { full_f32, bf16_mean_scaled } = .full_f32,
    /// Physical source token extent; zero keeps the dense logical grid.
    physical_rows: u32 = 0,
    /// Keep the reference FP32 strided-batched reduction across source video frames.
    batched_source_gemm: bool = false,
    pub fn validate(p: @This()) !void {
        if (p.batched_source_gemm and p.publication != .bf16_mean_scaled) return error.InvalidTensorShape;
        if (p.batch == 0 or p.grid_x == 0 or p.grid_y == 0 or p.merge == 0 or p.dim == 0 or p.grid_x % p.merge != 0 or p.grid_y % p.merge != 0) return error.InvalidTensorShape;
        const logical = @as(u64, p.grid_x) * p.grid_y;
        if (p.physical_rows != 0 and (p.publication != .bf16_mean_scaled or p.physical_rows < logical or @as(u64, p.physical_rows) % (@as(u64, p.merge) * p.merge) != 0)) return error.InvalidTensorShape;
        var count: u64 = p.batch;
        for ([_]u64{ if (p.physical_rows != 0) p.physical_rows else logical, p.dim }) |factor| count = std.math.mul(u64, count, factor) catch return error.InvalidTensorShape;
        if (count > std.math.maxInt(u32)) return error.InvalidTensorShape;
    }
    pub fn rows(p: @This()) usize {
        return @as(usize, p.batch) * (p.grid_x / p.merge) * (p.grid_y / p.merge);
    }
};

/// Backend-neutral inputs for a device-resident AdamW update.  Bias
/// correction belongs to each parameter because conditional optimizer
/// families can advance at different rates. Callers describe one parameter
/// with this and pass the batch as a `TrainingAdamWManyRequest`.
pub const TrainingAdamWBatchInput = struct {
    weight: CT,
    grad: CT,
    m: CT,
    v: CT,
    elem_count: usize,
    bias_correction1: f32,
    bias_correction2: f32,
    adam_step: u32 = 0,
};

/// One in-place AdamW batch: parameter i is `weights[i]`, `grads[i]`,
/// `m[i]`, `v[i]` with `elem_counts[i]` elements. Every slice has the same
/// length; an empty `adam_steps` means step 0 for all (only the PyTorch
/// profile reads it). Weight and moments are updated in place, so the entry
/// is an ordered write and a plan can defer it.
pub const TrainingAdamWManyRequest = struct {
    weights: []const CT,
    grads: []const CT,
    m: []const CT,
    v: []const CT,
    elem_counts: []const usize,
    bias_correction1: []const f32,
    bias_correction2: []const f32,
    adam_steps: []const u32 = &.{},
    options: TrainingAdamWBatchOptions,

    pub fn len(self: *const TrainingAdamWManyRequest) usize {
        return self.weights.len;
    }

    pub fn validate(self: *const TrainingAdamWManyRequest) !void {
        const n = self.weights.len;
        if (self.grads.len != n or self.m.len != n or self.v.len != n or self.elem_counts.len != n or
            self.bias_correction1.len != n or self.bias_correction2.len != n or
            (self.adam_steps.len != 0 and self.adam_steps.len != n)) return error.InvalidTrainingGradient;
    }

    pub fn item(self: *const TrainingAdamWManyRequest, i: usize) TrainingAdamWBatchInput {
        return .{
            .weight = self.weights[i],
            .grad = self.grads[i],
            .m = self.m[i],
            .v = self.v[i],
            .elem_count = self.elem_counts[i],
            .bias_correction1 = self.bias_correction1[i],
            .bias_correction2 = self.bias_correction2[i],
            .adam_step = if (self.adam_steps.len == 0) 0 else self.adam_steps[i],
        };
    }
};

/// Column storage for building a `TrainingAdamWManyRequest` from
/// `TrainingAdamWBatchInput` rows. `request` borrows these columns.
pub const TrainingAdamWColumns = struct {
    allocator: std.mem.Allocator,
    tensors: []CT,
    elem_counts: []usize,
    corrections: []f32,
    adam_steps: []u32,

    pub fn init(allocator: std.mem.Allocator, inputs: []const TrainingAdamWBatchInput) !TrainingAdamWColumns {
        const n = inputs.len;
        const tensors = try allocator.alloc(CT, 4 * n);
        errdefer allocator.free(tensors);
        const elem_counts = try allocator.alloc(usize, n);
        errdefer allocator.free(elem_counts);
        const corrections = try allocator.alloc(f32, 2 * n);
        errdefer allocator.free(corrections);
        const adam_steps = try allocator.alloc(u32, n);
        for (inputs, 0..) |input, i| {
            tensors[i] = input.weight;
            tensors[n + i] = input.grad;
            tensors[2 * n + i] = input.m;
            tensors[3 * n + i] = input.v;
            elem_counts[i] = input.elem_count;
            corrections[i] = input.bias_correction1;
            corrections[n + i] = input.bias_correction2;
            adam_steps[i] = input.adam_step;
        }
        return .{ .allocator = allocator, .tensors = tensors, .elem_counts = elem_counts, .corrections = corrections, .adam_steps = adam_steps };
    }

    pub fn deinit(self: *TrainingAdamWColumns) void {
        self.allocator.free(self.tensors);
        self.allocator.free(self.elem_counts);
        self.allocator.free(self.corrections);
        self.allocator.free(self.adam_steps);
        self.* = undefined;
    }

    pub fn request(self: *const TrainingAdamWColumns, options: TrainingAdamWBatchOptions) TrainingAdamWManyRequest {
        const n = self.elem_counts.len;
        return .{
            .weights = self.tensors[0..n],
            .grads = self.tensors[n .. 2 * n],
            .m = self.tensors[2 * n .. 3 * n],
            .v = self.tensors[3 * n .. 4 * n],
            .elem_counts = self.elem_counts,
            .bias_correction1 = self.corrections[0..n],
            .bias_correction2 = self.corrections[n .. 2 * n],
            .adam_steps = self.adam_steps,
            .options = options,
        };
    }
};

/// Out-of-place accumulation into caller-allocated outputs:
/// `outputs[i] = (previous[i] + grads[i] / divisor) * renormalize`, a null
/// previous or grad omitting that term. The outputs are fresh, mutable f32
/// tensors of `elem_counts[i]` elements (`trainingFreshF32`), written in
/// order, so the entry is a write a plan can defer.
pub const TrainingAccumulateIntoManyRequest = struct {
    previous: []const ?CT,
    grads: []const ?CT,
    outputs: []const CT,
    elem_counts: []const usize,
    divisor: f32,
    renormalize: f32,

    pub fn validate(self: *const TrainingAccumulateIntoManyRequest) !void {
        const n = self.outputs.len;
        if (self.previous.len != n or self.grads.len != n or self.elem_counts.len != n) return error.InvalidTrainingGradient;
    }
};

/// AdamW that reads `weights`/`m`/`v` and writes caller-allocated
/// `weight_out`/`m_out`/`v_out` (fresh, mutable, `trainingFreshF32`). Each
/// gradient is cleared, and `flag` (an f32 scalar the caller zeroed) is set
/// to 1 if any output is not finite. `options.pytorch_fused` must be null.
/// The fields mirror `TrainingAdamWManyRequest` (a request's fields must be
/// tensors, plain values or plain slices for a plan to copy it).
pub const TrainingAdamWIntoManyRequest = struct {
    weights: []const CT,
    grads: []const CT,
    m: []const CT,
    v: []const CT,
    elem_counts: []const usize,
    bias_correction1: []const f32,
    bias_correction2: []const f32,
    options: TrainingAdamWBatchOptions,
    weight_out: []const CT,
    m_out: []const CT,
    v_out: []const CT,
    flag: CT,

    pub fn validate(self: *const TrainingAdamWIntoManyRequest) !void {
        const n = self.weights.len;
        if (self.grads.len != n or self.m.len != n or self.v.len != n or self.elem_counts.len != n or
            self.bias_correction1.len != n or self.bias_correction2.len != n or
            self.weight_out.len != n or self.m_out.len != n or self.v_out.len != n) return error.InvalidTrainingGradient;
    }
};

/// Sum of squares over `tensors[i]`'s first `elem_counts[i]` elements,
/// read back to the host.
pub const TrainingSumSquaresManyRequest = struct {
    tensors: []const CT,
    elem_counts: []const usize,

    pub fn validate(self: *const TrainingSumSquaresManyRequest) !void {
        if (self.elem_counts.len != self.tensors.len) return error.InvalidTrainingGradient;
    }
};

/// One vendor GEMM of a frozen-readout training step, writing `output`
/// (row-major F32). `weight_f32`/`weight_bf16`: `output[m, n] = lhs[m, k] ·
/// rhs[n, k]ᵀ` with an F32 or BF16 weight (`lhs` F32, or BF16 for
/// `weight_bf16`). `contract`: the low-rank adjoint product
/// `output[m, n] = op(lhs) · rhs` where `op` transposes a `[k, m]` lhs when
/// `transpose_left`. `zero`: `output` (m·n values) is zeroed and the inputs
/// are unused. `input_gradient_bf16`: `output[m, k] = bf16(lhs[m, n]) ·
/// rhs[n, k]` with a BF16 weight, the upstream rounded to BF16 into `scratch`
/// (m·n BF16 values) first. `accumulate`: `output += lhs` over m·n values.
/// `workspace` is the caller's vendor workspace; its size selects
/// the GEMM algorithm, so a planned step and a direct one choose the same.
pub const TrainingGemmKind = enum { weight_f32, weight_bf16, contract, zero, input_gradient_bf16, accumulate };
pub const TrainingGemmRequest = struct {
    output: CT,
    lhs: CT,
    rhs: CT,
    workspace: CT,
    scratch: ?CT = null,
    kind: TrainingGemmKind,
    m: usize,
    n: usize,
    k: usize,
    transpose_left: bool = false,
};

/// Per-row vocabulary cross-entropy of `base + seed` logits (softcapped by
/// `cap` unless `uncapped`), written to `losses[rows]`; `seed` is replaced by
/// the gradient of the mean loss. `targets` holds `rows` u32 class ids.
pub const TrainingLossSchedule = enum { uncapped, fused, wide_log_softmax };
pub const TrainingVocabularyLossRequest = struct {
    seed: CT,
    losses: CT,
    base: CT,
    targets: CT,
    rows: usize,
    width: usize,
    cap: f32 = 1,
    schedule: TrainingLossSchedule,
};

/// The L2 norm of each gradient, written to `results[i]` on the device.
/// `workspace` holds the partial sums.
pub const TrainingNormsRequest = struct {
    gradients: []const CT,
    results: CT,
    workspace: CT,
};

/// Average each F32 tensor over the data-parallel ranks in place (the bound
/// collective group). A rank running alone leaves the tensors unchanged.
pub const TrainingAllReduceRequest = struct {
    tensors: []const CT,
};

/// AdamW over parameters whose step lives on the device. `state` holds
/// three u32 words: applied steps, whether the current step is skipped, and
/// skipped steps. The step first checks `checks[0..check_count]` (gradient
/// norms, per-row losses): when all are finite it advances the step and
/// updates every parameter with bias corrections derived from it, otherwise
/// it marks the step skipped and changes no slot. Nothing is read on the
/// host, so a recorded step serves every later step.
///
/// Clipping: when `max_norm > 0`, the first `norm_count` checks are gradient
/// norms. The gate combines them as `sqrt(Σ normᵢ²)` in FP64 and, when that
/// exceeds `max_norm`, scales every gradient by `max_norm / norm` (rounded to
/// F32) before the update, writing the scaled gradient back, as the host
/// clip (`training_controls.Config.clipScale` then an in-place scale) does.
pub const TrainingAdamWStepRequest = struct {
    weights: []const CT,
    grads: []const CT,
    m: []const CT,
    v: []const CT,
    state: CT,
    checks: CT,
    check_count: usize,
    rate: f32,
    beta1: f32 = 0.9,
    beta2: f32 = 0.999,
    eps: f32 = 1e-8,
    weight_decay: f32 = 0,
    norm_count: usize = 0,
    max_norm: f32 = 0,

    pub fn validate(self: *const TrainingAdamWStepRequest) !void {
        const n = self.weights.len;
        if (n == 0 or self.grads.len != n or self.m.len != n or self.v.len != n or self.check_count == 0) return error.InvalidTrainingGradient;
        if (!std.math.isFinite(self.max_norm) or self.max_norm < 0 or self.norm_count > self.check_count or
            (self.max_norm > 0 and self.norm_count == 0)) return error.InvalidOptimizerState;
    }
};

pub const TrainingAdamWBatchOptions = struct {
    lr: f32,
    beta1: f32,
    beta2: f32,
    eps: f32,
    weight_decay: f32,
    grad_scale: f32 = 1.0,
    pytorch_fused: ?struct { lr: f64, optimizer: @import("ml").graph.optimizers.AdamWConfig64 } = null,
};

pub const TrainingSumSquaresInput = resident_training.NormInput;
pub const resident_program = @import("resident_program_ops.zig");

pub const MaskedBceWithLogitsRequest = struct {
    logits: CT,
    labels: CT,
    mask: CT,
    positive_weight: f32,
    negative_weight: f32,
    eps: f32,
    mean_reduction: bool,
    output_shape: []const i64,
};

pub const MaskedBceWithLogitsBackwardRequest = struct {
    logits: CT,
    labels: CT,
    mask: CT,
    upstream: CT,
    positive_weight: f32,
    negative_weight: f32,
    eps: f32,
    mean_reduction: bool,
    logits_shape: []const i64,
};

pub const SelectedTiedHeadLogitsRequest = struct {
    hidden: CT,
    weight: CT,
    token_ids: CT,
    in_dim: usize,
    vocab_size: usize,
    frozen_weight: bool,
    output_shape: []const i64,
};

pub const SelectedTiedHeadBackwardRequest = struct {
    weight: CT,
    token_ids: CT,
    upstream: CT,
    in_dim: usize,
    vocab_size: usize,
    frozen_weight: bool,
    hidden_shape: []const i64,
};

pub const LoraLinearBranchResult = struct {
    after_a: CT,
    after_b: CT,
    output: CT,
};

pub const LoraLinearBranchRequest = struct {
    input: CT,
    base: CT,
    lora_a: CT,
    lora_b: CT,
    rows: usize,
    in_dim: usize,
    rank: usize,
    out_dim: usize,
    scale: f32,
};

pub const LoraLinearBackwardResult = struct {
    grad_after_a: CT,
    grad_a: CT,
    grad_b: CT,
};

pub const LoraLinearBackwardBResult = struct {
    grad_after_a: CT,
    grad_b_transposed: CT,
};

pub const LoraLinearBackwardRequest = struct {
    input: CT,
    after_a: CT,
    lora_b: CT,
    output_grad: CT,
    rows: usize,
    in_dim: usize,
    rank: usize,
    out_dim: usize,
    scale: f32,
};

pub const LoraLinearBackwardBRequest = struct {
    after_a: CT,
    lora_b: CT,
    output_grad: CT,
    rows: usize,
    rank: usize,
    out_dim: usize,
    scale: f32,
};

pub const LinearPlannedRequest = struct {
    input: CT,
    weight: CT,
    bias: CT,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    operator_plan: OperatorPlan,
};

pub const LinearNoBiasPlannedRequest = struct {
    input: CT,
    weight: CT,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    operator_plan: OperatorPlan,
};

pub const SplitLastDim3Result = struct {
    first: CT,
    second: CT,
    third: CT,
};

pub const MulMatIdRequest = struct {
    input: CT,
    expert_ids: []const u32,
    expert_tile_ids: ?[]const u32 = null,
    tile_row_starts: ?[]const u32 = null,
    tile_row_counts: ?[]const u32 = null,
    weight: CT,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
};

pub const MoeLinearNoBiasRequest = MulMatIdRequest;

pub const MoeScatterAddRequest = struct {
    base: CT,
    row_ids: []const u32,
    row_weights: []const f32,
    updates: CT,
    rows: usize,
    dim: usize,
};

pub const MoeRouteSelection = struct {
    expert_ids: []u32,
    route_weights: []f32,
    rows: usize,
    top_k: usize,
};

pub const MoeLinearNoBiasPairResult = struct {
    first: CT,
    second: CT,
};

pub const ExportTensorData = struct {
    dtype: tensor_mod.DType,
    payload: union(enum) {
        bytes: []u8,
        quantized_f32: struct {
            tensor_type: gguf_tensor_types.TensorType,
            raw_bytes: []u8,
            shape: []i64,
        },
    },
};

pub const PendingI32ScalarDownload = struct {
    handle: usize,
};

pub const SampleLastRowRequest = struct {
    tensor: CT,
    rows: usize,
    dim: usize,
    temperature: f32,
    top_k: usize,
    top_p: f32,
    min_p: f32,
    repetition_penalty: f32 = 1.0,
    frequency_penalty: f32 = 0.0,
    presence_penalty: f32 = 0.0,
    token_history: []const i64 = &.{},
};

/// Cluster-screened vocabulary argmax (`lib/tile` `cluster_screened_argmax`):
/// the greedy token of `vocab_weight * hidden`, scored only over the `top_k`
/// clusters whose `centroid_weight` rows score highest. `ordering` lists the
/// vocabulary by cluster as F32 token ids (`vocab / clusters` per cluster).
pub const ClusterScreenedArgmaxRequest = struct {
    /// One F32 row of `hidden_size`.
    hidden: CT,
    vocab_weight: CT,
    centroid_weight: CT,
    ordering: CT,
    hidden_size: usize,
    vocab_size: usize,
    clusters: usize,
    top_k: usize,
};

pub const Gemma4MtpConcatOrder = enum(u32) {
    embedding_activation = 0,
    activation_embedding = 1,
};

pub const Gemma4MtpPreprojectRequest = struct {
    target_embedding: CT,
    activation: CT,
    weight: CT,
    backbone_hidden: usize,
    draft_hidden: usize,
    concat_order: Gemma4MtpConcatOrder = .embedding_activation,
};

pub const Gemma4MtpVerifyCommitResult = struct {
    target_choices: []u32 = &.{},
    target_choices_owned: bool = false,
    compact_device_result: bool = false,
    correction_token: ?u32 = null,
    bonus_token: ?u32 = null,
    matched_drafts: usize,
    accepted: usize,
    correction_added: bool,
    had_bonus: bool,
    bonus_skipped: bool,
    hit_eos: bool,
    commit_forward_required: bool,
    accepted_hidden_row: ?usize,

    pub fn deinit(self: *Gemma4MtpVerifyCommitResult, allocator: std.mem.Allocator) void {
        if (self.target_choices_owned and self.target_choices.len != 0) allocator.free(self.target_choices);
        self.* = undefined;
    }
};

pub const Gemma4MtpVerifyCommitRequest = struct {
    input: CT,
    weight: CT,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    suppress_token_ids: []const i32,
    draft_tokens: []const i64,
    eos_token_ids: []const i32,
    accept_bonus: bool,
    allocator: std.mem.Allocator,
    /// No allocation or backend state changes. Empty drafts retain optional
    /// decline; overflowing row counts have the ordinary shape error.
    pub fn verifyLength(self: *const @This()) error{InvalidTensorShape}!?usize {
        if (self.draft_tokens.len == 0) return null;
        const length = std.math.add(usize, self.draft_tokens.len, 1) catch return error.InvalidTensorShape;
        if (self.rows < length) return error.InvalidTensorShape;
        return length;
    }

    fn isEos(self: *const @This(), token: usize) bool {
        for (self.eos_token_ids) |eos| {
            if (eos >= 0 and token == @as(usize, @intCast(eos))) return true;
        }
        return false;
    }

    /// Borrow choices. The backend transfers its allocation only after this
    /// succeeds; errors preserve its existing cleanup responsibility.
    pub fn classifyTargetChoices(self: *const @This(), target_choices: []u32) error{ InvalidTensorShape, InvalidModelOutput }!Gemma4MtpVerifyCommitResult {
        const length = (try self.verifyLength()) orelse return error.InvalidTensorShape;
        if (target_choices.len < length) return error.InvalidTensorShape;
        var matched_drafts: usize = 0;
        var accepted: usize = 0;
        var correction_added = false;
        var hit_eos = false;

        for (self.draft_tokens, 0..) |draft_token_raw, i| {
            if (draft_token_raw < 0) return error.InvalidModelOutput;
            const draft_token: usize = @intCast(draft_token_raw);
            const target_choice: usize = @intCast(target_choices[i]);
            if (target_choice == draft_token) {
                matched_drafts += 1;
                accepted += 1;
                if (self.isEos(target_choice)) {
                    hit_eos = true;
                    break;
                }
            } else {
                correction_added = true;
                accepted = matched_drafts + 1;
                if (self.isEos(target_choice)) {
                    hit_eos = true;
                }
                break;
            }
        }

        const can_bonus = matched_drafts == self.draft_tokens.len and !hit_eos;
        const had_bonus = can_bonus and self.accept_bonus;
        const bonus_skipped = can_bonus and !self.accept_bonus;
        if (had_bonus) {
            const bonus_token: usize = @intCast(target_choices[self.draft_tokens.len]);
            accepted += 1;
            if (self.isEos(bonus_token)) {
                hit_eos = true;
            }
        }

        const commit_forward_required = correction_added or had_bonus;
        const accepted_hidden_row: ?usize = if (accepted != 0 and !commit_forward_required)
            accepted - 1
        else
            null;

        return .{
            .target_choices = target_choices,
            .target_choices_owned = false,
            .matched_drafts = matched_drafts,
            .accepted = accepted,
            .correction_added = correction_added,
            .had_bonus = had_bonus,
            .bonus_skipped = bonus_skipped,
            .hit_eos = hit_eos,
            .commit_forward_required = commit_forward_required,
            .accepted_hidden_row = accepted_hidden_row,
        };
    }
};

pub const TakeRowsRequest = struct {
    input: CT,
    row_ids: []const u32,
    rows: usize,
    dim: usize,
};

pub const GlinerWordEmbeddingsRequest = struct {
    hidden: CT,
    words_mask: []const i64,
    batch: usize,
    seq_len: usize,
    hidden_size: usize,
    num_words: usize,
};

pub const GlinerLabelGruCombinedRequest = struct {
    label_embeddings: CT,
    num_labels: usize,
    hidden_size: usize,
    /// CountLSTMv2 consumes the GRU output with its label-state skip
    /// connection. CountLSTMv1 consumes the raw GRU state before concatenating
    /// the original label state into its projector.
    add_residual: bool = true,
};

pub const GlinerGatherConcatReluRequest = struct {
    start: CT,
    end: CT,
    start_rows: []const u32,
    end_rows: []const u32,
    source_rows: usize,
    rows: usize,
    dim: usize,
};

pub const DenseMlp2Request = struct {
    input: CT,
    first_weight: CT,
    first_bias: CT,
    second_weight: CT,
    second_bias: CT,
    rows: usize,
    in_dim: usize,
    hidden_dim: usize,
    out_dim: usize,
    activation: DecoderRuntimeActivationKind = .relu,
    /// Float16 slots over many rows may run both projections as tiles with
    /// the activation in the first one's store. `f16_hidden` also stores the
    /// activation in half precision for the second to read, which rounds the
    /// hidden values; `f32_hidden` keeps them F32. `off` leaves the choice to
    /// the backend's other routes.
    f16_tiles: enum { off, f32_hidden, f16_hidden } = .off,
};

pub const DenseFfnLayerNormRequest = struct {
    input: CT,
    residual: CT,
    first_weight: CT,
    first_bias: CT,
    second_weight: CT,
    second_bias: CT,
    layer_norm_weight: CT,
    layer_norm_bias: CT,
    rows: usize,
    hidden_size: usize,
    intermediate_size: usize,
    eps: f32,
    activation: DecoderRuntimeActivationKind = .gelu,
};

pub const DenseLinearLayerNormRequest = struct {
    input: CT,
    residual: CT,
    weight: CT,
    bias: CT,
    layer_norm_weight: CT,
    layer_norm_bias: CT,
    rows: usize,
    in_dim: usize,
    hidden_size: usize,
    eps: f32,
};

pub const DebertaEmbeddingsRequest = struct {
    word_embeddings: CT,
    layer_norm_weight: CT,
    layer_norm_bias: CT,
    input_ids: []const i64,
    attention_mask: []const i64,
    total: usize,
    hidden_size: usize,
    eps: f32,
    control: ?InferenceExecutionControl = null,
};

/// Fused MoE forward: route selection + expert compute + scatter-add,
/// entirely on GPU with no CPU round-trips for routing.
/// How router logits choose and weight experts (`lib/tile` `route_select`).
pub const RouteScoring = enum(u8) {
    /// Top-k of `scale * logit`, weighted by the softmax over the selection.
    softmax,
    /// Top-k of `sigmoid(logit) + bias`, weighted by the selected sigmoids
    /// normalized to `route_scale`.
    biased_sigmoid,
};

pub const MoeForwardFusedRequest = struct {
    layer_index: usize,
    input: CT, // [total, hidden_size]
    router_logits: CT, // [total, num_experts]
    w1: CT, // gate weight (packed experts)
    w3: CT, // up weight (packed experts)
    w2: CT, // down weight (packed experts)
    expert_scale: ?CT, // per-expert output scale [num_experts], or null
    total: usize,
    hidden_size: usize,
    inter_size: usize,
    num_experts: usize,
    top_k: usize,
    router_logit_scale: f32 = 1.0,
    activation: DecoderRuntimeActivationKind,
    scoring: RouteScoring = .softmax,
    /// Per-expert selection bias (`biased_sigmoid`).
    route_bias: ?CT = null,
    route_scale: f32 = 1.0,
};

/// One token's routes as device tensors: `ids` holds `total * top_k` expert
/// indices (32-bit), `weights` their router weights, in route order.
pub const MoeRoutes = struct {
    ids: CT,
    weights: CT,
};

/// Route selection that keeps its result on the device, so a plan can record
/// it and hand it to `moeRoutedExperts` without a readback.
pub const MoeSelectRoutesTensorRequest = struct {
    layer_index: usize,
    router_logits: CT, // [total, num_experts]
    total: usize,
    num_experts: usize,
    top_k: usize,
    router_logit_scale: f32 = 1.0,
    /// Per-expert output scale. Both halves receive it and a backend applies
    /// it exactly once: CUDA folds it into the route weights, Metal applies
    /// it in the routed sum.
    expert_scale: ?CT = null,
    scoring: RouteScoring = .softmax,
    route_bias: ?CT = null,
    route_scale: f32 = 1.0,
    /// Score each logit at its BF16 value (round to nearest even) before
    /// `router_logit_scale`, as a BF16 runtime's router publishes its
    /// logits. Softmax only.
    bf16_logits: bool = false,
};

/// The routed experts of `MoeForwardFusedRequest` reading routes chosen by
/// `moeSelectRoutesTensor`.
pub const MoeRoutedExpertsRequest = struct {
    layer_index: usize,
    input: CT, // [total, hidden_size]
    route_ids: CT,
    route_weights: CT,
    w1: CT,
    w3: CT,
    w2: CT,
    expert_scale: ?CT,
    total: usize,
    hidden_size: usize,
    inter_size: usize,
    num_experts: usize,
    top_k: usize,
    activation: DecoderRuntimeActivationKind,
    /// Block-scaled experts with capped SwiGLU: `w1` holds the interleaved
    /// gate/up values and `w2` the down values (`w3` and `activation` are
    /// unused); `input` and the output are BF16 rows. NVFP4 is E2M1 with an
    /// E4M3 scale per 16 plus a per-expert amax and a shared denominator;
    /// MXFP8 is E4M3 with an E8M0 scale per 32. Flat fields keep the request
    /// recordable as a plan node.
    block_scaled_format: ?BlockScaledFormat = null,
    gate_up_scales: ?CT = null,
    gate_up_amax: ?CT = null,
    gate_up_denominator: ?CT = null,
    down_scales: ?CT = null,
    down_amax: ?CT = null,
    down_denominator: ?CT = null,
    /// SwiGLU with `gate_cap * tanh(gate / gate_cap)`, and the same on up.
    gate_cap: f32 = 0,
    up_cap: f32 = 0,
    /// Apply the route weight after the down projection instead of to the
    /// activation.
    weight_after_projection: bool = false,
    /// `w1` is gate-only and `w3` is up-only, each with its own
    /// `up_scales`/`up_amax`/`up_denominator` (mirroring the `gate_up_*`
    /// fields, which are unused in this mode) instead of one fused,
    /// interleaved operand. ModelOpt NVFP4 checkpoints (Qwen4) calibrate
    /// and export gate_proj and up_proj as two independent matrices;
    /// Inkling 2 leaves this false and its bits don't change.
    separate_gate_up: bool = false,
    up_scales: ?CT = null,
    up_amax: ?CT = null,
    up_denominator: ?CT = null,
    /// Fixed per-expert activation quantization scales (the checkpoint's
    /// `input_scale`) for the gate, up and down projections respectively,
    /// in place of the row's own peak magnitude. Only meaningful with
    /// `separate_gate_up`; null keeps the existing data-dependent scale.
    calibrated_gate_scale: ?CT = null,
    calibrated_up_scale: ?CT = null,
    calibrated_down_scale: ?CT = null,
    /// Plain SwiGLU (`gate * sigmoid(gate) * up`), no softcap. `gate_cap`/
    /// `up_cap` are ignored and may be left at zero. Only meaningful with
    /// `separate_gate_up`.
    no_cap: bool = false,
    /// `w1` stacks each expert's gate rows and then its up rows
    /// (`[experts, 2 * inter_size, hidden_size]`, a GGUF `ffn_gate_up_exps`
    /// bank); `w3` is ignored. Plain experts only.
    packed_gate_up: bool = false,
};

/// Grouped-query attention over token-major rows whose keys come in
/// segments that are never concatenated (a cached prefix, then the current
/// rows). `query` is `[rows, heads * dim]`; `keys[i]` and `values[i]` are
/// `[n_i, kv_heads * dim]` F32. Unmasked, every row sees every key. Causal,
/// the query rows are the last `rows` of the keys, a row sees its own key and
/// the `window - 1` before it (all of them for 0), and a row inside a visible
/// span `[first, end)` (key positions, ordered and disjoint) also sees the
/// span's later keys. Scores are scaled by `score_scale`. Returns token-major
/// F32 `[rows, heads * dim]`, or null when the backend has no kernel for the
/// geometry.
/// The final-logit softcap `cap * tanh(x / cap)` over `[count]` F32 values
/// into a new F32 tensor. With `bf16_input` each value is first rounded to
/// BF16, as a BF16 runtime's vocabulary projection stores its logits. A
/// backend without the form declines.
pub const LogitSoftcapRequest = struct {
    input: CT,
    cap: f32,
    bf16_input: bool = false,
};

pub const GroupedAttentionRequest = struct {
    query: CT,
    keys: []const CT,
    values: []const CT,
    rows: usize,
    heads: usize,
    kv_heads: usize,
    dim: usize,
    score_scale: f32 = 1.0,
    causal: bool = false,
    window: usize = 0,
    spans: []const [2]u32 = &.{},
    /// The query is `[heads, rows, dim]`, each segment `[kv_heads, n, dim]`,
    /// and the result `[rows, heads, dim]`. A backend may take causal
    /// head-major attention over a single segment only.
    head_major_operands: bool = false,
    // Token-major: the first key and value segments may be the backend's
    // `groupedAttentionKeysF16` rows.
};

/// A retained key or value cache kept as the F16 rows `groupedAttention`
/// reads (`groupedAttentionKeysF16`): the last `keep` rows of `prefix`
/// (`[prefix_rows, width]` F16, or none) followed by the first `real` rows
/// of `rows` (token-major F32 `[n, width]`, n >= real), each F32 value
/// converted exactly as `groupedAttentionKeysF16` converts it. Returns a new
/// F16 `[keep, width]` tensor, or null where the backend keeps no F16 rows.
pub const GroupedAttentionRetainF16Request = struct {
    prefix: ?CT = null,
    prefix_rows: usize = 0,
    rows: CT,
    real: usize,
    width: usize,
    keep: usize,
};

pub const BlockScaledFormat = enum { nvfp4, mxfp8, q8_0 };

/// Reorder a block-scaled expert bank (`values` and `scales` of `experts`
/// experts, each `[out_width, in_width]`) in place into the tile layout the
/// backend's `moeRoutedExperts` prefers, once at load. Values and their
/// products are unchanged; only the byte order is. Returns false where the
/// backend keeps the checkpoint order.
/// Prepare a BF16 vocabulary head `[out_width, in_width]` for `greedyHead`
/// (a backend copy in its matvec layout and a coarse shortlist). The weight
/// itself is unchanged. A weight packed for F32 outputs
/// (`DenseBf16PackRequest.f32_output`) is its own exact copy; its BF16 rows
/// (`rows`) are read only while preparing, so the caller may free them.
pub const PrepareGreedyHeadRequest = struct {
    weight: CT,
    in_width: u32,
    out_width: u32,
    rows: ?CT = null,
};

/// The argmax of `softcap(input @ weight^T)` for each of `rows` BF16 input
/// rows, over a head prepared with `prepareGreedyHead`: a coarse shortlist
/// bounds which outputs may win and the winner comes from exact BF16 dots,
/// so no `[rows, out_width]` logits are written.
pub const GreedyHeadRequest = struct {
    input: CT,
    weight: CT,
    rows: u32,
    in_width: u32,
    out_width: u32,
    softcap: f32,
};

pub const PrepareBlockScaledExpertsRequest = struct {
    values: CT,
    scales: CT,
    format: BlockScaledFormat,
    in_width: u32,
    out_width: u32,
    experts: u32,
};

/// Depth mix of a residual stack ("attention residuals"). For each row, every
/// source (the `sources - 1` earlier blocks, then `last` plus `addend`) is
/// scored `dot(x, query / sqrt(width)) / rms(x)` (rms with `epsilon`); the
/// output is the softmax-over-sources weighted sum of `x / rms(x)`. F32 rows
/// out, or with `gamma` the RMS-normalized product with `gamma` (BF16 rows,
/// `norm_epsilon`). Sources are BF16. Block `i` of `blocks` is slot
/// `(block_indices >> 4 * i) & 15` of a `[slots, rows, width]` stack.
pub const ResidualDepthMixRequest = struct {
    blocks: ?CT = null,
    block_indices: u32 = 0x76543210,
    last: CT,
    addend: ?CT = null,
    query: CT,
    /// Above one, `query` is `[query_count, width]` and the F32 output holds
    /// one `[rows, width]` mix per query, in query order, each equal to the
    /// single-query mix. `gamma` must be null. A backend may decline it.
    query_count: u32 = 1,
    sources: u32,
    rows: u32,
    width: u32,
    epsilon: f32,
    gamma: ?CT = null,
    norm_epsilon: f32 = 0,
};

/// Causal depthwise convolution over four taps per channel, carrying the last
/// three rows across calls: row `t` of the output is
/// `output_scale * sum_k weight[k] * x[t - 3 + k]`, where rows before the
/// first input row come from `history` (`valid_history` of them are real; the
/// rest read as zero). BF16 throughout; `next_history` holds the newest three
/// rows for the next call.
/// With `dynamic_taps` (`[rows, channels / head_size, 4]` BF16) each head's
/// taps for each row are added to `weight`'s. With `head_norm`, each
/// `head_size` group of the output is RMS-normalized (`epsilon`), and when
/// `clip > 0` its L2 norm is capped at `clip`.
pub const CausalTapConvRequest = struct {
    input: CT,
    weight: CT,
    history: CT,
    dynamic_taps: ?CT = null,
    rows: u32,
    channels: u32,
    head_size: u32 = 0,
    valid_history: u32,
    output_scale: f32,
    head_norm: bool = false,
    clip: f32 = 0,
    epsilon: f32 = 1,
};

pub const CausalTapConvResult = struct {
    output: CT,
    next_history: CT,
};

/// A gated low-rank residual controller. The message is the two-source depth
/// mix of the bank blocks (`bank_first`, `bank_second`) against `query`; the
/// pair `[rms_normalize(destination), rms_normalize(message)]` projects down
/// to `rank` (`down`, `[rank, 2 * width]` BF16) and up to gain and forget
/// gates (`gates`, `[2, width, rank]` BF16, F32 out); the output is
/// `rms_norm((1 - tanh(forget)) * destination + tanh(gain) * message) * gamma`
/// (BF16 rows). `destination` and the message are F32 rows.
pub const GatedResidualRequest = struct {
    destination: CT,
    bank_first: CT,
    bank_second: CT,
    query: CT,
    /// The message when the caller already holds it (a `ResidualDepthMix`
    /// of the two bank blocks against `query` at `epsilon`), so several
    /// controllers over one bank share a mix. A backend may decline it.
    message: ?CT = null,
    down: CT,
    gates: CT,
    gamma: CT,
    rows: u32,
    width: u32,
    rank: u32,
    epsilon: f32,
};

/// Three gated residual controllers of one row over the same bank and
/// destination (`GatedResidualRequest` each, with `query<i>`, `down<i>`,
/// `gates<i>` and `gamma<i>`): one BF16 output `[3, width]`, row `i`
/// controller `i`'s, each equal to that controller's `gatedResidual`.
/// Plain fields rather than arrays, so a plan can record the call.
pub const GatedResidualThreeRequest = struct {
    destination: CT,
    bank_first: CT,
    bank_second: CT,
    query0: CT,
    query1: CT,
    query2: CT,
    down0: CT,
    down1: CT,
    down2: CT,
    gates0: CT,
    gates1: CT,
    gates2: CT,
    gamma0: CT,
    gamma1: CT,
    gamma2: CT,
    width: u32,
    rank: u32,
    epsilon: f32,
};

/// Per-head RMS norm over BF16 rows `[rows, heads * dim]`, optionally
/// weighted by `gamma` (`[heads * dim]`). With `clip > 0` each head's L2 norm
/// is capped at `clip` instead. Rows at absolute position `position + r`
/// beyond `log_floor` are further scaled by `1 + log_alpha * log(p / log_floor)`
/// (length-aware query scaling; `log_floor` 0 turns it off). BF16 out.
pub const LogScaledHeadNormRequest = struct {
    input: CT,
    gamma: ?CT = null,
    rows: u32,
    heads: u32,
    dim: u32,
    position: u32,
    log_floor: u32 = 0,
    log_alpha: f32 = 0,
    clip: f32 = 0,
    epsilon: f32,
    /// The lane of a batched decode step whose `position` this is
    /// (`PlanCompute.beginStepLanes`); 0 outside one.
    lane: u2 = 0,
};

/// `out[i] = rms_norm(table[ids[i]]) * gamma` over BF16 rows of `width`
/// (`table_rows` rows), BF16 out: an embedding lookup with its norm.
pub const IndexedRowRmsRequest = struct { table: CT, gamma: CT, ids: []const u32, table_rows: u32, width: u32, epsilon: f32 };

/// A `[rows, cols]` view of `tensor`'s elements from element `first`, of the
/// tensor's own element type, sharing (and retaining) its storage.
pub const ElementViewRequest = struct { tensor: CT, first: usize, rows: u32, cols: u32 };

/// Copy `count` elements of `src` from element `src_first` to `dst` from
/// `dst_first`, in stream order. Both tensors have the same element type.
pub const CopyElementsRequest = struct { dst: CT, dst_first: usize, src: CT, src_first: usize, count: usize };

/// `copyElements` by rows of `width` elements: rows `src_row ..` of `src`
/// to rows `dst_row ..` of `dst`. The row indices are a plan's step
/// operands (a cache row, a token's table row), so a recorded forward
/// replays at the next position.
pub const CopyRowsRequest = struct { dst: CT, dst_row: u32, src: CT, src_row: u32, rows: u32, width: u32 };

/// Greedy transducer decoding on the device (`lib/tile` `transducer_step`).
/// `state` is the F32 decode state (`transducer_step.State`), `[1, 8]`.
/// `relu(projected[min(frame + r, frames - 1)] + p)` for `window` rows `r`,
/// with `p = projector_weight * hidden + projector_bias` (the prediction
/// network's output): `[window, width]`.
/// `batch` sequences: sequence `b`'s rows start at row `b * frame_stride` of
/// `projected`, row `b` of `hidden` and `state`, row `b * window` of the
/// result.
pub const TransducerJointInputRequest = struct { projected: CT, hidden: CT, projector_weight: CT, projector_bias: CT, state: CT, window: usize, width: usize, batch: usize = 1, frame_stride: usize = 0 };

/// The greedy walk over a window's joint logits `[window, outputs]` (labels
/// then durations): advances `state`, appends emitted labels to `log`
/// (`[log_capacity, 4]`) and writes the emitted label's `table` row to
/// `input` (`[1, width]`). An ordered write.
pub const TransducerAdvanceRequest = struct {
    logits: CT,
    table: CT,
    state: CT,
    log: CT,
    input: CT,
    window: usize,
    vocab: usize,
    outputs: usize,
    blank: usize,
    max_symbols: usize,
    width: usize,
    log_capacity: usize,
    duration_count: usize,
    durations: [8]u32,
    /// Sequences: `b`'s logits at row `b * window`, state at row `b`, log at
    /// entry `b * log_capacity`, input at row `b`.
    batch: usize = 1,
};

/// The greedy walk with dictionary biasing (`transducer_step.biasedAdvance`):
/// the fields of `TransducerAdvanceRequest`, plus each sequence's phrase
/// table (`phrases`, `[batch, phrase_capacity * Dictionary.stride]`) and
/// dictionary block (`block`, `[batch, Dictionary.blockLen(phrase_capacity)]`,
/// written in place). Sets `State.checkpoint` for `transducerCheckpointRows`.
/// An ordered write.
pub const TransducerBiasedAdvanceRequest = struct {
    logits: CT,
    table: CT,
    state: CT,
    log: CT,
    input: CT,
    phrases: CT,
    block: CT,
    window: usize,
    vocab: usize,
    outputs: usize,
    blank: usize,
    max_symbols: usize,
    width: usize,
    log_capacity: usize,
    duration_count: usize,
    durations: [8]u32,
    phrase_capacity: usize,
    batch: usize = 1,
};

/// One LSTM layer's rows around a dictionary edit
/// (`transducer_step.checkpointRows`): where `state` marks a save, `hidden`
/// and `cell` (`[batch, width]`) go to `saved` (`[batch, 2 * width]`); where
/// it marks a restore they come back. An ordered write.
pub const TransducerCheckpointRowsRequest = struct { hidden: CT, cell: CT, saved: CT, state: CT, width: usize, batch: usize = 1 };

/// One LSTM layer step (PyTorch gate order: input, forget, cell, output):
/// the gate products of `input` (`[1, input_width]`, through
/// `input_weight` `[4 * width, input_width]`) and `hidden_in` (through
/// `state_weight` `[4 * width, width]`), `bias` (`[4 * width]`), then the cell
/// update, writing `cell` in place and `hidden_out`, when `state` marks an
/// emitted label; else `hidden_out` is `hidden_in`. With `projected_input`
/// the input is already the input products (`[1, 4 * width]`) and
/// `input_weight` is not read. An ordered write.
pub const LstmStepMaskedRequest = struct {
    input: CT,
    input_weight: CT,
    state_weight: CT,
    bias: CT,
    cell: CT,
    hidden_in: CT,
    hidden_out: CT,
    state: CT,
    width: usize,
    input_width: usize,
    projected_input: bool,
    /// Sequences, each a row of `input`, `cell`, the hidden states and
    /// `state`; the weights are shared.
    batch: usize = 1,
};

/// The transducer joint head `logits[r] = weight . joint[r] + bias` over
/// `rows` F32 joint rows `[rows, width]`, an F16 weight `[outputs, width]`
/// and an F32 bias `[outputs]`; F32 logits `[rows, outputs]`. Null when
/// declined (`transducer_step.halfShapes`).
pub const TransducerJointHeadRequest = struct { joint: CT, weight: CT, bias: CT, rows: usize, width: usize, outputs: usize };

/// `out = input @ weight^T` for BF16 rows `[rows, in_width]` and a BF16
/// weight `[out_width, in_width]` (rows past `out_width` are ignored), as
/// BF16 or, with `f32_output`, F32. A positive `softcap` applies
/// `softcap * tanh(x / softcap)` to F32 outputs. With `bias` (BF16
/// `[out_width]`) the bias joins the F32 accumulation before the BF16
/// rounding; `activation` then applies to the BF16 output (BF16 outputs
/// only). A backend may decline either.
/// How a `Bf16LinearRequest` weight is stored.
pub const DenseWeightFormat = enum {
    /// BF16 `[out_width, in_width]`.
    bf16,
    /// GGUF Q8_0 arithmetic (32 INT8 codes per F16 scale) from
    /// `denseQ8FromBlocks`: `out_width` rows of
    /// `antfly_tile.bf16_rows_projection.q8RowBytes(in_width)` bytes each
    /// (`in_width` a multiple of 128), so a byte range of whole rows views
    /// a slice of the weight; the order inside a row is the backend's.
    q8_0,
    /// The BF16 values of `bf16`, losslessly packed by `denseBf16Pack` in
    /// the backend's own layout (fewer bytes read a decode step). Rows are
    /// sliced by `Bf16LinearRequest.weight_first_row`, not by views.
    bf16_packed,
};

pub const Bf16LinearRequest = struct {
    input: CT,
    weight: CT,
    rows: u32,
    in_width: u32,
    out_width: u32,
    /// A backend without the format declines.
    weight_format: DenseWeightFormat = .bf16,
    f32_output: bool = false,
    softcap: f32 = 0,
    /// Optional BF16 `[out_width]` bias added to each F32 dot before the
    /// store. A backend without it declines.
    bias: ?CT = null,
    /// Applied to the BF16 output (BF16 outputs only); a backend without
    /// it declines.
    activation: Bf16LinearActivation = .none,
    /// Cumulative output-column ends of planes stored one after another,
    /// each `[rows, plane width]` row major (a stacked projection's parts
    /// for several rows). Empty: one `[rows, out_width]` output. A backend
    /// without planes declines.
    plane_ends: []const u32 = &.{},
    /// The first weight row the call projects (`bf16_packed` weights, whose
    /// row slices are not views).
    weight_first_row: u32 = 0,
    /// Output columns from `segment_ends[0]` read `segment_second`'s rows
    /// and from `segment_ends[1]` `segment_third`'s, instead of `input`'s
    /// (a stacked query, key and value projection over three inputs in one
    /// call; each end a plane end when there are planes). A backend without
    /// segments declines.
    segment_second: ?CT = null,
    segment_third: ?CT = null,
    segment_ends: [2]u32 = .{ 0, 0 },
    /// A wide `bf16_packed` call projects BF16 weight rows restored from
    /// the packed ones. `.keep` keeps them for the next call over the same
    /// rows, `.last` uses kept rows and then frees them (a layer the
    /// caller projects several times in one forward restores it once).
    /// Restored rows equal the weight's, so the outputs do not change. A
    /// call of eight rows or fewer frees every kept restoration.
    restored: RestoredRows = .none,
    /// The rows need not round as a one-row call of the same row would (a
    /// prompt's rows): a backend may take its throughput schedule for them,
    /// such as Metal's matrix tiles. Decode and verification steps leave it
    /// off, so their rows keep the one-row bits.
    throughput_rows: bool = false,
};

pub const RestoredRows = enum { none, keep, last };

/// A BF16 `[rows, cols]` weight losslessly packed for
/// `DenseWeightFormat.bf16_packed` projections, at load. Null where the
/// backend has no packed format or the shape does not pack (the caller
/// keeps the BF16 weight).
pub const DenseBf16PackRequest = struct {
    weight: CT,
    rows: u32,
    cols: u32,
    /// Pack for F32 outputs (a vocabulary head's logits) instead of BF16
    /// ones: `bf16Linear` then serves any row count, each row the one-row
    /// bits, with F32 or BF16 outputs and a softcap, and `prepareGreedyHead`
    /// takes the packed weight as its exact copy.
    f32_output: bool = false,
};

/// Row-major GGUF Q8_0 blocks (`rows` rows of `cols` values, an F16 scale
/// then 32 INT8 codes a block) as the backend's `DenseWeightFormat.q8_0`
/// weight, uploaded once at load. Null where the backend has no Q8_0
/// projection.
pub const DenseQ8FromBlocksRequest = struct {
    blocks: []const u8,
    rows: u32,
    cols: u32,
};

// BF16 block decoder ops: a small dense decoder over a block of rows (a
// block drafter) and a low-rank recurrent head. Kernels: `zig/lib/tile`
// `block_decoder_bf16.zig` (Metal) and the CUDA standalone image
// `block_decoder_bf16`. All rows are BF16.

/// `rms_norm(sum_t weights[t] * planes[t][row]) * gamma` over `[rows, width]`
/// rows (`width` at most 4096); BF16 out.
pub const WeightedRowsRmsRequest = struct {
    /// Four planes as fields rather than an array: a plan copies requests
    /// whose fields are tensors, plain values or slices.
    plane0: CT,
    plane1: CT,
    plane2: CT,
    plane3: CT,
    weights: [4]f32,
    gamma: CT,
    rows: u32,
    width: u32,
    epsilon: f32,
};

/// `sum = bf16(residual + update)` and `normed = rms_norm(residual + update)
/// * gamma` over `[rows, width]` rows (`width` at most 4096).
pub const ResidualAddRmsRequest = struct {
    residual: CT,
    update: CT,
    gamma: CT,
    rows: u32,
    width: u32,
    epsilon: f32,
};

pub const ResidualAddRmsResult = struct { sum: CT, normed: CT };

/// Per-head RMS norm of `[rows, heads * 128]` with `gamma` (`[128]`), rounded
/// to BF16, then NeoX rotary embedding (halves of 64) at position
/// `start + row` with base `theta`.
pub const HeadRmsRopeRequest = struct {
    input: CT,
    gamma: CT,
    rows: u32,
    heads: u32,
    start: u32,
    theta: f32,
    epsilon: f32,
};

/// `silu(gate) * up` over `values` BF16 elements.
pub const SwigluBf16Request = struct { gate: CT, up: CT, values: u32 };

/// Unmasked grouped-query attention with head width 128: every query row of
/// `query` (`[rows, q_heads * 128]`) attends all `key_count` rows of `keys`
/// and `values` (`[key_count, kv_heads * 128]`) with scores scaled by
/// `1 / sqrt(128)`; BF16 out.
pub const BlockGqaAttentionRequest = struct {
    query: CT,
    keys: CT,
    values: CT,
    rows: u32,
    q_heads: u32,
    kv_heads: u32,
    key_count: u32,
    /// The keys and values start at this row of `keys`/`values` (a window's
    /// first cached row); a plan step operand with `key_count`.
    first_key: u32 = 0,
};

/// One step of a low-rank gated recurrence from F32 pre-activations `raw`
/// (`[3 * rank]`: gate, candidate, latent): `state' = g * state + (1 - g) *
/// tanh(c)` with `g = sigmoid`, and `latent = tanh(l)`, BF16 rounded as the
/// published head rounds them.
pub const LowRankRecurrentGateRequest = struct { state: CT, raw: CT, rank: u32 };

pub const LowRankRecurrentGateResult = struct { state: CT, latent: CT };

/// Index tensors of these ops are F32 tensors whose words hold U32 token ids
/// bit for bit (`@bitCast` on the host), so they upload and read back
/// through the ordinary F32 paths.
///
/// Row `index[index_element]` of a BF16 `[row_count, width]` table, read on
/// the device (zeros past `row_count`); `[1, width]` out.
pub const IndexedRowGatherRequest = struct { table: CT, index: CT, index_element: u32, row_count: u32, width: u32 };

/// Write to `destination[destination_index]` (U32) the lowest index of the
/// highest `cap * tanh(bf16(base + bias) / cap)` over `count` BF16 values.
pub const SoftcappedSumArgmaxRequest = struct {
    base: CT,
    bias: CT,
    count: u32,
    cap: f32,
    destination: CT,
    destination_index: u32,
};

pub const Bf16LinearActivation = enum {
    none,
    /// The patch transformer's GELU over BF16 values
    /// (`PatchTransformerStage.gelu`).
    gelu,
};

/// The stages of a BF16 patch transformer over an image's patch grid (the
/// `patch_transformer_bf16` tile family): a ViT with 20-pixel patches on a
/// `grid_x` by `grid_y` grid, a class row before the patch rows and a 2x2
/// patch merge. Its attention is `visionAttention` with `.patch_grid`
/// rotary positions. Every stage returns a new BF16 tensor; its inputs are
/// left unchanged.
pub const PatchTransformerStage = enum {
    /// `inputs[0]`: RGB bytes `[image_y, image_x, 3]` (`.u8`). Out: one
    /// row of `20 * 20 * 3` normalized values per patch, row-major over the
    /// grid; pixels past the image (the grid pads it to 40-pixel cells)
    /// enter as -1.
    patches,
    /// `inputs`: patch rows `[rows - 1, width]`, the position table
    /// `[32 * 32, width]` (interpolated over the grid), the class row and
    /// its position (`[width]` each). Out: `[rows, width]`, class row first.
    positions,
    /// LayerNorm of `inputs[0]` (`[rows, width]`) with scale `inputs[1]`
    /// and bias `inputs[2]` at `epsilon`.
    norm,
    /// `inputs[0] + inputs[1] * inputs[2]` (the residual, the update and a
    /// per-column layer scale), `[rows, width]`.
    residual,
    /// GELU of `inputs[0]` (`rows * width` values).
    gelu,
    /// 2x2 merge of the patch rows of `inputs[0]` (`[rows, width]`, class
    /// row first, dropped): out `[(rows - 1) / 4, 4 * width]`.
    merge,
};

/// A stage's operands in the order its doc lists them (`inputs[0]` is
/// `input`); a plan copies requests field by field, so they are named.
pub const PatchTransformerStageRequest = struct {
    stage: PatchTransformerStage,
    input: CT,
    second: ?CT = null,
    third: ?CT = null,
    fourth: ?CT = null,
    rows: u32,
    width: u32,
    grid_x: u32 = 0,
    grid_y: u32 = 0,
    image_x: u32 = 0,
    image_y: u32 = 0,
    epsilon: f32 = 0,
};

/// Rotary positions `visionAttention` gives queries and keys before they
/// attend.
pub const VisionAttentionRotary = enum {
    none,
    /// The 2D positions of a `grid_x` by `grid_y` patch grid after
    /// `lead_rows` unrotated rows (one class row), 64-wide heads over a
    /// 1024-wide row: the patch transformer's grid rotary.
    patch_grid,
};

/// Bidirectional attention of a vision encoder: every row of `query`
/// attends every row of `keys` and `values` (`[rows, heads * head_dim]`
/// each, BF16, token-major) with scores scaled by `scale`; BF16
/// `[rows, heads * head_dim]` out. Inputs are left unchanged. A backend
/// declines head widths or rotary kinds it has no kernels for.
pub const VisionAttentionRequest = struct {
    query: CT,
    keys: CT,
    values: CT,
    rows: u32,
    heads: u32,
    head_dim: u32,
    scale: f32,
    rotary: VisionAttentionRotary = .none,
    grid_x: u32 = 0,
    grid_y: u32 = 0,
    lead_rows: u32 = 0,
};

/// Pages one paged-attention step reads and writes: rows
/// `visible_start .. visible_end` live in pages `first_page ..` of the
/// sequence's page table, and the step's own rows end the range.
pub const PagedKvRange = @import("../runtime/kv/hybrid_paged.zig").StagedRange;
pub const PagedKvPlaneFormat = @import("../runtime/kv/hybrid_paged.zig").PlaneFormat;
pub const PagedRelativeQuery = @import("paged_relative_attention.zig").Query;

/// One causal attention step over paged K/V with relative-position logits,
/// per-head sinks and an output gate (`head_dim` 128).
///
/// The step's projected key and value rows first pass a 4-tap causal
/// convolution (static `*_taps` weights, optional per-row `*_dynamic_taps`,
/// the previous three rows in `*_history`) and a per-head RMS norm (keys
/// clipped at `key_clip`), and land in `key_pages`/`value_pages` at
/// positions `attention.start ..` through `page_ids`. Attention then reads
/// rows `range.visible_start ..` back, windowed when `attention.window` is
/// nonzero. `relative` carries `[rows * q_heads, relative_extent]` logits
/// added by distance. The result carries the attended heads and the next
/// three-row histories.
pub const PagedRelativeAttentionRequest = struct {
    /// The lane of a batched decode step whose position, range and page
    /// table these are (`PlanCompute.beginStepLanes`); 0 outside one.
    lane: u2 = 0,
    query: CT,
    relative: ?CT = null,
    sinks: CT,
    gates: CT,
    key: CT,
    value: CT,
    key_taps: CT,
    value_taps: CT,
    key_dynamic_taps: ?CT = null,
    value_dynamic_taps: ?CT = null,
    key_history: ?CT = null,
    value_history: ?CT = null,
    key_pages: CT,
    value_pages: CT,
    page_ids: CT,
    range: PagedKvRange,
    format: PagedKvPlaneFormat = .bf16,
    attention: PagedRelativeQuery,
    conv_output_scale: f32,
    key_clip: f32,
    epsilon: f32,
};

pub const PagedRelativeAttentionResult = struct {
    output: CT,
    next_key_history: CT,
    next_value_history: CT,
};

/// `previous + a + b` over BF16 rows, `previous` optional; BF16 out.
pub const ResidualSum3Request = struct {
    previous: ?CT = null,
    a: CT,
    b: CT,
    values: u32,
};

/// Prepare the page-backed packed projections consumed by the qualified A4B
/// layer-0 device-mapped MoE path. The backend must keep this bounded to the
/// three supplied projection spans and complete the touch before returning.
pub const A4bMappedLayer0PrewarmRequest = struct {
    layer_index: usize,
    w1: CT,
    w3: CT,
    w2: CT,
};

pub const A4bMappedLayer0PrewarmResult = struct {
    logical_bytes: u64,
    page_touches: u64,
};

pub const A4bResidencyMode = backend_contracts.A4bResidencyMode;
pub const A4bLoadStrategy = backend_contracts.A4bLoadStrategy;
pub const A4bPreparedPackMode = backend_contracts.A4bPreparedPackMode;
pub const A4bInferenceRequest = backend_contracts.A4bInferenceRequest;
pub const A4bExpertGeometry = backend_contracts.A4bExpertGeometry;
pub const A4bInferenceConfig = backend_contracts.A4bInferenceConfig;

pub const DecoderRuntimeGreedyRequest = backend_contracts.DecoderRuntimeGreedyRequest;
pub const DecoderRuntimePrepareAbsoluteEmbeddingsRequest = backend_contracts.DecoderRuntimePrepareAbsoluteEmbeddingsRequest;
pub const DecoderRuntimeEmbedAbsolutePositionRequest = backend_contracts.DecoderRuntimeEmbedAbsolutePositionRequest;
pub const DecoderRuntimePrepareLayerNormRequest = backend_contracts.DecoderRuntimePrepareLayerNormRequest;
pub const DecoderRuntimeEnsureLayerNormSlotRequest = backend_contracts.DecoderRuntimeEnsureLayerNormSlotRequest;
pub const DecoderRuntimeApplyLayerNormRequest = backend_contracts.DecoderRuntimeApplyLayerNormRequest;
pub const DecoderRuntimePrepareRmsNormRequest = backend_contracts.DecoderRuntimePrepareRmsNormRequest;
pub const DecoderRuntimeEnsureRmsNormSlotRequest = backend_contracts.DecoderRuntimeEnsureRmsNormSlotRequest;
pub const DecoderRuntimeApplyRmsNormRequest = backend_contracts.DecoderRuntimeApplyRmsNormRequest;
pub const DecoderRuntimeApplyLayerNormLinearArgmaxRequest = backend_contracts.DecoderRuntimeApplyLayerNormLinearArgmaxRequest;
pub const DecoderRuntimeApplyLayerNormLinearRequest = backend_contracts.DecoderRuntimeApplyLayerNormLinearRequest;
pub const DecoderRuntimeApplyRmsNormLinearArgmaxRequest = backend_contracts.DecoderRuntimeApplyRmsNormLinearArgmaxRequest;
pub const DecoderRuntimeApplyRmsNormLinearRequest = backend_contracts.DecoderRuntimeApplyRmsNormLinearRequest;
pub const DecoderRuntimeApplyLayerNormLinearSampleRequest = backend_contracts.DecoderRuntimeApplyLayerNormLinearSampleRequest;
pub const DecoderRuntimeApplyRmsNormLinearSampleRequest = backend_contracts.DecoderRuntimeApplyRmsNormLinearSampleRequest;
pub const DecoderRuntimeSampleResidentLogitsRequest = backend_contracts.DecoderRuntimeSampleResidentLogitsRequest;
pub const DecoderRuntimePrepareLinearRequest = backend_contracts.DecoderRuntimePrepareLinearRequest;
pub const DecoderRuntimeEnsureLinearSlotRequest = backend_contracts.DecoderRuntimeEnsureLinearSlotRequest;

/// `ComputeBackend.qkvIntoCache`: `input` is `[1, in_dim]`; each weight is
/// `[out_dim, in_dim]`, a null bias zero; `keys` and `values` are
/// `[capacity, out_dim]` caches whose row at the call's position it writes.
pub const QkvIntoCacheRequest = struct {
    input: CT,
    q_weight: CT,
    q_bias: ?CT,
    k_weight: CT,
    k_bias: ?CT,
    v_weight: CT,
    v_bias: ?CT,
    keys: CT,
    values: CT,
    /// Rows of `input`, written to the cache rows from the call's position.
    rows: usize = 1,
    in_dim: usize,
    out_dim: usize,
};
pub const DecoderRuntimeApplyLinearRequest = backend_contracts.DecoderRuntimeApplyLinearRequest;
pub const DecoderRuntimeApplyLinearLayerNormRequest = backend_contracts.DecoderRuntimeApplyLinearLayerNormRequest;
pub const DecoderRuntimeApplyFfnLayerNormRequest = backend_contracts.DecoderRuntimeApplyFfnLayerNormRequest;
pub const DecoderRuntimeApplyLinearArgmaxRequest = backend_contracts.DecoderRuntimeApplyLinearArgmaxRequest;
pub const DecoderRuntimeApplyLinearPairRequest = backend_contracts.DecoderRuntimeApplyLinearPairRequest;
pub const DecoderRuntimeApplyLinearQkvRequest = backend_contracts.DecoderRuntimeApplyLinearQkvRequest;
pub const DecoderRuntimeActivationKind = backend_contracts.DecoderRuntimeActivationKind;

/// Gemma 4 audio conformer local attention. Queries attend inside their
/// `chunk`-sized block plus `context_left - 1` past keys; every query/key pair
/// adds a relative position bias row (`rel`, `[context_left, hidden]`), the
/// query is scaled per head dim (`q_dim_scales`, `[head_dim]`) and keys by
/// `k_scale`, logits are tanh-capped and masked keys take `invalid_value`.
/// `valid` is a `[rows]` 0/1 float mask.
/// Fused strided projection extraction, head RMSNorm, split-half RoPE and
/// optional row gather/compact-KV expansion. Indices are request-owned i32.
pub const EmbeddingHeadParams = extern struct {
    source_rows: u32,
    rows: u32,
    source_heads: u32,
    heads: u32,
    dim: u32,
    sequence: u32,
    stride: u32,
    start: u32,
    rotate: u32,
    /// 0: identity rows; 1: source row IDs; 2: identity rows, explicit positions.
    gather: u32,
    weighted: u32,
    eps: f32,
    theta: f32,
    scale: f32,
    cached_rotary: u32 = 0,
    pub fn validate(self: EmbeddingHeadParams) !void {
        if (self.source_rows == 0 or self.rows == 0 or self.source_heads == 0 or self.heads == 0 or self.heads % self.source_heads != 0 or self.dim == 0 or self.dim > 512 or self.dim % 2 != 0 or self.sequence == 0 or self.rotate > 1 or self.gather > 2 or self.weighted > 1 or !std.math.isFinite(self.scale) or !std.math.isFinite(self.theta) or self.theta <= 0 or !std.math.isFinite(self.eps) or self.eps <= 0 or @as(usize, self.start) + @as(usize, self.source_heads) * self.dim > self.stride or (self.gather != 1 and self.rows > self.source_rows)) return error.InvalidTensorShape;
    }
};

/// `ComputeBackend.embeddingCompactAttention`.
pub const EmbeddingAttentionParams = extern struct {
    rows: u32,
    hidden: u32,
    heads: u32,
    kv_heads: u32,
    dim: u32,
    /// Positions repeat every `sequence` rows when no positions are given.
    sequence: u32,
    eps: f32,
    theta: f32,
    score_scale: f32,
};

/// `ComputeBackend.embeddingFeedForwardBlock`.
pub const EmbeddingFeedForwardParams = extern struct {
    rows: u32,
    hidden: u32,
    intermediate: u32,
    eps: f32,
};

/// `ComputeBackend.embeddingPerLayerInput`.
pub const EmbeddingPerLayerParams = extern struct {
    rows: u32,
    hidden: u32,
    width: u32,
    eps: f32,
    /// Applied to the projected embeddings before the norm.
    scale: f32,
};

pub const VisionNormRopeParams = extern struct {
    rows: u32,
    hidden: u32,
    head_dim: u32,
    grid_x: u32,
    grid_y: u32,
    eps: f32,
    theta: f32,
    scale: f32,
    stride: u32 = 0,
    start: u32 = 0,
    rotate: u32 = 1,
    weighted: u32 = 1,
    cached_rotary: u32 = 0,
};
pub const EmbeddingRotarySpec = struct {
    vision: bool = false,
    dim: u32,
    x: u32,
    y: u32 = 0,
    theta: f32,
    pub fn values(self: EmbeddingRotarySpec) !usize {
        if (self.dim == 0 or self.dim > 512 or self.dim % (if (self.vision) @as(u32, 4) else 2) != 0 or self.x == 0 or self.x > 8192 or self.y > 8192 or (self.vision and self.y == 0) or (!self.vision and self.y != 0) or !std.math.isFinite(self.theta) or self.theta <= 0) return error.InvalidTensorShape;
        return try std.math.mul(usize, try std.math.add(usize, self.x, self.y), self.dim / (if (self.vision) @as(u32, 4) else 2) * 2);
    }
};
pub const VisionWorkspaceSpec = struct { rows: usize, hidden: usize, intermediate: usize };
pub const RelativeScoreSoftmax = struct {
    probabilities: CT,
    /// Per head and query row, log of the unnormalized probability mass.
    log_mass: ?CT = null,

    pub fn deinit(self: RelativeScoreSoftmax, cb: *const ComputeBackend) void {
        cb.free(self.probabilities);
        if (self.log_mass) |value| cb.free(value);
    }
};

pub const RelativeAttentionState = struct {
    context: CT,
    log_mass: CT,
};

pub const RelativeScoreRows = struct {
    heads: u32,
    queries: u32,
    keys: u32,
    relative_width: u32,
    rows: u32,

    fn init(queries: usize, keys: usize, heads: usize) ?RelativeScoreRows {
        const q = std.math.cast(u32, queries) orelse return null;
        const k = std.math.cast(u32, keys) orelse return null;
        const h = std.math.cast(u32, heads) orelse return null;
        if (q == 0 or k == 0 or h == 0 or k > std.math.maxInt(u32) - 31) return null;
        const rows = std.math.mul(u32, h, q) catch return null;
        if (rows > std.math.maxInt(u32) / 32) return null;
        const relative_width = std.math.add(u32, k, q - 1) catch return null;
        _ = std.math.mul(u32, rows, relative_width) catch return null;
        return .{ .heads = h, .queries = q, .keys = k, .relative_width = relative_width, .rows = rows };
    }

    pub fn shapeMatches(self: RelativeScoreRows, content: []const i64, relative: []const i64) bool {
        return std.mem.eql(i64, content, &.{ self.heads, self.queries, self.keys }) and
            std.mem.eql(i64, relative, &.{ self.heads, self.queries, self.relative_width });
    }
};

pub const LocalRelativeAttentionArithmetic = @import("kernel_geometry.zig").LocalRelativeAttentionArithmetic;
pub const Gemma4AudioLocalAttentionParams = struct {
    arithmetic: LocalRelativeAttentionArithmetic = .combined_f32,
    publication: @import("kernel_geometry.zig").F32ValuePublication = .f32,
    /// Independent arithmetic multiplies q by this scalar before the per-dim
    /// table. Historical callers retain their precombined table unchanged.
    query_scale: f32 = 1,
    rows: usize,
    hidden: usize,
    heads: usize,
    head_dim: usize,
    chunk: usize,
    context_left: usize,
    context: usize,
    k_scale: f32,
    logit_cap: f32,
    invalid_value: f32,
    /// HF Gemma4 audio masking uses distance < context_left - 1.
    exclude_farthest_key: bool = false,
    /// Segmented entries carry +/- (clip_start + 1); negative is invalid.
    segmented: bool = false,
    packed_qkv: bool = false,
    packed_clamp_flags: u32 = 0,
    packed_bounds: [6]f32 = @splat(0),
};
pub const DecoderRuntimeApplyActivationRequest = backend_contracts.DecoderRuntimeApplyActivationRequest;
pub const DecoderRuntimeApplyGeluBackwardRequest = backend_contracts.DecoderRuntimeApplyGeluBackwardRequest;
pub const DecoderRuntimeFfnGeluBackwardChainRequest = backend_contracts.DecoderRuntimeFfnGeluBackwardChainRequest;
pub const DecoderRuntimeFfnGeluBackwardChainResult = backend_contracts.DecoderRuntimeFfnGeluBackwardChainResult;
pub const DecoderRuntimeFfnGeluBackwardOutputResult = backend_contracts.DecoderRuntimeFfnGeluBackwardOutputResult;
pub const DecoderRuntimeApplyAddRequest = backend_contracts.DecoderRuntimeApplyAddRequest;
pub const DecoderRuntimeApplyAddScaleRequest = backend_contracts.DecoderRuntimeApplyAddScaleRequest;
pub const DecoderRuntimeApplyScaledAddScaleRequest = backend_contracts.DecoderRuntimeApplyScaledAddScaleRequest;
pub const DecoderRuntimeApplyMultiplyAddRequest = backend_contracts.DecoderRuntimeApplyMultiplyAddRequest;
pub const DecoderRuntimeApplyMultiplyAdd2Request = backend_contracts.DecoderRuntimeApplyMultiplyAdd2Request;
pub const RunDenseFfnResidualRequest = backend_contracts.RunDenseFfnResidualRequest;
pub const RunGatedFfnResidualRequest = backend_contracts.RunGatedFfnResidualRequest;
pub const GatedFfnNoBiasRequest = backend_contracts.GatedFfnNoBiasRequest;
pub const PreNormCausalAttentionRequest = backend_contracts.PreNormCausalAttentionRequest;
pub const RunAttentionRequest = backend_contracts.RunAttentionRequest;
pub const DeepSeekV4CompressedAttentionPath = backend_contracts.DeepSeekV4CompressedAttentionPath;
pub const DeepSeekV4CompressedComponentRequest = backend_contracts.DeepSeekV4CompressedComponentRequest;
pub const DeepSeekV4CompressedAttentionRequest = backend_contracts.DeepSeekV4CompressedAttentionRequest;
pub const SeedPagedAttentionSpanRequest = backend_contracts.SeedPagedAttentionSpanRequest;
pub const RunAttentionResidualRequest = backend_contracts.RunAttentionResidualRequest;
pub const RunAttentionOutputResidualRequest = backend_contracts.RunAttentionOutputResidualRequest;
pub const RunDenseDecoderBlockRequest = backend_contracts.RunDenseDecoderBlockRequest;
pub const RunGatedDecoderBlockRequest = backend_contracts.RunGatedDecoderBlockRequest;
pub const PlannedLayerContract = backend_contracts.PlannedLayerContract;
pub const PlannedFrameLayerWindow = backend_contracts.PlannedFrameLayerWindow;
pub const PlannedCommandOp = backend_contracts.PlannedCommandOp;

pub const AttentionMode = backend_contracts.AttentionMode;
pub const AttentionSinkMetadata = backend_contracts.AttentionSinkMetadata;
pub const KvCacheView = backend_contracts.KvCacheView;
pub const KvBatchView = backend_contracts.KvBatchView;
pub const PagedKvLayerCacheRows = backend_contracts.PagedKvLayerCacheRows;
pub const DirectFamilyTimingSnapshot = backend_contracts.DirectFamilyTimingSnapshot;

pub const MetalStageRegimeTiming = struct {
    sampled_frames: u64 = 0,
    whole_frame_gpu_nanos: u64 = 0,
    attention_nanos: u64 = 0,
    ffn_nanos: u64 = 0,
    ple_nanos: u64 = 0,
    tail_nanos: u64 = 0,
    embedding_nanos: u64 = 0,
    other_nanos: u64 = 0,
};

pub const MetalStageTimingSnapshot = struct {
    enabled: u64 = 0,
    supported: u64 = 0,
    complete: u64 = 0,
    barrier_sample_count: u64 = 0,
    allocation_failures: u64 = 0,
    resolve_failures: u64 = 0,
    overflow_failures: u64 = 0,
    dropped_frames: u64 = 0,
    prefill: MetalStageRegimeTiming = .{},
    decode: MetalStageRegimeTiming = .{},

    pub fn failureCount(self: MetalStageTimingSnapshot) u64 {
        const categorized = self.allocation_failures +| self.resolve_failures +| self.overflow_failures;
        return @max(categorized, self.dropped_frames);
    }
};

pub const DecoderRuntimeFrameRegime = enum(u8) {
    none = 0,
    prefill = 1,
    decode = 2,
};

/// Semantic region for operations encoded into a backend-owned decoder frame.
/// Backends may use this for profiling and workload-specific kernel policy; it
/// must not change results or require callers to know backend implementation
/// details.
pub const DecoderRuntimeComputeRegion = enum(u8) {
    attention = 0,
    attention_project = 1,
    ffn_norm = 2,
    ffn = 3,
    ple = 4,
    tail = 5,
    embedding = 6,
    layer = 7,
    other = 8,
};

pub const DecoderRuntimeComputeRegionScope = struct {
    backend: ?*const ComputeBackend = null,
    previous: usize = @backingInt(DecoderRuntimeComputeRegion.other),
    active: bool = false,

    pub fn deinit(self: *DecoderRuntimeComputeRegionScope) void {
        if (!self.active) return;
        self.active = false;
        const backend = self.backend orelse return;
        backend.decoderRuntimePopComputeRegion(self.previous) catch {};
    }
};

/// Candidate bounded expert-arena capacities evaluated by the Metal route
/// shadow. These counters are diagnostic only: the authoritative route and
/// weight path are unchanged.
pub const a4b_projected_slot_capacities = [_]u8{ 8, 12, 16, 24 };

pub const NativeQuantTimingStats = struct {
    calls: u64 = 0,
    pair_calls: u64 = 0,
    grouped_calls: u64 = 0,
    a4b_moe_route_select_attempts: u64 = 0,
    a4b_moe_route_select_successes: u64 = 0,
    a4b_moe_route_select_fallbacks: u64 = 0,
    a4b_cuda_resident_source_bytes: u64 = 0,
    a4b_cuda_resident_source_count: u64 = 0,
    a4b_cuda_route_calls: u64 = 0,
    a4b_cuda_decode_calls: u64 = 0,
    a4b_cuda_prefill_calls: u64 = 0,
    a4b_moe_slot_lookup_attempts: u64 = 0,
    a4b_moe_slot_route_hits: u64 = 0,
    a4b_moe_slot_route_misses: u64 = 0,
    a4b_moe_slot_all_hit_layers: u64 = 0,
    a4b_moe_slot_map_publications: u64 = 0,
    a4b_moe_slot_map_publish_failures: u64 = 0,
    a4b_moe_slot_arena_attempts: u64 = 0,
    a4b_moe_slot_arena_successes: u64 = 0,
    a4b_moe_slot_arena_failures: u64 = 0,
    a4b_moe_selected_page_attempts: u64 = 0,
    a4b_moe_selected_page_successes: u64 = 0,
    a4b_moe_selected_page_failures: u64 = 0,
    a4b_moe_selected_page_logical_bytes: u64 = 0,
    a4b_moe_selected_page_mapped_bytes: u64 = 0,
    a4b_moe_selected_page_allocations: u64 = 0,
    a4b_moe_mapped_layer0_attempts: u64 = 0,
    a4b_moe_mapped_layer0_successes: u64 = 0,
    a4b_moe_mapped_layer0_failures: u64 = 0,
    a4b_moe_resident_mapped_attempts: u64 = 0,
    a4b_moe_resident_mapped_successes: u64 = 0,
    a4b_moe_resident_mapped_failures: u64 = 0,
    a4b_moe_resident_fused_gate_up_attempts: u64 = 0,
    a4b_moe_resident_fused_gate_up_successes: u64 = 0,
    a4b_moe_resident_fused_gate_up_failures: u64 = 0,
    a4b_moe_resident_split_gate_up_attempts: u64 = 0,
    a4b_moe_resident_split_gate_up_successes: u64 = 0,
    a4b_moe_resident_split_gate_up_failures: u64 = 0,
    a4b_moe_mapped_layer0_selected_prefetch_attempts: u64 = 0,
    a4b_moe_mapped_layer0_selected_prefetch_successes: u64 = 0,
    a4b_moe_mapped_layer0_selected_prefetch_failures: u64 = 0,
    a4b_moe_mapped_layer0_selected_prefetch_logical_bytes: u64 = 0,
    a4b_moe_mapped_layer0_prewarm_attempts: u64 = 0,
    a4b_moe_mapped_layer0_prewarm_successes: u64 = 0,
    a4b_moe_mapped_layer0_prewarm_failures: u64 = 0,
    a4b_moe_mapped_layer0_prewarm_logical_bytes: u64 = 0,
    a4b_moe_mapped_layer0_prewarm_page_touches: u64 = 0,
    a4b_moe_mapped_layer0_prewarm_nanos: u64 = 0,
    a4b_moe_checkpoint_attempts: u64 = 0,
    a4b_moe_checkpoint_all_hit_tokens: u64 = 0,
    a4b_moe_checkpoint_miss_tokens: u64 = 0,
    a4b_moe_checkpoint_replays: u64 = 0,
    a4b_moe_slot_upload_batches: u64 = 0,
    a4b_moe_slot_uploads: u64 = 0,
    a4b_moe_slot_upload_bytes: u64 = 0,
    a4b_moe_projected_enabled: u64 = 0,
    a4b_moe_projected_layer_attempts: [a4b_projected_slot_capacities.len]u64 =
        @as([a4b_projected_slot_capacities.len]u64, @splat(0)),
    a4b_moe_projected_route_hits: [a4b_projected_slot_capacities.len]u64 =
        @as([a4b_projected_slot_capacities.len]u64, @splat(0)),
    a4b_moe_projected_route_misses: [a4b_projected_slot_capacities.len]u64 =
        @as([a4b_projected_slot_capacities.len]u64, @splat(0)),
    a4b_moe_projected_all_hit_layers: [a4b_projected_slot_capacities.len]u64 =
        @as([a4b_projected_slot_capacities.len]u64, @splat(0)),
    a4b_moe_projected_token_attempts: [a4b_projected_slot_capacities.len]u64 =
        @as([a4b_projected_slot_capacities.len]u64, @splat(0)),
    a4b_moe_projected_all_hit_tokens: [a4b_projected_slot_capacities.len]u64 =
        @as([a4b_projected_slot_capacities.len]u64, @splat(0)),
    a4b_packed_q4_0_linear_attempts: u64 = 0,
    a4b_packed_q4_0_linear_successes: u64 = 0,
    a4b_packed_q4_0_linear_fallbacks: u64 = 0,
    a4b_packed_q4_0_pair_attempts: u64 = 0,
    a4b_packed_q4_0_pair_successes: u64 = 0,
    a4b_packed_q4_0_pair_fallbacks: u64 = 0,
    a4b_moe_scatter_attempts: u64 = 0,
    a4b_moe_scatter_successes: u64 = 0,
    a4b_moe_scatter_fallbacks: u64 = 0,
    grouped_q5_k_calls: u64 = 0,
    grouped_q6_k_calls: u64 = 0,
    grouped_q5_k_expand_calls: u64 = 0,
    grouped_q5_k_down_calls: u64 = 0,
    grouped_q6_k_expand_calls: u64 = 0,
    grouped_q6_k_down_calls: u64 = 0,
    prepare_calls: u64 = 0,
    prepare_cache_hits: u64 = 0,
    decoder_runtime_prepare_calls: u64 = 0,
    decoder_runtime_embed_calls: u64 = 0,
    decoder_runtime_prepare_layer_norm_calls: u64 = 0,
    decoder_runtime_apply_layer_norm_calls: u64 = 0,
    decoder_runtime_prepare_linear_calls: u64 = 0,
    decoder_runtime_prepare_linear_first_provider_ptr: usize = 0,
    decoder_runtime_prepare_linear_runtime_not_ready: u64 = 0,
    decoder_runtime_prepare_linear_bias_shape_failures: u64 = 0,
    decoder_runtime_prepare_linear_packed_expert_failures: u64 = 0,
    decoder_runtime_prepare_linear_weight_dtype_failures: u64 = 0,
    decoder_runtime_prepare_linear_weight_ndim_failures: u64 = 0,
    decoder_runtime_prepare_linear_weight_shape_failures: u64 = 0,
    decoder_runtime_apply_linear_calls: u64 = 0,
    decoder_runtime_apply_linear_first_provider_ptr: usize = 0,
    decoder_runtime_apply_linear_not_prepared: u64 = 0,
    decoder_runtime_apply_linear_first_not_prepared_slot: usize = std.math.maxInt(usize),
    decoder_runtime_apply_linear_dim_mismatch: u64 = 0,
    decoder_runtime_apply_linear_input_shape_failures: u64 = 0,
    decoder_runtime_apply_linear_quantized_storage_nulls: u64 = 0,
    decoder_runtime_apply_linear_quantized_weight_nulls: u64 = 0,
    decoder_runtime_apply_linear_dense_cache_nulls: u64 = 0,
    decoder_runtime_frame_begins: u64 = 0,
    decoder_runtime_frame_submits: u64 = 0,
    decoder_runtime_frame_wait_nanos: u128 = 0,
    decoder_runtime_frame_gpu_nanos: u128 = 0,
    metal_stage_timing: MetalStageTimingSnapshot = .{},
    metal_dense_causal_hd128_dispatches: u64 = 0,
    metal_dense_causal_prefill_sg8_dispatches: u64 = 0,
    metal_tensor_device_owned_buffers_created: u64 = 0,
    metal_tensor_device_owned_buffers_released: u64 = 0,
    metal_tensor_device_owned_live_bytes: u64 = 0,
    metal_tensor_device_owned_peak_live_bytes: u64 = 0,
    metal_tensor_device_owned_peak_lt_256kb_bytes: u64 = 0,
    metal_tensor_device_owned_peak_256kb_1mb_bytes: u64 = 0,
    metal_tensor_device_owned_peak_1mb_4mb_bytes: u64 = 0,
    metal_tensor_device_owned_peak_4mb_16mb_bytes: u64 = 0,
    metal_tensor_device_owned_peak_ge_16mb_bytes: u64 = 0,
    metal_tensor_host_mirror_allocations: u64 = 0,
    metal_tensor_host_mirror_frees: u64 = 0,
    metal_tensor_host_mirror_live_bytes: u64 = 0,
    metal_tensor_host_mirror_peak_live_bytes: u64 = 0,
    metal_tensor_host_mirror_download_bytes: u64 = 0,
    metal_tensor_to_host_calls: u64 = 0,
    metal_tensor_to_host_device_calls: u64 = 0,
    metal_runtime_buffer_count: u64 = 0,
    metal_runtime_total_bytes: u64 = 0,
    metal_runtime_private_bytes: u64 = 0,
    metal_runtime_deberta_relative_cache_bytes: u64 = 0,
    metal_runtime_shared_bytes: u64 = 0,
    metal_runtime_managed_bytes: u64 = 0,
    metal_runtime_embedding_logical_bytes: u64 = 0,
    metal_runtime_embedding_bytes: u64 = 0,
    metal_runtime_norm_bytes: u64 = 0,
    metal_runtime_dense_linear_bytes: u64 = 0,
    metal_runtime_dense_linear_buffer_count: u64 = 0,
    metal_runtime_dense_linear_largest_slot: u64 = 0,
    metal_runtime_dense_linear_largest_bytes: u64 = 0,
    metal_runtime_dense_linear_largest_in_dim: u64 = 0,
    metal_runtime_dense_linear_largest_out_dim: u64 = 0,
    metal_runtime_dense_linear_weight_bytes: u64 = 0,
    metal_runtime_dense_linear_f32_weight_bytes: u64 = 0,
    metal_runtime_dense_linear_bf16_weight_bytes: u64 = 0,
    metal_runtime_dense_linear_f16_weight_bytes: u64 = 0,
    metal_runtime_dense_linear_f32_slots: u64 = 0,
    metal_runtime_dense_linear_bf16_slots: u64 = 0,
    metal_runtime_dense_linear_f16_slots: u64 = 0,
    metal_runtime_dense_qkv_packed_bytes: u64 = 0,
    metal_runtime_quant_linear_bytes: u64 = 0,
    metal_runtime_mapped_moe_split_gate_up_dispatches: u64 = 0,
    metal_runtime_mapped_moe_fused_gate_up_dispatches: u64 = 0,
    metal_runtime_mapped_moe_down_dispatches: u64 = 0,
    metal_runtime_mapped_moe_reduce_dispatches: u64 = 0,
    metal_runtime_mapped_moe_broadcast_dispatches: u64 = 0,
    metal_runtime_mapped_model_prepare_attempts: u64 = 0,
    metal_runtime_mapped_model_prepare_successes: u64 = 0,
    metal_runtime_mapped_model_prepare_failures: u64 = 0,
    metal_runtime_mapped_model_logical_bytes: u64 = 0,
    metal_runtime_mapped_model_allocated_bytes: u64 = 0,
    metal_runtime_mapped_moe_residency_allocation_count: u64 = 0,
    metal_runtime_mapped_moe_residency_allocated_bytes: u64 = 0,
    metal_runtime_mapped_moe_residency_commit_count: u64 = 0,
    metal_runtime_mapped_moe_residency_request_count: u64 = 0,
    metal_runtime_scratch_bytes: u64 = 0,
    metal_runtime_scratch_pool_bytes: u64 = 0,
    metal_runtime_scratch_pool_slots: u64 = 0,
    metal_runtime_scratch_pool_in_use_slots: u64 = 0,
    metal_runtime_scratch_pool_pending_slots: u64 = 0,
    metal_runtime_reuse_pool_bytes: u64 = 0,
    metal_runtime_reuse_pool_slots: u64 = 0,
    metal_runtime_reuse_pool_peak_slots: u64 = 0,
    metal_runtime_reuse_alloc_count: u64 = 0,
    metal_runtime_reuse_hit_count: u64 = 0,
    metal_runtime_attention_span_bytes: u64 = 0,
    metal_runtime_hidden_state_bytes: u64 = 0,
    metal_runtime_frame_retained_bytes: u64 = 0,
    metal_runtime_graph_plan_bytes: u64 = 0,
    metal_runtime_graph_plan_slots: u64 = 0,
    metal_runtime_graph_plan_active: u64 = 0,
    metal_runtime_graph_plan_count: u64 = 0,
    metal_runtime_graph_plan_allocations: u64 = 0,
    metal_runtime_graph_plan_reuses: u64 = 0,
    metal_runtime_deberta_encoder_frame_plan_attempts: u64 = 0,
    metal_runtime_deberta_encoder_frame_plan_successes: u64 = 0,
    metal_runtime_deberta_encoder_frame_plan_reuses: u64 = 0,
    metal_runtime_deberta_encoder_frame_plan_failures: u64 = 0,
    metal_runtime_deberta_embeddings_attempts: u64 = 0,
    metal_runtime_deberta_embeddings_successes: u64 = 0,
    metal_runtime_deberta_embeddings_fallbacks: u64 = 0,
    metal_runtime_deberta_encoder_layer_attempts: u64 = 0,
    metal_runtime_deberta_encoder_layer_successes: u64 = 0,
    metal_runtime_deberta_encoder_layer_fallbacks: u64 = 0,
    metal_runtime_nomic_bert_encoder_layer_attempts: u64 = 0,
    metal_runtime_nomic_bert_encoder_layer_successes: u64 = 0,
    metal_runtime_nomic_bert_encoder_layer_fallbacks: u64 = 0,
    metal_runtime_nomic_bert_encoder_layer_nanos: u128 = 0,
    metal_runtime_nomic_bert_borrowed_f32_weight_hits: u64 = 0,
    metal_runtime_nomic_bert_pool_normalize_attempts: u64 = 0,
    metal_runtime_nomic_bert_pool_normalize_successes: u64 = 0,
    metal_runtime_nomic_bert_pool_normalize_failures: u64 = 0,
    metal_runtime_nomic_bert_qkv_rope_calls: u64 = 0,
    metal_runtime_nomic_bert_rope_pair_calls: u64 = 0,
    metal_runtime_nomic_bert_rope_pair_fallbacks: u64 = 0,
    metal_runtime_nomic_bert_sdpa_q8_calls: u64 = 0,
    metal_runtime_nomic_bert_attention_calls: u64 = 0,
    metal_runtime_nomic_bert_attention_post_calls: u64 = 0,
    metal_runtime_nomic_bert_ffn_pair_calls: u64 = 0,
    metal_runtime_nomic_bert_ffn_activation_calls: u64 = 0,
    metal_runtime_nomic_bert_ffn_output_norm_calls: u64 = 0,
    metal_runtime_nomic_bert_ffn_fused_calls: u64 = 0,
    metal_runtime_nomic_bert_ffn_fused_failures: u64 = 0,
    metal_runtime_deberta_relative_qk_pair_calls: u64 = 0,
    metal_runtime_deberta_relative_qk_pair_fallbacks: u64 = 0,
    metal_runtime_dense_qkv_packed_calls: u64 = 0,
    metal_runtime_dense_qkv_packed_fallbacks: u64 = 0,
    metal_runtime_dense_pair_packed_calls: u64 = 0,
    metal_runtime_dense_pair_packed_fallbacks: u64 = 0,
    metal_runtime_mps_dense_linear_standalone_calls: u64 = 0,
    metal_runtime_mps_dense_linear_active_frame_calls: u64 = 0,
    metal_runtime_mps_dense_linear_standalone_wait_nanos: u64 = 0,
    metal_runtime_mps_dense_linear_standalone_gpu_nanos: u64 = 0,
    metal_runtime_last_frame_mps_dense_linear_count: u64 = 0,
    metal_runtime_deberta_ffn_fused_calls: u64 = 0,
    metal_runtime_deberta_ffn_fused_mps_matmuls: u64 = 0,
    metal_runtime_deberta_ffn_fused_fallbacks: u64 = 0,
    metal_runtime_deberta_attention_flash_calls: u64 = 0,
    metal_runtime_deberta_attention_legacy_calls: u64 = 0,
    metal_runtime_deberta_attention_gemm_calls: u64 = 0,
    metal_runtime_deberta_attention_gemm_fallbacks: u64 = 0,
    metal_runtime_paged_attention_1x_calls: u64 = 0,
    metal_runtime_decode_gqa_split_calls: u64 = 0,
    metal_runtime_decode_gqa_split_min_kv_tokens: u64 = 0,
    metal_runtime_decode_gqa_split_below_min_kv_calls: u64 = 0,
    metal_runtime_decode_gqa_split_fallback_calls: u64 = 0,
    metal_runtime_generated_attention_decode_1x_calls: u64 = 0,
    metal_runtime_shared_decode_attention_calls: u64 = 0,
    metal_runtime_generated_attention_flash_prefill_calls: u64 = 0,
    metal_runtime_generated_attention_flash_prefill_hd512_calls: u64 = 0,
    metal_runtime_attention_prefill_direct_kv_calls: u64 = 0,
    metal_runtime_attention_prefill_paged_kv_calls: u64 = 0,
    metal_runtime_prepared_frame_fast_path_calls: u64 = 0,
    metal_runtime_prepared_frame_fallback_calls: u64 = 0,
    metal_runtime_full_vocab_nucleus_sample_calls: u64 = 0,
    metal_runtime_compute_encoder_count: u64 = 0,
    metal_runtime_blit_encoder_count: u64 = 0,
    metal_runtime_last_frame_compute_encoder_count: u64 = 0,
    metal_runtime_last_frame_blit_encoder_count: u64 = 0,
    metal_runtime_last_frame_planned_compute_scope_count: u64 = 0,
    metal_runtime_last_frame_planned_barrier_count: u64 = 0,
    metal_runtime_last_frame_compute_quant_linear_count: u64 = 0,
    metal_runtime_last_frame_compute_quant_qkv_count: u64 = 0,
    metal_runtime_last_frame_compute_quant_pair_act_count: u64 = 0,
    metal_runtime_last_frame_compute_attention_count: u64 = 0,
    metal_runtime_last_frame_compute_rms_norm_count: u64 = 0,
    metal_runtime_last_frame_compute_head_rope_count: u64 = 0,
    metal_runtime_last_frame_compute_ffn_count: u64 = 0,
    metal_runtime_last_frame_compute_ple_count: u64 = 0,
    metal_runtime_last_frame_compute_tail_count: u64 = 0,
    metal_runtime_last_frame_compute_embedding_count: u64 = 0,
    metal_runtime_last_frame_compute_dense_linear_count: u64 = 0,
    metal_runtime_last_frame_compute_layer_count: u64 = 0,
    metal_runtime_last_frame_compute_other_count: u64 = 0,
    metal_runtime_last_frame_compute_region_attention_count: u64 = 0,
    metal_runtime_last_frame_compute_region_attention_project_count: u64 = 0,
    metal_runtime_last_frame_compute_region_ffn_norm_count: u64 = 0,
    metal_runtime_last_frame_compute_region_ffn_count: u64 = 0,
    metal_runtime_last_frame_compute_region_ple_count: u64 = 0,
    metal_runtime_last_frame_compute_region_tail_count: u64 = 0,
    metal_runtime_last_frame_compute_region_embedding_count: u64 = 0,
    metal_runtime_last_frame_compute_region_layer_count: u64 = 0,
    metal_runtime_last_frame_compute_region_other_count: u64 = 0,
    metal_runtime_last_frame_planned_command_op_count: u64 = 0,
    metal_runtime_last_frame_planned_command_op_kind_counts: [32]u64 = @as([32]u64, @splat(0)),
    metal_runtime_last_frame_planned_command_operator_counts: [16]u64 = @as([16]u64, @splat(0)),
    metal_runtime_last_frame_planned_command_quant_dispatch_counts: [4]u64 = @as([4]u64, @splat(0)),
    metal_runtime_last_frame_blit_buffer_upload_count: u64 = 0,
    metal_runtime_last_frame_blit_buffer_copy_count: u64 = 0,
    metal_runtime_last_frame_blit_buffer_slice_count: u64 = 0,
    metal_runtime_last_frame_blit_attention_span_count: u64 = 0,
    metal_runtime_last_frame_blit_ffn_copy_count: u64 = 0,
    metal_runtime_last_frame_blit_embedding_count: u64 = 0,
    metal_runtime_last_frame_blit_other_count: u64 = 0,
    metal_runtime_q8_0_linear_dispatch_scalar: u64 = 0,
    metal_runtime_q8_0_linear_dispatch_mmv: u64 = 0,
    metal_runtime_q8_0_linear_dispatch_small_batch: u64 = 0,
    metal_runtime_q8_0_linear_dispatch_mm: u64 = 0,
    metal_runtime_q8_0_linear_rows_1: u64 = 0,
    metal_runtime_q8_0_linear_rows_2_8: u64 = 0,
    metal_runtime_q8_0_linear_rows_9_64: u64 = 0,
    metal_runtime_q8_0_linear_rows_65_plus: u64 = 0,
    metal_runtime_q8_0_pair_activation_mm_f16_output: u64 = 0,
    metal_runtime_q8_0_linear_mm_f16_input: u64 = 0,
    metal_runtime_q8_0_pair_activation_rms_scale_mmv_f16_output: u64 = 0,
    metal_runtime_q8_0_linear_mmv_f16_input: u64 = 0,
    metal_runtime_q8_0_linear_family_dispatch_counts: [12][4]u64 = @as([12][4]u64, @splat(@as([4]u64, @splat(0)))),
    metal_runtime_q4_0_linear_reduce: u64 = 0,
    metal_runtime_q4_0_linear_reduce_rows_1: u64 = 0,
    metal_runtime_q4_0_linear_reduce_rows_2_8: u64 = 0,
    metal_runtime_q4_0_linear_reduce_rows_9_64: u64 = 0,
    metal_runtime_q4_0_linear_reduce_rows_65_plus: u64 = 0,
    metal_runtime_q4_0_linear_reduce_f16_input: u64 = 0,
    metal_runtime_q4_0_linear_reduce_f16_output: u64 = 0,
    metal_runtime_q4_0_linear_reduce_f16_input_f16_output: u64 = 0,
    metal_runtime_q4_0_linear_reduce_sumsq: u64 = 0,
    metal_runtime_q4_0_mmv_nr4_nsg2_dispatches: u64 = 0,
    metal_runtime_q4_0_mmv_nr8_nsg2_dispatches: u64 = 0,
    metal_runtime_q4_0_mmv_nr4_nsg4_dispatches: u64 = 0,
    metal_runtime_q4_0_mmv_nr8_nsg4_dispatches: u64 = 0,
    metal_runtime_q4_0_mmv_variant_fallbacks: u64 = 0,
    metal_runtime_q4_0_pair_activation_mmv_nr4_nsg2_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mmv_nr8_nsg2_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mmv_nr4_nsg4_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mmv_nr8_nsg4_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mmv_variant_fallbacks: u64 = 0,
    metal_runtime_q4_0_mm_sg_aligned_dispatches: u64 = 0,
    metal_runtime_q4_0_mm_sg_aligned_tail_dispatches: u64 = 0,
    metal_runtime_q4_0_mm_sg_unrolled_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mm_m32_n64_aligned_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mm_m32_n64_tail_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mm_m32_n32_aligned_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mm_m32_n32_tail_dispatches: u64 = 0,
    metal_runtime_q4_0_pair_activation_mm_variant_fallbacks: u64 = 0,
    metal_runtime_q4_0_pair: u64 = 0,
    metal_runtime_q4_0_pair_reduce: u64 = 0,
    metal_runtime_q4_0_pair_activation_reduce: u64 = 0,
    metal_runtime_q4_0_pair_activation_reduce_f16_output: u64 = 0,
    metal_runtime_q4_0_pair_activation_rms_scale_reduce_f16_output: u64 = 0,
    metal_runtime_q4_0_activation_rhs_reduce: u64 = 0,
    metal_runtime_q4_0_activation_rhs_reduce_f16_output: u64 = 0,
    metal_runtime_q4_0_ple_activation_rhs_reduce_f16_output: u64 = 0,
    metal_runtime_q4_0_ple_linear_reduce_f16_input: u64 = 0,
    metal_runtime_q4_0_linear_reduce_encode_nanos: u64 = 0,
    metal_runtime_q4_0_pair_reduce_encode_nanos: u64 = 0,
    metal_runtime_q4_0_pair_activation_reduce_encode_nanos: u64 = 0,
    metal_runtime_q4_0_activation_rhs_reduce_encode_nanos: u64 = 0,
    metal_runtime_q4_k_linear_reduce: u64 = 0,
    metal_runtime_q4_k_linear_reduce_rows_1: u64 = 0,
    metal_runtime_q4_k_linear_reduce_rows_2_8: u64 = 0,
    metal_runtime_q4_k_linear_reduce_rows_9_64: u64 = 0,
    metal_runtime_q4_k_linear_reduce_rows_65_plus: u64 = 0,
    metal_runtime_q4_k_pair_reduce: u64 = 0,
    metal_runtime_q4_k_pair_activation_reduce: u64 = 0,
    metal_runtime_q4_k_pair_activation_reduce_f16_output: u64 = 0,
    metal_runtime_q4_k_activation_rhs_reduce: u64 = 0,
    metal_runtime_q6_k_linear_reduce: u64 = 0,
    metal_runtime_q6_k_linear_reduce_rows_1: u64 = 0,
    metal_runtime_q6_k_linear_reduce_rows_2_8: u64 = 0,
    metal_runtime_q6_k_linear_reduce_rows_9_64: u64 = 0,
    metal_runtime_q6_k_linear_reduce_rows_65_plus: u64 = 0,
    metal_runtime_q6_k_linear_reduce_f16_input: u64 = 0,
    metal_runtime_q6_k_high_row_mm_matrix_dispatches: u64 = 0,
    metal_runtime_lm_head_q4_q6_refine_dispatches: u64 = 0,
    metal_runtime_lm_head_q4_resident_sampling_rejections: u64 = 0,
    /// Generated small-batch quant kernel dispatch counters indexed by
    /// [quant_matmul.GeneratedQuantFormatIndex][quant_matmul.GeneratedQuantEpilogueIndex].
    metal_runtime_antfly_generated_dispatch_counts: quant_matmul.GeneratedQuantDispatchCounts = quant_matmul.generated_quant_dispatch_counts_zero,
    /// Exact workload-qualified runtime JIT dispatches. These counters prove
    /// that a profile-installed pipeline was selected, not merely compiled.
    metal_runtime_jit_exact_q4_0_hits: u64 = 0,
    metal_runtime_jit_exact_q4_k_hits: u64 = 0,
    metal_runtime_rms_norm_add_sumsq: u64 = 0,
    metal_provider_quantized_slots: u64 = 0,
    metal_provider_quantized_raw_bytes: u64 = 0,
    metal_provider_quantized_raw_owned_bytes: u64 = 0,
    metal_provider_quantized_prepared_bytes: u64 = 0,
    metal_provider_quantized_runtime_prepared_slots: u64 = 0,
    metal_provider_quantized_runtime_prepared_bytes: u64 = 0,
    metal_provider_quantized_runtime_private_slots: u64 = 0,
    metal_provider_quantized_runtime_private_bytes: u64 = 0,
    metal_provider_quantized_runtime_mapped_slots: u64 = 0,
    metal_provider_quantized_runtime_mapped_bytes: u64 = 0,
    metal_provider_quantized_runtime_mapped_attempts: u64 = 0,
    metal_provider_quantized_runtime_mapped_fallbacks: u64 = 0,
    metal_provider_quantized_runtime_mapped_failures: u64 = 0,
    metal_provider_quantized_runtime_private_nanos: u128 = 0,
    metal_provider_quantized_runtime_mapped_nanos: u128 = 0,
    metal_provider_dense_slot_host_bytes: u64 = 0,
    metal_provider_norm_slot_host_bytes: u64 = 0,
    metal_provider_gathered_span_entries: u64 = 0,
    metal_provider_gathered_span_device_bytes: u64 = 0,
    metal_provider_gathered_span_encoded_host_bytes: u64 = 0,
    decoder_runtime_apply_linear_pair_not_prepared: u64 = 0,
    decoder_runtime_apply_linear_pair_first_not_prepared_slot_a: usize = std.math.maxInt(usize),
    decoder_runtime_apply_linear_pair_first_not_prepared_slot_b: usize = std.math.maxInt(usize),
    decoder_runtime_apply_linear_pair_dim_mismatch: u64 = 0,
    decoder_runtime_apply_linear_pair_input_shape_failures: u64 = 0,
    decoder_runtime_apply_linear_pair_dense_direct_successes: u64 = 0,
    decoder_runtime_apply_linear_pair_dense_direct_failures: u64 = 0,
    decoder_runtime_apply_linear_pair_dense_delegate_failures: u64 = 0,
    decoder_runtime_apply_activation_calls: u64 = 0,
    decoder_runtime_apply_add_calls: u64 = 0,
    decoder_runtime_attention_span_calls: u64 = 0,
    decoder_runtime_prepare_embed_nanos: u128 = 0,
    decoder_runtime_prepare_layer_norm_nanos: u128 = 0,
    decoder_runtime_prepare_linear_nanos: u128 = 0,
    slice_calls: u64 = 0,
    prepared_view_cache_hits: u64 = 0,
    prepared_view_cache_misses: u64 = 0,
    prepared_view_owned_materializations: u64 = 0,
    decoder_runtime_pair_direct_successes: u64 = 0,
    decoder_runtime_pair_direct_failures: u64 = 0,
    decoder_runtime_pair_backend_fallbacks: u64 = 0,
    decoder_runtime_pair_non_i2s: u64 = 0,
    grouped_weight_setup_nanos: u128 = 0,
    grouped_ids_setup_nanos: u128 = 0,
    grouped_apply_nanos: u128 = 0,
    compressed_block_dense_calls: u64 = 0,
    compressed_block_gated_calls: u64 = 0,
    f32_kv_gated_block_calls: u64 = 0,
    f32_kv_gated_block_successes: u64 = 0,
    f32_kv_gated_block_nulls: u64 = 0,
    f32_kv_quant_direct_block_successes: u64 = 0,
    f32_kv_quant_direct_block_failures: u64 = 0,
    compressed_block_active_frame_f32_reroutes: u64 = 0,
    compressed_block_active_frame_bootstrap_misses: u64 = 0,
    compressed_block_project_nanos: u128 = 0,
    compressed_block_span_prep_nanos: u128 = 0,
    compressed_block_encode_nanos: u128 = 0,
    compressed_block_apply_nanos: u128 = 0,
    compressed_block_replace_span_nanos: u128 = 0,
    compressed_block_attention_span_nanos: u128 = 0,
    compressed_block_attention_prefix_nanos: u128 = 0,
    compressed_block_gated_ffn_residual_nanos: u128 = 0,
    compressed_block_command_wait_nanos: u128 = 0,
    compressed_block_gpu_nanos: u128 = 0,
    active_decode_attention_f32_kernels: u64 = 0,
    active_decode_quant_linear_kernels: u64 = 0,
    active_decode_quant_attention_linear_kernels: u64 = 0,
    active_decode_quant_ffn_down_linear_kernels: u64 = 0,
    active_decode_quant_ple_linear_kernels: u64 = 0,
    active_decode_quant_gate_up_pair_kernels: u64 = 0,
    active_decode_rms_norm_kernels: u64 = 0,
    active_decode_rms_norm_add_kernels: u64 = 0,
    active_decode_layer_norm_kernels: u64 = 0,
    active_decode_add_kernels: u64 = 0,
    active_decode_head_norm_rope_fused_kernels: u64 = 0,
    active_decode_blit_copies: u64 = 0,
    active_decode_layers: u64 = 0,
    active_decode_layer_input_direct_attempts: u64 = 0,
    active_decode_layer_input_direct_hits: u64 = 0,
    active_decode_attn_norm_ops: u64 = 0,
    active_decode_q_linear_ops: u64 = 0,
    active_decode_qkv_ops: u64 = 0,
    active_decode_head_norm_ops: u64 = 0,
    active_decode_rope_ops: u64 = 0,
    active_decode_head_norm_rope_fused_ops: u64 = 0,
    active_decode_ple_ops: u64 = 0,
    active_decode_final_fused_argmax_ops: u64 = 0,
    active_decode_final_split_argmax_ops: u64 = 0,
    active_decode_frame_attempts: u64 = 0,
    active_decode_frame_successes: u64 = 0,
    active_decode_frame_disabled: u64 = 0,
    active_decode_frame_scratch_failures: u64 = 0,
    active_decode_frame_fallbacks: u64 = 0,
    active_decode_frame_batch_fallbacks: u64 = 0,
    active_decode_frame_initial_tensor_fallbacks: u64 = 0,
    active_decode_frame_layer_fallbacks: u64 = 0,
    active_decode_frame_tail_fallbacks: u64 = 0,
    prefill_frame_plan_attempts: u64 = 0,
    prefill_frame_plan_successes: u64 = 0,
    prefill_frame_plan_failures: u64 = 0,
    prefill_frame_execute_attempts: u64 = 0,
    prefill_frame_execute_successes: u64 = 0,
    prefill_frame_execute_failures: u64 = 0,
    prefill_frame_execute_missing_ple: u64 = 0,
    prefill_frame_contract_ops: u64 = 0,
    prefill_frame_contract_scopes: u64 = 0,
    prefill_frame_contract_barriers: u64 = 0,
    prefill_frame_contract_windows: u64 = 0,
    prefill_frame_contract_full_frames: u64 = 0,
    prefill_frame_executor_layer_contracts: u64 = 0,
    prefill_frame_executor_tail_contracts: u64 = 0,
    prefill_frame_executor_local_plan_bypasses: u64 = 0,
    prefill_frame_executor_layer_runtime_calls: u64 = 0,
    prefill_frame_executor_layer_runtime_successes: u64 = 0,
    prefill_frame_executor_layer_runtime_failures: u64 = 0,
    prefill_frame_executor_layer_staged_paths: u64 = 0,
    prefill_frame_executor_layer_runtime_nanos: u128 = 0,
    prefill_frame_executor_layer_setup_nanos: u128 = 0,
    prefill_frame_executor_layer_block_nanos: u128 = 0,
    prefill_frame_executor_layer_staged_nanos: u128 = 0,
    prefill_frame_executor_scope_links: u64 = 0,
    prefill_frame_tail_contract_hits: u64 = 0,
    prefill_frame_tail_contract_misses: u64 = 0,
    prefill_frame_execute_no_runtime: u64 = 0,
    prefill_frame_execute_no_active_frame: u64 = 0,
    prefill_frame_execute_invalid_contract: u64 = 0,
    prefill_frame_execute_invalid_shape: u64 = 0,
    prefill_frame_execute_missing_plan: u64 = 0,
    prefill_frame_execute_plan_mismatch: u64 = 0,
    prefill_frame_execute_output_hidden_set: u64 = 0,
    compressed_block_quantized_attention_calls: u64 = 0,
    compressed_block_quantized_attention_nanos: u128 = 0,
    compressed_block_quantized_ffn_nanos: u128 = 0,
    quantized_gated_pair_nanos: u128 = 0,
    quantized_gated_activation_multiply_nanos: u128 = 0,
    quantized_gated_post_gate_norm_nanos: u128 = 0,
    quantized_gated_down_nanos: u128 = 0,
    quantized_gated_add_nanos: u128 = 0,
    compressed_block_gated_quantized_branch_calls: u64 = 0,
    compressed_block_gated_quantized_attention_nulls: u64 = 0,
    compressed_block_gated_quantized_attention_prefill_nulls: u64 = 0,
    compressed_block_gated_quantized_attention_decode_nulls: u64 = 0,
    compressed_block_gated_quantized_norm_nulls: u64 = 0,
    compressed_block_gated_direct_successes: u64 = 0,
    compressed_block_gated_direct_runtime_failures: u64 = 0,
    compressed_block_gated_direct_fail_replace_span: u64 = 0,
    compressed_block_gated_direct_fail_attention_span: u64 = 0,
    compressed_block_gated_direct_fail_attention_prefix: u64 = 0,
    compressed_block_gated_direct_fail_gated_ffn: u64 = 0,
    compressed_block_gated_direct_first_failure_code: i64 = 0,
    compressed_attention_residual_multi_row_calls: u64 = 0,
    compressed_attention_residual_multi_row_successes: u64 = 0,
    gathered_span_cold_miss_nulls: u64 = 0,
    gathered_span_seed_calls: u64 = 0,
    gathered_span_seed_successes: u64 = 0,
    gathered_span_decode_cache_hits: u64 = 0,
    gathered_span_decode_cache_misses: u64 = 0,
    gathered_span_same_span_hits: u64 = 0,
    gathered_span_append_hits: u64 = 0,
    gathered_span_offset_regressions: u64 = 0,
    gathered_span_prefix_token_mismatches: u64 = 0,
    gathered_span_prefix_mismatch_resets: u64 = 0,
    gathered_span_reset_rebuilds: u64 = 0,
    gathered_span_first_prefill_source_ptr: usize = 0,
    gathered_span_first_decode_source_ptr: usize = 0,
    quantized_gated_ffn_direct_successes: u64 = 0,
    quantized_gated_ffn_direct_fallbacks: u64 = 0,
    quantized_gated_ffn_backend_fallbacks: u64 = 0,
    quantized_gated_ffn_backend_mixed_kind_fallbacks: u64 = 0,
    quantized_gated_ffn_backend_unsupported_kind_fallbacks: u64 = 0,
    quantized_gated_ffn_type_mismatches: u64 = 0,
    quantized_gated_ffn_unsupported_types: u64 = 0,
    quantized_gated_ffn_runtime_failures: u64 = 0,
    compressed_attention_residual_fused_successes: u64 = 0,
    compressed_attention_residual_update_span_failures: u64 = 0,
    compressed_attention_residual_attention_span_failures: u64 = 0,
    compressed_attention_residual_post_linear_successes: u64 = 0,
    compressed_attention_residual_post_linear_failures: u64 = 0,
    compressed_attention_residual_input_eval_nanos: u128 = 0,
    compressed_attention_residual_raw_runtime_nanos: u128 = 0,
};

pub const QuantExecutionTimingStats = struct {
    backend_dense_calls: u64 = 0,
    wrapper_calls: u64 = 0,
    wrapper_packed_calls: u64 = 0,
    device_native_calls: u64 = 0,
    device_native_packed_calls: u64 = 0,
    device_native_pair_calls: u64 = 0,
    device_native_pair_packed_calls: u64 = 0,
    device_native_moe_grouped_calls: u64 = 0,
    device_native_packed_backend_weight_calls: u64 = 0,
    device_native_packed_prepared_view_calls: u64 = 0,
    packed_backend_prefetch_attempts: u64 = 0,
    packed_backend_prefetch_successes: u64 = 0,
    packed_backend_prefetch_denials: u64 = 0,
    paged_decode_calls: u64 = 0,
    paged_decode_blocks: u64 = 0,
    paged_update_kv_nanos: u128 = 0,
    paged_cache_lookup_nanos: u128 = 0,
    paged_block_setup_nanos: u128 = 0,
    paged_mask_nanos: u128 = 0,
    paged_block_apply_nanos: u128 = 0,
    paged_decode_total_nanos: u128 = 0,
    moe_grouped_recovered_packed_metadata: u64 = 0,
    moe_grouped_stage_calls: u64 = 0,
    moe_grouped_stage_bytes: u64 = 0,
    moe_grouped_stage_experts: u64 = 0,
    moe_grouped_stage_nanos: u128 = 0,
    moe_grouped_fail_not_device_native: u64 = 0,
    moe_grouped_fail_missing_quant_storage: u64 = 0,
    moe_grouped_fail_not_packed: u64 = 0,
    moe_grouped_fail_provider_null: u64 = 0,
    attn_quant_device_native_calls: u64 = 0,
    attn_quant_backend_dense_calls: u64 = 0,
    attn_quant_wrapper_calls: u64 = 0,
    attn_dense_lazy_calls: u64 = 0,
    router_quant_device_native_calls: u64 = 0,
    router_quant_backend_dense_calls: u64 = 0,
    router_quant_wrapper_calls: u64 = 0,
    lm_head_quant_device_native_calls: u64 = 0,
    lm_head_quant_backend_dense_calls: u64 = 0,
    lm_head_quant_wrapper_calls: u64 = 0,
    dense_block_fast_attempts: u64 = 0,
    dense_block_fast_no_blocks: u64 = 0,
    dense_block_fast_unsupported_format: u64 = 0,
    gated_block_fast_attempts: u64 = 0,
    gated_block_fast_no_blocks: u64 = 0,
    gated_block_fast_unsupported_format: u64 = 0,
    attention_residual_core_nanos: u128 = 0,
    attention_residual_post_linear_fast_nanos: u128 = 0,
    attention_residual_post_linear_fallback_nanos: u128 = 0,
    gated_input_projection_nanos: u128 = 0,
    gated_input_attention_nanos: u128 = 0,
    gated_input_ffn_norm_nanos: u128 = 0,
    gated_input_ffn_nanos: u128 = 0,
    gated_qkv_attention_nanos: u128 = 0,
    gated_qkv_ffn_norm_nanos: u128 = 0,
    gated_qkv_ffn_nanos: u128 = 0,
    gated_input_project_failures: u64 = 0,
    gated_input_attention_failures: u64 = 0,
    gated_input_ffn_norm_failures: u64 = 0,
    gated_input_ffn_failures: u64 = 0,
    gated_qkv_attention_failures: u64 = 0,
    gated_qkv_ffn_norm_failures: u64 = 0,
    gated_qkv_ffn_failures: u64 = 0,
};

pub const RuntimeTelemetry = @import("../execution/runtime_telemetry.zig").Snapshot;

pub const BackendDebugTimingSnapshot = struct {
    runtime: RuntimeTelemetry = .{},
    native_quant_null: bool = true,
    provider: NativeQuantTimingStats = .{},
    quant: QuantExecutionTimingStats = .{},
};

/// Backend-neutral counters for one compiled training step. CUDA populates
/// these from its driver/runtime accounting; other backends return zeros.
pub const TrainingRuntimeStats = struct {
    device_allocations: u64 = 0,
    device_frees: u64 = 0,
    h2d_bytes: u64 = 0,
    d2h_bytes: u64 = 0,
    largest_d2h_transfer_bytes: u64 = 0,
    download_events: u64 = 0,
    download_event_bytes: u64 = 0,
    download_last_bytes: u64 = 0,
    download_previous_bytes: u64 = 0,
    to_float32_calls: u64 = 0,
    gliner_label_gru_calls: u64 = 0,
    gliner_label_gru_no_residual_calls: u64 = 0,
    download_alloc_calls: u64 = 0,
    stream_synchronizations: u64 = 0,
    upload_synchronizations: u64 = 0,
    temp_cache_hits: u64 = 0,
    temp_cache_misses: u64 = 0,
    kernel_launches: u64 = 0,
    packed_attention_forward_calls: u64 = 0,
    packed_attention_backward_calls: u64 = 0,
    exact_gelu_forward_calls: u64 = 0,
    exact_gelu_backward_calls: u64 = 0,
    training_input_uploads: u64 = 0,
    training_input_upload_bytes: u64 = 0,
};

pub const DecoderRuntimePrepareReuseResult = backend_contracts.DecoderRuntimePrepareReuseResult;
pub const AttentionContext = backend_contracts.AttentionContext;
pub const DecoderRuntimeDecodeContract = backend_contracts.DecoderRuntimeDecodeContract;
pub const DecoderRuntimeDecodeMode = backend_contracts.DecoderRuntimeDecodeMode;
pub const DecoderRuntimeLayerSpec = backend_contracts.DecoderRuntimeLayerSpec;
pub const DecoderRuntimeDecodeItem = backend_contracts.DecoderRuntimeDecodeItem;
pub const DecoderRuntimeDecodeRequest = backend_contracts.DecoderRuntimeDecodeRequest;
pub const DecoderRuntimePrefillFramePlanRequest = backend_contracts.DecoderRuntimePrefillFramePlanRequest;
pub const DecoderRuntimeGraphCommandPlanFrameRequest = backend_contracts.DecoderRuntimeGraphCommandPlanFrameRequest;
pub const DebertaEncoderLayerSpec = backend_contracts.DebertaEncoderLayerSpec;
pub const DebertaRelativeEmbeddingRequest = backend_contracts.DebertaRelativeEmbeddingRequest;
pub const DebertaEncoderFramePlanRequest = backend_contracts.DebertaEncoderFramePlanRequest;
pub const DebertaEncoderLayerRequest = backend_contracts.DebertaEncoderLayerRequest;
pub const NomicBertEncoderLayerSpec = backend_contracts.NomicBertEncoderLayerSpec;
pub const NomicBertEncoderLayerRequest = backend_contracts.NomicBertEncoderLayerRequest;
pub const MaskedMeanNormalizeRequest = backend_contracts.MaskedMeanNormalizeRequest;
pub const NomicBertPoolNormalizeRequest = MaskedMeanNormalizeRequest;

pub const GraphPlanSlot = struct {
    slot: usize,
    bytes: usize,
};

/// Explicit workload phase used by backend profilers. It is intentionally not
/// inferred from row count: decode, prefill, and speculative verification can
/// share the same matrix geometry.
pub const WorkloadRegime = enum(u8) {
    unknown = 0,
    encoder = 1,
    prefill = 2,
    decode = 3,
    speculative_draft = 4,
    speculative_verify = 5,
};

/// Borrowed tensors and host marker metadata. The returned feature tensor is owned.
pub const LayaActionFeaturesRequest = struct {
    hidden: CT,
    logits: CT,
    markers: []const i64,
    batch: usize,
    sequence: usize,
    options: usize,
    hidden_size: usize,
};

/// Abstract compute backend for tensor operations.
/// Borrowed from a synchronous media pipeline. Only completed, independently
/// owned projections may cross a yield. Cleanup restores ownership even after
/// cancellation; no queue/provider lease escapes its loaded model handle.
/// Value-only exact image layout at the existing CUDA preprocessing boundary.
/// source_capacity is the actual host slice/device span, not a quota estimate.
pub const EmbeddingImageCacheRequest = struct {
    width: u32,
    height: u32,
    stride: usize,
    source_capacity: usize,
    target_width: u32,
    target_height: u32,
    resident: bool = false,
};
pub const EmbeddingVisionCacheRequest = struct { batch: usize, grid_x: usize, grid_y: usize, source_sequence: ?usize = null, allow_yield: bool = true };
/// Borrowed synchronous scope. Its only owner is the existing actual Stage;
/// close before returning to a caller or publishing any persistent backend.
pub const EmbeddingCacheScope = struct {
    ptr: ?*anyopaque = null,
    close_fn: ?*const fn (*anyopaque) void = null,
    pub fn close(self: *@This()) void {
        const close_fn = self.close_fn orelse return;
        self.close_fn = null;
        close_fn(self.ptr.?);
        self.ptr = null;
    }
};
/// Synchronous owner traversal for already-produced media. The Stage calls
/// it only under the actual owner before a quota yield; neither closure nor
/// any CT pointer enters a cache/quota owner or survives scope close.
pub const EmbeddingCacheInputs = struct {
    ptr: *anyopaque,
    prepare_fn: *const fn (*anyopaque, *const EmbeddingStageControl) anyerror!void,
    // Intrusive synchronous owner chain; initialized by the actual Stage and
    // removed before the caller's final-address node or CT metadata can die.
    previous: ?*EmbeddingCacheInputs = null,
    stage: ?*anyopaque = null,
};
/// Synchronous operation recipe. All CTs/names remain borrowed only until
/// the returned scope closes; no cache owner stores this recipe or its caller.
pub const NativePanelPreparation = struct {
    operation: enum { linear, triple_no_bias } = .linear,
    weights: [3]?CT = @splat(null),
    names: []const []const u8 = &.{},
    widths: []const usize = &.{},
    in_dim: usize,
    out_dim: usize = 0,
};
pub const NativeModelConstantPreparation = struct { key: []const u8, value: ?CT };
pub const NativeWeightCachePreparation = union(enum) {
    weight: []const u8,
    acquire: []const u8,
    embedding: []const u8,
    panels: NativePanelPreparation,
    constant: NativeModelConstantPreparation,
};
pub const NativeWeightCacheControl = struct {
    ptr: *anyopaque,
    prepare: *const fn (*anyopaque, *const ComputeBackend, NativeWeightCachePreparation) anyerror!EmbeddingCacheScope,
};
/// Caller-owned work that must finish before the stage can lend its provider.
pub const AudioStorageScope = struct {
    backend: *const ComputeBackend,
    active: bool,

    pub fn begin(backend: *const ComputeBackend) !AudioStorageScope {
        return .{ .backend = backend, .active = try backend.audioStorage(true) };
    }

    pub fn park(self: *AudioStorageScope) !bool {
        if (!self.active) return false;
        if (!try self.backend.audioStorage(false)) return error.AudioStorageScopeUnavailable;
        self.active = false;
        return true;
    }

    pub fn resumeAfterPark(self: *AudioStorageScope, parked: bool) !void {
        if (!parked) return;
        self.active = try self.backend.audioStorage(true);
        if (!self.active) return error.AudioStorageScopeUnavailable;
    }

    pub fn finish(self: *AudioStorageScope) !void {
        _ = try self.park();
    }

    pub fn close(self: *AudioStorageScope) void {
        self.finish() catch |err| {
            std.log.warn("audio storage scope cleanup failed: {s}", .{@errorName(err)});
            return;
        };
    }
};

pub const AudioScratchBoundary = struct {
    storage: *AudioStorageScope,
    owns_active_frame: bool = false,
    context: ?*anyopaque = null,
    quiesce: ?*const fn (*anyopaque) anyerror!void = null,
};

pub const EmbeddingStageControl = struct {
    ptr: *anyopaque,
    pause_fn: *const fn (*anyopaque) anyerror!void,
    resume_fn: *const fn (*anyopaque) anyerror!void,
    cleanup_fn: *const fn (*anyopaque) void,
    /// Replace the execution supplement at a fenced video boundary. Null
    /// restores the composition envelope; zero retains only idle resources.
    workspace_fn: ?*const fn (*anyopaque, ?usize) anyerror!void = null,
    copy_fn: ?*const fn (*anyopaque, usize, u64) void = null,
    /// Canonical actual Stage validates the receiving header and hands off
    /// every caller-owned live CT before a cold quota window. No pointer in
    /// live_inputs or the caller request is stored by a cache or late owner.
    cache_inputs_fn: ?*const fn (*anyopaque, *const ComputeBackend, *EmbeddingCacheInputs) anyerror!EmbeddingCacheScope = null,
    cache_handoff_fn: ?*const fn (*anyopaque, *CT) anyerror!void = null,
    video_cache_fn: ?*const fn (*anyopaque, *const ComputeBackend, *const @import("cuda/video.zig").PreparedEmbedding, usize) anyerror!EmbeddingCacheScope = null,
    video_consumer_fn: ?*const fn (*anyopaque, *const ComputeBackend) anyerror!EmbeddingCacheScope = null,
    image_cache_fn: ?*const fn (*anyopaque, *const ComputeBackend, EmbeddingImageCacheRequest, []const *CT) anyerror!EmbeddingCacheScope = null,
    vision_cache_fn: ?*const fn (*anyopaque, *const ComputeBackend, EmbeddingVisionCacheRequest, []const *CT) anyerror!EmbeddingCacheScope = null,
    audio_scratch_fn: ?*const fn (*anyopaque, *const ComputeBackend, []const u64, []const CT, AudioScratchBoundary) anyerror!bool = null,
    audio_cache_fn: ?*const fn (*anyopaque, *const ComputeBackend, @import("../execution/audio_schedule.zig").AudioRecipe, []const *CT) anyerror!EmbeddingCacheScope = null,
    /// A fenced ready-work boundary may keep its provider when uncontended.
    yield_ready_fn: ?*const fn (*anyopaque) anyerror!void = null,
    /// Marks the actual synchronous cuvid consumer boundary. Only a scope
    /// already bound before this call may supply frontend cache admissions;
    /// a newly introduced cold window must never release its live decoder.
    pub fn videoCache(self: *const @This(), cb: *const ComputeBackend, prepared: *const @import("cuda/video.zig").PreparedEmbedding, max_tokens: usize) !EmbeddingCacheScope {
        const run = self.video_cache_fn orelse return .{};
        return run(self.ptr, cb, prepared, max_tokens);
    }
    pub fn videoConsumer(self: *const @This(), cb: *const ComputeBackend) !EmbeddingCacheScope {
        const run = self.video_consumer_fn orelse return .{};
        return run(self.ptr, cb);
    }
    pub fn cacheInputs(self: *const @This(), cb: *const ComputeBackend, owner: *EmbeddingCacheInputs) !EmbeddingCacheScope {
        const run = self.cache_inputs_fn orelse return .{};
        return run(self.ptr, cb, owner);
    }
    pub fn handoffCacheInput(self: *const @This(), value: *CT) !void {
        const run = self.cache_handoff_fn orelse return error.UnsupportedEmbeddingStage;
        try run(self.ptr, value);
    }
    pub fn imageCache(self: *const @This(), cb: *const ComputeBackend, request: EmbeddingImageCacheRequest, live_inputs: []const *CT) !EmbeddingCacheScope {
        const run = self.image_cache_fn orelse return .{};
        return run(self.ptr, cb, request, live_inputs);
    }
    pub fn audioCache(self: *const @This(), cb: *const ComputeBackend, recipe: @import("../execution/audio_schedule.zig").AudioRecipe, live_inputs: []const *CT) !EmbeddingCacheScope {
        const run = self.audio_cache_fn orelse return .{};
        return run(self.ptr, cb, recipe, live_inputs);
    }
    pub fn visionCache(self: *const @This(), cb: *const ComputeBackend, request: EmbeddingVisionCacheRequest, live_inputs: []const *CT) !EmbeddingCacheScope {
        const run = self.vision_cache_fn orelse return .{};
        return run(self.ptr, cb, request, live_inputs);
    }
    pub fn yieldReady(self: *const @This()) !void {
        if (self.yield_ready_fn) |run| return run(self.ptr);
        try self.pause();
        try self.acquire();
    }
    pub fn workspace(self: *const @This(), bytes: ?usize) !void {
        if (self.workspace_fn) |run| try run(self.ptr, bytes);
    }
    pub fn pause(self: *const @This()) !void {
        try self.pause_fn(self.ptr);
    }
    pub fn acquire(self: *const @This()) !void {
        try self.resume_fn(self.ptr);
    }
    pub fn cleanup(self: *const @This()) void {
        self.cleanup_fn(self.ptr);
    }
};

/// Cold cleanup hooks must veto inherited/copied target tables before any
/// context cast. Unqualified wrappers retain their original freeTensor policy.
pub const DetachedDenseF32Payload = struct {
    outputs: []CT,
    backend: *ComputeBackend,
    allocator: std.mem.Allocator,
};

/// Actual synchronous layout request for the selected Native projection.
/// It is not a model/family classifier, cache publication or quota capability.
pub const NativeLinearPreparation = struct {
    pub const Kind = enum { single_no_bias, single_bias, pair_no_bias, pair_bias, triple_bias };
    matrix_scratch_allowed: bool = true,
    kind: Kind,
    input: CT,
    weights: [3]?CT = @splat(null),
    biases: [3]?CT = @splat(null),
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    pub fn count(self: *const @This()) usize {
        return switch (self.kind) {
            .single_no_bias, .single_bias => 1,
            .pair_no_bias, .pair_bias => 2,
            .triple_bias => 3,
        };
    }
};
/// Synchronous selected-layout receipt. It owns no quota or buffer. The
/// optional span borrows the actual caller's separately declared MAX bank.
pub const NativeLinearPrepared = struct {
    /// Borrowed SAME Source physical bank, valid for this synchronous call only.
    matrix_scratch: ?[]f32 = null,
    policy_signature: u64,
    selected_mask: u3 = 0,
    ready_mask: u3 = 0,
    fallback_direct: bool = false,
};

/// Exact selected biased grouped projection, borrowed for one synchronous call.
pub const LinearTripleInvocation = struct {
    input: CT,
    weights: [3]CT,
    biases: [3]CT,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    group_prepared: bool = false,
    dense_prepared: bool = false,
    dense_fallback: bool = false,
    dense_policy_signature: u64 = 0,
    dense_selected_mask: u3 = 0,
    dense_ready_mask: u3 = 0,
};

pub const ColdCleanupServices = struct {
    linear_lora_prepared: ?*const fn (*const ComputeBackend, *const NativeLinearPreparation, *const NativeLinearPrepared, CT, CT, f32, usize, @import("../execution/cleanup_context.zig").Context) anyerror!CT = null,
    accepts: *const fn (*const ComputeBackend.VTable) bool,
    linear_triple: ?*const fn (*const ComputeBackend, *const LinearTripleInvocation, @import("../execution/cleanup_context.zig").Context) anyerror!LinearTripleResult = null,
    linear_prepared: ?*const fn (*const ComputeBackend, *const NativeLinearPreparation, *const NativeLinearPrepared, @import("../execution/cleanup_context.zig").Context) anyerror!CT = null,
    linear_pair_prepared: ?*const fn (*const ComputeBackend, *const NativeLinearPreparation, *const NativeLinearPrepared, @import("../execution/cleanup_context.zig").Context) anyerror!LinearPairResult = null,
    free: *const fn (*anyopaque, CT, @import("../execution/cleanup_context.zig").Context) void,
    deinit_backend: ?*const fn (*const ComputeBackend, @import("../execution/cleanup_context.zig").Context) void = null,
    detach_dense_f32: ?*const fn (*const ComputeBackend, []const CT, *const anyopaque, @import("../execution/cleanup_context.zig").Context) anyerror!?DetachedDenseF32Payload = null,
};

/// One layer's keys or values of one sequence in paged KV storage
/// (`VTable.pagedKvView`). No sliding window: positions are absolute.
pub const PagedKvViewRequest = struct {
    manager: *runtime.kv.manager.KvManager,
    sequence_id: runtime.kv.manager.SequenceId,
    pool_id: runtime.kv.block.KvPoolId,
    layer_index: usize,
    plane: enum { keys, values },
    /// The device KV storage of a device backend (CUDA, Metal), whose paged
    /// fast paths key on it rather than on `manager`.
    kv_storage: ?*runtime.kv.storage_runtime.KvStorageRuntime = null,
    kv_heads: usize = 0,
    head_dim: usize = 0,
    /// The sequence's ring policy for sliding layers
    /// (`KvCacheView.max_inflight_tokens`, `allow_swa_ring`): every write
    /// must ask for the ring its prefill made.
    max_inflight_tokens: usize = 0,
    allow_swa_ring: bool = false,
    /// The layer's sliding window, zero for a global layer. A backend that
    /// keeps only the window's rows needs it on writes made through the view.
    sliding_window: usize = 0,
};

pub const ComputeBackend = struct {
    /// Bind a caller-supplied exact outer cleanup boundary. No token/epoch
    /// is stored in this backend value; only explicit target owners support it.
    pub fn bindCleanupEpoch(self: *const ComputeBackend, epoch: *const @import("../execution/retirement_sink.zig").Epoch) !bool {
        const services = self.vtable.operation_services orelse return false;
        if (!services.accepts(self.vtable)) return false;
        const bind = services.bindCleanupEpoch orelse return false;
        return bind(self.ptr, epoch);
    }
    pub fn retainCleanupGuard(self: *const ComputeBackend, guard: *@import("../execution/retirement_finish_holder.zig").Holder) !bool {
        const services = self.vtable.operation_services orelse return false;
        if (!services.accepts(self.vtable)) return false;
        const retain_guard = services.retainCleanupGuard orelse return false;
        return retain_guard(self.ptr, guard);
    }
    pub fn retainCleanupFinish(self: *const ComputeBackend) ?*@import("../execution/retirement_finish_holder.zig").Holder {
        const services = self.vtable.operation_services orelse return null;
        if (!services.accepts(self.vtable)) return null;
        const retain_finish = services.retainCleanupFinish orelse return null;
        return retain_finish(self.ptr);
    }
    pub fn operationToken(self: *const ComputeBackend) ?@import("../execution/backend_operation.zig").Borrowed {
        if (self.vtable.operation_services) |services| if (services.accepts(self.vtable)) {
            if (services.currentToken) |current| if (current(self.ptr)) |token| return token;
        };
        return null;
    }
    ptr: *anyopaque,
    vtable: *const VTable,
    /// Arithmetic publication contract, independent of an F32 transport view.
    /// Scalar materialization and algebraic rewrites preserve this dtype.
    arithmetic_publication_dtype: GraphDType = .f32,
    /// Borrowed for one synchronous request. Architecture sessions install it
    /// on their request-local backend wrapper, making weight acquisition a
    /// universal bounded checkpoint even for architectures without a bespoke
    /// `forwardWithControl` entry point.
    execution_control: ?InferenceExecutionControl = null,
    /// Borrowed from this synchronous invocation only. It is installed only
    /// on a local header by a typed owner; ptr/vtable/affinity remain unchanged.
    /// Synchronous attribution on the media producer's local header. Model
    /// storage and the admitting request outlive every weight lookup.
    mapped_auxiliary_weights: ?*const AuxiliaryWeights.Store = null,
    session_projector: ?*const @import("../architectures/qwen3vl_projector.zig").SharedGgufWeights = null,
    call_context: ?*const @import("../execution/invocation_context.zig").Context = null,
    embedding_stage: ?*const EmbeddingStageControl = null,
    native_weight_cache: ?*const NativeWeightCacheControl = null,
    /// Cooperative GPU handles bind their request budget only while owning
    /// the model step mutex. The shared compute never retains an idle peer's
    /// pointer, and retiring one handle cannot unbind another active peer.
    execution_budget: ?*runtime.tier.memory.RunBudget = null,
    execution_budget_bind: ?*const fn (*anyopaque, ?*runtime.tier.memory.RunBudget) void = null,
    /// Only an execution scope transitions a shared backend under its mutex.
    execution_owner: u64 = 0,
    execution_batch_rows: ?*const fn (*anyopaque, usize) void = null,
    execution_batch_drain: ?*const fn (*anyopaque) anyerror!void = null,
    execution_enter: ?*const fn (*anyopaque, u64) anyerror!void = null,
    execution_cleanup: ?*const fn (*anyopaque, u64) void = null,
    execution_release: ?*const fn (*anyopaque, u64) void = null,

    pub fn bindExecutionBudget(self: *const ComputeBackend) void {
        if (self.execution_budget_bind) |bind| bind(self.ptr, self.execution_budget);
    }

    pub fn clearExecutionBudget(self: *const ComputeBackend) void {
        if (self.execution_budget_bind) |bind| bind(self.ptr, null);
    }

    /// Retained/output headers preserve only stable endpoint identity and
    /// target services. Caller cleanup remains explicit at the actual later
    /// drop; no request, Stage, step budget or cooperative callback may escape.
    /// Pure value transformation: never invokes a callback or acquires a loan.
    pub fn withoutSynchronousBorrows(self: ComputeBackend) ComputeBackend {
        var durable = self;
        durable.execution_control = null;
        durable.call_context = null;
        durable.mapped_auxiliary_weights = null;
        durable.embedding_stage = null;
        durable.native_weight_cache = null;
        durable.execution_budget = null;
        durable.execution_budget_bind = null;
        durable.execution_owner = 0;
        durable.execution_batch_rows = null;
        durable.execution_batch_drain = null;
        durable.execution_enter = null;
        durable.execution_cleanup = null;
        durable.execution_release = null;
        return durable;
    }

    pub const AuxiliaryWeights = @import("kernel_backend.zig").AuxiliaryWeights;
    pub fn auxiliaryWeights(self: *const ComputeBackend) ?*const AuxiliaryWeights {
        const kernels = self.vtable.kernels orelse return null;
        if ((kernels.implementation_table == null and kernels.acceptsImplementation == null) or !kernels.accepts(self.vtable)) return null;
        return kernels.auxiliary_weights;
    }
    pub fn forAuxiliaryWeights(self: ComputeBackend, source: ?*const AuxiliaryWeights.Store, admission: ?AuxiliaryWeights.Admission) ComputeBackend {
        var media = self;
        media.mapped_auxiliary_weights = null;
        const store = source orelse return media;
        const funding = admission orelse return media;
        const provider = self.auxiliaryWeights() orelse return media;
        if (provider.acceptsMapping(&self, store, funding)) media.mapped_auxiliary_weights = store;
        return media;
    }

    pub fn checkExecutionControl(self: *const ComputeBackend) !void {
        if (self.execution_control) |control| try control.check();
    }

    /// A strict F32 boundary result read into `output`, with no host
    /// fallback (`boundaryDownload`).
    pub fn boundaryDownload(self: *const ComputeBackend, tensor: CT, output: []f32) !void {
        try self.checkExecutionControl();
        const op = self.vtable.boundaryDownload orelse return error.UnsupportedGlinerBoundaryDevice;
        try op(self.ptr, tensor, output);
        try self.checkExecutionControl();
    }

    pub fn kind(self: *const ComputeBackend) BackendKind {
        return self.vtable.backendKind(self.ptr);
    }

    /// The backend of `backend_kind` itself, not a wrapper over one: only
    /// then is `ptr` that backend's context.
    pub fn isDirect(self: *const ComputeBackend, backend_kind: BackendKind) bool {
        return !self.vtable.wraps and self.kind() == backend_kind;
    }

    /// What this backend prefers; model code reads these instead of its kind.
    pub fn traits(self: *const ComputeBackend) BackendTraits {
        if (self.vtable.backendTraits) |op| return op(self.ptr);
        return BackendTraits.forKind(self.kind());
    }

    pub fn immutableResidentScalarF32(self: *const ComputeBackend, name: []const u8) !ImmutableScalarF32Lookup {
        const op = self.vtable.immutableResidentScalarF32 orelse return .unsupported;
        return op(self.ptr, name);
    }

    /// Install a backend-provided device-write hook on `storage` if this
    /// backend supports one. When the backend can't accelerate device writes
    /// for the storage's dtype or geometry, the call is a no-op and the
    /// storage continues using its host write path.
    pub fn provisionKvDeviceWriteHook(
        self: *const ComputeBackend,
        storage: *runtime.kv.storage_runtime.KvStorageRuntime,
    ) anyerror!void {
        const hook = self.vtable.provisionKvDeviceWriteHook orelse return;
        return hook(self.ptr, storage);
    }

    /// Start a request-scoped use of a shared compute backend. Backends with
    /// request-local execution plans use this boundary to discard captured
    /// addresses and other state that must never leak between requests.
    pub fn beginRequest(self: *const ComputeBackend) anyerror!void {
        try self.checkExecutionControl();
        const op = self.vtable.beginRequest orelse return;
        return op(self.ptr);
    }

    /// Returns the backend's Io if it was constructed with one.  Free
    /// functions that take `*const ComputeBackend` (web/rerank_api,
    /// runtime/kv/compaction) can use this to dispatch parallel work through
    /// the runtime's thread pool instead of the process-wide *Sync futex pool.
    pub fn getIo(self: *const ComputeBackend) ?std.Io {
        const accessor = self.vtable.getIo orelse return null;
        return accessor(self.ptr);
    }

    pub fn workloadProfileSetRegime(self: *const ComputeBackend, regime: WorkloadRegime) !void {
        const op = self.vtable.workloadProfileSetRegime orelse return;
        return op(self.ptr, regime);
    }

    pub fn reserveGraphPlanSlots(self: *const ComputeBackend, slots: []const GraphPlanSlot) !bool {
        const op = self.vtable.reserveGraphPlanSlots orelse return false;
        return op(self.ptr, slots);
    }

    pub fn decoderRuntimePushPlannedComputeBarrierSuppression(self: *const ComputeBackend) !bool {
        const op = self.vtable.regions.decoder.pushPlannedComputeBarrierSuppression orelse return false;
        return op(self.ptr);
    }

    pub fn decoderRuntimePopPlannedComputeBarrierSuppression(self: *const ComputeBackend) !void {
        const op = self.vtable.regions.decoder.popPlannedComputeBarrierSuppression orelse return;
        return op(self.ptr);
    }

    pub fn tryCumulativeSum(self: *const ComputeBackend, tensor: CT, axis: u8, exclusive: bool, reverse: bool) !?CT {
        const op = self.vtable.cumulativeSum orelse return null;
        return op(self.ptr, tensor, axis, exclusive, reverse);
    }

    /// Bind an admitted vision workspace for this invocation, or clear its binding.
    pub fn setVisionWorkspace(self: *const ComputeBackend, spec: ?VisionWorkspaceSpec) !bool {
        const set = self.vtable.regions.vision.setWorkspace orelse return false;
        return set(self.ptr, spec);
    }

    pub fn requireVisionWorkspace(self: *const ComputeBackend, required: bool) bool {
        const set = self.vtable.regions.vision.requireWorkspace orelse return false;
        return set(self.ptr, required);
    }

    /// Publish an eager BF16 storage boundary while retaining an F32 physical
    /// representation for a following source operation. The input is borrowed;
    /// a selected backend returns a new owning tensor and never mutates it.
    /// Report only the actual cold-prepared arithmetic capability. An absent
    /// implementation retains the existing full-F32 numerical contract.
    pub fn sourceVisionGeometry(self: *const ComputeBackend) !SourceVisionGeometry {
        const op = self.vtable.regions.vision.sourceGeometry orelse return .legacy_dense;
        const services = self.vtable.operation_services orelse return error.UnsupportedSourceArithmeticReceiver;
        if (!services.accepts(self.vtable)) return error.UnsupportedSourceArithmeticReceiver;
        return op(self.ptr);
    }

    pub fn sourceScalarStorage(self: *const ComputeBackend, program: SourceScalarProgram) !SourceScalarStorage {
        const op = self.vtable.sourceScalarStorage orelse return .full_f32;
        const services = self.vtable.operation_services orelse return error.UnsupportedSourceArithmeticReceiver;
        if (!services.accepts(self.vtable)) return error.UnsupportedSourceArithmeticReceiver;
        return op(self.ptr, program);
    }

    /// Fixed mathematical operations, not an arbitrary callback interpreter.
    /// Every CT is borrowed synchronously; a selected operation returns exactly
    /// one owning F32 tensor whose values publish the declared BF16 boundary.
    /// Assigned linear returns its destination. A consuming clamp may return
    /// its input when the caller grants mutation and the backend proves ownership.
    pub fn tryBf16SourceOperation(self: *const ComputeBackend, request: *const Bf16SourceOperation) !?CT {
        const op = self.vtable.bf16SourceOperation orelse return null;
        if (self.vtable.operation_services) |services| {
            if (!services.accepts(self.vtable)) return null;
        }
        return op(self.ptr, request);
    }

    /// The source-layout BF16 projection as a recordable entry; null when the
    /// backend has no BF16 source arithmetic for it.
    pub fn tryBf16SourceLinear(self: *const ComputeBackend, request: *const Bf16SourceLinear) !?CT {
        const op = self.vtable.bf16SourceLinear orelse return null;
        return op(self.ptr, request);
    }

    pub fn wideRowSoftmax(self: *const ComputeBackend, request: *const WideRowSoftmaxRequest) !?CT {
        const op = self.vtable.wideRowSoftmax orelse return null;
        if (request.width == 0) return error.InvalidShape;
        return op(self.ptr, request);
    }

    pub fn tryRoundBf16F32(self: *const ComputeBackend, tensor: CT) !?CT {
        const op = self.vtable.roundBf16F32 orelse return null;
        if (self.vtable.operation_services) |services| {
            if (!services.accepts(self.vtable)) return null;
        }
        return op(self.ptr, tensor);
    }

    /// Rounds an exclusively owned result in place. A decline preserves it.
    pub fn tryRoundOwnedBf16F32(self: *const ComputeBackend, tensor: CT) !bool {
        const op = self.vtable.roundOwnedBf16F32 orelse return false;
        if (self.vtable.operation_services) |services| {
            if (!services.accepts(self.vtable)) return false;
        }
        return op(self.ptr, tensor);
    }

    pub fn tryConvertDType(self: *const ComputeBackend, tensor: CT, target: GraphDType) !?CT {
        const op = self.vtable.convertDType orelse return null;
        return op(self.ptr, tensor, target);
    }

    /// Request-local replay intent. Other backend implementations and
    /// interleaved execution owners keep the ordinary eager dispatch order.
    pub fn debugCudaGraphReplayRequested(self: *const ComputeBackend) bool {
        if (self.kind() != .cuda or self.execution_owner != 0) return false;
        const op = self.vtable.regions.replay.requested orelse return false;
        return op(self.ptr);
    }

    pub fn debugCudaGraphCaptureBegin(self: *const ComputeBackend, label: []const u8) !bool {
        const op = self.vtable.regions.replay.captureBegin orelse return false;
        return op(self.ptr, label);
    }

    pub fn debugCudaGraphPrepareDecodeScalars(self: *const ComputeBackend, position_offset: usize, query_position_offset: usize, kv_seq_len: usize, total_sequence_len: usize, kv_position_offset: usize) !bool {
        const op = self.vtable.regions.replay.prepareDecodeScalars orelse return false;
        return op(self.ptr, position_offset, query_position_offset, kv_seq_len, total_sequence_len, kv_position_offset);
    }

    pub fn debugCudaTraceTensor(self: *const ComputeBackend, label: []const u8, tensor: CT) !void {
        const op = self.vtable.regions.replay.traceTensor orelse return;
        return op(self.ptr, label, tensor);
    }

    pub fn debugCudaGraphRegisterFinalHiddenReplayBoundary(self: *const ComputeBackend, input: CT, output: CT) !void {
        const op = self.vtable.regions.replay.registerFinalHiddenReplayBoundary orelse return;
        return op(self.ptr, input, output);
    }

    pub fn debugCudaGraphRegisterFinalHiddenReplayInput(self: *const ComputeBackend, input: CT) !void {
        const op = self.vtable.regions.replay.registerFinalHiddenReplayInput orelse return;
        return op(self.ptr, input);
    }

    pub fn debugCudaGraphRegisterFinalHiddenReplayAuxInput(self: *const ComputeBackend, input: CT) !void {
        const op = self.vtable.regions.replay.registerFinalHiddenReplayAuxInput orelse return;
        return op(self.ptr, input);
    }

    pub fn debugCudaGraphPrepareFinalHiddenReplayInput(self: *const ComputeBackend, label: []const u8, input: CT, kv_seq_len: usize) !?CT {
        const op = self.vtable.regions.replay.prepareFinalHiddenReplayInput orelse return null;
        return op(self.ptr, label, input, kv_seq_len);
    }

    pub fn debugCudaGraphPrepareGreedyTokenReplayInput(self: *const ComputeBackend, label: []const u8, input: CT, kv_seq_len: usize) !?CT {
        const op = self.vtable.regions.replay.prepareGreedyTokenReplayInput orelse return null;
        return op(self.ptr, label, input, kv_seq_len);
    }

    pub fn debugCudaGraphPrepareFinalHiddenReplayAuxInput(self: *const ComputeBackend, input: CT) !?CT {
        const op = self.vtable.regions.replay.prepareFinalHiddenReplayAuxInput orelse return null;
        return op(self.ptr, input);
    }

    pub fn debugCudaGraphReplayFinalHidden(self: *const ComputeBackend, input: CT) !?CT {
        const op = self.vtable.regions.replay.replayFinalHidden orelse return null;
        return op(self.ptr, input);
    }

    pub fn debugCudaGraphReplayFinalHiddenDiscard(self: *const ComputeBackend, input: CT) !bool {
        const op = self.vtable.regions.replay.replayFinalHiddenDiscard orelse return false;
        return op(self.ptr, input);
    }

    pub fn debugCudaGraphCaptureEnd(self: *const ComputeBackend, replay: bool) !void {
        const op = self.vtable.regions.replay.captureEnd orelse return;
        return op(self.ptr, replay);
    }

    pub fn debugCudaDeviceWarmup(self: *const ComputeBackend, bytes: usize, iterations: usize) !bool {
        const op = self.vtable.regions.replay.deviceWarmup orelse return false;
        return op(self.ptr, bytes, iterations);
    }

    /// Optional operation regions. Stored inline: dispatch retains one function
    /// pointer load and unsupported regions cost no allocations. Historical
    /// ComputeBackend methods below are compatibility adapters into these tables.
    pub const Regions = struct {
        commands: CommandSubmissionRegion = .{},
        plan_segment: PlanSegmentRegion = .{},
        window_attention: WindowAttentionRegion = .{},
        action_scoring: ActionScoringRegion = .{},
        sequence_encoder: SequenceEncoderRegion = .{},
        speculative: SpeculativeRegion = .{},
        vision: VisionRegion = .{},
        token_selection: TokenSelectionRegion = .{},
        audio_attention: AudioAttentionRegion = .{},
        audio_execution: AudioExecutionRegion = .{},
        sequence_projection: SequenceProjectionRegion = .{},
        relative_encoder: RelativeEncoderRegion = .{},
        decoder: DecoderRegion = .{},
        replay: ReplayRegion = .{},
    };

    /// Device command batching is shared by encoders, pooling, projections and
    /// decoders. Model-specific preparation/checkpoints remain in their region.
    /// One segment of a planned forward as one device submission (a CUDA
    /// graph). Only the plan executor (`plan/compute.zig`) calls these: unlike
    /// `commands` frames, model code never opens one. `submit` failing means
    /// nothing of the segment ran, so it can run again without a frame.
    /// A decode step's place in its sequence: the cache position it writes
    /// and the live length it attends over (`PlanCompute.beginStep`).
    pub const PlanStep = struct {
        position: usize,
        length: usize,
        /// The rotary position when it is not the cache row (M-RoPE text
        /// after an image, `PlanCompute.beginStepShifted`).
        rope_position: ?usize = null,
        /// A batched step's lanes (`PlanCompute.beginStepLanes`), each its
        /// own sequence; lane 0 is `position` and `length`. 0 outside one.
        lane_count: u8 = 0,
        lanes: [max_step_lanes]StepLane = @splat(.{}),
    };

    pub const max_step_lanes = 4;

    /// One sequence of a batched decode step: the cache row it writes, the
    /// live length it attends over and its local window's first key.
    pub const StepLane = struct { position: usize = 0, length: usize = 0, window_start: usize = 0 };

    /// A plan segment about to run as one frame.
    pub const PlanSegmentFrame = struct {
        /// The forward's key and the segment's ordinal in it. A relaunchable
        /// frame's key also covers what its calls are, so a forward whose
        /// calls change gets other frames.
        key: u64,
        /// Guided, and every run under `key` makes the same calls on the
        /// same operands, but for the step's position and length where
        /// `step` is set. Only such a segment may be relaunched.
        relaunchable: bool = false,
        /// The forward is a decode step. Calls of the segment that took its
        /// position or length are all `PlanSegmentRegion.step_ops`; the
        /// backend runs those so that one recording serves every step, and
        /// leaves the frame unverified when it cannot.
        step: ?PlanStep = null,
        /// Tensors the segment reads that exist before it, in first-use
        /// order, and whether the plan frees each one inside the segment.
        inputs: []const CT = &.{},
        dying: []const bool = &.{},
        /// Inputs that are new tensors every run (a one-shot encoder's rows,
        /// `Options.foreign_by_order`) and that the segment only reads: it
        /// neither frees nor writes them. A backend may record the frame
        /// over its own copy of each and, to relaunch, copy the new one in.
        /// Empty, or one flag per input.
        staged: []const bool = &.{},
    };

    pub const PlanSegmentRegion = struct {
        begin: ?*const fn (ctx: *anyopaque, frame: *const PlanSegmentFrame) anyerror!bool = null,
        /// End the frame and run it. `outputs` are the segment's results that
        /// outlive it, in node order, when the frame is relaunchable.
        submit: ?*const fn (ctx: *anyopaque, outputs: ?[]const CT) anyerror!void = null,
        cancel: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        /// Run a relaunchable segment again without its calls: the backend
        /// replays what the recorded frame allocated and freed, fills
        /// `outputs` with the results, and launches the recording. False
        /// declines before anything happened; the segment then runs as
        /// usual.
        relaunch: ?*const fn (ctx: *anyopaque, frame: *const PlanSegmentFrame, outputs: []CT) anyerror!bool = null,
        /// Entries, by name, whose position and length operands a recorded
        /// frame reads from the device when its frame carries a `step`.
        step_ops: []const []const u8 = &.{},
        /// Run the next segment unframed as a frame carrying `step` would
        /// run it, or stop with null. The plan calls it around each segment
        /// of a forward whose device allocations are being recorded
        /// (`begin_forward` returned false) that a replayed forward could
        /// relaunch: the calls take the routes and sizes they take inside
        /// the frame, so the layout recorded here is the one the frames
        /// replay, allocation for allocation.
        rehearse: ?*const fn (ctx: *anyopaque, step: ?PlanStep) anyerror!void = null,
        /// Bracket a guided forward under `key`, as the host arena is: a
        /// backend can plan the forward's device allocations. `begin_forward`
        /// returns false while it records them; segments of that forward,
        /// and of unguided forwards, run without frames. `keep` is false
        /// when the forward failed.
        begin_forward: ?*const fn (ctx: *anyopaque, key: u64) bool = null,
        end_forward: ?*const fn (ctx: *anyopaque, keep: bool) void = null,
        forget_forward: ?*const fn (ctx: *anyopaque, key: u64) void = null,
        /// Bracket every keyed forward, guided or not, for its temporaries:
        /// those a replayed forward does not take from its arena (every one
        /// of a forward that is still recorded or unguided). True when this
        /// call opened the scope; the plan then closes it with
        /// `end_temporaries`.
        begin_temporaries: ?*const fn (ctx: *anyopaque) bool = null,
        end_temporaries: ?*const fn (ctx: *anyopaque) void = null,
        /// Forward replay (`plan.compute.PlanCompute.replay`): a verified
        /// forward relaunches its recorded frames in order without running
        /// its calls. `begin_sequence` saves the planned arena's whole
        /// position (inside `begin_forward`); `end_sequence(false)` puts it
        /// back, undoing every place, release and escape the relaunched
        /// frames made, so a replay that a later frame refuses can run the
        /// forward guided without waiting for the device.
        begin_sequence: ?*const fn (ctx: *anyopaque) bool = null,
        end_sequence: ?*const fn (ctx: *anyopaque, keep: bool) void = null,
        /// The arena's position (`layout.Planner.state` and escapes), or
        /// null outside a replayed forward: a replay must end where its
        /// recording ended.
        arena_state: ?*const fn (ctx: *anyopaque) ?u64 = null,
        /// Hold a model-resident tensor (a model constant whose storage no
        /// cache can retire or move) for a replay program: a token, never
        /// 0, that `pinned_input` answers with the held tensor until
        /// `unpin_input`, or null when `tensor` is not model-resident.
        /// Tokens are unique across backend instances: another instance
        /// answers null. The backend owns the held tensor; it goes with the
        /// backend.
        pin_input: ?*const fn (ctx: *anyopaque, tensor: CT) ?u64 = null,
        pinned_input: ?*const fn (ctx: *anyopaque, token: u64) ?CT = null,
        unpin_input: ?*const fn (ctx: *anyopaque, token: u64) void = null,
        /// Bumped whenever the backend drops its model constants: a
        /// program pinned under another generation is stale.
        constant_generation: ?*const fn (ctx: *anyopaque) u64 = null,
    };

    pub const CommandSubmissionRegion = struct {
        setPipelinedFrames: ?*const fn (ctx: *anyopaque, enabled: bool) bool = null,
        detachActivationViews: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        releaseActivationViews: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        submitFrame: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        waitSubmittedFrame: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        beginFrame: ?*const fn (ctx: *anyopaque) anyerror!bool = null,
        hasActiveFrame: ?*const fn (ctx: *anyopaque) bool = null,
        hasSubmittedFrame: ?*const fn (ctx: *anyopaque) bool = null,
        submitAndWaitFrame: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        flushActiveFrame: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        cancelFrame: ?*const fn (ctx: *anyopaque) anyerror!void = null,
    };

    pub const DecoderRegion = struct {
        /// Temporarily suppress planned compute barriers for a backend-owned
        /// frame whose caller has stronger model-specific ordering knowledge.
        pushPlannedComputeBarrierSuppression: ?*const fn (ctx: *anyopaque) anyerror!bool = null,
        popPlannedComputeBarrierSuppression: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        /// Consume an active decoder-runtime frame with a batched masked
        /// argmax. Backends return null when there is no compatible frame.
        argmaxRowsSuppress: ?*const fn (ctx: *anyopaque, tensor: CT, row_start: usize, row_count: usize, dim: usize, suppress_token_ids: []const i32, allocator: std.mem.Allocator) anyerror!?[]u32 = null,
        /// Prepare a backend-owned whole-token greedy decode runtime for a
        /// decoder-only model. Backends return false when unsupported so the
        /// caller can fall back to the existing decode path.
        prepareGreedy: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeGreedyRequest) anyerror!bool = null,
        /// Reset runtime-owned mutable state for the backend whole-token
        /// decode path while keeping resident model weights/slots intact.
        resetState: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        /// Backend-owned greedy decode entry point. The request describes
        /// a batch of qLen=1 decode items plus the decoder contract without
        /// exposing model-specific frontend types. Backends return false
        /// when unsupported so callers can fall back.
        decode: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeDecodeRequest) anyerror!bool = null,
        /// Build and reserve a backend-owned qLen>1 prefill frame plan before
        /// frontend layer orchestration starts encoding runtime operations.
        /// Backends return false when the model/shape cannot use the planned
        /// frame path.
        planPrefillFrame: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimePrefillFramePlanRequest) anyerror!bool = null,
        /// Execute a backend-owned graph command plan frame as one planned
        /// sequence. Backends return false before encoding when unsupported;
        /// after accepting, errors should abort the active frame.
        executeGraphCommandPlanFrame: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeGraphCommandPlanFrameRequest) anyerror!bool = null,
        /// Tag the active frame for backend-owned diagnostic attribution.
        /// This must not alter dispatch or command-buffer topology.
        setActiveFrameRegime: ?*const fn (ctx: *anyopaque, regime: DecoderRuntimeFrameRegime) anyerror!void = null,
        /// Push/pop a semantic region for work encoded into an active decoder
        /// frame. The returned token restores the prior nested region.
        pushComputeRegion: ?*const fn (ctx: *anyopaque, region: DecoderRuntimeComputeRegion) anyerror!?usize = null,
        popComputeRegion: ?*const fn (ctx: *anyopaque, previous: usize) anyerror!void = null,
        /// Arm a per-layer MoE miss ledger for an optimistic decode frame.
        /// Returns false before encoding when the arena is not fully warm.
        beginMoeCheckpoint: ?*const fn (ctx: *anyopaque, layer_count: usize, top_k: usize) anyerror!bool = null,
        /// Inspect the armed ledger after the frame's terminal wait. Returns
        /// true when the token must be replayed through synchronized repair.
        finishMoeCheckpoint: ?*const fn (ctx: *anyopaque) anyerror!bool = null,
        /// Force the bounded replay through the synchronized route/repair
        /// path. Backends without optimistic MoE routing ignore this.
        setMoeReplayMode: ?*const fn (ctx: *anyopaque, enabled: bool) anyerror!void = null,
        /// Reuse or prepare decoder-runtime family state for the current
        /// sequence shape. Backends that do not support this can leave it
        /// null and the caller will see a zero-valued result.
        prepareOrReuseFamily: ?*const fn (ctx: *anyopaque, allocator: std.mem.Allocator, gpt_config: gpt_model.Config, current_kv_tokens: usize, configured_layer_count: usize) anyerror!DecoderRuntimePrepareReuseResult = null,
        /// Hidden-state-only dense Qwen3 prefill omits the vocabulary head.
        prepareOrReuseTextPrefill: ?*const fn (ctx: *anyopaque, allocator: std.mem.Allocator, gpt_config: gpt_model.Config, configured_layer_count: usize, execution_control: ?InferenceExecutionControl) anyerror!DecoderRuntimePrepareReuseResult = null,
        /// Report whether the backend-owned decoder runtime exists and is
        /// currently available.
        ready: ?*const fn (ctx: *anyopaque) bool = null,
        /// Report whether absolute embedding tables are resident in the
        /// backend-owned decoder runtime.
        absoluteEmbeddingsPrepared: ?*const fn (ctx: *anyopaque) bool = null,
        /// Upload absolute token/position embedding tables into a backend-
        /// owned whole-token decode runtime. Backends return false when the
        /// model or runtime is unsupported.
        prepareAbsoluteEmbeddings: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimePrepareAbsoluteEmbeddingsRequest) anyerror!bool = null,
        /// Execute the decoder input embedding step for absolute-position
        /// models from backend-owned embedding tables: gather token and
        /// position rows by id and return their sum as a backend tensor with
        /// shape [1, hidden_size].
        embedAbsolutePosition: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeEmbedAbsolutePositionRequest) anyerror!?CT = null,
        /// Upload layer-norm parameters into a backend-owned whole-token
        /// decode runtime. `slot` is backend-defined but stable for the life
        /// of the prepared runtime.
        prepareLayerNorm: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimePrepareLayerNormRequest) anyerror!bool = null,
        /// Report whether a layer-norm slot with the requested shape is
        /// already resident. This lets architecture warmup paths avoid
        /// reloading model weights merely to rediscover prepared state.
        layerNormSlotPrepared: ?*const fn (ctx: *anyopaque, slot: usize, hidden_size: usize) bool = null,
        /// Reuse or prepare a backend-owned graph/runtime layer-norm slot
        /// without exposing backend slot allocation policy to graph executors.
        ensureLayerNormSlot: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeEnsureLayerNormSlotRequest) anyerror!?usize = null,
        /// Apply a previously prepared layer norm from the backend-owned
        /// whole-token runtime and return a [1, hidden_size] tensor.
        applyLayerNorm: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLayerNormRequest) anyerror!?CT = null,
        /// Upload RMS-norm parameters into a backend-owned whole-token
        /// decode runtime. `slot` is backend-defined but stable for the life
        /// of the prepared runtime.
        prepareRmsNorm: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimePrepareRmsNormRequest) anyerror!bool = null,
        /// Reuse or prepare a backend-owned graph/runtime RMS-norm slot
        /// without exposing backend slot allocation policy to graph executors.
        ensureRmsNormSlot: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeEnsureRmsNormSlotRequest) anyerror!?usize = null,
        /// Apply a previously prepared RMS norm from the backend-owned
        /// whole-token runtime and return a [1, hidden_size] tensor.
        applyRmsNorm: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyRmsNormRequest) anyerror!?CT = null,
        /// Apply a prepared layer norm slot followed by a prepared linear
        /// slot inside one backend-owned whole-token submission and return a
        /// [1, out_dim] tensor.
        applyLayerNormLinear: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLayerNormLinearRequest) anyerror!?CT = null,
        /// Apply a prepared layer norm slot followed by a prepared linear
        /// argmax slot inside one backend-owned whole-token submission.
        applyLayerNormLinearArgmax: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLayerNormLinearArgmaxRequest) anyerror!?usize = null,
        /// Apply a prepared layer norm slot followed by a prepared linear
        /// slot inside one backend-owned whole-token submission and sample a
        /// token from the resulting last-row logits using a penalty-free
        /// sampling config.
        applyLayerNormLinearSample: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLayerNormLinearSampleRequest) anyerror!?usize = null,
        /// Apply a prepared RMS norm slot followed by a prepared linear
        /// slot inside one backend-owned whole-token submission and return a
        /// [1, out_dim] tensor.
        applyRmsNormLinear: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyRmsNormLinearRequest) anyerror!?CT = null,
        /// Apply a prepared RMS norm slot followed by a prepared linear
        /// argmax slot inside one backend-owned whole-token submission.
        applyRmsNormLinearArgmax: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyRmsNormLinearArgmaxRequest) anyerror!?usize = null,
        /// Apply a prepared RMS norm slot followed by a prepared linear
        /// slot inside one backend-owned whole-token submission and sample a
        /// token from the resulting last-row logits using a penalty-free
        /// sampling config.
        applyRmsNormLinearSample: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyRmsNormLinearSampleRequest) anyerror!?usize = null,
        /// Sample a token from the full logits left resident in the backend's
        /// sample-logits buffer by the most recent decode frame's fused
        /// lm-head tail.
        sampleResidentLogits: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeSampleResidentLogitsRequest) anyerror!?usize = null,
        /// Preflight the exact resident-logits sampling contract. Backends
        /// must return false before a decode frame is submitted when any
        /// requested transform cannot be honored exactly.
        residentLogitsSamplingSupported: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeSampleResidentLogitsRequest) bool = null,
        /// Upload dense linear parameters into a backend-owned whole-token
        /// runtime slot. Weight shape is [out_dim, in_dim], bias shape is
        /// [out_dim].
        prepareLinear: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimePrepareLinearRequest) anyerror!bool = null,
        /// Report whether a linear slot with the requested shape is already
        /// resident. Backends that do not expose resident slots leave this
        /// null and callers perform ordinary preparation.
        linearSlotPrepared: ?*const fn (ctx: *anyopaque, slot: usize, in_dim: usize, out_dim: usize) bool = null,
        /// The binding generation of a resident slot (`prepared_binding`
        /// kind: 1 linear, 2 layer norm), 0 when the slot holds nothing
        /// live. A slot keeps its generation until it is rebound or
        /// retired, so a caller that remembered a slot from `ensure*Slot`
        /// may reuse it while the generation is unchanged.
        preparedSlotGeneration: ?*const fn (ctx: *anyopaque, kind: u32, slot: usize) u64 = null,
        /// Reuse or prepare a backend-owned graph/runtime dense linear slot
        /// without exposing backend slot allocation policy to graph executors.
        ensureLinearSlot: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeEnsureLinearSlotRequest) anyerror!?usize = null,
        /// Apply a previously prepared dense linear slot to a [1, in_dim]
        /// input and return a [1, out_dim] tensor.
        applyLinear: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearRequest) anyerror!?CT = null,
        /// Apply a prepared linear slot, residual add, and prepared layer norm.
        applyLinearLayerNorm: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearLayerNormRequest) anyerror!?CT = null,
        /// Apply a prepared two-linear FFN, residual add, and prepared layer norm.
        applyFfnLayerNorm: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyFfnLayerNormRequest) anyerror!?CT = null,
        /// Apply a previously prepared dense linear slot to a [1, in_dim]
        /// input and return the argmax token id without materializing full
        /// logits back through the generic path.
        applyLinearArgmax: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearArgmaxRequest) anyerror!?usize = null,
        /// Apply two previously prepared linear slots to the same [1, in_dim]
        /// input and return both [1, out_dim] outputs.
        applyLinearPair: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearPairRequest) anyerror!?LinearNoBiasPairResult = null,
        /// Apply three previously prepared q/k/v linear slots to the same
        /// input and return all projected outputs.
        applyLinearQkv: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearQkvRequest) anyerror!?LinearNoBiasTripleResult = null,
        applyLinearQkvInto: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearQkvRequest, k_out: CT, v_out: CT) anyerror!?CT = null,
        applyLinearKvInto: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyLinearQkvRequest, key: CT, value: CT) anyerror!bool = null,
        beginPlannedComputeScope: ?*const fn (ctx: *anyopaque) anyerror!bool = null,
        endPlannedComputeScope: ?*const fn (ctx: *anyopaque) void = null,
        setParallelRowKernels: ?*const fn (ctx: *anyopaque, enabled: bool) void = null,
        setRowInvariantKernels: ?*const fn (ctx: *anyopaque, enabled: bool) void = null,
        setPrefillVisibleSpans: ?*const fn (ctx: *anyopaque, spans: []const [2]u32) bool = null,
        streamFrame: ?*const fn (ctx: *anyopaque) void = null,
        streamFrameAhead: ?*const fn (ctx: *anyopaque) void = null,
        wake: ?*const fn (ctx: *anyopaque) void = null,
        stageReadback: ?*const fn (ctx: *anyopaque, tensor: CT) void = null,
        /// Copy the first value of `tensor` into mapped token slot `slot`
        /// inside the open frame. False when the frame cannot carry it.
        stageToken: ?*const fn (ctx: *anyopaque, tensor: CT, slot: usize) bool = null,
        /// The value a finished frame staged into `slot`.
        stagedToken: ?*const fn (ctx: *anyopaque, slot: usize) ?f32 = null,
        /// Apply an activation inside the backend-owned decoder runtime.
        applyActivation: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyActivationRequest) anyerror!?CT = null,
        /// Apply tanh-approx GELU backward inside the backend runtime:
        /// output = upstream_grad * d/dx(gelu(input)).
        applyGeluBackward: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyGeluBackwardRequest) anyerror!?CT = null,
        /// Execute the hot DeBERTa FFN backward strip as one backend runtime
        /// unit while returning each graph-visible intermediate.
        ffnGeluBackwardChain: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeFfnGeluBackwardChainRequest) anyerror!?DecoderRuntimeFfnGeluBackwardChainResult = null,
        /// Execute the rank-1 DeBERTa FFN backward strip while returning only
        /// the first branch and final output nodes that remain graph-visible.
        ffnGeluBackwardOutput: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeFfnGeluBackwardChainRequest) anyerror!?DecoderRuntimeFfnGeluBackwardOutputResult = null,
        /// Explicit opt-in prevents legacy hooks from ignoring assigned targets.
        assigned_outputs: packed struct {
            add_scale: bool = false,
            scaled_add_scale: bool = false,
            multiply_add: bool = false,
            multiply_add2: bool = false,
        } = .{},
        /// Apply elementwise add inside the backend-owned decoder runtime.
        applyAdd: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyAddRequest) anyerror!?CT = null,
        /// Apply scaled elementwise add inside the backend-owned decoder runtime.
        applyAddScale: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyAddScaleRequest) anyerror!?CT = null,
        /// Apply `(lhs * lhs_scale + rhs) * output_scale` inside the backend runtime.
        applyScaledAddScale: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyScaledAddScaleRequest) anyerror!?CT = null,
        /// Apply `lhs * rhs + addend` inside the backend runtime.
        applyMultiplyAdd: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyMultiplyAddRequest) anyerror!?CT = null,
        /// Apply `lhs0 * rhs0 + lhs1 * rhs1` inside the backend runtime.
        applyMultiplyAdd2: ?*const fn (ctx: *anyopaque, request: *const DecoderRuntimeApplyMultiplyAdd2Request) anyerror!?CT = null,
    };

    pub const ReplayRegion = struct {
        requested: ?*const fn (ctx: *anyopaque) bool = null,
        captureBegin: ?*const fn (ctx: *anyopaque, label: []const u8) anyerror!bool = null,
        prepareDecodeScalars: ?*const fn (ctx: *anyopaque, position_offset: usize, query_position_offset: usize, kv_seq_len: usize, total_sequence_len: usize, kv_position_offset: usize) anyerror!bool = null,
        traceTensor: ?*const fn (ctx: *anyopaque, label: []const u8, tensor: CT) anyerror!void = null,
        registerFinalHiddenReplayBoundary: ?*const fn (ctx: *anyopaque, input: CT, output: CT) anyerror!void = null,
        registerFinalHiddenReplayInput: ?*const fn (ctx: *anyopaque, input: CT) anyerror!void = null,
        registerFinalHiddenReplayAuxInput: ?*const fn (ctx: *anyopaque, input: CT) anyerror!void = null,
        prepareFinalHiddenReplayInput: ?*const fn (ctx: *anyopaque, label: []const u8, input: CT, kv_seq_len: usize) anyerror!?CT = null,
        prepareGreedyTokenReplayInput: ?*const fn (ctx: *anyopaque, label: []const u8, input: CT, kv_seq_len: usize) anyerror!?CT = null,
        prepareFinalHiddenReplayAuxInput: ?*const fn (ctx: *anyopaque, input: CT) anyerror!?CT = null,
        replayFinalHidden: ?*const fn (ctx: *anyopaque, input: CT) anyerror!?CT = null,
        replayFinalHiddenDiscard: ?*const fn (ctx: *anyopaque, input: CT) anyerror!bool = null,
        captureEnd: ?*const fn (ctx: *anyopaque, replay: bool) anyerror!void = null,
        deviceWarmup: ?*const fn (ctx: *anyopaque, bytes: usize, iterations: usize) anyerror!bool = null,
    };

    pub const RelativeEncoderRegion = struct {
        /// DeBERTa-v3 embedding block: word lookup + row LayerNorm + attention-mask multiply.
        /// Backends may return null to use the generic embedding/layernorm/multiply path.
        embeddings: ?*const fn (ctx: *anyopaque, request: *const DebertaEmbeddingsRequest) anyerror!?CT = null,
        /// Versioned training attention with source query-and-key masking,
        /// compact relative buckets, and counter-based probability dropout.
        /// The integer control tensor is a physical i32 leaf. These operations
        /// must not fall back to the inference attention mask or host execution.
        trainingAttention: ?*const fn (ctx: *anyopaque, qkv: CT, relative: CT, control_i32: CT, attrs: ml.graph.DebertaTrainingAttentionAttrs, control: ?InferenceExecutionControl) anyerror!CT = null,
        trainingAttentionBackward: ?*const fn (ctx: *anyopaque, qkv: CT, relative: CT, control_i32: CT, dO: CT, attrs: ml.graph.DebertaTrainingAttentionAttrs, control: ?InferenceExecutionControl) anyerror!CT = null,
        /// Build/cache a backend-owned GLiNER DeBERTa encoder frame plan.
        /// This prepares model-specific encoder block metadata without
        /// executing the frame.
        planFrame: ?*const fn (ctx: *anyopaque, request: *const DebertaEncoderFramePlanRequest) anyerror!bool = null,
        /// Normalize and gather the model-scoped DeBERTa relative embedding
        /// table. Backends may retain this immutable result across requests.
        relativeEmbeddings: ?*const fn (ctx: *anyopaque, request: *const DebertaRelativeEmbeddingRequest) anyerror!?CT = null,
        /// Execute one GLiNER DeBERTa encoder layer from a previously
        /// prepared backend-owned slot layout. Backends return null when the
        /// shape/path should use the ordinary eager ops.
        layer: ?*const fn (ctx: *anyopaque, request: *const DebertaEncoderLayerRequest) anyerror!?CT = null,
    };

    pub const ProjectionInputRetention = enum { transient, provider_backing };

    pub const SequenceProjectionRegion = struct {
        partitionedLinear: ?*const fn (ctx: *anyopaque, request: *const PartitionedProjection) anyerror!?CT = null,
        retireInput: ?*const fn (ctx: *anyopaque, tensor: CT, retention: ProjectionInputRetention) void = null,
        /// Null hook retains legacy unfold policy. A present false decision
        /// declines before dense-slot preparation or any numerical submission.
        unfold1dReady: ?*const fn (ctx: *anyopaque, request: *const Conv1dUnfoldRequest) anyerror!bool = null,
        /// Physical element width of the retained result of prepareCrossKv.
        /// A null value preserves the projection output's F32 storage.
        /// Physical bytes of a prepared cross K/V pair per layer. Null
        /// preserves the ordinary independent F32 allocation contract.
        crossKvPairReservationBytes: ?*const fn (ctx: *anyopaque, elements_per_plane: usize) anyerror!?usize = null,
        /// Immutable backend-preferred cross-attention cache; null preserves input precision.
        prepareCrossKv: ?*const fn (ctx: *anyopaque, k: CT, v: CT) anyerror!?LinearNoBiasPairResult = null,
        /// GLiNER-specific word embedding aggregation:
        /// takes the first encoder hidden row by a host words_mask into
        /// [batch * num_words, hidden_size].
        firstWordRows: ?*const fn (ctx: *anyopaque, request: *const GlinerWordEmbeddingsRequest) anyerror!?CT = null,
        /// GLiNER-specific CountLSTM GRU step plus skip connection:
        /// returns `gru(label_embeddings, pos0) + label_embeddings` as
        /// [num_labels, hidden_size].
        gruSummary: ?*const fn (ctx: *anyopaque, request: *const GlinerLabelGruCombinedRequest) anyerror!?CT = null,
        /// GLiNER span-head gather of start/end projected word rows, concat on
        /// the last dimension, and ReLU. Backends may fuse the full strip.
        gatherConcatRelu: ?*const fn (ctx: *anyopaque, request: *const GlinerGatherConcatReluRequest) anyerror!?CT = null,
        /// Florence-2 vision tail for spatial_avg_pool + temporal_avg_pool:
        /// apply final 2D/temporal embeddings on device and emit
        /// [batch * (height * width + 1), dim].
        spatialTemporalSources: ?*const fn (ctx: *anyopaque, tokens: CT, row_embed: CT, col_embed: CT, temporal_embed: ?CT, batch: usize, height: usize, width: usize, dim: usize) anyerror!?CT = null,
        /// Florence-2 image projection with backend-owned cached projection
        /// weight layout when the stored GGUF tensor is quantized.
        projectImageFeatures: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, vision_dim: usize, projection_dim: usize) anyerror!?CT = null,
    };

    pub const LocalRelativeDestination = struct {
        tensor: CT,
        first_row: usize,
        /// Independent causal windows over contiguous rows. Empty denotes one window.
        segments: []const usize = &.{},
    };

    pub const AudioAttentionRegion = struct {
        localRelativeInto: ?*const fn (ctx: *anyopaque, q: CT, k: CT, v: CT, rel: CT, q_dim_scales: CT, valid: CT, params: Gemma4AudioLocalAttentionParams, destination: LocalRelativeDestination, control: ?InferenceExecutionControl) anyerror!bool = null,
        packedLocalRelative: ?*const fn (ctx: *anyopaque, q: CT, k: CT, v: CT, rel: CT, q_dim_scales: CT, valid: CT, params: Gemma4AudioLocalAttentionParams) anyerror!?CT = null,
    };

    /// Admission, cancellation and publication for composite audio execution.
    pub const GroupedAudioGeometry = struct {
        recipe: *const @import("../execution/audio_schedule.zig").AudioRecipe,
        segments: []const usize,
        rows: usize,
    };

    pub const AudioWorkspaceDeclaration = @import("../execution/audio_schedule.zig").WorkspaceDeclaration;

    pub const AudioDispatch = struct {
        cleanup: @import("../execution/cleanup_context.zig").Context = .{},
        control: ?InferenceExecutionControl = null,
        defer_arena: bool = false,
        geometry: ?GroupedAudioGeometry = null,
        workspace: ?AudioWorkspaceDeclaration = null,
    };

    pub const AudioWorkspaceChoice = union(enum) {
        compile,
        observe,
        declared: AudioWorkspaceDeclaration,
    };

    pub const AudioExecutionRegion = struct {
        workspaceChoice: ?*const fn (ctx: *anyopaque, recipe: @import("../execution/audio_schedule.zig").AudioRecipe) anyerror!AudioWorkspaceChoice = null,
        /// Exact pre-submission scratch bytes, or null for an unsupported schedule.
        workspaceBytes: ?*const fn (ctx: *anyopaque, physical: @import("../execution/grouped_audio_block.zig").Physical) anyerror!?usize = null,
        setControl: ?*const fn (ctx: *anyopaque, control: ?InferenceExecutionControl) ?InferenceExecutionControl = null,
        storage: ?*const fn (ctx: *anyopaque, begin: bool) anyerror!bool = null,
        /// run submits work synchronously. Input handles are borrowed for the
        /// callback and its returned output must own an independent handle.
        execute: ?*const fn (ctx: *anyopaque, key: u64, inputs: []const CT, context: *anyopaque, run: *const fn (*anyopaque, []const CT) anyerror!CT, dispatch: AudioDispatch) anyerror!?CT = null,
    };

    pub const TokenSelectionRegion = struct {
        readLogitsStats: ?*const fn (ctx: *anyopaque, slot: usize, out: *WhisperLogitsStatsRaw) bool = null,
        writeGrammar: ?*const fn (ctx: *anyopaque, state: *const WhisperGrammarState) bool = null,
    };

    pub const VisionRegion = struct {
        setWorkspace: ?*const fn (ctx: *anyopaque, spec: ?VisionWorkspaceSpec) anyerror!bool = null,
        requireWorkspace: ?*const fn (ctx: *anyopaque, required: bool) bool = null,
        tryUnmaskedRetrieval: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!?CT = null,
        /// Complete official EmbeddingGemma2 HF vision encoder. The input and
        /// output are token-major F32 `[sequence, 768]`. A backend may decline
        /// before queueing work; errors after submission must propagate.
        encoderTower: ?*const fn (ctx: *anyopaque, input: CT, sequence: usize, grid_x: usize, grid_y: usize, batch: usize, control: ?InferenceExecutionControl) anyerror!?CT = null,
        sourceGeometry: ?*const fn (ctx: *anyopaque) SourceVisionGeometry = null,
        sourceEncoderTower: ?*const fn (ctx: *anyopaque, input: CT, sequence: usize, source_sequence: usize, grid_x: usize, grid_y: usize, batch: usize, control: ?InferenceExecutionControl) anyerror!?CT = null,
        /// Exact Pillow RGB8 resize and official 16x16 patch packing. Returns
        /// F32 `[patch_count, 768]` scaled pixels; decline before queueing work.
        imagePatches: ?*const fn (ctx: *anyopaque, rgb: []const u8, width: u32, height: u32, stride: usize, target_width: u32, target_height: u32) anyerror!?CT = null,
        /// Same preparation, written into caller-owned F32 patch rows. A
        /// decline occurs before any write to the destination.
        imagePatchesInto: ?*const fn (ctx: *anyopaque, destination: CT, row_offset: usize, rgb: []const u8, width: u32, height: u32, stride: usize, target_width: u32, target_height: u32) anyerror!bool = null,
    };

    pub const SpeculativeRegion = struct {
        /// Gemma4 MTP preprojection helper. Backends may fuse the target
        /// embedding/activation concat with pre_projection.weight; callers
        /// fall back to concat + linear when unsupported.
        preproject: ?*const fn (ctx: *anyopaque, request: *const Gemma4MtpPreprojectRequest) anyerror!?CT = null,
        /// Gemma4 pure-greedy MTP verification helper. Backends may combine
        /// hidden-to-LM-head argmax with draft comparison and commit metadata;
        /// callers fall back to the portable verifier when unsupported.
        verifyCommit: ?*const fn (ctx: *anyopaque, request: *const Gemma4MtpVerifyCommitRequest) anyerror!?Gemma4MtpVerifyCommitResult = null,
    };

    pub const SequenceEncoderRegion = struct {
        /// Execute one NomicBERT encoder layer from a previously prepared
        /// backend-owned slot layout. Backends return null when the shape/path
        /// should use the ordinary eager attention + SwiGLU sequence.
        rotaryLayer: ?*const fn (ctx: *anyopaque, request: *const NomicBertEncoderLayerRequest) anyerror!?CT = null,
    };

    pub const ActionScoringRegion = struct {
        features: ?*const fn (ctx: *anyopaque, request: *const LayaActionFeaturesRequest) anyerror!CT = null,
    };

    pub const WindowAttentionRegion = struct {
        /// ModernBERT training attention over packed [Q;K;V] with an i32
        /// range/position control; linear storage, replayed backward
        /// returning packed [dQ;dK;dV]. See ops/range_attention_reference.zig.
        trainingForward: ?*const fn (ctx: *anyopaque, qkv: CT, control_i32: CT, attrs: ml.graph.ModernBertTrainingAttentionAttrs, control: ?InferenceExecutionControl) anyerror!CT = null,
        trainingBackward: ?*const fn (ctx: *anyopaque, qkv: CT, control_i32: CT, dO: CT, attrs: ml.graph.ModernBertTrainingAttentionAttrs, control: ?InferenceExecutionControl) anyerror!CT = null,
    };

    pub const ResidualOperation = union(enum) {
        add: struct { lhs: CT, rhs: CT },
        scale: struct { input: CT, scalar: CT },
        add_scale: struct { lhs: CT, rhs: CT, scalar: CT },
    };

    pub const VTable = struct {
        mergeRelativeAttentionF32: ?*const fn (ctx: *anyopaque, previous: RelativeAttentionState, next: RelativeAttentionState, heads: u32, queries: u32, dim: u32) anyerror!?RelativeAttentionState = null,
        relativeScoreSoftmaxF32: ?*const fn (ctx: *anyopaque, content: CT, relative: CT, rows: RelativeScoreRows, scale: f32, publish_mass: bool) anyerror!?RelativeScoreSoftmax = null,
        /// `relativeScoreSoftmaxF32` without the mass: one tensor, so a plan
        /// can defer it instead of ending its segment.
        relativeScoreProbabilitiesF32: ?*const fn (ctx: *anyopaque, content: CT, relative: CT, rows: RelativeScoreRows, scale: f32) anyerror!?CT = null,
        /// Semantic residual publication; omitted by native providers to retain
        /// their existing tuned add/scale operations.
        residual: ?*const fn (ctx: *anyopaque, request: ResidualOperation) anyerror!CT = null,
        regions: Regions = .{},
        /// The table of a wrapper (a plan) over another backend: it reports
        /// that backend's kind, but `ptr` is the wrapper's.
        wraps: bool = false,
        backendKind: *const fn (ctx: *anyopaque) BackendKind,
        backendTraits: ?*const fn (ctx: *anyopaque) BackendTraits = null,
        kernels: ?*const KernelBackend = null,
        deinitBackend: *const fn (ctx: *anyopaque) void,
        freeTensor: *const fn (ctx: *anyopaque, tensor: CT) void,
        /// Cold final-owner cleanup only. The borrowed epoch is valid during
        /// this callback; an asynchronous payload owner must retain its own pin.
        cold_cleanup_services: ?*const ColdCleanupServices = null,
        /// Optional backend-provided device-write hook installer. CUDA and
        /// Metal use this when the storage config matches their device KV
        /// fast paths; backends without a device KV implementation leave it
        /// null.
        provisionKvDeviceWriteHook: ?*const fn (ctx: *anyopaque, storage: *runtime.kv.storage_runtime.KvStorageRuntime) anyerror!void = null,

        /// Read immutable scalar inference metadata from resident model
        /// storage. Implementations may cache both values and missing names.
        immutableResidentScalarF32: ?*const fn (ctx: *anyopaque, name: []const u8) anyerror!ImmutableScalarF32Lookup = null,

        /// Target-owned retirement of complete charges retained by physical
        /// output backings. Numerical ptr/table identity remains unchanged.
        resource_retirement_services: ?*const @import("../execution/resource_retirement.zig").Services = null,

        /// Backend-owned numerical operation exclusion. This never replaces
        /// numerical callbacks or borrows an unrelated Session's model gate.
        operation_services: ?*const @import("../execution/backend_operation.zig").Services = null,

        /// Optional request boundary for shared backend implementations.
        beginRequest: ?*const fn (ctx: *anyopaque) anyerror!void = null,

        /// Optional accessor for the backend's stored Io.  Free functions that
        /// receive a `*const ComputeBackend` (rerank_api, kv compaction, etc.)
        /// can call `cb.getIo()` to fetch the runtime's Io and dispatch
        /// parallel work through it instead of the void *Sync escape hatches.
        /// Backends constructed without an Io return null; `getIo` itself may
        /// also be null for backends that have no notion of an Io.
        getIo: ?*const fn (ctx: *anyopaque) ?std.Io = null,

        /// Changes only the tag applied to subsequent physical dispatches.
        /// Capture ownership and snapshot export remain provider/session APIs.
        workloadProfileSetRegime: ?*const fn (ctx: *anyopaque, regime: WorkloadRegime) anyerror!void = null,

        /// Reserve backend-owned graph-plan scratch/storage slots before a
        /// partition executes. Metal maps these to persistent MTLBuffer slots.
        reserveGraphPlanSlots: ?*const fn (ctx: *anyopaque, slots: []const GraphPlanSlot) anyerror!bool = null,

        cumulativeSum: ?*const fn (ctx: *anyopaque, tensor: CT, axis: u8, exclusive: bool, reverse: bool) anyerror!?CT = null,
        convertDType: ?*const fn (ctx: *anyopaque, tensor: CT, target: GraphDType) anyerror!?CT = null,
        roundBf16F32: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!?CT = null,
        roundOwnedBf16F32: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!bool = null,
        sourceScalarStorage: ?*const fn (ctx: *anyopaque, program: SourceScalarProgram) SourceScalarStorage = null,
        bf16SourceOperation: ?*const fn (ctx: *anyopaque, request: *const Bf16SourceOperation) anyerror!?CT = null,
        /// `Bf16SourceOperation.linear` as its own entry, so a plan can record
        /// it. It always allocates its result: `output` must be null.
        bf16SourceLinear: ?*const fn (ctx: *anyopaque, request: *const Bf16SourceLinear) anyerror!?CT = null,
        wideRowSoftmax: ?*const fn (ctx: *anyopaque, request: *const WideRowSoftmaxRequest) anyerror!?CT = null,
        recordLossGradient: ?*const fn (ctx: *anyopaque, request: *const record_loss_math.Request) anyerror!void = null,
        listwiseLossGradient: ?*const fn (ctx: *anyopaque, request: *const listwise_loss_math.Request) anyerror!void = null,
        consistencyLossGradient: ?*const fn (ctx: *anyopaque, request: *const consistency_loss_math.Request) anyerror!void = null,
        elementwiseLossGradient: ?*const fn (ctx: *anyopaque, request: *const elementwise_loss_math.Request) anyerror!void = null,

        /// Look up an immutable, backend-owned weight tensor. Repeated lookups
        /// share a handle; unreleased handles are reclaimed at backend teardown.
        /// A caller may release its lookup early with free (once per lookup),
        /// but must not consume/mutate the weight or use that reference afterward.
        /// CUDA may retain resident handles until backend teardown regardless.
        getWeight: *const fn (ctx: *anyopaque, name: []const u8) anyerror!CT,
        /// Acquire a distinct, caller-owned handle to an immutable weight.
        /// Unlike getWeight, handle identity is never shared with another live
        /// acquisition. Free exactly once; the backend must outlive the handle.
        /// Storage may still be borrowed from the model or backend cache.
        acquireWeight: *const fn (ctx: *anyopaque, name: []const u8) anyerror!CT,
        /// Look up an immutable weight for row gathers. Backends may skip
        /// matrix-specific packing; use only with embedding lookup operations.
        /// Handles may be shared: free once per lookup. Defaults to getWeight.
        getEmbeddingWeight: ?*const fn (ctx: *anyopaque, name: []const u8) anyerror!CT = null,
        prefetchWeightHint: *const fn (ctx: *anyopaque, name: []const u8, hint: u32) void,
        drainPrefetchBudget: *const fn (ctx: *anyopaque, max_items: usize) void,
        debugProfileCheckpoint: ?*const fn (ctx: *anyopaque, label: []const u8, layer: usize) void = null,
        trainingRuntimeStats: ?*const fn (ctx: *anyopaque) TrainingRuntimeStats = null,

        /// Embedding table lookup: weight[ids[i]] for each i. Returns [total, dim].
        embeddingLookup: *const fn (ctx: *anyopaque, weight: CT, ids: []const i64, total: usize, dim: usize) anyerror!CT,

        /// Embedding table lookup with an output scale fused into the backend gather.
        /// Backends may return null to use embeddingLookup plus a scalar multiply.
        embeddingLookupScaled: ?*const fn (ctx: *anyopaque, weight: CT, ids: []const i64, total: usize, dim: usize, scale: f32) anyerror!?CT = null,

        /// Embedding table lookup where the ids already live in a backend tensor.
        /// Backends may return null to use the host-id embedding path.
        embeddingLookupTensor: ?*const fn (ctx: *anyopaque, weight: CT, ids: CT, total: usize, dim: usize) anyerror!?CT = null,

        /// Tensor-id embedding table lookup with an output scale fused into the
        /// backend gather. Backends may return null to use the generic fallback.
        embeddingLookupTensorScaled: ?*const fn (ctx: *anyopaque, weight: CT, ids: CT, total: usize, dim: usize, scale: f32) anyerror!?CT = null,

        /// Tensor-id embedding lookup fused with `embedding * lhs_scale + rhs * rhs_scale`.
        /// Backends may return null to use embeddingLookupTensor plus weighted add.
        addWeightedEmbeddingTensor: ?*const fn (ctx: *anyopaque, weight: CT, ids: CT, rhs: CT, total: usize, dim: usize, lhs_scale: f32, rhs_scale: f32) anyerror!?CT = null,

        /// PLE vector construction fused as `embedding(ids) * lhs_scale + rms_norm(input) * rhs_scale`.
        /// `input` is [total, num_groups * group_dim], and `norm_weight` is [group_dim].
        rmsNormAddWeightedEmbeddingTensor: ?*const fn (ctx: *anyopaque, input: CT, norm_weight: CT, embedding_weight: CT, ids: CT, total: usize, num_groups: usize, group_dim: usize, eps: f32, lhs_scale: f32, rhs_scale: f32) anyerror!?CT = null,

        /// Gather rows from a [total, dim] tensor along axis 0.
        takeRows: ?*const fn (ctx: *anyopaque, request: *const TakeRowsRequest) anyerror!?CT = null,

        // Optional backend hint: prefer dense mirrors for eager-path quantized
        // linears (set by architectures whose eager weights are hot GEMMs, e.g.
        // the GLiNER span head). No-op on backends without the concept.
        preferEagerQuantMirrors: ?*const fn (ctx: *anyopaque, enabled: bool) void = null,

        /// Y = X @ W^T + bias. X:[rows, in_dim], W:[out_dim, in_dim], bias:[out_dim] → Y:[rows, out_dim]
        linear: *const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!CT,

        /// Y = quick_gelu(X @ W^T + bias). Backends may fuse projection,
        /// bias, and activation; callers fall back to linear + quickGelu.
        linearQuickGelu: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,

        /// Y = relu(X @ W^T + bias). Backends may fuse projection,
        /// bias, and activation; callers fall back to linear + relu.
        linearRelu: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,

        /// Two-layer dense MLP: activation(X @ W1^T + b1) @ W2^T + b2.
        /// Backends may fuse scheduling and residency; callers fall back to
        /// linear + activation + linear.
        denseMlp2: ?*const fn (ctx: *anyopaque, request: *const DenseMlp2Request) anyerror!?CT = null,

        /// DeBERTa FFN block: activation(X @ W1^T + b1) @ W2^T + b2,
        /// residual add, then LayerNorm. Backends may keep the entire strip
        /// resident; callers fall back to the generic ops sequence.
        denseFfnLayerNorm: ?*const fn (ctx: *anyopaque, request: *const DenseFfnLayerNormRequest) anyerror!?CT = null,

        /// Dense projection, residual add, then LayerNorm. Used by DeBERTa
        /// attention output blocks to keep the dense+norm strip resident.
        denseLinearLayerNorm: ?*const fn (ctx: *anyopaque, request: *const DenseLinearLayerNormRequest) anyerror!?CT = null,

        /// Y = gelu(X @ W^T + bias). Backends may fuse projection,
        /// bias, and activation; callers fall back to linear + gelu.
        linearGelu: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,
        /// `geluExact(x · wᵀ + bias)` in one operation; a plan fusion of
        /// `linear` and `geluExact` (`plan/traits.zig`), null to decline.
        linearGeluExact: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,
        /// `(x · wᵀ + bias) + residual` in one operation; a plan fusion of
        /// `linear` and an `add` whose first operand is the projection.
        linearResidual: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize, residual: CT) anyerror!?CT = null,
        /// `silu(x · wᵀ + bias)` in one operation.
        linearSilu: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,
        /// `(x · wᵀ + bias) * scale` in one operation.
        linearScaled: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize, scale: f32) anyerror!?CT = null,

        /// Y = X @ W^T + bias + residual. Backends may fuse projection,
        /// bias, and residual add; callers fall back to linear + add.
        linearAdd: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, residual: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,

        /// Y = X * scale. Backends may keep scalar multiplies on device;
        /// callers fall back to creating a broadcast scalar tensor.
        multiplyScalar: ?*const fn (ctx: *anyopaque, input: CT, scale: f32) anyerror!?CT = null,

        /// Y = clamp(X, min, max) with scalar bounds; either bound may be
        /// absent. Callers fall back to a host clamp.
        clampScalar: ?*const fn (ctx: *anyopaque, input: CT, min_value: ?f32, max_value: ?f32) anyerror!?CT = null,

        /// Gated linear unit over the last dim: X is `[rows, 2 * dim]` and
        /// Y[r, c] = X[r, c] * sigmoid(X[r, dim + c]).
        gluRows: ?*const fn (ctx: *anyopaque, input: CT, rows: usize, dim: usize) anyerror!?CT = null,

        /// Depthwise causal conv1d over `[rows, dim]` with a `[kernel_size, dim]`
        /// weight and `kernel_size - 1` implicit left padding.
        depthwiseCausalConv1d: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, dim: usize, kernel_size: usize) anyerror!?CT = null,
        /// The Conformer convolution core on time-major rows: a GLU over the
        /// halves of `[rows, 2 * dim]`, a centered depthwise convolution
        /// (`weight [dim, kernel_size]`, `bias [dim]`) and SiLU.
        gatedDepthwiseSilu: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, rows: usize, dim: usize, kernel_size: usize) anyerror!?CT = null,
        /// `DepthwiseGatedDeltaRequest`: zero-state recurrences over packed
        /// sequences, optionally with the output projection and residual.
        /// Null when the backend lacks the kernels for the geometry.
        depthwiseGatedDelta: ?*const fn (ctx: *anyopaque, request: *const DepthwiseGatedDeltaRequest) anyerror!?CT = null,
        /// `GatedDeltaStepRequest`: a step that carries its states in place.
        gatedDeltaStep: ?*const fn (ctx: *anyopaque, request: *const GatedDeltaStepRequest) anyerror!?CT = null,

        /// `[channels, time_steps, freq_bins]` -> `[time_steps, freq_bins * channels]`
        /// (the Gemma 4 audio conv-stack flatten).
        flattenChannelsTimeFreq: ?*const fn (ctx: *anyopaque, input: CT, time_steps: usize, freq_bins: usize, channels: usize) anyerror!?CT = null,

        /// Layer norm over the channel axis of `[channels, positions]` (biasless,
        /// per-channel weight) followed by relu.
        channelLayerNormRelu: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, channels: usize, positions: usize, eps: f32) anyerror!?CT = null,

        /// Gemma 4 audio conformer chunked local attention with relative
        /// position bias; see `Gemma4AudioLocalAttentionParams`.
        /// Starts has one exact F32 clip start index per row; no cross-clip taps.
        depthwiseCausalConv1dSegmented: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, starts: CT, rows: usize, dim: usize, kernel_size: usize) anyerror!?CT = null,
        rmsNormClamped: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, params: NormClampParams) anyerror!?CT = null,
        clippedLinear: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, params: ClippedLinearParams) anyerror!?CT = null,
        embeddingRotaryPrepare: ?*const fn (ctx: *anyopaque, spec: EmbeddingRotarySpec) anyerror!void = null,
        embeddingVisionNorm: ?*const fn (ctx: *anyopaque, input: CT, residual: ?CT, eps: f32, slot: usize) anyerror!?CT = null,
        embeddingVisionQKV: ?*const fn (ctx: *anyopaque, input: CT, layer: usize, params: VisionNormRopeParams) anyerror!?SplitLastDim3Result = null,
        embeddingVisionFFN: ?*const fn (ctx: *anyopaque, input: CT, layer: usize) anyerror!?CT = null,
        embeddingCompactVisibility: ?*const fn (ctx: *anyopaque, mask: []const i64, batch: usize, seq: usize, window: u32) anyerror!?EmbeddingCompactVisibility = null,
        embeddingModelVisibility: ?*const fn (ctx: *anyopaque, mask: []const i64, batch: usize, seq: usize, window: u32) anyerror!?EmbeddingModelVisibility = null,
        embeddingWorkspacePrepare: ?*const fn (ctx: *anyopaque, spec: EmbeddingWorkspaceSpec) anyerror!void = null,
        embeddingWorkspaceNorm: ?*const fn (ctx: *anyopaque, layer: usize, kind: EmbeddingModelWeight, input: CT, residual: ?CT, dim: usize, eps: f32, scale: f32) anyerror!?CT = null,
        maskedMeanSegments: ?*const fn (ctx: *anyopaque, input: CT, offsets: []const usize, width: usize) anyerror!?CT = null,
        /// `maskedMeanSegments` with its `items + 1` row bounds already on the
        /// device (I32), so a captured frame reads them as an input instead
        /// of copying host bounds inside the capture.
        maskedMeanSegmentsDevice: ?*const fn (ctx: *anyopaque, input: CT, offsets: CT, items: usize, width: usize) anyerror!?CT = null,
        maskedMeanBatch: ?*const fn (ctx: *anyopaque, input: CT, mask: ?[]const i64, batch: usize, sequence: usize, width: usize, dimensions: usize, normalize: bool) anyerror!?CT = null,
        embeddingComposeRows: ?*const fn (ctx: *anyopaque, wrappers: ?CT, media: CT, map: []const i32, width: usize) anyerror!?CT = null,
        embeddingMediaTemplate: ?*const fn (ctx: *anyopaque, key: u64, ids: ?[]const i64, mask: ?[]const i64) anyerror!?EmbeddingMediaTemplate = null,
        embeddingModelPrepare: ?*const fn (ctx: *anyopaque, layers: usize) anyerror!void = null,
        embeddingModelWeight: ?*const fn (ctx: *anyopaque, layer: usize, kind: EmbeddingModelWeight) ?CT = null,
        embeddingModelScalar: ?*const fn (ctx: *anyopaque, layer: usize) ?f32 = null,
        embeddingModelLinear: ?*const fn (ctx: *anyopaque, layer: usize, kind: EmbeddingModelProjection, input: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,
        audioNodeInto: ?*const fn (ctx: *anyopaque, node: *const anyopaque, values: []const ?CT, output: CT) anyerror!bool = null,
        audioPreparedLinear: ?*const fn (ctx: *anyopaque, request: *const AudioPreparedLinearRequest) anyerror!?CT = null,
        audioArenaView: ?*const fn (ctx: *anyopaque, arena: CT, offset: usize, bytes: usize, shape: [2]i32) anyerror!CT = null,
        audioPad: ?*const fn (ctx: *anyopaque, input: CT, p: AudioPadParams) anyerror!?CT = null,
        audioLogMelEnabled: ?*const fn (ctx: *anyopaque) bool = null,
        audioLogMel: ?*const fn (ctx: *anyopaque, pcm: CT, plan: CT, mask: CT, frames: usize, hop: usize, floor: f32) anyerror!?CT = null,
        audioBatchLayoutsEnabled: ?*const fn (ctx: *anyopaque) bool = null,
        audioFft512Enabled: ?*const fn (ctx: *anyopaque) bool = null,
        audioFft512: ?*const fn (ctx: *anyopaque, input: CT, twiddles: CT, frames: usize) anyerror!?CT = null,
        channelLayerNormReluBatch: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, batch: usize, channels: usize, positions: usize, eps: f32) anyerror!?CT = null,
        flattenChannelsTimeFreqBatch: ?*const fn (ctx: *anyopaque, input: CT, batch: usize, time: usize, freq: usize, channels: usize) anyerror!?CT = null,
        audioFrontend: ?*const fn (ctx: *anyopaque, input: CT, auxiliary: ?CT, params: AudioFrontendParams) anyerror!?CT = null,
        supportsLinearPackedNamed: ?*const fn (ctx: *anyopaque) bool = null,

        /// Y = X + value. Backends may keep scalar adds on device; callers
        /// fall back to host materialization or a broadcast scalar tensor.
        addScalar: ?*const fn (ctx: *anyopaque, input: CT, value: f32) anyerror!?CT = null,

        /// Y = silu(gate) * up. Backends may fuse the common gated-FFN
        /// activation/multiply pair; callers fall back to silu + multiply.
        siluMultiply: ?*const fn (ctx: *anyopaque, gate: CT, up: CT) anyerror!?CT = null,

        /// Y = activation(gate) * up for decoder-runtime activation kinds.
        /// Backends may fuse the common gated-FFN activation/multiply pair.
        /// Consume row-packed [gelu gate; up] without materializing either half.
        /// Optional bounded projection/GELU pipeline; avoids full packed FFN output.
        embeddingStreamedFFN: ?*const fn (ctx: *anyopaque, layer: usize, input: CT, rows: usize, hidden: usize, intermediate: usize) anyerror!?CT = null,
        embeddingGatedFFN: ?*const fn (ctx: *anyopaque, layer: usize, input: CT, rows: usize, hidden: usize, intermediate: usize) anyerror!?CT = null,
        /// One compact encoder layer's self-attention from its input rows:
        /// the layer's input norm, the packed Q/K/V projection, per-head RMS norm and rotary
        /// (query and key weighted, value unweighted), grouped attention over
        /// each row's device key range (`metadata`, the ranges of
        /// `SegmentAttentionGrouped`) and the output projection, with two-byte
        /// rows between them. `positions` holds one i32 position per row, or
        /// is null for row `r` at `r % sequence`. F32 rows in and out; null
        /// where the backend has no such route.
        embeddingCompactAttention: ?*const fn (ctx: *anyopaque, layer: usize, input: CT, positions: ?CT, metadata: CT, params: EmbeddingAttentionParams) anyerror!?CT = null,
        /// A layer's per-layer input block: `project(gelu(gate(hidden)) *
        /// norm(scale * slice(embeddings)))`, where `slice` is the layer's
        /// rows of the per-layer model projection and `norm` the per-layer
        /// projection norm. F32 rows in and out, the gated product in BF16;
        /// null where the backend has no such route.
        /// A compact encoder layer's feed-forward half from its input rows
        /// and its attention output: `r = input + norm(attention)` (the
        /// post-attention norm), then `r + norm(down(gelu(gate(n)) * up(n)))`
        /// with `n` the pre-feed-forward norm of `r` (the post-feed-forward
        /// norm outside). F32 rows in and out; null where the backend has no
        /// such route.
        embeddingFeedForwardBlock: ?*const fn (ctx: *anyopaque, layer: usize, input: CT, attention: CT, params: EmbeddingFeedForwardParams) anyerror!?CT = null,
        embeddingPerLayerInput: ?*const fn (ctx: *anyopaque, layer: usize, hidden: CT, embeddings: CT, params: EmbeddingPerLayerParams) anyerror!?CT = null,
        packedGeluMultiply: ?*const fn (ctx: *anyopaque, input: CT, rows: usize, width: usize) anyerror!?CT = null,
        activationMultiply: ?*const fn (ctx: *anyopaque, gate: CT, up: CT, activation: DecoderRuntimeActivationKind) anyerror!?CT = null,
        /// `clip(activation(clip(gate)) * clip(up))` with scalar bounds per
        /// operand and on the product (a clipped gated FFN's gate and up
        /// output clips and its down projection's input clip) in one pass.
        activationMultiplyBounded: ?*const fn (ctx: *anyopaque, request: *const ActivationMultiplyBoundedRequest) anyerror!?CT = null,

        /// Y = activation(gate) * sliceLastDim(source, start, stop).
        /// Backends may fuse Gemma4 per-layer input conditioning without
        /// materializing the sliced PLE vector.
        activationMultiplySliceLastDim: ?*const fn (ctx: *anyopaque, gate: CT, source: CT, start: usize, stop: usize, activation: DecoderRuntimeActivationKind) anyerror!?CT = null,

        /// Y = activation(input @ weight^T) * sliceLastDim(source, start, start + out_dim).
        /// Backends may fuse Gemma4 QAT PLE gate projection with its activation/slice multiply.
        linearNoBiasActivationSliceLastDim: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, source: CT, rows: usize, in_dim: usize, out_dim: usize, start: usize, activation: DecoderRuntimeActivationKind) anyerror!?CT = null,

        /// Y = activation(input @ gate_weight^T) * (input @ up_weight^T): a
        /// gated FFN's gate and up projections and their product as one
        /// stage (CUDA's one-row Q4_0 pair kernel the eager decode takes).
        /// Null declines.
        linearNoBiasPairActivation: ?*const fn (ctx: *anyopaque, input: CT, gate_weight: CT, up_weight: CT, rows: usize, in_dim: usize, out_dim: usize, activation: DecoderRuntimeActivationKind) anyerror!?CT = null,

        /// Y = (activation(input @ gate_weight^T) * rhs) @ proj_weight^T:
        /// a gated branch projected back (the plan's `gated-rhs-projection`
        /// rewrite of linearNoBias -> activationMultiply -> linearNoBias).
        /// `rhs` is [rows, mid_dim]. Backends may keep the product in a
        /// narrower intermediate; null declines.
        linearNoBiasActivationRhsProjection: ?*const fn (ctx: *anyopaque, input: CT, gate_weight: CT, rhs: CT, proj_weight: CT, rows: usize, in_dim: usize, mid_dim: usize, out_dim: usize, activation: DecoderRuntimeActivationKind) anyerror!?CT = null,

        /// Y = A * scalar[0] + B. The scalar scales the branch A before
        /// residual addition; it must not scale the residual B. Historical API
        /// name retained for existing callers and tuned native implementations.
        convPost: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, channel: ?CT, attrs: @import("ml").graph.node.ConvPostAttrs) anyerror!CT = null,
        channelResidual: ?*const fn (ctx: *anyopaque, input: CT, gate: CT, dims: [4]i64, attrs: @import("ml").graph.node.ChannelResidualAttrs) anyerror!CT = null,
        hardActivation: ?*const fn (ctx: *anyopaque, input: CT, attrs: @import("ml").graph.node.HardActivationAttrs) anyerror!CT = null,
        scalarResidual: ?*const fn (ctx: *anyopaque, a: CT, b: CT, scalar: CT, scale_first: bool) anyerror!?CT = null,
        addMultiplyScalarTensor: ?*const fn (ctx: *anyopaque, a: CT, b: CT, scalar: CT) anyerror!?CT = null,

        /// Y = A * scale_a + B * scale_b. Backends may fuse small PLE/residual
        /// combines without materializing scalar tensors or launching a
        /// follow-up scale kernel.
        addWeightedScalars: ?*const fn (ctx: *anyopaque, a: CT, b: CT, scale_a: f32, scale_b: f32) anyerror!?CT = null,

        /// Y = rms_norm(input, weight, dim, eps) * scalar[0] + residual.
        /// Backends may fuse Gemma-style post-norm residual epilogues.
        rmsNormAddMultiplyScalarTensor: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, residual: CT, scalar: CT, dim: usize, eps: f32) anyerror!?CT = null,

        /// Y = (residual + (rms_norm(input, weight) * norm_scale)) * output_scale.
        /// Scales are applied after normalization in this exact order; no FMA
        /// contraction or reassociation is permitted by this contract.
        rmsNormResidual: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, residual: CT, dim: usize, eps: f32, norm_scale: f32, output_scale: f32) anyerror!?CT = null,
        /// Immutable, bounded scalar metadata owned by the loaded model.
        modelScalarBounds: ?*const fn (ctx: *anyopaque, key: []const u8, value: ?[4]?f32) anyerror!?[4]?f32 = null,
        /// Y = silu(clamp(input, min_value, max_value)).
        clampSilu: ?*const fn (ctx: *anyopaque, input: CT, min_value: ?f32, max_value: ?f32) anyerror!?CT = null,

        /// Y = rms_norm(input, weight, dim, eps) + residual.
        /// Backends may fuse Gemma-style post-norm residual epilogues when no
        /// layer-output scale is present.
        rmsNormAddTensor: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, residual: CT, dim: usize, eps: f32) anyerror!?CT = null,

        /// Y = (rms_norm(input, weight, dim, eps) + residual) * scalar[0].
        /// Backends may fuse Gemma4 PLE/post-FFN residual output-scale epilogues.
        rmsNormAddOutputScaleTensor: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, residual: CT, scalar: CT, dim: usize, eps: f32) anyerror!?CT = null,
        /// One row's post-norm, residual add and the next pre-norm:
        /// first = residual + rmsNorm(input, post_weight), second =
        /// rmsNorm(first, pre_weight). Both are new tensors; null declines.
        rmsNormAddRmsNormTensor: ?*const fn (ctx: *anyopaque, input: CT, post_weight: CT, residual: CT, pre_weight: CT, dim: usize, eps: f32) anyerror!?LinearNoBiasPairResult = null,

        /// Y = rope(rms_norm_heads(input, weight, eps), ...), optionally scaled.
        /// Backends may fuse Gemma/Qwen Q/K head norm immediately followed by RoPE.
        rmsNormHeadsRope: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, total_dim: usize, head_dim: usize, rope_dim: usize, eps: f32, theta: f32, freq_scale: f32, position_offset: usize, seq_len: usize, consecutive_pairs: bool, scale: f32) anyerror!?CT = null,
        /// One token's Q, K and V head norms in one entry (`QkvHeadsNormRopeRequest`).
        rmsNormQkvHeadsRope: ?*const fn (ctx: *anyopaque, request: *const QkvHeadsNormRopeRequest) anyerror!?LinearNoBiasTripleResult = null,

        /// Applies three RMSNorm weights to the same input. Backends may share
        /// the denominator reduction used by parallel FFN/router branches.
        rmsNormTriple: ?*const fn (ctx: *anyopaque, input: CT, first_weight: CT, second_weight: CT, third_weight: CT, dim: usize, eps: f32) anyerror!?RmsNormTripleResult = null,

        /// Fuses the parallel-FFN post norms, branch add, final RMSNorm, and
        /// residual add used by Gemma 4 A4B decode.
        parallelFfnPostResidual: ?*const fn (ctx: *anyopaque, request: *const ParallelFfnPostResidualRequest) anyerror!?CT = null,

        /// Multi-stream hyper-connection read/write around two unchanged
        /// linear projections. See `MultiStreamGatedReadRequest`/
        /// `MultiStreamGatedWriteRequest`.
        multiStreamGatedRead: ?*const fn (ctx: *anyopaque, request: *const MultiStreamGatedReadRequest) anyerror!?MultiStreamGatedReadResult = null,
        multiStreamGatedWrite: ?*const fn (ctx: *anyopaque, request: *const MultiStreamGatedWriteRequest) anyerror!?CT = null,

        /// Y = layer_norm(A + B). Backends may fuse residual add and layer norm;
        /// callers fall back to add + layerNorm.
        addLayerNorm: ?*const fn (ctx: *anyopaque, a: CT, b: CT, gamma: CT, beta: CT, dim: usize, eps: f32) anyerror!?CT = null,
        addLayerNormSum: ?*const fn (ctx: *anyopaque, a: CT, b: CT, gamma: CT, beta: CT, dim: usize, eps: f32) anyerror!?AddLayerNormSumResult = null,
        /// Strict centered variance for GLiNER/ModernBERT; no E[x²]-E[x]² substitution.
        addLayerNormSumCentered: ?*const fn (ctx: *anyopaque, a: CT, b: CT, gamma: CT, beta: CT, dim: usize, eps: f32) anyerror!?AddLayerNormSumResult = null,
        packedQkvRope: ?*const fn (ctx: *anyopaque, input: CT, positions: CT, hidden: usize, head_dim: usize, theta: f32) anyerror!?SplitLastDim3Result = null,
        ensureDeviceResident: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!?CT = null,
        /// `ensureDeviceResident` that always answers a tensor: the resident
        /// copy, or a second handle to `tensor`. Its answer does not depend
        /// on where the tensor lives, so a plan records it like any other
        /// operator instead of asking in the middle of a segment.
        residentInput: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!CT = null,
        conv1dIm2col: ?*const fn (ctx: *anyopaque, input: CT, batch: usize, in_channels: usize, time_steps: usize, kernel_size: usize, stride: usize, padding: usize, time_major: bool) anyerror!?CT = null,
        embeddingLookupDeviceToken: ?*const fn (ctx: *anyopaque, weight: CT, token_slot: usize, dim: usize) anyerror!?CT = null,
        /// Whether `embeddingLookupDeviceToken` can serve this table.
        embeddingDeviceTokenTable: ?*const fn (ctx: *anyopaque, weight: CT, dim: usize) bool = null,

        /// Planned variant for graph executors that already selected a
        /// backend-specific operator. Backends that leave this null use
        /// `linear`; callers still get the normal correctness path.
        linearPlanned: ?*const fn (ctx: *anyopaque, request: *const LinearPlannedRequest) anyerror!CT = null,

        /// Y = X @ W^T (no bias). X:[rows, in_dim], W:[out_dim, in_dim] → Y:[rows, out_dim]
        linearNoBias: *const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!CT,
        linearNoBiasInto: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, output: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!bool = null,

        /// Planned no-bias linear variant. This is the hot path for quantized
        /// graph command execution because the partitioner can carry row-bucket
        /// and packed-format choices into the backend.
        linearNoBiasPlanned: ?*const fn (ctx: *anyopaque, request: *const LinearNoBiasPlannedRequest) anyerror!CT = null,

        /// Grouped no-bias linear where `weight` is already the concatenation
        /// of `num_projections` projection matrices along its row/output axis.
        /// Backends may use `projection_out_dims` to choose a grouped kernel;
        /// otherwise the wrapper falls back to `linearNoBias`.
        linearNoBiasGrouped: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize, projection_out_dims: []const u32, num_projections: usize) anyerror!CT = null,

        /// Create a float32 zero tensor with shape [rows, dim].
        zeroTensor: ?*const fn (ctx: *anyopaque, rows: usize, dim: usize) anyerror!?CT = null,

        /// Compute two no-bias linears that share the same input shape.
        /// Backends may fuse this path; otherwise the wrapper falls back to
        /// two independent `linearNoBias` calls.
        linearNoBiasPair: ?*const fn (ctx: *anyopaque, input: CT, weight_a: CT, weight_b: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!LinearNoBiasPairResult = null,

        /// Compute asymmetric no-bias Q/K/V projections with one shared input.
        /// This is used by GQA decoders where Q has a wider output than K/V.
        /// Backends return null when unsupported and the wrapper falls back to
        /// Q plus K/V pair projections.
        linearNoBiasQkv: ?*const fn (ctx: *anyopaque, input: CT, q_weight: CT, k_weight: CT, v_weight: CT, rows: usize, in_dim: usize, q_out_dim: usize, kv_out_dim: usize) anyerror!?LinearNoBiasTripleResult = null,
        /// See `ComputeBackend.linearQkv`.
        linearQkv: ?*const fn (ctx: *anyopaque, input: CT, q_weight: CT, q_bias: ?CT, k_weight: CT, k_bias: ?CT, v_weight: CT, v_bias: ?CT, rows: usize, in_dim: usize, q_out_dim: usize, kv_out_dim: usize) anyerror!?LinearNoBiasTripleResult = null,
        /// See `ComputeBackend.linearNoBiasQuad`.
        linearNoBiasQuad: ?*const fn (ctx: *anyopaque, input: CT, weights: []const CT, rows: usize, in_dim: usize, out_dims: []const usize) anyerror!?LinearNoBiasQuadResult = null,
        /// `HeadNormMropeRequest`. Null when the backend has no fused kernel
        /// for the geometry; the caller splits, normalizes and rotates.
        headNormMrope: ?*const fn (ctx: *anyopaque, request: *const HeadNormMropeRequest) anyerror!?CT = null,
        /// `InterleavedGateProjectionRequest`. Null when the backend has no
        /// fused staging for the geometry.
        interleavedGateProjection: ?*const fn (ctx: *anyopaque, request: *const InterleavedGateProjectionRequest) anyerror!?CT = null,

        /// Compute two biased linears that share the same input shape.
        /// Backends can apply bias inside their native quantized path;
        /// otherwise the wrapper falls back to no-bias pair + add or two
        /// independent `linear` calls.
        linearPair: ?*const fn (ctx: *anyopaque, input: CT, weight_a: CT, bias_a: CT, weight_b: CT, bias_b: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!LinearPairResult = null,

        /// Compute two biased ReLU linears that share the same input shape.
        /// Backends may fuse projection, bias, and activation.
        linearPairRelu: ?*const fn (ctx: *anyopaque, input: CT, weight_a: CT, bias_a: CT, weight_b: CT, bias_b: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?LinearPairResult = null,

        /// Compute two biased linears with separate inputs but equal shapes.
        /// This is useful after paired activations split the dataflow.
        linearPairInputs: ?*const fn (ctx: *anyopaque, input_a: CT, input_b: CT, weight_a: CT, bias_a: CT, weight_b: CT, bias_b: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?LinearPairResult = null,

        /// Compute three biased linears that share the same input shape.
        /// This is the Q/K/V fast path for encoders with separate projection
        /// weights. Backends may fuse quantized kernels and bias application;
        /// otherwise the wrapper falls back to three independent `linear` calls.
        /// Immutable model-owned variable-width packed projections. Decline
        /// leaves callers on independent linears without runtime concatenation.
        linearPackedNamed: ?*const fn (ctx: *anyopaque, input: CT, names: []const []const u8, widths: []const usize, rows: usize, in_dim: usize) anyerror!?CT = null,
        linearTripleNoBiasNamed: ?*const fn (ctx: *anyopaque, input: CT, names: [3][]const u8, rows: usize, in_dim: usize, out_dim: usize) anyerror!LinearTripleResult = null,
        linearTripleNoBias: ?*const fn (ctx: *anyopaque, input: CT, a: CT, b: CT, c: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!LinearTripleResult = null,
        linearTriple: ?*const fn (ctx: *anyopaque, input: CT, weight_a: CT, bias_a: CT, weight_b: CT, bias_b: CT, weight_c: CT, bias_c: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!LinearTripleResult = null,

        /// Y = X @ (W_base + LoRA_delta)^T + bias
        /// where LoRA_delta = (adapter_a^T * adapter_b) * (alpha / rank)
        ///
        /// X:         [rows, in_dim]
        /// W_base:    [out_dim, in_dim]  (same layout as linear's weight)
        /// bias:      [out_dim]
        /// adapter_a: [rank, in_dim]    — LoRA A matrix
        /// adapter_b: [out_dim, rank]   — LoRA B matrix  (NOTE: rows=out_dim, cols=rank)
        /// alpha:     scaling factor
        ///
        /// Returns Y: [rows, out_dim]
        ///
        /// Backends that don't implement this field get a fallback that returns
        /// error.LinearLoRANotImplemented.
        linearLoRA: ?*const fn (
            ctx: *anyopaque,
            input: CT,
            base_weight: CT,
            bias: CT,
            lora_a: CT,
            lora_b: CT,
            alpha: f32,
            rank: usize,
            rows: usize,
            in_dim: usize,
            out_dim: usize,
        ) anyerror!CT = null,

        /// Training LoRA branch:
        /// after_a = input @ lora_a^T
        /// after_b = after_a @ lora_b^T
        /// output = base + after_b * scale
        ///
        /// Returns all intermediates because the autodiff graph may consume
        /// them later when accumulating adapter gradients.
        loraLinearBranch: ?*const fn (ctx: *anyopaque, request: *const LoraLinearBranchRequest) anyerror!?LoraLinearBranchResult = null,

        /// Training LoRA backward branch:
        /// grad_b = scale * output_grad^T @ after_a
        /// grad_a = scale * (output_grad @ lora_b)^T @ input
        loraLinearBackward: ?*const fn (ctx: *anyopaque, request: *const LoraLinearBackwardRequest) anyerror!?LoraLinearBackwardResult = null,

        /// B-side LoRA backward branch in graph-native layout:
        /// grad_after_a = scale * output_grad @ lora_b
        /// grad_b_transposed = scale * after_a^T @ output_grad
        loraLinearBackwardB: ?*const fn (ctx: *anyopaque, request: *const LoraLinearBackwardBRequest) anyerror!?LoraLinearBackwardBResult = null,

        /// Split a rank-2 [rows, 3*dim] tensor into three [rows, dim] tensors
        /// along the last dimension. Backends may implement this without a host
        /// round-trip; otherwise the wrapper falls back to toFloat32+copy.
        splitLastDim3: ?*const fn (ctx: *anyopaque, input: CT, rows: usize, dim: usize) anyerror!SplitLastDim3Result = null,

        /// Reshape a rank-2 tensor view from [old_rows, old_cols] to
        /// [new_rows, new_cols]. Backends may implement this as a metadata-only
        /// view; otherwise the wrapper falls back to copying through host f32.
        reshape2D: ?*const fn (ctx: *anyopaque, input: CT, old_rows: usize, old_cols: usize, new_rows: usize, new_cols: usize) anyerror!CT = null,

        /// Allocate an uninitialized f32 tensor with the given shape. Backends
        /// that cannot provide stable device storage leave this null.
        allocUninitF32Shape: ?*const fn (ctx: *anyopaque, shape: []const i32) anyerror!?CT = null,

        /// Copy row_count contiguous rows from src into dst. Shapes are logical
        /// [*, cols] f32 row-major tensors. Returns false when unsupported.
        copyRows2D: ?*const fn (ctx: *anyopaque, dst: CT, dst_start_row: usize, src: CT, src_start_row: usize, row_count: usize, cols: usize) anyerror!bool = null,
        /// Split packed vision QKV and rotate Q and K with two-axis positions
        /// in resident storage (formerly in `regions.vision`, top-level so a
        /// plan defers it). Null means the backend declined the layout before
        /// encoding any work.
        splitRotaryQkv: ?*const fn (ctx: *anyopaque, input: CT, rows: usize, hidden: usize, head_dim: usize, theta: f32, positions: []const u32) anyerror!?SplitLastDim3Result = null,
        /// Optional model-scoped vision-attention routes (formerly in
        /// `regions.vision`, top-level so a plan defers them). They have the same unmasked,
        /// unbiased semantics as scaledDotProductAttention with an empty mask,
        /// but lets a backend select a model-scoped kernel without changing
        /// unrelated vision encoders that happen to share a tensor shape.
        unmaskedAttentionF32: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,
        unmaskedAttentionRetrieval: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,
        unmaskedAttentionTensorCore: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,
        /// Unmasked attention that shares each key tile across a tile of
        /// query rows, for any row count. Null when the backend has none or
        /// declines the shape; the caller then keeps its dense attention.
        unmaskedAttentionQueryTiles: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!?CT = null,
        /// Explicit permission for a qualified reduced-storage schedule;
        /// providers may retain full precision when the plan is ineligible.
        unmaskedAttentionReduced: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,
        /// Subsequent projected batches in a long video can amortize a wider score tile.
        unmaskedAttentionVideoBatch: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,
        /// Masked mean over each sequence's rows, optionally L2-normalized:
        /// `[batch, seq_len, hidden]` to `[batch, hidden]`. A top-level
        /// entry (formerly `regions.sequence_encoder.poolNormalize`), so a
        /// plan defers it with the encoder. Null declines.
        maskedMeanNormalize: ?*const fn (ctx: *anyopaque, request: *const MaskedMeanNormalizeRequest) anyerror!?CT = null,
        /// Write `values` (`rows` x `cols`) into rows `[row, row + rows)` of
        /// the long-lived `cache` in place (a KV cache, a state buffer). The
        /// plan keeps writes in order and never drops one (`plan/traits.zig`
        /// `writesOperand`); the cache itself enters a plan through `adopt`.
        cacheWrite: ?*const fn (ctx: *anyopaque, cache: CT, values: CT, row: usize, rows: usize, cols: usize) anyerror!void = null,
        /// Write key and value rows `[row, row + rows)` into a pair of
        /// caches together: paged storage keeps a token's keys and values
        /// in one write. An ordered effect under a plan, like `cacheWrite`.
        kvCacheWrite: ?*const fn (ctx: *anyopaque, k_cache: CT, v_cache: CT, k: CT, v: CT, row: usize, rows: usize, cols: usize) anyerror!void = null,
        /// Write a step's key and value rows `[row, row + rows)` into the
        /// caches and attend over the first `row + rows`, as one call:
        /// what a backend's paged attention does in one pass. A nonzero
        /// `window` lets each query see only its last `window` positions.
        /// Not pure, so a plan keeps it in order and never drops it. Null
        /// declines; `ComputeBackend.cacheAppendAttention` then writes and
        /// attends in two calls.
        cacheAppendAttention: ?*const fn (ctx: *anyopaque, q: CT, k: CT, v: CT, k_cache: CT, v_cache: CT, row: usize, rows: usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) anyerror!?CT = null,
        /// `cacheAppendAttention` on a sliding-window layer whose query
        /// rows inside a visible span (`[first, end)` cache positions, in
        /// order) also see every later row of that span. Null, or a null
        /// result, declines; there is no fallback that applies the spans.
        cacheAppendAttentionSpans: ?*const fn (ctx: *anyopaque, q: CT, k: CT, v: CT, k_cache: CT, v_cache: CT, row: usize, rows: usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize, spans: []const [2]u32) anyerror!?CT = null,
        /// A tensor standing for one layer's keys or values of one sequence
        /// in the backend's paged KV storage. `kvCacheWrite` and
        /// `cacheAttention` read and write its pages through the sequence's
        /// block table at run time, so paging stays a backend detail. Made
        /// outside a plan (the request holds the manager) and adopted into
        /// one; freeing it leaves the storage alone. Null declines.
        pagedKvView: ?*const fn (ctx: *anyopaque, request: *const PagedKvViewRequest) anyerror!?CT = null,
        /// Attention of `q` (`q_rows` rows of `heads * head_dim`) over the
        /// first `length` rows of `k_cache` and `v_cache` (rows of
        /// `kv_heads * head_dim`; each key head serves `heads / kv_heads`
        /// query heads). With `causal`, query row i sees cache rows up to
        /// `length - q_rows + i`, and a nonzero `window` keeps only its last
        /// `window` of those. Null declines; `ComputeBackend.cacheAttention`
        /// then reads a slice.
        cacheAttention: ?*const fn (ctx: *anyopaque, q: CT, k_cache: CT, v_cache: CT, length: usize, q_rows: usize, heads: usize, kv_heads: usize, head_dim: usize, causal: bool, window: usize) anyerror!?CT = null,
        /// One step row of each of several sequences at once: row b of `q`,
        /// `k` and `v` is sequence b's, written into `k_caches[b]` and
        /// `v_caches[b]` at row `rows[b]`, then attended over that cache's
        /// first `rows[b] + 1` rows (or the last `window` of them). The
        /// results come back as rows in the same order. The sequences'
        /// positions are a slice, so a plan holds them as host data rather
        /// than one scalar each. Null declines;
        /// `ComputeBackend.cacheAppendAttentionRows` takes one sequence at a
        /// time.
        cacheAppendAttentionRows: ?*const fn (ctx: *anyopaque, q: CT, k: CT, v: CT, k_caches: []const CT, v_caches: []const CT, rows: []const usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) anyerror!?CT = null,
        /// The same without the write: row b of `q` attends over the first
        /// `lengths[b]` rows of its caches.
        cacheAttentionRows: ?*const fn (ctx: *anyopaque, q: CT, k_caches: []const CT, v_caches: []const CT, lengths: []const usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) anyerror!?CT = null,
        /// Decode rows of several sequences, each attending as a one-row
        /// `crossAttention` does: row b of `q` attends over the first
        /// `lengths[b]` rows of `k_caches[b]` and `v_caches[b]`. With `k`
        /// and `v`, row b of each is first stored in those caches at row
        /// `lengths[b] - 1` and the attention reads a view of the rows so
        /// far (a self-attention step); without, the caches hold exactly
        /// `lengths[b]` rows (cross-attention over an encoder's keys). The
        /// lengths are a slice, so a plan holds them as host data rather
        /// than one scalar each. Null declines;
        /// `ComputeBackend.decodeAttentionRows` runs the rows one at a time
        /// (`decodeAttentionRowsEach`).
        decodeAttentionRows: ?*const fn (ctx: *anyopaque, q: CT, k: ?CT, v: ?CT, k_caches: []const CT, v_caches: []const CT, lengths: []const usize, heads: usize, head_dim: usize) anyerror!?CT = null,
        /// Stage `stage` of the step a resident model registered with this
        /// backend under `model` (a model with its own kernels and device
        /// state, such as Qwen4). Its kernels take their positions and
        /// tokens from the model's device state, so a step is the same
        /// calls every time and a plan can relaunch it. `state` is the
        /// device state the stage writes, which orders the stages under a
        /// plan. Null where the backend keeps no resident models.
        residentStage: ?*const fn (ctx: *anyopaque, model: u64, stage: u32, state: CT) anyerror!void = null,

        /// Concatenate two rank-2 tensors along rows:
        /// a:[rows_a, cols], b:[rows_b, cols] -> [rows_a + rows_b, cols]
        concatRows2D: ?*const fn (ctx: *anyopaque, a: CT, b: CT, rows_a: usize, rows_b: usize, cols: usize) anyerror!CT = null,

        /// Slice contiguous rows from a rank-2 tensor:
        /// input:[rows, cols] -> [row_count, cols]
        sliceRows2D: ?*const fn (ctx: *anyopaque, input: CT, start_row: usize, row_count: usize, cols: usize) anyerror!CT = null,

        /// ggml_mul_mat_id-style routed matrix multiply. `input` is already
        /// grouped row-wise, `weight` is the full packed expert tensor or an
        /// equivalent backend handle, and `expert_ids[i]` selects which expert
        /// family to use for input row `i`.
        mulMatId: ?*const fn (ctx: *anyopaque, request: *const MulMatIdRequest) anyerror!?CT = null,

        /// Compatibility name for grouped MoE linear. New backend
        /// implementations should prefer `mulMatId`.
        moeLinearNoBias: ?*const fn (ctx: *anyopaque, request: *const MoeLinearNoBiasRequest) anyerror!?CT = null,
        moeLinearNoBiasPair: ?*const fn (
            ctx: *anyopaque,
            input: CT,
            expert_ids: []const u32,
            weight_a: CT,
            weight_b: CT,
            rows: usize,
            in_dim: usize,
            out_dim: usize,
        ) anyerror!?MoeLinearNoBiasPairResult = null,

        /// Weighted scatter-add for grouped MoE outputs. `updates` is [rows, dim]
        /// and is added into `base` along axis 0 using `row_ids`, after scaling
        /// each row by `row_weights[i]`.
        moeScatterAdd: ?*const fn (ctx: *anyopaque, request: *const MoeScatterAddRequest) anyerror!?CT = null,

        /// Select top-k expert ids and normalized routing weights from router
        /// logits. Returns flat row-major arrays of length rows * top_k.
        moeSelectRoutes: ?*const fn (ctx: *anyopaque, layer_index: usize, logits: CT, rows: usize, num_experts: usize, top_k: usize, logit_scale: f32, allocator: std.mem.Allocator) anyerror!?MoeRouteSelection = null,

        /// Execute a routed-expert decoder block. This is the MoE analogue of
        /// the dense/gated decoder-block contracts and should only exist where
        /// routed-expert execution is structurally distinct.
        /// Device-only routing for plans: `moeSelectRoutesTensor` then
        /// `moeRoutedExperts`, with the routes as explicit tensors.
        moeSelectRoutesTensor: ?*const fn (ctx: *anyopaque, request: *const MoeSelectRoutesTensorRequest) anyerror!?MoeRoutes = null,
        moeRoutedExperts: ?*const fn (ctx: *anyopaque, request: *const MoeRoutedExpertsRequest) anyerror!?CT = null,
        /// Segmented grouped-query attention (`GroupedAttentionRequest`).
        groupedAttention: ?*const fn (ctx: *anyopaque, request: *const GroupedAttentionRequest) anyerror!?CT = null,
        /// The F16 key/value rows `groupedAttention` reads (`GroupedAttentionKeysF16`).
        groupedAttentionKeysF16: ?*const fn (ctx: *anyopaque, rows: CT) anyerror!?CT = null,
        /// A retained F16 cache extended by new rows (`GroupedAttentionRetainF16Request`).
        groupedAttentionRetainF16: ?*const fn (ctx: *anyopaque, request: *const GroupedAttentionRetainF16Request) anyerror!?CT = null,
        logitSoftcap: ?*const fn (ctx: *anyopaque, request: *const LogitSoftcapRequest) anyerror!?CT = null,
        /// Residual stack depth mix (`ResidualDepthMixRequest`).
        residualDepthMix: ?*const fn (ctx: *anyopaque, request: *const ResidualDepthMixRequest) anyerror!?CT = null,
        /// Causal four-tap convolution with carried history (`CausalTapConvRequest`).
        causalTapConv: ?*const fn (ctx: *anyopaque, request: *const CausalTapConvRequest) anyerror!?CausalTapConvResult = null,
        /// Gated low-rank residual controller (`GatedResidualRequest`).
        gatedResidual: ?*const fn (ctx: *anyopaque, request: *const GatedResidualRequest) anyerror!?CT = null,
        /// Three one-row controllers over one bank (`GatedResidualThreeRequest`).
        gatedResidualThree: ?*const fn (ctx: *anyopaque, request: *const GatedResidualThreeRequest) anyerror!?CT = null,
        /// Per-head RMS norm with length-aware scaling (`LogScaledHeadNormRequest`).
        logScaledHeadNorm: ?*const fn (ctx: *anyopaque, request: *const LogScaledHeadNormRequest) anyerror!?CT = null,
        /// Normalized embedding rows (`IndexedRowRmsRequest`).
        indexedRowRms: ?*const fn (ctx: *anyopaque, request: *const IndexedRowRmsRequest) anyerror!?CT = null,
        /// Element view of a device tensor (`ElementViewRequest`).
        elementView: ?*const fn (ctx: *anyopaque, request: *const ElementViewRequest) anyerror!?CT = null,
        /// Device element copy (`CopyElementsRequest`); false when declined.
        copyElements: ?*const fn (ctx: *anyopaque, request: *const CopyElementsRequest) anyerror!bool = null,
        /// Device row copy (`CopyRowsRequest`); false when declined.
        copyRows: ?*const fn (ctx: *anyopaque, request: *const CopyRowsRequest) anyerror!bool = null,
        /// Greedy transducer joint input (`TransducerJointInputRequest`).
        transducerJointInput: ?*const fn (ctx: *anyopaque, request: *const TransducerJointInputRequest) anyerror!?CT = null,
        /// Greedy transducer walk (`TransducerAdvanceRequest`); false when declined.
        transducerGreedyAdvance: ?*const fn (ctx: *anyopaque, request: *const TransducerAdvanceRequest) anyerror!bool = null,
        /// Biased transducer walk (`TransducerBiasedAdvanceRequest`); false when declined.
        transducerBiasedAdvance: ?*const fn (ctx: *anyopaque, request: *const TransducerBiasedAdvanceRequest) anyerror!bool = null,
        /// Checkpoint copy of LSTM rows (`TransducerCheckpointRowsRequest`); false when declined.
        transducerCheckpointRows: ?*const fn (ctx: *anyopaque, request: *const TransducerCheckpointRowsRequest) anyerror!bool = null,
        /// Masked LSTM layer step (`LstmStepMaskedRequest`); false when declined.
        lstmStepMasked: ?*const fn (ctx: *anyopaque, request: *const LstmStepMaskedRequest) anyerror!bool = null,
        /// Transducer joint head over F16 weights (`TransducerJointHeadRequest`).
        transducerJointHead: ?*const fn (ctx: *anyopaque, request: *const TransducerJointHeadRequest) anyerror!?CT = null,
        /// BF16-weight projection (`Bf16LinearRequest`).
        bf16Linear: ?*const fn (ctx: *anyopaque, request: *const Bf16LinearRequest) anyerror!?CT = null,
        patchTransformerStage: ?*const fn (ctx: *anyopaque, request: *const PatchTransformerStageRequest) anyerror!?CT = null,
        /// A vision encoder's bidirectional attention (`VisionAttentionRequest`).
        visionAttention: ?*const fn (ctx: *anyopaque, request: *const VisionAttentionRequest) anyerror!?CT = null,
        prepareBlockScaledExperts: ?*const fn (ctx: *anyopaque, request: *const PrepareBlockScaledExpertsRequest) anyerror!bool = null,
        /// A Q8_0 projection weight from GGUF blocks (`DenseQ8FromBlocksRequest`).
        denseQ8FromBlocks: ?*const fn (ctx: *anyopaque, request: *const DenseQ8FromBlocksRequest) anyerror!?CT = null,
        /// A packed BF16 projection weight (`DenseBf16PackRequest`).
        denseBf16Pack: ?*const fn (ctx: *anyopaque, request: *const DenseBf16PackRequest) anyerror!?CT = null,
        /// A zeroed BF16 `[rows, cols]` tensor filled on the device, with no
        /// host copy or synchronization (`zerosBf16`).
        zerosBf16: ?*const fn (ctx: *anyopaque, rows: u32, cols: u32) anyerror!?CT = null,
        /// Free the backend's idle cached temporaries (`trimTemporaries`).
        trimTemporaries: ?*const fn (ctx: *anyopaque) anyerror!void = null,
        /// Head preparation and greedy choice (`GreedyHeadRequest`).
        prepareGreedyHead: ?*const fn (ctx: *anyopaque, request: *const PrepareGreedyHeadRequest) anyerror!bool = null,
        greedyHead: ?*const fn (ctx: *anyopaque, request: *const GreedyHeadRequest, allocator: std.mem.Allocator) anyerror!?[]u32 = null,
        /// Causal paged relative attention step (`PagedRelativeAttentionRequest`).
        pagedRelativeAttention: ?*const fn (ctx: *anyopaque, request: *const PagedRelativeAttentionRequest) anyerror!?PagedRelativeAttentionResult = null,
        /// Three-way BF16 residual sum (`ResidualSum3Request`).
        residualSum3: ?*const fn (ctx: *anyopaque, request: *const ResidualSum3Request) anyerror!?CT = null,
        /// BF16 block decoder ops (`WeightedRowsRmsRequest` and following).
        weightedRowsRms: ?*const fn (ctx: *anyopaque, request: *const WeightedRowsRmsRequest) anyerror!?CT = null,
        residualAddRms: ?*const fn (ctx: *anyopaque, request: *const ResidualAddRmsRequest) anyerror!?ResidualAddRmsResult = null,
        headRmsRope: ?*const fn (ctx: *anyopaque, request: *const HeadRmsRopeRequest) anyerror!?CT = null,
        swigluBf16: ?*const fn (ctx: *anyopaque, request: *const SwigluBf16Request) anyerror!?CT = null,
        blockGqaAttention: ?*const fn (ctx: *anyopaque, request: *const BlockGqaAttentionRequest) anyerror!?CT = null,
        lowRankRecurrentGate: ?*const fn (ctx: *anyopaque, request: *const LowRankRecurrentGateRequest) anyerror!?LowRankRecurrentGateResult = null,
        indexedRowGather: ?*const fn (ctx: *anyopaque, request: *const IndexedRowGatherRequest) anyerror!?CT = null,
        softcappedSumArgmax: ?*const fn (ctx: *anyopaque, request: *const SoftcappedSumArgmaxRequest) anyerror!bool = null,

        /// Synchronously make the qualified layer-0 mapped expert projections
        /// GPU-visible during model preparation. Backends return null when the
        /// path is disabled or unsupported.
        prewarmA4bMappedLayer0: ?*const fn (
            ctx: *anyopaque,
            request: *const A4bMappedLayer0PrewarmRequest,
        ) anyerror!?A4bMappedLayer0PrewarmResult = null,

        /// Store a per-expert output scale tensor for the current MoE layer.
        /// The graph backend threads this into fused_moe_scatter_add so the
        /// interpreter can apply it to route weights at execution time.
        /// Other backends ignore this (scaling is applied inline).
        setMoeExpertScale: ?*const fn (ctx: *anyopaque, scale: CT) void = null,

        /// Layer normalization over last `dim` elements.
        layerNorm: *const fn (ctx: *anyopaque, input: CT, gamma: CT, beta: CT, dim: usize, eps: f32) anyerror!CT,

        /// Optional destructive layer norm that may reuse the input tensor's
        /// storage when it is uniquely owned. Callers must only use this when
        /// the input is at last use.
        layerNormConsumeInput: ?*const fn (ctx: *anyopaque, input: CT, gamma: CT, beta: CT, dim: usize, eps: f32) anyerror!?CT = null,

        /// Backward of `fused_layer_norm` over the last axis. Inputs are the
        /// forward input, gamma, beta, and the upstream adjoint dy. Returns the
        /// packed adjoint `[rows + 2, dim]`: rows 0..rows = d_input, row `rows`
        /// = d_gamma, row `rows+1` = d_beta. Optional; backends without it fall
        /// back to the lowered (decomposed) backward.
        layerNormBackward: ?*const fn (ctx: *anyopaque, input: CT, gamma: CT, beta: CT, dy: CT, dim: usize, eps: f32) anyerror!CT = null,
        /// `fused_rope_table`: x [rows, width] rotated by [rows*heads, head_dim/2] tables.
        ropeTable: ?*const fn (ctx: *anyopaque, input: CT, cos: CT, sin: CT, width: usize, head_dim: usize, inverse: bool) anyerror!CT = null,
        /// An inverted-dropout mask of `shape` filled from `seed` (ops/dropout_mask.zig).
        dropoutMask: ?*const fn (ctx: *anyopaque, shape: []const i32, probability: f32, seed: u64) anyerror!CT = null,
        /// `fused_qkv_rope_table`: `width` is one part's width (hidden size).
        qkvRopeTable: ?*const fn (ctx: *anyopaque, input: CT, cos: CT, sin: CT, width: usize, head_dim: usize, inverse: bool) anyerror!CT = null,
        /// `fused_geglu` [rows, 2*width] -> [rows, width] and its backward.
        geglu: ?*const fn (ctx: *anyopaque, input: CT, width: usize) anyerror!CT = null,
        gegluBackward: ?*const fn (ctx: *anyopaque, input: CT, dout: CT, width: usize) anyerror!CT = null,

        /// RMS normalization: x * rsqrt(mean(x^2) + eps) * weight. No bias, no mean subtraction.
        rmsNorm: *const fn (ctx: *anyopaque, input: CT, weight: CT, dim: usize, eps: f32) anyerror!CT,

        /// RMS normalization without learned weights:
        /// x * rsqrt(mean(x^2) + eps). Backends may implement this to avoid
        /// constructing an all-ones weight tensor on hot paths.
        rmsNormBare: ?*const fn (ctx: *anyopaque, input: CT, dim: usize, eps: f32) anyerror!?CT = null,

        /// Optional destructive RMS norm that may reuse the input tensor's
        /// storage when it is uniquely owned. Callers must only use this when
        /// the input is at last use.
        rmsNormConsumeInput: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, dim: usize, eps: f32) anyerror!?CT = null,

        /// GELU activation (element-wise).
        gelu: *const fn (ctx: *anyopaque, input: CT) anyerror!CT,

        /// Exact-erf GELU used by DeBERTa. Without this hook the graph
        /// interpreter must materialize the complete activation on the host.
        geluExactConsume: ?*const fn (ctx: *anyopaque, input: CT) anyerror!?CT = null,
        geluExact: ?*const fn (ctx: *anyopaque, input: CT) anyerror!CT = null,

        /// Tanh-approximate GELU activation used by GGUF `gelu_pytorch_tanh`.
        geluNew: ?*const fn (ctx: *anyopaque, input: CT) anyerror!CT = null,

        /// ReLU activation (element-wise).
        relu: *const fn (ctx: *anyopaque, input: CT) anyerror!CT,

        /// SiLU/Swish activation (element-wise): x * sigmoid(x).
        silu: *const fn (ctx: *anyopaque, input: CT) anyerror!CT,

        /// Quick GELU activation (element-wise): x * sigmoid(1.702 * x).
        /// Used by CLIP and some other models as a faster GELU approximation.
        quickGelu: *const fn (ctx: *anyopaque, input: CT) anyerror!CT,

        /// Sigmoid activation (element-wise): 1 / (1 + exp(-x)).
        sigmoid: *const fn (ctx: *anyopaque, input: CT) anyerror!CT,

        /// Hyperbolic tangent activation (element-wise).
        tanh_act: *const fn (ctx: *anyopaque, input: CT) anyerror!CT,

        /// Optional destructive unary op that may reuse the input tensor's
        /// storage when it is uniquely owned. Callers must only use this when
        /// the input is at last use.
        unaryConsume: ?*const fn (ctx: *anyopaque, op: UnaryConsumeOp, input: CT) anyerror!?CT = null,

        /// Concatenate two tensors along the last dimension.
        /// a: [total, dim_a], b: [total, dim_b] → [total, dim_a + dim_b]
        concat: *const fn (ctx: *anyopaque, a: CT, b: CT, total: usize, dim_a: usize, dim_b: usize) anyerror!CT,

        /// Element-wise addition. Result is a new tensor; inputs are NOT freed.
        add: *const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!CT,

        /// In-place row-wise bias add for an owned `[rows, out_dim]` tensor and
        /// `[out_dim]` bias. Backends return null when unsupported; callers
        /// retain ownership of `input` on null/error and own the returned tensor
        /// on success.
        addBiasRowsConsume: ?*const fn (ctx: *anyopaque, input: CT, bias: CT, rows: usize, out_dim: usize) anyerror!?CT = null,

        /// Optional destructive addition that may reuse the left-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `a` is at last use.
        addConsumeLeft: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive addition that may reuse the right-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `b` is at last use.
        addConsumeRight: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive multiply that may reuse the left-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `a` is at last use.
        multiplyConsumeLeft: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive multiply that may reuse the right-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `b` is at last use.
        multiplyConsumeRight: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive subtraction that may reuse the left-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `a` is at last use.
        subtractConsumeLeft: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive division that may reuse the left-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `a` is at last use.
        divideConsumeLeft: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive less-than that may reuse the left-hand tensor's
        /// storage when it is uniquely owned and already matches the output
        /// size. Callers must only use this when `a` is at last use.
        lessThanConsumeLeft: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!?CT = null,

        /// Optional destructive select that may reuse the true branch storage
        /// when it is uniquely owned and already matches the output shape.
        /// Callers must only use this when `on_true` is at last use.
        whereSelectConsumeTrue: ?*const fn (ctx: *anyopaque, cond: CT, on_true: CT, on_false: CT) anyerror!?CT = null,

        /// Optional destructive select that may reuse the false branch storage
        /// when it is uniquely owned and already matches the output shape.
        /// Callers must only use this when `on_false` is at last use.
        whereSelectConsumeFalse: ?*const fn (ctx: *anyopaque, cond: CT, on_true: CT, on_false: CT) anyerror!?CT = null,

        /// Multi-head scaled dot-product attention (bidirectional, for encoders).
        /// Q,K,V: [batch*seq_len, num_heads*head_dim] (interleaved heads).
        /// mask: [batch, seq_len] with 0=masked, 1=attend.
        /// attn_bias: optional [num_heads, seq_len, seq_len] additive bias (e.g. T5 relative position bias), or null.
        /// Returns: [batch*seq_len, num_heads*head_dim].
        scaledDotProductAttention: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, mask: []const i64, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT,
        /// Inclusive local half-window, without materializing a dense bias mask.
        slidingWindowAttention: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, half_window: usize) anyerror!?CT = null,

        /// Inclusive symmetric window; padding masks keys, never introduces causality.
        /// Token-major Q/K/V and output: [batch*seq_len, num_heads*head_dim].
        encoderLocalAttention: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, radius: usize) anyerror!CT = null,
        packedGegluExact: ?*const fn (ctx: *anyopaque, input: CT, rows: usize, width: usize) anyerror!?CT = null,
        splitQkvRope: ?*const fn (ctx: *anyopaque, input: CT, batch: usize, seq: usize, heads: usize, dim: usize, theta: f32) anyerror!?SplitLastDim3Result = null,

        /// Direct spatial merge and optional channel standardization.
        spatialPoolPrepare: ?*const fn (ctx: *anyopaque, input: CT, bias: ?CT, scale: ?CT, params: SpatialPoolParams) anyerror!?CT = null,

        /// Optional bidirectional attention with no mask. This is equivalent
        /// to scaledDotProductAttention with an all-ones mask, but lets
        /// backends avoid a host mask allocation/upload.
        scaledDotProductAttentionFull: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!?CT = null,
        /// Transformer-XL relative-position attention over one sequence; see
        /// `ComputeBackend.relativeShiftAttention`. Null declines.
        relativeShiftAttention: ?*const fn (ctx: *anyopaque, q_content: CT, q_position: CT, K: CT, V: CT, positions: CT, seq_len: usize, num_heads: usize, head_dim: usize, scale: f32) anyerror!?CT = null,
        localRelativeAttention: ?*const fn (ctx: *anyopaque, q: CT, k: CT, v: CT, rel: CT, q_dim_scales: CT, valid: CT, params: Gemma4AudioLocalAttentionParams) anyerror!?CT = null,
        /// Segment-masked attention for tree-packed sequences; see
        /// `SegmentAttention`. Null declines to the host implementation.
        segmentAttention: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, request: *const SegmentAttention) anyerror!?CT = null,
        segmentAttentionGrouped: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, request: *const SegmentAttentionGrouped) anyerror!?CT = null,
        /// Masked mean of [rows,width], truncated before final readback. Null
        /// declines; device-only callers must not silently reduce on the host.
        maskedMeanRows: ?*const fn (ctx: *anyopaque, input: CT, mask: []const i64, width: usize, dimensions: usize) anyerror!?CT = null,
        /// Masked mean, dimension truncation and stable L2 normalization on
        /// device. Invalid/zero norms produce NaNs for final output validation.
        maskedMeanNormalizedRows: ?*const fn (ctx: *anyopaque, input: CT, mask: []const i64, width: usize, dimensions: usize) anyerror!?CT = null,

        /// Causal self-attention for decoder layers.
        /// Q,K,V: [batch*seq_len, num_heads*head_dim].
        /// attn_bias: optional [num_heads, seq_len, seq_len] additive bias (e.g. relative position bias), or null.
        /// Returns: [batch*seq_len, num_heads*head_dim].
        causalSelfAttention: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT,

        /// Cross-attention: Q from decoder, K/V from encoder.
        /// Q: [batch*dec_seq, num_heads*head_dim], K/V: [batch*enc_seq, num_heads*head_dim].
        /// enc_mask: [batch, enc_seq] with 0=masked, 1=attend.
        /// Returns: [batch*dec_seq, num_heads*head_dim].
        crossAttention: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, enc_mask: ?[]const i64, batch: usize, dec_seq: usize, enc_seq: usize, num_heads: usize, head_dim: usize) anyerror!CT,

        /// Compute T5-style relative position bias.
        /// weight: [num_heads, num_buckets] learned bias table.
        /// Returns: [num_heads, q_len, k_len] additive bias for attention scores.
        relativePositionBias: *const fn (ctx: *anyopaque, weight: CT, q_len: usize, k_len: usize, num_heads: usize, num_buckets: usize, max_distance: usize, bidirectional: bool) anyerror!CT,

        /// Disentangled self-attention with projected relative position
        /// embeddings. Q,K,V are [batch*seq_len, num_heads*head_dim], while
        /// Q_r/K_r are [2*seq_len-1, num_heads*head_dim].
        /// Returns [batch*seq_len, num_heads*head_dim].
        disentangledRelativeAttention: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT,
        disentangledRelativeAttentionCompact: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, relative_ids: []const i64, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!?CT = null,
        compactDebertaRelativeProjectionEnabled: ?*const fn (ctx: *anyopaque, seq_len: usize) bool = null,

        /// Boundary operations as plan-recordable entries
        /// (`gliner_boundary_device.UploadCall` and the calls after it):
        /// the strict F32 device contracts of the GLiNER boundary forward,
        /// on the backend's boundary kernels.
        boundaryUpload: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.UploadCall) anyerror!CT = null,
        boundaryWeight: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.WeightCall) anyerror!CT = null,
        boundaryActivation: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.ActivationCall) anyerror!CT = null,
        /// Read a strict F32 boundary tensor to host memory (fine-tuning and
        /// test readbacks outside plans).
        boundaryDownload: ?*const fn (ctx: *anyopaque, tensor: CT, output: []f32) anyerror!void = null,
        /// Resident preparation of the model's immutable boundary owner:
        /// grant it on a fresh backend, publish derived tables, revoke it.
        boundaryResidentPreparation: ?*const fn (ctx: *anyopaque, enabled: bool) anyerror!void = null,
        boundaryPublishDerived: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.PublishCall) anyerror!void = null,
        boundaryLinear: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.LinearCall) anyerror!CT = null,
        boundaryEmbedding: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.EmbeddingCall) anyerror!CT = null,
        boundaryKernel: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.KernelCall) anyerror!CT = null,
        /// DeBERTa disentangled attention with compact relative rows and a
        /// device mask (`gliner_boundary_device.RelativeAttentionCall`).
        relativeBoundaryAttention: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.RelativeAttentionCall) anyerror!CT = null,
        /// One packed resident Q/K/V projection and the strict FP32 FFN
        /// with its residual norm, with request-local scratch instead of a
        /// request scope's workspace. `boundaryFusedFfnAvailable` reports whether the
        /// device has the fused program.
        boundaryPackedQkv: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.PackedQkvCall) anyerror!gliner_boundary_device.PackedQkvResult = null,
        boundaryFusedFfn: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.FusedFfnRequest) anyerror!CT = null,
        /// The three projections as one entry (one plan node instead of
        /// three), each the same strict linear as `boundaryLinear`.
        boundaryQkv: ?*const fn (ctx: *anyopaque, call: *const gliner_boundary_device.QkvCall) anyerror!gliner_boundary_device.PackedQkvResult = null,
        boundaryFusedFfnAvailable: ?*const fn (ctx: *anyopaque) bool = null,
        /// A copy of `input` (F32) in host-visible storage, written by the
        /// device in the segment that produced it: reading it back then needs
        /// no command of its own, so several readbacks after one segment
        /// share that segment's one wait. Backends whose readbacks cost no
        /// command leave it null.
        stageReadback: ?*const fn (ctx: *anyopaque, input: CT) anyerror!CT = null,

        /// Optional cooperative form. The control is borrowed synchronously;
        /// tiled native kernels check it between bounded GEMM calls. Backends
        /// without this form retain the pre/post-checked legacy operation.
        disentangledRelativeAttentionWithControl: ?*const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, control: ?InferenceExecutionControl) anyerror!CT = null,

        /// Optional accelerator-native packed form. This avoids materializing
        /// five slices and downloading the additive attention bias merely to
        /// reconstruct a padding mask. qkv is [Q;K;V], qr_kr is [Qr;Kr], and
        /// attn_bias is a hard validity mask in the existing
        /// [batch*heads, seq, seq] device tensor: values >= -1e8 are valid and
        /// values < -1e8 are masked. Finite additive score biases are not
        /// supported by this packed operation.
        disentangledRelativeAttentionPacked: ?*const fn (ctx: *anyopaque, qkv: CT, qr_kr: CT, attn_bias: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,

        /// VJP of disentangledRelativeAttention. Given the same inputs plus the
        /// upstream gradient dO ([batch*seq_len, num_heads*head_dim]), returns
        /// the packed gradients stacked on axis 0:
        ///   [dQ (batch*seq rows) ; dK (batch*seq) ; dV (batch*seq) ;
        ///    dQ_r (2*seq-1) ; dK_r (2*seq-1)]  → [3*batch*seq + 2*(2*seq-1), H].
        disentangledRelativeAttentionBackward: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, mask: []const i64, dO: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT,

        /// Packed/mask counterpart of disentangledRelativeAttentionBackward;
        /// attn_bias has the same mask-only threshold contract as the forward op.
        disentangledRelativeAttentionBackwardPacked: ?*const fn (ctx: *anyopaque, qkv: CT, qr_kr: CT, attn_bias: CT, dO: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!CT = null,

        /// CPU only today (no device kernel): the encoder's global and
        /// local-window layers and packed rows' tree segments all lower to
        /// this. `null` means the training graph must fall back to the
        /// dense-bias attention path (see `finetune/laya/graph.zig`).
        segmentTrainingAttentionV1: ?*const fn (ctx: *anyopaque, qkv: CT, control_i32: CT, attrs: ml.graph.SegmentTrainingAttentionAttrs, control: ?InferenceExecutionControl) anyerror!CT = null,
        segmentTrainingAttentionBackwardV1: ?*const fn (ctx: *anyopaque, qkv: CT, control_i32: CT, dO: CT, attrs: ml.graph.SegmentTrainingAttentionAttrs, control: ?InferenceExecutionControl) anyerror!CT = null,

        /// Optional destructive softmax over the last dimension. When this
        /// returns a tensor, the backend may have reused `input`'s storage, so
        /// callers must only use it when `input` is at last use.
        softmaxConsume: ?*const fn (ctx: *anyopaque, input: CT, dim: u32) anyerror!?CT = null,

        /// Optional destructive log-softmax over the last dimension. Same
        /// ownership contract as `softmaxConsume`.
        logSoftmaxConsume: ?*const fn (ctx: *anyopaque, input: CT, dim: u32) anyerror!?CT = null,

        /// Windowed self-attention over image tokens laid out as
        /// [batch*height*width, dim]. The backend handles padding into
        /// non-overlapping windows, QKV projection, attention, projection,
        /// and unpadding back to the original token layout.
        windowedSelfAttention: *const fn (
            ctx: *anyopaque,
            input: CT,
            norm_weight: CT,
            norm_bias: CT,
            qkv_weight: CT,
            qkv_bias: CT,
            proj_weight: CT,
            proj_bias: CT,
            batch: usize,
            height: usize,
            width: usize,
            dim: usize,
            num_heads: usize,
            window_size: usize,
        ) anyerror!CT,

        /// Grouped channel self-attention over [batch*seq_len, dim] tokens.
        /// The backend handles layer norm, QKV projection, grouped channel
        /// attention, and output projection.
        channelSelfAttention: *const fn (
            ctx: *anyopaque,
            input: CT,
            norm_weight: CT,
            norm_bias: CT,
            qkv_weight: CT,
            qkv_bias: CT,
            proj_weight: CT,
            proj_bias: CT,
            batch: usize,
            seq_len: usize,
            dim: usize,
            groups: usize,
        ) anyerror!CT,

        /// 2D convolution over image tokens stored as [batch*height*width, channels].
        /// The backend reshapes to image layout, runs conv2d, then reshapes back
        /// to token layout [batch*out_h*out_w, out_channels].
        tokenGridConv2d: *const fn (
            ctx: *anyopaque,
            input: CT,
            weight: CT,
            bias: CT,
            batch: usize,
            in_channels: usize,
            out_channels: usize,
            height: usize,
            width: usize,
            kernel_h: usize,
            kernel_w: usize,
            stride_h: usize,
            stride_w: usize,
            padding_h: usize,
            padding_w: usize,
            groups: usize,
        ) anyerror!CT,

        /// Element-wise multiplication. Result is a new tensor; inputs are NOT freed.
        multiply: *const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!CT,

        /// 1D convolution: input:[batch, in_ch, time], weight:[out_ch, in_ch, kernel], bias:[out_ch]
        /// Returns [batch, out_ch, out_time] where out_time = (time + 2*padding - kernel) / stride + 1.
        conv1d: *const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, batch: usize, in_channels: usize, out_channels: usize, time_steps: usize, kernel_size: usize, stride: usize, padding: usize) anyerror!CT,

        /// 2D convolution: input:[batch, in_ch, height, width],
        /// weight:[out_ch, in_ch/groups, kernel_h, kernel_w], bias:[out_ch].
        /// Returns [batch, out_ch, out_h, out_w].
        conv2d: *const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, batch: usize, in_channels: usize, out_channels: usize, height: usize, width: usize, kernel_h: usize, kernel_w: usize, stride_h: usize, stride_w: usize, padding_h: usize, padding_w: usize, groups: usize) anyerror!CT,
        conv2dPadded: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, bias: CT, batch: usize, in_channels: usize, out_channels: usize, height: usize, width: usize, kernel_h: usize, kernel_w: usize, stride_h: usize, stride_w: usize, padding_h: usize, padding_w: usize, groups: usize, bottom: usize, right: usize) anyerror!CT = null,
        /// Exact NCHW transposed convolution. Backends that do not implement
        /// this operation must leave it null rather than treating it as Conv.
        convTranspose: ?*const fn (ctx: *anyopaque, request: *const ConvTransposeRequest) anyerror!CT = null,
        /// Exact local pooling; an absent callback is an unsupported operation.
        averagePool: ?*const fn (ctx: *anyopaque, input: CT, attrs: *const ml.graph.node.AveragePoolAttrs) anyerror!CT = null,

        /// Apply rotary position embeddings (RoPE) in-place.
        /// input: [total, dim] where total = batch*seq_len.
        /// Rotates pairs of dimensions using sin/cos of position-dependent angles.
        rope: *const fn (ctx: *anyopaque, input: CT, seq_len: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, position_offset: usize, consecutive_pairs: bool) anyerror!CT,

        /// Qwen3-VL interleaved multi-axis RoPE. `positions` is axis-major
        /// [temporal][height][width], with `token_count` entries per axis.
        /// Returns null when the backend has no strict device implementation.
        mrope: ?*const fn (ctx: *anyopaque, input: CT, token_count: usize, head_dim: usize, theta: f32, freq_scale: f32, positions: []const u32, sections: [3]u32) anyerror!?CT = null,

        /// The same device op accepts physical heads wider than their rotary prefix.
        mrope_strided_prefix: bool = false,

        /// The most rows a model should give one prompt append (a prefill
        /// chunk) on this backend, where that is narrower than the model's
        /// own widest; 0 leaves the model's. A backend sets it where wider
        /// appends stop buying throughput and their temporaries take the
        /// memory the weights share (`metal_compute.zig`).
        prompt_append_rows: u32 = 0,

        /// `mrope` with the positions on the device (`[3 * token_count]`
        /// I32, axis-major), so a recorded device frame (a CUDA graph)
        /// relaunches over new positions. Null when the backend has none.
        mropeTensor: ?*const fn (ctx: *anyopaque, input: CT, token_count: usize, head_dim: usize, theta: f32, freq_scale: f32, positions: CT, sections: [3]u32) anyerror!?CT = null,

        /// Qwen3-VL vision RoPE. `positions` is axis-major [height][width].
        /// Each axis owns half of the rotary frequencies in every head.
        embeddingHeadPrepare: ?*const fn (ctx: *anyopaque, input: CT, weight: ?CT, gather: ?CT, params: EmbeddingHeadParams) anyerror!CT = null,
        visionNormRope: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, params: VisionNormRopeParams) anyerror!?CT = null,
        visionRope: ?*const fn (ctx: *anyopaque, input: CT, token_count: usize, head_dim: usize, theta: f32, positions: []const u32) anyerror!?CT = null,

        /// Apply scalar multiply and RoPE in one backend op. Used by Gemma
        /// variants that pre-scale Q before attention.
        ropeScaled: ?*const fn (ctx: *anyopaque, input: CT, scale: f32, seq_len: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, position_offset: usize, consecutive_pairs: bool) anyerror!?CT = null,

        /// Apply rotary position embeddings with per-item query lengths and
        /// position offsets for mixed prefill+decode batches.
        ropePerItem: *const fn (ctx: *anyopaque, input: CT, batch: usize, max_seq_len: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, query_lengths: []const usize, position_offsets: []const usize, consecutive_pairs: bool) anyerror!CT,

        /// Causal self-attention with grouped-query attention (GQA) support.
        /// Q: [batch*seq, num_heads*head_dim], K/V: [batch*seq, num_kv_heads*head_dim].
        /// num_kv_heads <= num_heads; heads are repeated as needed.
        /// attn_bias: optional additive bias, or null.
        /// Returns: [batch*seq, num_heads*head_dim].
        gqaCausalAttention: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize) anyerror!CT,

        /// Backend entry point for paged or streaming GQA attention.
        /// Current dense backends may fall back to gqaCausalAttention until
        /// they grow true paged KV implementations.
        gqaPagedAttention: *const fn (ctx: *anyopaque, Q: CT, K: CT, V: CT, attn_bias: ?CT, attention: AttentionContext, batch: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize) anyerror!CT,

        /// Create a tensor from raw f32 data. The data is copied (caller retains ownership).
        fromFloat32: *const fn (ctx: *anyopaque, data: []const f32) anyerror!CT,

        /// Create a tensor from raw f32 data with an explicit logical shape.
        /// Backends that are shape-agnostic may ignore `shape`.
        fromFloat32Shape: *const fn (ctx: *anyopaque, data: []const f32, shape: []const i32) anyerror!CT,

        /// A read-only host borrow. The caller retains storage through every
        /// operation and frees the tensor before releasing the source memory.
        fromBorrowedFloat32Shape: ?*const fn (*anyopaque, []const f32, []const i32) anyerror!CT = null,
        /// Synchronous contiguous host views, valid only while the tensor lives.
        /// Write access must reject immutable, strided or shared storage.
        hostFloat32Read: ?*const fn (*anyopaque, CT) anyerror!?[]const f32 = null,
        hostFloat32Write: ?*const fn (*anyopaque, CT) anyerror!?[]f32 = null,

        /// Create a tensor from raw i32 data with an explicit logical shape.
        /// Backends may leave this null when they do not support integer tensors.
        fromInt32Shape: ?*const fn (ctx: *anyopaque, data: []const i32, shape: []const i32) anyerror!?CT = null,

        /// Optional exact graph-constant import. Copies bytes and shape; return
        /// null to retain the backend's legacy numeric-constant path.
        /// Bounded model-owned prepared F32 constants. A null value performs
        /// lookup; publication snapshots a completed value and returns a new
        /// caller-owned handle. Keys describe immutable model computations.
        modelConstant: ?*const fn (ctx: *anyopaque, key: []const u8, value: ?CT) anyerror!?CT = null,
        /// Upload a snapshot that may be used only as a read-only operand.
        fromReadOnlyBytes: ?*const fn (*anyopaque, []const u8, GraphDType, []const i64) anyerror!?CT = null,
        fromConstantBytes: ?*const fn (ctx: *anyopaque, data: []const u8, dtype: GraphDType, shape: []const i64) anyerror!?CT = null,

        /// Copy tensor data to a caller-owned f32 slice.
        toFloat32: *const fn (ctx: *anyopaque, tensor: CT, allocator: std.mem.Allocator) anyerror![]f32,

        /// Return caller-owned raw tensor bytes when the backend can export a
        /// tensor in its native logical dtype without widening through f32.
        exportTensorData: ?*const fn (ctx: *anyopaque, tensor: CT, allocator: std.mem.Allocator) anyerror!?ExportTensorData = null,

        /// Read an ordered set of i32 scalar tensors in a single host transfer.
        readTokenIds: ?*const fn (ctx: *anyopaque, tensors: []const CT, ids: []u32) anyerror!void = null,
        /// Enqueue a backend-side i32 scalar download without blocking the
        /// caller. The returned handle must be finished or drained before the
        /// backend is destroyed. Backends return null when unsupported.
        beginI32ScalarDownload: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!?PendingI32ScalarDownload = null,
        finishI32ScalarDownload: ?*const fn (ctx: *anyopaque, pending: PendingI32ScalarDownload) anyerror!i32 = null,
        drainI32ScalarDownload: ?*const fn (ctx: *anyopaque, pending: PendingI32ScalarDownload) anyerror!void = null,

        /// Clone a tensor into a new backend handle with the requested logical
        /// shape without requiring host materialization. Backends may alias
        /// immutable device storage when lifetime/refcounting makes that safe.
        cloneTensorShape: ?*const fn (ctx: *anyopaque, tensor: CT, shape: []const i32) anyerror!?CT = null,

        /// Strict retained-training operations. Unsupported geometry or
        /// storage must return an error, never execute a host fallback.
        residentTrainingPrimitive: ?*const fn (ctx: *anyopaque, request: *const resident_training.Request, limits: resident_training.Limits, control: ?InferenceExecutionControl) anyerror!CT = null,

        /// Physically independent resident capture. A retained alias is not
        /// sufficient because a later graph operation may donate its input.
        snapshotTensorShape: ?*const fn (ctx: *anyopaque, tensor: CT, shape: []const i32) anyerror!CT = null,
        residentTrainingNorm: ?*const fn (ctx: *anyopaque, inputs: []const resident_training.NormInput, limits: resident_training.NormLimits, control: ?InferenceExecutionControl) anyerror!resident_training.NormSummary = null,
        residentTrainingValidate: ?*const fn (ctx: *anyopaque, inputs: []const resident_training.ValidationInput, limits: resident_training.ValidationLimits, control: ?InferenceExecutionControl) anyerror!resident_training.ValidationSummary = null,
        residentTrainingInstruction: ?*const fn (ctx: *anyopaque, instruction: *const resident_program.Instruction, inputs: []const CT, limits: resident_program.Limits, control: ?InferenceExecutionControl) anyerror!CT = null,
        /// Open a command batch owned by one resident training transaction.
        /// Resident operations then encode into it instead of each submitting
        /// and waiting; reductions that read results back synchronize it.
        /// Returns false when the backend has no batching.
        residentTrainingBeginBatch: ?*const fn (ctx: *anyopaque) anyerror!bool = null,
        /// Submit and wait for (commit) or discard (cancel) the open batch.
        residentTrainingEndBatch: ?*const fn (ctx: *anyopaque, commit: bool) anyerror!void = null,

        /// Copy a tensor from another backend instance into this backend
        /// without host materialization when the two backends are compatible.
        /// Backends return null when unsupported.
        /// Receives an independently owned dense F32 result after peer copy
        /// declined. The caller has resolved the runtime shape and checked its extent.
        receiveFloat32: ?*const fn (*const ComputeBackend, *const ComputeBackend, CT, []const i32, usize) anyerror!?CT = null,
        copyTensorFromBackend: ?*const fn (ctx: *anyopaque, source: *const ComputeBackend, src_tensor: CT) anyerror!?CT = null,
        /// Serve weight names that start with `prefix` from `companion`, a
        /// backend of the same kind on the same device, with the prefix
        /// removed. The tensors stay the companion's (one copy, freed through
        /// it); this backend's kernels read them. Used to run a drafter in the
        /// target's plan. A null companion detaches. False declines.
        attachCompanionWeights: ?*const fn (ctx: *anyopaque, prefix: []const u8, companion: ?*const ComputeBackend) anyerror!bool = null,

        /// Return the logical tensor dtype when the backend can report it.
        tensorDType: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!tensor_mod.DType = null,

        /// Return a caller-owned logical tensor shape when the backend can report one.
        tensorShape: ?*const fn (ctx: *anyopaque, tensor: CT, allocator: std.mem.Allocator) anyerror![]i64 = null,

        /// Return whether the tensor's logical shape matches the provided
        /// shape without requiring a caller-owned shape allocation.
        tensorShapeMatches: ?*const fn (ctx: *anyopaque, tensor: CT, shape: []const i64) anyerror!?bool = null,

        /// Force backend completion for work producing this tensor.
        /// Backends may leave this null if they do not support explicit sync.
        evalTensor: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!void = null,

        // Device-resident training capability.  These operations deliberately
        // live on ComputeBackend instead of a concrete Metal/CUDA type so the
        // generic autodiff trainer can retain parameters, gradients and Adam
        // state without knowing which accelerator owns them.
        trainingOverwriteF32: ?*const fn (ctx: *anyopaque, tensor: CT, data: []const f32, shape: []const i32) anyerror!void = null,
        trainingZeroF32: ?*const fn (ctx: *anyopaque, elem_count: usize, shape: []const i32) anyerror!CT = null,
        /// A fresh, mutable f32 tensor with unspecified contents, the
        /// destination of the out-of-place training entries below.
        trainingFreshF32: ?*const fn (ctx: *anyopaque, shape: []const i32) anyerror!CT = null,
        /// `accum = first ? grad * scale : accum + grad * scale`, in place.
        trainingAccumulateF32: ?*const fn (ctx: *anyopaque, accum: CT, grad: CT, elem_count: usize, scale: f32, first: bool) anyerror!void = null,
        /// In-place AdamW over a batch of parameters.
        trainingAdamWManyF32: ?*const fn (ctx: *anyopaque, request: *const TrainingAdamWManyRequest) anyerror!void = null,
        /// Writes the caller's fresh outputs; see the request.
        trainingAccumulateIntoManyF32: ?*const fn (ctx: *anyopaque, request: *const TrainingAccumulateIntoManyRequest) anyerror!void = null,
        /// AdamW that only reads weight/m/v, writing the caller's fresh
        /// outputs; see the request.
        trainingAdamWIntoManyF32: ?*const fn (ctx: *anyopaque, request: *const TrainingAdamWIntoManyRequest) anyerror!void = null,
        trainingSumSquaresManyF32: ?*const fn (ctx: *anyopaque, request: *const TrainingSumSquaresManyRequest) anyerror!f32 = null,
        /// Frozen-readout training kernels with device-resident status; see
        /// the requests. All write their tensor operands.
        trainingGemmF32: ?*const fn (ctx: *anyopaque, request: *const TrainingGemmRequest) anyerror!void = null,
        trainingVocabularyLossF32: ?*const fn (ctx: *anyopaque, request: *const TrainingVocabularyLossRequest) anyerror!void = null,
        trainingNormsF32: ?*const fn (ctx: *anyopaque, request: *const TrainingNormsRequest) anyerror!void = null,
        trainingAdamWStepF32: ?*const fn (ctx: *anyopaque, request: *const TrainingAdamWStepRequest) anyerror!void = null,
        trainingAllReduceF32: ?*const fn (ctx: *anyopaque, request: *const TrainingAllReduceRequest) anyerror!void = null,
        synchronize: ?*const fn (ctx: *anyopaque) anyerror!void = null,

        /// Return the argmax token id from the last row of a [rows, dim] tensor.
        /// Backends may return null when they do not provide a specialized path.
        argmaxLastRow: ?*const fn (ctx: *anyopaque, tensor: CT, rows: usize, dim: usize) anyerror!?u32 = null,

        /// Strict host scan semantics: start at column zero and replace only
        /// on greater values. A leading NaN wins. Null requests a row readback.
        argmaxLastRowFirstSeeded: ?*const fn (ctx: *anyopaque, tensor: CT, rows: usize, dim: usize) anyerror!?u32 = null,

        /// Return argmax token ids for a contiguous row range of a [rows, dim]
        /// tensor. Backends may return null to use repeated argmaxLastRow calls.
        argmaxRows: ?*const fn (ctx: *anyopaque, tensor: CT, row_start: usize, row_count: usize, dim: usize, allocator: std.mem.Allocator) anyerror!?[]u32 = null,

        /// Return argmax token ids for a contiguous row range while masking a
        /// small list of suppressed token ids.
        argmaxRowsSuppress: ?*const fn (ctx: *anyopaque, tensor: CT, row_start: usize, row_count: usize, dim: usize, suppress_token_ids: []const i32, allocator: std.mem.Allocator) anyerror!?[]u32 = null,

        /// Return the argmax token id as a backend tensor while masking a small
        /// list of suppressed token ids. Used by pure-greedy decode paths that
        /// must avoid full-logit host transfers.
        argmaxLastRowSuppressTensor: ?*const fn (ctx: *anyopaque, tensor: CT, rows: usize, dim: usize, suppress_token_ids: []const i32) anyerror!?CT = null,
        /// The greedy token of a one-row logits tensor as a device integer
        /// tensor of one element, for `embeddingLookupTensor`, computed
        /// without a host read.
        argmaxTokenTensor: ?*const fn (ctx: *anyopaque, logits: CT, dim: usize, suppress_token_ids: []const i32) anyerror!?CT = null,
        /// The greedy token of a cluster-screened vocabulary head as a device
        /// integer tensor of one element (`ClusterScreenedArgmaxRequest`),
        /// computed without a host read.
        clusterScreenedArgmaxTensor: ?*const fn (ctx: *anyopaque, request: *const ClusterScreenedArgmaxRequest) anyerror!?CT = null,
        /// Whisper's constrained choice statistics (`whisperLogitsStatsEncode`)
        /// of a `[1, out_dim]` F32 logits row as a 16-float device tensor.
        /// `words` is an int32 device tensor: the timestamp window
        /// (text_allowed, ts_min, ts_max), then `params.suppress_count`
        /// suppressed ids; `params.mode` must be
        /// `whisper_logits_mode_device_window` and its window fields are
        /// ignored. A plan defers it like any op, so a decode step chooses on
        /// the device and reads back sixteen floats. Null declines.
        rowSelectionStats: ?*const fn (ctx: *anyopaque, logits: CT, words: CT, params: *const WhisperLogitsParams) anyerror!?CT = null,
        /// Whisper's constrained choice over a `[1, out_dim]` device logits
        /// row (`whisperLogitsStatsEncode`): the statistics land in
        /// `params.stats_slot` and, with `whisper_logits_mode_choose`, the
        /// token in `params.token_slot`, where the next step's
        /// `embeddingLookupDeviceToken` reads it. A write a plan defers into
        /// its frame like a cache write, so a pipelined decode step chooses
        /// on the device. False declines.
        encodeLogitsChoice: ?*const fn (ctx: *anyopaque, logits: CT, params: *const WhisperLogitsParams, suppress_ids: []const i32) anyerror!bool = null,
        /// Self-attention Q, K and V of decoder rows (one dispatch for a single
        /// row where the backend fuses them), K and V written into the rows
        /// from `position` of the preallocated `keys` and
        /// `values` caches (`QkvIntoCacheRequest`; the position apart, so a
        /// plan sees it as the step's scalar); returns Q. Null declines
        /// before writing, and the caller projects and writes them apart.
        qkvIntoCache: ?*const fn (ctx: *anyopaque, request: *const QkvIntoCacheRequest, position: usize) anyerror!?CT = null,
        /// Row `row` of a `[rows, dim]` device table (a decode step's
        /// position embedding), without uploading the index: a view where
        /// the backend can. The caller frees it. Null declines.
        embeddingRow: ?*const fn (ctx: *anyopaque, weight: CT, row: usize, dim: usize) anyerror!?CT = null,

        /// Sample a token id from the last row of a [rows, dim] tensor.
        /// Backends may return null to fall back to host materialization.
        sampleLastRow: ?*const fn (ctx: *anyopaque, request: *const SampleLastRowRequest) anyerror!?u32 = null,

        /// Compute argmax(input @ weight^T) for the last input row without
        /// materializing the full logits matrix. Backends may return null to
        /// use the ordinary linear + argmax path.
        linearNoBiasArgmaxLastRow: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?u32 = null,

        /// Compute argmax(input @ weight^T) for the last input row and return
        /// the token id as a backend tensor. Used by decode paths that want to
        /// feed the next token back into the backend without a host upload.
        linearNoBiasArgmaxLastRowTensor: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT = null,

        /// Compute argmax(input @ weight^T) for the last input row while
        /// masking a small list of suppressed token ids, returning the token id
        /// as a backend tensor.
        linearNoBiasArgmaxLastRowSuppressTensor: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize, suppress_token_ids: []const i32) anyerror!?CT = null,

        /// Compute argmax(input @ weight^T) for every row in a contiguous
        /// input tensor while masking a small list of suppressed token ids.
        /// Returns host token ids because speculative verification needs to
        /// compare them against draft tokens on the CPU control path.
        linearNoBiasArgmaxRowsSuppress: ?*const fn (ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize, suppress_token_ids: []const i32, allocator: std.mem.Allocator) anyerror!?[]u32 = null,

        /// Gather one paged-KV layer from backend-owned cache state into
        /// host-owned row-major `f32` buffers. Returns null when unsupported.
        gatherPagedKvLayerCache: ?*const fn (ctx: *anyopaque, allocator: std.mem.Allocator, kv: KvCacheView, token_count: usize, layer_index: usize) anyerror!?PagedKvLayerCacheRows = null,

        /// Seed one paged-KV layer back into backend-owned cache state from
        /// host-owned row-major `f32` buffers. Returns false when unsupported.
        seedPagedKvLayerCache: ?*const fn (ctx: *anyopaque, kv: KvCacheView, token_count: usize, layer_index: usize, k_rows_host: []const f32, v_rows_host: []const f32) anyerror!bool = null,

        /// Snapshot direct-family timing counters that the whole-model Metal
        /// executor uses for attribution. Backends that do not support this
        /// can leave it null and the snapshot will be zeroed.
        directFamilyTimingSnapshot: ?*const fn (ctx: *anyopaque) DirectFamilyTimingSnapshot = null,

        /// Snapshot backend-owned debug timing counters for diagnostic
        /// printing. Backends that do not support this can leave it null.
        debugTimingSnapshot: ?*const fn (ctx: *anyopaque) BackendDebugTimingSnapshot = null,
        /// Cold owner configuration. Raw backend callers must quiesce all
        /// compute/metadata users; Session configuration acquires its published
        /// execution gate when present. Never invoked by a dispatch scope.
        enableRuntimeObservation: ?*const fn (ctx: *anyopaque) void = null,
        /// Register already-installed owners in the submitting thread only.
        /// This hook must not replace allocators or install shared pointers.
        registerRuntimeObservation: ?*const fn (ctx: *anyopaque) void = null,
        modelStorageInventory: ?*const fn (ctx: *anyopaque, allocator: std.mem.Allocator) anyerror!?@import("../execution/storage_inventory.zig").Snapshot = null,

        /// Reset backend-owned debug timing counters for diagnostic
        /// printing. Backends that do not support this can leave it null.
        resetDebugTimingStats: ?*const fn (ctx: *anyopaque) void = null,

        /// Apply a two-linear FFN strip (`linear -> activation -> linear ->
        /// residual add`) inside one backend-owned whole-token submission and
        /// return the post-residual [1, hidden_size] tensor.
        runDenseFfnResidual: ?*const fn (ctx: *anyopaque, request: *const RunDenseFfnResidualRequest) anyerror!?CT = null,

        /// Apply a gated FFN strip (`linear_pair -> activation(first) ->
        /// multiply(second) -> linear -> residual add`) inside one backend-
        /// owned whole-token submission and return the post-residual
        /// [1, hidden_size] tensor.
        runGatedFfnResidual: ?*const fn (ctx: *anyopaque, request: *const RunGatedFfnResidualRequest) anyerror!?CT = null,

        /// Apply a gated FFN strip without a residual epilogue. Backends may
        /// fuse gate/up projection, activation/multiply, and down projection.
        gatedFfnNoBias: ?*const fn (ctx: *anyopaque, request: *const GatedFfnNoBiasRequest) anyerror!?CT = null,

        /// Run a whole pre-norm causal self-attention sublayer, residual
        /// included (`PreNormCausalAttentionRequest`). Null when the backend
        /// declines; the caller then runs the separate steps.
        preNormCausalAttention: ?*const fn (ctx: *anyopaque, request: *const PreNormCausalAttentionRequest) anyerror!?CT = null,

        /// Rank-r adapter epilogue: `base + scale * down @ up^T` with F32
        /// `base [rows, out_dim]`, `down [rows, rank]` and `up [out_dim, rank]`
        /// into a new tensor (`base` is not modified). Null falls back to
        /// the unfused linear, scale and add.
        loraUpAdd: ?*const fn (ctx: *anyopaque, base: CT, down: CT, up: CT, rows: usize, rank: usize, out_dim: usize, scale: f32) anyerror!?CT = null,

        /// Execute a qLen=1 decoder attention step for the backend-owned
        /// path. Backends may return null to fall back to the ordinary
        /// attention path.
        runAttention: ?*const fn (ctx: *anyopaque, request: *const RunAttentionRequest) anyerror!?CT = null,

        /// Execute DeepSeek V4 compressed/hybrid attention with backend-owned
        /// cache state. Backends may return null to use the host reference
        /// compressed cache.
        runDeepSeekV4CompressedAttention: ?*const fn (ctx: *anyopaque, request: *const DeepSeekV4CompressedAttentionRequest) anyerror!?CT = null,

        /// Seed or extend backend-owned paged-attention span state during
        /// prefill using the current K/V suffix. Backends may return false to
        /// indicate unsupported or ignored.
        seedPagedAttentionSpan: ?*const fn (ctx: *anyopaque, request: *const SeedPagedAttentionSpanRequest) anyerror!bool = null,

        /// Execute a qLen=1 decoder attention readout followed by a prepared
        /// output projection slot and residual add inside one backend-owned
        /// path. Backends may return null to fall back to split ops.
        runAttentionResidual: ?*const fn (ctx: *anyopaque, request: *const RunAttentionResidualRequest) anyerror!?CT = null,

        /// Apply a previously computed attention output through the prepared
        /// output projection slot, optional RMS norms, and residual add inside
        /// one backend-owned device path. Backends may return null to fall
        /// back to split ops.
        runAttentionOutputResidual: ?*const fn (ctx: *anyopaque, request: *const RunAttentionOutputResidualRequest) anyerror!?CT = null,

        /// Execute a qLen=1 paged-attention step, prepared output projection,
        /// residual add, FFN norm, and dense FFN strip inside one backend-
        /// owned whole-token block path. Backends may return null to fall
        /// back to the split attention + FFN path.
        runDenseDecoderBlock: ?*const fn (ctx: *anyopaque, request: *const RunDenseDecoderBlockRequest) anyerror!?CT = null,

        /// Execute a qLen=1 paged-attention step, prepared output projection,
        /// residual add, FFN norm, and gated FFN strip inside one backend-
        /// owned whole-token block path. Backends may return null to fall
        /// back to the split attention + FFN path.
        runGatedDecoderBlock: ?*const fn (ctx: *anyopaque, request: *const RunGatedDecoderBlockRequest) anyerror!?CT = null,

        /// Reshape a 2D tensor to a new 2D shape (same total elements).
        /// Backends that don't track tensor shapes may leave this null.
        reshape2d: ?*const fn (ctx: *anyopaque, input: CT, rows: usize, cols: usize) anyerror!CT = null,

        /// Slice the last dimension of a 2D tensor: [rows, D] → [rows, stop-start].
        sliceLastDim: ?*const fn (ctx: *anyopaque, input: CT, start: usize, stop: usize) anyerror!CT = null,

        // ── Primitive ops for training (all optional) ────────────────
        // These enable execution of lowered/gradient graphs through real
        // backends. Backends that don't support training leave them null.

        /// Element-wise subtraction: a - b.
        subtract: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!CT = null,
        /// Element-wise division: a / b.
        divide: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!CT = null,
        /// Element-wise negation: -a.
        negate: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise square root.
        sqrtOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise reciprocal square root: 1/sqrt(a).
        rsqrtOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise exp.
        expOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise natural log.
        logOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise sin.
        sinOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise cos.
        cosOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise tanh (primitive, distinct from fused tanh_act).
        tanhOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise erf (Gauss error function).
        erfOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise absolute value.
        absOp: ?*const fn (ctx: *anyopaque, a: CT) anyerror!CT = null,
        /// Element-wise less-than comparison: result[i] = a[i] < b[i] ? 1.0 : 0.0.
        lessThan: ?*const fn (ctx: *anyopaque, a: CT, b: CT) anyerror!CT = null,
        /// Element-wise select: result[i] = cond[i] != 0 ? on_true[i] : on_false[i].
        whereSelect: ?*const fn (ctx: *anyopaque, cond: CT, on_true: CT, on_false: CT) anyerror!CT = null,
        /// Reduce sum along given axes. Shape metadata passed separately.
        reduceSumOp: ?*const fn (ctx: *anyopaque, input: CT, axes: []const u8, input_shape: []const i64) anyerror!CT = null,
        /// Reduce max along given axes.
        reduceMaxOp: ?*const fn (ctx: *anyopaque, input: CT, axes: []const u8, input_shape: []const i64) anyerror!CT = null,
        /// Reduce mean along given axes.
        reduceMeanOp: ?*const fn (ctx: *anyopaque, input: CT, axes: []const u8, input_shape: []const i64) anyerror!CT = null,
        /// Argmax along an axis, returning index values.
        argmaxOp: ?*const fn (ctx: *anyopaque, input: CT, axis: u8, keepdims: bool, input_shape: []const i64) anyerror!CT = null,
        /// Reshape tensor to new shape (same total elements).
        reshapeOp: ?*const fn (ctx: *anyopaque, input: CT, new_shape: []const i64) anyerror!CT = null,
        /// Transpose tensor according to permutation.
        transposeOp: ?*const fn (ctx: *anyopaque, input: CT, perm: []const u8, input_shape: []const i64) anyerror!CT = null,
        /// Broadcast input to target shape along given axes.
        broadcastInDimOp: ?*const fn (ctx: *anyopaque, input: CT, target_shape: []const i64, broadcast_axes: []const u8, input_shape: []const i64) anyerror!CT = null,
        /// Generalized dot product (matmul with contracting/batch dims).
        dotGeneralOp: ?*const fn (ctx: *anyopaque, lhs: CT, rhs: CT, lhs_shape: []const i64, rhs_shape: []const i64, lhs_contracting: []const u8, rhs_contracting: []const u8, lhs_batch: []const u8, rhs_batch: []const u8) anyerror!CT = null,
        /// Group several same-shape 2D dot products in one backend runtime call.
        dotGeneral2DMany: ?*const fn (ctx: *anyopaque, request: *const DotGeneral2DManyRequest) anyerror!?DotGeneral2DManyResult = null,
        /// Scatter-add: accumulate updates into a zeroed output using indices.
        scatterAddOp: ?*const fn (ctx: *anyopaque, input: CT, indices: CT, input_shape: []const i64, indices_shape: []const i64, axis: u8) anyerror!CT = null,
        /// Gather rows from `input + bias` without materializing the full
        /// bias-added table. Bias is applied along the last dimension.
        gatherAddBiasAxis0Op: ?*const fn (ctx: *anyopaque, input: CT, bias: CT, indices: CT, input_shape: []const i64) anyerror!?CT = null,
        /// Gather elements along an axis using indices.
        gatherOp: ?*const fn (ctx: *anyopaque, input: CT, indices: CT, axis: u8, input_shape: []const i64) anyerror!CT = null,
        /// Slice a tensor with starts/limits/strides per axis.
        sliceOp: ?*const fn (ctx: *anyopaque, input: CT, starts: []const i64, limits: []const i64, strides: []const i64, input_shape: []const i64) anyerror!CT = null,
        /// Concatenate tensors along an axis (primitive version).
        concatPrimOp: ?*const fn (ctx: *anyopaque, a: CT, b: CT, axis: u8, a_shape: []const i64, b_shape: []const i64) anyerror!CT = null,
        /// Softmax along last dimension: exp(x-max)/sum(exp(x-max)).
        /// `last_dim_size` is the size of the last dimension (not an axis index).
        softmaxOp: ?*const fn (ctx: *anyopaque, input: CT, last_dim_size: u32) anyerror!CT = null,
        /// Log-softmax along last dimension: x - max - log(sum(exp(x-max))).
        /// `last_dim_size` is the size of the last dimension (not an axis index).
        logSoftmaxOp: ?*const fn (ctx: *anyopaque, input: CT, last_dim_size: u32) anyerror!CT = null,
        /// Compute selected log-softmax values from a row-major logits matrix
        /// without materializing the full log-probability matrix. Backends
        /// return null when no fused resident implementation is available.
        selectedTokenLogprobs: ?*const fn (ctx: *anyopaque, logits: CT, row_indices: []const u32, token_ids: []const u32, rows: usize, vocab_size: usize) anyerror!?CT = null,
        /// Two selected logits from a frozen tied language-model head.
        selectedTiedHeadLogits: ?*const fn (ctx: *anyopaque, request: *const SelectedTiedHeadLogitsRequest) anyerror!CT = null,
        /// d_hidden for the selected tied-head projection.
        selectedTiedHeadBackward: ?*const fn (ctx: *anyopaque, request: *const SelectedTiedHeadBackwardRequest) anyerror!CT = null,
        /// GLiNER-style masked BCE-with-logits scalar loss.
        maskedBceWithLogitsLoss: ?*const fn (ctx: *anyopaque, request: *const MaskedBceWithLogitsRequest) anyerror!CT = null,
        /// Gradient of masked BCE-with-logits with respect to logits.
        maskedBceWithLogitsBackward: ?*const fn (ctx: *anyopaque, request: *const MaskedBceWithLogitsBackwardRequest) anyerror!CT = null,

        /// Download multiple tensors to f32 in a single backend round-trip.
        /// Backends that support batched eval (e.g. a backend eval with a vector of
        /// arrays) should implement this to reduce GPU sync overhead.
        /// Default (null): sequential toFloat32 calls used by the wrapper below.
        toFloat32Batch: ?*const fn (ctx: *anyopaque, cts: []const CT, allocator: std.mem.Allocator) anyerror![][]f32 = null,

        /// GPU-accelerated LoRA gradient accumulation. Writes into grad_a/grad_b (overwrites, not +=).
        /// If null, caller falls back to CPU accumulateLinearLoRAGrads.
        ///
        /// Shapes (inference convention):
        ///   lora_a: [rank, in_features]
        ///   lora_b: [out_features, rank]
        ///   grad_a: [rank, in_features]  — overwritten on return
        ///   grad_b: [out_features, rank] — overwritten on return
        ///   inputs: [rows, in_features]
        ///   output_grads: [rows, out_features]
        accumulateLoRAGrads: ?*const fn (
            ctx: *anyopaque,
            allocator: std.mem.Allocator,
            grad_a: []f32,
            grad_b: []f32,
            inputs: []const f32,
            output_grads: []const f32,
            lora_a: []const f32,
            lora_b: []const f32,
            rows: usize,
            in_features: usize,
            out_features: usize,
            rank: usize,
            scale: f32,
        ) anyerror!void = null,
    };

    // Convenience wrappers
    pub fn deinit(self: *const ComputeBackend) void {
        self.vtable.deinitBackend(self.ptr);
    }
    pub fn deinitWithCleanup(self: *const ComputeBackend, current: @import("../execution/cleanup_context.zig").Context) void {
        if (self.vtable.cold_cleanup_services) |services| if (services.accepts(self.vtable)) {
            if (services.deinit_backend) |close| {
                close(self, current);
                return;
            }
        };
        self.deinit();
    }

    /// Retire identity-keyed projection bindings before releasing their input.
    pub fn freeProjectionInput(self: *const ComputeBackend, tensor: CT, retention: ProjectionInputRetention) void {
        if (self.vtable.regions.sequence_projection.retireInput) |retire| retire(self.ptr, tensor, retention);
        self.free(tensor);
    }

    pub fn free(self: *const ComputeBackend, tensor: CT) void {
        // This is the actual caller-owned receiving header, never provider or
        // Engine ancestry. Borrow its explicit synchronous cleanup only while
        // the invocation owns this header; durable exports strip call_context.
        if (self.call_context) |context| {
            self.freeWithCleanup(tensor, context.cleanup);
            return;
        }
        self.vtable.freeTensor(self.ptr, tensor);
    }

    pub fn freeWithBoundary(self: *const ComputeBackend, tensor: CT, boundary: ?*const @import("../execution/retirement_sink.zig").Epoch) void {
        self.freeWithCleanup(tensor, .{ .boundary = boundary });
    }
    /// Synchronous cleanup only. The selected target validates any borrowed
    /// operation BEFORE using it as provider/SDK authority. An Epoch alone
    /// never grants that authority; foreign-parent cleanup may ignore a token.
    pub fn freeWithCleanup(self: *const ComputeBackend, tensor: CT, cleanup: @import("../execution/cleanup_context.zig").Context) void {
        if (self.vtable.cold_cleanup_services) |services| {
            // Static target veto must precede any opaque-context callback.
            if (services.accepts(self.vtable)) {
                services.free(self.ptr, tensor, cleanup);
                return;
            }
        }
        // A missing/foreign typed service keeps the exact raw compatibility
        // callback. Calling free here would recursively re-read call_context.
        self.vtable.freeTensor(self.ptr, tensor);
    }

    pub fn detachDenseF32PhysicalPayload(self: *const ComputeBackend, outputs: []const CT, expected_model_data: *const anyopaque, current: @import("../execution/cleanup_context.zig").Context) !?DetachedDenseF32Payload {
        const services = self.vtable.cold_cleanup_services orelse return null;
        if (!services.accepts(self.vtable)) return null;
        const detach = services.detach_dense_f32 orelse return null;
        _ = try current.operationFor(self);
        return detach(self, outputs, expected_model_data, current);
    }

    pub fn getWeight(self: *const ComputeBackend, name: []const u8) !CT {
        try self.checkExecutionControl();
        var native_weight_scope = try self.prepareNativeWeightCache(.{ .weight = name });
        defer native_weight_scope.close();
        if (self.call_context) |invocation| if (invocation.native_weights) |control| {
            if (try control.access(control.ptr, self, name, .get)) |value| return value;
        };
        return self.vtable.getWeight(self.ptr, name);
    }

    pub fn acquireWeight(self: *const ComputeBackend, name: []const u8) !CT {
        try self.checkExecutionControl();
        var native_weight_scope = try self.prepareNativeWeightCache(.{ .acquire = name });
        defer native_weight_scope.close();
        if (self.call_context) |invocation| if (invocation.native_weights) |control| {
            if (try control.access(control.ptr, self, name, .acquire)) |value| return value;
        };
        return self.vtable.acquireWeight(self.ptr, name);
    }

    pub fn getEmbeddingWeight(self: *const ComputeBackend, name: []const u8) !CT {
        try self.checkExecutionControl();
        var native_weight_scope = try self.prepareNativeWeightCache(.{ .embedding = name });
        defer native_weight_scope.close();
        if (self.call_context) |invocation| if (invocation.native_weights) |control| {
            if (try control.access(control.ptr, self, name, .embedding)) |value| return value;
        };
        const acquire = self.vtable.getEmbeddingWeight orelse self.vtable.getWeight;
        return acquire(self.ptr, name);
    }

    pub fn prefetchWeight(self: *const ComputeBackend, name: []const u8) void {
        self.vtable.prefetchWeightHint(self.ptr, name, 1);
    }

    pub fn prefetchWeightHint(self: *const ComputeBackend, name: []const u8, hint: u32) void {
        self.vtable.prefetchWeightHint(self.ptr, name, hint);
    }

    pub fn drainPrefetch(self: *const ComputeBackend) void {
        self.vtable.drainPrefetchBudget(self.ptr, std.math.maxInt(usize));
    }

    pub fn drainPrefetchBudget(self: *const ComputeBackend, max_items: usize) void {
        self.vtable.drainPrefetchBudget(self.ptr, max_items);
    }

    pub fn debugProfileCheckpoint(self: *const ComputeBackend, label: []const u8, layer: usize) void {
        const op = self.vtable.debugProfileCheckpoint orelse return;
        op(self.ptr, label, layer);
    }

    pub fn embeddingLookup(self: *const ComputeBackend, weight: CT, ids: []const i64, total: usize, dim: usize) !CT {
        // Under a plan whose frames are device recordings the ids go up as an
        // upload, which runs before the segment's frame, and the lookup reads
        // them on the device: the recording cannot hold the lookup's own host
        // copy. Other backends keep the host ids, which reach a prepared table.
        // Any length: a batch of more than 256 ids (32 short texts) kept the
        // host copy, so every such segment declined its CUDA graph.
        if (self.vtable.wraps and self.vtable.embeddingLookupTensor != null and ids.len == total and total != 0 and
            self.traits().frames_are_recordings)
        device: {
            var stack: [256]i32 = undefined;
            const heap = platform.allocator.cOrFallback(platform.allocator.concurrentFallback());
            const narrow = if (total <= stack.len) stack[0..total] else heap.alloc(i32, total) catch break :device;
            defer if (total > stack.len) heap.free(narrow);
            for (narrow, ids) |*out, id| out.* = std.math.cast(i32, id) orelse break :device;
            const device_ids = (try self.fromInt32Shape(narrow, &.{std.math.cast(i32, total) orelse break :device})) orelse break :device;
            defer self.free(device_ids);
            if (try self.embeddingLookupTensor(weight, device_ids, total, dim)) |rows| return rows;
        }
        return self.vtable.embeddingLookup(self.ptr, weight, ids, total, dim);
    }

    pub fn embeddingLookupScaled(self: *const ComputeBackend, weight: CT, ids: []const i64, total: usize, dim: usize, scale: f32) !?CT {
        if (self.vtable.embeddingLookupScaled) |op| {
            return op(self.ptr, weight, ids, total, dim, scale);
        }
        return null;
    }

    pub fn embeddingLookupTensor(self: *const ComputeBackend, weight: CT, ids: CT, total: usize, dim: usize) !?CT {
        if (self.vtable.embeddingLookupTensor) |op| {
            return op(self.ptr, weight, ids, total, dim);
        }
        return null;
    }

    pub fn embeddingLookupTensorScaled(self: *const ComputeBackend, weight: CT, ids: CT, total: usize, dim: usize, scale: f32) !?CT {
        if (self.vtable.embeddingLookupTensorScaled) |op| {
            return op(self.ptr, weight, ids, total, dim, scale);
        }
        return null;
    }

    pub fn addWeightedEmbeddingTensor(self: *const ComputeBackend, weight: CT, ids: CT, rhs: CT, total: usize, dim: usize, lhs_scale: f32, rhs_scale: f32) !?CT {
        if (self.vtable.addWeightedEmbeddingTensor) |op| {
            return op(self.ptr, weight, ids, rhs, total, dim, lhs_scale, rhs_scale);
        }
        return null;
    }

    pub fn rmsNormAddWeightedEmbeddingTensor(self: *const ComputeBackend, input: CT, norm_weight: CT, embedding_weight: CT, ids: CT, total: usize, num_groups: usize, group_dim: usize, eps: f32, lhs_scale: f32, rhs_scale: f32) !?CT {
        if (self.vtable.rmsNormAddWeightedEmbeddingTensor) |op| {
            return op(self.ptr, input, norm_weight, embedding_weight, ids, total, num_groups, group_dim, eps, lhs_scale, rhs_scale);
        }
        return null;
    }

    pub fn debertaEmbeddings(self: *const ComputeBackend, request: DebertaEmbeddingsRequest) !?CT {
        var controlled = request;
        controlled.control = self.execution_control orelse request.control;
        if (controlled.control) |active| try active.check();
        if (self.vtable.regions.relative_encoder.embeddings) |op| {
            const output = try op(self.ptr, &controlled);
            errdefer if (output) |tensor| self.free(tensor);
            if (controlled.control) |active| try active.check();
            return output;
        }
        return null;
    }

    pub fn takeRows(self: *const ComputeBackend, input: CT, row_ids: []const u32, rows: usize, dim: usize) !?CT {
        if (self.vtable.takeRows) |take_rows| {
            return take_rows(self.ptr, &.{
                .input = input,
                .row_ids = row_ids,
                .rows = rows,
                .dim = dim,
            });
        }
        return null;
    }

    pub fn glinerWordEmbeddings(self: *const ComputeBackend, hidden: CT, words_mask: []const i64, batch: usize, seq_len: usize, hidden_size: usize, num_words: usize) !?CT {
        if (self.vtable.regions.sequence_projection.firstWordRows) |op| {
            return op(self.ptr, &.{
                .hidden = hidden,
                .words_mask = words_mask,
                .batch = batch,
                .seq_len = seq_len,
                .hidden_size = hidden_size,
                .num_words = num_words,
            });
        }
        return null;
    }

    /// Prefer bounded dense mirrors for large-row eager quantized linears.
    /// Backends that do not support this optimization ignore the hint.
    pub fn preferEagerQuantMirrors(self: *const ComputeBackend, enabled: bool) void {
        if (self.vtable.preferEagerQuantMirrors) |op| op(self.ptr, enabled);
    }

    pub fn glinerLabelGruCombined(self: *const ComputeBackend, label_embeddings: CT, num_labels: usize, hidden_size: usize) !?CT {
        return self.glinerLabelGru(label_embeddings, num_labels, hidden_size, true);
    }

    pub fn glinerLabelGru(self: *const ComputeBackend, label_embeddings: CT, num_labels: usize, hidden_size: usize, add_residual: bool) !?CT {
        if (self.vtable.regions.sequence_projection.gruSummary) |op| {
            return op(self.ptr, &.{
                .label_embeddings = label_embeddings,
                .num_labels = num_labels,
                .hidden_size = hidden_size,
                .add_residual = add_residual,
            });
        }
        return null;
    }

    pub inline fn observeBackendEntry(self: *const ComputeBackend, comptime family: @import("../execution/runtime_observation.zig").Entry, callback: anytype, args: anytype) @TypeOf(@call(.auto, callback, args)) {
        if (!@import("../execution/runtime_observation.zig").enabled()) return @call(.auto, callback, args);
        return self.observeBackendEntryEnabled(family, callback, args);
    }
    noinline fn observeBackendEntryEnabled(self: *const ComputeBackend, comptime family: @import("../execution/runtime_observation.zig").Entry, callback: anytype, args: anytype) @TypeOf(@call(.auto, callback, args)) {
        const observed = @import("../execution/runtime_observation.zig");
        const result = @call(.auto, callback, args) catch |err| {
            observed.backendEntry(self.kind(), family, @intFromPtr(callback), .failed, @errorName(err));
            return err;
        };
        const declined = switch (@typeInfo(@TypeOf(result))) {
            .optional => result == null,
            .bool => !result,
            else => false,
        };
        observed.backendEntry(self.kind(), family, @intFromPtr(callback), if (declined) .declined else .selected, null);
        return result;
    }

    fn prepareNativeWeightCache(self: *const ComputeBackend, request: NativeWeightCachePreparation) !EmbeddingCacheScope {
        if (self.native_weight_cache) |loan| return loan.prepare(loan.ptr, self, request);
        switch (request) {
            .weight, .acquire, .embedding => return .{}, // actual Source access owns its getter loan
            .panels, .constant => {
                const services = self.vtable.cold_cleanup_services orelse return .{};
                if (!services.accepts(self.vtable)) return .{};
                const context = self.call_context orelse return .{};
                const weights = context.native_weights orelse return .{};
                const prepare = weights.prepare_cache orelse return .{};
                return (try prepare(weights.ptr, self, request)) orelse .{};
            },
        }
    }
    fn prepareNativePanelCache(self: *const ComputeBackend, request: NativePanelPreparation) !EmbeddingCacheScope {
        return self.prepareNativeWeightCache(.{ .panels = request });
    }

    fn prepareNativeLinear(self: *const ComputeBackend, request: *const NativeLinearPreparation) !?NativeLinearPrepared {
        const services = self.vtable.cold_cleanup_services orelse return null;
        if (!services.accepts(self.vtable)) return null; // before any opaque loan callback
        const context = self.call_context orelse return null;
        const loan = context.native_weights orelse return null;
        const prepare = loan.prepare_dense orelse return null;
        return prepare(loan.ptr, self, request);
    }

    pub fn linear(self: *const ComputeBackend, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) !CT {
        const request = NativeLinearPreparation{ .kind = .single_bias, .input = input, .weights = .{ weight, null, null }, .biases = .{ bias, null, null }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = request.weights, .in_dim = request.in_dim, .out_dim = request.out_dim });
        defer native_panel_scope.close();
        if (try self.prepareNativeLinear(&request)) |receipt| {
            const run = self.vtable.cold_cleanup_services.?.linear_prepared orelse return error.UnsupportedNativeWeightPreparation;
            return self.observeBackendEntry(.linear, run, .{ self, &request, &receipt, self.call_context.?.cleanup });
        }
        return self.observeBackendEntry(.linear, self.vtable.linear, .{ self.ptr, input, weight, bias, rows, in_dim, out_dim });
    }

    pub fn linearWithPlan(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        bias: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        op_plan: ?OperatorPlan,
    ) !CT {
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = .{ weight, null, null }, .in_dim = in_dim, .out_dim = out_dim });
        defer native_panel_scope.close();
        if (op_plan) |plan| {
            if (self.vtable.linearPlanned) |op| {
                return op(self.ptr, &.{
                    .input = input,
                    .weight = weight,
                    .bias = bias,
                    .rows = rows,
                    .in_dim = in_dim,
                    .out_dim = out_dim,
                    .operator_plan = plan,
                });
            }
        }
        return self.linear(input, weight, bias, rows, in_dim, out_dim);
    }

    pub fn linearNoBias(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) !CT {
        const request = NativeLinearPreparation{ .kind = .single_no_bias, .input = input, .weights = .{ weight, null, null }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = request.weights, .in_dim = request.in_dim, .out_dim = request.out_dim });
        defer native_panel_scope.close();
        if (try self.prepareNativeLinear(&request)) |receipt| {
            const run = self.vtable.cold_cleanup_services.?.linear_prepared orelse return error.UnsupportedNativeWeightPreparation;
            return self.observeBackendEntry(.linear_no_bias, run, .{ self, &request, &receipt, self.call_context.?.cleanup });
        }
        return self.observeBackendEntry(.linear_no_bias, self.vtable.linearNoBias, .{ self.ptr, input, weight, rows, in_dim, out_dim });
    }

    pub fn partitionedLinear(self: *const ComputeBackend, request: *const PartitionedProjection) !?CT {
        const apply = self.vtable.regions.sequence_projection.partitionedLinear orelse return null;
        return self.observeBackendEntry(.linear_no_bias, apply, .{ self.ptr, request });
    }

    /// Writes to caller-owned storage, preserving it across recyclable frames.
    pub fn linearNoBiasInto(self: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, weight: CT, output: CT, rows: usize, in_dim: usize, out_dim: usize) !void {
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = .{ weight, null, null }, .in_dim = in_dim, .out_dim = out_dim });
        defer native_panel_scope.close();
        if (self.vtable.linearNoBiasInto) |apply| if (try apply(self.ptr, input, weight, output, rows, in_dim, out_dim)) return;
        const temporary = try self.linearNoBias(input, weight, rows, in_dim, out_dim);
        defer self.free(temporary);
        if (!try self.copyRows2D(allocator, output, 0, temporary, 0, rows, out_dim)) return error.UnsupportedPrimitiveOp;
    }

    pub fn linearNoBiasWithPlan(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        op_plan: ?OperatorPlan,
    ) !CT {
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = .{ weight, null, null }, .in_dim = in_dim, .out_dim = out_dim });
        defer native_panel_scope.close();
        if (op_plan) |plan| {
            if (self.vtable.linearNoBiasPlanned) |op| {
                return op(self.ptr, &.{
                    .input = input,
                    .weight = weight,
                    .rows = rows,
                    .in_dim = in_dim,
                    .out_dim = out_dim,
                    .operator_plan = plan,
                });
            }
        }
        return self.linearNoBias(input, weight, rows, in_dim, out_dim);
    }

    pub fn linearNoBiasGrouped(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        projection_out_dims: []const u32,
        num_projections: usize,
    ) !CT {
        if (self.vtable.linearNoBiasGrouped) |op| {
            return op(self.ptr, input, weight, rows, in_dim, out_dim, projection_out_dims, num_projections);
        }
        try @import("kernel_geometry.zig").validateProjectionGroups(projection_out_dims, num_projections, out_dim);
        return self.linearNoBias(input, weight, rows, in_dim, out_dim);
    }

    pub fn linearLoRA(
        self: *const ComputeBackend,
        input: CT,
        base_weight: CT,
        bias: CT,
        lora_a: CT,
        lora_b: CT,
        alpha: f32,
        rank: usize,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !CT {
        const request = NativeLinearPreparation{ .matrix_scratch_allowed = false, .kind = .single_bias, .input = input, .weights = .{ base_weight, null, null }, .biases = .{ bias, null, null }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = request.weights, .in_dim = request.in_dim, .out_dim = request.out_dim });
        defer native_panel_scope.close();
        if (try self.prepareNativeLinear(&request)) |receipt| {
            const run = self.vtable.cold_cleanup_services.?.linear_lora_prepared orelse return error.UnsupportedNativeWeightPreparation;
            return run(self, &request, &receipt, lora_a, lora_b, alpha, rank, self.call_context.?.cleanup);
        }

        if (self.vtable.linearLoRA) |op| {
            return op(self.ptr, input, base_weight, bias, lora_a, lora_b, alpha, rank, rows, in_dim, out_dim);
        }
        return fallbackLinearLoRA(self, input, base_weight, bias, lora_a, lora_b, alpha, rank, rows, in_dim, out_dim);
    }

    pub fn loraLinearBranch(self: *const ComputeBackend, request: *const LoraLinearBranchRequest) !?LoraLinearBranchResult {
        const op = self.vtable.loraLinearBranch orelse return null;
        return op(self.ptr, request);
    }

    pub fn loraLinearBackward(self: *const ComputeBackend, request: *const LoraLinearBackwardRequest) !?LoraLinearBackwardResult {
        const op = self.vtable.loraLinearBackward orelse return null;
        return op(self.ptr, request);
    }

    pub fn loraLinearBackwardB(self: *const ComputeBackend, request: *const LoraLinearBackwardBRequest) !?LoraLinearBackwardBResult {
        const op = self.vtable.loraLinearBackwardB orelse return null;
        return op(self.ptr, request);
    }

    pub fn zeroTensor(self: *const ComputeBackend, rows: usize, dim: usize) !?CT {
        if (self.vtable.zeroTensor) |zero_tensor| {
            return zero_tensor(self.ptr, rows, dim);
        }
        return null;
    }

    pub fn linearNoBiasPair(
        self: *const ComputeBackend,
        input: CT,
        weight_a: CT,
        weight_b: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !LinearNoBiasPairResult {
        const request = NativeLinearPreparation{ .kind = .pair_no_bias, .input = input, .weights = .{ weight_a, weight_b, null }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = request.weights, .in_dim = request.in_dim, .out_dim = request.out_dim });
        defer native_panel_scope.close();
        if (try self.prepareNativeLinear(&request)) |receipt| {
            const run = self.vtable.cold_cleanup_services.?.linear_pair_prepared orelse return error.UnsupportedNativeWeightPreparation;
            const pair = try run(self, &request, &receipt, self.call_context.?.cleanup);
            return .{ .first = pair.first, .second = pair.second };
        }

        if (self.vtable.linearNoBiasPair) |linear_no_bias_pair| {
            return linear_no_bias_pair(self.ptr, input, weight_a, weight_b, rows, in_dim, out_dim);
        }
        return .{
            .first = try self.linearNoBias(input, weight_a, rows, in_dim, out_dim),
            .second = try self.linearNoBias(input, weight_b, rows, in_dim, out_dim),
        };
    }

    pub fn linearNoBiasQkv(
        self: *const ComputeBackend,
        input: CT,
        q_weight: CT,
        k_weight: CT,
        v_weight: CT,
        rows: usize,
        in_dim: usize,
        q_out_dim: usize,
        kv_out_dim: usize,
    ) !LinearNoBiasTripleResult {
        if (self.vtable.linearNoBiasQkv) |linear_no_bias_qkv| {
            if (try linear_no_bias_qkv(self.ptr, input, q_weight, k_weight, v_weight, rows, in_dim, q_out_dim, kv_out_dim)) |result| {
                return result;
            }
        }
        const q = try self.linearNoBias(input, q_weight, rows, in_dim, q_out_dim);
        errdefer self.free(q);
        const kv = try self.linearNoBiasPair(input, k_weight, v_weight, rows, in_dim, kv_out_dim);
        errdefer self.free(kv.first);
        errdefer self.free(kv.second);
        return .{ .first = q, .second = kv.first, .third = kv.second };
    }

    /// Q/K/V projections of one shared input, each with an optional bias
    /// (Whisper's encoder: biased Q and V, unbiased K). A backend that stages
    /// the input once for the three products answers; null falls back to
    /// three ordinary projections with the same arithmetic.
    pub fn linearQkv(
        self: *const ComputeBackend,
        input: CT,
        q_weight: CT,
        q_bias: ?CT,
        k_weight: CT,
        k_bias: ?CT,
        v_weight: CT,
        v_bias: ?CT,
        rows: usize,
        in_dim: usize,
        q_out_dim: usize,
        kv_out_dim: usize,
    ) !LinearNoBiasTripleResult {
        if (self.vtable.linearQkv) |linear_qkv| {
            if (try linear_qkv(self.ptr, input, q_weight, q_bias, k_weight, k_bias, v_weight, v_bias, rows, in_dim, q_out_dim, kv_out_dim)) |result| return result;
        }
        const q = if (q_bias) |bias| try self.linear(input, q_weight, bias, rows, in_dim, q_out_dim) else try self.linearNoBias(input, q_weight, rows, in_dim, q_out_dim);
        errdefer self.free(q);
        const k = if (k_bias) |bias| try self.linear(input, k_weight, bias, rows, in_dim, kv_out_dim) else try self.linearNoBias(input, k_weight, rows, in_dim, kv_out_dim);
        errdefer self.free(k);
        const v = if (v_bias) |bias| try self.linear(input, v_weight, bias, rows, in_dim, kv_out_dim) else try self.linearNoBias(input, v_weight, rows, in_dim, kv_out_dim);
        return .{ .first = q, .second = k, .third = v };
    }

    pub fn linearPair(
        self: *const ComputeBackend,
        input: CT,
        weight_a: CT,
        bias_a: CT,
        weight_b: CT,
        bias_b: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !LinearPairResult {
        const request = NativeLinearPreparation{ .kind = .pair_bias, .input = input, .weights = .{ weight_a, weight_b, null }, .biases = .{ bias_a, bias_b, null }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        var native_panel_scope = try self.prepareNativePanelCache(.{ .weights = request.weights, .in_dim = request.in_dim, .out_dim = request.out_dim });
        defer native_panel_scope.close();
        if (try self.prepareNativeLinear(&request)) |receipt| {
            const run = self.vtable.cold_cleanup_services.?.linear_pair_prepared orelse return error.UnsupportedNativeWeightPreparation;
            return run(self, &request, &receipt, self.call_context.?.cleanup);
        }

        if (self.vtable.linearPair) |linear_pair| {
            return linear_pair(self.ptr, input, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim);
        }
        if (self.vtable.linearNoBiasPair) |linear_no_bias_pair| {
            const no_bias = try linear_no_bias_pair(self.ptr, input, weight_a, weight_b, rows, in_dim, out_dim);
            var raw_first_live = true;
            var raw_second_live = true;
            errdefer if (raw_first_live) self.free(no_bias.first);
            errdefer if (raw_second_live) self.free(no_bias.second);

            const first = try self.add(no_bias.first, bias_a);
            self.free(no_bias.first);
            raw_first_live = false;
            var first_live = true;
            errdefer if (first_live) self.free(first);

            const second = try self.add(no_bias.second, bias_b);
            self.free(no_bias.second);
            raw_second_live = false;
            first_live = false;

            return .{ .first = first, .second = second };
        }

        const first = try self.linear(input, weight_a, bias_a, rows, in_dim, out_dim);
        errdefer self.free(first);
        const second = try self.linear(input, weight_b, bias_b, rows, in_dim, out_dim);
        return .{ .first = first, .second = second };
    }

    pub fn linearPairRelu(
        self: *const ComputeBackend,
        input: CT,
        weight_a: CT,
        bias_a: CT,
        weight_b: CT,
        bias_b: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !LinearPairResult {
        if (self.vtable.linearPairRelu) |linear_pair_relu| {
            if (try linear_pair_relu(self.ptr, input, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim)) |fused| {
                return fused;
            }
        }

        const pair = try self.linearPair(input, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim);
        var first_live = true;
        var second_live = true;
        errdefer if (first_live) self.free(pair.first);
        errdefer if (second_live) self.free(pair.second);

        const first = try self.relu(pair.first);
        self.free(pair.first);
        first_live = false;
        var first_relu_live = true;
        errdefer if (first_relu_live) self.free(first);

        const second = try self.relu(pair.second);
        self.free(pair.second);
        second_live = false;
        first_relu_live = false;
        return .{ .first = first, .second = second };
    }

    pub fn linearPairInputs(
        self: *const ComputeBackend,
        input_a: CT,
        input_b: CT,
        weight_a: CT,
        bias_a: CT,
        weight_b: CT,
        bias_b: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !LinearPairResult {
        if (self.vtable.linearPairInputs) |linear_pair_inputs| {
            if (try linear_pair_inputs(self.ptr, input_a, input_b, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim)) |fused| {
                return fused;
            }
        }

        const first = try self.linear(input_a, weight_a, bias_a, rows, in_dim, out_dim);
        errdefer self.free(first);
        const second = try self.linear(input_b, weight_b, bias_b, rows, in_dim, out_dim);
        return .{ .first = first, .second = second };
    }

    pub fn linearPackedNamed(self: *const ComputeBackend, input: CT, names: []const []const u8, widths: []const usize, rows: usize, in_dim: usize) !?CT {
        if (names.len < 2 or names.len > 3 or widths.len != names.len) return error.InvalidTensorShape;
        for (widths) |width| if (width == 0) return error.InvalidTensorShape;
        var native_panel_scope = try self.prepareNativePanelCache(.{ .names = names, .widths = widths, .in_dim = in_dim });
        defer native_panel_scope.close();
        if (self.vtable.linearPackedNamed) |op| return op(self.ptr, input, names, widths, rows, in_dim);
        return null;
    }

    pub fn linearTripleNoBiasNamed(self: *const ComputeBackend, input: CT, names: [3][]const u8, rows: usize, in_dim: usize, out_dim: usize) !LinearTripleResult {
        const widths: [3]usize = @splat(out_dim);
        var native_panel_scope = try self.prepareNativePanelCache(.{ .operation = .triple_no_bias, .names = &names, .widths = &widths, .in_dim = in_dim, .out_dim = out_dim });
        defer native_panel_scope.close();
        if (self.vtable.linearTripleNoBiasNamed) |op| return op(self.ptr, input, names, rows, in_dim, out_dim);
        const a = try self.getWeight(names[0]);
        defer self.free(a);
        const b = try self.getWeight(names[1]);
        defer self.free(b);
        const c = try self.getWeight(names[2]);
        defer self.free(c);
        return self.linearTripleNoBias(input, a, b, c, rows, in_dim, out_dim);
    }

    pub fn linearTripleNoBias(self: *const ComputeBackend, input: CT, a: CT, b: CT, c: CT, rows: usize, in_dim: usize, out_dim: usize) !LinearTripleResult {
        var native_panel_scope = try self.prepareNativePanelCache(.{ .operation = .triple_no_bias, .weights = .{ a, b, c }, .in_dim = in_dim, .out_dim = out_dim });
        defer native_panel_scope.close();
        if (self.vtable.linearTripleNoBias) |op| return op(self.ptr, input, a, b, c, rows, in_dim, out_dim);
        const first = try self.linearNoBias(input, a, rows, in_dim, out_dim);
        errdefer self.free(first);
        const second = try self.linearNoBias(input, b, rows, in_dim, out_dim);
        errdefer self.free(second);
        const third = try self.linearNoBias(input, c, rows, in_dim, out_dim);
        return .{ .first = first, .second = second, .third = third };
    }

    pub fn linearTriple(
        self: *const ComputeBackend,
        input: CT,
        weight_a: CT,
        bias_a: CT,
        weight_b: CT,
        bias_b: CT,
        weight_c: CT,
        bias_c: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !LinearTripleResult {
        var request = LinearTripleInvocation{ .input = input, .weights = .{ weight_a, weight_b, weight_c }, .biases = .{ bias_a, bias_b, bias_c }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        const dense_request = NativeLinearPreparation{ .kind = .triple_bias, .input = input, .weights = .{ weight_a, weight_b, weight_c }, .biases = .{ bias_a, bias_b, bias_c }, .rows = rows, .in_dim = in_dim, .out_dim = out_dim };
        if (try self.prepareNativeLinear(&dense_request)) |receipt| {
            request.dense_prepared = true;
            request.dense_fallback = receipt.fallback_direct;
            request.dense_policy_signature = receipt.policy_signature;
            request.dense_selected_mask = receipt.selected_mask;
            request.dense_ready_mask = receipt.ready_mask;
        }
        if (self.call_context) |context| {
            if (context.native_weights) |control| if (control.prepare_projection) |prepare| {
                request.group_prepared = try prepare(control.ptr, self, &request);
            };
            if (self.vtable.cold_cleanup_services) |services| if (services.accepts(self.vtable)) {
                if (services.linear_triple) |run| return run(self, &request, context.cleanup);
            };
        }
        if (self.vtable.linearTriple) |linear_triple| {
            return linear_triple(self.ptr, input, weight_a, bias_a, weight_b, bias_b, weight_c, bias_c, rows, in_dim, out_dim);
        }

        const first = try self.linear(input, weight_a, bias_a, rows, in_dim, out_dim);
        errdefer self.free(first);
        const second = try self.linear(input, weight_b, bias_b, rows, in_dim, out_dim);
        errdefer self.free(second);
        const third = try self.linear(input, weight_c, bias_c, rows, in_dim, out_dim);
        return .{ .first = first, .second = second, .third = third };
    }

    pub fn splitLastDim3(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        input: CT,
        rows: usize,
        dim: usize,
    ) !SplitLastDim3Result {
        if (self.vtable.splitLastDim3) |split_last_dim_3| {
            return split_last_dim_3(self.ptr, input, rows, dim);
        }

        const data = try self.toFloat32(input, allocator);
        defer allocator.free(data);
        if (data.len != rows * dim * 3) return error.UnexpectedOutputShape;

        const total = rows * dim;
        const first = try allocator.alloc(f32, total);
        errdefer allocator.free(first);
        const second = try allocator.alloc(f32, total);
        errdefer allocator.free(second);
        const third = try allocator.alloc(f32, total);
        errdefer allocator.free(third);

        for (0..rows) |row| {
            const src = row * dim * 3;
            const dst = row * dim;
            @memcpy(first[dst..][0..dim], data[src..][0..dim]);
            @memcpy(second[dst..][0..dim], data[src + dim ..][0..dim]);
            @memcpy(third[dst..][0..dim], data[src + dim * 2 ..][0..dim]);
        }

        const shape = [_]i32{ @intCast(rows), @intCast(dim) };
        return .{
            .first = try self.fromFloat32Shape(first, &shape),
            .second = try self.fromFloat32Shape(second, &shape),
            .third = try self.fromFloat32Shape(third, &shape),
        };
    }

    pub fn reshape2D(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        input: CT,
        old_rows: usize,
        old_cols: usize,
        new_rows: usize,
        new_cols: usize,
    ) !CT {
        if (old_rows * old_cols != new_rows * new_cols) return error.UnexpectedOutputShape;
        if (self.vtable.reshape2D) |reshape_2d| {
            return reshape_2d(self.ptr, input, old_rows, old_cols, new_rows, new_cols);
        }
        if (self.vtable.reshapeOp != null) return self.primReshape(input, &.{ @intCast(new_rows), @intCast(new_cols) });
        const data = try self.toFloat32(input, allocator);
        defer allocator.free(data);
        if (data.len != old_rows * old_cols) return error.UnexpectedOutputShape;
        const shape = [_]i32{ @intCast(new_rows), @intCast(new_cols) };
        return self.fromFloat32Shape(data, &shape);
    }

    pub fn allocUninitF32Shape(self: *const ComputeBackend, shape: []const i32) !?CT {
        if (self.vtable.allocUninitF32Shape) |alloc_uninit| {
            return alloc_uninit(self.ptr, shape);
        }
        return null;
    }

    pub fn copyRows2D(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        dst: CT,
        dst_start_row: usize,
        src: CT,
        src_start_row: usize,
        row_count: usize,
        cols: usize,
    ) !bool {
        _ = allocator;
        if (self.vtable.copyRows2D) |copy_rows_2d| {
            return copy_rows_2d(self.ptr, dst, dst_start_row, src, src_start_row, row_count, cols);
        }
        return false;
    }

    /// Publish F32 rows independently of mutable decoder/arena storage. This
    /// copies on the selected backend; it never stages activations through host.
    pub fn snapshotRows2D(self: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, start_row: usize, rows: usize, cols: usize) !CT {
        return self.snapshotRows2DPolicy(allocator, input, start_row, rows, cols, null, .{});
    }

    /// Same backend copy with independently prepared quota. Only preallocated
    /// backing ownership moves under the current caller's numerical boundary;
    /// no supplier, partition or quota growth occurs at this receiving entry.
    pub fn snapshotRows2DWithAdmission(self: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, start_row: usize, rows: usize, cols: usize, capability: @import("../execution/storage_admission.zig").Capability, current: @import("../execution/cleanup_context.zig").Context) !CT {
        if (capability.services.takeBacking == null) return error.PreparedPhysicalAdmissionRequired;
        const functions = self.vtable.kernels orelse return error.UnsupportedPhysicalStoragePolicy;
        if (!functions.accepts(self.vtable) or functions.physical_storage_policy == null) return error.UnsupportedPhysicalStoragePolicy;
        if (functions.physicalTensorView == null) return error.UnsupportedBackendOp;
        const actual = current.boundary orelse return error.MissingCurrentCleanupEpoch;
        const expected = capability.constructionEpoch() orelse return error.MissingCurrentCleanupEpoch;
        if (actual.record != expected.record or actual.nonce != expected.nonce) return error.BackendOperationCleanupChanged;
        if (try actual.isSealed()) return error.RetirementEpochSealed;
        return self.snapshotRows2DPolicy(allocator, input, start_row, rows, cols, capability, current);
    }

    fn snapshotRows2DPolicy(self: *const ComputeBackend, allocator: std.mem.Allocator, input: CT, start_row: usize, rows: usize, cols: usize, capability: ?@import("../execution/storage_admission.zig").Capability, current: @import("../execution/cleanup_context.zig").Context) !CT {
        if (rows == 0 or cols == 0 or rows > std.math.maxInt(i32) or cols > std.math.maxInt(i32)) return error.InvalidShape;
        if (try self.tensorDType(input) != .f32) return error.UnsupportedTensorType;
        const count = try std.math.mul(usize, rows, cols);
        if (count > std.math.maxInt(i32)) return error.InvalidShape;
        const shape = [_]i32{ @intCast(rows), @intCast(cols) };
        const output = stable_storage: {
            if (capability) |prepared| {
                const functions = self.vtable.kernels orelse return error.UnsupportedPhysicalStoragePolicy;
                if (!functions.accepts(self.vtable) or functions.physical_storage_policy == null) return error.UnsupportedPhysicalStoragePolicy;
                const view = functions.physicalTensorView orelse return error.UnsupportedBackendOp;
                const bytes = try std.math.mul(usize, count, @sizeOf(f32));
                const storage = (try physical_storage.Lease.createAdmitted(allocator, self.*, bytes, null, .activation, prepared)) orelse return error.UnsupportedBackendOp;
                defer storage.releaseWithCleanup(current);
                break :stable_storage (try view(self.ptr, .{ .storage = storage, .shape = &shape })) orelse return error.UnsupportedBackendOp;
            }
            // Stable target storage bypasses temporary arena slots. The owned
            // reshape retains the flat allocation through the published value.
            if (self.vtable.kernels) |functions| if (functions.physical_storage_policy) |policy| {
                if (!functions.accepts(self.vtable)) return error.UnsupportedPhysicalStoragePolicy;
                const storage = (try policy.allocate(self.ptr, .{ .byte_size = try std.math.mul(usize, count, @sizeOf(f32)) })) orelse return error.UnsupportedBackendOp;
                defer self.free(storage);
                const dimensions = [_]i64{ @intCast(rows), @intCast(cols) };
                break :stable_storage try self.primReshape(storage, &dimensions);
            };
            break :stable_storage (try self.allocUninitF32Shape(&shape)) orelse return error.UnsupportedBackendOp;
        };
        errdefer if (capability != null) self.freeWithCleanup(output, current) else self.free(output);
        if (!try self.copyRows2D(allocator, output, 0, input, start_row, rows, cols)) return error.UnsupportedBackendOp;
        return output;
    }

    /// Whether this backend exposes the device-to-device row-copy primitive.
    /// Callers may use this to choose an in-place layout-preserving algorithm
    /// without probing by partially mutating a destination tensor.
    pub fn supportsCopyRows2D(self: *const ComputeBackend) bool {
        return self.vtable.copyRows2D != null;
    }

    pub fn concatRows2D(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        a: CT,
        b: CT,
        rows_a: usize,
        rows_b: usize,
        cols: usize,
    ) !CT {
        if (self.vtable.concatRows2D) |concat_rows_2d| {
            return concat_rows_2d(self.ptr, a, b, rows_a, rows_b, cols);
        }
        const a_data = try self.toFloat32(a, allocator);
        defer allocator.free(a_data);
        const b_data = try self.toFloat32(b, allocator);
        defer allocator.free(b_data);
        if (a_data.len != rows_a * cols or b_data.len != rows_b * cols) return error.UnexpectedOutputShape;
        const out = try allocator.alloc(f32, (rows_a + rows_b) * cols);
        defer allocator.free(out);
        @memcpy(out[0..a_data.len], a_data);
        @memcpy(out[a_data.len..][0..b_data.len], b_data);
        const shape = [_]i32{ @intCast(rows_a + rows_b), @intCast(cols) };
        return self.fromFloat32Shape(out, &shape);
    }

    /// Write key and value rows into a pair of caches
    /// (`VTable.kvCacheWrite`, else one `cacheWrite` each).
    pub fn kvCacheWrite(self: *const ComputeBackend, k_cache: CT, v_cache: CT, k: CT, v: CT, row: usize, rows: usize, cols: usize) !void {
        if (self.vtable.kvCacheWrite) |write| return write(self.ptr, k_cache, v_cache, k, v, row, rows, cols);
        try self.cacheWrite(k_cache, k, row, rows, cols);
        try self.cacheWrite(v_cache, v, row, rows, cols);
    }

    /// One step row of each of several sequences, written and attended as
    /// `VTable.cacheAppendAttentionRows` describes; else one sequence at a
    /// time (`cacheRowsEach`).
    pub fn cacheAppendAttentionRows(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k: CT, v: CT, k_caches: []const CT, v_caches: []const CT, rows: []const usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) !CT {
        if (self.vtable.cacheAppendAttentionRows) |attend| {
            if (try attend(self.ptr, q, k, v, k_caches, v_caches, rows, heads, kv_heads, head_dim, window)) |out| return out;
        }
        return self.cacheRowsEach(allocator, q, .{ .k = k, .v = v }, k_caches, v_caches, rows, heads, kv_heads, head_dim, window);
    }

    /// Rows of several sequences attending over caches another layer
    /// wrote (`VTable.cacheAttentionRows`; else `cacheRowsEach`).
    pub fn residentStage(self: *const ComputeBackend, model: u64, stage: u32, state: CT) !void {
        const run = self.vtable.residentStage orelse return error.UnsupportedOperation;
        return run(self.ptr, model, stage, state);
    }

    pub fn cacheAttentionRows(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k_caches: []const CT, v_caches: []const CT, lengths: []const usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) !CT {
        if (self.vtable.cacheAttentionRows) |attend| {
            if (try attend(self.ptr, q, k_caches, v_caches, lengths, heads, kv_heads, head_dim, window)) |out| return out;
        }
        return self.cacheRowsEach(allocator, q, null, k_caches, v_caches, lengths, heads, kv_heads, head_dim, window);
    }

    /// Decode rows of several sequences attending over their own caches
    /// (`VTable.decodeAttentionRows`; else `decodeAttentionRowsEach`).
    pub fn decodeAttentionRows(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k: ?CT, v: ?CT, k_caches: []const CT, v_caches: []const CT, lengths: []const usize, heads: usize, head_dim: usize) !CT {
        if (self.vtable.decodeAttentionRows) |attend| {
            if (try attend(self.ptr, q, k, v, k_caches, v_caches, lengths, heads, head_dim)) |out| return out;
        }
        return self.decodeAttentionRowsEach(allocator, q, k, v, k_caches, v_caches, lengths, heads, head_dim);
    }

    /// Each sequence's row on its own, through the calls a one-row decode
    /// step makes (`cacheWrite`, a view of the written rows, a one-row
    /// `crossAttention`), so each row's result is the bits its own step
    /// gets. The rows are joined in order. A backend's
    /// `decodeAttentionRows` can be this over itself.
    pub fn decodeAttentionRowsEach(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k: ?CT, v: ?CT, k_caches: []const CT, v_caches: []const CT, lengths: []const usize, heads: usize, head_dim: usize) !CT {
        if (lengths.len == 0 or k_caches.len != lengths.len or v_caches.len != lengths.len or (k == null) != (v == null)) return error.InvalidTensorShape;
        const width = heads * head_dim;
        var joined: ?CT = null;
        errdefer if (joined) |tensor| self.free(tensor);
        for (lengths, 0..) |length, item| {
            if (length == 0) return error.InvalidTensorShape;
            const q_row = try self.sliceRows2D(allocator, q, item, 1, width);
            defer self.free(q_row);
            const out = if (k) |keys| written: {
                inline for (.{ keys, v.? }, .{ k_caches[item], v_caches[item] }) |rows, cache| {
                    const row = try self.sliceRows2D(allocator, rows, item, 1, width);
                    defer self.free(row);
                    try self.cacheWrite(cache, row, length - 1, 1, width);
                }
                const k_view = try self.sliceRows2D(allocator, k_caches[item], 0, length, width);
                defer self.free(k_view);
                const v_view = try self.sliceRows2D(allocator, v_caches[item], 0, length, width);
                defer self.free(v_view);
                break :written try self.crossAttention(q_row, k_view, v_view, null, 1, 1, length, heads, head_dim);
            } else try self.crossAttention(q_row, k_caches[item], v_caches[item], null, 1, 1, length, heads, head_dim);
            if (joined) |previous| {
                defer self.free(out);
                const both = try self.concatRows2D(allocator, previous, out, item, 1, width);
                self.free(previous);
                joined = both;
            } else joined = out;
        }
        return joined.?;
    }

    /// Each sequence's row on its own: with `written`, a
    /// `cacheAppendAttention` at `positions[b]`; without, a `cacheAttention`
    /// over the first `positions[b]` rows. The rows are joined in order.
    /// A backend's `cacheAppendAttentionRows` can be this over itself.
    pub fn cacheRowsEach(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, written: ?struct { k: CT, v: CT }, k_caches: []const CT, v_caches: []const CT, positions: []const usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) !CT {
        if (positions.len == 0 or k_caches.len != positions.len or v_caches.len != positions.len) return error.InvalidTensorShape;
        const q_width = heads * head_dim;
        const kv_width = kv_heads * head_dim;
        var joined: ?CT = null;
        errdefer if (joined) |tensor| self.free(tensor);
        for (positions, 0..) |position, item| {
            const q_row = try self.sliceRows2D(allocator, q, item, 1, q_width);
            defer self.free(q_row);
            const out = if (written) |rows| row: {
                const k_row = try self.sliceRows2D(allocator, rows.k, item, 1, kv_width);
                defer self.free(k_row);
                const v_row = try self.sliceRows2D(allocator, rows.v, item, 1, kv_width);
                defer self.free(v_row);
                break :row try self.cacheAppendAttention(allocator, q_row, k_row, v_row, k_caches[item], v_caches[item], position, 1, heads, kv_heads, head_dim, window);
            } else try self.cacheAttention(allocator, q_row, k_caches[item], v_caches[item], position, 1, heads, kv_heads, head_dim, true, window);
            if (joined) |previous| {
                defer self.free(out);
                const both = try self.concatRows2D(allocator, previous, out, item, 1, q_width);
                self.free(previous);
                joined = both;
            } else joined = out;
        }
        return joined.?;
    }

    /// Write a step's keys and values, then attend causally over everything
    /// cached (`VTable.cacheAppendAttention`, else `kvCacheWrite` and
    /// `cacheAttention`).
    pub fn cacheAppendAttention(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k: CT, v: CT, k_cache: CT, v_cache: CT, row: usize, rows: usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize) !CT {
        if (self.vtable.cacheAppendAttention) |attend| {
            if (try attend(self.ptr, q, k, v, k_cache, v_cache, row, rows, heads, kv_heads, head_dim, window)) |out| return out;
        }
        try self.kvCacheWrite(k_cache, v_cache, k, v, row, rows, kv_heads * head_dim);
        return self.cacheAttention(allocator, q, k_cache, v_cache, row + rows, rows, heads, kv_heads, head_dim, true, window);
    }

    /// `cacheAppendAttention` with visible spans (`VTable.cacheAppendAttentionSpans`).
    /// Without spans, or on a layer without a window or for one row, the
    /// spans change nothing and the plain entry runs.
    pub fn cacheAppendAttentionVisible(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k: CT, v: CT, k_cache: CT, v_cache: CT, row: usize, rows: usize, heads: usize, kv_heads: usize, head_dim: usize, window: usize, spans: ?[]const [2]u32) !CT {
        const runs = spans orelse return self.cacheAppendAttention(allocator, q, k, v, k_cache, v_cache, row, rows, heads, kv_heads, head_dim, window);
        if (runs.len == 0 or window == 0 or rows <= 1) return self.cacheAppendAttention(allocator, q, k, v, k_cache, v_cache, row, rows, heads, kv_heads, head_dim, window);
        const attend = self.vtable.cacheAppendAttentionSpans orelse return error.UnsupportedOperation;
        return (try attend(self.ptr, q, k, v, k_cache, v_cache, row, rows, heads, kv_heads, head_dim, window, runs)) orelse error.UnsupportedOperation;
    }

    pub fn pagedKvView(self: *const ComputeBackend, request: *const PagedKvViewRequest) !?CT {
        const make = self.vtable.pagedKvView orelse return null;
        return make(self.ptr, request);
    }

    /// Write `values` into rows `[row, row + rows)` of `cache` in place
    /// (`VTable.cacheWrite`, else `copyRows2D`).
    pub fn cacheWrite(self: *const ComputeBackend, cache: CT, values: CT, row: usize, rows: usize, cols: usize) !void {
        if (self.vtable.cacheWrite) |write| return write(self.ptr, cache, values, row, rows, cols);
        const copy = self.vtable.copyRows2D orelse return error.UnsupportedOperation;
        if (!try copy(self.ptr, cache, row, values, 0, rows, cols)) return error.UnsupportedOperation;
    }

    /// Attention over the first `length` rows of a KV cache
    /// (`VTable.cacheAttention`). Otherwise, with one key head per query
    /// head, the live rows are sliced out and attended to: every query row
    /// sees them all, or, with `causal`, a prefill over the whole cache
    /// (`q_rows == length`) is causal.
    pub fn cacheAttention(self: *const ComputeBackend, allocator: std.mem.Allocator, q: CT, k_cache: CT, v_cache: CT, length: usize, q_rows: usize, heads: usize, kv_heads: usize, head_dim: usize, causal: bool, window: usize) !CT {
        if (self.vtable.cacheAttention) |attend| {
            if (try attend(self.ptr, q, k_cache, v_cache, length, q_rows, heads, kv_heads, head_dim, causal, window)) |out| return out;
        }
        if (kv_heads != heads or (window != 0 and window < length)) return error.UnsupportedOperation;
        const width = heads * head_dim;
        const k = try self.sliceRows2D(allocator, k_cache, 0, length, width);
        defer self.free(k);
        const v = try self.sliceRows2D(allocator, v_cache, 0, length, width);
        defer self.free(v);
        if (causal and q_rows > 1) {
            if (q_rows != length) return error.UnsupportedOperation;
            return self.causalSelfAttention(q, k, v, null, 1, q_rows, heads, head_dim);
        }
        return self.crossAttention(q, k, v, null, 1, q_rows, length, heads, head_dim);
    }

    pub fn sliceRows2D(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        input: CT,
        start_row: usize,
        row_count: usize,
        cols: usize,
    ) !CT {
        if (self.vtable.sliceRows2D) |slice_rows_2d| {
            return slice_rows_2d(self.ptr, input, start_row, row_count, cols);
        }
        const data = try self.toFloat32(input, allocator);
        defer allocator.free(data);
        const total_rows = @divExact(data.len, cols);
        if (total_rows * cols != data.len) return error.UnexpectedOutputShape;
        if (start_row + row_count > total_rows) return error.UnexpectedOutputShape;
        const out = data[start_row * cols ..][0 .. row_count * cols];
        const shape = [_]i32{ @intCast(row_count), @intCast(cols) };
        return self.fromFloat32Shape(out, &shape);
    }

    pub fn florenceVisionTailSources(
        self: *const ComputeBackend,
        tokens: CT,
        row_embed: CT,
        col_embed: CT,
        temporal_embed: ?CT,
        batch: usize,
        height: usize,
        width: usize,
        dim: usize,
    ) !?CT {
        if (self.vtable.regions.sequence_projection.spatialTemporalSources) |vision_tail| {
            return vision_tail(self.ptr, tokens, row_embed, col_embed, temporal_embed, batch, height, width, dim);
        }
        return null;
    }

    pub fn florenceProjectImageFeatures(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        rows: usize,
        vision_dim: usize,
        projection_dim: usize,
    ) !?CT {
        if (self.vtable.regions.sequence_projection.projectImageFeatures) |project| {
            return project(self.ptr, input, weight, rows, vision_dim, projection_dim);
        }
        return null;
    }

    pub fn mulMatId(
        self: *const ComputeBackend,
        request: *const MulMatIdRequest,
    ) !?CT {
        if (self.vtable.mulMatId) |mul_mat_id| {
            return mul_mat_id(self.ptr, request);
        }
        if (self.vtable.moeLinearNoBias) |moe_linear_no_bias| {
            return moe_linear_no_bias(self.ptr, request);
        }
        return null;
    }

    pub fn moeLinearNoBias(
        self: *const ComputeBackend,
        input: CT,
        expert_ids: []const u32,
        expert_tile_ids: ?[]const u32,
        tile_row_starts: ?[]const u32,
        tile_row_counts: ?[]const u32,
        weight: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !?CT {
        return self.mulMatId(&.{
            .input = input,
            .expert_ids = expert_ids,
            .expert_tile_ids = expert_tile_ids,
            .tile_row_starts = tile_row_starts,
            .tile_row_counts = tile_row_counts,
            .weight = weight,
            .rows = rows,
            .in_dim = in_dim,
            .out_dim = out_dim,
        });
    }

    pub fn moeLinearNoBiasPair(
        self: *const ComputeBackend,
        input: CT,
        expert_ids: []const u32,
        weight_a: CT,
        weight_b: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !?MoeLinearNoBiasPairResult {
        if (self.vtable.moeLinearNoBiasPair) |moe_linear_no_bias_pair| {
            return moe_linear_no_bias_pair(self.ptr, input, expert_ids, weight_a, weight_b, rows, in_dim, out_dim);
        }
        return null;
    }

    pub fn moeScatterAdd(
        self: *const ComputeBackend,
        base: CT,
        row_ids: []const u32,
        row_weights: []const f32,
        updates: CT,
        rows: usize,
        dim: usize,
    ) !?CT {
        if (self.vtable.moeScatterAdd) |moe_scatter_add| {
            return moe_scatter_add(self.ptr, &.{
                .base = base,
                .row_ids = row_ids,
                .row_weights = row_weights,
                .updates = updates,
                .rows = rows,
                .dim = dim,
            });
        }
        return null;
    }

    pub fn moeSelectRoutes(
        self: *const ComputeBackend,
        layer_index: usize,
        logits: CT,
        rows: usize,
        num_experts: usize,
        top_k: usize,
        logit_scale: f32,
        allocator: std.mem.Allocator,
    ) !?MoeRouteSelection {
        if (self.vtable.moeSelectRoutes) |moe_select_routes| {
            return moe_select_routes(self.ptr, layer_index, logits, rows, num_experts, top_k, logit_scale, allocator);
        }
        return null;
    }

    pub fn setMoeExpertScale(self: *const ComputeBackend, scale: CT) void {
        if (self.vtable.setMoeExpertScale) |set_scale| {
            set_scale(self.ptr, scale);
        }
    }

    pub fn layerNorm(self: *const ComputeBackend, input: CT, gamma: CT, beta: CT, dim: usize, eps: f32) !CT {
        return self.observeBackendEntry(.layer_norm, self.vtable.layerNorm, .{ self.ptr, input, gamma, beta, dim, eps });
    }

    pub fn layerNormConsumeInput(self: *const ComputeBackend, input: CT, gamma: CT, beta: CT, dim: usize, eps: f32) !?CT {
        if (self.vtable.layerNormConsumeInput) |f| return f(self.ptr, input, gamma, beta, dim, eps);
        return null;
    }

    pub fn ropeTable(self: *const ComputeBackend, input: CT, cos: CT, sin: CT, width: usize, head_dim: usize, inverse: bool) !CT {
        const op = self.vtable.ropeTable orelse return error.UnsupportedPrimitiveOp;
        return op(self.ptr, input, cos, sin, width, head_dim, inverse);
    }

    pub fn dropoutMask(self: *const ComputeBackend, shape: []const i32, probability: f32, seed: u64) !CT {
        const op = self.vtable.dropoutMask orelse return error.UnsupportedPrimitiveOp;
        return op(self.ptr, shape, probability, seed);
    }

    pub fn qkvRopeTable(self: *const ComputeBackend, input: CT, cos: CT, sin: CT, width: usize, head_dim: usize, inverse: bool) !CT {
        const op = self.vtable.qkvRopeTable orelse return error.UnsupportedPrimitiveOp;
        return op(self.ptr, input, cos, sin, width, head_dim, inverse);
    }

    pub fn geglu(self: *const ComputeBackend, input: CT, width: usize) !CT {
        const op = self.vtable.geglu orelse return error.UnsupportedPrimitiveOp;
        return op(self.ptr, input, width);
    }

    pub fn gegluBackward(self: *const ComputeBackend, input: CT, dout: CT, width: usize) !CT {
        const op = self.vtable.gegluBackward orelse return error.UnsupportedPrimitiveOp;
        return op(self.ptr, input, dout, width);
    }

    pub fn layerNormBackward(self: *const ComputeBackend, input: CT, gamma: CT, beta: CT, dy: CT, dim: usize, eps: f32) !?CT {
        if (self.vtable.layerNormBackward) |f| return try f(self.ptr, input, gamma, beta, dy, dim, eps);
        return null;
    }

    /// Null retains a legacy provider's composition policy. Present false
    /// declines before dense-slot preparation or input materialization.
    pub fn conv1dIm2colAvailability(self: *const ComputeBackend, request: *const Conv1dUnfoldRequest) !?bool {
        if (self.vtable.regions.sequence_projection.unfold1dReady) |query| return try query(self.ptr, request);
        return null;
    }

    /// Unfold a conv1d input into `[batch * out_time, in_channels * kernel]`
    /// rows so the convolution runs as a dense linear over the backend's
    /// matmul path. `time_major` reads `[batch * time, channels]` input
    /// instead of `[batch, channels, time]`. Null when unsupported.
    pub fn conv1dIm2col(self: *const ComputeBackend, input: CT, batch: usize, in_channels: usize, time_steps: usize, kernel_size: usize, stride: usize, padding: usize, time_major: bool) !?CT {
        if (self.vtable.conv1dIm2col) |f| return f(self.ptr, input, batch, in_channels, time_steps, kernel_size, stride, padding, time_major);
        return null;
    }

    /// Copy a host-side tensor to the accelerator once, for values that many
    /// later device ops will read (Whisper's projected encoder keys and
    /// values). Returns the resident copy, which replaces `tensor` (the
    /// caller frees the original), or null when the tensor is already
    /// resident or the backend has no device memory.
    pub fn ensureDeviceResident(self: *const ComputeBackend, tensor: CT) !?CT {
        if (self.vtable.ensureDeviceResident) |f| return f(self.ptr, tensor);
        return null;
    }

    /// `ensureDeviceResident` for a caller that goes on with whichever
    /// tensor is resident. With the backend's `residentInput` the answer is
    /// always a tensor the caller frees; without it, `ensureDeviceResident`'s.
    pub fn residentInput(self: *const ComputeBackend, tensor: CT) !?CT {
        if (self.vtable.residentInput) |f| return try f(self.ptr, tensor);
        return self.ensureDeviceResident(tensor);
    }

    /// `ensureDeviceResident` for a tensor this call owns. A successful
    /// upload releases the host copy and returns the device tensor; a
    /// backend that keeps host tensors returns the input unchanged; an
    /// upload error releases the input before propagating. Callers hand
    /// over ownership at the call and never hold a tensor that may be gone.
    pub fn ensureDeviceResidentOwned(self: *const ComputeBackend, tensor: CT) !CT {
        errdefer self.free(tensor);
        if (try self.ensureDeviceResident(tensor)) |device| {
            self.free(tensor);
            return device;
        }
        return tensor;
    }

    /// Fused residual add and layer norm returning both the sum (the new
    /// residual stream) and the normalized tensor. Null when the backend has
    /// no fused kernel or an input is not device resident.
    pub fn addLayerNormSum(self: *const ComputeBackend, a: CT, b: CT, gamma: CT, beta: CT, dim: usize, eps: f32) !?AddLayerNormSumResult {
        if (self.vtable.addLayerNormSum) |f| return f(self.ptr, a, b, gamma, beta, dim, eps);
        return null;
    }

    pub fn addLayerNormSumCentered(self: *const ComputeBackend, a: CT, b: CT, gamma: CT, beta: CT, dim: usize, eps: f32) !?AddLayerNormSumResult {
        if (self.vtable.addLayerNormSumCentered) |f| return f(self.ptr, a, b, gamma, beta, dim, eps);
        return null;
    }

    pub fn packedQkvRope(self: *const ComputeBackend, input: CT, positions: CT, hidden: usize, head_dim: usize, theta: f32) !?SplitLastDim3Result {
        if (self.vtable.packedQkvRope) |f| return f(self.ptr, input, positions, hidden, head_dim, theta);
        return null;
    }

    /// Return new immutable, backend-preferred cross-attention caches.
    /// Inputs remain owned by the caller; null retains their current format.
    pub fn prepareCrossAttentionKv(self: *const ComputeBackend, k: CT, v: CT) !?LinearNoBiasPairResult {
        if (self.vtable.regions.sequence_projection.prepareCrossKv) |f| return f(self.ptr, k, v);
        return null;
    }

    /// Compatibility name for the original model adapter. New callers use the operation API.
    pub const whisperPrepareCrossKv = prepareCrossAttentionKv;

    /// Encode Whisper's constrained argmax and log-sum-exp statistics over a
    /// `[1, vocab]` device logits row. The values are read back with
    /// `whisperLogitsStatsRead` once the enclosing frame has completed (or
    /// immediately when no frame is active). False means the caller must
    /// fall back to reading the logits row.
    pub fn whisperLogitsStatsEncode(self: *const ComputeBackend, logits: CT, params: *const WhisperLogitsParams, suppress_ids: []const i32) !bool {
        if (self.vtable.encodeLogitsChoice) |f| {
            try self.checkExecutionControl();
            const accepted = try f(self.ptr, logits, params, suppress_ids);
            try self.checkExecutionControl();
            return accepted;
        }
        return false;
    }

    pub fn whisperLogitsStatsRead(self: *const ComputeBackend, slot: usize, out: *WhisperLogitsStatsRaw) bool {
        if (self.vtable.regions.token_selection.readLogitsStats) |f| return f(self.ptr, slot, out);
        return false;
    }

    /// Seed the device timestamp-grammar state read by `whisperLogitsStatsEncode`
    /// in device-window mode. Only valid while no frame is in flight.
    pub fn whisperGrammarWrite(self: *const ComputeBackend, state: *const WhisperGrammarState) bool {
        if (self.vtable.regions.token_selection.writeGrammar) |f| return f(self.ptr, state);
        return false;
    }

    /// Embed the token a previous frame's choice kernel left in the
    /// backend's token buffer slot, inside the active frame. Null when the
    /// backend cannot.
    /// Whether the backend can embed a device-chosen token from `weight`
    /// (`embeddingLookupDeviceToken`), asked before a decode commits to
    /// steps whose token never reaches the host.
    pub fn embeddingDeviceTokenTable(self: *const ComputeBackend, weight: CT, dim: usize) bool {
        if (self.vtable.embeddingLookupDeviceToken == null) return false;
        if (self.vtable.embeddingDeviceTokenTable) |f| return f(self.ptr, weight, dim);
        return false;
    }

    pub fn embeddingLookupDeviceToken(self: *const ComputeBackend, weight: CT, token_slot: usize, dim: usize) !?CT {
        if (self.vtable.embeddingLookupDeviceToken) |f| return f(self.ptr, weight, token_slot, dim);
        return null;
    }

    /// Allow `decoderRuntimeBeginFrame` while a submitted frame is still
    /// running, so the caller can keep one frame in flight behind the one
    /// it encodes. Returns false when the backend cannot pipeline.
    pub fn decoderRuntimeSetPipelinedFrames(self: *const ComputeBackend, enabled: bool) bool {
        if (self.vtable.regions.commands.setPipelinedFrames) |f| return f(self.ptr, enabled);
        return false;
    }

    /// Transfer activation views to the encoded frame before asynchronous submission.
    pub fn detachFrameActivationViews(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.detachActivationViews) |op| try op(self.ptr);
    }

    /// Retire transient views after synchronous frame completion.
    pub fn releaseFrameActivationViews(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.releaseActivationViews) |op| try op(self.ptr);
    }

    /// Submit the active frame without waiting; pair with
    /// `decoderRuntimeWaitSubmittedFrame`.
    pub fn decoderRuntimeSubmitFrame(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.submitFrame) |op| return op(self.ptr);
        return error.UnsupportedOperation;
    }

    /// Wait for the frame submitted by `decoderRuntimeSubmitFrame`; a no-op
    /// when none is in flight.
    pub fn decoderRuntimeWaitSubmittedFrame(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.waitSubmittedFrame) |op| return op(self.ptr);
    }

    pub fn addLayerNorm(self: *const ComputeBackend, a: CT, b: CT, gamma: CT, beta: CT, dim: usize, eps: f32) !?CT {
        if (self.vtable.addLayerNorm) |f| return f(self.ptr, a, b, gamma, beta, dim, eps);
        return null;
    }

    pub fn rmsNorm(self: *const ComputeBackend, input: CT, weight: CT, dim: usize, eps: f32) !CT {
        return self.vtable.rmsNorm(self.ptr, input, weight, dim, eps);
    }

    pub fn rmsNormBare(self: *const ComputeBackend, input: CT, dim: usize, eps: f32) !?CT {
        if (self.vtable.rmsNormBare) |f| return f(self.ptr, input, dim, eps);
        return null;
    }

    pub fn rmsNormConsumeInput(self: *const ComputeBackend, input: CT, weight: CT, dim: usize, eps: f32) !?CT {
        if (self.vtable.rmsNormConsumeInput) |f| return f(self.ptr, input, weight, dim, eps);
        return null;
    }

    pub fn rmsNormTriple(self: *const ComputeBackend, input: CT, first_weight: CT, second_weight: CT, third_weight: CT, dim: usize, eps: f32) !?RmsNormTripleResult {
        if (self.vtable.rmsNormTriple) |f| {
            return f(self.ptr, input, first_weight, second_weight, third_weight, dim, eps);
        }
        return null;
    }

    pub fn parallelFfnPostResidual(self: *const ComputeBackend, request: *const ParallelFfnPostResidualRequest) !?CT {
        if (self.vtable.parallelFfnPostResidual) |f| return f(self.ptr, request);
        return null;
    }

    pub fn multiStreamGatedRead(self: *const ComputeBackend, request: *const MultiStreamGatedReadRequest) !?MultiStreamGatedReadResult {
        if (self.vtable.multiStreamGatedRead) |f| return f(self.ptr, request);
        return null;
    }

    pub fn multiStreamGatedWrite(self: *const ComputeBackend, request: *const MultiStreamGatedWriteRequest) !?CT {
        if (self.vtable.multiStreamGatedWrite) |f| return f(self.ptr, request);
        return null;
    }

    pub fn gelu(self: *const ComputeBackend, input: CT) !CT {
        return self.observeBackendEntry(.gelu, self.vtable.gelu, .{ self.ptr, input });
    }

    pub fn geluExact(self: *const ComputeBackend, input: CT) !?CT {
        const op = self.vtable.geluExact orelse return null;
        return try op(self.ptr, input);
    }

    pub fn geluNew(self: *const ComputeBackend, input: CT) !CT {
        if (self.vtable.geluNew) |f| return f(self.ptr, input);
        return self.vtable.gelu(self.ptr, input);
    }

    pub fn relu(self: *const ComputeBackend, input: CT) !CT {
        return self.vtable.relu(self.ptr, input);
    }

    pub fn silu(self: *const ComputeBackend, input: CT) !CT {
        return self.vtable.silu(self.ptr, input);
    }

    pub fn quickGelu(self: *const ComputeBackend, input: CT) !CT {
        return self.vtable.quickGelu(self.ptr, input);
    }

    pub fn linearQuickGelu(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        bias: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !?CT {
        if (self.vtable.linearQuickGelu) |f| return f(self.ptr, input, weight, bias, rows, in_dim, out_dim);
        return null;
    }

    pub fn linearRelu(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        bias: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !?CT {
        if (self.vtable.linearRelu) |f| return f(self.ptr, input, weight, bias, rows, in_dim, out_dim);
        return null;
    }

    pub fn denseMlp2(self: *const ComputeBackend, request: *const DenseMlp2Request) !?CT {
        if (self.vtable.denseMlp2) |f| return f(self.ptr, request);
        return null;
    }

    pub fn glinerGatherConcatRelu(self: *const ComputeBackend, request: *const GlinerGatherConcatReluRequest) !?CT {
        if (self.vtable.regions.sequence_projection.gatherConcatRelu) |f| return f(self.ptr, request);
        return null;
    }

    pub fn denseFfnLayerNorm(self: *const ComputeBackend, request: *const DenseFfnLayerNormRequest) !?CT {
        if (self.vtable.denseFfnLayerNorm) |f| return f(self.ptr, request);
        return null;
    }

    pub fn denseLinearLayerNorm(self: *const ComputeBackend, request: *const DenseLinearLayerNormRequest) !?CT {
        if (self.vtable.denseLinearLayerNorm) |f| return f(self.ptr, request);
        return null;
    }

    pub fn linearGelu(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        bias: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !?CT {
        if (self.vtable.linearGelu) |f| return f(self.ptr, input, weight, bias, rows, in_dim, out_dim);
        return null;
    }

    pub fn linearSilu(self: *const ComputeBackend, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize) !?CT {
        if (self.vtable.linearSilu) |f| return f(self.ptr, input, weight, bias, rows, in_dim, out_dim);
        return null;
    }

    pub fn linearScaled(self: *const ComputeBackend, input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize, scale: f32) !?CT {
        if (self.vtable.linearScaled) |f| return f(self.ptr, input, weight, bias, rows, in_dim, out_dim, scale);
        return null;
    }

    pub fn gatedDepthwiseSilu(self: *const ComputeBackend, input: CT, weight: CT, bias: CT, rows: usize, dim: usize, kernel_size: usize) !?CT {
        if (self.vtable.gatedDepthwiseSilu) |f| return f(self.ptr, input, weight, bias, rows, dim, kernel_size);
        return null;
    }

    pub fn linearAdd(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        bias: CT,
        residual: CT,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) !?CT {
        if (self.vtable.linearAdd) |f| return f(self.ptr, input, weight, bias, residual, rows, in_dim, out_dim);
        return null;
    }

    pub fn sigmoid(self: *const ComputeBackend, input: CT) !CT {
        return self.vtable.sigmoid(self.ptr, input);
    }

    pub fn tanh_act(self: *const ComputeBackend, input: CT) !CT {
        return self.vtable.tanh_act(self.ptr, input);
    }

    pub fn unaryConsume(self: *const ComputeBackend, op: UnaryConsumeOp, input: CT) !?CT {
        if (self.vtable.unaryConsume) |f| return f(self.ptr, op, input);
        return null;
    }

    pub fn concat(self: *const ComputeBackend, a: CT, b: CT, total: usize, dim_a: usize, dim_b: usize) !CT {
        return self.vtable.concat(self.ptr, a, b, total, dim_a, dim_b);
    }

    pub fn residualAdd(self: *const ComputeBackend, a: CT, b: CT) !CT {
        if (self.vtable.residual) |f| return self.observeBackendEntry(.add, f, .{ self.ptr, ResidualOperation{ .add = .{ .lhs = a, .rhs = b } } });
        return self.add(a, b);
    }

    pub fn residualScale(self: *const ComputeBackend, input: CT, scalar: CT) !CT {
        if (self.vtable.residual) |f| return f(self.ptr, .{ .scale = .{ .input = input, .scalar = scalar } });
        return self.multiply(input, scalar);
    }

    pub fn residualAddScale(self: *const ComputeBackend, a: CT, b: CT, scalar: CT) !?CT {
        if (self.vtable.residual) |f| return f(self.ptr, .{ .add_scale = .{ .lhs = a, .rhs = b, .scalar = scalar } });
        return self.addMultiplyScalarTensor(a, b, scalar);
    }

    pub fn add(self: *const ComputeBackend, a: CT, b: CT) !CT {
        return self.observeBackendEntry(.add, self.vtable.add, .{ self.ptr, a, b });
    }

    pub fn addBiasRowsConsume(self: *const ComputeBackend, input: CT, bias: CT, rows: usize, out_dim: usize) !?CT {
        if (self.vtable.addBiasRowsConsume) |f| return f(self.ptr, input, bias, rows, out_dim);
        return null;
    }

    pub fn addConsumeLeft(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.addConsumeLeft) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn addConsumeRight(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.addConsumeRight) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn multiplyConsumeLeft(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.multiplyConsumeLeft) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn multiplyConsumeRight(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.multiplyConsumeRight) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn subtractConsumeLeft(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.subtractConsumeLeft) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn divideConsumeLeft(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.divideConsumeLeft) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn lessThanConsumeLeft(self: *const ComputeBackend, a: CT, b: CT) !?CT {
        if (self.vtable.lessThanConsumeLeft) |f| return f(self.ptr, a, b);
        return null;
    }

    pub fn whereSelectConsumeTrue(self: *const ComputeBackend, cond: CT, on_true: CT, on_false: CT) !?CT {
        if (self.vtable.whereSelectConsumeTrue) |f| return f(self.ptr, cond, on_true, on_false);
        return null;
    }

    pub fn whereSelectConsumeFalse(self: *const ComputeBackend, cond: CT, on_true: CT, on_false: CT) !?CT {
        if (self.vtable.whereSelectConsumeFalse) |f| return f(self.ptr, cond, on_true, on_false);
        return null;
    }

    pub fn encoderLocalAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize, radius: usize) !?CT {
        if (self.vtable.encoderLocalAttention) |f| return try f(self.ptr, Q, K, V, mask, batch, seq_len, num_heads, head_dim, radius);
        return null;
    }

    /// Optional exact GELU(gate) * value from [rows, 2*width], without slices.
    pub fn packedGegluExact(self: *const ComputeBackend, input: CT, rows: usize, width: usize) !?CT {
        const op = self.vtable.packedGegluExact orelse return null;
        return op(self.ptr, input, rows, width);
    }

    /// Optional split of packed [batch*seq, 3*heads*dim] QKV, applying full-head
    /// split-half RoPE to Q/K at positions 0..seq-1 in each batch row. Returns
    /// three independently owned tensors; V is copied without rotation.
    pub fn splitQkvRope(self: *const ComputeBackend, input: CT, batch: usize, seq: usize, heads: usize, dim: usize, theta: f32) !?SplitLastDim3Result {
        const op = self.vtable.splitQkvRope orelse return null;
        return op(self.ptr, input, batch, seq, heads, dim, theta);
    }

    pub fn layaActionFeatures(self: *const ComputeBackend, request: *const LayaActionFeaturesRequest) !?CT {
        if (self.vtable.regions.action_scoring.features) |f| return try f(self.ptr, request);
        return null;
    }

    /// Dense attention uses token-major [batch*seq, heads*dim] tensors.
    /// Native, Metal and CUDA also honor explicit head-major 3D/4D storage;
    /// output retains the input's physical layout. Model adapters can keep QKV
    /// linear outputs token-major instead of inserting layout conversions.
    pub fn scaledDotProductAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, mask: []const i64, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        return self.vtable.scaledDotProductAttention(self.ptr, Q, K, V, mask, attn_bias, batch, seq_len, num_heads, head_dim);
    }

    /// Unmasked token-major attention with F32 inputs and probabilities.
    /// Providers select a qualified native schedule or portable attention.
    pub fn scaledDotProductAttentionUnmaskedF32(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        if (self.vtable.unmaskedAttentionF32) |f| {
            return f(self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim);
        }
        return self.scaledDotProductAttention(Q, K, V, &.{}, null, batch, seq_len, num_heads, head_dim);
    }

    /// Allows a qualified reduced-storage schedule with F32 output. The
    /// fallback retains the full-precision attention contract.
    pub fn scaledDotProductAttentionUnmaskedReduced(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        if (self.vtable.unmaskedAttentionReduced) |f|
            return self.observeBackendEntry(.encoder_attention, f, .{ self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim });
        return self.scaledDotProductAttentionUnmaskedF32(Q, K, V, batch, seq_len, num_heads, head_dim);
    }

    pub fn scaledDotProductAttentionUnmaskedVideoBatch(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        if (self.vtable.unmaskedAttentionVideoBatch) |f|
            return self.observeBackendEntry(.encoder_attention, f, .{ self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim });
        return self.scaledDotProductAttentionUnmaskedReduced(Q, K, V, batch, seq_len, num_heads, head_dim);
    }

    /// EmbeddingGemma 2's Gemma4-shaped vision tower requires F32 inputs and
    /// probabilities throughout attention to preserve pretrained retrieval.
    pub fn scaledDotProductAttentionEmbeddingGemma2Vision(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        if (self.vtable.unmaskedAttentionRetrieval) |f| {
            return f(self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim);
        }
        return self.scaledDotProductAttention(Q, K, V, &.{}, null, batch, seq_len, num_heads, head_dim);
    }

    /// Unmasked token-major attention through a query-tile schedule (each
    /// key tile is read once for a tile of query rows), or null when the
    /// backend has none for this shape. Outputs are F32; the backend states
    /// its operand precision with the schedule.
    pub fn scaledDotProductAttentionUnmaskedQueryTiles(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
        const f = self.vtable.unmaskedAttentionQueryTiles orelse return null;
        return f(self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim);
    }

    /// Softmax of two scaled F32 dot products. Relative column j of query i
    /// is read at queries-1-i+j from the unshifted head-major position plane.
    pub fn relativeScoreSoftmax(self: *const ComputeBackend, content: CT, relative: CT, queries: usize, keys: usize, heads: usize, scale: f32, publish_mass: bool) !?RelativeScoreSoftmax {
        const rows = RelativeScoreRows.init(queries, keys, heads) orelse return null;
        // `ANTFLY_RELATIVE_SCORE_PROBABILITIES=0` keeps to the entry that
        // returns the mass too, which ends a plan's segment at each call.
        if (!publish_mass and @import("antfly_platform").env.getenvBoolDefault("ANTFLY_RELATIVE_SCORE_PROBABILITIES", true)) if (self.vtable.relativeScoreProbabilitiesF32) |probabilities| {
            return .{ .probabilities = try probabilities(self.ptr, content, relative, rows, scale) orelse return null };
        };
        const launch = self.vtable.relativeScoreSoftmaxF32 orelse return null;
        return launch(self.ptr, content, relative, rows, scale, publish_mass);
    }

    pub fn mergeRelativeAttention(self: *const ComputeBackend, previous: RelativeAttentionState, next: RelativeAttentionState, heads: usize, queries: usize, dim: usize) !?RelativeAttentionState {
        const launch = self.vtable.mergeRelativeAttentionF32 orelse return null;
        const geometry = RelativeScoreRows.init(queries, 1, heads) orelse return null;
        const width = std.math.cast(u32, dim) orelse return null;
        if (width == 0 or width > std.math.maxInt(u32) - 31) return null;
        _ = std.math.mul(u32, geometry.rows, width) catch return null;
        return launch(self.ptr, previous, next, geometry.heads, geometry.queries, width);
    }

    /// Unmasked token-major attention allowing the provider's qualified
    /// reduced-storage tensor-core schedule; output storage remains F32.
    pub fn scaledDotProductAttentionUnmaskedTensorCore(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        if (self.vtable.unmaskedAttentionTensorCore) |f| {
            return self.observeBackendEntry(.encoder_attention, f, .{ self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim });
        }
        return self.scaledDotProductAttention(Q, K, V, &.{}, null, batch, seq_len, num_heads, head_dim);
    }

    /// Historical adapter retained for existing architecture callers.
    pub fn scaledDotProductAttentionQwen3VlVision(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        return self.scaledDotProductAttentionUnmaskedTensorCore(Q, K, V, batch, seq_len, num_heads, head_dim);
    }

    pub fn tryScaledDotProductAttentionEmbeddingGemma2Vision(self: *const ComputeBackend, Q: CT, K: CT, V: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
        if (self.vtable.regions.vision.tryUnmaskedRetrieval) |f| {
            return f(self.ptr, Q, K, V, batch, seq_len, num_heads, head_dim);
        }
        return null;
    }

    pub fn spatialPoolPrepare(self: *const ComputeBackend, input: CT, bias: ?CT, scale: ?CT, params: SpatialPoolParams) !?CT {
        try params.validate();
        if ((bias == null) != (scale == null)) return error.InvalidTensorShape;
        const op = self.vtable.spatialPoolPrepare orelse return null;
        return op(self.ptr, input, bias, scale, params);
    }

    pub fn runEmbeddingGemma2SourceVisionTower(self: *const ComputeBackend, input: CT, sequence: usize, source_sequence: usize, grid_x: usize, grid_y: usize, batch: usize) !?CT {
        const services = self.vtable.operation_services orelse return error.UnsupportedSourceArithmeticReceiver;
        if (!services.accepts(self.vtable)) return error.UnsupportedSourceArithmeticReceiver;
        _ = try @import("kernel_geometry.zig").SourceGemmRows.resolve(sequence, source_sequence);
        if (batch == 0 or batch > 8 or grid_x == 0 or grid_y == 0 or try std.math.mul(usize, grid_x, grid_y) != sequence) return error.InvalidShape;
        const op = self.vtable.regions.vision.sourceEncoderTower orelse return error.SourceStorageUnavailable;
        return op(self.ptr, input, sequence, source_sequence, grid_x, grid_y, batch, self.execution_control);
    }

    pub fn runEmbeddingGemma2VisionTower(self: *const ComputeBackend, input: CT, sequence: usize, grid_x: usize, grid_y: usize, batch: usize) !?CT {
        const op = self.vtable.regions.vision.encoderTower orelse return null;
        return op(self.ptr, input, sequence, grid_x, grid_y, batch, self.execution_control);
    }

    pub fn preprocessEmbeddingGemma2ImagePatchesInto(self: *const ComputeBackend, destination: CT, row_offset: usize, rgb: []const u8, width: u32, height: u32, stride: usize, target_width: u32, target_height: u32) !bool {
        const op = self.vtable.regions.vision.imagePatchesInto orelse return false;
        try self.checkExecutionControl();
        const result = try op(self.ptr, destination, row_offset, rgb, width, height, stride, target_width, target_height);
        try self.checkExecutionControl();
        return result;
    }

    pub fn preprocessEmbeddingGemma2ImagePatches(self: *const ComputeBackend, rgb: []const u8, width: u32, height: u32, stride: usize, target_width: u32, target_height: u32) !?CT {
        const op = self.vtable.regions.vision.imagePatches orelse return null;
        return op(self.ptr, rgb, width, height, stride, target_width, target_height);
    }

    /// Token-major `Q [queries, heads*head_dim]` attending to `K`/`V`
    /// `[keys, heads*head_dim]` through per-query key ranges (see
    /// `SegmentAttention`). Returns token-major `[queries, heads*head_dim]`.
    pub fn segmentAttention(self: *const ComputeBackend, allocator: std.mem.Allocator, Q: CT, K: CT, V: CT, request: *const SegmentAttention) !CT {
        if (self.vtable.segmentAttention) |f| if (try f(self.ptr, Q, K, V, request)) |out| return out;
        const q = try self.toFloat32(Q, allocator);
        defer allocator.free(q);
        const k = try self.toFloat32(K, allocator);
        defer allocator.free(k);
        const v = try self.toFloat32(V, allocator);
        defer allocator.free(v);
        const out = try @import("inference_linalg").segmentAttentionHost(allocator, q, k, v, request.ranges, request.query_positions, request.key_positions, request.window, request.queries, request.keys, request.num_heads, request.head_dim);
        defer allocator.free(out);
        return self.fromFloat32Shape(out, &.{ @intCast(request.queries), @intCast(request.num_heads * request.head_dim) });
    }

    /// Relative-position attention with the Transformer-XL shift. Inputs
    /// are `[seq_len, heads * head_dim]`; `positions` is
    /// `[2 * seq_len - 1, heads * head_dim]`, row `seq_len - 1 - i + j`
    /// pairing query `i` with key `j`. Per head,
    /// `softmax_j(scale * (q_content[i].K[j] + q_position[i].positions[seq_len-1-i+j])) V`.
    /// Null when the backend has no fused kernel.
    pub fn relativeShiftAttention(self: *const ComputeBackend, q_content: CT, q_position: CT, K: CT, V: CT, positions: CT, seq_len: usize, num_heads: usize, head_dim: usize, scale: f32) !?CT {
        if (self.vtable.relativeShiftAttention) |f| return f(self.ptr, q_content, q_position, K, V, positions, seq_len, num_heads, head_dim, scale);
        return null;
    }

    pub fn scaledDotProductAttentionFull(self: *const ComputeBackend, Q: CT, K: CT, V: CT, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
        if (self.vtable.scaledDotProductAttentionFull) |f| {
            return f(self.ptr, Q, K, V, attn_bias, batch, seq_len, num_heads, head_dim);
        }
        return null;
    }

    pub fn causalSelfAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        return self.observeBackendEntry(.causal_attention, self.vtable.causalSelfAttention, .{ self.ptr, Q, K, V, attn_bias, batch, seq_len, num_heads, head_dim });
    }

    /// A null mask proves all keys visible. An explicit mask remains borrowed.
    pub fn crossAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, enc_mask: ?[]const i64, batch: usize, dec_seq: usize, enc_seq: usize, num_heads: usize, head_dim: usize) !CT {
        return self.observeBackendEntry(.cross_attention, self.vtable.crossAttention, .{ self.ptr, Q, K, V, enc_mask, batch, dec_seq, enc_seq, num_heads, head_dim });
    }

    pub fn relativePositionBias(self: *const ComputeBackend, weight: CT, q_len: usize, k_len: usize, num_heads: usize, num_buckets: usize, max_distance: usize, bidirectional: bool) !CT {
        return self.vtable.relativePositionBias(self.ptr, weight, q_len, k_len, num_heads, num_buckets, max_distance, bidirectional);
    }

    pub fn disentangledRelativeAttentionBackward(self: *const ComputeBackend, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, mask: []const i64, dO: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        return self.vtable.disentangledRelativeAttentionBackward(self.ptr, Q, K, V, Q_r, K_r, mask, dO, batch, seq_len, num_heads, head_dim);
    }

    pub fn disentangledRelativeAttentionBackwardPacked(self: *const ComputeBackend, qkv: CT, qr_kr: CT, attn_bias: CT, dO: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
        const op = self.vtable.disentangledRelativeAttentionBackwardPacked orelse return null;
        return try op(self.ptr, qkv, qr_kr, attn_bias, dO, batch, seq_len, num_heads, head_dim);
    }

    pub fn disentangledRelativeAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !CT {
        try self.checkExecutionControl();
        const output = if (self.vtable.disentangledRelativeAttentionWithControl) |op|
            try op(self.ptr, Q, K, V, Q_r, K_r, mask, batch, seq_len, num_heads, head_dim, self.execution_control)
        else
            try self.vtable.disentangledRelativeAttention(self.ptr, Q, K, V, Q_r, K_r, mask, batch, seq_len, num_heads, head_dim);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn disentangledRelativeAttentionPacked(self: *const ComputeBackend, qkv: CT, qr_kr: CT, attn_bias: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
        const op = self.vtable.disentangledRelativeAttentionPacked orelse return null;
        return try op(self.ptr, qkv, qr_kr, attn_bias, batch, seq_len, num_heads, head_dim);
    }

    /// Test support: boundary entries that all fail, for checking that a
    /// backend without the device primitives never reaches host math.
    pub fn installUnavailableBoundaryEntries(vt: *VTable) void {
        const B = gliner_boundary_device;
        const Fail = struct {
            fn upload(_: *anyopaque, _: *const B.UploadCall) anyerror!CT {
                return error.UnsupportedGlinerBoundaryDevice;
            }
            fn weight(_: *anyopaque, _: *const B.WeightCall) anyerror!CT {
                return error.UnsupportedGlinerBoundaryDevice;
            }
            fn activation(_: *anyopaque, _: *const B.ActivationCall) anyerror!CT {
                return error.UnsupportedGlinerBoundaryDevice;
            }
            fn linear(_: *anyopaque, _: *const B.LinearCall) anyerror!CT {
                return error.UnsupportedGlinerBoundaryDevice;
            }
            fn kernel(_: *anyopaque, _: *const B.KernelCall) anyerror!CT {
                return error.UnsupportedGlinerBoundaryDevice;
            }
            fn attention(_: *anyopaque, _: *const B.RelativeAttentionCall) anyerror!CT {
                return error.UnsupportedGlinerBoundaryDevice;
            }
        };
        vt.boundaryUpload = Fail.upload;
        vt.boundaryWeight = Fail.weight;
        vt.boundaryActivation = Fail.activation;
        vt.boundaryLinear = Fail.linear;
        vt.boundaryKernel = Fail.kernel;
        vt.relativeBoundaryAttention = Fail.attention;
    }

    /// Whether this backend has every planned boundary entry.
    pub fn hasBoundaryOps(self: *const ComputeBackend) bool {
        const v = self.vtable;
        return v.boundaryUpload != null and v.boundaryWeight != null and v.boundaryActivation != null and v.boundaryLinear != null and
            v.boundaryKernel != null and v.relativeBoundaryAttention != null;
    }

    pub fn boundaryUpload(self: *const ComputeBackend, call: *const gliner_boundary_device.UploadCall) !CT {
        const op = self.vtable.boundaryUpload orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn boundaryWeight(self: *const ComputeBackend, call: *const gliner_boundary_device.WeightCall) !CT {
        const op = self.vtable.boundaryWeight orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn boundaryActivation(self: *const ComputeBackend, call: *const gliner_boundary_device.ActivationCall) !CT {
        const op = self.vtable.boundaryActivation orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn boundaryResidentPreparation(self: *const ComputeBackend, enabled: bool) !void {
        const op = self.vtable.boundaryResidentPreparation orelse return error.UnsupportedGlinerBoundaryResidentWeights;
        if (!enabled) return op(self.ptr, false);
        try self.checkExecutionControl();
        try op(self.ptr, true);
        errdefer op(self.ptr, false) catch {};
        try self.checkExecutionControl();
    }

    pub fn boundaryPublishDerived(self: *const ComputeBackend, call: *const gliner_boundary_device.PublishCall) !void {
        const op = self.vtable.boundaryPublishDerived orelse return error.UnsupportedGlinerBoundaryResidentWeights;
        return op(self.ptr, call);
    }

    pub fn boundaryLinear(self: *const ComputeBackend, call: *const gliner_boundary_device.LinearCall) !CT {
        const op = self.vtable.boundaryLinear orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn boundaryEmbedding(self: *const ComputeBackend, call: *const gliner_boundary_device.EmbeddingCall) !CT {
        const op = self.vtable.boundaryEmbedding orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn boundaryKernel(self: *const ComputeBackend, call: *const gliner_boundary_device.KernelCall) !CT {
        const op = self.vtable.boundaryKernel orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn relativeBoundaryAttention(self: *const ComputeBackend, call: *const gliner_boundary_device.RelativeAttentionCall) !CT {
        const op = self.vtable.relativeBoundaryAttention orelse return error.UnsupportedGlinerBoundaryDevice;
        return op(self.ptr, call);
    }

    pub fn boundaryPackedQkv(self: *const ComputeBackend, call: *const gliner_boundary_device.PackedQkvCall) !gliner_boundary_device.PackedQkvResult {
        const op = self.vtable.boundaryPackedQkv orelse return error.UnsupportedGlinerBoundaryPackedQkv;
        return op(self.ptr, call);
    }

    pub fn boundaryFusedFfn(self: *const ComputeBackend, call: *const gliner_boundary_device.FusedFfnRequest) !CT {
        const op = self.vtable.boundaryFusedFfn orelse return error.UnsupportedGlinerBoundaryFusedFfn;
        return op(self.ptr, call);
    }

    pub fn stageReadback(self: *const ComputeBackend, input: CT) !?CT {
        const op = self.vtable.stageReadback orelse return null;
        return try op(self.ptr, input);
    }

    pub fn boundaryQkv(self: *const ComputeBackend, call: *const gliner_boundary_device.QkvCall) !gliner_boundary_device.PackedQkvResult {
        const op = self.vtable.boundaryQkv orelse return error.UnsupportedGlinerBoundaryPackedQkv;
        return op(self.ptr, call);
    }

    pub fn boundaryFusedFfnAvailable(self: *const ComputeBackend) bool {
        if (self.vtable.boundaryFusedFfn == null) return false;
        const op = self.vtable.boundaryFusedFfnAvailable orelse return false;
        return op(self.ptr);
    }

    pub fn compactDebertaRelativeProjectionEnabled(self: *const ComputeBackend, seq_len: usize) bool {
        const op = self.vtable.compactDebertaRelativeProjectionEnabled orelse return false;
        return op(self.ptr, seq_len);
    }

    pub fn disentangledRelativeAttentionCompact(self: *const ComputeBackend, Q: CT, K: CT, V: CT, Q_r: CT, K_r: CT, relative_ids: []const i64, mask: []const i64, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
        const op = self.vtable.disentangledRelativeAttentionCompact orelse return null;
        try self.checkExecutionControl();
        const output = try op(self.ptr, Q, K, V, Q_r, K_r, relative_ids, mask, batch, seq_len, num_heads, head_dim);
        errdefer if (output) |value| self.free(value);
        try self.checkExecutionControl();
        return output;
    }

    pub fn debertaTrainingAttentionV1(self: *const ComputeBackend, qkv: CT, relative: CT, control_i32: CT, attrs: ml.graph.DebertaTrainingAttentionAttrs) !CT {
        _ = try attrs.layout();
        try self.checkExecutionControl();
        const op = self.vtable.regions.relative_encoder.trainingAttention orelse return error.DebertaTrainingAttentionProfileUnavailable;
        const output = try op(self.ptr, qkv, relative, control_i32, attrs, self.execution_control);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn debertaTrainingAttentionBackwardV1(self: *const ComputeBackend, qkv: CT, relative: CT, control_i32: CT, dO: CT, attrs: ml.graph.DebertaTrainingAttentionAttrs) !CT {
        _ = try attrs.layout();
        try self.checkExecutionControl();
        const op = self.vtable.regions.relative_encoder.trainingAttentionBackward orelse return error.DebertaTrainingAttentionProfileUnavailable;
        const output = try op(self.ptr, qkv, relative, control_i32, dO, attrs, self.execution_control);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn segmentTrainingAttentionV1(self: *const ComputeBackend, qkv: CT, control_i32: CT, attrs: ml.graph.SegmentTrainingAttentionAttrs) !CT {
        _ = try attrs.layout();
        try self.checkExecutionControl();
        const op = self.vtable.segmentTrainingAttentionV1 orelse return error.SegmentTrainingAttentionProfileUnavailable;
        const output = try op(self.ptr, qkv, control_i32, attrs, self.execution_control);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn segmentTrainingAttentionBackwardV1(self: *const ComputeBackend, qkv: CT, control_i32: CT, dO: CT, attrs: ml.graph.SegmentTrainingAttentionAttrs) !CT {
        _ = try attrs.layout();
        try self.checkExecutionControl();
        const op = self.vtable.segmentTrainingAttentionBackwardV1 orelse return error.SegmentTrainingAttentionProfileUnavailable;
        const output = try op(self.ptr, qkv, control_i32, dO, attrs, self.execution_control);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn modernBertTrainingAttentionV1(self: *const ComputeBackend, qkv: CT, control_i32: CT, attrs: ml.graph.ModernBertTrainingAttentionAttrs) !CT {
        _ = try attrs.layout();
        try self.checkExecutionControl();
        const op = self.vtable.regions.window_attention.trainingForward orelse return error.ModernBertTrainingAttentionProfileUnavailable;
        const output = try op(self.ptr, qkv, control_i32, attrs, self.execution_control);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn modernBertTrainingAttentionBackwardV1(self: *const ComputeBackend, qkv: CT, control_i32: CT, dO: CT, attrs: ml.graph.ModernBertTrainingAttentionAttrs) !CT {
        _ = try attrs.layout();
        try self.checkExecutionControl();
        const op = self.vtable.regions.window_attention.trainingBackward orelse return error.ModernBertTrainingAttentionProfileUnavailable;
        const output = try op(self.ptr, qkv, control_i32, dO, attrs, self.execution_control);
        errdefer self.free(output);
        try self.checkExecutionControl();
        return output;
    }

    pub fn softmaxConsume(self: *const ComputeBackend, input: CT, dim: u32) !?CT {
        if (self.vtable.softmaxConsume) |f| return f(self.ptr, input, dim);
        return null;
    }

    pub fn logSoftmaxConsume(self: *const ComputeBackend, input: CT, dim: u32) !?CT {
        if (self.vtable.logSoftmaxConsume) |f| return f(self.ptr, input, dim);
        return null;
    }

    pub fn windowedSelfAttention(
        self: *const ComputeBackend,
        input: CT,
        norm_weight: CT,
        norm_bias: CT,
        qkv_weight: CT,
        qkv_bias: CT,
        proj_weight: CT,
        proj_bias: CT,
        batch: usize,
        height: usize,
        width: usize,
        dim: usize,
        num_heads: usize,
        window_size: usize,
    ) !CT {
        return self.vtable.windowedSelfAttention(
            self.ptr,
            input,
            norm_weight,
            norm_bias,
            qkv_weight,
            qkv_bias,
            proj_weight,
            proj_bias,
            batch,
            height,
            width,
            dim,
            num_heads,
            window_size,
        );
    }

    pub fn channelSelfAttention(
        self: *const ComputeBackend,
        input: CT,
        norm_weight: CT,
        norm_bias: CT,
        qkv_weight: CT,
        qkv_bias: CT,
        proj_weight: CT,
        proj_bias: CT,
        batch: usize,
        seq_len: usize,
        dim: usize,
        groups: usize,
    ) !CT {
        return self.vtable.channelSelfAttention(
            self.ptr,
            input,
            norm_weight,
            norm_bias,
            qkv_weight,
            qkv_bias,
            proj_weight,
            proj_bias,
            batch,
            seq_len,
            dim,
            groups,
        );
    }

    pub fn tokenGridConv2d(
        self: *const ComputeBackend,
        input: CT,
        weight: CT,
        bias: CT,
        batch: usize,
        in_channels: usize,
        out_channels: usize,
        height: usize,
        width: usize,
        kernel_h: usize,
        kernel_w: usize,
        stride_h: usize,
        stride_w: usize,
        padding_h: usize,
        padding_w: usize,
        groups: usize,
    ) !CT {
        return self.vtable.tokenGridConv2d(
            self.ptr,
            input,
            weight,
            bias,
            batch,
            in_channels,
            out_channels,
            height,
            width,
            kernel_h,
            kernel_w,
            stride_h,
            stride_w,
            padding_h,
            padding_w,
            groups,
        );
    }

    pub fn conv1d(self: *const ComputeBackend, input: CT, weight: CT, bias: CT, batch: usize, in_channels: usize, out_channels: usize, time_steps: usize, kernel_size: usize, stride: usize, padding: usize) !CT {
        return self.observeBackendEntry(.convolution_1d, self.vtable.conv1d, .{ self.ptr, input, weight, bias, batch, in_channels, out_channels, time_steps, kernel_size, stride, padding });
    }

    pub fn conv2d(self: *const ComputeBackend, input: CT, weight: CT, bias: CT, batch: usize, in_channels: usize, out_channels: usize, height: usize, width: usize, kernel_h: usize, kernel_w: usize, stride_h: usize, stride_w: usize, padding_h: usize, padding_w: usize, groups: usize) !CT {
        return self.observeBackendEntry(.convolution_2d, self.vtable.conv2d, .{ self.ptr, input, weight, bias, batch, in_channels, out_channels, height, width, kernel_h, kernel_w, stride_h, stride_w, padding_h, padding_w, groups });
    }
    pub fn convTranspose(self: *const ComputeBackend, request: *const ConvTransposeRequest) !?CT {
        const op = self.vtable.convTranspose orelse return null;
        return try op(self.ptr, request);
    }

    pub fn averagePool(self: *const ComputeBackend, input: CT, attrs: *const ml.graph.node.AveragePoolAttrs) !CT {
        const op = self.vtable.averagePool orelse return error.UnsupportedPrimitiveOp;
        return op(self.ptr, input, attrs);
    }

    pub fn multiply(self: *const ComputeBackend, a: CT, b: CT) !CT {
        return self.vtable.multiply(self.ptr, a, b);
    }

    pub fn multiplyScalar(self: *const ComputeBackend, input: CT, scale: f32) !?CT {
        const op = self.vtable.multiplyScalar orelse return null;
        return op(self.ptr, input, scale);
    }

    pub fn clampScalar(self: *const ComputeBackend, input: CT, min_value: ?f32, max_value: ?f32) !?CT {
        const op = self.vtable.clampScalar orelse return null;
        return op(self.ptr, input, min_value, max_value);
    }

    pub fn gluRows(self: *const ComputeBackend, input: CT, rows: usize, dim: usize) !?CT {
        const op = self.vtable.gluRows orelse return null;
        return op(self.ptr, input, rows, dim);
    }

    pub fn depthwiseCausalConv1d(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, dim: usize, kernel_size: usize) !?CT {
        const op = self.vtable.depthwiseCausalConv1d orelse return null;
        return op(self.ptr, input, weight, rows, dim, kernel_size);
    }

    pub fn depthwiseGatedDelta(self: *const ComputeBackend, request: *const DepthwiseGatedDeltaRequest) !?CT {
        const op = self.vtable.depthwiseGatedDelta orelse return null;
        try request.validate();
        try self.checkExecutionControl();
        return try op(self.ptr, request);
    }

    pub fn headNormMrope(self: *const ComputeBackend, request: *const HeadNormMropeRequest) !?CT {
        const op = self.vtable.headNormMrope orelse return null;
        if (request.stride != request.head_dim and request.stride != 2 * request.head_dim) return error.InvalidTensorShape;
        if (request.positions.len != 3 * request.rows) return error.InvalidRoPEInput;
        return op(self.ptr, request);
    }

    pub fn interleavedGateProjection(self: *const ComputeBackend, request: *const InterleavedGateProjectionRequest) !?CT {
        const op = self.vtable.interleavedGateProjection orelse return null;
        return op(self.ptr, request);
    }

    /// Four bias-free projections of one input `[rows, in_dim]`
    /// (`weights[i]` is `[out_dims[i], in_dim]`). Backends may stage the
    /// input once for all four. Null when the backend has no shared path;
    /// the caller then runs four `linearNoBias`.
    pub fn linearNoBiasQuad(self: *const ComputeBackend, input: CT, weights: []const CT, rows: usize, in_dim: usize, out_dims: []const usize) !?LinearNoBiasQuadResult {
        if (weights.len != 4 or out_dims.len != 4) return error.InvalidTensorShape;
        const op = self.vtable.linearNoBiasQuad orelse return null;
        return op(self.ptr, input, weights, rows, in_dim, out_dims);
    }

    pub fn gatedDeltaStep(self: *const ComputeBackend, request: *const GatedDeltaStepRequest) !?CT {
        const op = self.vtable.gatedDeltaStep orelse return null;
        try self.checkExecutionControl();
        return try op(self.ptr, request);
    }

    pub fn flattenChannelsTimeFreq(self: *const ComputeBackend, input: CT, time_steps: usize, freq_bins: usize, channels: usize) !?CT {
        const op = self.vtable.flattenChannelsTimeFreq orelse return null;
        return op(self.ptr, input, time_steps, freq_bins, channels);
    }

    pub fn channelLayerNormRelu(self: *const ComputeBackend, input: CT, weight: CT, channels: usize, positions: usize, eps: f32) !?CT {
        const op = self.vtable.channelLayerNormRelu orelse return null;
        return op(self.ptr, input, weight, channels, positions, eps);
    }

    pub fn rmsNormClamped(self: *const ComputeBackend, input: CT, weight: CT, p: NormClampParams) !?CT {
        if (p.rows == 0 or p.dim == 0 or @as(u64, p.rows) * p.dim > std.math.maxInt(u32) or p.flags & ~@as(u32, 3) != 0 or !std.math.isFinite(p.eps) or p.eps <= 0) return error.InvalidTensorShape;
        const op = self.vtable.rmsNormClamped orelse return null;
        try self.checkExecutionControl();
        const result = try op(self.ptr, input, weight, p);
        errdefer if (result) |t| self.free(t);
        try self.checkExecutionControl();
        return result;
    }
    pub fn clippedLinear(self: *const ComputeBackend, input: CT, weight: CT, p: ClippedLinearParams) !?CT {
        try p.validate();
        const op = self.vtable.clippedLinear orelse return null;
        const previous = if (self.vtable.regions.audio_execution.setControl) |set| set(self.ptr, self.execution_control) else null;
        defer if (self.vtable.regions.audio_execution.setControl) |set| {
            _ = set(self.ptr, previous);
        };
        try self.checkExecutionControl();
        const result = try op(self.ptr, input, weight, p);
        errdefer if (result) |t| self.free(t);
        try self.checkExecutionControl();
        return result;
    }
    pub fn audioStorage(self: *const ComputeBackend, begin: bool) !bool {
        const op = self.vtable.regions.audio_execution.storage orelse return false;
        if (self.vtable.operation_services) |services| {
            if (!services.accepts(self.vtable)) return error.UnsupportedAudioStorageReceiver;
        }
        return op(self.ptr, begin);
    }
    pub fn audioPad(self: *const ComputeBackend, input: CT, p: AudioPadParams) !?CT {
        const op = self.vtable.audioPad orelse return null;
        try self.checkExecutionControl();
        if (p.batch == 0 or p.batch > 4 or p.channels == 0 or p.rows == 0 or p.width == 0 or p.output_rows < p.rows) return error.InvalidTensorShape;
        for (p.valid_rows[0..p.batch]) |n| if (n > p.rows) return error.InvalidTensorShape;
        var total: u64 = p.batch;
        for ([_]u32{ p.channels, p.output_rows, p.width }) |factor| total = std.math.mul(u64, total, factor) catch return error.InvalidTensorShape;
        if (total > std.math.maxInt(u32)) return error.InvalidTensorShape;
        const out = try op(self.ptr, input, p);
        errdefer if (out) |ct| self.free(ct);
        try self.checkExecutionControl();
        return out;
    }
    /// Cooperatively cancel between FFN row tiles and restore nested controls.
    pub fn embeddingFFN(self: *const ComputeBackend, layer: usize, input: CT, rows: usize, hidden: usize, intermediate: usize, streamed: bool) !?CT {
        const run = (if (streamed) self.vtable.embeddingStreamedFFN else self.vtable.embeddingGatedFFN) orelse return null;
        try self.checkExecutionControl();
        // A wrapping backend (a plan) records the FFN as one entry and runs
        // it under the wrapped backend's own control; installing a control
        // is a host call it cannot defer.
        const set_control = if (self.vtable.wraps) null else self.vtable.regions.audio_execution.setControl;
        const previous = if (set_control) |set| set(self.ptr, self.execution_control) else null;
        defer if (set_control) |set| {
            _ = set(self.ptr, previous);
        };
        const output = try run(self.ptr, layer, input, rows, hidden, intermediate);
        self.checkExecutionControl() catch |err| {
            if (output) |tensor| self.free(tensor);
            return err;
        };
        return output;
    }

    pub fn supportsAudioExecution(self: *const ComputeBackend) bool {
        return self.vtable.regions.audio_execution.execute != null;
    }

    pub fn audioExecution(self: *const ComputeBackend, key: u64, inputs: []const CT, context: *anyopaque, run: *const fn (*anyopaque, []const CT) anyerror!CT) !?CT {
        return self.audioExecutionWithArenaFunding(key, inputs, context, run, false, null);
    }

    /// The callback borrows read-only inputs and returns an independent output.
    pub fn audioExecutionWithArenaFunding(self: *const ComputeBackend, key: u64, inputs: []const CT, context: *anyopaque, run: *const fn (*anyopaque, []const CT) anyerror!CT, defer_arena: bool, geometry: ?GroupedAudioGeometry) !?CT {
        const op = self.vtable.regions.audio_execution.execute orelse return null;
        const previous = if (self.vtable.regions.audio_execution.setControl) |set| set(self.ptr, self.execution_control) else null;
        defer if (self.vtable.regions.audio_execution.setControl) |set| {
            _ = set(self.ptr, previous);
        };
        try self.checkExecutionControl();
        const cleanup = if (self.call_context) |invocation| invocation.cleanup else @import("../execution/cleanup_context.zig").Context{};
        const dispatch: AudioDispatch = .{
            .cleanup = cleanup,
            .control = self.execution_control,
            .defer_arena = defer_arena,
            .workspace = if (geometry) |group| group.recipe.workspace else null,
            .geometry = geometry,
        };
        const result = try self.observeBackendEntry(.audio_execution, op, .{ self.ptr, key, inputs, context, run, dispatch });
        errdefer if (result) |ct| self.free(ct);
        try self.checkExecutionControl();
        return result;
    }
    pub fn supportsAudioBatchLayouts(self: *const ComputeBackend) bool {
        return self.vtable.channelLayerNormReluBatch != null and self.vtable.flattenChannelsTimeFreqBatch != null and if (self.vtable.audioBatchLayoutsEnabled) |op| op(self.ptr) else false;
    }
    pub fn supportsAudioLogMel(self: *const ComputeBackend) bool {
        return self.vtable.audioLogMel != null and if (self.vtable.audioLogMelEnabled) |op| op(self.ptr) else true;
    }
    pub fn audioLogMel(self: *const ComputeBackend, pcm: CT, plan: CT, mask: CT, frames: usize, hop: usize, floor: f32) !?CT {
        if (frames == 0 or frames > std.math.maxInt(u32) / 512 or hop == 0 or hop > std.math.maxInt(u32) or !std.math.isFinite(floor) or floor <= 0) return error.InvalidTensorShape;
        const op = self.vtable.audioLogMel orelse return null;
        try self.checkExecutionControl();
        const result = try op(self.ptr, pcm, plan, mask, frames, hop, floor);
        errdefer if (result) |ct| self.free(ct);
        try self.checkExecutionControl();
        return result;
    }
    pub fn supportsAudioFft512(self: *const ComputeBackend) bool {
        if (self.vtable.audioFft512 == null) return false;
        return if (self.vtable.audioFft512Enabled) |op| op(self.ptr) else true;
    }
    pub fn audioFft512(self: *const ComputeBackend, input: CT, twiddles: CT, frames: usize) !?CT {
        if (frames == 0 or frames > std.math.maxInt(u32) / 320) return error.InvalidTensorShape;
        try self.checkExecutionControl();
        const op = self.vtable.audioFft512 orelse return null;
        const result = try op(self.ptr, input, twiddles, frames);
        errdefer if (result) |ct| self.free(ct);
        try self.checkExecutionControl();
        return result;
    }
    pub fn channelLayerNormReluBatch(self: *const ComputeBackend, input: CT, weight: CT, batch: usize, channels: usize, positions: usize, eps: f32) !?CT {
        const op = self.vtable.channelLayerNormReluBatch orelse return null;
        try self.checkExecutionControl();
        const result = try op(self.ptr, input, weight, batch, channels, positions, eps);
        errdefer if (result) |ct| self.free(ct);
        try self.checkExecutionControl();
        return result;
    }
    pub fn flattenChannelsTimeFreqBatch(self: *const ComputeBackend, input: CT, batch: usize, time: usize, freq: usize, channels: usize) !?CT {
        const op = self.vtable.flattenChannelsTimeFreqBatch orelse return null;
        try self.checkExecutionControl();
        const result = try op(self.ptr, input, batch, time, freq, channels);
        errdefer if (result) |ct| self.free(ct);
        try self.checkExecutionControl();
        return result;
    }
    pub fn audioFrontend(self: *const ComputeBackend, input: CT, auxiliary: ?CT, params: AudioFrontendParams) !?CT {
        _ = try params.counts();
        try self.checkExecutionControl();
        const op = self.vtable.audioFrontend orelse return null;
        const result = try op(self.ptr, input, auxiliary, params);
        errdefer if (result) |tensor| self.free(tensor);
        try self.checkExecutionControl();
        return result;
    }
    pub fn supportsLinearPackedNamed(self: *const ComputeBackend) bool {
        if (self.vtable.linearPackedNamed == null) return false;
        return if (self.vtable.supportsLinearPackedNamed) |op| op(self.ptr) else true;
    }

    pub fn gemma4AudioLocalAttention(self: *const ComputeBackend, q: CT, k: CT, v: CT, rel: CT, q_dim_scales: CT, valid: CT, params: Gemma4AudioLocalAttentionParams) !?CT {
        const op = self.vtable.localRelativeAttention orelse return null;
        return op(self.ptr, q, k, v, rel, q_dim_scales, valid, params);
    }

    pub fn localRelativeAttentionInto(self: *const ComputeBackend, q: CT, k: CT, v: CT, rel: CT, scales: CT, valid: CT, params: Gemma4AudioLocalAttentionParams, destination: LocalRelativeDestination) !bool {
        const op = self.vtable.regions.audio_attention.localRelativeInto orelse return false;
        return op(self.ptr, q, k, v, rel, scales, valid, params, destination, self.execution_control);
    }

    pub fn addScalar(self: *const ComputeBackend, input: CT, value: f32) !?CT {
        const op = self.vtable.addScalar orelse return null;
        return op(self.ptr, input, value);
    }

    pub fn siluMultiply(self: *const ComputeBackend, gate: CT, up: CT) !?CT {
        const op = self.vtable.siluMultiply orelse return null;
        return op(self.ptr, gate, up);
    }

    pub fn activationMultiply(self: *const ComputeBackend, gate: CT, up: CT, activation: DecoderRuntimeActivationKind) !?CT {
        const op = self.vtable.activationMultiply orelse return null;
        return op(self.ptr, gate, up, activation);
    }

    pub fn activationMultiplyBounded(self: *const ComputeBackend, request: *const ActivationMultiplyBoundedRequest) !?CT {
        const op = self.vtable.activationMultiplyBounded orelse return null;
        return op(self.ptr, request);
    }

    pub fn activationMultiplySliceLastDim(self: *const ComputeBackend, gate: CT, source: CT, start: usize, stop: usize, activation: DecoderRuntimeActivationKind) !?CT {
        const op = self.vtable.activationMultiplySliceLastDim orelse return null;
        return op(self.ptr, gate, source, start, stop, activation);
    }

    pub fn linearNoBiasActivationSliceLastDim(self: *const ComputeBackend, input: CT, weight: CT, source: CT, rows: usize, in_dim: usize, out_dim: usize, start: usize, activation: DecoderRuntimeActivationKind) !?CT {
        const op = self.vtable.linearNoBiasActivationSliceLastDim orelse return null;
        return op(self.ptr, input, weight, source, rows, in_dim, out_dim, start, activation);
    }

    pub fn linearNoBiasPairActivation(self: *const ComputeBackend, input: CT, gate_weight: CT, up_weight: CT, rows: usize, in_dim: usize, out_dim: usize, activation: DecoderRuntimeActivationKind) !?CT {
        const op = self.vtable.linearNoBiasPairActivation orelse return null;
        return op(self.ptr, input, gate_weight, up_weight, rows, in_dim, out_dim, activation);
    }

    pub fn linearNoBiasActivationRhsProjection(self: *const ComputeBackend, input: CT, gate_weight: CT, rhs: CT, proj_weight: CT, rows: usize, in_dim: usize, mid_dim: usize, out_dim: usize, activation: DecoderRuntimeActivationKind) !?CT {
        const op = self.vtable.linearNoBiasActivationRhsProjection orelse return null;
        return op(self.ptr, input, gate_weight, rhs, proj_weight, rows, in_dim, mid_dim, out_dim, activation);
    }

    pub fn addMultiplyScalarTensor(self: *const ComputeBackend, a: CT, b: CT, scalar: CT) !?CT {
        const op = self.vtable.addMultiplyScalarTensor orelse return null;
        return op(self.ptr, a, b, scalar);
    }

    pub fn addWeightedScalars(self: *const ComputeBackend, a: CT, b: CT, scale_a: f32, scale_b: f32) !?CT {
        const op = self.vtable.addWeightedScalars orelse return null;
        return op(self.ptr, a, b, scale_a, scale_b);
    }

    pub fn rmsNormAddMultiplyScalarTensor(self: *const ComputeBackend, input: CT, weight: CT, residual: CT, scalar: CT, dim: usize, eps: f32) !?CT {
        const op = self.vtable.rmsNormAddMultiplyScalarTensor orelse return null;
        return op(self.ptr, input, weight, residual, scalar, dim, eps);
    }

    pub fn rmsNormResidual(self: *const ComputeBackend, input: CT, weight: CT, residual: CT, dim: usize, eps: f32, norm_scale: f32, output_scale: f32) !?CT {
        try self.checkExecutionControl();
        const op = self.vtable.rmsNormResidual orelse return null;
        const result = try op(self.ptr, input, weight, residual, dim, eps, norm_scale, output_scale);
        errdefer if (result) |tensor| self.free(tensor);
        try self.checkExecutionControl();
        return result;
    }

    pub fn modelScalarBounds(self: *const ComputeBackend, key: []const u8, value: ?[4]?f32) !?[4]?f32 {
        try self.checkExecutionControl();
        const op = self.vtable.modelScalarBounds orelse return null;
        const result = try op(self.ptr, key, value);
        try self.checkExecutionControl();
        return result;
    }

    pub fn clampSilu(self: *const ComputeBackend, input: CT, min_value: ?f32, max_value: ?f32) !?CT {
        try self.checkExecutionControl();
        const op = self.vtable.clampSilu orelse return null;
        const result = try op(self.ptr, input, min_value, max_value);
        errdefer if (result) |tensor| self.free(tensor);
        try self.checkExecutionControl();
        return result;
    }

    pub fn rmsNormAddTensor(self: *const ComputeBackend, input: CT, weight: CT, residual: CT, dim: usize, eps: f32) !?CT {
        const op = self.vtable.rmsNormAddTensor orelse return null;
        return op(self.ptr, input, weight, residual, dim, eps);
    }

    pub fn rmsNormAddOutputScaleTensor(self: *const ComputeBackend, input: CT, weight: CT, residual: CT, scalar: CT, dim: usize, eps: f32) !?CT {
        const op = self.vtable.rmsNormAddOutputScaleTensor orelse return null;
        return op(self.ptr, input, weight, residual, scalar, dim, eps);
    }

    pub fn rmsNormAddRmsNormTensor(self: *const ComputeBackend, input: CT, post_weight: CT, residual: CT, pre_weight: CT, dim: usize, eps: f32) !?LinearNoBiasPairResult {
        const op = self.vtable.rmsNormAddRmsNormTensor orelse return null;
        return op(self.ptr, input, post_weight, residual, pre_weight, dim, eps);
    }

    pub fn rmsNormQkvHeadsRope(self: *const ComputeBackend, request: *const QkvHeadsNormRopeRequest) !?LinearNoBiasTripleResult {
        const op = self.vtable.rmsNormQkvHeadsRope orelse return null;
        return op(self.ptr, request);
    }

    pub fn rmsNormHeadsRope(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, total_dim: usize, head_dim: usize, rope_dim: usize, eps: f32, theta: f32, freq_scale: f32, position_offset: usize, seq_len: usize, consecutive_pairs: bool, scale: f32) !?CT {
        const op = self.vtable.rmsNormHeadsRope orelse return null;
        return op(self.ptr, input, weight, rows, total_dim, head_dim, rope_dim, eps, theta, freq_scale, position_offset, seq_len, consecutive_pairs, scale);
    }

    pub fn rope(self: *const ComputeBackend, input: CT, seq_len: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, position_offset: usize, consecutive_pairs: bool) !CT {
        return self.vtable.rope(self.ptr, input, seq_len, head_dim, rope_dim, theta, freq_scale, position_offset, consecutive_pairs);
    }

    pub fn mrope(self: *const ComputeBackend, input: CT, token_count: usize, head_dim: usize, theta: f32, freq_scale: f32, positions: []const u32, sections: [3]u32) !?CT {
        const op = self.vtable.mrope orelse return null;
        if (self.vtable.mrope_strided_prefix and rotaryPrefixWidth(sections) != head_dim) return error.InvalidRoPEInput;
        return op(self.ptr, input, token_count, head_dim, theta, freq_scale, positions, sections);
    }

    /// `partialMrope` with device positions (`VTable.mropeTensor`): null when
    /// the backend has no such op, or when the rotary prefix is narrower
    /// than the head and the op does not take strided heads; the caller then
    /// passes host positions.
    pub fn partialMropeTensor(self: *const ComputeBackend, input: CT, token_count: usize, heads: usize, head_dim: usize, theta: f32, freq_scale: f32, positions: CT, sections: [3]u32) !?CT {
        const op = self.vtable.mropeTensor orelse return null;
        const rotary_dim = std.math.cast(usize, rotaryPrefixWidth(sections)) orelse return error.InvalidRoPEInput;
        if (rotary_dim == 0 or rotary_dim > head_dim) return error.InvalidRoPEInput;
        if (rotary_dim == head_dim) return op(self.ptr, input, token_count, head_dim, theta, freq_scale, positions, sections);
        if (!self.vtable.mrope_strided_prefix) return null;
        const width = try std.math.mul(usize, heads, head_dim);
        if (token_count == 0 or heads == 0 or token_count > std.math.maxInt(i32) or width > std.math.maxInt(i32)) return error.InvalidRoPEInput;
        const shaped = (try self.reshape2d(input, token_count, width)) orelse return null;
        defer self.free(shaped);
        return op(self.ptr, shaped, token_count, head_dim, theta, freq_scale, positions, sections);
    }

    /// Qwen3.5 query/gate projection is interleaved per head, rather than
    /// two contiguous halves of the entire multi-head projection.
    pub fn splitPerHeadGate(self: *const ComputeBackend, input: CT, tokens: usize, heads: usize, head_dim: usize) !struct { query: CT, gate: CT } {
        const rows = try std.math.mul(usize, tokens, heads);
        const width = try std.math.mul(usize, heads, head_dim);
        const per_head = (try self.reshape2d(input, rows, try std.math.mul(usize, head_dim, 2))) orelse return error.UnsupportedOperation;
        defer self.free(per_head);
        const queries = try self.sliceLastDim(per_head, 0, head_dim);
        defer self.free(queries);
        const gates = try self.sliceLastDim(per_head, head_dim, head_dim * 2);
        defer self.free(gates);
        const query = (try self.reshape2d(queries, tokens, width)) orelse return error.UnsupportedOperation;
        errdefer self.free(query);
        const gate = (try self.reshape2d(gates, tokens, width)) orelse return error.UnsupportedOperation;
        return .{ .query = query, .gate = gate };
    }

    fn rotaryPrefixWidth(sections: [3]u32) u64 {
        return 2 * (@as(u64, sections[0]) + sections[1] + sections[2]);
    }

    /// Physical head stride and rotary frequency width are independent. Backends
    /// with a strided kernel can rotate and preserve the tail in one dispatch.
    pub fn partialMrope(self: *const ComputeBackend, input: CT, token_count: usize, heads: usize, head_dim: usize, theta: f32, freq_scale: f32, positions: []const u32, sections: [3]u32) !?CT {
        const rotary_dim = std.math.cast(usize, rotaryPrefixWidth(sections)) orelse return error.InvalidRoPEInput;
        if (rotary_dim == 0 or rotary_dim > head_dim) return error.InvalidRoPEInput;
        if (rotary_dim == head_dim) return self.mrope(input, token_count, head_dim, theta, freq_scale, positions, sections);
        if (self.vtable.mrope_strided_prefix) {
            const op = self.vtable.mrope orelse return null;
            const width = try std.math.mul(usize, heads, head_dim);
            if (token_count == 0 or heads == 0 or token_count > std.math.maxInt(i32) or width > std.math.maxInt(i32)) return error.InvalidRoPEInput;
            const shaped = (try self.reshape2d(input, token_count, width)) orelse return error.UnsupportedOperation;
            defer self.free(shaped);
            return op(self.ptr, shaped, token_count, head_dim, theta, freq_scale, positions, sections);
        }
        const rows = try std.math.mul(usize, token_count, heads);
        const per_head = (try self.reshape2d(input, rows, head_dim)) orelse return error.UnsupportedOperation;
        defer self.free(per_head);
        const prefix = try self.sliceLastDim(per_head, 0, rotary_dim);
        defer self.free(prefix);
        const tail = try self.sliceLastDim(per_head, rotary_dim, head_dim);
        defer self.free(tail);
        const rotated = (try self.mrope(prefix, token_count, rotary_dim, theta, freq_scale, positions, sections)) orelse return null;
        defer self.free(rotated);
        const joined = try self.concat(rotated, tail, rows, rotary_dim, head_dim - rotary_dim);
        defer self.free(joined);
        return (try self.reshape2d(joined, token_count, try std.math.mul(usize, heads, head_dim))) orelse error.UnsupportedOperation;
    }

    pub fn runEmbeddingVisionFFN(self: *const ComputeBackend, input: CT, layer: usize) !?CT {
        const run = self.vtable.embeddingVisionFFN orelse return null;
        try self.checkExecutionControl();
        const previous = if (self.vtable.regions.audio_execution.setControl) |set| set(self.ptr, self.execution_control) else null;
        defer if (self.vtable.regions.audio_execution.setControl) |set| {
            _ = set(self.ptr, previous);
        };
        const output = try run(self.ptr, input, layer);
        self.checkExecutionControl() catch |err| {
            if (output) |ct| self.free(ct);
            return err;
        };
        return output;
    }

    pub fn visionNormRope(self: *const ComputeBackend, input: CT, weight: CT, params: VisionNormRopeParams) !?CT {
        const op = self.vtable.visionNormRope orelse return null;
        return op(self.ptr, input, weight, params);
    }

    /// Split packed QKV and apply two-axis rotation to Q and K in resident storage.
    /// Null means the backend declined the layout before encoding any work.
    pub fn splitRotaryQkv(self: *const ComputeBackend, input: CT, rows: usize, hidden: usize, head_dim: usize, theta: f32, positions: []const u32) !?SplitLastDim3Result {
        const op = self.vtable.splitRotaryQkv orelse return null;
        return op(self.ptr, input, rows, hidden, head_dim, theta, positions);
    }

    pub fn visionRope(self: *const ComputeBackend, input: CT, token_count: usize, head_dim: usize, theta: f32, positions: []const u32) !?CT {
        const op = self.vtable.visionRope orelse return null;
        return op(self.ptr, input, token_count, head_dim, theta, positions);
    }

    pub fn ropeScaled(self: *const ComputeBackend, input: CT, scale: f32, seq_len: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, position_offset: usize, consecutive_pairs: bool) !?CT {
        const op = self.vtable.ropeScaled orelse return null;
        return op(self.ptr, input, scale, seq_len, head_dim, rope_dim, theta, freq_scale, position_offset, consecutive_pairs);
    }

    pub fn ropePerItem(
        self: *const ComputeBackend,
        input: CT,
        batch: usize,
        max_seq_len: usize,
        head_dim: usize,
        rope_dim: usize,
        theta: f32,
        freq_scale: f32,
        query_lengths: []const usize,
        position_offsets: []const usize,
        consecutive_pairs: bool,
    ) !CT {
        return self.vtable.ropePerItem(self.ptr, input, batch, max_seq_len, head_dim, rope_dim, theta, freq_scale, query_lengths, position_offsets, consecutive_pairs);
    }

    pub fn gqaCausalAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, attn_bias: ?CT, batch: usize, seq_len: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize) !CT {
        return self.vtable.gqaCausalAttention(self.ptr, Q, K, V, attn_bias, batch, seq_len, num_heads, num_kv_heads, head_dim);
    }

    pub fn gqaPagedAttention(self: *const ComputeBackend, Q: CT, K: CT, V: CT, attn_bias: ?CT, attention: AttentionContext, batch: usize, num_heads: usize, num_kv_heads: usize, head_dim: usize) !CT {
        if (attention.forward_kv_reuse) |reuse| {
            if (attention.mode != .dense_causal) return error.InvalidForwardKvMode;
            const operands = try reuse.resolve(attention.layer_index, attention.skip_kv_write, K, V);
            var resolved = attention;
            resolved.forward_kv_reuse = null;
            resolved.skip_kv_write = false;
            return self.vtable.gqaPagedAttention(self.ptr, Q, operands.key, operands.value, attn_bias, resolved, batch, num_heads, num_kv_heads, head_dim);
        }
        return self.vtable.gqaPagedAttention(self.ptr, Q, K, V, attn_bias, attention, batch, num_heads, num_kv_heads, head_dim);
    }

    pub fn fromFloat32(self: *const ComputeBackend, data: []const f32) !CT {
        return self.vtable.fromFloat32(self.ptr, data);
    }

    pub fn fromFloat32Shape(self: *const ComputeBackend, data: []const f32, shape: []const i32) !CT {
        var elem_count: usize = 1;
        for (shape) |dim| {
            if (dim < 0) return error.InvalidShape;
            elem_count = std.math.mul(usize, elem_count, @intCast(dim)) catch return error.InvalidShape;
        }
        if (elem_count != data.len) return error.InvalidShape;
        return self.vtable.fromFloat32Shape(self.ptr, data, shape);
    }

    pub fn fromBorrowedFloat32Shape(self: *const ComputeBackend, data: []const f32, shape: []const i32) !CT {
        var count: usize = 1;
        for (shape) |dim| {
            if (dim < 0) return error.InvalidShape;
            count = std.math.mul(usize, count, @intCast(dim)) catch return error.InvalidShape;
        }
        if (count != data.len) return error.InvalidShape;
        if (self.vtable.fromBorrowedFloat32Shape) |run| return run(self.ptr, data, shape);
        return self.fromFloat32Shape(data, shape);
    }
    pub fn hostFloat32Read(self: *const ComputeBackend, tensor: CT) !?[]const f32 {
        if (self.vtable.hostFloat32Read) |run| return run(self.ptr, tensor);
        return null;
    }
    pub fn hostFloat32Write(self: *const ComputeBackend, tensor: CT) !?[]f32 {
        if (self.vtable.hostFloat32Write) |run| return run(self.ptr, tensor);
        return null;
    }

    pub fn fromInt32Shape(self: *const ComputeBackend, data: []const i32, shape: []const i32) !?CT {
        if (self.vtable.fromInt32Shape) |op| {
            return op(self.ptr, data, shape);
        }
        return null;
    }

    pub fn modelConstant(self: *const ComputeBackend, key: []const u8, value: ?CT) !?CT {
        const op = self.vtable.modelConstant orelse return null;
        try self.checkExecutionControl();
        var cache_scope = try self.prepareNativeWeightCache(.{ .constant = .{ .key = key, .value = value } });
        defer cache_scope.close();
        const result = try op(self.ptr, key, value);
        errdefer if (result) |tensor| self.free(tensor);
        // A completed immutable snapshot may remain cached on cancellation,
        // but a canceled consumer must release its handle and return no value.
        try self.checkExecutionControl();
        return result;
    }

    pub fn fromReadOnlyBytes(self: *const ComputeBackend, data: []const u8, dtype: GraphDType, shape: []const i64) !?CT {
        if (self.vtable.fromReadOnlyBytes) |op| if (try op(self.ptr, data, dtype, shape)) |value| return value;
        return self.fromConstantBytes(data, dtype, shape);
    }

    pub fn fromConstantBytes(self: *const ComputeBackend, data: []const u8, dtype: GraphDType, shape: []const i64) !?CT {
        if (self.vtable.fromConstantBytes) |op| return op(self.ptr, data, dtype, shape);
        return null;
    }

    pub fn toFloat32(self: *const ComputeBackend, tensor: CT, allocator: std.mem.Allocator) ![]f32 {
        return self.vtable.toFloat32(self.ptr, tensor, allocator);
    }

    pub fn supportsDeviceTraining(self: *const ComputeBackend) bool {
        return self.vtable.trainingOverwriteF32 != null and
            self.vtable.trainingZeroF32 != null and
            self.vtable.trainingAccumulateF32 != null and
            self.vtable.trainingAdamWManyF32 != null and
            self.vtable.trainingSumSquaresManyF32 != null;
    }

    pub fn trainingOverwriteF32(self: *const ComputeBackend, tensor: CT, data: []const f32, shape: []const i32) !void {
        const op = self.vtable.trainingOverwriteF32 orelse return error.DeviceTrainingUnavailable;
        return op(self.ptr, tensor, data, shape);
    }

    pub fn trainingZeroF32(self: *const ComputeBackend, elem_count: usize, shape: []const i32) !CT {
        const op = self.vtable.trainingZeroF32 orelse return error.DeviceTrainingUnavailable;
        return op(self.ptr, elem_count, shape);
    }

    pub fn trainingAccumulateF32(self: *const ComputeBackend, accum: CT, grad: CT, elem_count: usize, scale: f32, first: bool) !void {
        const op = self.vtable.trainingAccumulateF32 orelse return error.DeviceTrainingUnavailable;
        return op(self.ptr, accum, grad, elem_count, scale, first);
    }

    pub fn trainingFreshF32(self: *const ComputeBackend, shape: []const i32) !CT {
        const op = self.vtable.trainingFreshF32 orelse return error.DeviceTrainingUnavailable;
        return op(self.ptr, shape);
    }

    pub fn trainingAccumulateIntoManyF32(self: *const ComputeBackend, request: *const TrainingAccumulateIntoManyRequest) !void {
        const op = self.vtable.trainingAccumulateIntoManyF32 orelse return error.DeviceTrainingUnavailable;
        try request.validate();
        try self.checkExecutionControl();
        return op(self.ptr, request);
    }

    pub fn trainingAdamWIntoManyF32(self: *const ComputeBackend, request: *const TrainingAdamWIntoManyRequest) !void {
        const op = self.vtable.trainingAdamWIntoManyF32 orelse return error.DeviceTrainingUnavailable;
        try request.validate();
        if (request.options.pytorch_fused != null) return error.DeviceTrainingUnavailable;
        try self.checkExecutionControl();
        return op(self.ptr, request);
    }

    pub fn trainingAdamWManyF32(self: *const ComputeBackend, request: *const TrainingAdamWManyRequest) !void {
        if (request.options.pytorch_fused != null and self.kind() != .cuda) return error.DeviceTrainingUnavailable;
        const op = self.vtable.trainingAdamWManyF32 orelse return error.DeviceTrainingUnavailable;
        try request.validate();
        return op(self.ptr, request);
    }

    /// `trainingAdamWManyF32` over parameter rows.
    pub fn trainingAdamWManyInputsF32(self: *const ComputeBackend, allocator: std.mem.Allocator, inputs: []const TrainingAdamWBatchInput, options: TrainingAdamWBatchOptions) !void {
        var columns = try TrainingAdamWColumns.init(allocator, inputs);
        defer columns.deinit();
        const request = columns.request(options);
        return self.trainingAdamWManyF32(&request);
    }

    pub fn trainingSumSquaresManyF32(self: *const ComputeBackend, request: *const TrainingSumSquaresManyRequest) !f32 {
        const op = self.vtable.trainingSumSquaresManyF32 orelse return error.DeviceTrainingUnavailable;
        try request.validate();
        return op(self.ptr, request);
    }

    pub fn trainingGemmF32(self: *const ComputeBackend, request: *const TrainingGemmRequest) !void {
        const op = self.vtable.trainingGemmF32 orelse return error.DeviceTrainingUnavailable;
        if (request.m == 0 or request.n == 0 or (request.kind != .zero and request.kind != .accumulate and request.k == 0)) return error.InvalidShape;
        if (request.kind == .input_gradient_bf16 and request.scratch == null) return error.InvalidShape;
        return op(self.ptr, request);
    }

    pub fn trainingVocabularyLossF32(self: *const ComputeBackend, request: *const TrainingVocabularyLossRequest) !void {
        const op = self.vtable.trainingVocabularyLossF32 orelse return error.DeviceTrainingUnavailable;
        if (request.rows == 0 or request.width == 0) return error.InvalidShape;
        return op(self.ptr, request);
    }

    pub fn trainingNormsF32(self: *const ComputeBackend, request: *const TrainingNormsRequest) !void {
        const op = self.vtable.trainingNormsF32 orelse return error.DeviceTrainingUnavailable;
        if (request.gradients.len == 0) return error.InvalidTrainingGradient;
        return op(self.ptr, request);
    }

    pub fn trainingAdamWStepF32(self: *const ComputeBackend, request: *const TrainingAdamWStepRequest) !void {
        const op = self.vtable.trainingAdamWStepF32 orelse return error.DeviceTrainingUnavailable;
        try request.validate();
        return op(self.ptr, request);
    }

    pub fn trainingAllReduceF32(self: *const ComputeBackend, request: *const TrainingAllReduceRequest) !void {
        const op = self.vtable.trainingAllReduceF32 orelse return error.DeviceTrainingUnavailable;
        if (request.tensors.len == 0) return error.InvalidTrainingGradient;
        return op(self.ptr, request);
    }

    /// `trainingSumSquaresManyF32` over `NormInput` rows.
    pub fn trainingSumSquaresInputsF32(self: *const ComputeBackend, allocator: std.mem.Allocator, inputs: []const TrainingSumSquaresInput) !f32 {
        const tensors = try allocator.alloc(CT, inputs.len);
        defer allocator.free(tensors);
        const counts = try allocator.alloc(usize, inputs.len);
        defer allocator.free(counts);
        for (inputs, tensors, counts) |input, *tensor, *count| {
            tensor.* = input.tensor;
            count.* = input.elem_count;
        }
        return self.trainingSumSquaresManyF32(&.{ .tensors = tensors, .elem_counts = counts });
    }

    pub fn synchronize(self: *const ComputeBackend) !void {
        const op = self.vtable.synchronize orelse return;
        return op(self.ptr);
    }

    pub fn exportTensorData(self: *const ComputeBackend, tensor: CT, allocator: std.mem.Allocator) !?ExportTensorData {
        if (self.vtable.exportTensorData) |export_tensor_data| {
            return export_tensor_data(self.ptr, tensor, allocator);
        }
        return null;
    }

    /// Collect independently produced device choices in one ordered transfer.
    pub fn readTokenIds(self: *const ComputeBackend, tensors: []const CT, ids: []u32) !void {
        const read = self.vtable.readTokenIds orelse return error.UnsupportedBackendOp;
        if (tensors.len == 0 or tensors.len != ids.len) return error.InvalidTensorShape;
        try read(self.ptr, tensors, ids);
    }

    pub fn beginI32ScalarDownload(self: *const ComputeBackend, tensor: CT) !?PendingI32ScalarDownload {
        if (self.vtable.finishI32ScalarDownload == null or self.vtable.drainI32ScalarDownload == null) return null;
        if (self.vtable.beginI32ScalarDownload) |begin_i32_scalar_download| {
            return begin_i32_scalar_download(self.ptr, tensor);
        }
        return null;
    }

    pub fn finishI32ScalarDownload(self: *const ComputeBackend, pending: PendingI32ScalarDownload) !i32 {
        if (self.vtable.finishI32ScalarDownload) |finish_i32_scalar_download| {
            return finish_i32_scalar_download(self.ptr, pending);
        }
        return error.UnsupportedBackendOp;
    }

    pub fn drainI32ScalarDownload(self: *const ComputeBackend, pending: PendingI32ScalarDownload) !void {
        const drain = self.vtable.drainI32ScalarDownload orelse return error.UnsupportedBackendOp;
        try drain(self.ptr, pending);
    }

    pub fn readFloat32Into(self: *const ComputeBackend, tensor: CT, output: []f32) !bool {
        return self.readFloat32SelectionInto(tensor, null, output);
    }

    /// Download exactly one dense activation into storage owned by its receiver.
    pub fn downloadFloat32(self: *const ComputeBackend, tensor: CT, allocator: std.mem.Allocator, count: usize) ![]f32 {
        if (self.vtable.kernels) |kernels| if (kernels.readFloat32Into != null) {
            const output = try allocator.alloc(f32, count);
            errdefer allocator.free(output);
            if (try self.readFloat32Into(tensor, output)) return output;
            allocator.free(output);
        };
        const output = try self.toFloat32(tensor, allocator);
        errdefer allocator.free(output);
        if (output.len != count) return error.InvalidShape;
        return output;
    }

    pub fn readFloat32RangeInto(self: *const ComputeBackend, tensor: CT, offset: usize, output: []f32) !bool {
        return self.readFloat32SelectionInto(tensor, offset, output);
    }

    fn readFloat32SelectionInto(self: *const ComputeBackend, tensor: CT, offset: ?usize, output: []f32) !bool {
        try self.checkExecutionControl();
        const functions = self.vtable.kernels orelse return false;
        const read = functions.readFloat32Into orelse return false;
        return read(self.ptr, tensor, offset, output);
    }

    pub fn retainImmutableTensor(self: *const ComputeBackend, tensor: CT, allocator: std.mem.Allocator) !?CT {
        if (self.vtable.kernels) |functions| if (functions.retainImmutableTensor) |retain| return retain(self.ptr, tensor);
        const dims = try self.tensorShape(tensor, allocator);
        defer allocator.free(dims);
        if (dims.len > 8) return error.UnsupportedShape;
        var shape: [8]i32 = undefined;
        for (dims, 0..) |dim, axis| shape[axis] = std.math.cast(i32, dim) orelse return error.UnsupportedShape;
        return self.cloneTensorShape(tensor, shape[0..dims.len]);
    }

    pub fn cloneTensorShape(self: *const ComputeBackend, tensor: CT, shape: []const i32) !?CT {
        if (self.vtable.cloneTensorShape) |clone_tensor_shape| {
            return clone_tensor_shape(self.ptr, tensor, shape);
        }
        return null;
    }

    pub fn residentTrainingPrimitive(self: *const ComputeBackend, request: *const resident_training.Request, limits: resident_training.Limits) !CT {
        try self.checkExecutionControl();
        const op = self.vtable.residentTrainingPrimitive orelse return error.UnsupportedResidentTrainingPrimitive;
        const result = try op(self.ptr, request, limits, self.execution_control);
        errdefer self.free(result);
        try self.checkExecutionControl();
        return result;
    }

    pub fn snapshotTensorShape(self: *const ComputeBackend, tensor: CT, shape: []const i32) !CT {
        try self.checkExecutionControl();
        const op = self.vtable.snapshotTensorShape orelse return error.UnsupportedResidentTrainingCapture;
        const result = try op(self.ptr, tensor, shape);
        errdefer self.free(result);
        try self.checkExecutionControl();
        return result;
    }

    /// Reads back bounded norm scalars (one total for pytorch_f32). No gradient values
    /// are copied to the host, and no implicit uploads are permitted.
    pub fn residentTrainingNorm(self: *const ComputeBackend, inputs: []const resident_training.NormInput, limits: resident_training.NormLimits) !resident_training.NormSummary {
        try self.checkExecutionControl();
        if (limits.profile == .pytorch_f32 and self.kind() != .cuda) return error.UnsupportedResidentTrainingPrimitive;
        const op = self.vtable.residentTrainingNorm orelse return error.UnsupportedResidentTrainingPrimitive;
        const result = try op(self.ptr, inputs, limits, self.execution_control);
        try self.checkExecutionControl();
        return result;
    }

    /// Retains the scaled-norm validation on backends without a boolean-only
    /// primitive. This fallback reads only norm scalars, never tensor payloads.
    pub fn residentTrainingValidate(self: *const ComputeBackend, inputs: []const resident_training.ValidationInput, limits: resident_training.ValidationLimits) !resident_training.ValidationSummary {
        try self.checkExecutionControl();
        if (self.vtable.residentTrainingValidate) |op| {
            const result = try op(self.ptr, inputs, limits, self.execution_control);
            try self.checkExecutionControl();
            return result;
        }
        const summary = try self.residentTrainingNorm(inputs, .{
            .primitive = limits.primitive,
            .max_tensors = limits.max_tensors,
            .max_total_elements = limits.max_total_elements,
            .max_partial_bytes = limits.max_partial_bytes,
        });
        const finite = summary.finite and std.math.isFinite(summary.sum_squares) and summary.sum_squares >= 0;
        return .{ .finite = finite, .all_zero = finite and summary.sum_squares == 0, .tensor_count = summary.tensor_count, .partial_bytes = summary.partial_bytes, .download_bytes = summary.download_bytes };
    }

    pub fn residentTrainingInstruction(self: *const ComputeBackend, instruction: *const resident_program.Instruction, inputs: []const CT, limits: resident_program.Limits) !CT {
        try self.checkExecutionControl();
        const op = self.vtable.residentTrainingInstruction orelse return error.UnsupportedResidentProgramBackend;
        const result = try op(self.ptr, instruction, inputs, limits, self.execution_control);
        errdefer self.free(result);
        try self.checkExecutionControl();
        return result;
    }

    pub fn residentTrainingBeginBatch(self: *const ComputeBackend) !bool {
        const op = self.vtable.residentTrainingBeginBatch orelse return false;
        return op(self.ptr);
    }

    pub fn residentTrainingEndBatch(self: *const ComputeBackend, commit: bool) !void {
        const op = self.vtable.residentTrainingEndBatch orelse return;
        return op(self.ptr, commit);
    }

    pub fn attachCompanionWeights(self: *const ComputeBackend, prefix: []const u8, companion: ?*const ComputeBackend) !bool {
        const attach = self.vtable.attachCompanionWeights orelse return false;
        if (companion) |other| if (other.kind() != self.kind()) return false;
        return attach(self.ptr, prefix, companion);
    }

    pub fn copyTensorFromBackend(self: *const ComputeBackend, src_backend: *const ComputeBackend, src_tensor: CT) !?CT {
        if (self.vtable.copyTensorFromBackend) |copy_tensor_from_backend| {
            return copy_tensor_from_backend(self.ptr, src_backend, src_tensor);
        }
        return null;
    }

    pub fn tensorDType(self: *const ComputeBackend, tensor: CT) !tensor_mod.DType {
        if (self.vtable.tensorDType) |tensor_dtype| {
            return tensor_dtype(self.ptr, tensor);
        }
        return error.UnsupportedTensorType;
    }

    pub fn tensorShape(self: *const ComputeBackend, tensor: CT, allocator: std.mem.Allocator) ![]i64 {
        if (self.vtable.tensorShape) |tensor_shape| {
            return tensor_shape(self.ptr, tensor, allocator);
        }
        return error.UnsupportedShape;
    }

    /// Read fixed-rank metadata without a request allocator. A provider
    /// returning another rank cannot publish into this handoff contract.
    pub fn tensorShapeFixed(self: *const ComputeBackend, comptime rank: usize, tensor: CT) !?[rank]i64 {
        var storage: [rank * @sizeOf(i64)]u8 align(@alignOf(i64)) = undefined;
        var bounded = std.heap.FixedBufferAllocator.init(&storage);
        const dimensions = self.tensorShape(tensor, bounded.allocator()) catch |err| switch (err) {
            error.OutOfMemory => return null,
            else => return err,
        };
        if (dimensions.len != rank) return null;
        return dimensions[0..rank].*;
    }

    pub fn tensorShapeMatches(self: *const ComputeBackend, tensor: CT, shape: []const i64) !?bool {
        if (self.vtable.tensorShapeMatches) |tensor_shape_matches| {
            return tensor_shape_matches(self.ptr, tensor, shape);
        }
        return null;
    }

    pub fn evalTensor(self: *const ComputeBackend, tensor: CT) !void {
        if (self.vtable.evalTensor) |eval_tensor| {
            return eval_tensor(self.ptr, tensor);
        }
    }

    /// Download multiple tensors to f32 in a single backend round-trip.
    /// When the backend provides a batched implementation (e.g. single backend eval
    /// of all arrays at once), this reduces GPU sync overhead significantly.
    /// Falls back to sequential toFloat32 calls when no batched path exists.
    /// Caller owns each element of the returned slice and must free them, along
    /// with the outer slice itself, using the same allocator.
    pub fn toFloat32Batch(self: *const ComputeBackend, cts: []const CT, allocator: std.mem.Allocator) ![][]f32 {
        if (self.vtable.toFloat32Batch) |op| return op(self.ptr, cts, allocator);
        const results = try allocator.alloc([]f32, cts.len);
        var done: usize = 0;
        errdefer {
            for (results[0..done]) |r| allocator.free(r);
            allocator.free(results);
        }
        for (cts, results) |ct, *r| {
            r.* = try self.toFloat32(ct, allocator);
            done += 1;
        }
        return results;
    }

    pub fn argmaxLastRow(self: *const ComputeBackend, tensor: CT, rows: usize, dim: usize) !?u32 {
        if (self.vtable.argmaxLastRow) |argmax_last_row| {
            return argmax_last_row(self.ptr, tensor, rows, dim);
        }
        return null;
    }

    pub fn argmaxLastRowFirstSeeded(self: *const ComputeBackend, tensor: CT, rows: usize, dim: usize) !?u32 {
        const reduce = self.vtable.argmaxLastRowFirstSeeded orelse return null;
        return reduce(self.ptr, tensor, rows, dim);
    }

    pub fn argmaxRows(self: *const ComputeBackend, tensor: CT, row_start: usize, row_count: usize, dim: usize, allocator: std.mem.Allocator) !?[]u32 {
        if (self.vtable.argmaxRows) |argmax_rows| {
            return argmax_rows(self.ptr, tensor, row_start, row_count, dim, allocator);
        }
        return null;
    }

    pub fn argmaxRowsSuppress(self: *const ComputeBackend, tensor: CT, row_start: usize, row_count: usize, dim: usize, suppress_token_ids: []const i32, allocator: std.mem.Allocator) !?[]u32 {
        if (self.vtable.argmaxRowsSuppress) |argmax_rows_suppress| {
            return argmax_rows_suppress(self.ptr, tensor, row_start, row_count, dim, suppress_token_ids, allocator);
        }
        return null;
    }

    pub fn decoderRuntimeArgmaxRowsSuppress(self: *const ComputeBackend, tensor: CT, row_start: usize, row_count: usize, dim: usize, suppress_token_ids: []const i32, allocator: std.mem.Allocator) !?[]u32 {
        if (self.vtable.regions.decoder.argmaxRowsSuppress) |argmax_rows_suppress| {
            return argmax_rows_suppress(self.ptr, tensor, row_start, row_count, dim, suppress_token_ids, allocator);
        }
        return null;
    }

    pub fn clusterScreenedArgmaxTensor(self: *const ComputeBackend, request: *const ClusterScreenedArgmaxRequest) !?CT {
        const op = self.vtable.clusterScreenedArgmaxTensor orelse return null;
        return op(self.ptr, request);
    }

    pub fn embeddingRow(self: *const ComputeBackend, weight: CT, row: usize, dim: usize) !?CT {
        const op = self.vtable.embeddingRow orelse return null;
        return op(self.ptr, weight, row, dim);
    }

    pub fn qkvIntoCache(self: *const ComputeBackend, request: *const QkvIntoCacheRequest, position: usize) !?CT {
        const op = self.vtable.qkvIntoCache orelse return null;
        return op(self.ptr, request, position);
    }

    pub fn rowSelectionStats(self: *const ComputeBackend, logits: CT, words: CT, params: *const WhisperLogitsParams) !?CT {
        const op = self.vtable.rowSelectionStats orelse return null;
        return op(self.ptr, logits, words, params);
    }

    pub fn argmaxTokenTensor(self: *const ComputeBackend, logits: CT, dim: usize, suppress_token_ids: []const i32) !?CT {
        const op = self.vtable.argmaxTokenTensor orelse return null;
        return op(self.ptr, logits, dim, suppress_token_ids);
    }

    pub fn argmaxLastRowSuppressTensor(self: *const ComputeBackend, tensor: CT, rows: usize, dim: usize, suppress_token_ids: []const i32) !?CT {
        if (self.vtable.argmaxLastRowSuppressTensor) |argmax_last_row_suppress_tensor| {
            return argmax_last_row_suppress_tensor(self.ptr, tensor, rows, dim, suppress_token_ids);
        }
        return null;
    }

    pub fn sampleLastRow(self: *const ComputeBackend, request: *const SampleLastRowRequest) !?u32 {
        if (self.vtable.sampleLastRow) |sample_last_row| {
            return sample_last_row(self.ptr, request);
        }
        return null;
    }

    pub fn linearNoBiasArgmaxLastRow(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) !?u32 {
        if (self.vtable.linearNoBiasArgmaxLastRow) |op| {
            return op(self.ptr, input, weight, rows, in_dim, out_dim);
        }
        return null;
    }

    pub fn linearNoBiasArgmaxLastRowTensor(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) !?CT {
        if (self.vtable.linearNoBiasArgmaxLastRowTensor) |op| {
            return op(self.ptr, input, weight, rows, in_dim, out_dim);
        }
        return null;
    }

    pub fn linearNoBiasArgmaxLastRowSuppressTensor(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize, suppress_token_ids: []const i32) !?CT {
        if (self.vtable.linearNoBiasArgmaxLastRowSuppressTensor) |op| {
            return op(self.ptr, input, weight, rows, in_dim, out_dim, suppress_token_ids);
        }
        return null;
    }

    pub fn linearNoBiasArgmaxRowsSuppress(self: *const ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize, suppress_token_ids: []const i32, allocator: std.mem.Allocator) !?[]u32 {
        if (self.vtable.linearNoBiasArgmaxRowsSuppress) |op| {
            return op(self.ptr, input, weight, rows, in_dim, out_dim, suppress_token_ids, allocator);
        }
        return null;
    }

    pub fn gemma4MtpPreproject(self: *const ComputeBackend, request: *const Gemma4MtpPreprojectRequest) !?CT {
        if (self.vtable.regions.speculative.preproject) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn gemma4MtpVerifyCommit(self: *const ComputeBackend, request: *const Gemma4MtpVerifyCommitRequest) !?Gemma4MtpVerifyCommitResult {
        if (self.vtable.regions.speculative.verifyCommit) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimePrepareGreedy(self: *const ComputeBackend, request: *const DecoderRuntimeGreedyRequest) !bool {
        if (self.vtable.regions.decoder.prepareGreedy) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimeResetState(self: *const ComputeBackend) !void {
        if (self.vtable.regions.decoder.resetState) |op| {
            return op(self.ptr);
        }
    }

    pub fn decoderRuntimeDecode(self: *const ComputeBackend, request: *const DecoderRuntimeDecodeRequest) !bool {
        if (self.vtable.regions.decoder.decode) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimeDecodeBatch(self: *const ComputeBackend, request: *const DecoderRuntimeDecodeRequest) !bool {
        return self.decoderRuntimeDecode(request);
    }

    pub fn decoderRuntimePlanPrefillFrame(self: *const ComputeBackend, request: *const DecoderRuntimePrefillFramePlanRequest) !bool {
        if (self.vtable.regions.decoder.planPrefillFrame) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimeExecuteGraphCommandPlanFrame(self: *const ComputeBackend, request: *const DecoderRuntimeGraphCommandPlanFrameRequest) !bool {
        if (self.vtable.regions.decoder.executeGraphCommandPlanFrame) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn debertaEncoderPlanFrame(self: *const ComputeBackend, request: *const DebertaEncoderFramePlanRequest) !bool {
        if (self.vtable.regions.relative_encoder.planFrame) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn debertaRelativeEmbeddings(self: *const ComputeBackend, request: *const DebertaRelativeEmbeddingRequest) !?CT {
        const op = self.vtable.regions.relative_encoder.relativeEmbeddings orelse return null;
        return op(self.ptr, request);
    }

    pub fn debertaEncoderLayer(self: *const ComputeBackend, request: *const DebertaEncoderLayerRequest) !?CT {
        if (self.vtable.regions.relative_encoder.layer) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn nomicBertEncoderLayer(self: *const ComputeBackend, request: *const NomicBertEncoderLayerRequest) !?CT {
        if (self.vtable.regions.sequence_encoder.rotaryLayer) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn maskedMeanNormalize(self: *const ComputeBackend, request: *const MaskedMeanNormalizeRequest) !?CT {
        if (self.vtable.maskedMeanNormalize) |op| {
            return op(self.ptr, request);
        }
        return null;
    }
    /// Compatibility adapter for existing prepared encoder callers.
    pub fn nomicBertPoolNormalize(self: *const ComputeBackend, request: *const NomicBertPoolNormalizeRequest) !?CT {
        return self.maskedMeanNormalize(request);
    }

    pub fn decoderRuntimeBeginFrame(self: *const ComputeBackend) !bool {
        if (self.vtable.regions.commands.beginFrame) |op| {
            return op(self.ptr);
        }
        return false;
    }

    pub fn decoderRuntimeSetActiveFrameRegime(self: *const ComputeBackend, regime: DecoderRuntimeFrameRegime) !void {
        if (self.vtable.regions.decoder.setActiveFrameRegime) |op| {
            return op(self.ptr, regime);
        }
    }

    pub fn decoderRuntimePushComputeRegion(
        self: *const ComputeBackend,
        region: DecoderRuntimeComputeRegion,
    ) !DecoderRuntimeComputeRegionScope {
        const op = self.vtable.regions.decoder.pushComputeRegion orelse return .{};
        const previous = (try op(self.ptr, region)) orelse return .{};
        return .{ .backend = self, .previous = previous, .active = true };
    }

    pub fn decoderRuntimePopComputeRegion(self: *const ComputeBackend, previous: usize) !void {
        if (self.vtable.regions.decoder.popComputeRegion) |op| {
            try op(self.ptr, previous);
        }
    }

    pub fn decoderRuntimeHasActiveFrame(self: *const ComputeBackend) bool {
        if (self.vtable.regions.commands.hasActiveFrame) |op| {
            return op(self.ptr);
        }
        return false;
    }

    pub fn decoderRuntimeHasSubmittedFrame(self: *const ComputeBackend) bool {
        if (self.vtable.regions.commands.hasSubmittedFrame) |op| return op(self.ptr);
        return false;
    }

    pub fn decoderRuntimeBeginMoeCheckpoint(self: *const ComputeBackend, layer_count: usize, top_k: usize) !bool {
        if (self.vtable.regions.decoder.beginMoeCheckpoint) |op| {
            return op(self.ptr, layer_count, top_k);
        }
        return false;
    }

    pub fn decoderRuntimeFinishMoeCheckpoint(self: *const ComputeBackend) !bool {
        if (self.vtable.regions.decoder.finishMoeCheckpoint) |op| {
            return op(self.ptr);
        }
        return false;
    }

    pub fn decoderRuntimeSetMoeReplayMode(self: *const ComputeBackend, enabled: bool) !void {
        if (self.vtable.regions.decoder.setMoeReplayMode) |op| {
            try op(self.ptr, enabled);
        }
    }

    pub fn decoderRuntimeSubmitAndWaitFrame(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.submitAndWaitFrame) |op| {
            return op(self.ptr);
        }
    }

    pub fn decoderRuntimeFlushActiveFrame(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.flushActiveFrame) |op| {
            return op(self.ptr);
        }
    }

    pub fn decoderRuntimeCancelFrame(self: *const ComputeBackend) !void {
        if (self.vtable.regions.commands.cancelFrame) |op| {
            return op(self.ptr);
        }
    }

    pub fn gatherPagedKvLayerCache(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        kv: KvCacheView,
        token_count: usize,
        layer_index: usize,
    ) !?PagedKvLayerCacheRows {
        if (self.vtable.gatherPagedKvLayerCache) |op| {
            return op(self.ptr, allocator, kv, token_count, layer_index);
        }
        return null;
    }

    pub fn seedPagedKvLayerCache(
        self: *const ComputeBackend,
        kv: KvCacheView,
        token_count: usize,
        layer_index: usize,
        k_rows_host: []const f32,
        v_rows_host: []const f32,
    ) !bool {
        if (self.vtable.seedPagedKvLayerCache) |op| {
            return op(self.ptr, kv, token_count, layer_index, k_rows_host, v_rows_host);
        }
        return false;
    }

    pub fn directFamilyTimingSnapshot(self: *const ComputeBackend) DirectFamilyTimingSnapshot {
        if (self.vtable.directFamilyTimingSnapshot) |op| {
            return op(self.ptr);
        }
        return .{};
    }

    pub fn decoderRuntimePrepareOrReuseFamily(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        gpt_config: gpt_model.Config,
        current_kv_tokens: usize,
        configured_layer_count: usize,
    ) !DecoderRuntimePrepareReuseResult {
        if (self.vtable.regions.decoder.prepareOrReuseFamily) |op| {
            return op(self.ptr, allocator, gpt_config, current_kv_tokens, configured_layer_count);
        }
        return .{};
    }

    pub fn decoderRuntimePrepareOrReuseTextPrefill(
        self: *const ComputeBackend,
        allocator: std.mem.Allocator,
        gpt_config: gpt_model.Config,
        configured_layer_count: usize,
    ) !DecoderRuntimePrepareReuseResult {
        if (self.vtable.regions.decoder.prepareOrReuseTextPrefill) |op| {
            return op(self.ptr, allocator, gpt_config, configured_layer_count, self.execution_control);
        }
        return .{};
    }

    /// Optional diagnostic instrumentation. Constructor options can observe
    /// the full owner history; this late hook observes allocations since enable.
    /// Explicit cold query; never scans model payloads on the request hot path.
    pub fn modelStorageInventory(self: *const ComputeBackend, allocator: std.mem.Allocator) !?@import("../execution/storage_inventory.zig").Snapshot {
        const query = self.vtable.modelStorageInventory orelse return null;
        return query(self.ptr, allocator);
    }

    pub fn registerTensorOwnershipObservation(self: *const ComputeBackend, tensor: CT) void {
        const kernels = self.vtable.kernels orelse return;
        if (!kernels.accepts(self.vtable)) return;
        if (kernels.registerTensorOwnershipObservation) |register| register(self.ptr, tensor);
    }
    pub fn registerRuntimeObservation(self: *const ComputeBackend) void {
        if (self.vtable.registerRuntimeObservation) |op| op(self.ptr);
    }
    pub fn enableRuntimeObservation(self: *const ComputeBackend) void {
        if (self.vtable.enableRuntimeObservation) |op| op(self.ptr);
    }

    pub fn debugTimingSnapshot(self: *const ComputeBackend) BackendDebugTimingSnapshot {
        if (self.vtable.debugTimingSnapshot) |op| {
            return op(self.ptr);
        }
        // A CPU backend still dispatches kernels and allocates host storage.
        // Without instrumentation those measurements are unknown, not zero.
        // Only device submissions/synchronizations are structurally absent.
        if (self.kind() == .native) return .{ .runtime = .{ .counters = .{ .graph_submissions = 0, .frame_submissions = 0, .synchronizations = 0 } } };
        return .{};
    }

    pub fn trainingRuntimeStats(self: *const ComputeBackend) TrainingRuntimeStats {
        if (self.vtable.trainingRuntimeStats) |op| return op(self.ptr);
        return .{};
    }

    pub fn resetDebugTimingStats(self: *const ComputeBackend) void {
        if (self.vtable.resetDebugTimingStats) |op| {
            op(self.ptr);
        }
    }

    pub fn decoderRuntimeReady(self: *const ComputeBackend) bool {
        if (self.vtable.regions.decoder.ready) |op| {
            return op(self.ptr);
        }
        return false;
    }

    pub fn decoderRuntimeAbsoluteEmbeddingsPrepared(self: *const ComputeBackend) bool {
        if (self.vtable.regions.decoder.absoluteEmbeddingsPrepared) |op| {
            return op(self.ptr);
        }
        return false;
    }

    pub fn decoderRuntimePrepareAbsoluteEmbeddings(self: *const ComputeBackend, request: *const DecoderRuntimePrepareAbsoluteEmbeddingsRequest) !bool {
        if (self.vtable.regions.decoder.prepareAbsoluteEmbeddings) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimeEmbedAbsolutePosition(self: *const ComputeBackend, request: *const DecoderRuntimeEmbedAbsolutePositionRequest) !?CT {
        if (self.vtable.regions.decoder.embedAbsolutePosition) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimePrepareLayerNorm(self: *const ComputeBackend, request: *const DecoderRuntimePrepareLayerNormRequest) !bool {
        if (self.vtable.regions.decoder.prepareLayerNorm) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimeLayerNormSlotPrepared(self: *const ComputeBackend, slot: usize, hidden_size: usize) bool {
        if (self.vtable.regions.decoder.layerNormSlotPrepared) |op| {
            return op(self.ptr, slot, hidden_size);
        }
        return false;
    }

    pub fn decoderRuntimeEnsureLayerNormSlot(self: *const ComputeBackend, request: *const DecoderRuntimeEnsureLayerNormSlotRequest) !?usize {
        if (self.vtable.regions.decoder.ensureLayerNormSlot) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLayerNorm(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLayerNormRequest) !?CT {
        if (self.vtable.regions.decoder.applyLayerNorm) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimePrepareRmsNorm(self: *const ComputeBackend, request: *const DecoderRuntimePrepareRmsNormRequest) !bool {
        if (self.vtable.regions.decoder.prepareRmsNorm) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimeEnsureRmsNormSlot(self: *const ComputeBackend, request: *const DecoderRuntimeEnsureRmsNormSlotRequest) !?usize {
        if (self.vtable.regions.decoder.ensureRmsNormSlot) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyRmsNorm(self: *const ComputeBackend, request: *const DecoderRuntimeApplyRmsNormRequest) !?CT {
        if (self.vtable.regions.decoder.applyRmsNorm) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLayerNormLinearArgmax(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLayerNormLinearArgmaxRequest) !?usize {
        if (self.vtable.regions.decoder.applyLayerNormLinearArgmax) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLayerNormLinear(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLayerNormLinearRequest) !?CT {
        if (self.vtable.regions.decoder.applyLayerNormLinear) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLayerNormLinearSample(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLayerNormLinearSampleRequest) !?usize {
        if (self.vtable.regions.decoder.applyLayerNormLinearSample) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyRmsNormLinearArgmax(self: *const ComputeBackend, request: *const DecoderRuntimeApplyRmsNormLinearArgmaxRequest) !?usize {
        if (self.vtable.regions.decoder.applyRmsNormLinearArgmax) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyRmsNormLinear(self: *const ComputeBackend, request: *const DecoderRuntimeApplyRmsNormLinearRequest) !?CT {
        if (self.vtable.regions.decoder.applyRmsNormLinear) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyRmsNormLinearSample(self: *const ComputeBackend, request: *const DecoderRuntimeApplyRmsNormLinearSampleRequest) !?usize {
        if (self.vtable.regions.decoder.applyRmsNormLinearSample) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeSampleResidentLogits(self: *const ComputeBackend, request: *const DecoderRuntimeSampleResidentLogitsRequest) !?usize {
        if (self.vtable.regions.decoder.sampleResidentLogits) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeResidentLogitsSamplingSupported(self: *const ComputeBackend, request: *const DecoderRuntimeSampleResidentLogitsRequest) bool {
        if (self.vtable.regions.decoder.residentLogitsSamplingSupported) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimePrepareLinear(self: *const ComputeBackend, request: *const DecoderRuntimePrepareLinearRequest) !bool {
        if (self.vtable.regions.decoder.prepareLinear) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn decoderRuntimePreparedSlotGeneration(self: *const ComputeBackend, binding_kind: u32, slot: usize) u64 {
        const op = self.vtable.regions.decoder.preparedSlotGeneration orelse return 0;
        return op(self.ptr, binding_kind, slot);
    }

    pub fn decoderRuntimeLinearSlotPrepared(self: *const ComputeBackend, slot: usize, in_dim: usize, out_dim: usize) bool {
        if (self.vtable.regions.decoder.linearSlotPrepared) |op| {
            return op(self.ptr, slot, in_dim, out_dim);
        }
        return false;
    }

    pub fn decoderRuntimeEnsureLinearSlot(self: *const ComputeBackend, request: *const DecoderRuntimeEnsureLinearSlotRequest) !?usize {
        if (self.vtable.regions.decoder.ensureLinearSlot) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLinear(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearRequest) !?CT {
        if (self.vtable.regions.decoder.applyLinear) |op| {
            return self.observeBackendEntry(.prepared_linear, op, .{ self.ptr, request });
        }
        return null;
    }

    pub fn decoderRuntimeApplyLinearLayerNorm(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearLayerNormRequest) !?CT {
        if (self.vtable.regions.decoder.applyLinearLayerNorm) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyFfnLayerNorm(self: *const ComputeBackend, request: *const DecoderRuntimeApplyFfnLayerNormRequest) !?CT {
        if (self.vtable.regions.decoder.applyFfnLayerNorm) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLinearArgmax(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearArgmaxRequest) !?usize {
        if (self.vtable.regions.decoder.applyLinearArgmax) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyLinearPair(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearPairRequest) !?LinearNoBiasPairResult {
        if (self.vtable.regions.decoder.applyLinearPair) |op| {
            return self.observeBackendEntry(.prepared_linear_pair, op, .{ self.ptr, request });
        }
        return null;
    }

    /// Project K and V into separate caller-owned cache views. False means
    /// the pair declined before writing. After the first write, propagate errors.
    pub fn decoderRuntimeApplyLinearKvInto(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearQkvRequest, key: CT, value: CT) !bool {
        if (self.vtable.regions.decoder.applyLinearKvInto) |op| return self.observeBackendEntry(.prepared_linear_into, op, .{ self.ptr, request, key, value });
        return false;
    }

    /// Single-row fused Q/K/V where K and V are written into `k_out` and
    /// `v_out` (device row views, e.g. rows of a resident cache) and Q is
    /// returned. Null when the backend cannot place the outputs.
    pub fn decoderRuntimeApplyLinearQkvInto(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearQkvRequest, k_out: CT, v_out: CT) !?CT {
        if (self.vtable.regions.decoder.applyLinearQkvInto) |op| return self.observeBackendEntry(.prepared_qkv_into, op, .{ self.ptr, request, k_out, v_out });
        return null;
    }

    /// Open one compute encoder that every subsequent runtime op joins until
    /// the frame is submitted, so a decode step is a single command sequence
    /// instead of one encoder per op. Requires an active frame; returns
    /// false when unsupported.
    pub fn decoderRuntimeBeginPlannedComputeScope(self: *const ComputeBackend) !bool {
        if (self.vtable.regions.decoder.beginPlannedComputeScope) |op| return op(self.ptr);
        return false;
    }

    pub fn decoderRuntimeEndPlannedComputeScope(self: *const ComputeBackend) void {
        if (self.vtable.regions.decoder.endPlannedComputeScope) |op| op(self.ptr);
    }

    /// Let single-row norms and projections reduce across a SIMD group, and
    /// single-query attention over a paged F16 cache score one key per
    /// thread. The sums land in a different order than the ordered kernels,
    /// so only callers with no recorded output history to reproduce turn it
    /// on.
    pub fn decoderRuntimeSetParallelRowKernels(self: *const ComputeBackend, enabled: bool) void {
        if (self.vtable.regions.decoder.setParallelRowKernels) |op| op(self.ptr, enabled);
    }

    /// Products over a few rows (2 to 8) compute each row as a one-row step
    /// does, so a speculative verify's rows choose the planned greedy step's
    /// tokens. Encoding-time state: set it before the forward whose calls
    /// encode those products, and clear it after.
    pub fn decoderRuntimeSetRowInvariantKernels(self: *const ComputeBackend, enabled: bool) void {
        if (self.vtable.regions.decoder.setRowInvariantKernels) |op| op(self.ptr, enabled);
    }

    /// Let the queries inside each span `[first, end)` of absolute prompt
    /// positions see the span's later keys in sliding-window prefill
    /// attention (soft tokens of one image attending to each other), until
    /// cleared with an empty slice. True when the backend applies the spans
    /// to every sliding-window prefill attention it runs from now on; the
    /// caller then leaves the visibility out of its attention contexts.
    /// False leaves the caller's mask to carry it.
    pub fn decoderRuntimeSetPrefillVisibleSpans(self: *const ComputeBackend, spans: []const [2]u32) bool {
        const op = self.vtable.regions.decoder.setPrefillVisibleSpans orelse return false;
        return op(self.ptr, spans);
    }

    /// Hand the device what the open frame has encoded so far, without
    /// waiting, so it runs while the host encodes the rest. The frame still
    /// submits or cancels as one; a backend that cannot do this ignores it.
    pub fn decoderRuntimeStreamFrame(self: *const ComputeBackend) void {
        if (self.vtable.regions.decoder.streamFrame) |op| op(self.ptr);
    }

    /// As `decoderRuntimeStreamFrame`, for a frame encoded behind one that
    /// was submitted and has not been waited for: its commands queue behind
    /// that frame's, so the device goes from one to the other without
    /// waiting for the host. The caller still waits for the earlier frame
    /// before it submits this one.
    pub fn decoderRuntimeStreamFrameAhead(self: *const ComputeBackend) void {
        if (self.vtable.regions.decoder.streamFrameAhead) |op| op(self.ptr);
    }

    /// The caller is about to do host work and then open a frame: start the
    /// device waking now, so the frame does not wait for it. A hint; a
    /// backend whose device does not sleep ignores it.
    pub fn decoderRuntimeWake(self: *const ComputeBackend) void {
        if (self.vtable.regions.decoder.wake) |op| op(self.ptr);
    }

    /// The open frame is about to submit and `tensor` is read to the host
    /// right after: let the frame carry that copy, so the read costs no
    /// second submission. A hint; `toFloat32` is correct without it.
    pub fn decoderRuntimeStageReadback(self: *const ComputeBackend, tensor: CT) void {
        if (self.vtable.regions.decoder.stageReadback) |op| op(self.ptr, tensor);
    }

    /// Let the open frame copy a one-value result (a chosen token) into
    /// mapped slot `slot`, readable with `decoderRuntimeStagedToken` once
    /// that frame finishes, even while a later frame runs. Callers alternate
    /// slots between frames that can be in flight together.
    pub fn decoderRuntimeStageToken(self: *const ComputeBackend, tensor: CT, slot: usize) bool {
        const op = self.vtable.regions.decoder.stageToken orelse return false;
        return op(self.ptr, tensor, slot);
    }

    pub fn decoderRuntimeStagedToken(self: *const ComputeBackend, slot: usize) ?f32 {
        const op = self.vtable.regions.decoder.stagedToken orelse return null;
        return op(self.ptr, slot);
    }

    pub fn decoderRuntimeApplyLinearQkv(self: *const ComputeBackend, request: *const DecoderRuntimeApplyLinearQkvRequest) !?LinearNoBiasTripleResult {
        if (self.vtable.regions.decoder.applyLinearQkv) |op| {
            return self.observeBackendEntry(.prepared_qkv, op, .{ self.ptr, request });
        }
        return null;
    }

    pub fn decoderRuntimeApplyActivation(self: *const ComputeBackend, request: *const DecoderRuntimeApplyActivationRequest) !?CT {
        if (self.vtable.regions.decoder.applyActivation) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyGeluBackward(self: *const ComputeBackend, request: *const DecoderRuntimeApplyGeluBackwardRequest) !?CT {
        if (self.vtable.regions.decoder.applyGeluBackward) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeFfnGeluBackwardChain(self: *const ComputeBackend, request: *const DecoderRuntimeFfnGeluBackwardChainRequest) !?DecoderRuntimeFfnGeluBackwardChainResult {
        if (self.vtable.regions.decoder.ffnGeluBackwardChain) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeFfnGeluBackwardOutput(self: *const ComputeBackend, request: *const DecoderRuntimeFfnGeluBackwardChainRequest) !?DecoderRuntimeFfnGeluBackwardOutputResult {
        if (self.vtable.regions.decoder.ffnGeluBackwardOutput) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyAdd(self: *const ComputeBackend, request: *const DecoderRuntimeApplyAddRequest) !?CT {
        if (self.vtable.regions.decoder.applyAdd) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyAddScale(self: *const ComputeBackend, request: *const DecoderRuntimeApplyAddScaleRequest) !?CT {
        if (request.output != null and !self.vtable.regions.decoder.assigned_outputs.add_scale) return null;
        if (self.vtable.regions.decoder.applyAddScale) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyScaledAddScale(self: *const ComputeBackend, request: *const DecoderRuntimeApplyScaledAddScaleRequest) !?CT {
        if (request.output != null and !self.vtable.regions.decoder.assigned_outputs.scaled_add_scale) return null;
        if (self.vtable.regions.decoder.applyScaledAddScale) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyMultiplyAdd(self: *const ComputeBackend, request: *const DecoderRuntimeApplyMultiplyAddRequest) !?CT {
        if (request.output != null and !self.vtable.regions.decoder.assigned_outputs.multiply_add) return null;
        if (self.vtable.regions.decoder.applyMultiplyAdd) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn decoderRuntimeApplyMultiplyAdd2(self: *const ComputeBackend, request: *const DecoderRuntimeApplyMultiplyAdd2Request) !?CT {
        if (request.output != null and !self.vtable.regions.decoder.assigned_outputs.multiply_add2) return null;
        if (self.vtable.regions.decoder.applyMultiplyAdd2) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn runDenseFfnResidual(self: *const ComputeBackend, request: *const RunDenseFfnResidualRequest) !?CT {
        if (self.vtable.runDenseFfnResidual) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn runGatedFfnResidual(self: *const ComputeBackend, request: *const RunGatedFfnResidualRequest) !?CT {
        if (self.vtable.runGatedFfnResidual) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn gatedFfnNoBias(self: *const ComputeBackend, request: *const GatedFfnNoBiasRequest) !?CT {
        if (self.vtable.gatedFfnNoBias) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn preNormCausalAttention(self: *const ComputeBackend, request: *const PreNormCausalAttentionRequest) !?CT {
        if (self.vtable.preNormCausalAttention) |op| return op(self.ptr, request);
        return null;
    }

    pub fn loraUpAdd(self: *const ComputeBackend, base: CT, down: CT, up: CT, rows: usize, rank: usize, out_dim: usize, scale: f32) !?CT {
        if (self.vtable.loraUpAdd) |op| return op(self.ptr, base, down, up, rows, rank, out_dim, scale);
        return null;
    }

    pub fn runAttention(self: *const ComputeBackend, request: *const RunAttentionRequest) !?CT {
        if (self.vtable.runAttention) |op| {
            if (request.attention.forward_kv_reuse) |reuse| {
                if (request.attention.mode != .dense_causal) return error.InvalidForwardKvMode;
                const operands = try reuse.resolve(request.attention.layer_index, request.attention.skip_kv_write, request.k, request.v);
                var resolved = request.*;
                resolved.k = operands.key;
                resolved.v = operands.value;
                resolved.attention.forward_kv_reuse = null;
                resolved.attention.skip_kv_write = false;
                return op(self.ptr, &resolved);
            }
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn runDeepSeekV4CompressedAttention(self: *const ComputeBackend, request: *const DeepSeekV4CompressedAttentionRequest) !?CT {
        if (self.vtable.runDeepSeekV4CompressedAttention) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn seedPagedAttentionSpan(self: *const ComputeBackend, request: *const SeedPagedAttentionSpanRequest) !bool {
        if (self.vtable.seedPagedAttentionSpan) |op| {
            return op(self.ptr, request);
        }
        return false;
    }

    pub fn runAttentionResidual(self: *const ComputeBackend, request: *const RunAttentionResidualRequest) !?CT {
        if (self.vtable.runAttentionResidual) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn runAttentionOutputResidual(self: *const ComputeBackend, request: *const RunAttentionOutputResidualRequest) !?CT {
        if (self.vtable.runAttentionOutputResidual) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn runDenseDecoderBlock(self: *const ComputeBackend, request: *const RunDenseDecoderBlockRequest) !?CT {
        if (self.vtable.runDenseDecoderBlock) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn runGatedDecoderBlock(self: *const ComputeBackend, request: *const RunGatedDecoderBlockRequest) !?CT {
        if (self.vtable.runGatedDecoderBlock) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    pub fn moeSelectRoutesTensor(self: *const ComputeBackend, request: *const MoeSelectRoutesTensorRequest) !?MoeRoutes {
        const op = self.vtable.moeSelectRoutesTensor orelse return null;
        return op(self.ptr, request);
    }

    pub fn moeRoutedExperts(self: *const ComputeBackend, request: *const MoeRoutedExpertsRequest) !?CT {
        const op = self.vtable.moeRoutedExperts orelse return null;
        return op(self.ptr, request);
    }

    pub fn logitSoftcap(self: *const ComputeBackend, request: *const LogitSoftcapRequest) !?CT {
        const op = self.vtable.logitSoftcap orelse return null;
        return op(self.ptr, request);
    }

    pub fn groupedAttention(self: *const ComputeBackend, request: *const GroupedAttentionRequest) !?CT {
        const op = self.vtable.groupedAttention orelse return null;
        if (request.keys.len == 0 or request.keys.len != request.values.len) return error.InvalidShape;
        return op(self.ptr, request);
    }

    /// Token-major F32 key or value rows (`[keys, kv_heads * dim]`) as the
    /// F16 rows `groupedAttention` converts every segment to, once. The
    /// result may be passed as the first token-major key or value segment of
    /// later `groupedAttention` calls (a constant prefix), which then read it
    /// in place of converting it again; output values are unchanged. Null
    /// where the backend has no such form: keep passing the F32 rows.
    pub fn groupedAttentionKeysF16(self: *const ComputeBackend, rows: CT) !?CT {
        const op = self.vtable.groupedAttentionKeysF16 orelse return null;
        return op(self.ptr, rows);
    }

    pub fn groupedAttentionRetainF16(self: *const ComputeBackend, request: *const GroupedAttentionRetainF16Request) !?CT {
        const op = self.vtable.groupedAttentionRetainF16 orelse return null;
        const r = request;
        if (r.width == 0 or r.keep == 0 or r.keep > r.prefix_rows + r.real or (r.prefix == null) != (r.prefix_rows == 0)) return error.InvalidShape;
        return op(self.ptr, request);
    }

    pub fn residualDepthMix(self: *const ComputeBackend, request: *const ResidualDepthMixRequest) !?CT {
        const op = self.vtable.residualDepthMix orelse return null;
        return op(self.ptr, request);
    }

    pub fn causalTapConv(self: *const ComputeBackend, request: *const CausalTapConvRequest) !?CausalTapConvResult {
        const op = self.vtable.causalTapConv orelse return null;
        return op(self.ptr, request);
    }

    pub fn gatedResidual(self: *const ComputeBackend, request: *const GatedResidualRequest) !?CT {
        const op = self.vtable.gatedResidual orelse return null;
        return op(self.ptr, request);
    }

    pub fn gatedResidualThree(self: *const ComputeBackend, request: *const GatedResidualThreeRequest) !?CT {
        const op = self.vtable.gatedResidualThree orelse return null;
        return op(self.ptr, request);
    }

    pub fn logScaledHeadNorm(self: *const ComputeBackend, request: *const LogScaledHeadNormRequest) !?CT {
        const op = self.vtable.logScaledHeadNorm orelse return null;
        return op(self.ptr, request);
    }

    pub fn indexedRowRms(self: *const ComputeBackend, request: *const IndexedRowRmsRequest) !?CT {
        const op = self.vtable.indexedRowRms orelse return null;
        return op(self.ptr, request);
    }

    pub fn elementView(self: *const ComputeBackend, request: *const ElementViewRequest) !?CT {
        const op = self.vtable.elementView orelse return null;
        return op(self.ptr, request);
    }

    pub fn copyElements(self: *const ComputeBackend, request: *const CopyElementsRequest) !bool {
        const op = self.vtable.copyElements orelse return false;
        return op(self.ptr, request);
    }

    pub fn transducerJointInput(self: *const ComputeBackend, request: *const TransducerJointInputRequest) !?CT {
        const op = self.vtable.transducerJointInput orelse return null;
        return op(self.ptr, request);
    }

    pub fn transducerGreedyAdvance(self: *const ComputeBackend, request: *const TransducerAdvanceRequest) !bool {
        const op = self.vtable.transducerGreedyAdvance orelse return false;
        return op(self.ptr, request);
    }

    pub fn transducerBiasedAdvance(self: *const ComputeBackend, request: *const TransducerBiasedAdvanceRequest) !bool {
        const op = self.vtable.transducerBiasedAdvance orelse return false;
        return op(self.ptr, request);
    }

    pub fn transducerCheckpointRows(self: *const ComputeBackend, request: *const TransducerCheckpointRowsRequest) !bool {
        const op = self.vtable.transducerCheckpointRows orelse return false;
        return op(self.ptr, request);
    }

    pub fn transducerJointHead(self: *const ComputeBackend, request: *const TransducerJointHeadRequest) !?CT {
        const op = self.vtable.transducerJointHead orelse return null;
        return op(self.ptr, request);
    }

    pub fn lstmStepMasked(self: *const ComputeBackend, request: *const LstmStepMaskedRequest) !bool {
        const op = self.vtable.lstmStepMasked orelse return false;
        return op(self.ptr, request);
    }

    pub fn copyRows(self: *const ComputeBackend, request: *const CopyRowsRequest) !bool {
        const op = self.vtable.copyRows orelse return false;
        return op(self.ptr, request);
    }

    pub fn bf16Linear(self: *const ComputeBackend, request: *const Bf16LinearRequest) !?CT {
        const op = self.vtable.bf16Linear orelse return null;
        return op(self.ptr, request);
    }

    /// Free the idle temporaries the backend caches for reuse, such as the
    /// BF16 rows a load freed after packing them: they would otherwise stay
    /// resident as cached buffers no later request fits. Outside a plan; may
    /// wait for the device. A no-op where the backend caches nothing.
    pub fn trimTemporaries(self: *const ComputeBackend) !void {
        if (self.vtable.trimTemporaries) |op| try op(self.ptr);
    }

    pub fn prepareGreedyHead(self: *const ComputeBackend, request: *const PrepareGreedyHeadRequest) !bool {
        const op = self.vtable.prepareGreedyHead orelse return false;
        return op(self.ptr, request);
    }

    /// Null when the backend has no greedy head or `weight` was not prepared.
    pub fn greedyHead(self: *const ComputeBackend, request: *const GreedyHeadRequest, allocator: std.mem.Allocator) !?[]u32 {
        const op = self.vtable.greedyHead orelse return null;
        return op(self.ptr, request, allocator);
    }

    pub fn denseQ8FromBlocks(self: *const ComputeBackend, request: *const DenseQ8FromBlocksRequest) !?CT {
        const op = self.vtable.denseQ8FromBlocks orelse return null;
        return op(self.ptr, request);
    }

    pub fn denseBf16Pack(self: *const ComputeBackend, request: *const DenseBf16PackRequest) !?CT {
        const op = self.vtable.denseBf16Pack orelse return null;
        return op(self.ptr, request);
    }

    /// A zeroed BF16 `[rows, cols]` tensor made on the device; null where
    /// the backend has no device fill (the caller uploads zeros).
    pub fn zerosBf16(self: *const ComputeBackend, rows: u32, cols: u32) !?CT {
        const op = self.vtable.zerosBf16 orelse return null;
        return op(self.ptr, rows, cols);
    }

    pub fn prepareBlockScaledExperts(self: *const ComputeBackend, request: *const PrepareBlockScaledExpertsRequest) !bool {
        const op = self.vtable.prepareBlockScaledExperts orelse return false;
        return op(self.ptr, request);
    }

    pub fn patchTransformerStage(self: *const ComputeBackend, request: *const PatchTransformerStageRequest) !?CT {
        const op = self.vtable.patchTransformerStage orelse return null;
        return op(self.ptr, request);
    }

    pub fn visionAttention(self: *const ComputeBackend, request: *const VisionAttentionRequest) !?CT {
        const op = self.vtable.visionAttention orelse return null;
        return op(self.ptr, request);
    }

    pub fn pagedRelativeAttention(self: *const ComputeBackend, request: *const PagedRelativeAttentionRequest) !?PagedRelativeAttentionResult {
        const op = self.vtable.pagedRelativeAttention orelse return null;
        return op(self.ptr, request);
    }

    pub fn residualSum3(self: *const ComputeBackend, request: *const ResidualSum3Request) !?CT {
        const op = self.vtable.residualSum3 orelse return null;
        return op(self.ptr, request);
    }

    pub fn weightedRowsRms(self: *const ComputeBackend, request: *const WeightedRowsRmsRequest) !?CT {
        const op = self.vtable.weightedRowsRms orelse return null;
        return op(self.ptr, request);
    }

    pub fn residualAddRms(self: *const ComputeBackend, request: *const ResidualAddRmsRequest) !?ResidualAddRmsResult {
        const op = self.vtable.residualAddRms orelse return null;
        return op(self.ptr, request);
    }

    pub fn headRmsRope(self: *const ComputeBackend, request: *const HeadRmsRopeRequest) !?CT {
        const op = self.vtable.headRmsRope orelse return null;
        return op(self.ptr, request);
    }

    pub fn swigluBf16(self: *const ComputeBackend, request: *const SwigluBf16Request) !?CT {
        const op = self.vtable.swigluBf16 orelse return null;
        return op(self.ptr, request);
    }

    pub fn blockGqaAttention(self: *const ComputeBackend, request: *const BlockGqaAttentionRequest) !?CT {
        const op = self.vtable.blockGqaAttention orelse return null;
        return op(self.ptr, request);
    }

    pub fn lowRankRecurrentGate(self: *const ComputeBackend, request: *const LowRankRecurrentGateRequest) !?LowRankRecurrentGateResult {
        const op = self.vtable.lowRankRecurrentGate orelse return null;
        return op(self.ptr, request);
    }

    pub fn indexedRowGather(self: *const ComputeBackend, request: *const IndexedRowGatherRequest) !?CT {
        const op = self.vtable.indexedRowGather orelse return null;
        return op(self.ptr, request);
    }

    pub fn softcappedSumArgmax(self: *const ComputeBackend, request: *const SoftcappedSumArgmaxRequest) !bool {
        const op = self.vtable.softcappedSumArgmax orelse return false;
        return op(self.ptr, request);
    }

    /// Routes on the device, then the routed experts, both recordable. Null
    /// when the backend has either half missing or declines.
    pub fn moeDeviceRouted(self: *const ComputeBackend, request: *const MoeForwardFusedRequest) !?CT {
        if (self.vtable.moeSelectRoutesTensor == null or self.vtable.moeRoutedExperts == null) return null;
        const routes = (try self.moeSelectRoutesTensor(&.{
            .layer_index = request.layer_index,
            .router_logits = request.router_logits,
            .total = request.total,
            .num_experts = request.num_experts,
            .top_k = request.top_k,
            .router_logit_scale = request.router_logit_scale,
            .expert_scale = request.expert_scale,
            .scoring = request.scoring,
            .route_bias = request.route_bias,
            .route_scale = request.route_scale,
        })) orelse return null;
        defer self.free(routes.ids);
        defer self.free(routes.weights);
        return self.moeRoutedExperts(&.{
            .layer_index = request.layer_index,
            .input = request.input,
            .route_ids = routes.ids,
            .route_weights = routes.weights,
            .w1 = request.w1,
            .w3 = request.w3,
            .w2 = request.w2,
            .expert_scale = request.expert_scale,
            .total = request.total,
            .hidden_size = request.hidden_size,
            .inter_size = request.inter_size,
            .num_experts = request.num_experts,
            .top_k = request.top_k,
            .activation = request.activation,
        });
    }

    pub fn prewarmA4bMappedLayer0(
        self: *const ComputeBackend,
        request: *const A4bMappedLayer0PrewarmRequest,
    ) !?A4bMappedLayer0PrewarmResult {
        if (self.vtable.prewarmA4bMappedLayer0) |op| {
            return op(self.ptr, request);
        }
        return null;
    }

    /// GPU-accelerated LoRA gradient accumulation.
    /// Returns true if the GPU path ran, false if the backend does not support it
    /// (so the caller can fall back to the CPU implementation).
    pub fn accumulateLoRAGrads(
        self: ComputeBackend,
        allocator: std.mem.Allocator,
        grad_a: []f32,
        grad_b: []f32,
        inputs: []const f32,
        output_grads: []const f32,
        lora_a: []const f32,
        lora_b: []const f32,
        rows: usize,
        in_features: usize,
        out_features: usize,
        rank: usize,
        scale: f32,
    ) anyerror!bool {
        if (self.vtable.accumulateLoRAGrads) |f| {
            try f(self.ptr, allocator, grad_a, grad_b, inputs, output_grads, lora_a, lora_b, rows, in_features, out_features, rank, scale);
            return true;
        }
        return false;
    }

    /// Reshape a 2D tensor to new dimensions (same total elements).
    /// Returns null if the backend doesn't support reshape.
    pub fn reshape2d(self: *const ComputeBackend, input: CT, rows: usize, cols: usize) !?CT {
        if (self.vtable.reshape2d) |reshape| {
            return reshape(self.ptr, input, rows, cols);
        }
        return null;
    }

    /// Slice the last dimension: [rows, D] → [rows, stop-start].
    /// Falls back to CPU download+slice+upload if not supported.
    pub fn sliceLastDim(self: *const ComputeBackend, input: CT, start: usize, stop: usize) !CT {
        if (self.vtable.sliceLastDim) |slice_fn| {
            return slice_fn(self.ptr, input, start, stop);
        }
        return error.UnsupportedOperation;
    }

    // ── Primitive op wrappers (for training / lowered graph execution) ──

    pub fn primSubtract(self: *const ComputeBackend, a: CT, b: CT) !CT {
        if (self.vtable.subtract) |f| return f(self.ptr, a, b);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primDivide(self: *const ComputeBackend, a: CT, b: CT) !CT {
        if (self.vtable.divide) |f| return f(self.ptr, a, b);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primNegate(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.negate) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primSqrt(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.sqrtOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primRsqrt(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.rsqrtOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primExp(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.expOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primLog(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.logOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primSin(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.sinOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primCos(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.cosOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primTanh(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.tanhOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primErf(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.erfOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primAbs(self: *const ComputeBackend, a: CT) !CT {
        if (self.vtable.absOp) |f| return f(self.ptr, a);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primLessThan(self: *const ComputeBackend, a: CT, b: CT) !CT {
        if (self.vtable.lessThan) |f| return f(self.ptr, a, b);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primWhereSelect(self: *const ComputeBackend, cond: CT, on_true: CT, on_false: CT) !CT {
        if (self.vtable.whereSelect) |f| return f(self.ptr, cond, on_true, on_false);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primReduceSum(self: *const ComputeBackend, input: CT, axes: []const u8, input_shape: []const i64) !CT {
        if (self.vtable.reduceSumOp) |f| return f(self.ptr, input, axes, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primReduceMax(self: *const ComputeBackend, input: CT, axes: []const u8, input_shape: []const i64) !CT {
        if (self.vtable.reduceMaxOp) |f| return f(self.ptr, input, axes, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primReduceMean(self: *const ComputeBackend, input: CT, axes: []const u8, input_shape: []const i64) !CT {
        if (self.vtable.reduceMeanOp) |f| return f(self.ptr, input, axes, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primArgMax(self: *const ComputeBackend, input: CT, axis: u8, keepdims: bool, input_shape: []const i64) !CT {
        if (self.vtable.argmaxOp) |f| return f(self.ptr, input, axis, keepdims, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primReshape(self: *const ComputeBackend, input: CT, new_shape: []const i64) !CT {
        if (self.vtable.reshapeOp) |f| return f(self.ptr, input, new_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primTranspose(self: *const ComputeBackend, input: CT, perm: []const u8, input_shape: []const i64) !CT {
        if (self.vtable.transposeOp) |f| return f(self.ptr, input, perm, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primBroadcastInDim(self: *const ComputeBackend, input: CT, target_shape: []const i64, broadcast_axes: []const u8, input_shape: []const i64) !CT {
        if (self.vtable.broadcastInDimOp) |f| return f(self.ptr, input, target_shape, broadcast_axes, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primDotGeneral(self: *const ComputeBackend, lhs: CT, rhs: CT, lhs_shape: []const i64, rhs_shape: []const i64, lhs_contracting: []const u8, rhs_contracting: []const u8, lhs_batch: []const u8, rhs_batch: []const u8) !CT {
        if (self.vtable.dotGeneralOp) |f| return f(self.ptr, lhs, rhs, lhs_shape, rhs_shape, lhs_contracting, rhs_contracting, lhs_batch, rhs_batch);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn dotGeneral2DMany(self: *const ComputeBackend, request: *const DotGeneral2DManyRequest) !?DotGeneral2DManyResult {
        if (self.vtable.dotGeneral2DMany) |f| return f(self.ptr, request);
        return null;
    }
    pub fn primScatterAdd(self: *const ComputeBackend, input: CT, indices: CT, input_shape: []const i64, indices_shape: []const i64, axis: u8) !CT {
        if (self.vtable.scatterAddOp) |f| return f(self.ptr, input, indices, input_shape, indices_shape, axis);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primGather(self: *const ComputeBackend, input: CT, indices: CT, axis: u8, input_shape: []const i64) !CT {
        if (self.vtable.gatherOp) |f| return f(self.ptr, input, indices, axis, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primGatherAddBiasAxis0(self: *const ComputeBackend, input: CT, bias: CT, indices: CT, input_shape: []const i64) !?CT {
        if (self.vtable.gatherAddBiasAxis0Op) |f| return f(self.ptr, input, bias, indices, input_shape);
        return null;
    }
    pub fn primSlice(self: *const ComputeBackend, input: CT, starts: []const i64, limits: []const i64, strides: []const i64, input_shape: []const i64) !CT {
        if (self.vtable.sliceOp) |f| return f(self.ptr, input, starts, limits, strides, input_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primConcatPrim(self: *const ComputeBackend, a: CT, b: CT, axis: u8, a_shape: []const i64, b_shape: []const i64) !CT {
        if (self.vtable.concatPrimOp) |f| return f(self.ptr, a, b, axis, a_shape, b_shape);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primSoftmax(self: *const ComputeBackend, input: CT, dim: u32) !CT {
        if (self.vtable.softmaxOp) |f| return f(self.ptr, input, dim);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn primLogSoftmax(self: *const ComputeBackend, input: CT, dim: u32) !CT {
        if (self.vtable.logSoftmaxOp) |f| return f(self.ptr, input, dim);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn selectedTokenLogprobs(self: *const ComputeBackend, logits: CT, row_indices: []const u32, token_ids: []const u32, rows: usize, vocab_size: usize) !?CT {
        if (self.vtable.selectedTokenLogprobs) |f| return f(self.ptr, logits, row_indices, token_ids, rows, vocab_size);
        return null;
    }
    pub fn selectedTiedHeadLogits(self: *const ComputeBackend, request: *const SelectedTiedHeadLogitsRequest) !CT {
        if (self.vtable.selectedTiedHeadLogits) |f| return f(self.ptr, request);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn selectedTiedHeadBackward(self: *const ComputeBackend, request: *const SelectedTiedHeadBackwardRequest) !CT {
        if (self.vtable.selectedTiedHeadBackward) |f| return f(self.ptr, request);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn maskedBceWithLogitsLoss(self: *const ComputeBackend, request: *const MaskedBceWithLogitsRequest) !CT {
        if (self.vtable.maskedBceWithLogitsLoss) |f| return f(self.ptr, request);
        return error.UnsupportedPrimitiveOp;
    }
    pub fn maskedBceWithLogitsBackward(self: *const ComputeBackend, request: *const MaskedBceWithLogitsBackwardRequest) !CT {
        if (self.vtable.maskedBceWithLogitsBackward) |f| return f(self.ptr, request);
        return error.UnsupportedPrimitiveOp;
    }
};

fn fallbackLinearLoRA(
    self: *const ComputeBackend,
    input: CT,
    base_weight: CT,
    bias: CT,
    lora_a: CT,
    lora_b: CT,
    alpha: f32,
    rank: usize,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
) !CT {
    _ = rank;
    _ = .{ self, input, base_weight, bias, lora_a, lora_b, alpha, rows, in_dim, out_dim };
    return error.LinearLoRANotImplemented;
}

test "GLiNER label GRU preserves residual mode through the backend API" {
    const Probe = struct {
        modes: [2]bool = undefined,
        calls: usize = 0,
        marker: u8 = 0,

        fn run(raw: *anyopaque, request: *const GlinerLabelGruCombinedRequest) !?CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(usize, 3), request.num_labels);
            try std.testing.expectEqual(@as(usize, 8), request.hidden_size);
            self.modes[self.calls] = request.add_residual;
            self.calls += 1;
            return @ptrCast(&self.marker);
        }
    };
    var probe = Probe{};
    var vtable: ComputeBackend.VTable = undefined;
    vtable.regions.sequence_projection.gruSummary = Probe.run;
    const cb = ComputeBackend{ .ptr = &probe, .vtable = &vtable };
    const label_embeddings: CT = @ptrCast(&probe.marker);

    try std.testing.expect((try cb.glinerLabelGruCombined(label_embeddings, 3, 8)) != null);
    try std.testing.expect((try cb.glinerLabelGru(label_embeddings, 3, 8, false)) != null);
    try std.testing.expectEqual(@as(usize, 2), probe.calls);
    try std.testing.expectEqualSlices(bool, &.{ true, false }, &probe.modes);
}

test "DeBERTa embeddings forward controls and release cancelled backend outputs" {
    const Probe = struct {
        checks: usize = 0,
        cancelled: bool = false,

        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.cancelled) return error.Cancelled;
        }

        fn control(self: *@This()) InferenceExecutionControl {
            return .{ .ptr = self, .check_fn = check };
        }
    };
    const Fake = struct {
        expected_control: *Probe,
        cancel_during: bool,
        return_null: bool,
        calls: usize = 0,
        frees: usize = 0,
        output_live: bool = false,
        marker: u8 = 0,

        fn embeddings(raw: *anyopaque, request: *const DebertaEmbeddingsRequest) !?CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            const control = request.control orelse return error.MissingForwardedControl;
            try std.testing.expectEqual(@as(?*anyopaque, self.expected_control), control.ptr);
            try control.check();
            if (self.cancel_during) self.expected_control.cancelled = true;
            if (self.return_null) return null;
            self.output_live = true;
            return @ptrCast(&self.marker);
        }

        fn free(raw: *anyopaque, tensor: CT) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(tensor == @as(CT, @ptrCast(&self.marker)));
            std.debug.assert(self.output_live);
            self.output_live = false;
            self.frees += 1;
        }
    };
    const Case = enum { success, pre_cancel, post_cancel, null_output, cancelled_null };
    // A cancelled request-local fallback must not replace an installed backend
    // control. Repeat the ownership cases with each supported control source.
    for ([_]bool{ false, true }) |has_backend_control| {
        for (std.enums.values(Case)) |case| {
            var request_probe = Probe{ .cancelled = has_backend_control };
            var backend_probe = Probe{};
            const selected = if (has_backend_control) &backend_probe else &request_probe;
            selected.cancelled = case == .pre_cancel;
            var fake = Fake{
                .expected_control = selected,
                .cancel_during = case == .post_cancel or case == .cancelled_null,
                .return_null = case == .null_output or case == .cancelled_null,
            };
            var vtable: ComputeBackend.VTable = undefined;
            vtable.regions.relative_encoder.embeddings = Fake.embeddings;
            vtable.freeTensor = Fake.free;
            const cb = ComputeBackend{
                .ptr = &fake,
                .vtable = &vtable,
                .execution_control = if (has_backend_control) backend_probe.control() else null,
            };
            defer if (fake.output_live) cb.free(@ptrCast(&fake.marker));
            const request = DebertaEmbeddingsRequest{
                .word_embeddings = @ptrCast(&fake.marker),
                .layer_norm_weight = @ptrCast(&fake.marker),
                .layer_norm_bias = @ptrCast(&fake.marker),
                .input_ids = &.{0},
                .attention_mask = &.{1},
                .total = 1,
                .hidden_size = 1,
                .eps = 1e-7,
                .control = request_probe.control(),
            };
            if (case == .pre_cancel or fake.cancel_during) {
                try std.testing.expectError(error.Cancelled, cb.debertaEmbeddings(request));
            } else {
                const output = try cb.debertaEmbeddings(request);
                try std.testing.expectEqual(!fake.return_null, output != null);
                try std.testing.expectEqual(@as(usize, 0), fake.frees);
                if (output) |tensor| cb.free(tensor);
            }
            try std.testing.expectEqual(@as(usize, if (case == .pre_cancel) 0 else 1), fake.calls);
            try std.testing.expectEqual(@as(usize, if (case == .pre_cancel) 1 else 3), selected.checks);
            try std.testing.expectEqual(@as(usize, if (case == .success or case == .post_cancel) 1 else 0), fake.frees);
            try std.testing.expect(!fake.output_live);
            if (has_backend_control) try std.testing.expectEqual(@as(usize, 0), request_probe.checks);
        }
    }
}

test "embeddinggemma2 audio frontend bounds every kernel index and ABI" {
    try std.testing.expectEqual(@as(usize, 24), @sizeOf(AudioFrontendParams));
    try std.testing.expectError(error.InvalidTensorShape, (AudioFrontendParams{ .mode = 0, .rows = 2, .width = 4, .hop = std.math.maxInt(u32) }).counts());
    try std.testing.expectError(error.InvalidTensorShape, (AudioFrontendParams{ .mode = 4, .rows = 2, .width = 4 }).counts());
    try std.testing.expectError(error.InvalidTensorShape, (AudioFrontendParams{ .mode = 3, .rows = 2, .width = 4, .floor = std.math.nan(f32) }).counts());
    const window = try (AudioFrontendParams{ .mode = 0, .rows = 3, .width = 4, .hop = 2 }).counts();
    try std.testing.expectEqual(@as(usize, 8), window.input);
    try std.testing.expectEqual(@as(usize, 12), window.output);
}

/// Scalar bounds are applied during input loads and the GEMM epilogue.
/// Cold-prepared projection destinations. input_workspace belongs to the
/// current synchronous invocation and may never alias input or output bytes.
pub const AudioPreparedLinearRequest = struct {
    input: CT,
    slot: usize,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    clip: ?ClippedLinearParams = null,
    output: ?CT = null,
    input_workspace: ?CT = null,
};

pub const ClippedLinearParams = extern struct {
    rows: u32,
    in_dim: u32,
    out_dim: u32,
    flags: u32,
    input_min: f32,
    input_max: f32,
    output_min: f32,
    output_max: f32,
    pub fn validate(p: @This()) !void {
        const max = std.math.maxInt(u32);
        if (p.rows == 0 or p.in_dim == 0 or p.out_dim == 0 or p.flags & ~@as(u32, 31) != 0 or p.rows > max - 31 or p.in_dim > max - 31 or p.out_dim > max - 31 or @as(u64, p.rows) * p.in_dim > max or @as(u64, p.rows) * p.out_dim > max or @as(u64, p.in_dim) * p.out_dim > max) return error.InvalidTensorShape;
    }
};

test "embeddinggemma2 clipped projection bounds every Metal index before backend access" {
    var p = ClippedLinearParams{ .rows = 33, .in_dim = 35, .out_dim = 39, .flags = 31, .input_min = -1, .input_max = 1, .output_min = -1, .output_max = 1 };
    try p.validate();
    p.rows = std.math.maxInt(u32);
    try std.testing.expectError(error.InvalidTensorShape, p.validate());
    p.rows = 33;
    p.in_dim = std.math.maxInt(u32);
    try std.testing.expectError(error.InvalidTensorShape, p.validate());
    p.in_dim = 35;
    p.flags = 32;
    try std.testing.expectError(error.InvalidTensorShape, p.validate());
    p.rows = 1;
    p.out_dim = 1;
    p.in_dim = std.math.maxInt(u32);
    p.flags = 0;
    try std.testing.expectError(error.InvalidTensorShape, p.validate());
}

pub const NormClampParams = extern struct { rows: u32, dim: u32, flags: u32, reserved: u32 = 0, eps: f32, lo: f32, hi: f32, padding: f32 = 0 };

/// NCHW geometry padding; valid rows are geometry, independent of model masks.
pub const AudioPadParams = extern struct {
    batch: u32,
    channels: u32,
    rows: u32,
    width: u32,
    output_rows: u32,
    valid_rows: [4]u32,
};

/// Immutable EmbeddingGemma2 bindings, indexed independently of request shapes.
pub const EmbeddingModelWeight = enum {
    input_norm,
    post_attention_norm,
    pre_ffn_norm,
    post_ffn_norm,
    post_ple_norm,
    q_norm,
    k_norm,
    final_norm,
    ple_norm,
    pub fn suffix(self: @This()) []const u8 {
        return switch (self) {
            .input_norm => "input_layernorm.weight",
            .post_attention_norm => "post_attention_layernorm.weight",
            .pre_ffn_norm => "pre_feedforward_layernorm.weight",
            .post_ffn_norm => "post_feedforward_layernorm.weight",
            .post_ple_norm => "ple_block.post_per_layer_input_norm.weight",
            .q_norm => "self_attn.q_norm.weight",
            .k_norm => "self_attn.k_norm.weight",
            .final_norm => "language_model.norm.weight",
            .ple_norm => "language_model.ple.per_layer_projection_norm.weight",
        };
    }
    pub fn fromSuffix(comptime name: []const u8) ?@This() {
        inline for (comptime std.meta.tags(@This()).*) |tag| {
            if (std.mem.eql(u8, name, tag.suffix())) return tag;
        }
        return null;
    }
    pub fn index(self: @This(), layer: usize) usize {
        const id: usize = @backingInt(self);
        return if (id < 7) layer * 7 + id else 24 * 7 + id - 7;
    }
};
pub const EmbeddingModelProjection = enum {
    q,
    k,
    v,
    attention_out,
    gate,
    up,
    down,
    ple_gate,
    ple_out,
    packed_qkv,
    packed_ffn,
    pub fn suffix(self: @This()) []const u8 {
        return switch (self) {
            .q => "self_attn.q_proj.weight",
            .k => "self_attn.k_proj.weight",
            .v => "self_attn.v_proj.weight",
            .attention_out => "self_attn.o_proj.weight",
            .gate => "mlp.gate_proj.weight",
            .up => "mlp.up_proj.weight",
            .down => "mlp.down_proj.weight",
            .ple_gate => "ple_block.per_layer_input_gate.weight",
            .ple_out => "ple_block.per_layer_projection.weight",
            .packed_qkv, .packed_ffn => "",
        };
    }
    pub fn fromSuffix(comptime name: []const u8) ?@This() {
        inline for (comptime std.meta.tags(@This()).*) |tag| {
            if (std.mem.eql(u8, name, tag.suffix())) return tag;
        }
        return null;
    }
};

test "embeddinggemma2 indexed model bindings cover distinct layers and global coefficients" {
    try std.testing.expectEqual(EmbeddingModelWeight.q_norm, EmbeddingModelWeight.fromSuffix("self_attn.q_norm.weight").?);
    try std.testing.expectEqual(EmbeddingModelProjection.ple_out, EmbeddingModelProjection.fromSuffix("ple_block.per_layer_projection.weight").?);
    var seen: [170]bool = @splat(false);
    for (std.meta.tags(EmbeddingModelWeight)) |kind| {
        const count: usize = if (@backingInt(kind) < 7) 24 else 1;
        for (0..count) |layer| {
            const index = kind.index(layer);
            try std.testing.expect(!seen[index]);
            seen[index] = true;
        }
    }
    for (seen) |value| try std.testing.expect(value);
}

pub const EmbeddingModelVisibility = struct {
    ranges: []u32,
    windowed: []u32,
    positions: []i32,
    gather: []i64,
    global_metadata: CT,
    window_metadata: CT,
};

pub const EmbeddingCompactVisibility = struct {
    visibility: EmbeddingModelVisibility,
    source_rows: []i64,
    offsets: []usize,
    ones: []i64,
    device_positions: CT,
};

pub const EmbeddingWorkspaceSpec = struct {
    rows: usize,
    hidden: usize,
    alternate_qkv_width: usize,
    /// packed QKV, attention output, packed FFN, down, PLE gate, PLE output.
    widths: [6]usize,
};
pub const EmbeddingMediaTemplate = struct { ids: []i64, mask: []i64 };

test "embeddinggemma2 streamed FFN restores controls and releases post-cancel outputs" {
    const Probe = struct {
        cancelled: bool = false,
        fn check(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.cancelled) return error.Cancelled;
        }
    };
    const Fixture = struct {
        active: ?InferenceExecutionControl = null,
        probe: *Probe,
        cancel_during: bool,
        calls: usize = 0,
        frees: usize = 0,
        token: u8 = 0,
        fn set(raw: *anyopaque, value: ?InferenceExecutionControl) ?InferenceExecutionControl {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const previous = self.active;
            self.active = value;
            return previous;
        }
        fn run(raw: *anyopaque, _: usize, _: CT, _: usize, _: usize, _: usize) anyerror!?CT {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(@as(?*anyopaque, self.probe), self.active.?.ptr);
            try self.active.?.check();
            if (self.cancel_during) self.probe.cancelled = true;
            return @ptrCast(&self.token);
        }
        fn free(raw: *anyopaque, _: CT) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.frees += 1;
        }
    };
    for ([_]u8{ 0, 1, 2 }) |case| {
        var probe = Probe{ .cancelled = case == 1 };
        var old_probe = Probe{};
        const old = InferenceExecutionControl{ .ptr = &old_probe, .check_fn = Probe.check };
        var fixture = Fixture{ .probe = &probe, .cancel_during = case == 2, .active = old };
        var table: ComputeBackend.VTable = undefined;
        table.embeddingStreamedFFN = Fixture.run;
        table.regions.audio_execution.setControl = Fixture.set;
        table.freeTensor = Fixture.free;
        const cb = ComputeBackend{ .ptr = &fixture, .vtable = &table, .execution_control = .{ .ptr = &probe, .check_fn = Probe.check } };
        if (case == 0) {
            const output = (try cb.embeddingFFN(0, @ptrCast(&fixture.token), 4, 4, 8, true)).?;
            cb.free(output);
        } else try std.testing.expectError(error.Cancelled, cb.embeddingFFN(0, @ptrCast(&fixture.token), 4, 4, 8, true));
        try std.testing.expectEqual(@as(?*anyopaque, &old_probe), fixture.active.?.ptr);
        try std.testing.expectEqual(@as(usize, if (case == 1) 0 else 1), fixture.calls);
        try std.testing.expectEqual(@as(usize, if (case == 1) 0 else 1), fixture.frees);
    }
}

test {
    _ = kernel_descriptor;
    _ = @import("embedding_vision_plan.zig");
}

test "MTP shared verify decision covers correction bonus EOS and checked geometry" {
    var choices = [_]u32{ 3, 5, 7, 11 };
    const drafts = [_]i64{ 3, 5, 7 };
    var request = Gemma4MtpVerifyCommitRequest{ .input = @ptrFromInt(8), .weight = @ptrFromInt(16), .rows = 4, .in_dim = 1, .out_dim = 12, .suppress_token_ids = &.{}, .draft_tokens = &drafts, .eos_token_ids = &.{ -1, 11 }, .accept_bonus = true, .allocator = std.testing.allocator };
    const all = try request.classifyTargetChoices(&choices);
    try std.testing.expectEqual(@as(usize, 3), all.matched_drafts);
    try std.testing.expectEqual(@as(usize, 4), all.accepted);
    try std.testing.expect(all.had_bonus and all.hit_eos and all.commit_forward_required);
    try std.testing.expect(!all.target_choices_owned and all.accepted_hidden_row == null);
    request.accept_bonus = false;
    const skipped = try request.classifyTargetChoices(&choices);
    try std.testing.expect(skipped.bonus_skipped and !skipped.commit_forward_required and !skipped.hit_eos);
    try std.testing.expectEqual(@as(?usize, 2), skipped.accepted_hidden_row);
    for (0..drafts.len) |mismatch| {
        choices = .{ 3, 5, 7, 11 };
        choices[mismatch] = 11;
        const result = try request.classifyTargetChoices(&choices);
        try std.testing.expectEqual(mismatch, result.matched_drafts);
        try std.testing.expectEqual(mismatch + 1, result.accepted);
        try std.testing.expect(result.correction_added and result.hit_eos and result.commit_forward_required);
    }
    choices = .{ 3, 5, 7, 11 };
    request.eos_token_ids = &.{ -1, 5 };
    const eos = try request.classifyTargetChoices(&choices);
    try std.testing.expectEqual(@as(usize, 2), eos.accepted);
    try std.testing.expect(eos.hit_eos and !eos.correction_added and !eos.had_bonus);
    request.rows = 3;
    try std.testing.expectError(error.InvalidTensorShape, request.verifyLength());
    request.rows = 4;
    try std.testing.expectError(error.InvalidTensorShape, request.classifyTargetChoices(choices[0..3]));
    request.draft_tokens = &.{ 3, -1, 7 };
    try std.testing.expectError(error.InvalidModelOutput, request.classifyTargetChoices(&choices));
    request.draft_tokens = &.{};
    try std.testing.expectEqual(@as(?usize, null), try request.verifyLength());
    try std.testing.expectError(error.InvalidTensorShape, request.classifyTargetChoices(&choices));
    const fake: [*]const i64 = @ptrFromInt(8);
    request.draft_tokens = fake[0..std.math.maxInt(usize)];
    request.rows = std.math.maxInt(usize);
    try std.testing.expectError(error.InvalidTensorShape, request.verifyLength());
}

test "backend traits come from the backend, else from its kind" {
    const Probe = struct {
        fn metal(_: *anyopaque) BackendKind {
            return .metal;
        }
        fn answer(_: *anyopaque) BackendTraits {
            return .{ .command_frames = true };
        }
    };
    var marker: u8 = 0;
    var vtable: ComputeBackend.VTable = undefined;
    vtable.backendKind = Probe.metal;
    vtable.backendTraits = null;
    const cb = ComputeBackend{ .ptr = &marker, .vtable = &vtable };
    // No answer: Metal's defaults.
    try std.testing.expectEqual(BackendTraits.forKind(.metal), cb.traits());
    try std.testing.expect(cb.traits().prefers_resident_inputs and cb.traits().batched_relative_attention);
    try std.testing.expectEqual(@as(u32, 64), cb.traits().cache_row_alignment);
    // An answer replaces the defaults whole.
    vtable.backendTraits = Probe.answer;
    try std.testing.expectEqual(BackendTraits{ .command_frames = true }, cb.traits());
    try std.testing.expectEqual(BackendTraits{ .planned_decode = true }, BackendTraits.forKind(.native));
}

test "native runtime telemetry does not report unmeasured host work as zero" {
    const Probe = struct {
        fn kind(_: *anyopaque) BackendKind {
            return .native;
        }
    };
    var marker: u8 = 0;
    var vtable: ComputeBackend.VTable = undefined;
    vtable.backendKind = Probe.kind;
    vtable.debugTimingSnapshot = null;
    const backend = ComputeBackend{ .ptr = &marker, .vtable = &vtable };
    const snapshot = backend.debugTimingSnapshot().runtime;
    try std.testing.expectEqual(@as(?u64, null), snapshot.counters.kernel_dispatches);
    try std.testing.expectEqual(@as(?u64, null), snapshot.counters.physical_allocations);
    try std.testing.expectEqual(@as(?u64, null), snapshot.counters.physical_frees);
    try std.testing.expectEqual(@as(?u64, null), snapshot.memory.live_bytes);
    try std.testing.expectEqual(@as(?u64, 0), snapshot.counters.graph_submissions);
}

test "decoder assigned output contracts decline legacy providers before submission" {
    const Fixture = struct {
        fn record(raw: *anyopaque) void {
            const count: *usize = @ptrCast(@alignCast(raw));
            count.* += 1;
        }
        fn addScale(raw: *anyopaque, _: *const DecoderRuntimeApplyAddScaleRequest) anyerror!?CT {
            record(raw);
            return null;
        }
        fn scaledAddScale(raw: *anyopaque, _: *const DecoderRuntimeApplyScaledAddScaleRequest) anyerror!?CT {
            record(raw);
            return null;
        }
        fn multiplyAdd(raw: *anyopaque, _: *const DecoderRuntimeApplyMultiplyAddRequest) anyerror!?CT {
            record(raw);
            return null;
        }
        fn multiplyAdd2(raw: *anyopaque, _: *const DecoderRuntimeApplyMultiplyAdd2Request) anyerror!?CT {
            record(raw);
            return null;
        }
    };
    var submissions: usize = 0;
    var table = @import("native_compute.zig").vtable_impl;
    table.regions.decoder.applyAddScale = Fixture.addScale;
    table.regions.decoder.applyScaledAddScale = Fixture.scaledAddScale;
    table.regions.decoder.applyMultiplyAdd = Fixture.multiplyAdd;
    table.regions.decoder.applyMultiplyAdd2 = Fixture.multiplyAdd2;
    const cb = ComputeBackend{ .ptr = &submissions, .vtable = &table };
    const value: CT = @ptrFromInt(16);
    try std.testing.expectEqual(@as(?CT, null), try cb.decoderRuntimeApplyAddScale(&.{ .lhs = value, .rhs = value, .dim = 1, .scale = 0.5, .output = value }));
    try std.testing.expectEqual(@as(?CT, null), try cb.decoderRuntimeApplyScaledAddScale(&.{ .lhs = value, .rhs = value, .dim = 1, .lhs_scale = 0.5, .output_scale = 0.25, .output = value }));
    try std.testing.expectEqual(@as(?CT, null), try cb.decoderRuntimeApplyMultiplyAdd(&.{ .lhs = value, .rhs = value, .addend = value, .dim = 1, .output = value }));
    try std.testing.expectEqual(@as(?CT, null), try cb.decoderRuntimeApplyMultiplyAdd2(&.{ .lhs0 = value, .rhs0 = value, .lhs1 = value, .rhs1 = value, .dim = 1, .output = value }));
    try std.testing.expectEqual(@as(usize, 0), submissions);
    _ = try cb.decoderRuntimeApplyAddScale(&.{ .lhs = value, .rhs = value, .dim = 1, .scale = 0.5 });
    _ = try cb.decoderRuntimeApplyScaledAddScale(&.{ .lhs = value, .rhs = value, .dim = 1, .lhs_scale = 0.5, .output_scale = 0.25 });
    _ = try cb.decoderRuntimeApplyMultiplyAdd(&.{ .lhs = value, .rhs = value, .addend = value, .dim = 1 });
    _ = try cb.decoderRuntimeApplyMultiplyAdd2(&.{ .lhs0 = value, .rhs0 = value, .lhs1 = value, .rhs1 = value, .dim = 1 });
    try std.testing.expectEqual(@as(usize, 4), submissions);
}

test "audio execution forwards caller cleanup authority" {
    const Cleanup = @import("../execution/cleanup_context.zig").Context;
    const Invocation = @import("../execution/invocation_context.zig").Context;
    const Epoch = @import("../execution/retirement_sink.zig").Epoch;
    const Fixture = struct {
        fn execute(raw: *anyopaque, _: u64, _: []const CT, context: *anyopaque, run: *const fn (*anyopaque, []const CT) anyerror!CT, dispatch: ComputeBackend.AudioDispatch) anyerror!?CT {
            const observed: *Cleanup = @ptrCast(@alignCast(raw));
            observed.* = dispatch.cleanup;
            return try run(context, &.{});
        }
        fn body(_: *anyopaque, _: []const CT) anyerror!CT {
            return @ptrFromInt(16);
        }
    };
    var table = @import("native_compute.zig").vtable_impl;
    table.regions.audio_execution.execute = Fixture.execute;
    var observed: Cleanup = .{};
    var cb = ComputeBackend{ .ptr = &observed, .vtable = &table };
    const epoch: Epoch = undefined;
    const invocation: Invocation = .{ .cleanup = .{ .boundary = &epoch } };
    cb.call_context = &invocation;
    try std.testing.expect((try cb.audioExecution(0, &.{}, &observed, Fixture.body)) != null);
    try std.testing.expect(observed.boundary == &epoch);
    cb.call_context = null;
    try std.testing.expect((try cb.audioExecution(0, &.{}, &observed, Fixture.body)) != null);
    try std.testing.expect(observed.boundary == null and !observed.outside_execution);
}

test "explicit invocation header free forwards caller cleanup and raw fallback never recurses" {
    const sink_mod = @import("../execution/retirement_sink.zig");
    const Cleanup = @import("../execution/cleanup_context.zig").Context;
    const Fixture = struct {
        var raw_calls: usize = 0;
        const Probe = struct { typed: usize = 0, record: ?*anyopaque = null, nonce: u64 = 0 };
        fn raw(_: *anyopaque, _: CT) void {
            raw_calls += 1;
        }
        fn accepts(table: *const ComputeBackend.VTable) bool {
            return table == &canonical;
        }
        fn typed(ptr: *anyopaque, _: CT, current: Cleanup) void {
            const probe: *Probe = @ptrCast(@alignCast(ptr));
            probe.typed += 1;
            const epoch = current.boundary orelse unreachable;
            probe.record = epoch.record;
            probe.nonce = epoch.nonce;
        }
        const services = ColdCleanupServices{ .accepts = accepts, .free = typed };
        const canonical: ComputeBackend.VTable = init();
        fn init() ComputeBackend.VTable {
            var table: ComputeBackend.VTable = undefined;
            table.freeTensor = raw;
            table.cold_cleanup_services = &services;
            return table;
        }
    };
    Fixture.raw_calls = 0;
    var old_sink = try sink_mod.Ref.create();
    defer old_sink.release();
    var old_guard = try old_sink.enter();
    defer old_guard.finish();
    var old_epoch = try old_guard.retainEpoch();
    defer old_epoch.release();
    var current_sink = try sink_mod.Ref.create();
    defer current_sink.release();
    var current_guard = try current_sink.enter();
    defer current_guard.finish();
    var current_epoch = try current_guard.retainEpoch();
    defer current_epoch.release();
    const context = @import("../execution/invocation_context.zig").Context{ .cleanup = .{ .boundary = &old_epoch } };
    var probe = Fixture.Probe{};
    var cb = ComputeBackend{ .ptr = &probe, .vtable = &Fixture.canonical, .call_context = &context };
    const tensor: CT = @ptrFromInt(16);
    cb.free(tensor);
    try std.testing.expectEqual(@as(usize, 1), probe.typed);
    try std.testing.expect(probe.record == @as(?*anyopaque, @ptrCast(old_epoch.record)) and probe.nonce == old_epoch.nonce);
    cb.freeWithCleanup(tensor, .{ .boundary = &current_epoch });
    try std.testing.expectEqual(@as(usize, 2), probe.typed);
    try std.testing.expect(probe.record == @as(?*anyopaque, @ptrCast(current_epoch.record)) and probe.nonce == current_epoch.nonce);
    cb.call_context = null;
    cb.free(tensor); // original raw-null-header API remains raw
    try std.testing.expectEqual(@as(usize, 1), Fixture.raw_calls);
    var copied = Fixture.canonical;
    cb.vtable = &copied;
    cb.call_context = &context;
    cb.ptr = @ptrFromInt(16); // rejected table never enters typed opaque callback
    cb.free(tensor);
    try std.testing.expectEqual(@as(usize, 2), Fixture.raw_calls);
    copied.cold_cleanup_services = null;
    cb.free(tensor); // header + no handler takes raw exactly once
    try std.testing.expectEqual(@as(usize, 3), Fixture.raw_calls);
    const durable = cb.withoutSynchronousBorrows();
    try std.testing.expect(durable.call_context == null and durable.ptr == cb.ptr and durable.vtable == cb.vtable);
    try std.testing.expectEqual(@as(usize, 2), probe.typed);
}

test "durable backend header strips all synchronous borrows without invoking hooks or changing endpoint" {
    const Probe = struct {
        var calls: usize = 0;
        fn check(_: ?*anyopaque) !void {
            calls += 1;
        }
        fn pause(_: *anyopaque) !void {
            calls += 1;
        }
        fn cleanup(_: *anyopaque) void {
            calls += 1;
        }
        fn bind(_: *anyopaque, _: ?*runtime.tier.memory.RunBudget) void {
            calls += 1;
        }
        fn rows(_: *anyopaque, _: usize) void {
            calls += 1;
        }
        fn enter(_: *anyopaque, _: u64) !void {
            calls += 1;
        }
        fn leave(_: *anyopaque, _: u64) void {
            calls += 1;
        }
    };
    Probe.calls = 0;
    var endpoint: u8 = 0;
    const table: ComputeBackend.VTable = undefined;
    var budget = runtime.tier.memory.RunBudget.init(.{});
    const context = @import("../execution/invocation_context.zig").Context{ .cleanup = .{} };
    const stage = EmbeddingStageControl{ .ptr = &endpoint, .pause_fn = Probe.pause, .resume_fn = Probe.pause, .cleanup_fn = Probe.cleanup };
    var mapping: ComputeBackend.AuxiliaryWeights.Store = undefined;
    const local = ComputeBackend{ .mapped_auxiliary_weights = &mapping, .ptr = &endpoint, .vtable = &table, .execution_control = .{ .check_fn = Probe.check }, .call_context = &context, .embedding_stage = &stage, .execution_budget = &budget, .execution_budget_bind = Probe.bind, .execution_owner = 17, .execution_batch_rows = Probe.rows, .execution_batch_drain = Probe.pause, .execution_enter = Probe.enter, .execution_cleanup = Probe.leave, .execution_release = Probe.leave };
    const copy = local.withoutSynchronousBorrows();
    try std.testing.expect(copy.ptr == local.ptr and copy.vtable == local.vtable);
    try std.testing.expect(copy.mapped_auxiliary_weights == null and local.mapped_auxiliary_weights == &mapping);
    try std.testing.expect(copy.execution_control == null and copy.call_context == null and copy.embedding_stage == null);
    try std.testing.expect(copy.execution_budget == null and copy.execution_budget_bind == null and copy.execution_owner == 0);
    try std.testing.expect(copy.execution_batch_rows == null and copy.execution_batch_drain == null and copy.execution_enter == null and copy.execution_cleanup == null and copy.execution_release == null);
    try std.testing.expect(local.call_context == &context and local.execution_budget == &budget and local.execution_owner == 17);
    try copy.checkExecutionControl();
    copy.bindExecutionBudget();
    copy.clearExecutionBudget();
    try std.testing.expectEqual(@as(usize, 0), Probe.calls);
}

test "durable backend header strips native panel preparation loan without callback" {
    const Probe = struct {
        var calls: usize = 0;
        fn prepare(_: *anyopaque, _: *const ComputeBackend, _: NativeWeightCachePreparation) !EmbeddingCacheScope {
            calls += 1;
            return .{};
        }
    };
    var marker: u8 = 0;
    const loan = NativeWeightCacheControl{ .ptr = &marker, .prepare = Probe.prepare };
    const source = ComputeBackend{ .ptr = &marker, .vtable = undefined, .native_weight_cache = &loan };
    const durable = source.withoutSynchronousBorrows();
    try std.testing.expect(durable.native_weight_cache == null and durable.embedding_stage == null);
    try std.testing.expect(durable.ptr == source.ptr);
    try std.testing.expectEqual(@as(usize, 0), Probe.calls);
}

// Scope/dispatch ownership test only. The live byte addresses are opaque mock
// handles; no SDK/Native tensor or quota claim is made by this wrapper fixture.
const ModelConstantScopeProbe163 = struct {
    expected: ?CT = null,
    result: u8 = 0,
    events: [8]u8 = @splat(0),
    count: usize = 0,
    active: bool = false,
    require_scope: bool = true,
    prepare_error: bool = false,
    operation_error: bool = false,
    decline: bool = false,
    cancelled: bool = false,
    cancel_after_result: bool = false,
    held_result: bool = false,
    fn note(self: *@This(), event: u8) void {
        self.events[self.count] = event;
        self.count += 1;
    }
    fn prepare(raw: *anyopaque, _: *const ComputeBackend, request: NativeWeightCachePreparation) !EmbeddingCacheScope {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.note(1);
        try std.testing.expect(request == .constant);
        try std.testing.expectEqualStrings("audio_tower.prepared.scope163", request.constant.key);
        try std.testing.expect(request.constant.value == self.expected);
        if (self.prepare_error) return error.OutOfMemory;
        try std.testing.expect(!self.active);
        self.active = true;
        return .{ .ptr = self, .close_fn = close };
    }
    fn close(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        std.debug.assert(self.active);
        self.active = false;
        self.note(4);
    }
    fn operation(raw: *anyopaque, key: []const u8, value: ?CT) !?CT {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try std.testing.expect(!self.require_scope or self.active);
        try std.testing.expectEqualStrings("audio_tower.prepared.scope163", key);
        try std.testing.expect(value == self.expected);
        self.note(2);
        if (self.operation_error) return error.InvalidTensorShape;
        if (self.decline) return null;
        self.held_result = true;
        self.cancelled = self.cancel_after_result;
        return @ptrCast(&self.result);
    }
    fn free(raw: *anyopaque, value: CT) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        std.debug.assert(value == @as(CT, @ptrCast(&self.result)) and self.held_result);
        self.held_result = false;
        self.note(3);
    }
    fn check(raw: ?*anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        if (self.cancelled) return error.Cancelled;
    }
};

test "Native modelConstant exact value lookup scope preserves failure cancellation and result ownership order" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const P = ModelConstantScopeProbe163;
    // Fully initialized table, not an undefined partial backend mock. Only
    // these two replaced mock leaves are reachable in the wrapper under test.
    var table = @import("native_compute.zig").vtable_impl;
    table.modelConstant = P.operation;
    table.freeTensor = P.free;
    table.cold_cleanup_services = null;
    var source: u8 = 9;
    for (0..6) |mode| {
        var probe = P{ .expected = if (mode == 4) null else @as(CT, @ptrCast(&source)), .cancel_after_result = mode == 1, .prepare_error = mode == 2, .operation_error = mode == 3, .decline = mode == 4, .cancelled = mode == 5 };
        const loan = NativeWeightCacheControl{ .ptr = &probe, .prepare = P.prepare };
        const cb = ComputeBackend{ .ptr = &probe, .vtable = &table, .native_weight_cache = &loan, .execution_control = .{ .ptr = &probe, .check_fn = P.check } };
        const attempted = cb.modelConstant("audio_tower.prepared.scope163", probe.expected);
        switch (mode) {
            0 => {
                const result = (try attempted) orelse return error.ExpectedMockResult;
                try std.testing.expect(probe.held_result and !probe.active);
                cb.free(result);
                try std.testing.expectEqualSlices(u8, &.{ 1, 2, 4, 3 }, probe.events[0..probe.count]);
            },
            1 => {
                try std.testing.expectError(error.Cancelled, attempted);
                try std.testing.expectEqualSlices(u8, &.{ 1, 2, 3, 4 }, probe.events[0..probe.count]);
            },
            2 => {
                try std.testing.expectError(error.OutOfMemory, attempted);
                try std.testing.expectEqualSlices(u8, &.{1}, probe.events[0..probe.count]);
            },
            3 => {
                try std.testing.expectError(error.InvalidTensorShape, attempted);
                try std.testing.expectEqualSlices(u8, &.{ 1, 2, 4 }, probe.events[0..probe.count]);
            },
            4 => {
                try std.testing.expect((try attempted) == null);
                try std.testing.expectEqualSlices(u8, &.{ 1, 2, 4 }, probe.events[0..probe.count]);
            },
            5 => {
                try std.testing.expectError(error.Cancelled, attempted);
                try std.testing.expectEqual(@as(usize, 0), probe.count);
            },
            else => unreachable,
        }
        try std.testing.expect(!probe.active and !probe.held_result);
        try std.testing.expectEqual(@as(u8, 9), source);
    }
}

test "modelConstant unadvertised raw callback retains original no preparation compatibility" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const P = ModelConstantScopeProbe163;
    var table = @import("native_compute.zig").vtable_impl;
    table.modelConstant = P.operation;
    table.freeTensor = P.free;
    table.cold_cleanup_services = null;
    var probe = P{ .expected = null, .require_scope = false, .decline = true };
    const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
    try std.testing.expect((try cb.modelConstant("audio_tower.prepared.scope163", null)) == null);
    try std.testing.expectEqualSlices(u8, &.{2}, probe.events[0..probe.count]);
    try std.testing.expect(!probe.active);
}

fn admittedRowsSnapshotPreflightCase(a: std.mem.Allocator) !void {
    const Native = @import("native_compute.zig");
    const Sink = @import("../execution/retirement_sink.zig");
    const Storage = @import("../execution/storage_admission.zig");
    const Domain = @import("../runtime/tier/admission_domain.zig").Domain;
    var store = Native.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    var compute = Native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &Native.vtable_impl };
    const input = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
    defer cb.free(input);
    const domain = try Domain.create();
    defer domain.release();
    var first = try Sink.Ref.create();
    defer first.release();
    var guard = try first.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    var second = try Sink.Ref.create();
    defer second.release();
    var other_guard = try second.enter();
    defer other_guard.finish();
    var other = try other_guard.retainEpoch();
    defer other.release();
    const Probe = struct {
        expected: *const Sink.Epoch,
        fn construction(raw: *anyopaque) ?*const Sink.Epoch {
            const probe: *@This() = @ptrCast(@alignCast(raw));
            return probe.expected;
        }
        fn reserve(_: *anyopaque, _: std.mem.Allocator, _: BackendKind, _: @import("../execution/storage_accounting.zig").Class, _: usize) !Storage.Reservation {
            return error.UnexpectedReservationCallback;
        }
        fn backing(_: *anyopaque, _: std.mem.Allocator, _: BackendKind, _: @import("../execution/storage_accounting.zig").Class, _: usize) !Storage.BackingReservation {
            return error.UnexpectedBackingCallback;
        }
    };
    var probe = Probe{ .expected = &epoch };
    const capability = Storage.Capability{ .identity = .{ .controller = &domain.controller, .backend_class = .cpu }, .context = &probe, .services = &.{ .reserve = Probe.reserve, .takeBacking = Probe.backing, .constructionEpoch = Probe.construction } };
    var copied_table = cb.vtable.*;
    std.mem.doNotOptimizeAway(&copied_table);
    try std.testing.expect(&copied_table != cb.vtable);
    const copied = ComputeBackend{ .ptr = @ptrFromInt(16), .vtable = &copied_table };
    try std.testing.expectError(error.UnsupportedPhysicalStoragePolicy, copied.snapshotRows2DWithAdmission(a, input, 0, 2, 2, capability, .{ .boundary = &epoch }));
    copied_table.kernels = null;
    try std.testing.expectError(error.UnsupportedPhysicalStoragePolicy, copied.snapshotRows2DWithAdmission(a, input, 0, 2, 2, capability, .{ .boundary = &epoch }));
    try std.testing.expectError(error.MissingCurrentCleanupEpoch, cb.snapshotRows2DWithAdmission(a, input, 0, 2, 2, capability, .{}));
    try std.testing.expectError(error.BackendOperationCleanupChanged, cb.snapshotRows2DWithAdmission(a, input, 0, 2, 2, capability, .{ .boundary = &other }));
    guard.finish();
    try std.testing.expectError(error.RetirementEpochSealed, cb.snapshotRows2DWithAdmission(a, input, 0, 2, 2, capability, .{ .boundary = &epoch }));
    const actual = try cb.toFloat32(input, a);
    defer a.free(actual);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, actual);
    try std.testing.expectEqualDeep(@import("../runtime/tier/memory.zig").AdmissionAmounts{}, domain.controller.snapshot());
}

test "admitted row snapshot refuses missing foreign and sealed boundaries before backing or source mutation" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    try admittedRowsSnapshotPreflightCase(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, admittedRowsSnapshotPreflightCase, .{});
}

test "source scalar publication refuses copied canonical table before opaque callback" {
    const Fixture = struct {
        var calls: usize = 0;
        fn round(_: *anyopaque, _: CT) anyerror!?CT {
            calls += 1;
            return null;
        }
        fn source(_: *anyopaque, _: *const Bf16SourceOperation) anyerror!?CT {
            calls += 1;
            return null;
        }
        fn storage(_: *anyopaque, _: SourceScalarProgram) SourceScalarStorage {
            calls += 1;
            return .bf16;
        }
        fn audio(_: *anyopaque, _: bool) anyerror!bool {
            calls += 1;
            return true;
        }
    };
    Fixture.calls = 0;
    var table = @import("native_compute.zig").vtable_impl;
    table.roundBf16F32 = Fixture.round;
    table.bf16SourceOperation = Fixture.source;
    table.sourceScalarStorage = Fixture.storage;
    table.regions.audio_execution.storage = Fixture.audio;
    const cb = ComputeBackend{ .ptr = @ptrFromInt(16), .vtable = &table };
    const tensor: CT = @ptrFromInt(16);
    try std.testing.expectEqual(@as(?CT, null), try cb.tryRoundBf16F32(tensor));
    const request = Bf16SourceOperation{ .rms_norm = .{
        .input = tensor,
        .weight = null,
        .rows = 1,
        .width = 256,
        .epsilon = 1e-6,
    } };
    try std.testing.expectEqual(@as(?CT, null), try cb.tryBf16SourceOperation(&request));
    try std.testing.expectError(error.UnsupportedSourceArithmeticReceiver, cb.sourceScalarStorage(.linear));
    try std.testing.expectError(error.UnsupportedSourceArithmeticReceiver, cb.sourceScalarStorage(.audio));
    try std.testing.expectError(error.UnsupportedAudioStorageReceiver, cb.audioStorage(true));
    try std.testing.expectEqual(@as(usize, 0), Fixture.calls);
    // A genuinely custom callback without inherited canonical authority remains
    // a supported optional registration; its deliberate decline stays null.
    table.operation_services = null;
    try std.testing.expectEqual(@as(?CT, null), try cb.tryRoundBf16F32(tensor));
    try std.testing.expectEqual(@as(?CT, null), try cb.tryBf16SourceOperation(&request));
    try std.testing.expect(try cb.audioStorage(true));
    try std.testing.expectEqual(@as(usize, 3), Fixture.calls);
}

test "audio storage scope surfaces provider retirement and reopen declines" {
    const Fixture = struct {
        allow_begin: bool = true,
        allow_end: bool = false,
        fn audio(raw: *anyopaque, begin: bool) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return if (begin) self.allow_begin else self.allow_end;
        }
    };
    var fixture = Fixture{};
    var table = @import("native_compute.zig").vtable_impl;
    table.operation_services = null;
    table.regions.audio_execution.storage = Fixture.audio;
    const cb = ComputeBackend{ .ptr = &fixture, .vtable = &table };
    var scope = try AudioStorageScope.begin(&cb);
    defer scope.close();
    try std.testing.expectError(error.AudioStorageScopeUnavailable, scope.finish());
    try std.testing.expect(scope.active);
    fixture.allow_end = true;
    const parked = try scope.park();
    try std.testing.expect(parked);
    fixture.allow_begin = false;
    try std.testing.expectError(error.AudioStorageScopeUnavailable, scope.resumeAfterPark(parked));
    try std.testing.expect(!scope.active);
}
