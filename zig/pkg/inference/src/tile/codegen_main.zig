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

//! `zig build tile-kernel-codegen [-- --write]`: check (default) or rewrite
//! the checked-in sources rendered from tile kernels. Paths are relative to
//! the inference package root.
//!
//! `-- --emit-cuda-attention <kind> <path>` writes one rendered CUDA attention
//! artifact (an `AttentionKernelKind` tag) for candidate cubin builds.
//!
//! `-- --emit-opencl <path>` writes the OpenCL test dialect of the Whisper
//! model kernels (not checked in) for scripts/tile/run_whisper_opencl.py.

const std = @import("std");
const gpu = @import("antfly_tile").gpu;
const whisper = @import("whisper_logits.zig");
const gpu_model = @import("antfly_tile").gpu_model;
const wgsl = @import("antfly_tile").wgsl;
const web_attention = @import("attention_web.zig");
const fexpr = @import("antfly_tile").fexpr;
const whisper_model = @import("whisper_model.zig");

pub const File = struct { path: []const u8, data: []const u8 };

pub const files = [_]File{
    .{ .path = "../../lib/tile/src/templates/metal_projection_native.metal", .data = @import("antfly_tile").quant_metal_small_batch.projection_native },
    .{ .path = "../../lib/tile/src/templates/cuda_q4_q8_projection.cuh", .data = @import("antfly_tile").q4_0_projection_rows.ffn_schedules },
    .{ .path = "src/ops/cuda/prototypes/memorilla_tiled_prefill.cu", .data = gpu.license_header ++ @import("families/dense_gqa_d128.zig").source ++ @import("families/lora_up_add_f32.zig").source },
    .{ .path = "src/ops/cuda/prototypes/relative_score_softmax_f32.cu", .data = gpu.license_header ++ @import("families/native/relative_score_softmax.zig").cuda_source },
    .{ .path = "src/ops/cuda/prototypes/convolution_fused_f32.cu", .data = gpu.license_header ++ "// Generated from zig/lib/tile/src/native_convolution.zig (StencilReluDepthwise, GatedDepthwiseSilu).\n" ++ @import("antfly_tile").native_convolution.StencilReluDepthwise.cuda_source ++ "\n" ++ @import("antfly_tile").native_convolution.GatedDepthwiseSilu.cuda_source },
    .{ .path = "src/backends/generated_kernel_contracts.h", .data = gpu.license_header ++ @import("antfly_tile").native_layout.transpose_contract_header ++ @import("antfly_tile").native_attention.RelativeRow64.header ++ @import("antfly_tile").native_attention.PackedVisionQkv.header ++ @import("antfly_tile").native_audio.Fft512.header ++ @import("antfly_tile").native_convolution.Stencil3x3Stride2Tile16.header ++ @import("antfly_tile").native_statistics.Bf16ScoreSoftmax.header ++ @import("antfly_tile").native_layout.frame_copy_contract_header ++ @import("antfly_tile").quant_matmul.grouping_contract_header ++ @import("antfly_tile").norm.RowRmsSchedule.contract_header ++ @import("antfly_tile").row_gemv.batch_contract_header },
    .{ .path = "../../lib/vectorindex/src/kmeans_distance.msl.h", .data = gpu.sourceMacro("ANTFLY_TILE_DISTANCE_MSL", @import("antfly_tile").scoring.metal_distance) },
    .{ .path = "src/ops/metal/generated/tile_whisper_logits_partials.metal", .data = gpu.renderMetal(whisper.kernel) },
    .{ .path = "src/ops/metal/generated/tile_whisper_logits_partials.msl.h", .data = gpu.renderMetalHeader(whisper.kernel, "antfly_tile_whisper_logits_partials_msl") },
    .{ .path = "src/ops/cuda/prototypes/gated_residual_streams_f32.cu", .data = gpu.license_header ++ @import("families/gated_residual_streams_f32.zig").source },
    .{ .path = "src/ops/cuda/prototypes/transducer_step.cu", .data = gpu.license_header ++ "// Generated from zig/lib/tile/src/transducer_step.zig.\n#include <math.h>\n" ++ @import("antfly_tile").transducer_step.render(.cuda) },
    .{ .path = "src/ops/cuda/prototypes/head_norm_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").head_norm.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/attention_inputs_partial_mrope_f32.cu", .data = gpu.license_header ++ @import("antfly_tile").attention_inputs_partial_mrope.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/encoder_block_phases_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").encoder_block_bf16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/vision_projection_programs.cu", .data = gpu.license_header ++ @import("antfly_tile").vision_projection_bf16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/paged_attention_bf16_programs.cu", .data = gpu.license_header ++ @import("antfly_tile").paged_attention_bf16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/bf16_weight_rows_mma.cu", .data = gpu.license_header ++ @import("antfly_tile").bf16_weight_rows_mma.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/gated_delta_recurrent.cu", .data = gpu.license_header ++ @import("antfly_tile").gated_delta_recurrence.cuda_source },
    .{ .path = "src/ops/cuda/kernels/block_scaled_weight_decode_bf16.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled_weight_decode.cuda_header },
    .{ .path = "src/ops/cuda/prototypes/block_scaled_weight_decode_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").block_scaled_weight_decode.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/causal_relative_gqa_training.cu", .data = gpu.license_header ++ @import("antfly_tile").causal_relative_gqa_training.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/dense_bf16_matvec.cu", .data = gpu.license_header ++ @import("antfly_tile").dense_bf16_matvec.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/routed_block_scaled_matvec.cu", .data = gpu.license_header ++ @import("antfly_tile").routed_block_scaled_matvec.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/routed_block_scaled_projection.cu", .data = gpu.license_header ++ @import("antfly_tile").routed_block_scaled_projection.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/vision_f16_programs.cu", .data = gpu.license_header ++ @import("antfly_tile").encoder_decoder_f16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/patch_transformer_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").patch_transformer_bf16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/merged_lora_q8.cu", .data = gpu.license_header ++ @import("antfly_tile").merged_lora_q8.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/adamw_f32.cu", .data = gpu.license_header ++ @import("antfly_tile").adamw_f32.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/q6_k_q8_1_pair_head.cu", .data = gpu.license_header ++ @import("antfly_tile").q6_k_q8_1_pair_head.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/segment_attention.cu", .data = gpu.license_header ++ @import("antfly_tile").segment_attention.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/grouped_delta_chunk.cu", .data = gpu.license_header ++ @import("antfly_tile").grouped_delta_chunk.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/silu_product_f16.cu", .data = gpu.license_header ++ @import("antfly_tile").silu_product_f16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/precision_boundary_f32.cu", .data = gpu.license_header ++ @import("antfly_tile").precision_boundary_f32.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/block_decoder_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").block_decoder_bf16.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/bf16_rows_projection.cu", .data = gpu.license_header ++ @import("antfly_tile").bf16_rows_projection.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/causal_depthwise4_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").causal_conv.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/paged_relative_attention_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").decode_attention.online.cuda_source },
    .{ .path = "src/ops/cuda/kernels/causal_relative_gqa.cuh", .data = gpu.license_header ++ @import("antfly_tile").decode_attention.online.cuda_header },
    .{ .path = "src/ops/cuda/kernels/block_scaled_formats.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_formats_header },
    .{ .path = "src/ops/cuda/kernels/quantize_bf16_nvfp4.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_nvfp4_header },
    .{ .path = "src/ops/cuda/kernels/quantize_bf16_mxfp8.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_mxfp8_header },
    .{ .path = "src/ops/cuda/kernels/routed_swiglu.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_swiglu_header },
    .{ .path = "src/ops/cuda/kernels/routed_block_scaled_dot.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_routed_dot_header },
    .{ .path = "src/ops/cuda/kernels/routed_block_scaled_route.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_route_header },
    .{ .path = "src/ops/cuda/kernels/routed_block_scaled_quantize.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_quantize_entries_header },
    .{ .path = "src/ops/cuda/kernels/routed_block_scaled_combine.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_combine_header },
    .{ .path = "src/ops/cuda/kernels/routed_block_scaled_activate.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_routed_activate_header },
    .{ .path = "src/ops/cuda/kernels/routed_q8_0_projection.cuh", .data = gpu.license_header ++ @import("antfly_tile").block_scaled.cuda_routed_q8_header },
    .{ .path = "src/ops/cuda/prototypes/residual_block_mix_bf16.cu", .data = gpu.license_header ++ @import("antfly_tile").residual.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/softcapped_cross_entropy_f32.cu", .data = gpu.license_header ++ @import("antfly_tile").cross_entropy.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/paged_causal_prefill_f16_m128n64.cu", .data = gpu.license_header ++ @import("antfly_tile").prefill_attention.renderCudaPagedCausalSource(&.{ .{ .name = @import("cuda_standalone.zig").paged_causal_tiles_entries.d128, .head_dim = 128, .varlen = @import("cuda_standalone.zig").paged_causal_tiles_entries.d128_varlen, .varlen_f16q_bf16o = @import("cuda_standalone.zig").paged_causal_tiles_entries.d128_varlen_f16q_bf16o }, .{ .name = @import("cuda_standalone.zig").paged_causal_tiles_entries.d256, .head_dim = 256, .varlen = @import("cuda_standalone.zig").paged_causal_tiles_entries.d256_varlen, .varlen_f16q_bf16o = @import("cuda_standalone.zig").paged_causal_tiles_entries.d256_varlen_f16q_bf16o } }) },
    .{ .path = "src/ops/cuda/prototypes/quant_plane_f16.cu", .data = gpu.license_header ++ @import("families/native/cuda_projection_quant_matmul.zig").plane_source },
    .{ .path = "src/ops/cuda/prototypes/grouped_bf16_matmul.cu", .data = gpu.license_header ++ @import("families/native/cuda_projection_quant_matmul.zig").grouped_bf16_source },
    .{ .path = "src/ops/cuda/prototypes/bf16_logit_heads.cu", .data = gpu.license_header ++ @import("antfly_tile").logit_softcap.renderCuda(@import("cuda_standalone.zig").bf16_logit_heads_entries.softcap) },
    .{ .path = "src/ops/cuda/prototypes/dense_bf16_projection_k16.cu", .data = gpu.license_header ++ @import("antfly_tile").dense_bf16_projection.cuda_k16_source },
    .{ .path = "src/ops/cuda/prototypes/dense_q4_0_i8_projection.cu", .data = gpu.license_header ++ @import("antfly_tile").dense_q4_0_i8_projection.cuda_source },
    .{ .path = "src/ops/cuda/prototypes/pooled_key_selection.cu", .data = gpu.license_header ++ @import("families/pooled_key_selection.zig").source },
    .{ .path = "src/ops/cuda/generated/tile_whisper_logits.cu", .data = gpu.renderCuda(whisper.kernel) },
    .{ .path = "src/ops/metal/generated/tile_whisper_model.metal", .data = gpu_model.renderModule(whisper_model.kernels, .metal, "src/tile/whisper_model.zig") },
    .{ .path = "src/ops/cuda/generated/tile_whisper_model.cu", .data = gpu_model.renderModule(whisper_model.kernels, .cuda, "src/tile/whisper_model.zig") },
    .{ .path = "web/shaders/generated/tile_gemm_f32.wgsl", .data = wgsl.renderGemm(.{ .name = "tile_gemm_f32" }) },
    .{ .path = "web/shaders/generated/tile_gemm_f32_rows4.wgsl", .data = wgsl.renderGemm(.{ .name = "tile_gemm_f32_rows4", .tile_m = 4, .tile_n = 256, .tile_k = 8, .reg_m = 4, .reg_n = 1 }) },
    .{ .path = "web/shaders/generated/tile_layer_norm.wgsl", .data = wgsl.renderLayerNorm(.{ .name = "tile_layer_norm", .threads = 256 }) },
    .{ .path = "web/shaders/generated/tile_rms_norm.wgsl", .data = wgsl.renderRmsNorm(.{ .name = "tile_rms_norm", .threads = 256 }) },
    .{ .path = "web/shaders/generated/tile_im2col.wgsl", .data = wgsl.renderIm2col("tile_im2col", 256) },
    .{ .path = "web/shaders/generated/tile_relu.wgsl", .data = wgsl.renderElementwise(.{ .name = "tile_relu", .expr = fexpr.FExpr.maxWith(.acc, .{ .lit = 0 }) }) },
    .{ .path = "web/shaders/generated/tile_silu.wgsl", .data = wgsl.renderElementwise(.{ .name = "tile_silu", .expr = fexpr.FExpr.siluOf(.acc) }) },
    .{ .path = "web/shaders/generated/tile_sigmoid.wgsl", .data = wgsl.renderElementwise(.{ .name = "tile_sigmoid", .expr = wgsl.sigmoidOf(.acc) }) },
    .{ .path = "web/shaders/generated/tile_gelu.wgsl", .data = wgsl.renderElementwise(.{ .name = "tile_gelu", .expr = fexpr.FExpr.geluOf(.acc) }) },
    .{ .path = "web/shaders/generated/tile_scale.wgsl", .data = wgsl.renderElementwise(.{ .name = "tile_scale", .expr = fexpr.FExpr.times(.acc, fexpr.operand("scale")) }) },
    .{ .path = "web/shaders/generated/tile_glu_rows.wgsl", .data = wgsl.renderGatedRows("tile_glu_rows", fexpr.FExpr.times(.acc, wgsl.sigmoidOf(.gate))) },
    .{ .path = "web/shaders/generated/tile_copy.wgsl", .data = wgsl.renderCopy("tile_copy") },
    .{ .path = "web/shaders/generated/tile_add_layer_norm.wgsl", .data = wgsl.renderAddLayerNorm(.{ .name = "tile_add_layer_norm", .threads = 256 }) },
    .{ .path = "web/shaders/generated/tile_gated_depthwise_silu.wgsl", .data = wgsl.renderGatedDepthwiseSilu("tile_gated_depthwise_silu") },
    .{ .path = "web/shaders/generated/tile_conv2d.wgsl", .data = wgsl.renderConv2d("tile_conv2d") },
    .{ .path = "web/shaders/generated/tile_softmax.wgsl", .data = wgsl.renderRowReduce("tile_softmax", .softmax) },
    .{ .path = "web/shaders/generated/tile_log_softmax.wgsl", .data = wgsl.renderRowReduce("tile_log_softmax", .log_softmax) },
    .{ .path = "web/shaders/generated/tile_row_sum.wgsl", .data = wgsl.renderRowReduce("tile_row_sum", .sum) },
    .{ .path = "web/shaders/generated/tile_row_max.wgsl", .data = wgsl.renderRowReduce("tile_row_max", .max) },
    .{ .path = "web/shaders/generated/tile_row_mean.wgsl", .data = wgsl.renderRowReduce("tile_row_mean", .mean) },
    .{ .path = "web/shaders/generated/tile_rope.wgsl", .data = wgsl.renderRope("tile_rope") },
    .{ .path = "web/shaders/generated/tile_embed.wgsl", .data = wgsl.renderEmbed("tile_embed") },
    .{ .path = "web/shaders/generated/tile_argmax.wgsl", .data = wgsl.renderArgmax("tile_argmax") },
    .{ .path = "web/shaders/generated/tile_flash_attention.wgsl", .data = web_attention.source(web_attention.flash) },
    .{ .path = "web/shaders/generated/tile_flash_attention_decode.wgsl", .data = web_attention.source(web_attention.flash_decode) },
    .{ .path = "web/shaders/generated/tile_decode_attention.wgsl", .data = @import("antfly_tile").decode_attention.renderSource(.{ .name = "tile_decode_attention", .key = .f32, .value = .f32 }, .wgsl) },
    .{ .path = "web/shaders/generated/tile_relative_attention_64.wgsl", .data = web_attention.source(web_attention.relative_64) },
    .{ .path = "web/shaders/generated/tile_relative_attention_128.wgsl", .data = web_attention.source(web_attention.relative_128) },
    .{ .path = "web/shaders/generated/tile_disentangled_attention.wgsl", .data = web_attention.source(web_attention.disentangled) },
    .{ .path = "web/shaders/generated/tile_cached_attention_polar4.wgsl", .data = web_attention.source(web_attention.cached_polar4) },
    .{ .path = "web/shaders/generated/tile_cached_attention_turbo3.wgsl", .data = web_attention.source(web_attention.cached_turbo3) },
};

/// Whole files rendered at run time (formerly quant-kernel-codegen outputs):
/// the WebGPU quant shaders and the scalar Metal parameter ABI header. The
/// caller owns the slice and each file's data.
pub fn renderedFiles(allocator: std.mem.Allocator) ![]File {
    const tile = @import("antfly_tile");
    const shaders = try tile.quant_wgsl.renderAll(allocator);
    const result = try allocator.alloc(File, shaders.len + 1);
    for (shaders, result[0..shaders.len]) |shader, *file| file.* = .{ .path = shader.path, .data = shader.data };
    result[shaders.len] = .{ .path = tile.metal_param_abi.header_path, .data = try tile.metal_param_abi.renderHeader(allocator) };
    return result;
}

const opencl_source = gpu_model.renderModule(whisper_model.kernels, .opencl, "src/tile/whisper_model.zig");

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const allocator = init.arena.allocator();
    // Generated regions inside hand-maintained files, by family.
    const regions = try @import("families.zig").allRegions(allocator);
    const args = try init.minimal.args.toSlice(allocator);
    var write = false;
    const cwd = std.Io.Dir.cwd();
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--write")) {
            write = true;
        } else if (std.mem.eql(u8, arg, "--dump-regions") and i + 1 < args.len) {
            i += 1;
            try cwd.createDirPath(io, args[i]);
            var manifest = std.ArrayListUnmanaged(u8).empty;
            for (regions, 0..) |region, index| {
                const file = try std.fmt.allocPrint(allocator, "{s}/{d}.source", .{ args[i], index });
                try cwd.writeFile(io, .{ .sub_path = file, .data = region.data });
                const entry = try std.fmt.allocPrint(allocator, "{d}\t{s}\t{s}", .{ index, region.path, region.begin });
                try manifest.appendSlice(allocator, entry);
            }
            const file = try std.fmt.allocPrint(allocator, "{s}/regions.tsv", .{args[i]});
            try cwd.writeFile(io, .{ .sub_path = file, .data = manifest.items });
            return;
        } else if (std.mem.eql(u8, arg, "--inventory") and i + 1 < args.len) {
            i += 1;
            // Whole files this generator writes, then its regions: the one
            // native ownership inventory check-kernel-ownership verifies.
            const inventory = @import("inventory.zig");
            const rendered = try renderedFiles(allocator);
            var extra = std.ArrayListUnmanaged(inventory.Entry).empty;
            for ([_][]const File{ &files, rendered }) |group| for (group) |file| {
                var digest: [32]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(file.data, &digest, .{});
                const hex = std.fmt.bytesToHex(digest, .lower);
                try extra.append(allocator, .{ .family_region = file.path, .output = file.path, .bytes = file.data.len, .sha256 = try allocator.dupe(u8, &hex), .owner = .generated_file });
            };
            const data = try inventory.render(allocator, regions, extra.items);
            try cwd.writeFile(io, .{ .sub_path = args[i], .data = data });
            return;
        } else if (std.mem.eql(u8, arg, "--emit-portable") and i + 1 < args.len) {
            i += 1;
            const Programs = @import("antfly_tile").conformance.Programs;
            const data = if (std.mem.endsWith(u8, args[i], ".metal"))
                comptime gpu_model.renderModule(Programs, .metal, "portable conformance")
            else if (std.mem.endsWith(u8, args[i], ".cu"))
                comptime gpu_model.renderModule(Programs, .cuda, "portable conformance")
            else if (std.mem.endsWith(u8, args[i], ".cl"))
                comptime gpu_model.renderModule(Programs, .opencl, "portable conformance")
            else
                return error.InvalidArguments;
            try cwd.writeFile(io, .{ .sub_path = args[i], .data = data });
            return;
        } else if (std.mem.eql(u8, arg, "--emit-cuda-attention") and i + 2 < args.len) {
            // One CUDA attention artifact rendered in memory, for tools that
            // compile a candidate cubin (no checked-in copy).
            const cuda = @import("antfly_tile").quant_cuda_renderer;
            const kind = std.meta.stringToEnum(cuda.AttentionKernelKind, args[i + 1]) orelse return error.InvalidArguments;
            const data = try cuda.renderAttentionKernel(allocator, cuda.attentionPlanFor(kind));
            try cwd.writeFile(io, .{ .sub_path = args[i + 2], .data = data });
            return;
        } else if (std.mem.eql(u8, arg, "--emit-opencl") and i + 1 < args.len) {
            i += 1;
            try cwd.writeFile(io, .{ .sub_path = args[i], .data = opencl_source });
            std.debug.print("wrote {s}\n", .{args[i]});
            return;
        } else if (!std.mem.eql(u8, arg, "--check")) {
            std.debug.print("usage: tile-kernel-codegen [--check|--write|--inventory <path>|--dump-regions <dir>|--emit-cuda-attention <kind> <path>|--emit-opencl <path>|--emit-portable <path.metal|cu|cl>]\n", .{});
            return error.InvalidArguments;
        }
    }
    var stale: usize = 0;
    for ([_][]const u8{ @import("region.zig").metal_kernels_m, @import("region.zig").cuda_bundle }) |path| {
        const contents = try cwd.readFileAlloc(io, path, allocator, .limited(16 * 1024 * 1024));
        try @import("native_sources.zig").audit(contents);
    }

    // Keep enabled-backend cache inputs complete without configure-time I/O.
    var directory = try cwd.openDir(io, "src/tile", .{ .iterate = true });
    defer directory.close(io);
    var walker = try directory.walk(allocator);
    defer walker.deinit();
    var inputs = std.ArrayListUnmanaged([]const u8).empty;
    while (try walker.next(io)) |entry| {
        if (entry.kind != .file or !(std.mem.endsWith(u8, entry.path, ".zig") or std.mem.endsWith(u8, entry.path, ".cu") or std.mem.endsWith(u8, entry.path, ".metal") or std.mem.endsWith(u8, entry.path, ".m")) or
            std.mem.eql(u8, entry.path, "source_inputs.zig")) continue;
        if (std.mem.startsWith(u8, entry.path, "families/native/") and !@import("region.zig").operationFamilyName(std.fs.path.stem(entry.basename))) {
            std.debug.print("native source owner must use an operation/layout name: {s}\n", .{entry.path});
            return error.ModelSpecificNativeOwner;
        }
        try inputs.append(allocator, try std.fmt.allocPrint(allocator, "src/tile/{s}", .{entry.path}));
    }
    var shared_directory = try cwd.openDir(io, "../../lib/tile/src", .{ .iterate = true });
    defer shared_directory.close(io);
    var shared_walker = try shared_directory.walk(allocator);
    defer shared_walker.deinit();
    while (try shared_walker.next(io)) |entry| {
        if (entry.kind == .file and std.mem.endsWith(u8, entry.path, ".zig")) {
            if (!@import("region.zig").operationFamilyName(std.fs.path.stem(entry.basename))) {
                std.debug.print("shared Tile source owner must use an operation/layout name: {s}\n", .{entry.path});
                return error.ModelSpecificNativeOwner;
            }
            try inputs.append(allocator, try std.fmt.allocPrint(allocator, "../../lib/tile/src/{s}", .{entry.path}));
        }
    }
    std.mem.sort([]const u8, inputs.items, {}, struct {
        fn lessThan(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lessThan);
    var manifest = std.ArrayListUnmanaged(u8).empty;
    try manifest.appendSlice(allocator, @import("source_boundary.zig").apache_header ++
        "//! Generated by tile-kernel-codegen. Build configuration does not scan directories.\n" ++
        "pub const paths = [_][]const u8{\n");
    for (inputs.items) |path| {
        try manifest.appendSlice(allocator, try std.fmt.allocPrint(allocator, "    \"{s}\",\n", .{path}));
    }
    try manifest.appendSlice(allocator, "};\n");
    const manifest_path = "src/tile/source_inputs.zig";
    if (write) {
        try cwd.writeFile(io, .{ .sub_path = manifest_path, .data = manifest.items });
    } else {
        const actual = cwd.readFileAlloc(io, manifest_path, allocator, .limited(1024 * 1024)) catch "";
        if (!std.mem.eql(u8, actual, manifest.items)) {
            std.debug.print("{s}: stale\n", .{manifest_path});
            stale += 1;
        }
    }
    const standalone_path = "src/ops/cuda/generated/standalone_programs.json";
    const standalone_data = try std.json.Stringify.valueAlloc(allocator, @import("cuda_standalone.zig").profiles, .{ .whitespace = .indent_2 });
    const standalone_output = try std.mem.concat(allocator, u8, &.{ standalone_data, "\n" });
    if (write) {
        try cwd.writeFile(io, .{ .sub_path = standalone_path, .data = standalone_output });
    } else {
        const actual = cwd.readFileAlloc(io, standalone_path, allocator, .limited(1024 * 1024)) catch "";
        if (!std.mem.eql(u8, actual, standalone_output)) {
            std.debug.print("{s}: stale\n", .{standalone_path});
            stale += 1;
        }
    }
    // Literal embed paths keep the legal/dependency graph statically auditable.
    var images = std.ArrayListUnmanaged(u8).empty;
    try images.appendSlice(allocator, @import("source_boundary.zig").apache_header ++
        "//! Generated by tile-kernel-codegen from cuda_standalone.zig.\n" ++
        "pub const images = struct {\n");
    for (@import("cuda_standalone.zig").profiles) |spec| {
        try images.appendSlice(allocator, try std.fmt.allocPrint(allocator, "    pub const @\"{s}\" = @embedFile(\"../{s}\") ++ \"\\x00\";\n", .{ spec.file, spec.file }));
    }
    try images.appendSlice(allocator, "};\n");
    const images_path = "src/ops/cuda/generated/standalone_images.zig";
    if (write) {
        try cwd.writeFile(io, .{ .sub_path = images_path, .data = images.items });
    } else {
        const actual = cwd.readFileAlloc(io, images_path, allocator, .limited(1024 * 1024)) catch "";
        if (!std.mem.eql(u8, actual, images.items)) {
            std.debug.print("{s}: stale\n", .{images_path});
            stale += 1;
        }
    }
    const rendered = try renderedFiles(allocator);
    const all_files = try allocator.alloc(File, files.len + rendered.len);
    @memcpy(all_files[0..files.len], &files);
    @memcpy(all_files[files.len..], rendered);
    for (all_files) |f| {
        if (write) {
            try cwd.writeFile(io, .{ .sub_path = f.path, .data = f.data });
            std.debug.print("wrote {s}\n", .{f.path});
            continue;
        }
        const actual = cwd.readFileAlloc(io, f.path, allocator, .limited(4 * 1024 * 1024)) catch |err| {
            std.debug.print("{s}: {s}\n", .{ f.path, @errorName(err) });
            stale += 1;
            continue;
        };
        if (!std.mem.eql(u8, actual, f.data)) {
            std.debug.print("{s}: stale\n", .{f.path});
            stale += 1;
        }
    }
    for (regions) |r| {
        const contents = cwd.readFileAlloc(io, r.path, allocator, .limited(64 * 1024 * 1024)) catch |err| {
            std.debug.print("{s}: {s}\n", .{ r.path, @errorName(err) });
            stale += 1;
            continue;
        };
        const begin = std.mem.indexOf(u8, contents, r.begin) orelse {
            std.debug.print("{s}: missing marker {s}", .{ r.path, r.begin });
            stale += 1;
            continue;
        };
        if (std.mem.count(u8, contents, r.begin) != 1 or std.mem.count(u8, contents, r.end) != 1)
            return error.DuplicateRegionBoundary;
        const body_start = begin + r.begin.len;
        const body_end = std.mem.indexOfPos(u8, contents, body_start, r.end) orelse {
            std.debug.print("{s}: missing marker {s}", .{ r.path, r.end });
            stale += 1;
            continue;
        };
        for ([_][]const u8{ "// tile-codegen:begin", "// tile-codegen:end", "// quant-kernel-codegen:begin", "// quant-kernel-codegen:end" }) |marker| {
            if (std.mem.indexOf(u8, contents[body_start..body_end], marker) != null)
                return error.OverlappingSourceOwners;
        }
        if (std.mem.eql(u8, contents[body_start..body_end], r.data)) continue;
        if (write) {
            const updated = try std.mem.concat(allocator, u8, &.{ contents[0..body_start], r.data, contents[body_end..] });
            try cwd.writeFile(io, .{ .sub_path = r.path, .data = updated });
            std.debug.print("wrote region in {s}\n", .{r.path});
        } else {
            std.debug.print("{s}: generated region stale\n", .{r.path});
            stale += 1;
        }
    }
    if (stale != 0) {
        std.debug.print("{d} tile kernel source(s) out of date; run `zig build tile-kernel-codegen -- --write`\n", .{stale});
        return error.StaleGeneratedSources;
    }
}
