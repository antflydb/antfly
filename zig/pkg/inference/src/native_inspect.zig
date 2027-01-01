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

//! `antfly-inference-dev inspect <model-dir>`: what the GGUF loader makes of a
//! model directory (architecture, decoder geometry, tensor type histogram,
//! unsupported tensor types, missing required and unmapped tensors) without
//! loading weights.

const std = @import("std");
const session_factory = @import("architectures/session_factory.zig");
const manifest_mod = @import("models/manifest.zig");

const print = std.debug.print;

pub fn main(allocator: std.mem.Allocator, args: []const []const u8) !void {
    if (args.len != 1 or std.mem.startsWith(u8, args[0], "-")) {
        printUsage();
        if (args.len == 1 and (std.mem.eql(u8, args[0], "--help") or std.mem.eql(u8, args[0], "-h"))) return;
        return error.InvalidArguments;
    }
    const model_dir = args[0];
    var manifest = try manifest_mod.loadFromDir(allocator, model_dir);
    defer manifest.deinit();

    printManifestSummary(&manifest);
    if (!manifest.usesGgufWeights()) {
        print("inspect reports GGUF weights only; {s} has no GGUF weights\n", .{model_dir});
        return error.NotGgufModel;
    }
    var gguf_report = try session_factory.inspectGgufModel(allocator, model_dir);
    defer if (gguf_report) |*report| report.deinit();
    try printGgufSummary(&manifest, gguf_report);
}

fn printUsage() void {
    print(
        \\usage: antfly-inference-dev inspect <model-dir>
        \\  Reports what the GGUF loader makes of a model directory without loading
        \\  weights: architecture, decoder geometry, tensor type histogram,
        \\  unsupported tensor types, missing required and unmapped tensor names.
        \\  GGUF bundles only; other bundles (SafeTensors, ONNX) are rejected.
        \\
    , .{});
}

fn printManifestSummary(manifest: *const manifest_mod.ModelManifest) void {
    print(
        "model={s} gguf={} mmproj={} safetensors={} tokenizer={s}\n",
        .{
            @tagName(manifest.model_type),
            manifest.gguf_path != null,
            manifest.gguf_projector_path != null,
            manifest.safetensors_path != null,
            if (manifest.tokenizer_type) |tok| @tagName(tok) else "none",
        },
    );
    if (manifest.gguf_projector_path) |path| {
        print("mmproj path={s}\n", .{path});
    }
}

pub fn printGgufSummary(
    manifest: *const manifest_mod.ModelManifest,
    report: ?session_factory.GgufInspectionReport,
) !void {
    if (!manifest.usesGgufWeights()) return;
    const gguf_report = report orelse {
        print("gguf path={s} inspection=unavailable\n", .{manifest.gguf_path.?});
        return;
    };

    print(
        "gguf path={s} architecture={s} tensors={d} metadata={d}\n",
        .{ manifest.gguf_path.?, gguf_report.architecture, gguf_report.tensor_count, gguf_report.metadata_count },
    );

    if (gguf_report.gpt_config) |cfg| {
        print(
            "  gpt family={s} layers={d} heads={d} kv_heads={d} global_kv_heads={d} hidden={d} head_dim={d} global_head_dim={d} sliding_window={d} sliding_pattern={d} kv_shared_layers={d} ple_hidden={d} rope_theta={d:.6} rope_local_theta={d:.6} rope_partial_factor={d:.6} rope_dim_override={d} final_logit_softcap={d:.6} weight_tying={} norm_offset={d:.6} mtp_assistant={} mtp_backbone={d} mtp_centroids={d} mtp_top_k={d} moe={} experts={d} experts_per_tok={d}\n",
            .{
                @tagName(cfg.family),
                cfg.num_hidden_layers,
                cfg.num_attention_heads,
                cfg.effectiveKVHeads(),
                cfg.num_global_key_value_heads,
                cfg.hidden_size,
                cfg.attention_head_dim,
                cfg.global_head_dim,
                cfg.sliding_window,
                cfg.sliding_window_pattern,
                cfg.num_kv_shared_layers,
                cfg.ple_hidden_size,
                cfg.rope_theta,
                cfg.rope_local_theta,
                cfg.rope_partial_factor,
                cfg.rope_dim_override,
                cfg.final_logit_softcapping,
                cfg.weight_tying,
                cfg.norm_weight_offset,
                cfg.gemma4_mtp_assistant,
                cfg.mtp_backbone_hidden_size,
                cfg.mtp_num_centroids,
                cfg.mtp_centroid_intermediate_top_k,
                cfg.usesMoe(),
                cfg.num_local_experts,
                cfg.num_experts_per_tok,
            },
        );
        const sample_layers = [_]usize{ 0, 4, 5, 23, 24, 41 };
        for (sample_layers) |layer| {
            if (layer >= cfg.num_hidden_layers) continue;
            print(
                "  gpt_layer layer={d} sliding={} shared_tail={} donor={?} kv_heads={d} head_dim={d} rope_dim={d} rope_active_dim={d} rope_freq_dim={d} omits_v={}\n",
                .{
                    layer,
                    cfg.layerUsesSlidingAttention(layer),
                    cfg.layerSharesKv(layer),
                    cfg.kvDonorLayerIndex(layer),
                    cfg.effectiveKVHeadsForLayer(layer),
                    cfg.effectiveHeadDimForLayer(layer),
                    cfg.layerRopeDim(layer),
                    cfg.layerRopeActiveDim(layer),
                    cfg.layerRopeFrequencyDim(layer),
                    cfg.layerOmitsVProj(layer),
                },
            );
        }
    }

    if (gguf_report.all_tensor_types.len == 0) {
        print("  tensor_types=none\n", .{});
    } else {
        print("  tensor_types={d}\n", .{gguf_report.all_tensor_types.len});
        for (gguf_report.all_tensor_types) |entry| {
            print("    {s}: {d}\n", .{ entry.tensor_type.name(), entry.count });
        }
    }

    if (gguf_report.unsupported_tensor_types.len == 0) {
        print("  unsupported_tensor_types=none\n", .{});
    } else {
        print("  unsupported_tensor_types={d}\n", .{gguf_report.unsupported_tensor_types.len});
        for (gguf_report.unsupported_tensor_types) |entry| {
            print("    {s}: {d}\n", .{ entry.tensor_type.name(), entry.count });
        }
    }

    if (gguf_report.quantized_tensor_samples.len > 0) {
        print("  quantized_tensor_samples={d}\n", .{gguf_report.quantized_tensor_samples.len});
        for (gguf_report.quantized_tensor_samples) |name| {
            print("    {s}\n", .{name});
        }
    }

    if (gguf_report.dense_tensor_samples.len > 0) {
        print("  largest_dense_tensor_samples={d}\n", .{gguf_report.dense_tensor_samples.len});
        for (gguf_report.dense_tensor_samples) |sample| {
            print("    {s}: {s} {d} bytes\n", .{ sample.name, sample.tensor_type.name(), sample.byte_len });
        }
    }

    if (gguf_report.missing_required_tensors.len == 0) {
        print("  missing_required_tensors=none\n", .{});
    } else {
        print("  missing_required_tensors={d}\n", .{gguf_report.missing_required_tensors.len});
        const limit = @min(gguf_report.missing_required_tensors.len, 24);
        for (gguf_report.missing_required_tensors[0..limit]) |name| {
            print("    {s}\n", .{name});
        }
        if (gguf_report.missing_required_tensors.len > limit) {
            print("    ... and {d} more\n", .{gguf_report.missing_required_tensors.len - limit});
        }
    }

    if (gguf_report.packed_moe_expert_tensors.len > 0) {
        print("  packed_moe_expert_tensors={d}\n", .{gguf_report.packed_moe_expert_tensors.len});
        for (gguf_report.packed_moe_expert_tensors) |name| {
            print("    {s}\n", .{name});
        }
    }

    if (gguf_report.unmapped_tensor_names.len > 0) {
        print("  unmapped_gguf_tensor_names={d}\n", .{gguf_report.unmapped_tensor_names.len});
        for (gguf_report.unmapped_tensor_names) |name| {
            print("    {s}\n", .{name});
        }
    }
}
