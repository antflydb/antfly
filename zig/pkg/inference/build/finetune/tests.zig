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

const common = @import("common.zig");

const embedding_gemma2_graph_filters = [_][]const u8{
    "finetune.embedding_gemma2_training.test.",
    "finetune.embedding_gemma2_graph.test.",
    "finetune.embedding_gemma2_adapter_state.test.",
    "finetune.embedding_gemma2_cuda.test.",
    "finetune.embedding_gemma2_cuda_tape.test.",
    "finetune.embedding_gemma2_checkpoint.test.",
};
const embedding_gemma2_job_filters = [_][]const u8{
    "finetune.embedding_gemma2_job.test.",
    "finetune.embedding_gemma2_data.test.",
    "finetune.embedding_gemma2_batch.test.",
    "finetune.embedding_gemma2_loss.test.",
    "finetune.embedding_gemma2_export.test.",
};
const embedding_gemma2_model_training_filters = [_][]const u8{
    "finetune.tools.export_embedding_gemma2_lora.test.",
    "finetune.tools.eval_embedding_gemma2_retrieval.test.",
};

// Shared CLI and isolated family owners run these tests. Inference retains
// their general dependencies (tensor, execution control, registries, etc.).
// Use the same selectors on both sides so ownership cannot drift.
pub const inference_overlap_filters: []const []const u8 = &([_][]const u8{
    "finetune.peft.test.",
    "finetune.train.train_gliner2_autodiff.test.",
    "finetune.tools.eval_gliner2_autodiff_adapter.test.",
    "finetune.tools.eval_gliner2_autodiff_adapter_dataset.test.",
} ++ embedding_gemma2_graph_filters ++ embedding_gemma2_job_filters ++ embedding_gemma2_model_training_filters);

pub const specs = [_]common.TestSpec{
    .{
        .step_name = "test-peft",
        .isolated = true,
        .root_source_file = "src/test_peft.zig",
        .filters = &.{"finetune.peft.test."},
        .description = "Run PEFT adapter registry, checkpoint and JSON encoding tests",
        .native_link = .no_accel,
    },
    .{
        .step_name = "test-embedding-gemma2-graph",
        .isolated = true,
        .root_source_file = "src/test_embedding_gemma2_graph.zig",
        .filters = &embedding_gemma2_graph_filters,
        .description = "Run exact EmbeddingGemma 2 differentiable graph and adapter-layout unit tests",
        .imports = &.{ .antfly_platform, .build_options, .ml },
        .native_link = .default,
    },
    .{
        .step_name = "test-embedding-gemma2-job",
        .isolated = true,
        .root_source_file = "src/test_embedding_gemma2_job.zig",
        .filters = &embedding_gemma2_job_filters,
        .description = "Run EmbeddingGemma 2 data, job, contrastive oracle and export tests",
        .imports = &.{ .antfly_platform, .build_options, .antfly_extracting },
        .native_link = .default,
    },
    .{
        .step_name = "test-embedding-gemma2-model-training",
        .isolated = true,
        .root_source_file = "src/test_embedding_gemma2_training.zig",
        .filters = &embedding_gemma2_model_training_filters,
        .description = "Run EmbeddingGemma2 differentiable model and LoRA tests",
        .imports = &.{ .antfly_platform, .build_options, .ml, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-layoutlmv3-finetune",
        .root_source_file = "src/finetune/test/test_layoutlmv3_finetune.zig",
        .description = "Run isolated LayoutLMv3 finetune tests",
        .imports = &.{ .build_options, .ml, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-colqwen2-finetune",
        .root_source_file = "src/finetune/test/test_colqwen2_finetune.zig",
        .description = "Run isolated ColQwen2 finetune tests",
        .imports = &.{ .build_options, .ml, .inference_tokenizer, .inference_hf_tokenizer, .antfly_image, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-data",
        .root_source_file = "src/finetune/test/test_gliner2_data.zig",
        .description = "Run isolated GLiNER2 finetune data tests",
        .imports = &.{ .antfly_platform, .inference_internal },
    },
    .{
        .step_name = "test-gliner2-e2e",
        .root_source_file = "src/finetune/test/gliner2_integration_test.zig",
        .description = "Run synthetic GLiNER2 full-encoder LoRA integration tests",
        .imports = &.{ .antfly_platform, .build_options, .ml, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-backend-grad-parity",
        .root_source_file = "src/finetune/test/test_gliner2_backend_grad_parity.zig",
        .description = "Run GLiNER2 native/Metal/CUDA per-parameter gradient parity gates",
        .imports = &.{ .antfly_platform, .build_options, .ml, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-real-training",
        .root_source_file = "src/finetune/test/test_gliner2_real_training.zig",
        .description = "Run optional real-model GLiNER2 full-encoder LoRA training tests",
        .imports = &.{ .antfly_platform, .build_options, .ml, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-run-validation",
        .root_source_file = "src/finetune/test/test_gliner2_run_validation.zig",
        .description = "Run GLiNER2 autodiff training artifact and metrics validation tests",
        .imports = &.{ .build_options, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-recipe",
        .root_source_file = "src/finetune/test/test_gliner2_recipe.zig",
        .description = "Run focused GLiNER2 finetune recipe lifecycle tests",
        .imports = &.{.inference_internal},
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-autodiff-trainer",
        .root_source_file = "src/finetune/train/train_gliner2_autodiff.zig",
        .description = "Run GLiNER2 autodiff trainer unit tests",
        .imports = &.{ .build_info, .build_options, .ml, .inference_internal, .inference_hf_tokenizer, .protobuf, .inference_linalg },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-graph-cache",
        .root_source_file = "src/finetune_graph_cache_test_root.zig",
        .covered_by_inference = true,
        .description = "Run GLiNER2 autodiff objective and graph-cache tests",
        .imports = &.{ .antfly_platform, .build_options, .ml, .onnx_graph, .pjrt, .inference_internal, .inference_hf_tokenizer, .protobuf, .inference_linalg },
        .native_link = .default,
        .filters = &.{
            "GLiNER2 held-out eval uses eager device execution for Metal and CUDA",
            "GlinerAutodiffCtx: init stores config and leaves built null",
            "GlinerAutodiffCtx: span_start objective round-trips through init",
            "GlinerAutodiffCtx: custom ignore_index round-trips through init",
            "tokenTargetsShape returns a rank-2 [B*S, C] shape",
            "spanStartTargetsShape returns packed span target shape",
            "fillSpanStartTargetsFromEncodedBatch packs labels masks and token indices",
            "fillWeightedSpanStartTargetsFromEncodedBatch packs per-label positive weights",
            "fillSpanStartTargetsFromEncodedBatchWithOptions weights overlapping hard negatives",
            "makeTrainerInput populates the expected fields for token classification",
            "bounded shape cache shares trainables and isolates compiled/runtime state",
            "GLiNER2 graph cache restores component nodes and resets omitted state across shapes",
            "span_start objective builds span logits and masked loss",
            "count-embed schema projection is invariant to span negative masking",
            "span_start count-embed schema projection ignores the structure BCE mask",
            "span_start objective accepts weighted span targets",
            "masked token loss excludes zero target rows from denominator",
            "masked token loss returns zero when every target row is ignored",
        },
    },
    .{
        .step_name = "test-gliner2-native-eval",
        .focused_filters = &.{
            "eval_gliner2_autodiff_adapter_dataset.test.",
            "eval_gliner2_autodiff_adapter.test.",
        },
        .root_source_file = "src/finetune/tools/eval_gliner2_autodiff_adapter_dataset.zig",
        .description = "Run GLiNER2 native full-task evaluator tests",
        .imports = &.{ .build_options, .ml, .inference_internal, .inference_hf_tokenizer, .inference_linalg },
        .native_link = .default,
    },
    .{
        .step_name = "test-entity-cleanup-data",
        .root_source_file = "src/test_entity_cleanup_data.zig",
        .covered_by_inference = true,
        .description = "Run isolated entity cleanup finetune data tests",
    },
    .{
        .step_name = "test-entity-cleanup-model",
        .root_source_file = "src/test_entity_cleanup_model.zig",
        .covered_by_inference = true,
        .description = "Run isolated learned entity cleanup model tests",
        .imports = &.{ .build_options, .inference_hf_tokenizer },
        .native_link = .default,
    },
    .{
        .step_name = "test-entity-cleanup-gliner-cache",
        .root_source_file = "src/test_entity_cleanup_gliner_cache.zig",
        .description = "Run isolated GLiNER2-native entity cleanup cache tests",
        .imports = &.{ .antfly_platform, .build_options, .inference_hf_tokenizer, .inference_linalg, .ml, .onnx_graph, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-gliner2-cleanup-bundle",
        .root_source_file = "src/test_gliner2_cleanup_bundle.zig",
        .description = "Run GLiNER2 cleanup bundle propagation tests",
        .imports = &.{ .antfly_platform, .build_options, .ml, .pjrt, .inference_linalg, .onnx_graph, .inference_internal },
        .native_link = .default,
    },
    .{
        .step_name = "test-entity-cleanup",
        .root_source_file = "src/test_entity_cleanup_pipeline.zig",
        .covered_by_inference = true,
        .description = "Run isolated learned entity cleanup pipeline tests",
    },
    .{
        .step_name = "test-reranker-data",
        .root_source_file = "src/finetune/test/test_reranker_data.zig",
        .description = "Run isolated reranker finetune data tests",
        .imports = &.{.inference_internal},
    },
    .{
        .step_name = "test-fused-chunker-data",
        .root_source_file = "src/finetune/test/test_fused_chunker_data.zig",
        .description = "Run fused chunker data tests",
        .imports = &.{.inference_internal},
    },
    .{
        .step_name = "test-fused-chunker",
        .root_source_file = "src/finetune/test/test_fused_chunker.zig",
        .description = "Run fused chunker model tests",
        .imports = &.{.inference_internal},
    },
    .{
        .step_name = "test-fused-chunker-loss",
        .root_source_file = "src/finetune/test/test_fused_chunker_loss.zig",
        .description = "Run fused chunker loss graph tests",
        .imports = &.{ .ml, .inference_internal },
    },
    .{
        .step_name = "test-infonce-cpu",
        .root_source_file = "src/finetune/test/test_infonce_cpu.zig",
        .description = "Run CPU InfoNCE contrastive loss tests",
        .imports = &.{.inference_internal},
    },
    .{
        .step_name = "test-fused-chunker-splade",
        .root_source_file = "src/finetune/test/test_fused_chunker_splade.zig",
        .description = "Run SPLADE sparse embedding head tests",
        .imports = &.{.inference_internal},
    },
    .{
        .step_name = "test-fused-chunker-train",
        .root_source_file = "src/finetune/test/test_fused_chunker_train.zig",
        .description = "Run fused chunker trainer tests",
        .imports = &.{ .ml, .inference_internal },
    },
    .{
        .step_name = "test-fused-chunker-lora",
        .root_source_file = "src/finetune/test/test_fused_chunker_lora.zig",
        .description = "Run fused chunker LoRA adapter tests",
        .imports = &.{.inference_internal},
    },
    .{
        .step_name = "test-tokenizer-batch",
        .root_source_file = "src/finetune/test/test_tokenizer_batch.zig",
        .description = "Run TokenizerBatch wrapper tests",
        .imports = &.{.inference_internal},
    },
};

pub fn addTests(ctx: common.Context, name: []const u8) *@import("std").Build.Step {
    const aggregate = ctx.b.step(name, "Run focused fine-tuning tests and compile registered commands");
    const shared = common.sharedTests(ctx, &specs);
    const run = ctx.b.addRunArtifact(shared);
    run.setCwd(ctx.root orelse ctx.b.path("."));
    addRuntimeSelection(ctx, run, &.{});
    aggregate.dependOn(&run.step);
    const unit_step = ctx.b.step(if (ctx.publish_targets) "test-finetune-unit" else "inference-finetune-unit-test", "Run shared and isolated finetuning unit executables");
    unit_step.dependOn(&run.step);
    for (specs) |spec| {
        if (spec.isolated) {
            const isolated = common.addTest(ctx, spec);
            aggregate.dependOn(isolated);
            unit_step.dependOn(isolated);
        } else if (spec.covered_by_inference) {
            // Compatibility targets only: inference-test owns these tests in
            // both root and standalone gates. Do not execute them twice.
            if (ctx.publish_targets) _ = common.addTest(ctx, spec);
        } else if (ctx.publish_targets) {
            const focused = ctx.b.addRunArtifact(shared);
            focused.setCwd(ctx.root orelse ctx.b.path("."));
            const basename = @import("std").fs.path.stem(spec.root_source_file);
            const filters = if (spec.focused_filters.len != 0) spec.focused_filters else &.{ctx.b.fmt("{s}.test", .{basename})};
            addRuntimeSelection(ctx, focused, filters);
            ctx.b.step(spec.step_name, spec.description).dependOn(&focused.step);
        }
    }
    return aggregate;
}

fn addRuntimeSelection(ctx: common.Context, run: *@import("std").Build.Step.Run, defaults: []const []const u8) void {
    const filters = @import("../test_filters.zig");
    const args = ctx.args orelse &.{};
    for (filters.select(ctx.b.allocator, args, defaults)) |filter|
        run.addArgs(&.{ "--test-filter", filter });
    filters.addRuntimeControls(run, args);
}
