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

pub const pjrt_options = @import("execution/pjrt_options.zig");
pub const model_selection = @import("registry/model_selection.zig");
pub const memorilla_models = @import("models/memorilla_qualification.zig");
pub const pull_diagnostics = @import("registry/pull_diagnostics.zig");

const build_options = @import("build_options");
pub const gliner_boundary_export = @import("gliner_boundary_export.zig");
pub const gliner_boundary_executor = @import("extractors/gliner_boundary_executor.zig");
pub const extraction_v2 = @import("extractors/extraction_v2.zig");
pub const gliner_span_v2_executor = @import("extractors/gliner_span_v2_executor.zig");

pub const platform = @import("antfly_platform");
pub const backends = @import("backends/backends.zig");
pub const hard_cancellation_watchdog = @import("hard_cancellation_watchdog.zig");
pub const execution = @import("execution/root.zig");
pub const native_export_gguf = @import("native_export_gguf.zig");
pub const execution_control = @import("execution_control.zig");
pub const InferenceExecutionControl = execution_control.InferenceExecutionControl;
pub const HardCancellationWatchdog = @import("hard_cancellation_watchdog.zig").HardCancellationWatchdog;
pub const metal_runtime = if (build_options.enable_metal) @import("backends/metal_runtime.zig") else struct {
    pub fn metalDeviceAvailable() bool {
        return false;
    }
};
pub const metal_native_provider = if (build_options.enable_metal) @import("backends/metal_native_provider.zig") else struct {};
pub const metal_tensor = if (build_options.enable_metal) @import("backends/metal_tensor.zig") else struct {};
pub const graph = @import("graph/root.zig");
pub const native_transnetv2 = @import("native_transnetv2.zig");
pub const native_nemotron3_diarization = @import("native_nemotron3_diarization.zig");
pub const plan = @import("plan/root.zig");
pub const io = @import("io/io.zig");
pub const ops = @import("ops/ops.zig");
pub const run = @import("run/root.zig");
pub const runtime = @import("runtime/root.zig");
pub const file_snapshot = @import("runtime/file_snapshot.zig");
pub const util = @import("util/util.zig");
pub const tokenizer = @import("inference_tokenizer");
pub const hf_tokenizer = @import("inference_hf_tokenizer");
pub const native_backend_guard = @import("native_backend_guard.zig");
pub const native_backend_choice = @import("native_backend_choice.zig");
pub const metal_generated_quant_stats = @import("metal_generated_quant_stats.zig");
pub const kernel_jit_profile_output = @import("kernel_jit_profile_output.zig");
pub const server = struct {
    pub const memorilla = @import("server/memorilla_service.zig");
    pub const memorilla_copy = @import("server/memorilla_research_service.zig");
    pub const memorilla_hybrid = @import("server/memorilla_hybrid_service.zig");
    pub const model_manager = @import("server/model_manager.zig");
};
pub const pipelines = struct {
    pub const gemmarilla_span = @import("pipelines/gemmarilla_span.zig");
    pub const gemmarilla = @import("pipelines/gemmarilla.zig");
    pub const transcription = @import("pipelines/transcription.zig");
    pub const generation = @import("pipelines/generation.zig");
    pub const image = @import("pipelines/image.zig");
    pub const media_chunking = @import("pipelines/media_chunking.zig");
    pub const shot_boundaries = @import("pipelines/shot_boundaries.zig");
    pub const embedding_gemma2 = @import("pipelines/embedding_gemma2.zig");
    pub const embedding_gemma2_video = @import("pipelines/embedding_gemma2_video.zig");
    pub const audio = @import("pipelines/audio.zig");
    pub const embedding = @import("pipelines/embedding.zig");
    pub const gliner = @import("pipelines/gliner.zig");
    pub const extraction_schema = @import("pipelines/extraction_schema.zig");
    pub const gliner_boundary_processor = @import("pipelines/gliner_boundary_processor.zig");
    pub const gliner_boundary_pipeline = @import("pipelines/gliner_boundary_pipeline.zig");
};
pub const finetune = struct {
    pub const gemma4_head_cuda = @import("finetune/gemma4_head_cuda.zig");
    pub const embedding_gemma2_job = @import("finetune/embedding_gemma2_job.zig");
    pub const embedding_gemma2_runner = @import("finetune/embedding_gemma2_runner.zig");
    pub const embedding_gemma2_data = @import("finetune/embedding_gemma2_data.zig");
    pub const embedding_gemma2_batch = @import("finetune/embedding_gemma2_batch.zig");
    pub const embedding_gemma2_loss = @import("finetune/embedding_gemma2_loss.zig");
    pub const embedding_gemma2_training = @import("finetune/embedding_gemma2_training.zig");
    pub const embedding_gemma2_graph = @import("finetune/embedding_gemma2_graph.zig");
    pub const embedding_gemma2_real_autodiff = @import("finetune/embedding_gemma2_real_autodiff.zig");
    pub const embedding_gemma2_cuda = @import("finetune/embedding_gemma2_cuda.zig");
    pub const embedding_gemma2_cuda_session = @import("finetune/embedding_gemma2_cuda_session.zig");
    pub const embedding_gemma2_cuda_objective = @import("finetune/embedding_gemma2_cuda_objective.zig");
    pub const embedding_gemma2_cuda_encoder = @import("finetune/embedding_gemma2_cuda_encoder.zig");
    pub const embedding_gemma2_cuda_tape = @import("finetune/embedding_gemma2_cuda_tape.zig");
    pub const embedding_gemma2_cuda_projection = @import("finetune/embedding_gemma2_cuda_projection.zig");
    pub const embedding_gemma2_cuda_attention = @import("finetune/embedding_gemma2_cuda_attention.zig");
    pub const embedding_gemma2_export = @import("finetune/embedding_gemma2_export.zig");
    pub const embedding_gemma2_checkpoint = @import("finetune/embedding_gemma2_checkpoint.zig");
    pub const embedding_gemma2_adapter_state = @import("finetune/embedding_gemma2_adapter_state.zig");
    pub const glide_merge = @import("finetune/glide_merge.zig");
    pub const glide_training = @import("finetune/glide_training.zig");
    pub const laya_job = @import("finetune/laya/job.zig");
    pub const laya_evaluate = @import("finetune/laya/evaluate.zig");
    pub const gliner_boundary_training_source = @import("finetune/gliner/boundary_training_source.zig");
    pub const gliner_boundary_dataset = @import("finetune/gliner/boundary_dataset.zig");
    pub const gliner_boundary_training_job = @import("finetune/gliner/boundary_training_job.zig");
    pub const gliner_boundary_native_trainer = @import("finetune/gliner/boundary_native_trainer.zig");
    pub const gliner_boundary_merge_job = @import("finetune/gliner/boundary_merge_job.zig");
    pub const colqwen2 = @import("finetune/colqwen2.zig");
    pub const gemma4 = @import("finetune/gemma4.zig");
    pub const gemma_chat_data = @import("finetune/gemma_chat_data.zig");
    pub const gemma_data = @import("finetune/gemma_data.zig");
    pub const gemma_multimodal_data = @import("finetune/gemma_multimodal_data.zig");
    pub const gliner2 = @import("finetune/gliner2.zig");
    pub const gliner2_boundary = @import("finetune/gliner2_boundary.zig");
    pub const gliner2_data = @import("finetune/gliner2_data.zig");
    pub const gliner2_qat = @import("finetune/gliner2_qat.zig");
    pub const gliner2_run_validation = @import("finetune/gliner2_run_validation.zig");
    pub const entity_cleanup_data = @import("finetune/entity_cleanup_data.zig");
    pub const entity_cleanup_gliner_cache = @import("finetune/entity_cleanup_gliner_cache.zig");
    pub const entity_cleanup_model = @import("finetune/entity_cleanup_model.zig");
    pub const graph_bridge = @import("finetune/graph_bridge.zig");
    pub const document_data = @import("finetune/document_data.zig");
    pub const layoutlmv3 = @import("finetune/layoutlmv3.zig");
    pub const gemma4_real_autodiff = @import("finetune/gemma4_real_autodiff.zig");
    pub const gemma4_multimodal_real_autodiff = @import("finetune/gemma4_multimodal_real_autodiff.zig");
    pub const text_encoder_boundary = @import("finetune/text_encoder_boundary.zig");
    pub const gliner2_real_autodiff = @import("finetune/gliner2_real_autodiff.zig");
    pub const moe_qat = @import("finetune/moe_qat.zig");
    pub const real_autodiff_trainer = @import("finetune/real_autodiff_trainer.zig");
    pub const graph_weight_bridge = @import("finetune/graph_weight_bridge.zig");
    pub const graph_input_binder = @import("finetune/graph_input_binder.zig");
    pub const reranker_data = @import("finetune/reranker_data.zig");
    pub const reranker = @import("finetune/reranker.zig");
    pub const reranker_head = @import("finetune/reranker_head.zig");
    pub const reranker_lora = @import("finetune/reranker_lora.zig");
    pub const fused_chunker_data = @import("finetune/fused_chunker_data.zig");
    pub const fused_chunker = @import("finetune/fused_chunker.zig");
    pub const fused_chunker_loss = @import("finetune/fused_chunker_loss.zig");
    pub const infonce_cpu = @import("finetune/infonce_cpu.zig");
    pub const fused_chunker_splade = @import("finetune/fused_chunker_splade.zig");
    pub const fused_chunker_train = @import("finetune/fused_chunker_train.zig");
    pub const lora_adapter_set = @import("finetune/lora_adapter_set.zig");
    pub const peft = @import("finetune/peft.zig");
    pub const recipe = @import("finetune/recipe.zig");
    pub const runners = @import("finetune/runners.zig");
    pub const tokenizer_batch = @import("finetune/tokenizer_batch.zig");
};
pub const RunPermit = @import("backends/session.zig").RunPermit;
pub const antfly_image = @import("antfly_image");
pub const architectures = struct {
    pub const gpt = @import("architectures/gpt.zig");
    pub const gemma4_projector = @import("architectures/gemma4_projector.zig");
    pub const gliner_boundary_engine = @import("architectures/gliner/boundary_engine.zig");
    pub const gliner_boundary_request_device = @import("architectures/gliner/boundary_request_device.zig");
    pub const gliner_boundary_head = @import("architectures/gliner/boundary_head.zig");
    pub const gliner_boundary_device = @import("architectures/gliner/boundary_device.zig");
    pub const gliner_boundary_engine_device = @import("architectures/gliner/boundary_engine_device.zig");
    pub const gliner_boundary_tasks_device = @import("architectures/gliner/boundary_tasks_device.zig");
    pub const gliner_boundary_tasks = @import("architectures/gliner/boundary_tasks.zig");
    pub const session_factory = @import("architectures/session_factory.zig");
    pub const deberta = @import("architectures/deberta.zig");
    pub const gliner_decision_head = @import("architectures/gliner_decision_head.zig");
    pub const deberta_graph = @import("architectures/deberta_graph.zig");
    pub const bert_graph = @import("architectures/bert_graph.zig");
    pub const qwen2_graph = @import("architectures/qwen2_graph.zig");
    pub const qwen3vl_plan = @import("architectures/qwen3vl_plan.zig");
    pub const qwen3vl_projector = @import("architectures/qwen3vl_projector.zig");
    pub const qwen3vl_reranker = @import("architectures/qwen3vl_reranker.zig");
    pub const gemma_graph = @import("architectures/gemma_graph.zig");
    pub const modern_bert_graph = @import("architectures/modern_bert_graph.zig");
    pub const layoutlmv3_graph = @import("architectures/layoutlmv3_graph.zig");
    pub const clip = @import("architectures/clip.zig");
    pub const clap = @import("architectures/clap.zig");
    pub const gliner_head = @import("architectures/gliner_head.zig");
    pub const gliner_head_graph = @import("architectures/gliner_head_graph.zig");
};
pub const models = struct {
    pub const embedding_gemma2 = @import("models/embedding_gemma2.zig");
    pub const glide = @import("models/glide.zig");
    pub const gliner_decide_qualification = @import("models/gliner_decide_qualification.zig");
    pub const gliner_specialty_qualification = @import("models/gliner_specialty_qualification.zig");
    pub const tensor_store = @import("models/tensor_store.zig");
    pub const manifest = @import("models/manifest.zig");
    pub const gliner_boundary_bundle = @import("models/gliner_boundary_bundle.zig");
    pub const gliner_boundary = @import("models/gliner_boundary.zig");
    pub const gliner_boundary_artifact = @import("models/gliner_boundary_artifact.zig");
    pub const tensor_access = @import("models/tensor_access.zig");
    pub const deberta = @import("models/deberta.zig");
    pub const clip = @import("models/clip.zig");
    pub const clap = @import("models/clap.zig");
    pub const weight_source = @import("models/weight_source.zig");
    pub const safetensors = @import("models/safetensors.zig");
};
pub const native_compute = struct {
    pub const native = @import("ops/native_compute.zig");
    pub const gpu_hosted_store = @import("ops/gpu_hosted_store.zig");
    pub const metal = if (build_options.enable_metal) @import("ops/metal_compute.zig") else struct {};
    pub const cuda_video = @import("ops/cuda/video.zig");
    pub const cuda = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig") else struct {};
    pub const wasm = if (build_options.enable_wasm) @import("ops/wasm_compute.zig") else struct {};
};
pub const gguf = struct {
    pub const quant_codec = @import("gguf/quant_codec.zig");
    pub const tensor_types = @import("gguf/tensor_types.zig");
};

// This root also owns the focused test-video-model gate; external module tests
// are not collected merely by importing a namespace from a separate test root.
test "embeddinggemma2 video module declarations" {
    _ = pipelines.embedding_gemma2;
    _ = pipelines.embedding_gemma2_video;
    if (build_options.enable_metal) _ = native_compute.metal;
}

test "GLiNER Decide artifact test reachability" {
    _ = models.gliner_decide_qualification;
    _ = models.tensor_store;
}

test "GLiNER specialty artifact test reachability" {
    _ = models.gliner_specialty_qualification;
}

test "model aware media module declarations" {
    _ = pipelines.media_chunking;
    _ = @import("backends/admitted_allocator.zig");
}

test "model aware media audio projector declarations" {
    _ = @import("architectures/gemma4_projector.zig");
}

test "transnetv2 shot detection declarations" {
    _ = pipelines.shot_boundaries;
    _ = native_transnetv2;
    _ = native_nemotron3_diarization;
    _ = @import("pipelines/log_mel_graph.zig");
    _ = @import("native_parakeet.zig");
}

test "plan compute declarations" {
    _ = plan;
}

test {
    _ = finetune.recipe;
    _ = @import("finetune/qat.zig");
    _ = @import("finetune/gliner/boundary_qat.zig");
    _ = @import("finetune/qat_cuda_test.zig");
    _ = @import("finetune/qat_codec.zig");
    _ = @import("finetune/lora_merge.zig");
    _ = finetune.gliner2_qat;
    _ = finetune.moe_qat;
    _ = @import("finetune/inkling2_training_state.zig");
    _ = @import("finetune/cuda_lora_checkpoint.zig");
    _ = @import("finetune/test/bert_integration_test.zig");
    _ = @import("finetune/test/qwen2_integration_test.zig");
    _ = @import("finetune/test/deberta_integration_test.zig");
    _ = @import("finetune/test/layoutlmv3_integration_test.zig");
    _ = @import("finetune/test/fused_chunker_integration_test.zig");
    _ = execution;
}
