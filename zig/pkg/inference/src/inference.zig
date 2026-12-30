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

// Antfly inference: ML service for embeddings, chunking, and reranking.
// Zig implementation with native CPU, Metal, CUDA, PJRT, and WASM backends; ONNX
// models run on Antfly's own ONNX implementation.

const std = @import("std");
pub const pjrt_options = @import("execution/pjrt_options.zig");
pub const pull_diagnostics = @import("registry/pull_diagnostics.zig");

const build_options = @import("build_options");

extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern fn unsetenv(name: [*:0]const u8) c_int;

pub const backends = @import("backends/backends.zig");
pub const platform = @import("antfly_platform");
pub const execution = @import("execution/root.zig");
test {
    _ = @import("pipelines/preprocessing_memory.zig");
}

pub const execution_control = @import("execution_control.zig");
pub const InferenceExecutionControl = execution_control.InferenceExecutionControl;
pub const HardCancellationWatchdog = @import("hard_cancellation_watchdog.zig").HardCancellationWatchdog;
pub const sentencepiece = @import("inference_tokenizer").sentencepiece;
pub const hf_tokenizer = @import("inference_hf_tokenizer");
pub const tokenizer = @import("inference_tokenizer");
pub const audio = @import("inference_audio");
pub const chunker = @import("inference_chunker");
pub const pipelines = @import("pipelines/pipelines.zig");
pub const extractors = @import("extractors/mod.zig");
pub const decide_benchmark = @import("server/gliner_decide_1b_service_test.zig");
pub const server = if (build_options.skip_openapi) struct {
    pub const model_manager = @import("server/model_manager.zig");
} else @import("server/server.zig");

/// Process allocation ownership is common to every executable and engine host.
pub const cuda_memory = if (build_options.enable_cuda) struct {
    pub const budget = @import("ops/cuda/allocation_budget.zig");
    pub const Context = @import("ops/cuda/context.zig").CudaContext;
    pub const Buffer = @import("ops/cuda/buffer.zig").DeviceBuffer;
    pub const driver = @import("ops/cuda/driver.zig");
} else struct {};

test "CUDA process allocation budget declarations compile" {
    _ = @import("ops/cuda/buffer.zig");
    _ = @import("ops/cuda/allocation_budget.zig");
    _ = @import("ops/cuda/device_budget_owner.zig");
    _ = @import("ops/cuda/allocation_ledger.zig");
}

test "dense projection cache metadata declarations compile" {
    _ = @import("backends/dense_projection_pack.zig");
}

test {
    _ = @import("ops/cuda/libraries.zig");
    _ = @import("ops/cuda/cudnn_conv.zig");

    _ = @import("ops/cuda/local_relative_source.zig");
    _ = @import("ops/cuda/retained_execution_cache.zig");
    _ = @import("backends/embedding_gemma2_cuda.zig");
    _ = @import("server/reader_epoch.zig");
}

test "Gemma4 CUDA host PLE declarations compile" {
    _ = @import("backends/admitted_allocator.zig");
    _ = @import("ops/cuda/host_retirement.zig");
    _ = @import("ops/cuda/buffer.zig");
    _ = @import("ops/cuda/families/gemma4/ple_host.zig");
    if (build_options.enable_cuda) _ = @import("ops/cuda/families/gemma4/ple_host_test.zig");
}

test "generation deadline declarations compile" {
    _ = @import("pipelines/generation.zig");
    _ = server;
}

test "generation cooperative declarations compile" {
    _ = server;
    _ = @import("runtime/scheduler/generation_admission.zig");
    if (build_options.enable_cuda) _ = @import("ops/cuda/cuda_compute.zig");
}

pub const executor_microbatch = @import("server/executor_microbatch.zig");
pub const tensor_microbatch = @import("server/tensor_microbatch.zig");
pub const cache = @import("cache/cache.zig");
pub const singleflight = @import("cache/singleflight.zig");
pub const registry = @import("registry/registry.zig");
pub const tabular = @import("tabular/root.zig");
pub const models = @import("models/models.zig");
pub const gguf = @import("gguf/root.zig");
pub const runtime = @import("runtime/root.zig");
pub const util = @import("util/util.zig");
pub const ops = @import("ops/ops.zig");
pub const io = @import("io/io.zig");
pub const codecs = @import("codecs/codecs.zig");
pub const compiled_artifact = @import("compiled_artifact.zig");
pub const graph = @import("graph/root.zig");
pub const embedding_decisions = @import("antfly_decisions").scoring;
pub const embedding_gemma2_pipeline = @import("pipelines/embedding_gemma2.zig");
pub const architectures = struct {
    pub const embedding_gemma2 = @import("architectures/embedding_gemma2.zig");
    pub const clipclap_format = @import("architectures/clipclap_format.zig");
    pub const deberta = @import("architectures/deberta.zig");
    pub const deberta_graph = @import("architectures/deberta_graph.zig");
    pub const gliner_boundary_ops = @import("architectures/gliner/boundary_ops.zig");
    pub const gliner_boundary_engine = @import("architectures/gliner/boundary_engine.zig");
    pub const gliner_boundary_engine_device = @import("architectures/gliner/boundary_engine_device.zig");
    pub const gliner_boundary_head = @import("architectures/gliner/boundary_head.zig");
    pub const gliner_boundary_graph = @import("architectures/gliner/boundary_graph.zig");
    pub const gliner_boundary_device = @import("architectures/gliner/boundary_device.zig");
    pub const gliner_boundary_tasks = @import("architectures/gliner/boundary_tasks.zig");
    pub const gliner_boundary_tasks_device = @import("architectures/gliner/boundary_tasks_device.zig");
    pub const gliner_boundary_scorer_device = @import("architectures/gliner/boundary_scorer_device.zig");
    pub const gliner_boundary_request_device = @import("architectures/gliner/boundary_request_device.zig");
    pub const projector_format = @import("architectures/projector_format.zig");
    pub const qwen3vl_plan = @import("architectures/qwen3vl_plan.zig");
    pub const qwen3vl_projector = @import("architectures/qwen3vl_projector.zig");
    pub const qwen3vl_reranker = @import("architectures/qwen3vl_reranker.zig");
};
pub const finetune = @import("finetune/root.zig");
pub const finetune_cli = @import("finetune/cli/root.zig");
pub const run = @import("run/root.zig");
pub const quantize = @import("quantize/root.zig");
pub const client = if (build_options.skip_openapi) struct {} else @import("inference_client");
pub const linalg = @import("inference_linalg");
pub const native_generate = @import("native_generate.zig");
pub const native_a4b_pack = @import("native_a4b_pack.zig");
pub const native_backend_choice = @import("native_backend_choice.zig");
pub const native_chat = @import("native_chat.zig");
pub const native_compile = @import("native_compile.zig");
pub const native_export = @import("native_export.zig");
pub const native_quantize = @import("native_quantize.zig");
pub const kernel_jit_profile_output = @import("kernel_jit_profile_output.zig");
pub const native_export_gguf = @import("native_export_gguf.zig");
pub const gliner_boundary_export = @import("gliner_boundary_export.zig");
pub const native_export_safetensors = @import("native_export_safetensors.zig");
pub const native_run_artifact = @import("native_run_artifact.zig");
pub const native_embed = @import("native_embed.zig");
pub const native_decide = @import("native_decide.zig");
pub const decision_api = @import("antfly_decisions");
pub const native_classify = @import("native_classify.zig");
pub const native_rerank = @import("native_rerank.zig");
pub const native_transcribe = @import("native_transcribe.zig");
pub const native_qwen4_ops = @import("native_qwen4_ops.zig");
pub const native_gguf_merge = @import("native_gguf_merge.zig");
pub const native_quant_kernel_codegen = @import("native_quant_kernel_codegen.zig");
/// antfly-inference-dev architecture subcommands; nothing in serving or the
/// `antfly` CLI references it.
pub const dev = @import("dev/root.zig");
pub const native_inkling2_ops = @import("native_inkling2_ops.zig");
pub const native_diffusiongemma_ops = @import("native_diffusiongemma_ops.zig");
pub const native_parakeet = @import("native_parakeet.zig");
pub const native_nemotron3_diarization = @import("native_nemotron3_diarization.zig");
pub const native_transnetv2 = @import("native_transnetv2.zig");
pub const plan = @import("plan/root.zig");
pub const whisper_prompt = @import("pipelines/whisper_prompt.zig");
pub const native_read = @import("native_read.zig");
pub const scraping = @import("antfly_scraping");
pub const native_extract = @import("native_extract.zig");
pub const compare_generate = @import("cli/compare_generate.zig");
pub const run_options = @import("cli/run_options.zig");
pub const native_inspect = @import("native_inspect.zig");
pub const cuda_info = @import("cuda_info.zig");
pub const cuda_microbench = @import("bench/cuda_microbench.zig");
pub const cuda_attention_diff = @import("quant_kernel_cuda_attention_diff.zig");
pub const cuda_ffn_diff = @import("quant_kernel_cuda_ffn_diff.zig");
pub const cuda_nvrtc = @import("ops/cuda/nvrtc.zig");
pub const metal_runtime = @import("backends/metal_runtime.zig");
pub const native_compute = struct {
    pub const native = @import("ops/native_compute.zig");
    pub const gpu_hosted_store = @import("ops/gpu_hosted_store.zig");
    pub const metal = if (build_options.enable_metal) @import("ops/metal_compute.zig") else struct {};
    pub const cuda = if (build_options.enable_cuda) @import("ops/cuda/cuda_compute.zig") else struct {};
    pub const wasm = if (build_options.enable_wasm) @import("ops/wasm_compute.zig") else struct {};
};

test {
    _ = @import("pipelines/moondream.zig");
    _ = @import("execution/testing/model_formats.zig");
    _ = @import("tile/q4_q8_schedule.zig");
    // Keep host-only ownership/descriptor tests reachable under narrow filters.
    if (!build_options.enable_wasm) {
        _ = @import("ops/cuda/embedded_module.zig");
        _ = @import("ops/cuda/pooled_key_mask.zig");
        _ = @import("ops/cuda/audio_execution_plan.zig");
        _ = @import("ops/cuda/bounded_decode_graph.zig");
    }
    _ = @import("ops/kernel_geometry.zig");
    _ = @import("backends/onnx_projection_pack.zig");
    _ = @import("ops/gpu_hosted_store.zig");
    _ = @import("models/loaded_runtime.zig");
    _ = @import("ops/index_metadata.zig");
    _ = execution.reader_pool;
    _ = execution.architecture_session;
    _ = execution.decoder_checkpoint;
    _ = execution.prepared_invocation;
    _ = execution.decoder_pending_step;
    _ = execution.decoder_prefill;
    _ = @import("execution/cold_metadata.zig");
    _ = @import("execution/periodic_workspace.zig");
    _ = execution.cached_decoder;
    _ = execution.decoder_stage;
    _ = execution.speculative_activation;
    _ = execution.planned_speculation;
    _ = execution.speculative_round;
    _ = execution.encoder_decoder_runtime;
    _ = execution.seq2seq_runtime;
    _ = execution.sequence_pool;
    _ = execution.text_inputs;
    _ = execution.submission;
    _ = server;
    _ = @import("architectures/soft_prompt.zig");
    _ = @import("models/memorilla_qualification.zig");
    _ = @import("models/memorilla_runtime.zig");
    _ = @import("models/memorilla_research_runtime.zig");
    _ = @import("models/memorilla_span_head_runtime.zig");
    _ = @import("pipelines/memorilla_encoder.zig");
    _ = @import("server/memorilla_service.zig");
    _ = @import("server/memorilla_reader_cache.zig");
    _ = @import("server/memorilla_artifact_fence.zig");
    _ = @import("pipelines/memorilla_generation.zig");
    _ = @import("pipelines/memorilla_copy.zig");
    _ = @import("pipelines/memorilla_token_features.zig");
    _ = @import("pipelines/memorilla_span.zig");
    _ = @import("models/memorilla.zig");
    _ = @import("server/memorilla_research_service.zig");
    _ = @import("server/memorilla_hybrid_service.zig");
    _ = @import("models/memorilla_encoder_lora.zig");
    _ = @import("documents/sources.zig");
    _ = @import("extractors/gliner_span_long_executor.zig");
    _ = @import("architectures/modern_bert.zig");
    _ = @import("models/tokenizer_special_tokens.zig");
    _ = @import("hard_cancellation_watchdog.zig");
    _ = @import("models/laya.zig");
    _ = @import("finetune/laya/graph.zig");
    _ = @import("bench/antenna_encoder_timing_test.zig");
    _ = @import("finetune/modern_bert_trunk.zig");
    _ = @import("finetune/modern_bert_trunk_test.zig");
    _ = @import("models/gemmarilla_projection.zig");
    _ = @import("models/gemmarilla_checkpoint.zig");
    _ = @import("finetune/gemmarilla_full.zig");
    _ = @import("finetune/gemmarilla.zig");
    _ = @import("finetune/gemmarilla_eval.zig");
    _ = @import("finetune/gemmarilla_span.zig");
    _ = @import("finetune/gemmarilla_span_full.zig");
    _ = @import("finetune/gemmarilla_reranker.zig");
    _ = @import("finetune/gemmarilla_answer.zig");
    _ = @import("finetune/laya/objective.zig");
    _ = @import("finetune/laya/training_test.zig");
    _ = @import("finetune/laya/training_packed_test.zig");
    _ = @import("finetune/laya/fused_attention_test.zig");
    _ = @import("ops/range_attention_reference.zig");
    _ = @import("finetune/laya/data.zig");
    _ = @import("finetune/laya/job.zig");
    _ = @import("finetune/laya/evaluate.zig");
    _ = @import("pipelines/laya.zig");
    _ = @import("pipelines/laya_tree.zig");
    _ = @import("architectures/laya_trunk_cache.zig");
    _ = @import("pipelines/laya_packed_test.zig");
    _ = @import("pipelines/laya_packed_parity_test.zig");
    _ = @import("pipelines/laya_parity_test.zig");
    _ = @import("models/decider.zig");
    _ = @import("pipelines/decider.zig");
    _ = @import("pipelines/decider_prompt.zig");
    _ = @import("architectures/decider_decoder.zig");
    _ = @import("pipelines/gliner_decide_parity_test.zig");
    _ = @import("pipelines/laya_quantized_test.zig");
    _ = @import("pipelines/laya_cuda_test.zig");
    _ = @import("extractors/laya.zig");
    _ = backends;
    _ = execution_control;
    _ = sentencepiece;
    _ = hf_tokenizer;
    _ = tokenizer;
    _ = audio;
    _ = chunker;
    _ = pipelines;
    _ = @import("pipelines/gliner.zig");
    _ = @import("pipelines/gemma4_channels.zig");
    _ = extractors;
    _ = server;
    _ = executor_microbatch;
    _ = tensor_microbatch;
    _ = cache;
    _ = singleflight;
    _ = registry;
    _ = tabular;
    _ = models;
    _ = @import("models/session_contract.zig");
    _ = gguf;
    _ = runtime;
    _ = util;
    _ = ops;
    _ = io;
    _ = codecs;
    _ = compiled_artifact;
    _ = linalg;
    _ = graph;
    _ = architectures;
    _ = architectures.deberta;
    _ = architectures.embedding_gemma2;
    _ = @import("architectures/embedding_gemma2_reference.zig");
    _ = @import("pipelines/embedding_gemma2_content.zig");
    _ = architectures.deberta_graph;
    _ = @import("architectures/gliner_head.zig");
    _ = @import("architectures/gliner_head_graph.zig");
    _ = @import("ops/wasm_compute.zig");
    _ = architectures.gliner_boundary_ops;
    _ = architectures.gliner_boundary_engine;
    _ = @import("architectures/gliner/boundary_parity_test.zig");
    _ = @import("architectures/gliner/boundary_device_test.zig");
    _ = @import("architectures/gliner/boundary_engine_device_test.zig");
    _ = @import("architectures/gliner/boundary_reduced_device_test.zig");
    _ = @import("architectures/gliner/boundary_scorer_device_test.zig");
    _ = @import("architectures/gliner/boundary_family_device_test.zig");
    _ = @import("extractors/gliner_decide_1b_parity_test.zig");
    _ = @import("extractors/gliner_window_parity_test.zig");
    _ = @import("models/gliner_boundary_qualification.zig");
    _ = @import("models/gliner_decide_qualification.zig");
    _ = @import("models/gliner_specialty_qualification.zig");
    _ = @import("extractors/gliner_graph_qualification_fixtures.zig");
    _ = @import("architectures/gliner/boundary_request_device_test.zig");
    _ = @import("extractors/gliner_boundary_long_tasks_test.zig");
    _ = @import("ops/native_activation_policy_test.zig");
    _ = @import("ops/native_integer_test.zig");
    _ = @import("ops/deberta_training_attention_test.zig");
    _ = @import("ops/deberta_training_attention_source_test.zig");
    _ = @import("ops/deberta_training_attention_device_test.zig");
    _ = @import("ops/range_attention_reference.zig");
    _ = @import("ops/modernbert_training_attention_device_test.zig");
    _ = @import("ops/segment_training_attention_device_test.zig");
    _ = @import("graph/recomputed_training_test.zig");
    _ = @import("finetune/gliner/boundary_replay_bindings.zig");
    _ = @import("finetune/gliner/boundary_recomputed_graph.zig");
    _ = @import("finetune/gliner/boundary_recomputed_admission.zig");
    _ = @import("finetune/gliner/boundary_recomputed_execution.zig");
    _ = @import("ops/resident_training_ops.zig");
    _ = @import("ops/resident_training_groups.zig");
    _ = @import("ops/resident_training_metal_test.zig");
    _ = @import("ops/gliner_boundary_device_ops.zig");
    _ = @import("graph/seeded_training_test.zig");
    _ = @import("architectures/gliner/boundary_graph_test.zig");
    _ = architectures.clipclap_format;
    _ = @import("architectures/clip.zig");
    _ = @import("architectures/clap.zig");
    _ = @import("architectures/qwen2vl_vision.zig");
    _ = @import("architectures/gemma3_vision.zig");
    _ = @import("architectures/gemma3_projector.zig");
    _ = @import("pipelines/gemma3_multimodal.zig");
    _ = architectures.projector_format;
    _ = architectures.qwen3vl_plan;
    _ = architectures.qwen3vl_projector;
    _ = architectures.qwen3vl_reranker;
    _ = @import("architectures/gpt.zig");
    _ = @import("architectures/florence.zig");
    _ = @import("architectures/gemma4_runtime.zig");
    _ = @import("architectures/gemma4_projector.zig");
    _ = @import("architectures/gemma4_multimodal.zig");
    _ = @import("architectures/diffusion_gemma_session.zig");
    _ = @import("ops/cuda/video.zig");
    _ = @import("pipelines/embedding_gemma2.zig");
    _ = @import("embedding_trace.zig");
    _ = @import("pipelines/qwen_embedding_batch.zig");
    _ = @import("server/model_manager.zig");
    _ = @import("server/transcription_sessions.zig");
    _ = finetune;
    _ = finetune_cli;
    _ = run;
    _ = quantize;
    _ = client;
    _ = scraping;
    _ = native_generate;
    _ = native_a4b_pack;
    _ = native_backend_choice;
    _ = native_chat;
    _ = @import("chat_media.zig");
    _ = @import("architectures/qwen4_graph.zig");
    _ = @import("architectures/qwen4_session.zig");
    _ = @import("pipelines/resident_prompt_lookup.zig");
    _ = native_compile;
    _ = native_export;
    _ = native_quantize;
    _ = kernel_jit_profile_output;
    _ = native_quant_kernel_codegen;
    // Evidence serialization and policy tests also run without a CUDA device.
    _ = cuda_microbench;
    _ = native_export_gguf;
    _ = gliner_boundary_export;
    _ = native_export_safetensors;
    _ = native_run_artifact;
    _ = native_embed;
    _ = native_classify;
    _ = native_rerank;
    _ = native_transcribe;
    _ = native_qwen4_ops;
    _ = native_gguf_merge;
    _ = @import("architectures/qwen4_ops.zig");
    _ = @import("architectures/qwen4_nvfp4_weights.zig");
    _ = @import("architectures/qwen4_vision.zig");
    _ = native_inkling2_ops;
    _ = @import("architectures/inkling2_ops.zig");
    _ = @import("architectures/inkling2_dspark_ops.zig");
    if (build_options.enable_cuda) _ = @import("ops/cuda/bf16_rows_projection.zig");
    _ = @import("architectures/vision_encoder_ops.zig");
    _ = @import("architectures/inkling2_ops_prompt.zig");
    _ = @import("architectures/inkling2_ops_session.zig");
    _ = native_diffusiongemma_ops;
    _ = @import("architectures/diffusion_gemma_ops.zig");
    _ = native_parakeet;
    _ = @import("models/parakeet.zig");
    _ = @import("architectures/parakeet.zig");
    _ = @import("pipelines/parakeet_features.zig");
    _ = native_nemotron3_diarization;
    _ = native_transnetv2;
    _ = plan;
    _ = @import("models/transnetv2.zig");
    _ = @import("architectures/transnetv2.zig");
    _ = @import("pipelines/shot_boundaries.zig");
    _ = @import("models/nemotron3_diarization.zig");
    _ = @import("architectures/nemotron3_diarization.zig");
    _ = @import("pipelines/speaker_diarization.zig");
    _ = @import("pipelines/speaker_attribution.zig");
    _ = @import("pipelines/speaker_analysis.zig");
    _ = @import("pipelines/speaker_smoothing.zig");
    _ = @import("pipelines/live_speakers.zig");
    _ = @import("execution/nemotron3_diarization_session.zig");
    _ = @import("web/weight_pool.zig");
    _ = @import("web/diarization_api.zig");
    _ = @import("models/parakeet_nemo_names.zig");
    _ = whisper_prompt;
    _ = native_read;
    _ = @import("metal_generated_quant_stats.zig");
    _ = @import("readers/reader.zig");
    _ = @import("readers/lightonocr3.zig");
    _ = @import("readers/multistage_reader.zig");
    _ = @import("readers/multistage_metadata.zig");
    _ = @import("readers/moondream_reader.zig");
    _ = @import("pipelines/moondream.zig");
    _ = @import("pipelines/moondream_parity_test.zig");
    _ = @import("architectures/moondream.zig");
    _ = native_extract;
    _ = compare_generate;
    _ = run_options;
    _ = native_inspect;
    _ = native_compute.native;
    _ = @import("backends/decoder_gated_runtime.zig");
    if (build_options.enable_metal) {
        _ = backends.metal_kv_storage;
        _ = metal_runtime;
        _ = native_compute.metal;
    }
    if (build_options.enable_cuda) {
        _ = cuda_info;
        _ = cuda_attention_diff;
        _ = cuda_ffn_diff;
        _ = cuda_nvrtc;
        _ = native_compute.cuda;
        _ = @import("ops/cuda/families/gemma4/a4b_prepared_pack.zig");
        _ = @import("ops/cuda/kernels.zig");
        _ = @import("ops/cuda/encoder_multimodal.zig");
        // Keep focused boundary-kernel tests discoverable without relying on
        // an unrelated device test to instantiate the resident adapter.
        _ = @import("ops/cuda/resident_structured.zig");
        _ = @import("ops/resident_program_ops.zig");
    }
    _ = @import("ml");
}

test "non-device-scalar GQA attention never returns generated decode" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;

    const buffer_mod = @import("ops/cuda/buffer.zig");
    const context_mod = @import("ops/cuda/context.zig");
    const driver_mod = @import("ops/cuda/driver.zig");
    const kernels_mod = @import("ops/cuda/kernels.zig");
    const Mocks = struct {
        fn setCurrent(_: driver_mod.CUcontext) callconv(.c) driver_mod.CUresult {
            return driver_mod.CUDA_SUCCESS;
        }

        fn launchKernel(
            _: driver_mod.CUfunction,
            _: c_uint,
            _: c_uint,
            _: c_uint,
            _: c_uint,
            _: c_uint,
            _: c_uint,
            _: c_uint,
            _: driver_mod.CUstream,
            _: ?[*]?*anyopaque,
            _: ?[*]?*anyopaque,
        ) callconv(.c) driver_mod.CUresult {
            return driver_mod.CUDA_SUCCESS;
        }
    };

    const env_name = "ANTFLY_INFERENCE_CUDA_GENERATED_ATTENTION_DECODE";
    const old_value = std.c.getenv(env_name);
    const old_value_copy = if (old_value) |value| try std.testing.allocator.dupeSentinel(u8, std.mem.span(value), 0) else null;
    defer {
        if (old_value_copy) |value| {
            _ = setenv(env_name, value.ptr, 1);
            std.testing.allocator.free(value);
        } else {
            _ = unsetenv(env_name);
        }
    }
    try std.testing.expectEqual(@as(c_int, 0), setenv(env_name, "1", 1));

    const fake_function: driver_mod.CUfunction = @ptrFromInt(1);
    var module: kernels_mod.KernelModule = .{
        .gqa_attention_f32 = fake_function,
        .gqa_attention_decode_f32 = fake_function,
    };
    var ctx = context_mod.CudaContext{
        .driver = .{ .lib = undefined, .fns = undefined },
        .device = 0,
        .ctx = @ptrFromInt(1),
        .stream = @ptrFromInt(1),
        .info = .{},
    };
    ctx.driver.fns.cuCtxSetCurrent = &Mocks.setCurrent;
    ctx.driver.fns.cuLaunchKernel = &Mocks.launchKernel;

    const buffer = buffer_mod.DeviceBuffer{ .ptr = 1, .len = 256 * @sizeOf(f32) };
    const kind = try module.launchGqaAttentionF32(&ctx, &.{
        .dst = buffer,
        .q = buffer,
        .k = buffer,
        .v = buffer,
        .attn_or_mask = .{},
        .bias = .{},
        .batch = 1,
        .q_seq_len = 1,
        .kv_seq_len = 1,
        .num_heads = 1,
        .num_kv_heads = 1,
        .head_dim = 256,
        .query_position_offset = 0,
        .kv_position_offset = 0,
        .sliding_window = 0,
        .total_sequence_len = 1,
        .mask_len = 0,
        .bias_mode = 0,
    });
    try std.testing.expectEqual(kernels_mod.GqaAttentionLaunchKind.decode, kind);
    try std.testing.expect(kind != .decode_generated);
    try std.testing.expectEqual(@as(usize, 1), ctx.stats.kernel_launches);
}

test "raw CUDA attention differential surface reports output drift" {
    const reference = [_]f32{ 0.0, 1.0, -2.0, 4.0 };
    const candidate = [_]f32{ -0.0, 1.0000001, -2.0, 3.5 };
    const stats = try cuda_attention_diff.compareOutputs(&reference, &candidate);
    try std.testing.expectEqual(@as(usize, 3), stats.bitwise_mismatch_count);
    try std.testing.expectEqual(@as(usize, 0), stats.first_mismatch_index.?);
    try std.testing.expect(stats.max_abs >= 0.5);
    try std.testing.expect(stats.max_ulp > 0);
    try std.testing.expectError(error.InvalidHeadDim, cuda_attention_diff.parseConfig(&.{ "--head-dim", "128" }));
}

test "model aware media WebM response declarations" {
    if (!build_options.skip_openapi) _ = @import("server/chunk_response.zig");
}

// Keep model-family tests reachable under compile-time test filtering.
test "embeddinggemma2 declarations compile" {
    std.testing.refAllDecls(architectures.embedding_gemma2);
    std.testing.refAllDecls(embedding_decisions);
    std.testing.refAllDecls(decision_api);
    std.testing.refAllDecls(embedding_gemma2_pipeline);
    _ = @import("architectures/embedding_gemma2_media_weights.zig");
    _ = server;
}

/// Shared CLI diagnostics for the public and development inference entry points.
pub fn printMetalInfo() void {
    std.debug.print("metal build_enabled={}\n", .{build_options.enable_metal});
    if (comptime build_options.enable_metal) {
        std.debug.print("metal device_available={}\n", .{metal_runtime.metalDeviceAvailable()});
    }
}

test {
    _ = @import("architectures/inkling2_chat.zig");
    _ = @import("architectures/inkling2_moe_metal.zig");
    _ = @import("architectures/inkling2_attention_weights.zig");
    _ = @import("architectures/inkling2_attention_metal.zig");
    _ = @import("architectures/inkling2_controller_metal.zig");
    _ = @import("architectures/inkling2_endpoints_metal.zig");
    _ = @import("architectures/inkling2_residual_metal.zig");
    _ = @import("architectures/inkling2_decoder_metal.zig");
    _ = @import("architectures/inkling2_session_metal.zig");
    _ = @import("architectures/inkling2_vision_metal.zig");
}
