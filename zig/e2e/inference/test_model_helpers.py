# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import hashlib
import json
import tempfile
import threading
from types import SimpleNamespace

import pytest
import requests

from . import models
from .conftest import (
    InferenceServer,
    api as api_fixture,
    _backend_selection_diagnostic,
    _managed_model_id,
    _parse_backend_exceptions,
    _positive_timeout,
    _server_budget_args,
    capacity_retry_delay,
    retry_transient_capacity,
)
from .models import (
    DEFAULT_EXTRACTOR_MODEL,
    DEFAULT_EXTRACTOR_VARIANT,
    DEFAULT_GENERATOR_MODEL,
    DEFAULT_MULTIMODAL_GENERATOR_MODEL,
    DEFAULT_TOOL_GENERATOR_MODEL,
    _env_model_specs,
    _looks_like_model_dir,
    _model_paths,
    prefetch_test_models,
    find_local_model_path,
)
from .test_generate import (
    test_configured_generation_smoke as run_configured_generation_smoke,
)


def test_inference_server_command_selects_only_the_optimized_server(
    monkeypatch, tmp_path
):
    binary = tmp_path / "antfly-inference-http-server"
    binary.touch()
    monkeypatch.setenv("ANTFLY_BIN", "/unused/debug-antfly")
    monkeypatch.setenv("ANTFLY_INFERENCE_SERVER_BIN", str(binary))
    assert models.inference_server_command() == [str(binary)]
    assert models.inference_command() == ["/unused/debug-antfly", "inference"]
    binary.unlink()
    with pytest.raises(FileNotFoundError, match="ANTFLY_INFERENCE_SERVER_BIN"):
        models.inference_server_command()
    monkeypatch.delenv("ANTFLY_INFERENCE_SERVER_BIN")
    assert models.inference_server_command() == ["/unused/debug-antfly", "inference"]


def test_server_budget_args_default_scratch_and_explicit_override(monkeypatch):
    for suffix in (
        "PROCESS_MEMORY_BUDGET_MB",
        "HOST_BUDGET_MB",
        "BACKEND_BUDGET_MB",
        "COMBINED_BUDGET_MB",
        "KV_BUDGET_MB",
        "SCRATCH_BUDGET_MB",
    ):
        monkeypatch.delenv(f"ANTFLY_INFERENCE_{suffix}", raising=False)
    assert _server_budget_args() == ["--scratch-budget-mb", "2048"]
    monkeypatch.setenv("ANTFLY_INFERENCE_SCRATCH_BUDGET_MB", "512")
    assert _server_budget_args() == ["--scratch-budget-mb", "512"]


def test_server_budget_args_validate_and_preserve_values(monkeypatch):
    for env_name in (
        "ANTFLY_INFERENCE_BACKEND_BUDGET_MB",
        "ANTFLY_INFERENCE_COMBINED_BUDGET_MB",
        "ANTFLY_INFERENCE_KV_BUDGET_MB",
    ):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("ANTFLY_INFERENCE_HOST_BUDGET_MB", "7000")
    monkeypatch.setenv("ANTFLY_INFERENCE_PROCESS_MEMORY_BUDGET_MB", "8192")
    monkeypatch.setenv("ANTFLY_INFERENCE_SCRATCH_BUDGET_MB", "0")

    assert _server_budget_args() == [
        "--process-memory-budget-mb",
        "8192",
        "--host-budget-mb",
        "7000",
        "--scratch-budget-mb",
        "0",
    ]


def test_configured_generation_smoke_uses_exact_model_and_first_use_timeout(
    monkeypatch,
):
    model = "owner/model:gguf:Q4_0"
    monkeypatch.setenv("ANTFLY_INFERENCE_SMOKE_GENERATOR_MODEL", model)

    class Api:
        request = None

        def generate(self, messages, **kwargs):
            self.request = (messages, kwargs)
            return {
                "id": "chatcmpl-smoke",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {"role": "assistant", "content": "Hello"},
                    }
                ],
                "usage": {
                    "prompt_tokens": 1,
                    "completion_tokens": 1,
                    "total_tokens": 2,
                },
            }

    api = Api()
    run_configured_generation_smoke(api)

    assert api.request is not None
    _, kwargs = api.request
    assert kwargs["model"] == model
    assert kwargs["chat_template_kwargs"] == {"enable_thinking": False}
    assert kwargs["request_timeout"] > 0


@pytest.mark.parametrize("value", ["-1", "invalid", "1.5"])
def test_server_budget_args_reject_invalid_values(monkeypatch, value):
    monkeypatch.setenv("ANTFLY_INFERENCE_HOST_BUDGET_MB", value)
    with pytest.raises(pytest.UsageError, match="non-negative integer"):
        _server_budget_args()


def test_partial_model_directory_is_not_available(tmp_path):
    model_dir = tmp_path / "BAAI" / "bge-small-en-v1.5"
    (model_dir / "onnx").mkdir(parents=True)
    (model_dir / "config.json").write_text("{}")
    (model_dir / "onnx" / "model.onnx.part").write_bytes(b"incomplete")

    assert not _looks_like_model_dir(model_dir)


def test_completed_nested_model_payload_is_available(tmp_path):
    model_dir = tmp_path / "BAAI" / "bge-small-en-v1.5"
    (model_dir / "onnx").mkdir(parents=True)
    (model_dir / "config.json").write_text("{}")
    (model_dir / "onnx" / "model.onnx").write_bytes(b"complete")

    assert _looks_like_model_dir(model_dir)


def test_explicit_variant_uses_registry_install_path(monkeypatch, tmp_path):
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    spec = models.ModelSpec(
        name="model",
        repo="owner/model",
        task="generators",
        variant="gguf:Q4_K_M",
    )
    variant_hash = hashlib.sha256(spec.variant.encode()).hexdigest()[:16]

    # Installations live in the repository container with readable names.
    assert _model_paths(spec)[0] == tmp_path / "owner" / "model" / "gguf%3AQ4_K_M"

    # A pre-container install keeps resolving until the next pull migrates it.
    legacy = tmp_path / "owner" / f"model--antfly-{variant_hash}"
    legacy.mkdir(parents=True)
    (legacy / "model.gguf").write_bytes(b"weights")
    assert models.ensure_model(spec) == legacy


def test_model_spec_checks_receipt_before_reusing_a_case_collision(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    spec = models.ModelSpec("model", "acme/model", "generators", variant="gguf:Q4")
    primary, alternate, *_ = _model_paths(spec)
    for path, variant in ((primary, "gguf:q4"), (alternate, spec.variant)):
        path.mkdir(parents=True)
        (path / "model.gguf").write_bytes(b"gguf")
        (path / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
            json.dumps(
                {
                    "version": 2,
                    "source": {"owner": "acme", "name": "model", "variant": variant},
                    "artifacts": [{"path": "model.gguf", "size": 4}],
                }
            )
        )
        if path == primary:
            assert not models.model_available(spec)
    assert models.ensure_model(spec) == alternate


def test_install_names_match_the_registry_encoding():
    assert models.install_name("auto") == "default"
    assert models.install_name("onnx@release/v2") == "onnx@release%2Fv2"
    assert models.install_name("default") == "%64efault"
    assert models.install_name("a%b") == "a%25b"


def test_bare_model_name_prefers_the_default_installation(monkeypatch, tmp_path):
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    for install in ("gguf", "default"):
        model_dir = tmp_path / "owner" / "model" / install
        model_dir.mkdir(parents=True)
        (model_dir / "model.gguf").write_bytes(b"complete")
        (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
            json.dumps({"version": 1, "artifacts": [{"path": "model.gguf", "size": 8}]})
        )

    assert (
        find_local_model_path("owner/model") == tmp_path / "owner" / "model" / "default"
    )


def test_feature_discovery_returns_the_variant_that_supplied_the_config(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    monkeypatch.delenv("ANTFLY_INFERENCE_TOOL_MODEL", raising=False)
    assert models._request_name_for_model_path(tmp_path, tmp_path) is None
    model = tmp_path / "acme" / "model" / "gguf%3AQ4"
    model.mkdir(parents=True)
    (model / "genai_config.json").write_text(
        json.dumps({"tool_call_format": "functiongemma"})
    )
    (model / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps(
            {
                "version": 2,
                "source": {"owner": "acme", "name": "model", "variant": "gguf:Q4"},
            }
        )
    )
    assert (
        models.find_tool_model_name({"acme/model", "acme/model:gguf:Q4"})
        == "acme/model:gguf:Q4"
    )
    assert models.find_tool_model_name() == "acme/model:gguf:Q4"


def test_flat_nested_payload_keeps_model_root(monkeypatch, tmp_path):
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    repo = tmp_path / "owner" / "manual"
    (repo / "onnx").mkdir(parents=True)
    (repo / "onnx" / "model.onnx").write_bytes(b"payload")
    assert find_local_model_path("owner/manual") == repo


def test_bare_model_name_finds_completed_explicit_variant(monkeypatch, tmp_path):
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    model_dir = tmp_path / "owner" / "model--antfly-0123456789abcdef"
    model_dir.mkdir(parents=True)
    (model_dir / "model.gguf").write_bytes(b"complete")

    assert find_local_model_path("owner/model") == model_dir


def test_unsupported_framework_bin_is_not_a_completed_model(tmp_path):
    model_dir = tmp_path / "owner" / "framework-only"
    model_dir.mkdir(parents=True)
    (model_dir / "config.json").write_text("{}")
    (model_dir / "pytorch_model.bin").write_bytes(b"unsupported")

    assert not _looks_like_model_dir(model_dir)


def test_partial_file_invalidates_an_otherwise_complete_model(tmp_path):
    model_dir = tmp_path / "owner" / "interrupted"
    model_dir.mkdir(parents=True)
    (model_dir / "model.safetensors").write_bytes(b"complete")
    (model_dir / "adapter_model.safetensors.part").write_bytes(b"incomplete")

    assert not _looks_like_model_dir(model_dir)


def test_managed_download_in_progress_invalidates_completed_first_shard(tmp_path):
    model_dir = tmp_path / "owner" / "interrupted-between-files"
    model_dir.mkdir(parents=True)
    (model_dir / "model-00001-of-00002.safetensors").write_bytes(b"first")
    (model_dir / ".antfly-download-in-progress").write_text(
        '{"version":1,"state":"in_progress"}'
    )

    assert not _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_requires_every_artifact(tmp_path):
    model_dir = tmp_path / "owner" / "missing-shard"
    model_dir.mkdir(parents=True)
    (model_dir / "model-00001-of-00002.safetensors").write_bytes(b"first")
    receipt = {
        "version": 1,
        "artifacts": [
            {"path": "model-00001-of-00002.safetensors", "size": 5},
            {"path": "model-00002-of-00002.safetensors", "size": 6},
        ],
    }
    (model_dir / ".antfly-download-complete.json").write_text(json.dumps(receipt))

    assert not _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_accepts_v1_complete_artifact_set(tmp_path):
    model_dir = tmp_path / "owner" / "complete-shards"
    model_dir.mkdir(parents=True)
    (model_dir / "model-00001-of-00002.safetensors").write_bytes(b"first")
    (model_dir / "model-00002-of-00002.safetensors").write_bytes(b"second")
    receipt = {
        "version": 1,
        "artifacts": [
            {"path": "model-00001-of-00002.safetensors", "size": 5},
            {"path": "model-00002-of-00002.safetensors", "size": 6},
        ],
    }
    (model_dir / ".antfly-download-complete.json").write_text(json.dumps(receipt))

    assert _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_accepts_v2_complete_artifact_set(tmp_path):
    model_dir = tmp_path / "owner" / "complete-v2"
    model_dir.mkdir(parents=True)
    (model_dir / "model.gguf").write_bytes(b"complete")
    receipt = {
        "version": 2,
        "source": {"owner": "owner", "name": "complete-v2", "variant": "auto"},
        "artifacts": [{"path": "model.gguf", "size": 8, "sha256": None}],
    }
    (model_dir / ".antfly-download-complete.json").write_text(json.dumps(receipt))

    assert _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_rejects_unknown_version(tmp_path):
    model_dir = tmp_path / "owner" / "future-version"
    model_dir.mkdir(parents=True)
    (model_dir / "model.gguf").write_bytes(b"complete")
    receipt = {
        "version": 3,
        "artifacts": [{"path": "model.gguf", "size": 8}],
    }
    (model_dir / ".antfly-download-complete.json").write_text(json.dumps(receipt))

    assert not _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_rejects_boolean_numeric_fields(tmp_path):
    model_dir = tmp_path / "owner" / "invalid-numeric-types"
    model_dir.mkdir(parents=True)
    (model_dir / "model.onnx").write_bytes(b"x")
    receipt = {
        "version": True,
        "artifacts": [{"path": "model.onnx", "size": True}],
    }
    (model_dir / ".antfly-download-complete.json").write_text(json.dumps(receipt))

    assert not _looks_like_model_dir(model_dir)


@pytest.mark.parametrize(
    "artifact_path",
    (
        "nested//model.onnx",
        "nested/./model.onnx",
        "C:model.onnx",
        "nested\\model.onnx",
        "model\x00.onnx",
    ),
)
def test_managed_completion_receipt_rejects_runtime_unsafe_paths(
    tmp_path, artifact_path
):
    model_dir = tmp_path / "owner" / "unsafe-path"
    model_dir.mkdir(parents=True)
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps(
            {
                "version": 1,
                "artifacts": [{"path": artifact_path, "size": 1}],
            }
        )
    )

    assert not _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_rejects_duplicate_artifact_paths(tmp_path):
    model_dir = tmp_path / "owner" / "duplicate-path"
    model_dir.mkdir(parents=True)
    (model_dir / "model.onnx").write_bytes(b"x")
    artifact = {"path": "model.onnx", "size": 1}
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps({"version": 1, "artifacts": [artifact, artifact]})
    )

    assert not _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_bounds_artifact_count(monkeypatch, tmp_path):
    monkeypatch.setattr(models, "MAX_MANAGED_DOWNLOAD_ARTIFACTS", 1)
    model_dir = tmp_path / "owner" / "too-many-artifacts"
    model_dir.mkdir(parents=True)
    (model_dir / "model.onnx").write_bytes(b"x")
    (model_dir / "config.json").write_bytes(b"{}")
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps(
            {
                "version": 1,
                "artifacts": [
                    {"path": "model.onnx", "size": 1},
                    {"path": "config.json", "size": 2},
                ],
            }
        )
    )

    assert not _looks_like_model_dir(model_dir)


def test_managed_completion_receipt_limit_is_measured_in_bytes(monkeypatch, tmp_path):
    model_dir = tmp_path / "owner" / "receipt-byte-limit"
    model_dir.mkdir(parents=True)
    (model_dir / "model.onnx").write_bytes(b"x")
    serialized = json.dumps(
        {
            "version": 1,
            "artifacts": [{"path": "model.onnx", "size": 1}],
            "note": "é" * 32,
        },
        ensure_ascii=False,
    )
    assert len(serialized) < len(serialized.encode("utf-8"))
    monkeypatch.setattr(models, "MAX_MANAGED_DOWNLOAD_RECEIPT_BYTES", len(serialized))
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        serialized, encoding="utf-8"
    )

    assert not _looks_like_model_dir(model_dir)


def test_reader_environment_override_preserves_curated_variant(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_FLORENCE_MODEL", "antflydb/florence-2-base")

    specs = _env_model_specs()
    florence = next(spec for spec in specs if spec.repo == "antflydb/florence-2-base")

    assert florence.pull_ref == "hf:antflydb/florence-2-base:gguf:Q4_K"


def test_default_extractor_uses_complete_antfly_gguf_bundle(tmp_path):
    spec = models.spec_for_name(DEFAULT_EXTRACTOR_MODEL, "extractors")
    assert spec is not None
    assert spec.variant == DEFAULT_EXTRACTOR_VARIANT
    assert spec.pull_ref == "hf:antflydb/gliner2-base-v1:gguf:Q4_K"
    assert models.DEFAULT_MODEL_BY_PATH["/ai/v1/extract"] == (
        DEFAULT_EXTRACTOR_MODEL,
        "extractors",
    )

    model_dir = tmp_path / DEFAULT_EXTRACTOR_MODEL
    model_dir.mkdir(parents=True)
    encoder = model_dir / "gliner2-encoder.Q4_K.gguf"
    head = model_dir / "gliner2-head.Q4_K.gguf"
    encoder.write_bytes(b"encoder")

    partial = models._probe_model_dir(model_dir)
    assert partial is not None
    assert not models._model_satisfies_spec(partial, spec)

    head.write_bytes(b"head")
    complete = models._probe_model_dir(model_dir)
    assert complete is not None
    assert models._model_satisfies_spec(complete, spec)


def test_generator_environment_override_preserves_curated_variant(monkeypatch):
    monkeypatch.setenv(
        "ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", "ggml-org/gemma-4-e2b-it-gguf"
    )

    specs = _env_model_specs()
    gemma = next(spec for spec in specs if spec.repo == "ggml-org/gemma-4-e2b-it-gguf")

    assert gemma.pull_ref == "hf:ggml-org/gemma-4-e2b-it-gguf:gguf:Q4_0"

    monkeypatch.setenv(
        "ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", "unsloth/Qwen3-1.7B-GGUF"
    )
    specs = _env_model_specs()
    qwen = next(spec for spec in specs if spec.repo == "unsloth/Qwen3-1.7B-GGUF")
    assert qwen.pull_ref == "hf:unsloth/Qwen3-1.7B-GGUF:gguf:Q4_K_M"


def test_draft_generator_environment_override_is_bootstrapped(monkeypatch):
    for env_name in (*models.GENERATOR_ENV_VARS, *models.READER_ENV_VARS):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("ANTFLY_INFERENCE_DRAFT_MODEL", "unsloth/Qwen3-1.7B-GGUF")

    specs = _env_model_specs()

    assert [spec.repo for spec in specs] == ["unsloth/Qwen3-1.7B-GGUF"]
    assert specs[0].pull_ref == "hf:unsloth/Qwen3-1.7B-GGUF:gguf:Q4_K_M"


def test_generation_defaults_share_one_model():
    assert DEFAULT_GENERATOR_MODEL == DEFAULT_TOOL_GENERATOR_MODEL
    assert DEFAULT_GENERATOR_MODEL == DEFAULT_MULTIMODAL_GENERATOR_MODEL


def test_targeted_multimodal_generator_gate(monkeypatch):
    monkeypatch.delenv("RUN_LARGE_MODEL_TESTS", raising=False)
    monkeypatch.delenv("RUN_MULTIMODAL_GENERATOR_TESTS", raising=False)
    assert not models.run_multimodal_generator_tests()

    monkeypatch.setenv("RUN_MULTIMODAL_GENERATOR_TESTS", "1")
    assert models.run_multimodal_generator_tests()

    monkeypatch.setenv("RUN_MULTIMODAL_GENERATOR_TESTS", "false")
    monkeypatch.setenv("RUN_LARGE_MODEL_TESTS", "1")
    assert models.run_multimodal_generator_tests()


def test_targeted_clipclap_contract_gate(monkeypatch):
    monkeypatch.delenv("RUN_LARGE_MODEL_TESTS", raising=False)
    monkeypatch.delenv("RUN_CLIPCLAP_CONTRACT_TESTS", raising=False)
    assert not models.run_clipclap_contract_tests()

    monkeypatch.setenv("RUN_CLIPCLAP_CONTRACT_TESTS", "1")
    assert models.run_clipclap_contract_tests()

    monkeypatch.setenv("RUN_CLIPCLAP_CONTRACT_TESTS", "false")
    monkeypatch.setenv("RUN_LARGE_MODEL_TESTS", "1")
    assert models.run_clipclap_contract_tests()


def test_multimodal_model_selection_uses_shared_gemma_default(monkeypatch, tmp_path):
    monkeypatch.delenv("ANTFLY_INFERENCE_MULTIMODAL_GENERATOR_MODEL", raising=False)
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    model_dir = tmp_path / DEFAULT_GENERATOR_MODEL
    model_dir.mkdir(parents=True)
    (model_dir / "config.json").write_text(
        json.dumps(
            {
                "architectures": ["Gemma4ForConditionalGeneration"],
                "vision_config": {},
            }
        )
    )

    assert (
        models.find_multimodal_generator_model_name({DEFAULT_GENERATOR_MODEL})
        == DEFAULT_GENERATOR_MODEL
    )


def test_model_selection_returns_advertised_managed_variant(monkeypatch, tmp_path):
    monkeypatch.delenv("ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", raising=False)
    monkeypatch.delenv("ANTFLY_INFERENCE_TOOL_MODEL", raising=False)
    monkeypatch.delenv("ANTFLY_INFERENCE_MULTIMODAL_GENERATOR_MODEL", raising=False)
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))

    spec = models.spec_for_name(DEFAULT_GENERATOR_MODEL, "generators")
    assert spec is not None
    model_dir = models._model_paths(spec)[0]
    model_dir.mkdir(parents=True)
    (model_dir / "config.json").write_text(
        json.dumps(
            {
                "architectures": ["Gemma4ForConditionalGeneration"],
                "vision_config": {},
            }
        )
    )
    (model_dir / "genai_config.json").write_text(
        json.dumps({"tool_call_format": "functiongemma"})
    )
    advertised = {spec.listing_name}

    assert models.default_generator_model_name(advertised) == spec.listing_name
    monkeypatch.setenv(
        "ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", DEFAULT_GENERATOR_MODEL
    )
    assert models.default_generator_model_name(advertised) == spec.listing_name
    assert models.find_tool_model_name(advertised) == spec.listing_name
    assert models.find_multimodal_generator_model_name(advertised) == spec.listing_name


def test_explicit_large_generator_is_bootstrapped(monkeypatch):
    for env_name in (*models.GENERATOR_ENV_VARS, *models.READER_ENV_VARS):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    monkeypatch.setenv(
        "ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", DEFAULT_GENERATOR_MODEL
    )
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models([("test_chat.py", None), ("test_generate.py", None)])
    assert [spec.repo for spec in pulled] == [DEFAULT_GENERATOR_MODEL]
    assert pulled[0].pull_ref == "hf:ggml-org/gemma-4-e2b-it-gguf:gguf:Q4_0"
    assert pulled[0].projector == "Q8_0"


def test_gemma_pull_repairs_managed_cache_missing_q8_projector(monkeypatch, tmp_path):
    spec = models.spec_for_name(DEFAULT_GENERATOR_MODEL, "generators")
    assert spec is not None
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    monkeypatch.setattr(models, "inference_command", lambda: ["antfly", "inference"])

    model_dir = tmp_path / DEFAULT_GENERATOR_MODEL
    model_dir.mkdir(parents=True)
    decoder = model_dir / "gemma-4-e2b-it-Q4_0.gguf"
    decoder.write_bytes(b"decoder")
    completion_path = model_dir / models.MANAGED_DOWNLOAD_COMPLETE
    completion_path.write_text(
        json.dumps(
            {
                "version": 1,
                "artifacts": [{"path": decoder.name, "size": decoder.stat().st_size}],
            }
        )
    )

    calls: list[list[str]] = []

    def repair(command, **_kwargs):
        calls.append(command)
        projector = model_dir / "mmproj-gemma-4-e2b-it-Q8_0.gguf"
        projector.write_bytes(b"projector")
        completion_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "artifacts": [
                        {"path": decoder.name, "size": decoder.stat().st_size},
                        {
                            "path": projector.name,
                            "size": projector.stat().st_size,
                        },
                    ],
                }
            )
        )
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(
        models.subprocess,
        "run",
        repair,
    )

    assert not models.model_available(spec)
    assert models.ensure_model(spec) == model_dir

    assert calls
    projector_index = calls[0].index("--projector")
    assert calls[0][projector_index + 1] == "Q8_0"
    assert models.model_available(spec)


def test_gemma_matching_managed_projector_skips_pull(monkeypatch, tmp_path):
    spec = models.spec_for_name(DEFAULT_GENERATOR_MODEL, "generators")
    assert spec is not None
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))

    model_dir = tmp_path / DEFAULT_GENERATOR_MODEL
    model_dir.mkdir(parents=True)
    decoder = model_dir / "gemma-4-e2b-it-Q4_0.gguf"
    projector = model_dir / "nested" / "mmproj-gemma-4-e2b-it-Q8_0.gguf"
    projector.parent.mkdir()
    decoder.write_bytes(b"decoder")
    projector.write_bytes(b"projector")
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps(
            {
                "version": 1,
                "artifacts": [
                    {"path": decoder.name, "size": decoder.stat().st_size},
                    {
                        "path": projector.relative_to(model_dir).as_posix(),
                        "size": projector.stat().st_size,
                    },
                ],
            }
        )
    )
    monkeypatch.setattr(
        models.subprocess,
        "run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("complete model must not be pulled again")
        ),
    )

    assert models.model_available(spec)
    assert models.ensure_model(spec) == model_dir


def test_managed_model_probe_validates_receipt_once(monkeypatch, tmp_path):
    spec = models.spec_for_name(DEFAULT_GENERATOR_MODEL, "generators")
    assert spec is not None
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))

    model_dir = tmp_path / DEFAULT_GENERATOR_MODEL
    model_dir.mkdir(parents=True)
    decoder = model_dir / "gemma-4-e2b-it-Q4_0.gguf"
    projector = model_dir / "mmproj-gemma-4-e2b-it-Q8_0.gguf"
    decoder.write_bytes(b"decoder")
    projector.write_bytes(b"projector")
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps(
            {
                "version": 1,
                "artifacts": [
                    {"path": decoder.name, "size": decoder.stat().st_size},
                    {"path": projector.name, "size": projector.stat().st_size},
                ],
            }
        )
    )

    validations = 0
    validate = models._validated_managed_artifacts

    def count_validations(path, spec=None):
        nonlocal validations
        validations += 1
        return validate(path, spec)

    monkeypatch.setattr(models, "_validated_managed_artifacts", count_validations)

    assert models.model_available(spec)
    assert validations == 1


def test_projector_filename_matching_mirrors_runtime_case_contract():
    assert models._is_projector_gguf("nested/mmproj-model-Q8_0.gguf")
    assert not models._is_projector_gguf("nested/MMPROJ-model-Q8_0.gguf")
    assert not models._is_projector_gguf("nested/mmproj-model-Q8_0.GGUF")


def test_gemma_wrong_projector_quant_does_not_satisfy_spec(monkeypatch, tmp_path):
    spec = models.spec_for_name(DEFAULT_GENERATOR_MODEL, "generators")
    assert spec is not None
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))

    model_dir = tmp_path / DEFAULT_GENERATOR_MODEL
    model_dir.mkdir(parents=True)
    decoder = model_dir / "gemma-4-e2b-it-Q4_0.gguf"
    projector = model_dir / "mmproj-gemma-4-e2b-it-BF16.gguf"
    decoder.write_bytes(b"decoder")
    projector.write_bytes(b"projector")
    (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
        json.dumps(
            {
                "version": 1,
                "artifacts": [
                    {"path": decoder.name, "size": decoder.stat().st_size},
                    {"path": projector.name, "size": projector.stat().st_size},
                ],
            }
        )
    )

    assert not models.model_available(spec)


def test_gemma_pull_fails_closed_when_requested_projector_is_not_published(
    monkeypatch, tmp_path
):
    spec = models.spec_for_name(DEFAULT_GENERATOR_MODEL, "generators")
    assert spec is not None
    monkeypatch.setenv("ANTFLY_INFERENCE_MODELS_DIR", str(tmp_path))
    monkeypatch.setattr(models, "inference_command", lambda: ["antfly", "inference"])

    model_dir = tmp_path / DEFAULT_GENERATOR_MODEL

    def incomplete_pull(*_args, **_kwargs):
        model_dir.mkdir(parents=True)
        decoder = model_dir / "gemma-4-e2b-it-Q4_0.gguf"
        decoder.write_bytes(b"decoder")
        (model_dir / models.MANAGED_DOWNLOAD_COMPLETE).write_text(
            json.dumps(
                {
                    "version": 1,
                    "artifacts": [
                        {"path": decoder.name, "size": decoder.stat().st_size}
                    ],
                }
            )
        )
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(models.subprocess, "run", incomplete_pull)

    with pytest.raises(RuntimeError, match="missing projector Q8_0"):
        models.ensure_model(spec)


def _response(status: int, body: dict) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response.headers["content-type"] = "application/json"
    response._content = json.dumps(body).encode()
    return response


def test_capacity_retry_requires_explicit_retry_contract():
    retryable = _response(
        503,
        {
            "error": "MODEL_RESOURCE_BUSY",
            "retryable": True,
            "retry_after_ms": 1250,
        },
    )
    assert capacity_retry_delay(retryable, 0.25) == 1.25
    assert (
        capacity_retry_delay(_response(503, {"error": "MODEL_RESOURCE_BUSY"}), 0.25)
        is None
    )
    assert capacity_retry_delay(_response(500, {"retryable": True}), 0.25) is None


def test_capacity_retry_uses_header_fallback_and_sanitizes_delay():
    retryable = _response(
        503,
        {"error": "MODEL_RESOURCE_BUSY", "retryable": True},
    )
    retryable.headers["Retry-After"] = "2"
    assert capacity_retry_delay(retryable, 0.25) == 2

    retryable._content = json.dumps(
        {
            "error": "MODEL_RESOURCE_BUSY",
            "retryable": True,
            "retry_after_ms": float("nan"),
        }
    ).encode()
    assert capacity_retry_delay(retryable, 0.25) == 0.25


def test_capacity_retry_closes_rejection_and_replays_after_delay():
    busy = _response(
        503,
        {"error": "MODEL_RESOURCE_BUSY", "retryable": True, "retry_after_ms": 1000},
    )
    success = _response(200, {"ok": True})
    now = [10.0]
    sends = []

    def sleep(delay):
        now[0] += delay

    result = retry_transient_capacity(
        busy,
        lambda: sends.append(True) or success,
        timeout=5,
        clock=lambda: now[0],
        sleeper=sleep,
    )

    assert result is success
    assert sends == [True]
    assert busy.raw is None or busy._content_consumed
    assert now[0] == 11.0


def test_capacity_retry_preserves_last_response_at_deadline():
    busy = _response(
        503,
        {"error": "MODEL_RESOURCE_BUSY", "retryable": True, "retry_after_ms": 1000},
    )
    result = retry_transient_capacity(
        busy,
        lambda: (_ for _ in ()).throw(AssertionError("must not replay")),
        timeout=0.5,
        clock=lambda: 1.0,
        sleeper=lambda _delay: None,
    )
    assert result is busy


def test_capacity_retry_bounds_attempts_under_zero_delay():
    responses = [
        _response(
            503,
            {"error": "MODEL_RESOURCE_BUSY", "retryable": True, "retry_after_ms": 0},
        )
        for _ in range(4)
    ]
    sends = []
    result = retry_transient_capacity(
        responses[0],
        lambda: sends.append(True) or responses[len(sends)],
        timeout=30,
        max_attempts=2,
        clock=lambda: 0,
        sleeper=lambda _delay: None,
    )
    assert result is responses[2]
    assert len(sends) == 2


def test_positive_timeout_uses_default_and_explicit_value(monkeypatch):
    monkeypatch.delenv("ANTFLY_TEST_TIMEOUT", raising=False)
    assert _positive_timeout("ANTFLY_TEST_TIMEOUT", 30.0) == 30.0

    monkeypatch.setenv("ANTFLY_TEST_TIMEOUT", "12.5")
    assert _positive_timeout("ANTFLY_TEST_TIMEOUT", 30.0) == 12.5


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "-inf", "invalid"])
def test_positive_timeout_rejects_invalid_values(monkeypatch, value):
    monkeypatch.setenv("ANTFLY_TEST_TIMEOUT", value)
    with pytest.raises(ValueError, match="ANTFLY_TEST_TIMEOUT"):
        _positive_timeout("ANTFLY_TEST_TIMEOUT", 30.0)


def test_live_server_tail_read_does_not_move_shared_output_offset():
    server = InferenceServer.__new__(InferenceServer)
    server.output = tempfile.TemporaryFile(mode="w+b")
    try:
        server.output.write(b"prefix\nactionable backend error\n")
        server.output.seek(3)
        position = server.output.tell()

        assert "actionable backend error" in server.read_output()
        assert server.output.tell() == position
    finally:
        server.output.close()


def test_server_output_backend_scan_searches_full_capture_without_moving_offset(
    tmp_path,
):
    server = InferenceServer.__new__(InferenceServer)
    server.output = tempfile.TemporaryFile(mode="w+b")
    server.proc = SimpleNamespace(poll=lambda: 0)
    models_path = tmp_path / "models"
    cuda_model = models_path / "owner" / "cuda-model--antfly-12345678"
    native_model = models_path / "owner" / "cpu-model--antfly-abcdef12"
    try:
        server.output.write(f"selected backend cuda for {cuda_model}\n".encode())
        server.output.write(b"x" * (70 * 1024))
        server.output.write(f"selected backend native for {native_model}\n".encode())
        server.output.seek(7)
        position = server.output.tell()

        assert server.output_contains(f"selected backend cuda for {cuda_model}")
        assert not server.output_contains("selected backend metal for model")
        selections = server.backend_selections({"cuda", "metal", "native"})
        assert selections == {
            ("cuda", str(cuda_model)),
            ("native", str(native_model)),
        }
        assert (
            _managed_model_id(str(native_model), str(models_path)) == "owner/cpu-model"
        )
        assert (
            _backend_selection_diagnostic(
                selections,
                "cuda",
                {("owner/cpu-model", "native")},
                str(models_path),
            )
            is None
        )
        assert server.output.tell() == position
    finally:
        server.output.close()


def test_backend_selection_policy_rejects_unexpected_and_stale_exceptions(tmp_path):
    models_path = tmp_path / "models"
    cuda_model = models_path / "owner" / "cuda-model--antfly-12345678"
    native_model = models_path / "owner" / "cpu-model--antfly-abcdef12"
    selections = {("cuda", str(cuda_model)), ("native", str(native_model))}

    assert "disallowed selections" in _backend_selection_diagnostic(
        selections, "cuda", set(), str(models_path)
    )
    assert "unused exceptions" in _backend_selection_diagnostic(
        {("cuda", str(cuda_model))},
        "cuda",
        {("owner/cpu-model", "native")},
        str(models_path),
    )


def test_backend_exception_parser_is_exact_and_validated():
    supported = {"cuda", "native"}
    assert _parse_backend_exceptions(
        "owner/whisper=native, owner/sparse=native", supported
    ) == {("owner/whisper", "native"), ("owner/sparse", "native")}

    with pytest.raises(pytest.UsageError, match="owner/model=backend"):
        _parse_backend_exceptions("owner/whisper", supported)
    with pytest.raises(pytest.UsageError, match="must use owner/model"):
        _parse_backend_exceptions("whisper=native", supported)
    with pytest.raises(pytest.UsageError, match="must be one of"):
        _parse_backend_exceptions("owner/whisper=metal", supported)
    with pytest.raises(pytest.UsageError, match="duplicate"):
        _parse_backend_exceptions(
            "owner/whisper=native,owner/whisper=native", supported
        )


def test_live_server_http_diagnostic_is_reported_once(capsys):
    server = InferenceServer.__new__(InferenceServer)
    server.output = tempfile.TemporaryFile(mode="w+b")
    server.output.write(b"backend failed to load tensor\n")
    server.proc = SimpleNamespace(poll=lambda: None)
    server.http_failure_reported = False
    server._diagnostic_lock = threading.Lock()
    try:
        server.report_http_failure_once()
        server.report_http_failure_once()
        captured = capsys.readouterr()
        assert captured.err.count("backend failed to load tensor") == 1
        assert "still running" in captured.err
    finally:
        server.output.close()


def test_live_server_request_failure_includes_endpoint_and_output_tail():
    server = InferenceServer.__new__(InferenceServer)
    server.output = tempfile.TemporaryFile(mode="w+b")
    server.output.write(b"model initialization still running\n")
    server.proc = SimpleNamespace(poll=lambda: None)
    try:
        diagnostic = server.request_failure_diagnostic(
            "post",
            "/ai/v1/generate",
            requests.ReadTimeout("read timed out after 300 seconds"),
        )
        assert "POST /ai/v1/generate" in diagnostic
        assert "read timed out after 300 seconds" in diagnostic
        assert "still running" in diagnostic
        assert "model initialization still running" in diagnostic
    finally:
        server.output.close()


def test_diarization_missing_dependency_pulls_speaker_model(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    pulled = []
    monkeypatch.setattr(models, "ensure_model", lambda spec: pulled.append(spec))
    response = requests.Response()
    response.status_code = 422
    response.headers["content-type"] = "application/json"
    response._content = b'{"error":"SPEAKER_MODEL_UNAVAILABLE"}'
    payload = {
        "model": "openai/whisper-tiny",
        "audio": "AAAA",
        "audio_options": {"diarization": True},
    }
    assert models.maybe_pull_missing_model("/ai/v1/read", payload, response)
    assert pulled == [models.SPEAKER_MODEL]
    assert not models.maybe_pull_missing_model(
        "/ai/v1/read", {"model": "openai/whisper-tiny"}, response
    )
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "0")
    assert not models.maybe_pull_missing_model("/ai/v1/read", payload, response)
    assert pulled == [models.SPEAKER_MODEL]


def test_model_listing_is_passive_even_when_downloads_are_enabled(monkeypatch):
    from unittest.mock import Mock

    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")

    def forbidden(*args, **kwargs):
        pytest.fail("model discovery must not provision weights")

    monkeypatch.setattr(models, "ensure_model", forbidden)
    session = Mock(headers={})
    response = session.get.return_value
    response.status_code = 200
    response.json.return_value = {
        category: {} for category in models.DEFAULT_E2E_MODELS
    }
    monkeypatch.setattr(requests, "Session", lambda: session)
    fixture = api_fixture.__wrapped__("http://passive-model-listing.test")
    client = next(fixture)
    assert client.models() == response.json.return_value
    assert session.get.call_count == 1
    with pytest.raises(StopIteration):
        next(fixture)
    session.close.assert_called_once()


def test_model_provisioning_follows_selected_family_and_affinity(monkeypatch):
    for name in (*models.GENERATOR_ENV_VARS, *models.READER_ENV_VARS):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    monkeypatch.setenv(
        "ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", DEFAULT_GENERATOR_MODEL
    )
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models([("test_read.py", "generator"), ("test_chat.py", None)])
    assert [s.task for s in pulled] == ["generators"]
    pulled.clear()
    prefetch_test_models([("test_transcribe.py", None), ("test_dictate.py", None)])
    assert [s.task for s in pulled] == ["transcribers"]
    pulled.clear()
    prefetch_test_models([("test_models.py", "eviction")])
    assert pulled == []
    pulled.clear()
    prefetch_test_models([("test_model_helpers.py", None)])
    assert pulled == []


@pytest.mark.parametrize("enabled", [False, True])
def test_eviction_provisions_its_concrete_pair_without_dense_defaults(
    monkeypatch, enabled
):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    monkeypatch.setattr(models, "run_large_model_tests", lambda: False)
    monkeypatch.setattr(models, "run_clipclap_contract_tests", lambda: enabled)
    monkeypatch.setattr(models, "model_available", lambda spec: False)
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models(
        [("test_models.py", "eviction")],
        required_model_groups=(("antflydb/clipclap", "antflydb/florence-2-base"),),
    )
    assert [s.repo for s in pulled] == (
        ["antflydb/clipclap", "antflydb/florence-2-base"] if enabled else []
    )


def test_sparse_only_selection_does_not_provision_dense_embeddings(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    sparse = "sparse-encoder-testing/splade-bert-tiny-nq-onnx"
    prefetch_test_models(
        [("test_sparse_embed.py", None)], required_model_groups=((sparse, sparse),)
    )
    assert [s.repo for s in pulled] == [sparse]


def test_structural_catalog_checks_do_not_provision_weights(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models([("test_models.py", None)])
    assert pulled == []


def test_unknown_required_model_fails_before_provisioning(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    with pytest.raises(ValueError, match="Unknown required E2E model"):
        prefetch_test_models(
            [("test_embed.py", None)], required_model_groups=(("typo/model",),)
        )
    assert pulled == []


def test_provisioning_reports_model_setup_separately_from_requests(
    monkeypatch, tmp_path
):
    import json

    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    monkeypatch.setenv("ANTFLY_INFERENCE_REPORT_DIR", str(tmp_path))
    monkeypatch.setattr(models, "ensure_model", lambda spec: None)
    prefetch_test_models([], required_model_groups=((models.DEFAULT_EXTRACTOR_MODEL,),))
    records = [
        json.loads(line)
        for line in (tmp_path / "model-provisioning.jsonl").read_text().splitlines()
    ]
    assert len(records) == 1
    assert records[0]["model"] == models.DEFAULT_EXTRACTOR_MODEL
    assert records[0]["phase"] == "provision"
    assert records[0]["seconds"] >= 0


def test_cached_gated_prerequisite_allows_its_group_without_downloading_it(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    monkeypatch.setattr(models, "run_large_model_tests", lambda: False)
    monkeypatch.setattr(models, "run_clipclap_contract_tests", lambda: False)
    monkeypatch.setattr(
        models, "model_available", lambda spec: spec.repo == "antflydb/clipclap"
    )
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models(
        [], required_model_groups=(("antflydb/clipclap", "antflydb/florence-2-base"),)
    )
    assert [s.repo for s in pulled] == ["antflydb/florence-2-base"]


def test_required_model_identifiers_use_the_curated_case_insensitive_identity(
    monkeypatch,
):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models(
        [],
        required_model_groups=((" BAAI/bge-small-en-v1.5 ", "baai/bge-small-en-v1.5"),),
    )
    assert pulled == [models.EMBEDDER_MODELS[0]]


def test_concrete_dependencies_replace_family_defaults_and_keep_markers_together():
    from types import SimpleNamespace as S
    from .conftest import _model_provision_plan

    def item(file, *groups):
        return S(
            path=file,
            iter_markers=lambda name: [S(args=g) for g in groups],
            get_closest_marker=lambda name: None,
        )

    selected, groups = _model_provision_plan(
        [
            item(
                "test_embed.py", ("antflydb/clipclap",), ("antflydb/florence-2-base",)
            ),
            item("test_chat.py"),
        ]
    )
    assert selected == [("test_chat.py", None)]
    assert groups == (("antflydb/clipclap", "antflydb/florence-2-base"),)


def test_concrete_large_dependency_honors_explicit_model_selection(monkeypatch):
    monkeypatch.setenv("ANTFLY_INFERENCE_DOWNLOAD", "1")
    monkeypatch.setenv(
        "ANTFLY_INFERENCE_DEFAULT_GENERATOR_MODEL", DEFAULT_GENERATOR_MODEL
    )
    monkeypatch.setattr(models, "run_large_model_tests", lambda: False)
    pulled = []
    monkeypatch.setattr(models, "ensure_model", pulled.append)
    prefetch_test_models([], required_model_groups=((DEFAULT_GENERATOR_MODEL,),))
    assert [s.repo for s in pulled] == [DEFAULT_GENERATOR_MODEL]
