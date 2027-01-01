from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import Factory as _attrs_factory
from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_generate_request_cache_dtype import InferenceGenerateRequestCacheDtype
from ..models.inference_generate_request_compiled_target import InferenceGenerateRequestCompiledTarget
from ..models.inference_generate_request_mode import InferenceGenerateRequestMode
from ..models.inference_generate_request_speculation_calibration import InferenceGenerateRequestSpeculationCalibration
from ..models.inference_generate_request_speculation_policy import InferenceGenerateRequestSpeculationPolicy
from ..models.inference_model_backend import InferenceModelBackend
from ..models.inference_tool_choice_type_0 import InferenceToolChoiceType0
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_chat_message import InferenceChatMessage
    from ..models.inference_context_management import InferenceContextManagement
    from ..models.inference_generate_chat_template_kwargs import InferenceGenerateChatTemplateKwargs
    from ..models.inference_generate_response_format import InferenceGenerateResponseFormat
    from ..models.inference_generate_stream_options import InferenceGenerateStreamOptions
    from ..models.inference_kv_cache_policy import InferenceKvCachePolicy
    from ..models.inference_memory_module_options import InferenceMemoryModuleOptions
    from ..models.inference_tool import InferenceTool
    from ..models.inference_tool_choice_type_1 import InferenceToolChoiceType1


T = TypeVar("T", bound="InferenceGenerateRequest")


@_attrs_define
class InferenceGenerateRequest:
    """
    Attributes:
        model (str): Name of the generator model from models_dir/generators/ Example: google/gemma-4-E2B-it-
            qat-q4_0-gguf.
        messages (list[InferenceChatMessage]): Conversation messages (OpenAI-compatible format). When
            `context_management.checkpoint` is supplied, this array is the active suffix;
            the archived prefix represented by the checkpoint is not resent.
        memory_module (InferenceMemoryModuleOptions | Unset): Select a trained checkpoint and the installed embedder it
            was trained with.
            The outer model selects the compatible generator. Supply exactly one user
            message containing the question, with no tools, streaming, or sampling.
            Supply text on every passage or none, and embeddings on every passage or
            none. Stored vectors require their exact encoder execution identity.
            Span reads require the original texts in the same order.
        logprobs (bool | Unset): Return actual token log-probabilities for non-streaming native grammar decoding.
            Incompatible routes reject the request. Default: False.
        top_logprobs (int | Unset): Bounded alternatives per decoded token; retained evidence also has a hard byte
            ceiling. Default: 64.
        max_tokens (int | Unset): Maximum tokens to generate Default: 256. Example: 256.
        temperature (float | Unset): Sampling temperature (0.0 = deterministic, higher = more random) Default: 0.0.
            Example: 0.7.
        top_p (float | Unset): Nucleus sampling probability Default: 0.0.
        top_k (int | Unset): Top-k sampling (inference extension, not in OpenAI API) Default: 0.
        stream (bool | Unset): If true, partial message deltas will be sent as SSE events Default: False.
        stream_options (InferenceGenerateStreamOptions | Unset): Options that apply only to streamed generation
            responses.
        chat_template_kwargs (InferenceGenerateChatTemplateKwargs | Unset): Typed options passed to the model's chat
            template.
        ignore_eos (bool | Unset): inference-native benchmarking and controlled-generation extension. When true,
            generation
            does not stop on the model's end-of-sequence token and continues until another stop
            condition, such as `max_tokens`, is reached. Omitted or false preserves normal EOS handling.
             Default: False.
        tools (list[InferenceTool] | Unset): List of tools (functions) the model can call.
            Only supported by models with tool_call_format configured.
        min_p (float | Unset): Min-p sampling threshold. Filters tokens where p < min_p * max_p. Simpler alternative to
            top_p. Default: 0.0.
        repetition_penalty (float | Unset): Repetition penalty factor applied to previously generated tokens (1.0 =
            disabled, >1.0 penalizes, <1.0 encourages) Default: 1.0.
        frequency_penalty (float | Unset): Additive penalty based on token frequency in context (logit -=
            frequency_penalty * count) Default: 0.0.
        presence_penalty (float | Unset): Additive penalty for tokens that appeared at all in context (logit -=
            presence_penalty if count > 0) Default: 0.0.
        response_format (InferenceGenerateResponseFormat | Unset):
        grammar (str | Unset): inference-native grammar override. When set, this takes precedence over
            `response_format`.
            Grammar-constrained decoding is currently native-backend only.
        draft_model (str | Unset): inference-native speculative decoding extension. Path or model identifier for a
            smaller draft model.
        speculative_k (int | Unset): inference-native speculative decoding extension. Number of draft tokens proposed
            per verification round.
        speculation_policy (InferenceGenerateRequestSpeculationPolicy | Unset): inference-native speculative decoding
            policy: `auto`, `force`, or `off`.
            Defaults to `auto` when a draft model is requested.
        speculation_calibration (InferenceGenerateRequestSpeculationCalibration | Unset): inference-native speculative
            decoding calibration state: `none`, `probe`, or `positive`.
            Defaults to `probe` for `auto` draft requests so they are measured instead of silently disabled,
            and to `none` for `force` or `off`.
        cache_dtype (InferenceGenerateRequestCacheDtype | Unset): inference-native KV cache quantization format. Lower
            precision reduces memory usage but may
            affect generation quality. Default auto-selects based on backend (f16 for GPU, f32 for CPU).
        cache_compaction_ratio (float | Unset): inference-native KV cache compaction ratio applied after prefill via
            Attention Matching.
            Selects a subset of keys and fits new values via OLS to preserve attention behavior.
            0.02 = 50x compression, 0.1 = 10x, 0.5 = 2x. Null/omitted = no compaction.
            The resident HTTP server currently rejects non-null values with `UNSUPPORTED_FEATURE`;
            device-backed compaction is not yet supported.
        context_management (InferenceContextManagement | Unset):
        kv_cache (InferenceKvCachePolicy | Unset):
        prompt_cache_key (str | Unset): inference-native prompt prefix cache namespace key. Requests with the same key
            can
            reuse matching prompt-prefix KV on the same node. Required to enable prompt caching;
            requests without a key are never cached.
        prompt_cache (bool | Unset): inference-native prompt prefix cache control. False bypasses prompt cache for this
            request.
            On Metal, an eligible cache request stays on the eager paged-attention path instead of
            automatically selecting whole-model compiled execution. Explicit `mode: compiled` is
            rejected while prompt caching is active.
        backend (InferenceModelBackend | Unset): Optional backend preference for model loading or request execution.
            `auto` keeps the node default behavior.
            `xla` selects the PJRT/XLA backend and may require a PJRT plugin path via
            `ANTFLY_INFERENCE_XLA_PLUGIN`, `ANTFLY_INFERENCE_PJRT_PLUGIN`,
            `PJRT_PLUGIN_PATH`, or `PJRT_PLUGIN`.
            `webgpu` selects the Wasm/WebGPU backend in Wasm builds; pair it with
            `mode: "compiled"` on generation requests to request WebGPU graph partition execution.
        mode (InferenceGenerateRequestMode | Unset): inference-native graph execution mode. `eager` keeps the direct
            runtime path when possible.
            `compiled` runs inference graph planning, partitioning, and backend executor attachment.
        compiled_target (InferenceGenerateRequestCompiledTarget | Unset): inference-native compiled graph target.
            `partitioned` attaches compiled executors to eligible
            graph partitions. `whole-model` requests a compiled backend only when it can own the full
            traced graph shape.
        tool_choice (InferenceToolChoiceType0 | InferenceToolChoiceType1 | Unset): Controls how the model uses tools.
            Options:
            - "auto": Model decides whether to call a tool (default)
            - "none": Model will not call any tools
            - "required": Model must call at least one tool
            - object: Force a specific function to be called
        reasoning_effort (float | str | Unset): Model-specific reasoning effort. Qwen4 accepts off, low, high, or xhigh.
            Inkling2 also accepts a numeric effort.
    """

    model: str
    messages: list[InferenceChatMessage]
    memory_module: InferenceMemoryModuleOptions | Unset = _attrs_field(default=UNSET, kw_only=True)
    logprobs: bool | Unset = False
    top_logprobs: int | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 64 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    max_tokens: int | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 256 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    temperature: float | Unset = 0.0
    top_p: float | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 0.0 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    top_k: int | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 0 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    stream: bool | Unset = False
    stream_options: InferenceGenerateStreamOptions | Unset = UNSET
    chat_template_kwargs: InferenceGenerateChatTemplateKwargs | Unset = UNSET
    ignore_eos: bool | Unset = False
    tools: list[InferenceTool] | Unset = UNSET
    min_p: float | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 0.0 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    repetition_penalty: float | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 1.0 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    frequency_penalty: float | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 0.0 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    presence_penalty: float | Unset = _attrs_field(
        default=_attrs_factory(lambda self: 0.0 if self.memory_module is UNSET else UNSET, takes_self=True)
    )
    response_format: InferenceGenerateResponseFormat | Unset = UNSET
    grammar: str | Unset = UNSET
    draft_model: str | Unset = UNSET
    speculative_k: int | Unset = UNSET
    speculation_policy: InferenceGenerateRequestSpeculationPolicy | Unset = UNSET
    speculation_calibration: InferenceGenerateRequestSpeculationCalibration | Unset = UNSET
    cache_dtype: InferenceGenerateRequestCacheDtype | Unset = UNSET
    cache_compaction_ratio: float | Unset = UNSET
    context_management: InferenceContextManagement | Unset = UNSET
    kv_cache: InferenceKvCachePolicy | Unset = UNSET
    prompt_cache_key: str | Unset = UNSET
    prompt_cache: bool | Unset = UNSET
    backend: InferenceModelBackend | Unset = UNSET
    mode: InferenceGenerateRequestMode | Unset = UNSET
    compiled_target: InferenceGenerateRequestCompiledTarget | Unset = UNSET
    tool_choice: InferenceToolChoiceType0 | InferenceToolChoiceType1 | Unset = UNSET
    reasoning_effort: float | str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        messages = []
        for messages_item_data in self.messages:
            messages_item = messages_item_data.to_dict()
            messages.append(messages_item)

        memory_module: dict[str, Any] | Unset = UNSET
        if not isinstance(self.memory_module, Unset):
            memory_module = self.memory_module.to_dict()

        logprobs = self.logprobs

        top_logprobs = self.top_logprobs

        max_tokens = self.max_tokens

        temperature = self.temperature

        top_p = self.top_p

        top_k = self.top_k

        stream = self.stream

        stream_options: dict[str, Any] | Unset = UNSET
        if not isinstance(self.stream_options, Unset):
            stream_options = self.stream_options.to_dict()

        chat_template_kwargs: dict[str, Any] | Unset = UNSET
        if not isinstance(self.chat_template_kwargs, Unset):
            chat_template_kwargs = self.chat_template_kwargs.to_dict()

        ignore_eos = self.ignore_eos

        tools: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.tools, Unset):
            tools = []
            for tools_item_data in self.tools:
                tools_item = tools_item_data.to_dict()
                tools.append(tools_item)

        min_p = self.min_p

        repetition_penalty = self.repetition_penalty

        frequency_penalty = self.frequency_penalty

        presence_penalty = self.presence_penalty

        response_format: dict[str, Any] | Unset = UNSET
        if not isinstance(self.response_format, Unset):
            response_format = self.response_format.to_dict()

        grammar = self.grammar

        draft_model = self.draft_model

        speculative_k = self.speculative_k

        speculation_policy: str | Unset = UNSET
        if not isinstance(self.speculation_policy, Unset):
            speculation_policy = self.speculation_policy.value

        speculation_calibration: str | Unset = UNSET
        if not isinstance(self.speculation_calibration, Unset):
            speculation_calibration = self.speculation_calibration.value

        cache_dtype: str | Unset = UNSET
        if not isinstance(self.cache_dtype, Unset):
            cache_dtype = self.cache_dtype.value

        cache_compaction_ratio = self.cache_compaction_ratio

        context_management: dict[str, Any] | Unset = UNSET
        if not isinstance(self.context_management, Unset):
            context_management = self.context_management.to_dict()

        kv_cache: dict[str, Any] | Unset = UNSET
        if not isinstance(self.kv_cache, Unset):
            kv_cache = self.kv_cache.to_dict()

        prompt_cache_key = self.prompt_cache_key

        prompt_cache = self.prompt_cache

        backend: str | Unset = UNSET
        if not isinstance(self.backend, Unset):
            backend = self.backend.value

        mode: str | Unset = UNSET
        if not isinstance(self.mode, Unset):
            mode = self.mode.value

        compiled_target: str | Unset = UNSET
        if not isinstance(self.compiled_target, Unset):
            compiled_target = self.compiled_target.value

        tool_choice: dict[str, Any] | str | Unset
        if isinstance(self.tool_choice, Unset):
            tool_choice = UNSET
        elif isinstance(self.tool_choice, InferenceToolChoiceType0):
            tool_choice = self.tool_choice.value
        else:
            tool_choice = self.tool_choice.to_dict()

        reasoning_effort: float | str | Unset
        if isinstance(self.reasoning_effort, Unset):
            reasoning_effort = UNSET
        else:
            reasoning_effort = self.reasoning_effort

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "model": model,
                "messages": messages,
            }
        )
        if memory_module is not UNSET:
            field_dict["memory_module"] = memory_module
        if logprobs is not UNSET:
            field_dict["logprobs"] = logprobs
        if top_logprobs is not UNSET:
            field_dict["top_logprobs"] = top_logprobs
        if max_tokens is not UNSET:
            field_dict["max_tokens"] = max_tokens
        if temperature is not UNSET:
            field_dict["temperature"] = temperature
        if top_p is not UNSET:
            field_dict["top_p"] = top_p
        if top_k is not UNSET:
            field_dict["top_k"] = top_k
        if stream is not UNSET:
            field_dict["stream"] = stream
        if stream_options is not UNSET:
            field_dict["stream_options"] = stream_options
        if chat_template_kwargs is not UNSET:
            field_dict["chat_template_kwargs"] = chat_template_kwargs
        if ignore_eos is not UNSET:
            field_dict["ignore_eos"] = ignore_eos
        if tools is not UNSET:
            field_dict["tools"] = tools
        if min_p is not UNSET:
            field_dict["min_p"] = min_p
        if repetition_penalty is not UNSET:
            field_dict["repetition_penalty"] = repetition_penalty
        if frequency_penalty is not UNSET:
            field_dict["frequency_penalty"] = frequency_penalty
        if presence_penalty is not UNSET:
            field_dict["presence_penalty"] = presence_penalty
        if response_format is not UNSET:
            field_dict["response_format"] = response_format
        if grammar is not UNSET:
            field_dict["grammar"] = grammar
        if draft_model is not UNSET:
            field_dict["draft_model"] = draft_model
        if speculative_k is not UNSET:
            field_dict["speculative_k"] = speculative_k
        if speculation_policy is not UNSET:
            field_dict["speculation_policy"] = speculation_policy
        if speculation_calibration is not UNSET:
            field_dict["speculation_calibration"] = speculation_calibration
        if cache_dtype is not UNSET:
            field_dict["cache_dtype"] = cache_dtype
        if cache_compaction_ratio is not UNSET:
            field_dict["cache_compaction_ratio"] = cache_compaction_ratio
        if context_management is not UNSET:
            field_dict["context_management"] = context_management
        if kv_cache is not UNSET:
            field_dict["kv_cache"] = kv_cache
        if prompt_cache_key is not UNSET:
            field_dict["prompt_cache_key"] = prompt_cache_key
        if prompt_cache is not UNSET:
            field_dict["prompt_cache"] = prompt_cache
        if backend is not UNSET:
            field_dict["backend"] = backend
        if mode is not UNSET:
            field_dict["mode"] = mode
        if compiled_target is not UNSET:
            field_dict["compiled_target"] = compiled_target
        if tool_choice is not UNSET:
            field_dict["tool_choice"] = tool_choice
        if reasoning_effort is not UNSET:
            field_dict["reasoning_effort"] = reasoning_effort

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_chat_message import InferenceChatMessage
        from ..models.inference_context_management import InferenceContextManagement
        from ..models.inference_generate_chat_template_kwargs import InferenceGenerateChatTemplateKwargs
        from ..models.inference_generate_response_format import InferenceGenerateResponseFormat
        from ..models.inference_generate_stream_options import InferenceGenerateStreamOptions
        from ..models.inference_kv_cache_policy import InferenceKvCachePolicy
        from ..models.inference_memory_module_options import InferenceMemoryModuleOptions
        from ..models.inference_tool import InferenceTool
        from ..models.inference_tool_choice_type_1 import InferenceToolChoiceType1

        d = dict(src_dict)
        model = d.pop("model")

        messages = []
        _messages = d.pop("messages")
        for messages_item_data in _messages:
            messages_item = InferenceChatMessage.from_dict(messages_item_data)

            messages.append(messages_item)

        _memory_module = d.pop("memory_module", UNSET)
        memory_module: InferenceMemoryModuleOptions | Unset
        if isinstance(_memory_module, Unset):
            memory_module = UNSET
        else:
            memory_module = InferenceMemoryModuleOptions.from_dict(_memory_module)

        logprobs = d.pop("logprobs", UNSET)

        top_logprobs = d.pop("top_logprobs", UNSET)

        max_tokens = d.pop("max_tokens", UNSET)

        temperature = d.pop("temperature", UNSET)

        top_p = d.pop("top_p", UNSET)

        top_k = d.pop("top_k", UNSET)

        stream = d.pop("stream", UNSET)

        _stream_options = d.pop("stream_options", UNSET)
        stream_options: InferenceGenerateStreamOptions | Unset
        if isinstance(_stream_options, Unset):
            stream_options = UNSET
        else:
            stream_options = InferenceGenerateStreamOptions.from_dict(_stream_options)

        _chat_template_kwargs = d.pop("chat_template_kwargs", UNSET)
        chat_template_kwargs: InferenceGenerateChatTemplateKwargs | Unset
        if isinstance(_chat_template_kwargs, Unset):
            chat_template_kwargs = UNSET
        else:
            chat_template_kwargs = InferenceGenerateChatTemplateKwargs.from_dict(_chat_template_kwargs)

        ignore_eos = d.pop("ignore_eos", UNSET)

        _tools = d.pop("tools", UNSET)
        tools: list[InferenceTool] | Unset = UNSET
        if _tools is not UNSET:
            tools = []
            for tools_item_data in _tools:
                tools_item = InferenceTool.from_dict(tools_item_data)

                tools.append(tools_item)

        min_p = d.pop("min_p", UNSET)

        repetition_penalty = d.pop("repetition_penalty", UNSET)

        frequency_penalty = d.pop("frequency_penalty", UNSET)

        presence_penalty = d.pop("presence_penalty", UNSET)

        _response_format = d.pop("response_format", UNSET)
        response_format: InferenceGenerateResponseFormat | Unset
        if isinstance(_response_format, Unset):
            response_format = UNSET
        else:
            response_format = InferenceGenerateResponseFormat.from_dict(_response_format)

        grammar = d.pop("grammar", UNSET)

        draft_model = d.pop("draft_model", UNSET)

        speculative_k = d.pop("speculative_k", UNSET)

        _speculation_policy = d.pop("speculation_policy", UNSET)
        speculation_policy: InferenceGenerateRequestSpeculationPolicy | Unset
        if isinstance(_speculation_policy, Unset):
            speculation_policy = UNSET
        else:
            speculation_policy = InferenceGenerateRequestSpeculationPolicy(_speculation_policy)

        _speculation_calibration = d.pop("speculation_calibration", UNSET)
        speculation_calibration: InferenceGenerateRequestSpeculationCalibration | Unset
        if isinstance(_speculation_calibration, Unset):
            speculation_calibration = UNSET
        else:
            speculation_calibration = InferenceGenerateRequestSpeculationCalibration(_speculation_calibration)

        _cache_dtype = d.pop("cache_dtype", UNSET)
        cache_dtype: InferenceGenerateRequestCacheDtype | Unset
        if isinstance(_cache_dtype, Unset):
            cache_dtype = UNSET
        else:
            cache_dtype = InferenceGenerateRequestCacheDtype(_cache_dtype)

        cache_compaction_ratio = d.pop("cache_compaction_ratio", UNSET)

        _context_management = d.pop("context_management", UNSET)
        context_management: InferenceContextManagement | Unset
        if isinstance(_context_management, Unset):
            context_management = UNSET
        else:
            context_management = InferenceContextManagement.from_dict(_context_management)

        _kv_cache = d.pop("kv_cache", UNSET)
        kv_cache: InferenceKvCachePolicy | Unset
        if isinstance(_kv_cache, Unset):
            kv_cache = UNSET
        else:
            kv_cache = InferenceKvCachePolicy.from_dict(_kv_cache)

        prompt_cache_key = d.pop("prompt_cache_key", UNSET)

        prompt_cache = d.pop("prompt_cache", UNSET)

        _backend = d.pop("backend", UNSET)
        backend: InferenceModelBackend | Unset
        if isinstance(_backend, Unset):
            backend = UNSET
        else:
            backend = InferenceModelBackend(_backend)

        _mode = d.pop("mode", UNSET)
        mode: InferenceGenerateRequestMode | Unset
        if isinstance(_mode, Unset):
            mode = UNSET
        else:
            mode = InferenceGenerateRequestMode(_mode)

        _compiled_target = d.pop("compiled_target", UNSET)
        compiled_target: InferenceGenerateRequestCompiledTarget | Unset
        if isinstance(_compiled_target, Unset):
            compiled_target = UNSET
        else:
            compiled_target = InferenceGenerateRequestCompiledTarget(_compiled_target)

        def _parse_tool_choice(data: object) -> InferenceToolChoiceType0 | InferenceToolChoiceType1 | Unset:
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, str):
                    raise TypeError()
                componentsschemas_inference_tool_choice_type_0 = InferenceToolChoiceType0(data)

                return componentsschemas_inference_tool_choice_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_inference_tool_choice_type_1 = InferenceToolChoiceType1.from_dict(data)

            return componentsschemas_inference_tool_choice_type_1

        tool_choice = _parse_tool_choice(d.pop("tool_choice", UNSET))

        def _parse_reasoning_effort(data: object) -> float | str | Unset:
            if isinstance(data, Unset):
                return data
            return cast(float | str | Unset, data)

        reasoning_effort = _parse_reasoning_effort(d.pop("reasoning_effort", UNSET))

        inference_generate_request = cls(
            model=model,
            messages=messages,
            memory_module=memory_module,
            logprobs=logprobs,
            top_logprobs=top_logprobs,
            max_tokens=max_tokens,
            temperature=temperature,
            top_p=top_p,
            top_k=top_k,
            stream=stream,
            stream_options=stream_options,
            chat_template_kwargs=chat_template_kwargs,
            ignore_eos=ignore_eos,
            tools=tools,
            min_p=min_p,
            repetition_penalty=repetition_penalty,
            frequency_penalty=frequency_penalty,
            presence_penalty=presence_penalty,
            response_format=response_format,
            grammar=grammar,
            draft_model=draft_model,
            speculative_k=speculative_k,
            speculation_policy=speculation_policy,
            speculation_calibration=speculation_calibration,
            cache_dtype=cache_dtype,
            cache_compaction_ratio=cache_compaction_ratio,
            context_management=context_management,
            kv_cache=kv_cache,
            prompt_cache_key=prompt_cache_key,
            prompt_cache=prompt_cache,
            backend=backend,
            mode=mode,
            compiled_target=compiled_target,
            tool_choice=tool_choice,
            reasoning_effort=reasoning_effort,
        )

        inference_generate_request.additional_properties = d
        return inference_generate_request

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
