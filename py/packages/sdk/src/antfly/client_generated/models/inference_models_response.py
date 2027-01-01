from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_models_response_object import InferenceModelsResponseObject
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_backend_runtimes import InferenceBackendRuntimes
    from ..models.inference_models_response_chunkers import InferenceModelsResponseChunkers
    from ..models.inference_models_response_data_item import InferenceModelsResponseDataItem
    from ..models.inference_models_response_deciders import InferenceModelsResponseDeciders
    from ..models.inference_models_response_embedders import InferenceModelsResponseEmbedders
    from ..models.inference_models_response_extractors import InferenceModelsResponseExtractors
    from ..models.inference_models_response_generators import InferenceModelsResponseGenerators
    from ..models.inference_models_response_memory_modules import InferenceModelsResponseMemoryModules
    from ..models.inference_models_response_readers import InferenceModelsResponseReaders
    from ..models.inference_models_response_rerankers import InferenceModelsResponseRerankers
    from ..models.inference_models_response_rewriters import InferenceModelsResponseRewriters
    from ..models.inference_models_response_transcribers import InferenceModelsResponseTranscribers


T = TypeVar("T", bound="InferenceModelsResponse")


@_attrs_define
class InferenceModelsResponse:
    """
    Attributes:
        object_ (InferenceModelsResponseObject): OpenAI-compatible response object type.
        data (list[InferenceModelsResponseDataItem]): OpenAI-compatible flat model list for generation/embedding models.
        allow_downloads (bool): Whether clients should show model download commands. Default: True.
        backends (InferenceBackendRuntimes): Runtime backends compiled into this inference server.
        chunkers (InferenceModelsResponseChunkers): Available chunking models (always includes "fixed")
        rerankers (InferenceModelsResponseRerankers): Available reranking models
        embedders (InferenceModelsResponseEmbedders): Available embedding models from models_dir/embedders/
        extractors (InferenceModelsResponseExtractors): Available extractor models (models with 'extraction' capability)
        deciders (InferenceModelsResponseDeciders): Models declaring the decide task and either typed_decisions or
            embedding_similarity capability
        generators (InferenceModelsResponseGenerators): Available generator/LLM models from models_dir/generators/
        rewriters (InferenceModelsResponseRewriters): Available Seq2Seq rewriter models from models_dir/rewriters/
        readers (InferenceModelsResponseReaders): Available reader/OCR models from models_dir/readers/
        transcribers (InferenceModelsResponseTranscribers): Available transcriber/speech-to-text models from
            models_dir/transcribers/
        public_inference_enabled (bool | Unset): Whether public inference execution is enabled on this deployment. When
            false, locally installed models are still listed with `invocable: false` and remote upstreams are not probed.
            Internal database inference is independent. Omitted by standalone inference runtimes without deployment policy.
        memory_modules (InferenceModelsResponseMemoryModules | Unset): Independently installed memory module checkpoints
    """

    object_: InferenceModelsResponseObject
    data: list[InferenceModelsResponseDataItem]
    backends: InferenceBackendRuntimes
    chunkers: InferenceModelsResponseChunkers
    rerankers: InferenceModelsResponseRerankers
    embedders: InferenceModelsResponseEmbedders
    extractors: InferenceModelsResponseExtractors
    deciders: InferenceModelsResponseDeciders
    generators: InferenceModelsResponseGenerators
    rewriters: InferenceModelsResponseRewriters
    readers: InferenceModelsResponseReaders
    transcribers: InferenceModelsResponseTranscribers
    allow_downloads: bool = True
    public_inference_enabled: bool | Unset = UNSET
    memory_modules: InferenceModelsResponseMemoryModules | Unset = _attrs_field(default=UNSET, kw_only=True)
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        object_ = self.object_.value

        data = []
        for data_item_data in self.data:
            data_item = data_item_data.to_dict()
            data.append(data_item)

        allow_downloads = self.allow_downloads

        backends = self.backends.to_dict()

        chunkers = self.chunkers.to_dict()

        rerankers = self.rerankers.to_dict()

        embedders = self.embedders.to_dict()

        extractors = self.extractors.to_dict()

        deciders = self.deciders.to_dict()

        generators = self.generators.to_dict()

        rewriters = self.rewriters.to_dict()

        readers = self.readers.to_dict()

        transcribers = self.transcribers.to_dict()

        public_inference_enabled = self.public_inference_enabled

        memory_modules: dict[str, Any] | Unset = UNSET
        if not isinstance(self.memory_modules, Unset):
            memory_modules = self.memory_modules.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "object": object_,
                "data": data,
                "allow_downloads": allow_downloads,
                "backends": backends,
                "chunkers": chunkers,
                "rerankers": rerankers,
                "embedders": embedders,
                "extractors": extractors,
                "deciders": deciders,
                "generators": generators,
                "rewriters": rewriters,
                "readers": readers,
                "transcribers": transcribers,
            }
        )
        if public_inference_enabled is not UNSET:
            field_dict["public_inference_enabled"] = public_inference_enabled
        if memory_modules is not UNSET:
            field_dict["memory_modules"] = memory_modules

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_backend_runtimes import InferenceBackendRuntimes
        from ..models.inference_models_response_chunkers import InferenceModelsResponseChunkers
        from ..models.inference_models_response_data_item import InferenceModelsResponseDataItem
        from ..models.inference_models_response_deciders import InferenceModelsResponseDeciders
        from ..models.inference_models_response_embedders import InferenceModelsResponseEmbedders
        from ..models.inference_models_response_extractors import InferenceModelsResponseExtractors
        from ..models.inference_models_response_generators import InferenceModelsResponseGenerators
        from ..models.inference_models_response_memory_modules import InferenceModelsResponseMemoryModules
        from ..models.inference_models_response_readers import InferenceModelsResponseReaders
        from ..models.inference_models_response_rerankers import InferenceModelsResponseRerankers
        from ..models.inference_models_response_rewriters import InferenceModelsResponseRewriters
        from ..models.inference_models_response_transcribers import InferenceModelsResponseTranscribers

        d = dict(src_dict)
        object_ = InferenceModelsResponseObject(d.pop("object"))

        data = []
        _data = d.pop("data")
        for data_item_data in _data:
            data_item = InferenceModelsResponseDataItem.from_dict(data_item_data)

            data.append(data_item)

        allow_downloads = d.pop("allow_downloads")

        backends = InferenceBackendRuntimes.from_dict(d.pop("backends"))

        chunkers = InferenceModelsResponseChunkers.from_dict(d.pop("chunkers"))

        rerankers = InferenceModelsResponseRerankers.from_dict(d.pop("rerankers"))

        embedders = InferenceModelsResponseEmbedders.from_dict(d.pop("embedders"))

        extractors = InferenceModelsResponseExtractors.from_dict(d.pop("extractors"))

        deciders = InferenceModelsResponseDeciders.from_dict(d.pop("deciders"))

        generators = InferenceModelsResponseGenerators.from_dict(d.pop("generators"))

        rewriters = InferenceModelsResponseRewriters.from_dict(d.pop("rewriters"))

        readers = InferenceModelsResponseReaders.from_dict(d.pop("readers"))

        transcribers = InferenceModelsResponseTranscribers.from_dict(d.pop("transcribers"))

        public_inference_enabled = d.pop("public_inference_enabled", UNSET)

        _memory_modules = d.pop("memory_modules", UNSET)
        memory_modules: InferenceModelsResponseMemoryModules | Unset
        if isinstance(_memory_modules, Unset):
            memory_modules = UNSET
        else:
            memory_modules = InferenceModelsResponseMemoryModules.from_dict(_memory_modules)

        inference_models_response = cls(
            object_=object_,
            data=data,
            allow_downloads=allow_downloads,
            backends=backends,
            chunkers=chunkers,
            rerankers=rerankers,
            embedders=embedders,
            extractors=extractors,
            deciders=deciders,
            generators=generators,
            rewriters=rewriters,
            readers=readers,
            transcribers=transcribers,
            public_inference_enabled=public_inference_enabled,
            memory_modules=memory_modules,
        )

        inference_models_response.additional_properties = d
        return inference_models_response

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
