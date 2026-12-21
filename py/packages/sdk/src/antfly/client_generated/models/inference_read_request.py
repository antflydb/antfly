from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_read_request_cache_dtype import InferenceReadRequestCacheDtype
from ..models.inference_read_request_task import InferenceReadRequestTask
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.document_source import DocumentSource
    from ..models.inference_audio_read_options import InferenceAudioReadOptions
    from ..models.inference_image_url import InferenceImageURL


T = TypeVar("T", bound="InferenceReadRequest")


@_attrs_define
class InferenceReadRequest:
    """Read exactly one of images, documents, or audio using capability-aware reader dispatch, with provenance and
    completion status. Supported video containers are read from their audio track only.

        Attributes:
            model (str): Explicit reader, ASR, audio-capable generator, named target, or composed document model. ASR
                storage remains models_dir/transcribers/. Example: lightonai/LightOnOCR-3-0.8B.
            task (InferenceReadRequestTask | Unset): Image task. Read transcribes the image. Detect returns text locations
                in regions without transcription and accepts no prompt, token budget or second detector. Omit to infer detection
                for detector-only models.
            detector (str | Unset): Independent detector model for an image read. Run it before full-frame recognition and
                return its evidence in detections.
            metadata_only (bool | Unset): Return document source fingerprints and page counts without processing pages.
            audio_options (InferenceAudioReadOptions | Unset): Recognition options, checked against every selected backend
                and fallback before inference. Whisper supports all options and pause-aware windowing of long recordings. Gemma
                supports transcription up to 30 seconds and rejects language and timestamps; diarization labels its phrases as a
                whole. No backend is substituted to satisfy an option.
            audio (str | Unset): Base64-encoded audio, a data URI, or a supported source URL, mutually exclusive with images
                and documents. Audio tracks in supported video containers are transcribed; frames are not captioned. Whisper
                preserves long-recording windowing; Gemma is bounded to 30 seconds. All audio reads use document orchestration,
                artifacts and durable jobs.
            retain_artifact (bool | Unset): Request an opaque, process-local reading handle for extraction reuse. Retention
                is best effort; inspect document.artifact_id and artifact_ttl_ms. Default: False.
            documents (list[DocumentSource] | Unset): Complete documents, mutually exclusive with images. Each source is
                independent; selected pages are read in original source order.
            images (list[InferenceImageURL] | Unset): Images to read text from. Supports:
                - Data URIs: `data:image/png;base64,...`
                - URLs (if content_security allows)
                 Example: [{'url': 'data:image/png;base64,iVBORw0KGgo...'}].
            prompt (str | Unset): Optional task prompt for document understanding models.
                - Donut CORD: "<s_cord-v2>" for receipt parsing
                - Donut DocVQA: "<s_docvqa><s_question>What is the total?</s_question><s_answer>"
                - Florence-2: "<OCR>" for OCR, "<CAPTION>" for captioning
                - Pix2Struct: "What type of document is this?"
                - Moondream: "Describe this image."
                 Example: What type of document is this?.
            max_tokens (int | Unset): Maximum output tokens per page. When omitted, the selected reader
                model supplies its default, bounded by deployment limits. Explicit
                values override the model default and must fit model and server limits.
                Audio generator backends accept this option; Whisper uses its recognition
                and execution budgets and rejects an explicit max_tokens.
                 Example: 256.
            cache_dtype (InferenceReadRequestCacheDtype | Unset): Optional attention cache format for a native LightOnOCR-3
                image reader.
                The default is selected by the model and backend. The experimental
                polar4 and turbo3 formats require supported CUDA attention geometry.
                They reduce cache memory and can change the extracted text.
    """

    model: str
    task: InferenceReadRequestTask | Unset = _attrs_field(default=UNSET, kw_only=True)
    detector: str | Unset = _attrs_field(default=UNSET, kw_only=True)
    metadata_only: bool | Unset = UNSET
    audio_options: InferenceAudioReadOptions | Unset = UNSET
    audio: str | Unset = UNSET
    retain_artifact: bool | Unset = False
    documents: list[DocumentSource] | Unset = UNSET
    images: list[InferenceImageURL] | Unset = UNSET
    prompt: str | Unset = UNSET
    max_tokens: int | Unset = UNSET
    cache_dtype: InferenceReadRequestCacheDtype | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        task: str | Unset = UNSET
        if not isinstance(self.task, Unset):
            task = self.task.value

        detector = self.detector

        metadata_only = self.metadata_only

        audio_options: dict[str, Any] | Unset = UNSET
        if not isinstance(self.audio_options, Unset):
            audio_options = self.audio_options.to_dict()

        audio = self.audio

        retain_artifact = self.retain_artifact

        documents: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.documents, Unset):
            documents = []
            for documents_item_data in self.documents:
                documents_item = documents_item_data.to_dict()
                documents.append(documents_item)

        images: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.images, Unset):
            images = []
            for images_item_data in self.images:
                images_item = images_item_data.to_dict()
                images.append(images_item)

        prompt = self.prompt

        max_tokens = self.max_tokens

        cache_dtype: str | Unset = UNSET
        if not isinstance(self.cache_dtype, Unset):
            cache_dtype = self.cache_dtype.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "model": model,
            }
        )
        if task is not UNSET:
            field_dict["task"] = task
        if detector is not UNSET:
            field_dict["detector"] = detector
        if metadata_only is not UNSET:
            field_dict["metadata_only"] = metadata_only
        if audio_options is not UNSET:
            field_dict["audio_options"] = audio_options
        if audio is not UNSET:
            field_dict["audio"] = audio
        if retain_artifact is not UNSET:
            field_dict["retain_artifact"] = retain_artifact
        if documents is not UNSET:
            field_dict["documents"] = documents
        if images is not UNSET:
            field_dict["images"] = images
        if prompt is not UNSET:
            field_dict["prompt"] = prompt
        if max_tokens is not UNSET:
            field_dict["max_tokens"] = max_tokens
        if cache_dtype is not UNSET:
            field_dict["cache_dtype"] = cache_dtype

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.document_source import DocumentSource
        from ..models.inference_audio_read_options import InferenceAudioReadOptions
        from ..models.inference_image_url import InferenceImageURL

        d = dict(src_dict)
        model = d.pop("model")

        _task = d.pop("task", UNSET)
        task: InferenceReadRequestTask | Unset
        if isinstance(_task, Unset):
            task = UNSET
        else:
            task = InferenceReadRequestTask(_task)

        detector = d.pop("detector", UNSET)

        metadata_only = d.pop("metadata_only", UNSET)

        _audio_options = d.pop("audio_options", UNSET)
        audio_options: InferenceAudioReadOptions | Unset
        if isinstance(_audio_options, Unset):
            audio_options = UNSET
        else:
            audio_options = InferenceAudioReadOptions.from_dict(_audio_options)

        audio = d.pop("audio", UNSET)

        retain_artifact = d.pop("retain_artifact", UNSET)

        _documents = d.pop("documents", UNSET)
        documents: list[DocumentSource] | Unset = UNSET
        if _documents is not UNSET:
            documents = []
            for documents_item_data in _documents:
                documents_item = DocumentSource.from_dict(documents_item_data)

                documents.append(documents_item)

        _images = d.pop("images", UNSET)
        images: list[InferenceImageURL] | Unset = UNSET
        if _images is not UNSET:
            images = []
            for images_item_data in _images:
                images_item = InferenceImageURL.from_dict(images_item_data)

                images.append(images_item)

        prompt = d.pop("prompt", UNSET)

        max_tokens = d.pop("max_tokens", UNSET)

        _cache_dtype = d.pop("cache_dtype", UNSET)
        cache_dtype: InferenceReadRequestCacheDtype | Unset
        if isinstance(_cache_dtype, Unset):
            cache_dtype = UNSET
        else:
            cache_dtype = InferenceReadRequestCacheDtype(_cache_dtype)

        inference_read_request = cls(
            model=model,
            task=task,
            detector=detector,
            metadata_only=metadata_only,
            audio_options=audio_options,
            audio=audio,
            retain_artifact=retain_artifact,
            documents=documents,
            images=images,
            prompt=prompt,
            max_tokens=max_tokens,
            cache_dtype=cache_dtype,
        )

        inference_read_request.additional_properties = d
        return inference_read_request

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
