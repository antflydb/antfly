from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.document_extraction_ocr_config_caption_format import DocumentExtractionOcrConfigCaptionFormat
from ..models.document_extraction_ocr_config_mode import DocumentExtractionOcrConfigMode
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.antfly_generator_config import AntflyGeneratorConfig
    from ..models.document_extraction_reader_config import DocumentExtractionReaderConfig
    from ..models.document_extraction_render_config import DocumentExtractionRenderConfig
    from ..models.document_extraction_text_quality_config import DocumentExtractionTextQualityConfig
    from ..models.generator_config import GeneratorConfig


T = TypeVar("T", bound="DocumentExtractionOcrConfig")


@_attrs_define
class DocumentExtractionOcrConfig:
    """Reads scanned pages and images. Name exactly one of `reader` or `generator`. Readers run their own OCR task;
    generators receive a transcription instruction.

        Attributes:
            reader (DocumentExtractionReaderConfig | Unset): Reader provider for OCR. Every provider except `apple` requires
                `model`; Apple uses Vision text recognition and accepts no model, credentials, or prompt.
            generator (GeneratorConfig | Unset): A unified configuration for a generative AI provider.
                 Example: {'provider': 'openai', 'model': 'gpt-4.1', 'temperature': 0.7, 'max_tokens': 2048}.
            mode (DocumentExtractionOcrConfigMode | Unset): `auto` reads PDF pages whose native text fails
                `native_text.quality`, and images. `always` reads every page. `visual_descriptions` produces only generated
                visual descriptions in a separate PDF-only artifact. Requires explicit_only routing and an image-capable reader
                or generator. Omit prompt and OCR recovery options. Default: DocumentExtractionOcrConfigMode.AUTO.
            caption_format (DocumentExtractionOcrConfigCaptionFormat | Unset): Visual descriptions only. Reader-native
                grounding (reader default), prompted image blocks (generator default), or a prompted whole-page caption without
                inferred object coordinates.
            caption_revision (str | Unset): Operator-declared revision of an external vision deployment. Required for
                external captions. Antfly models use the immutable model reference instead.
            prompt (str | Unset): Overrides the OCR prompt. Omit it to let the reader run its own OCR task. Apple readers
                reject prompts.
            render (DocumentExtractionRenderConfig | Unset): How PDF pages are rasterized for OCR.
            quality (DocumentExtractionTextQualityConfig | Unset): Text-quality thresholds. `native_text.quality` assesses
                native document text and selects fallback independently of whether OCR is configured; `ocr.quality` assesses OCR
                output. Quality flags are not guarantees of correct reading order or complete document semantics.
            recovery_model (str | Unset): Immutable Antfly reader model for bounded PDF OCR recovery after truncation.
                Requires a pinned Antfly primary reader and a positive execution.max_ocr_recovery_regions to run. Inherits the
                primary endpoint and effective request settings. Part of the extraction recipe.
            recovery_generator (AntflyGeneratorConfig | Unset): Configuration for the Antfly inference generative AI
                provider.
            detector (DocumentExtractionReaderConfig | Unset): Reader provider for OCR. Every provider except `apple`
                requires `model`; Apple uses Vision text recognition and accepts no model, credentials, or prompt.
            content_aware (bool | Unset): Opt in to conservative PDF text detection before automatic OCR. Skip verified
                blank or fully covered pages and crop isolated text. Uncertain pages use the full reader. Disabled by default.
            preserve_from (str | Unset): Frozen PDF producer to preserve verified literal OCR during a grounded migration.
                Requires a pinned reader. Disagreements require review.
            compare_with (list[str] | Unset): Frozen PDF producers used only to flag literal disagreements during pinned
                grounded OCR. No text is copied from these producers. Keep the optional preservation producer separate.
            recovery_render (DocumentExtractionRenderConfig | Unset): How PDF pages are rasterized for OCR.
    """

    reader: DocumentExtractionReaderConfig | Unset = UNSET
    generator: GeneratorConfig | Unset = UNSET
    mode: DocumentExtractionOcrConfigMode | Unset = DocumentExtractionOcrConfigMode.AUTO
    caption_format: DocumentExtractionOcrConfigCaptionFormat | Unset = _attrs_field(default=UNSET, kw_only=True)
    caption_revision: str | Unset = _attrs_field(default=UNSET, kw_only=True)
    prompt: str | Unset = UNSET
    render: DocumentExtractionRenderConfig | Unset = UNSET
    quality: DocumentExtractionTextQualityConfig | Unset = UNSET
    recovery_model: str | Unset = UNSET
    recovery_generator: AntflyGeneratorConfig | Unset = UNSET
    detector: DocumentExtractionReaderConfig | Unset = _attrs_field(default=UNSET, kw_only=True)
    content_aware: bool | Unset = _attrs_field(default=UNSET, kw_only=True)
    preserve_from: str | Unset = _attrs_field(default=UNSET, kw_only=True)
    compare_with: list[str] | Unset = _attrs_field(default=UNSET, kw_only=True)
    recovery_render: DocumentExtractionRenderConfig | Unset = _attrs_field(default=UNSET, kw_only=True)
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        reader: dict[str, Any] | Unset = UNSET
        if not isinstance(self.reader, Unset):
            reader = self.reader.to_dict()

        generator: dict[str, Any] | Unset = UNSET
        if not isinstance(self.generator, Unset):
            generator = self.generator.to_dict()

        mode: str | Unset = UNSET
        if not isinstance(self.mode, Unset):
            mode = self.mode.value

        caption_format: str | Unset = UNSET
        if not isinstance(self.caption_format, Unset):
            caption_format = self.caption_format.value

        caption_revision = self.caption_revision

        prompt = self.prompt

        render: dict[str, Any] | Unset = UNSET
        if not isinstance(self.render, Unset):
            render = self.render.to_dict()

        quality: dict[str, Any] | Unset = UNSET
        if not isinstance(self.quality, Unset):
            quality = self.quality.to_dict()

        recovery_model = self.recovery_model

        recovery_generator: dict[str, Any] | Unset = UNSET
        if not isinstance(self.recovery_generator, Unset):
            recovery_generator = self.recovery_generator.to_dict()

        detector: dict[str, Any] | Unset = UNSET
        if not isinstance(self.detector, Unset):
            detector = self.detector.to_dict()

        content_aware = self.content_aware

        preserve_from = self.preserve_from

        compare_with: list[str] | Unset = UNSET
        if not isinstance(self.compare_with, Unset):
            compare_with = self.compare_with

        recovery_render: dict[str, Any] | Unset = UNSET
        if not isinstance(self.recovery_render, Unset):
            recovery_render = self.recovery_render.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if reader is not UNSET:
            field_dict["reader"] = reader
        if generator is not UNSET:
            field_dict["generator"] = generator
        if mode is not UNSET:
            field_dict["mode"] = mode
        if caption_format is not UNSET:
            field_dict["caption_format"] = caption_format
        if caption_revision is not UNSET:
            field_dict["caption_revision"] = caption_revision
        if prompt is not UNSET:
            field_dict["prompt"] = prompt
        if render is not UNSET:
            field_dict["render"] = render
        if quality is not UNSET:
            field_dict["quality"] = quality
        if recovery_model is not UNSET:
            field_dict["recovery_model"] = recovery_model
        if recovery_generator is not UNSET:
            field_dict["recovery_generator"] = recovery_generator
        if detector is not UNSET:
            field_dict["detector"] = detector
        if content_aware is not UNSET:
            field_dict["content_aware"] = content_aware
        if preserve_from is not UNSET:
            field_dict["preserve_from"] = preserve_from
        if compare_with is not UNSET:
            field_dict["compare_with"] = compare_with
        if recovery_render is not UNSET:
            field_dict["recovery_render"] = recovery_render

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.antfly_generator_config import AntflyGeneratorConfig
        from ..models.document_extraction_reader_config import DocumentExtractionReaderConfig
        from ..models.document_extraction_render_config import DocumentExtractionRenderConfig
        from ..models.document_extraction_text_quality_config import DocumentExtractionTextQualityConfig
        from ..models.generator_config import GeneratorConfig

        d = dict(src_dict)
        _reader = d.pop("reader", UNSET)
        reader: DocumentExtractionReaderConfig | Unset
        if isinstance(_reader, Unset):
            reader = UNSET
        else:
            reader = DocumentExtractionReaderConfig.from_dict(_reader)

        _generator = d.pop("generator", UNSET)
        generator: GeneratorConfig | Unset
        if isinstance(_generator, Unset):
            generator = UNSET
        else:
            generator = GeneratorConfig.from_dict(_generator)

        _mode = d.pop("mode", UNSET)
        mode: DocumentExtractionOcrConfigMode | Unset
        if isinstance(_mode, Unset):
            mode = UNSET
        else:
            mode = DocumentExtractionOcrConfigMode(_mode)

        _caption_format = d.pop("caption_format", UNSET)
        caption_format: DocumentExtractionOcrConfigCaptionFormat | Unset
        if isinstance(_caption_format, Unset):
            caption_format = UNSET
        else:
            caption_format = DocumentExtractionOcrConfigCaptionFormat(_caption_format)

        caption_revision = d.pop("caption_revision", UNSET)

        prompt = d.pop("prompt", UNSET)

        _render = d.pop("render", UNSET)
        render: DocumentExtractionRenderConfig | Unset
        if isinstance(_render, Unset):
            render = UNSET
        else:
            render = DocumentExtractionRenderConfig.from_dict(_render)

        _quality = d.pop("quality", UNSET)
        quality: DocumentExtractionTextQualityConfig | Unset
        if isinstance(_quality, Unset):
            quality = UNSET
        else:
            quality = DocumentExtractionTextQualityConfig.from_dict(_quality)

        recovery_model = d.pop("recovery_model", UNSET)

        _recovery_generator = d.pop("recovery_generator", UNSET)
        recovery_generator: AntflyGeneratorConfig | Unset
        if isinstance(_recovery_generator, Unset):
            recovery_generator = UNSET
        else:
            recovery_generator = AntflyGeneratorConfig.from_dict(_recovery_generator)

        _detector = d.pop("detector", UNSET)
        detector: DocumentExtractionReaderConfig | Unset
        if isinstance(_detector, Unset):
            detector = UNSET
        else:
            detector = DocumentExtractionReaderConfig.from_dict(_detector)

        content_aware = d.pop("content_aware", UNSET)

        preserve_from = d.pop("preserve_from", UNSET)

        compare_with = cast(list[str], d.pop("compare_with", UNSET))

        _recovery_render = d.pop("recovery_render", UNSET)
        recovery_render: DocumentExtractionRenderConfig | Unset
        if isinstance(_recovery_render, Unset):
            recovery_render = UNSET
        else:
            recovery_render = DocumentExtractionRenderConfig.from_dict(_recovery_render)

        document_extraction_ocr_config = cls(
            reader=reader,
            generator=generator,
            mode=mode,
            caption_format=caption_format,
            caption_revision=caption_revision,
            prompt=prompt,
            render=render,
            quality=quality,
            recovery_model=recovery_model,
            recovery_generator=recovery_generator,
            detector=detector,
            content_aware=content_aware,
            preserve_from=preserve_from,
            compare_with=compare_with,
            recovery_render=recovery_render,
        )

        document_extraction_ocr_config.additional_properties = d
        return document_extraction_ocr_config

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
