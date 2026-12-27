from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.document_extraction_captioning_config_granularity import DocumentExtractionCaptioningConfigGranularity
from ..models.document_extraction_captioning_config_selection import DocumentExtractionCaptioningConfigSelection
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.document_extraction_captioning_config_regions_item import (
        DocumentExtractionCaptioningConfigRegionsItem,
    )
    from ..models.document_extraction_reader_config import DocumentExtractionReaderConfig
    from ..models.document_extraction_render_config import DocumentExtractionRenderConfig
    from ..models.execution_policy import ExecutionPolicy
    from ..models.generator_config import GeneratorConfig


T = TypeVar("T", bound="DocumentExtractionCaptioningConfig")


@_attrs_define
class DocumentExtractionCaptioningConfig:
    """Independent generated visual evidence for PDF pages. Supply one reader or image generator. In an inline asset
    enrichment this produces a second artifact named <name>_visuals when OCR is also configured. A caption-only producer
    uses the declared artifact name. Update each artifact independently after creation.

        Attributes:
            reader (DocumentExtractionReaderConfig | Unset): Reader provider for OCR. Every provider except `apple` requires
                `model`; Apple uses Vision text recognition and accepts no model, credentials, or prompt.
            generator (GeneratorConfig | Unset): A unified configuration for a generative AI provider.
                 Example: {'provider': 'openai', 'model': 'gpt-4.1', 'temperature': 0.7, 'max_tokens': 2048}.
            granularity (DocumentExtractionCaptioningConfigGranularity | Unset): Auto uses reader grounding or whole-page
                generation. Region requires grounded output.
            selection (DocumentExtractionCaptioningConfigSelection | Unset): Auto checks visual eligibility. Explicit reads
                only the supplied one-based pages or pages with selected regions.
            pages (list[int] | Unset): Strictly increasing page numbers for explicit selection.
            regions (list[DocumentExtractionCaptioningConfigRegionsItem] | Unset): For explicit grounded selection instead
                of pages. Run once per selected page and retain only boxes contained within one of its selected regions.
            revision (str | Unset): Operator-declared immutable revision for external deployments.
            render (DocumentExtractionRenderConfig | Unset): How PDF pages are rasterized for OCR.
            execution (ExecutionPolicy | Unset): Non-semantic execution policy for one producer or index maintenance
                operation. Updates persist separately from the frozen publication catalog and affect future invocations without
                invalidating accepted artifacts. To retry incomplete extraction or regenerate accepted output, explicitly use
                the bounded reprocess APIs. Node/provider ceilings still apply.
    """

    reader: DocumentExtractionReaderConfig | Unset = UNSET
    generator: GeneratorConfig | Unset = UNSET
    granularity: DocumentExtractionCaptioningConfigGranularity | Unset = UNSET
    selection: DocumentExtractionCaptioningConfigSelection | Unset = UNSET
    pages: list[int] | Unset = UNSET
    regions: list[DocumentExtractionCaptioningConfigRegionsItem] | Unset = UNSET
    revision: str | Unset = UNSET
    render: DocumentExtractionRenderConfig | Unset = UNSET
    execution: ExecutionPolicy | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        reader: dict[str, Any] | Unset = UNSET
        if not isinstance(self.reader, Unset):
            reader = self.reader.to_dict()

        generator: dict[str, Any] | Unset = UNSET
        if not isinstance(self.generator, Unset):
            generator = self.generator.to_dict()

        granularity: str | Unset = UNSET
        if not isinstance(self.granularity, Unset):
            granularity = self.granularity.value

        selection: str | Unset = UNSET
        if not isinstance(self.selection, Unset):
            selection = self.selection.value

        pages: list[int] | Unset = UNSET
        if not isinstance(self.pages, Unset):
            pages = self.pages

        regions: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.regions, Unset):
            regions = []
            for regions_item_data in self.regions:
                regions_item = regions_item_data.to_dict()
                regions.append(regions_item)

        revision = self.revision

        render: dict[str, Any] | Unset = UNSET
        if not isinstance(self.render, Unset):
            render = self.render.to_dict()

        execution: dict[str, Any] | Unset = UNSET
        if not isinstance(self.execution, Unset):
            execution = self.execution.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if reader is not UNSET:
            field_dict["reader"] = reader
        if generator is not UNSET:
            field_dict["generator"] = generator
        if granularity is not UNSET:
            field_dict["granularity"] = granularity
        if selection is not UNSET:
            field_dict["selection"] = selection
        if pages is not UNSET:
            field_dict["pages"] = pages
        if regions is not UNSET:
            field_dict["regions"] = regions
        if revision is not UNSET:
            field_dict["revision"] = revision
        if render is not UNSET:
            field_dict["render"] = render
        if execution is not UNSET:
            field_dict["execution"] = execution

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.document_extraction_captioning_config_regions_item import (
            DocumentExtractionCaptioningConfigRegionsItem,
        )
        from ..models.document_extraction_reader_config import DocumentExtractionReaderConfig
        from ..models.document_extraction_render_config import DocumentExtractionRenderConfig
        from ..models.execution_policy import ExecutionPolicy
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

        _granularity = d.pop("granularity", UNSET)
        granularity: DocumentExtractionCaptioningConfigGranularity | Unset
        if isinstance(_granularity, Unset):
            granularity = UNSET
        else:
            granularity = DocumentExtractionCaptioningConfigGranularity(_granularity)

        _selection = d.pop("selection", UNSET)
        selection: DocumentExtractionCaptioningConfigSelection | Unset
        if isinstance(_selection, Unset):
            selection = UNSET
        else:
            selection = DocumentExtractionCaptioningConfigSelection(_selection)

        pages = cast(list[int], d.pop("pages", UNSET))

        _regions = d.pop("regions", UNSET)
        regions: list[DocumentExtractionCaptioningConfigRegionsItem] | Unset = UNSET
        if _regions is not UNSET:
            regions = []
            for regions_item_data in _regions:
                regions_item = DocumentExtractionCaptioningConfigRegionsItem.from_dict(regions_item_data)

                regions.append(regions_item)

        revision = d.pop("revision", UNSET)

        _render = d.pop("render", UNSET)
        render: DocumentExtractionRenderConfig | Unset
        if isinstance(_render, Unset):
            render = UNSET
        else:
            render = DocumentExtractionRenderConfig.from_dict(_render)

        _execution = d.pop("execution", UNSET)
        execution: ExecutionPolicy | Unset
        if isinstance(_execution, Unset):
            execution = UNSET
        else:
            execution = ExecutionPolicy.from_dict(_execution)

        document_extraction_captioning_config = cls(
            reader=reader,
            generator=generator,
            granularity=granularity,
            selection=selection,
            pages=pages,
            regions=regions,
            revision=revision,
            render=render,
            execution=execution,
        )

        document_extraction_captioning_config.additional_properties = d
        return document_extraction_captioning_config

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
