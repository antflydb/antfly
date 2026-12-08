from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.extraction_provenance_version import ExtractionProvenanceVersion
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.extraction_model_attribution import ExtractionModelAttribution


T = TypeVar("T", bound="ExtractionProvenance")


@_attrs_define
class ExtractionProvenance:
    """
    Attributes:
        version (ExtractionProvenanceVersion):
        producer (ExtractionModelAttribution):
        verifiers (list[ExtractionModelAttribution] | Unset): Independent models that corroborated the accepted result.
    """

    version: ExtractionProvenanceVersion
    producer: ExtractionModelAttribution
    verifiers: list[ExtractionModelAttribution] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        version = self.version.value

        producer = self.producer.to_dict()

        verifiers: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.verifiers, Unset):
            verifiers = []
            for verifiers_item_data in self.verifiers:
                verifiers_item = verifiers_item_data.to_dict()
                verifiers.append(verifiers_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "version": version,
                "producer": producer,
            }
        )
        if verifiers is not UNSET:
            field_dict["verifiers"] = verifiers

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.extraction_model_attribution import ExtractionModelAttribution

        d = dict(src_dict)
        version = ExtractionProvenanceVersion(d.pop("version"))

        producer = ExtractionModelAttribution.from_dict(d.pop("producer"))

        _verifiers = d.pop("verifiers", UNSET)
        verifiers: list[ExtractionModelAttribution] | Unset = UNSET
        if _verifiers is not UNSET:
            verifiers = []
            for verifiers_item_data in _verifiers:
                verifiers_item = ExtractionModelAttribution.from_dict(verifiers_item_data)

                verifiers.append(verifiers_item)

        extraction_provenance = cls(
            version=version,
            producer=producer,
            verifiers=verifiers,
        )

        extraction_provenance.additional_properties = d
        return extraction_provenance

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
