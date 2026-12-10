from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.extraction_model_attribution_revision_source import ExtractionModelAttributionRevisionSource
from ..types import UNSET, Unset

T = TypeVar("T", bound="ExtractionModelAttribution")


@_attrs_define
class ExtractionModelAttribution:
    """
    Attributes:
        alias (str): Model selector configured for the producing or verifying leaf.
        provider (str):
        model (str): Concrete model and variant when verified or reported by the execution owner.
        revision (str | Unset):
        revision_source (ExtractionModelAttributionRevisionSource | Unset):
        identity (str | Unset): Model configuration fingerprint captured for the execution.
    """

    alias: str
    provider: str
    model: str
    revision: str | Unset = UNSET
    revision_source: ExtractionModelAttributionRevisionSource | Unset = UNSET
    identity: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        alias = self.alias

        provider = self.provider

        model = self.model

        revision = self.revision

        revision_source: str | Unset = UNSET
        if not isinstance(self.revision_source, Unset):
            revision_source = self.revision_source.value

        identity = self.identity

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "alias": alias,
                "provider": provider,
                "model": model,
            }
        )
        if revision is not UNSET:
            field_dict["revision"] = revision
        if revision_source is not UNSET:
            field_dict["revision_source"] = revision_source
        if identity is not UNSET:
            field_dict["identity"] = identity

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        alias = d.pop("alias")

        provider = d.pop("provider")

        model = d.pop("model")

        revision = d.pop("revision", UNSET)

        _revision_source = d.pop("revision_source", UNSET)
        revision_source: ExtractionModelAttributionRevisionSource | Unset
        if isinstance(_revision_source, Unset):
            revision_source = UNSET
        else:
            revision_source = ExtractionModelAttributionRevisionSource(_revision_source)

        identity = d.pop("identity", UNSET)

        extraction_model_attribution = cls(
            alias=alias,
            provider=provider,
            model=model,
            revision=revision,
            revision_source=revision_source,
            identity=identity,
        )

        extraction_model_attribution.additional_properties = d
        return extraction_model_attribution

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
