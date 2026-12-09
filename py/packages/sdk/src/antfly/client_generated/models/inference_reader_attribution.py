from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_reader_attribution_revision_source import InferenceReaderAttributionRevisionSource

T = TypeVar("T", bound="InferenceReaderAttribution")


@_attrs_define
class InferenceReaderAttribution:
    """Configured immutable identity of the reader that supplied the attributed text or evidence.

    Attributes:
        model (str): Concrete model identifier including its artifact variant when configured.
        revision (str): Configured model revision.
        revision_source (InferenceReaderAttributionRevisionSource): The coordinator resolved this revision from its
            immutable binding.
    """

    model: str
    revision: str
    revision_source: InferenceReaderAttributionRevisionSource
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        model = self.model

        revision = self.revision

        revision_source = self.revision_source.value

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "model": model,
                "revision": revision,
                "revision_source": revision_source,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        model = d.pop("model")

        revision = d.pop("revision")

        revision_source = InferenceReaderAttributionRevisionSource(d.pop("revision_source"))

        inference_reader_attribution = cls(
            model=model,
            revision=revision,
            revision_source=revision_source,
        )

        inference_reader_attribution.additional_properties = d
        return inference_reader_attribution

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
