from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="DocumentExtractionCaptioningConfigRegionsItem")


@_attrs_define
class DocumentExtractionCaptioningConfigRegionsItem:
    """
    Attributes:
        page (int):
        bbox (list[int]): Left, top, right, bottom in displayed image coordinates normalized to 0–1000.
    """

    page: int
    bbox: list[int]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        page = self.page

        bbox = self.bbox

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "page": page,
                "bbox": bbox,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        page = d.pop("page")

        bbox = cast(list[int], d.pop("bbox"))

        document_extraction_captioning_config_regions_item = cls(
            page=page,
            bbox=bbox,
        )

        document_extraction_captioning_config_regions_item.additional_properties = d
        return document_extraction_captioning_config_regions_item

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
