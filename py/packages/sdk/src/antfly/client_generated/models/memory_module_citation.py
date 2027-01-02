from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="MemoryModuleCitation")


@_attrs_define
class MemoryModuleCitation:
    """
    Attributes:
        hit_index (int): Zero-based index into hits.
        field (str):
        start_byte (int):
        end_byte (int):
        text (str):
    """

    hit_index: int
    field: str
    start_byte: int
    end_byte: int
    text: str
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        hit_index = self.hit_index

        field = self.field

        start_byte = self.start_byte

        end_byte = self.end_byte

        text = self.text

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "hit_index": hit_index,
                "field": field,
                "start_byte": start_byte,
                "end_byte": end_byte,
                "text": text,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        hit_index = d.pop("hit_index")

        field = d.pop("field")

        start_byte = d.pop("start_byte")

        end_byte = d.pop("end_byte")

        text = d.pop("text")

        memory_module_citation = cls(
            hit_index=hit_index,
            field=field,
            start_byte=start_byte,
            end_byte=end_byte,
            text=text,
        )

        memory_module_citation.additional_properties = d
        return memory_module_citation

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
