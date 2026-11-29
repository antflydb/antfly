from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_document_markup_block_kind import InferenceDocumentMarkupBlockKind
from ..types import UNSET, Unset

T = TypeVar("T", bound="InferenceDocumentMarkupBlock")


@_attrs_define
class InferenceDocumentMarkupBlock:
    """
    Attributes:
        kind (InferenceDocumentMarkupBlockKind):
        start (int): Inclusive UTF-8 byte offset in text.
        end (int): Exclusive UTF-8 byte offset in text.
        table_id (int | Unset):
        grounding_label (str | Unset): Original reader-supplied region label.
        bbox_1000 (list[int] | Unset): Reader-supplied block bounds in normalized page coordinates (left, top, right,
            bottom).
    """

    kind: InferenceDocumentMarkupBlockKind
    start: int
    end: int
    table_id: int | Unset = UNSET
    grounding_label: str | Unset = UNSET
    bbox_1000: list[int] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        kind = self.kind.value

        start = self.start

        end = self.end

        table_id = self.table_id

        grounding_label = self.grounding_label

        bbox_1000: list[int] | Unset = UNSET
        if not isinstance(self.bbox_1000, Unset):
            bbox_1000 = self.bbox_1000

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "kind": kind,
                "start": start,
                "end": end,
            }
        )
        if table_id is not UNSET:
            field_dict["table_id"] = table_id
        if grounding_label is not UNSET:
            field_dict["grounding_label"] = grounding_label
        if bbox_1000 is not UNSET:
            field_dict["bbox_1000"] = bbox_1000

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        kind = InferenceDocumentMarkupBlockKind(d.pop("kind"))

        start = d.pop("start")

        end = d.pop("end")

        table_id = d.pop("table_id", UNSET)

        grounding_label = d.pop("grounding_label", UNSET)

        bbox_1000 = cast(list[int], d.pop("bbox_1000", UNSET))

        inference_document_markup_block = cls(
            kind=kind,
            start=start,
            end=end,
            table_id=table_id,
            grounding_label=grounding_label,
            bbox_1000=bbox_1000,
        )

        inference_document_markup_block.additional_properties = d
        return inference_document_markup_block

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
