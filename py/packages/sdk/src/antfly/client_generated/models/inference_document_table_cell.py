from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="InferenceDocumentTableCell")


@_attrs_define
class InferenceDocumentTableCell:
    """
    Attributes:
        row (int):
        column (int):
        text (str): Literal transcription or displayed cell text.
        row_span (int | Unset):  Default: 1.
        column_span (int | Unset):  Default: 1.
        header (bool | Unset):
        formula (str | Unset):
        shared_formula_id (int | Unset): Worksheet-local XLSX shared formula group. The cell carrying formula holds the
            anchor expression for the group.
        value (bool | float | str | Unset): Native worksheet scalar or cached formula result.
        bbox (list[float] | None | Unset):
    """

    row: int
    column: int
    text: str
    row_span: int | Unset = 1
    column_span: int | Unset = 1
    header: bool | Unset = UNSET
    formula: str | Unset = UNSET
    shared_formula_id: int | Unset = UNSET
    value: bool | float | str | Unset = UNSET
    bbox: list[float] | None | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        row = self.row

        column = self.column

        text = self.text

        row_span = self.row_span

        column_span = self.column_span

        header = self.header

        formula = self.formula

        shared_formula_id = self.shared_formula_id

        value: bool | float | str | Unset
        if isinstance(self.value, Unset):
            value = UNSET
        else:
            value = self.value

        bbox: list[float] | None | Unset
        if isinstance(self.bbox, Unset):
            bbox = UNSET
        elif isinstance(self.bbox, list):
            bbox = self.bbox

        else:
            bbox = self.bbox

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "row": row,
                "column": column,
                "text": text,
            }
        )
        if row_span is not UNSET:
            field_dict["row_span"] = row_span
        if column_span is not UNSET:
            field_dict["column_span"] = column_span
        if header is not UNSET:
            field_dict["header"] = header
        if formula is not UNSET:
            field_dict["formula"] = formula
        if shared_formula_id is not UNSET:
            field_dict["shared_formula_id"] = shared_formula_id
        if value is not UNSET:
            field_dict["value"] = value
        if bbox is not UNSET:
            field_dict["bbox"] = bbox

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        row = d.pop("row")

        column = d.pop("column")

        text = d.pop("text")

        row_span = d.pop("row_span", UNSET)

        column_span = d.pop("column_span", UNSET)

        header = d.pop("header", UNSET)

        formula = d.pop("formula", UNSET)

        shared_formula_id = d.pop("shared_formula_id", UNSET)

        def _parse_value(data: object) -> bool | float | str | Unset:
            if isinstance(data, Unset):
                return data
            return cast(bool | float | str | Unset, data)

        value = _parse_value(d.pop("value", UNSET))

        def _parse_bbox(data: object) -> list[float] | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, list):
                    raise TypeError()
                bbox_type_0 = cast(list[float], data)

                return bbox_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(list[float] | None | Unset, data)

        bbox = _parse_bbox(d.pop("bbox", UNSET))

        inference_document_table_cell = cls(
            row=row,
            column=column,
            text=text,
            row_span=row_span,
            column_span=column_span,
            header=header,
            formula=formula,
            shared_formula_id=shared_formula_id,
            value=value,
            bbox=bbox,
        )

        inference_document_table_cell.additional_properties = d
        return inference_document_table_cell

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
