from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.inference_document_table_origin import InferenceDocumentTableOrigin
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.inference_document_table_cell import InferenceDocumentTableCell


T = TypeVar("T", bound="InferenceDocumentTable")


@_attrs_define
class InferenceDocumentTable:
    """
    Attributes:
        id (int):
        rows (int):
        columns (int):
        cells (list[InferenceDocumentTableCell]):
        origin (InferenceDocumentTableOrigin | Unset):
        region_id (int | None | Unset):
        projection (bool | Unset):
    """

    id: int
    rows: int
    columns: int
    cells: list[InferenceDocumentTableCell]
    origin: InferenceDocumentTableOrigin | Unset = UNSET
    region_id: int | None | Unset = UNSET
    projection: bool | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        id = self.id

        rows = self.rows

        columns = self.columns

        cells = []
        for cells_item_data in self.cells:
            cells_item = cells_item_data.to_dict()
            cells.append(cells_item)

        origin: str | Unset = UNSET
        if not isinstance(self.origin, Unset):
            origin = self.origin.value

        region_id: int | None | Unset
        if isinstance(self.region_id, Unset):
            region_id = UNSET
        else:
            region_id = self.region_id

        projection = self.projection

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "id": id,
                "rows": rows,
                "columns": columns,
                "cells": cells,
            }
        )
        if origin is not UNSET:
            field_dict["origin"] = origin
        if region_id is not UNSET:
            field_dict["region_id"] = region_id
        if projection is not UNSET:
            field_dict["projection"] = projection

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.inference_document_table_cell import InferenceDocumentTableCell

        d = dict(src_dict)
        id = d.pop("id")

        rows = d.pop("rows")

        columns = d.pop("columns")

        cells = []
        _cells = d.pop("cells")
        for cells_item_data in _cells:
            cells_item = InferenceDocumentTableCell.from_dict(cells_item_data)

            cells.append(cells_item)

        _origin = d.pop("origin", UNSET)
        origin: InferenceDocumentTableOrigin | Unset
        if isinstance(_origin, Unset):
            origin = UNSET
        else:
            origin = InferenceDocumentTableOrigin(_origin)

        def _parse_region_id(data: object) -> int | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(int | None | Unset, data)

        region_id = _parse_region_id(d.pop("region_id", UNSET))

        projection = d.pop("projection", UNSET)

        inference_document_table = cls(
            id=id,
            rows=rows,
            columns=columns,
            cells=cells,
            origin=origin,
            region_id=region_id,
            projection=projection,
        )

        inference_document_table.additional_properties = d
        return inference_document_table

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
