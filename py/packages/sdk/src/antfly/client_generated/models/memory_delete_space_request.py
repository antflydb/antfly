from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

T = TypeVar("T", bound="MemoryDeleteSpaceRequest")


@_attrs_define
class MemoryDeleteSpaceRequest:
    """
    Attributes:
        expected_revision (int):
        table_id (int):
    """

    expected_revision: int
    table_id: int

    def to_dict(self) -> dict[str, Any]:
        expected_revision = self.expected_revision

        table_id = self.table_id

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "expected_revision": expected_revision,
                "table_id": table_id,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        expected_revision = d.pop("expected_revision")

        table_id = d.pop("table_id")

        memory_delete_space_request = cls(
            expected_revision=expected_revision,
            table_id=table_id,
        )

        return memory_delete_space_request
