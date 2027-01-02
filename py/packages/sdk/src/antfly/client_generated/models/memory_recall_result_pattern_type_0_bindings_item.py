from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define

T = TypeVar("T", bound="MemoryRecallResultPatternType0BindingsItem")


@_attrs_define
class MemoryRecallResultPatternType0BindingsItem:
    """
    Attributes:
        values (list[str]):
        memory_ids (list[str]):
        inferred (bool):
    """

    values: list[str]
    memory_ids: list[str]
    inferred: bool

    def to_dict(self) -> dict[str, Any]:
        values = self.values

        memory_ids = self.memory_ids

        inferred = self.inferred

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "values": values,
                "memory_ids": memory_ids,
                "inferred": inferred,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        values = cast(list[str], d.pop("values"))

        memory_ids = cast(list[str], d.pop("memory_ids"))

        inferred = d.pop("inferred")

        memory_recall_result_pattern_type_0_bindings_item = cls(
            values=values,
            memory_ids=memory_ids,
            inferred=inferred,
        )

        return memory_recall_result_pattern_type_0_bindings_item
