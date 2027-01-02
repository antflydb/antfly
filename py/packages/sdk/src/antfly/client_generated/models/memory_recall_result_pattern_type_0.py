from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

if TYPE_CHECKING:
    from ..models.memory_recall_result_pattern_type_0_bindings_item import MemoryRecallResultPatternType0BindingsItem


T = TypeVar("T", bound="MemoryRecallResultPatternType0")


@_attrs_define
class MemoryRecallResultPatternType0:
    """
    Attributes:
        variables (list[str]):
        bindings (list[MemoryRecallResultPatternType0BindingsItem]):
    """

    variables: list[str]
    bindings: list[MemoryRecallResultPatternType0BindingsItem]

    def to_dict(self) -> dict[str, Any]:
        variables = self.variables

        bindings = []
        for bindings_item_data in self.bindings:
            bindings_item = bindings_item_data.to_dict()
            bindings.append(bindings_item)

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "variables": variables,
                "bindings": bindings,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_recall_result_pattern_type_0_bindings_item import (
            MemoryRecallResultPatternType0BindingsItem,
        )

        d = dict(src_dict)
        variables = cast(list[str], d.pop("variables"))

        bindings = []
        _bindings = d.pop("bindings")
        for bindings_item_data in _bindings:
            bindings_item = MemoryRecallResultPatternType0BindingsItem.from_dict(bindings_item_data)

            bindings.append(bindings_item)

        memory_recall_result_pattern_type_0 = cls(
            variables=variables,
            bindings=bindings,
        )

        return memory_recall_result_pattern_type_0
