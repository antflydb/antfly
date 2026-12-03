from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

T = TypeVar("T", bound="HierarchyChildrenLiteralHint")


@_attrs_define
class HierarchyChildrenLiteralHint:
    """Optional case-sensitive necessary literal for member traversal. The server may omit members only when their
    published text cannot contain it at the retained cut. Callers verify returned members. Unsupported or unproven plans
    may return the full traversal.

        Attributes:
            index (str):
            field (str):
            contains (str):
    """

    index: str
    field: str
    contains: str

    def to_dict(self) -> dict[str, Any]:
        index = self.index

        field = self.field

        contains = self.contains

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "index": index,
                "field": field,
                "contains": contains,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        index = d.pop("index")

        field = d.pop("field")

        contains = d.pop("contains")

        hierarchy_children_literal_hint = cls(
            index=index,
            field=field,
            contains=contains,
        )

        return hierarchy_children_literal_hint
